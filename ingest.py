#!/usr/bin/env python
"""Command-line entry point for TC-Analog Monitor ingestion (common technical contract).

Usage:
    python ingest.py --list-sources
    python ingest.py --mode historical [--source ibtracs_since1980|gdacs_tc_archive] [--force] [--dry-run]
    python ingest.py --mode incremental [--source ibtracs_active|gdacs_tc_current] [--dry-run]

historical   bulk load, run once (or to refresh):
             - ibtracs_since1980: conditional download of the IBTrACS v04r01 since-1980 CSV (about 145 MB)
               and build of the reference Parquet that the analog search uses
               (datalake_silver/_reference/), skipped when the archive has not changed;
             - gdacs_tc_archive: GDACS tropical-cyclone events, one window per month from 2015 to the last
               complete month, every page saved unmodified in data/raw/gdacs_tc_archive/; the watermark is
               the last completed month, so a second run only fetches new months.
incremental  one Bronze run, the same steps as the bronze_ingestion DAG: GDACS last 7 days and the
             IBTrACS ACTIVE file (conditional GET), validation, raw JSON in datalake_bronze/ and the run
             manifest that the Silver FileSensor waits for. In production Airflow runs this every hour.
"""
from __future__ import annotations

import argparse
import json
import logging
import sys
from datetime import date, datetime, timezone
from pathlib import Path

REPO = Path(__file__).resolve().parent
sys.path.insert(0, str(REPO / "src"))

from tcmon.config import load_sources  # noqa: E402

log = logging.getLogger("ingest")

PLAN = {
    "historical": {
        "ibtracs_since1980": ["conditional GET (ETag / Last-Modified) of ibtracs.since1980.list.v04r01.csv",
                              "parse, normalize to kt / UTC / -180..180, drop spur tracks",
                              "write datalake_silver/_reference/ibtracs_since1980.parquet + reference_stats.json"],
        "gdacs_tc_archive": ["read watermark (last completed month) from data/raw/gdacs_tc_archive/_state.json",
                             "for each month up to the last complete one: SEARCH eventlist=TC, all alert levels, "
                             "every page saved unmodified (+ .meta.json)",
                             "advance the watermark after each completed month"],
    },
    "incremental": {
        "gdacs_tc_current": ["SEARCH last 7 days, all pages", "validate", "write datalake_bronze/gdacs_tc_<ts>.json"],
        "ibtracs_active": ["conditional GET of ibtracs.ACTIVE.list.v04r01.csv (304 = nothing new)", "validate",
                           "write datalake_bronze/ibtracs_active_<ts>.json"],
        "_manifest": ["write datalake_bronze/_pending/bronze_run_<ts>.json last: the Silver FileSensor starts"],
    },
}
GDACS_ARCHIVE_START = date(2015, 1, 1)


# ------------------------------------------------------------------ historical
def historical_ibtracs(force: bool) -> dict:
    from tcmon.pipeline import reference
    info = reference.ensure(max_age_days=0 if force else 7, force=force)
    return {k: info.get(k) for k in ("available", "rebuilt", "rows", "storms", "seasons", "built_at_utc")}


def _months(start: date, end_exclusive: date):
    y, m = start.year, start.month
    while date(y, m, 1) < end_exclusive:
        first = date(y, m, 1)
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)
        yield first, date(y, m, 1)


def historical_gdacs(force: bool, since: date | None) -> dict:
    from tcmon.http_client import PoliteClient
    from tcmon.sources import gdacs

    out_root = REPO / "data" / "raw" / "gdacs_tc_archive"
    out_root.mkdir(parents=True, exist_ok=True)
    state_path = out_root / "_state.json"
    state = {} if force or not state_path.exists() else json.loads(state_path.read_text(encoding="utf-8"))
    if since:
        start = since
    elif state.get("last_completed_month"):                 # month after the watermark
        start = next(_months(date.fromisoformat(state["last_completed_month"] + "-01"), date.max))[1]
    else:
        start = GDACS_ARCHIVE_START
    this_month = datetime.now(timezone.utc).date().replace(day=1)
    client = PoliteClient(min_interval=1.0, timeout=60, max_retries=4)
    months = pages = events = 0
    for first, nxt in _months(start, this_month):
        last = date.fromordinal(nxt.toordinal() - 1)
        n_feat = 0
        for res in gdacs.fetch_window(client, first, last, out_root / f"{first:%Y}"):
            if res.status == 200 and res.path:
                pages += 1
                n_feat += len(gdacs.load_features(res.path))
            elif res.status not in (200, 204):
                raise RuntimeError(f"GDACS archive {first:%Y-%m}: HTTP {res.status}; watermark kept at "
                                   f"{state.get('last_completed_month')}")
        months += 1
        events += n_feat
        state = {"last_completed_month": f"{first:%Y-%m}",
                 "updated_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds")}
        state_path.write_text(json.dumps(state, indent=1), encoding="utf-8")
        log.info("GDACS archive %s: %s events", f"{first:%Y-%m}", n_feat)
    return {"months_fetched": months, "pages": pages, "event_records": events,
            "watermark": state.get("last_completed_month"), "folder": str(out_root.relative_to(REPO))}


# ----------------------------------------------------------------- incremental
def incremental(sources: list[str]) -> dict:
    from tcmon.pipeline import bronze, paths

    run_ts = paths.ts_string(datetime.now(timezone.utc))
    written, results = [], {}
    steps = {"gdacs_tc_current": lambda: bronze.extract_gdacs(run_ts),
             "ibtracs_active": lambda: bronze.extract_ibtracs_active(run_ts)}
    for sid in sources:
        if sid not in steps:
            results[sid] = "skipped (optional source, not part of the pipeline)"
            continue
        extracted = steps[sid]()
        report = bronze.validate(extracted)
        name = bronze.persist(extracted, report, run_ts)
        results[sid] = name or "not modified (HTTP 304): nothing new to store"
        if name:
            written.append(name)
    manifest = bronze.signal_silver(run_ts, written)
    return {"run_ts": run_ts, "files": results, "manifest": manifest}


# ------------------------------------------------------------------------ CLI
def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--mode", choices=["historical", "incremental"])
    parser.add_argument("--source", help="source id from config/sources.yaml (default: every enabled source of that mode)")
    parser.add_argument("--force", action="store_true", help="historical: ignore the watermark and download again")
    parser.add_argument("--since", help="historical GDACS: first month to fetch, YYYY-MM")
    parser.add_argument("--dry-run", action="store_true", help="print the plan without running it")
    parser.add_argument("--list-sources", action="store_true")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

    cfg = load_sources()["sources"]
    if args.list_sources:
        for sid, s in cfg.items():
            print(f"{sid:22s} {s['role']:22s} {s['format']:8s} watermark={s.get('watermark')}")
        return 0
    if not args.mode:
        parser.error("--mode is required (or use --list-sources)")

    role = args.mode
    targets = [args.source] if args.source else [k for k, v in cfg.items()
                                                  if v["role"] == role and v.get("enabled", True)]
    unknown = [t for t in targets if t not in cfg]
    if unknown:
        parser.error(f"unknown source(s): {unknown}")
    wrong = [t for t in targets if cfg[t]["role"] not in (role, f"optional_{role}")]
    if wrong:
        parser.error(f"source(s) {wrong} are not {role} sources")

    print(f"[ingest] mode={role} sources={targets}")
    for sid in targets + (["_manifest"] if role == "incremental" else []):
        for step in PLAN[role].get(sid, ["optional source: not used by the pipeline"]):
            print(f"  - {sid}: {step}")
    if args.dry_run:
        return 0

    since = date.fromisoformat(args.since + "-01") if args.since else None
    summary: dict = {}
    try:
        if role == "historical":
            for sid in targets:
                if sid == "ibtracs_since1980":
                    summary[sid] = historical_ibtracs(args.force)
                elif sid == "gdacs_tc_archive":
                    summary[sid] = historical_gdacs(args.force, since)
                else:
                    summary[sid] = "skipped (no historical loader)"
        else:
            summary = incremental(targets)
    except Exception as exc:                          # one line for the user, details in the log above
        log.exception("ingestion failed")
        print(f"[ingest] FAILED: {type(exc).__name__}: {exc}")
        return 1
    print(json.dumps(summary, indent=1, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
