#!/usr/bin/env python
"""Command-line entry point for TC-Analog Monitor (common technical contract).

    python ingest.py --mode historical [--start 1980-01-01 --end 2025-12-31] [--source ID] [--force]
    python ingest.py --mode incremental [--source ID]
    python ingest.py --mode status
    python ingest.py --list-sources | --dry-run

historical   initial bulk load, safe to re-run (idempotent):
             - ibtracs_since1980: conditional download of the IBTrACS v04r01 since-1980 CSV (~145 MB), build of
               the reference Parquet used by the analog search, and load of its fixes into the database
               (table event + tc_track_fix), restricted to --start/--end;
             - gdacs_tc_archive: GDACS tropical-cyclone events, one window per month (from --start, default 2015,
               or from the month after the watermark) to --end or the last complete month; every page is kept
               unmodified in data/raw/gdacs_tc_archive/ and loaded into event + tc_alert_episode.
incremental  only what appeared or changed since the previous execution: one Bronze run (GDACS last 7 days,
             IBTrACS ACTIVE with a conditional GET), Silver processing of that run, load of the new and
             changed records into the database, event matching. Prints rows_new / rows_changed.
status       watermarks, last runs, row counts and the data-health view, read from the database.

Running any mode twice in a row adds no duplicate rows: events are upserted by a provider-level key and
only rewritten when their content hash changes; files and runs already loaded are skipped.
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
                              "parse, normalize to kt / UTC / -180..180, flag spur tracks",
                              "write datalake_silver/_reference/ibtracs_since1980.parquet + reference_stats.json",
                              "upsert fixes in [start, end] into event + tc_track_fix (ingestion_run mode=historical)"],
        "gdacs_tc_archive": ["read watermark (last completed month) from data/raw/gdacs_tc_archive/_state.json",
                             "for each month in range: SEARCH eventlist=TC, all alert levels, every page saved "
                             "unmodified; advance the watermark after each completed month",
                             "validate (quarantine -> rejected_record), upsert into event + tc_alert_episode"],
        "_db": ["match GDACS episodes to IBTrACS storms (event_group), update ingestion_state"],
    },
    "incremental": {
        "gdacs_tc_current": ["SEARCH last 7 days, all pages", "validate", "write datalake_bronze/gdacs_tc_<ts>.json"],
        "ibtracs_active": ["conditional GET of ibtracs.ACTIVE.list.v04r01.csv (304 = nothing new)", "validate",
                           "write datalake_bronze/ibtracs_active_<ts>.json"],
        "_db": ["Silver: clean, deduplicate against earlier batches, write Parquet",
                "upsert new/changed records into the database, quarantine, event matching, Gold tables"],
    },
}
GDACS_ARCHIVE_START = date(2015, 1, 1)


# ------------------------------------------------------------------ historical
def historical_ibtracs(force: bool, start: str | None, end: str | None) -> dict:
    from tcmon.pipeline import reference
    from tcmon.warehouse import db, load
    info = reference.ensure(max_age_days=0 if force else 7, force=force)
    out = {k: info.get(k) for k in ("rebuilt", "rows", "storms", "seasons")}
    db.ensure_database()
    with db.connect() as conn, conn.cursor() as cur:
        load.sync_sources(cur)
        out["database"] = load.load_reference(cur, start or "1980-01-01", end)
    return out


def _months(start: date, end_exclusive: date):
    y, m = start.year, start.month
    while date(y, m, 1) < end_exclusive:
        first = date(y, m, 1)
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)
        yield first, date(y, m, 1)


def historical_gdacs(force: bool, since: date | None, until: date | None = None) -> dict:
    """Download the GDACS archive month by month (resumable). Returns what was fetched."""
    from tcmon.http_client import PoliteClient
    from tcmon.sources import gdacs
    from tcmon.warehouse.load import archive_dir

    out_root = archive_dir()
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
    stop = min(this_month, next(_months(until.replace(day=1), date.max))[1]) if until else this_month
    client = PoliteClient(min_interval=1.0, timeout=60, max_retries=4)
    months = pages = events = 0
    for first, nxt in _months(start, stop):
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
        if first.strftime("%Y-%m") > state.get("last_completed_month", ""):
            state = {"last_completed_month": f"{first:%Y-%m}",
                     "updated_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds")}
            state_path.write_text(json.dumps(state, indent=1), encoding="utf-8")
        log.info("GDACS archive %s: %s events", f"{first:%Y-%m}", n_feat)
    return {"months_fetched": months, "pages": pages, "event_records": events,
            "watermark": state.get("last_completed_month"), "folder": "data/raw/gdacs_tc_archive"}


def historical_gdacs_load() -> dict:
    from tcmon.warehouse import db, load
    db.ensure_database()
    with db.connect() as conn, conn.cursor() as cur:
        load.sync_sources(cur)
        return load.load_gdacs_archive(cur)


# ----------------------------------------------------------------- incremental
def incremental(sources: list[str], process: bool = True) -> dict:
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
    out = {"run_ts": run_ts, "files": results, "manifest": manifest}
    if process and manifest:
        out.update(process_and_load(run_ts))
    return out


def process_and_load(run_ts: str) -> dict:
    """Silver processing of the pending Bronze batch, then the database load."""
    from tcmon.pipeline import silver
    from tcmon.warehouse import load
    manifests = silver.claim_batch(run_ts)            # claims the manifest so the Silver DAG does not redo it
    files = silver.bronze_files_of(manifests)
    out: dict = {}
    if files:
        lineage = silver.process(files, max([run_ts] + [m.stem.removeprefix("bronze_run_") for m in manifests]))
        out["silver"] = {k: lineage.get(k) for k in ("silver_file", "rows", "rejected", "dedup")}
    out["database"] = load.sync_all()
    return out


# ---------------------------------------------------------------------- status
def status() -> dict:
    from tcmon.warehouse import db
    db.ensure_database()
    with db.connect() as conn, conn.cursor() as cur:
        def rows(sql):
            cur.execute(sql)
            cols = [d[0] for d in cur.description]
            return [dict(zip(cols, r)) for r in cur.fetchall()]
        counts = rows("""SELECT 'event' AS table_name, count(*) AS rows FROM event
                         UNION ALL SELECT 'tc_track_fix', count(*) FROM tc_track_fix
                         UNION ALL SELECT 'tc_alert_episode', count(*) FROM tc_alert_episode
                         UNION ALL SELECT 'event_group', count(*) FROM event_group
                         UNION ALL SELECT 'storms (groups)', count(DISTINCT group_id) FROM event_group
                         UNION ALL SELECT 'rejected_record', count(*) FROM rejected_record
                         UNION ALL SELECT 'ingestion_run', count(*) FROM ingestion_run""")
        health = rows("""SELECT source_id, left(coalesce(watermark, '-'), 22) AS watermark, hours_since_success,
                                last_run_key, last_status,
                                runs_24h, failed_24h, events, rejected_total FROM v_data_health ORDER BY source_id""")
        runs = rows("""SELECT run_key, source_id, mode, status, coalesce(rows_in, 0) AS rows_in,
                              coalesce(rows_new, 0) AS rows_new, coalesce(rows_changed, 0) AS rows_changed,
                              coalesce(rows_rejected, 0) AS rows_rejected
                       FROM ingestion_run ORDER BY run_key DESC, source_id LIMIT 8""")
        ev = rows("SELECT evaluated_at, params, metrics FROM match_evaluation ORDER BY evaluation_id DESC LIMIT 1")
    return {"row_counts": counts, "sources": health, "last_runs": runs, "matching": ev[0] if ev else None}


def _print_table(rows: list[dict]) -> None:
    if not rows:
        print("  (none)")
        return
    cols = list(rows[0])
    width = {c: max(len(c), *(len(str(r[c])) for r in rows)) for c in cols}
    print("  " + "  ".join(c.ljust(width[c]) for c in cols))
    for r in rows:
        print("  " + "  ".join(str("" if r[c] is None else r[c]).ljust(width[c]) for c in cols))


# ------------------------------------------------------------------------- CLI
def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--mode", choices=["historical", "incremental", "status"])
    parser.add_argument("--source", help="source id from config/sources.yaml (default: every enabled source of that mode)")
    parser.add_argument("--start", help="historical: first day, YYYY-MM-DD (IBTrACS default 1980-01-01, GDACS 2015-01-01 "
                                        "or the month after the watermark)")
    parser.add_argument("--end", help="historical: last day, YYYY-MM-DD (default: today / last complete month)")
    parser.add_argument("--force", action="store_true", help="historical: ignore watermarks and download again")
    parser.add_argument("--since", help="historical GDACS: first month, YYYY-MM (same as --start)")
    parser.add_argument("--no-process", action="store_true", help="incremental: Bronze only, leave Silver to Airflow")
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

    if args.mode == "status":
        if args.dry_run:
            print("[ingest] mode=status: read v_data_health, ingestion_run, row counts")
            return 0
        try:
            st = status()
        except Exception as exc:
            print(f"[ingest] database not reachable: {type(exc).__name__}: {exc}")
            return 1
        for title, key in (("Row counts", "row_counts"), ("Sources (watermark, last run, health)", "sources"),
                           ("Last runs", "last_runs")):
            print(f"\n{title}")
            _print_table(st[key])
        if st["matching"]:
            print("\nEvent matching (last evaluation)")
            metrics = st["matching"]["metrics"]
            print("  " + (metrics if isinstance(metrics, str) else json.dumps(metrics, default=str)))
        return 0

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
    for sid in targets + ["_db"]:
        for step in PLAN[role].get(sid, ["optional source: not used by the pipeline"]):
            print(f"  - {sid}: {step}")
    if args.dry_run:
        return 0

    start = args.start or (args.since + "-01" if args.since else None)
    since = date.fromisoformat(start).replace(day=1) if start else None
    until = date.fromisoformat(args.end) if args.end else None
    summary: dict = {}
    try:
        if role == "historical":
            for sid in targets:
                if sid == "ibtracs_since1980":
                    summary[sid] = historical_ibtracs(args.force, start, args.end)
                elif sid == "gdacs_tc_archive":
                    summary[sid] = historical_gdacs(args.force, since, until)
                    summary[sid]["database"] = historical_gdacs_load()
            from tcmon.warehouse import load
            summary["database_sync"] = load.sync_all()
        else:
            summary = incremental(targets, process=not args.no_process)
    except Exception as exc:                          # one line for the user, details in the log above
        log.exception("ingestion failed")
        print(f"[ingest] FAILED: {type(exc).__name__}: {exc}")
        return 1
    print(json.dumps(summary, indent=1, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
