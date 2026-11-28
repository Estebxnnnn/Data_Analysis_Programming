"""Cross-layer verification of the medallion pipeline (Workshop 4).

Checks that Bronze, Silver and Gold are consistent and traceable to each other, and
that the Gold files are complete enough for the two dashboards. It reads files only
(no Spark, no network) and prints a PASS/WARN/FAIL table; the same table is saved
as Markdown in datalake_gold/_checks/integration_<UTC timestamp>.md (the underscore
keeps it out of every Parquet reader).

    docker compose exec airflow-scheduler python -m tcmon.tools.verify_pipeline

Exit code 1 if any check FAILS, so it can be used in a script or a CI job.
"""
from __future__ import annotations

import json
import sys
from datetime import datetime, timezone

import pandas as pd

from ..gold import inventory
from ..pipeline import paths

STORY_SECTIONS_REQUIRED = ("current_status", "intensity_track", "analogs", "analog_tracks", "narrative")
GOV_KPIS_REQUIRED = ("C1", "U1", "F1", "E3", "E5", "V10")


class Report:
    def __init__(self) -> None:
        self.rows: list[tuple[str, str, str, str]] = []

    def add(self, layer: str, check: str, ok: bool | None, detail: str) -> None:
        status = "PASS" if ok else ("WARN" if ok is None else "FAIL")
        self.rows.append((layer, check, status, detail))

    @property
    def failed(self) -> bool:
        return any(r[2] == "FAIL" for r in self.rows)

    def markdown(self) -> str:
        head = "| Layer | Check | Result | Detail |\n| --- | --- | --- | --- |\n"
        return head + "\n".join(f"| {a} | {b} | {c} | {d} |" for a, b, c, d in self.rows) + "\n"


def latest_gold(kind: str):
    files = sorted(paths.gold_dir().glob(f"{kind}_????????_??????.parquet"))
    return files[-1] if files else None


def check_bronze(r: Report) -> list[dict]:
    brz = inventory.bronze_inventory()
    r.add("Bronze", "Bronze files present", bool(brz), f"{len(brz)} files")
    bad = []
    for b in brz:
        env = json.loads((paths.bronze_dir() / b["file"]).read_text(encoding="utf-8"))
        n = len(env.get("records") or [])
        if n != b["record_count"]:
            bad.append(b["file"])
    r.add("Bronze", "record_count equals stored records", not bad, f"{len(bad)} mismatching" + (f": {bad[:3]}" if bad else ""))
    pending = sorted(paths.pending_dir().glob("bronze_run_*.json"))
    old = [p.name for p in pending
           if (datetime.now(timezone.utc) - datetime.fromtimestamp(p.stat().st_mtime, timezone.utc)).total_seconds() > 1800]
    r.add("Bronze", "No run manifest waiting > 30 min in _pending/", not old, f"{len(pending)} pending, {len(old)} older than 30 min")
    r.add("Bronze", "No error body left in _staging/", not list(paths.staging_dir().glob("*.http[0-9][0-9][0-9]")),
          f"{len(list(paths.errors_dir().glob('*.http[0-9][0-9][0-9]')))} error bodies archived in _errors/")
    return brz


def check_silver(r: Report, brz: list[dict]) -> pd.DataFrame:
    man = pd.DataFrame(inventory.silver_manifest())
    files = inventory.silver_file_checks()
    r.add("Silver", "Silver runs recorded in _manifest.jsonl", not man.empty, f"{len(man)} runs, {len(files)} Parquet files")
    if man.empty:
        return man
    listed = set(man["silver_file"].dropna())
    on_disk = {f["file"] for f in files}
    r.add("Silver", "Every manifest file exists on disk", listed <= on_disk, f"{len(listed - on_disk)} missing")
    r.add("Silver", "Every Parquet file is in the manifest", on_disk <= listed, f"{len(on_disk - listed)} unlisted")
    r.add("Silver", "Parquet schema = 38-field Silver schema", all(f["schema_ok"] for f in files),
          f"{sum(not f['schema_ok'] for f in files)} non-conforming")
    rows_ok = all(f["rows"] == int(man.loc[man.silver_file == f["file"], "rows"].iloc[0])
                  for f in files if f["file"] in listed)
    r.add("Silver", "Row counts match the manifest", rows_ok, "")
    brz_names = {b["file"] for b in brz}
    lineage = inventory.silver_lineage()
    orphan = [x["bronze_file"] for x in lineage if x["bronze_file"] not in brz_names]
    r.add("Silver", "Lineage points to existing Bronze files", not orphan, f"{len(orphan)} missing Bronze inputs")
    named_early = (man["run_time_utc"] < man["newest_bronze_time_utc"]).sum()
    r.add("Silver", "No Silver run named before its newest Bronze input", None if named_early else True,
          f"{named_early} runs (history before the Workshop 3 fix is reported, not failed)")
    claimed = {p.name for p in paths.claimed_dir().rglob("bronze_run_*.json")}
    unclaimed_runs = {b["run_ts"] for b in brz} - {n.removeprefix("bronze_run_").removesuffix(".json") for n in claimed}
    r.add("Silver", "Every Bronze run was claimed by Silver", None if unclaimed_runs else True,
          f"{len(unclaimed_runs)} not yet claimed (normal for the newest run)")
    return man


def check_gold(r: Report, man: pd.DataFrame) -> None:
    from ..gold.governance import KPI_COLUMNS
    from ..gold.storytelling import STORY_COLUMNS
    g, s = latest_gold("governance"), latest_gold("storytelling")
    r.add("Gold", "Latest governance file", g is not None, g.name if g else "none")
    r.add("Gold", "Latest storytelling file", s is not None, s.name if s else "none")
    if g is None or s is None:
        return
    r.add("Gold", "Both latest files come from the same Gold run", g.stem.split("_", 1)[1] == s.stem.split("_", 1)[1],
          f"{g.stem.split('_', 1)[1]} / {s.stem.split('_', 1)[1]}")
    gov, story = pd.read_parquet(g), pd.read_parquet(s)
    r.add("Gold", "Governance columns", list(gov.columns) == KPI_COLUMNS + ["gold_run_ts", "computed_at_utc"], f"{len(gov.columns)} columns")
    r.add("Gold", "Storytelling columns", list(story.columns) == STORY_COLUMNS + ["gold_run_ts", "computed_at_utc"], f"{len(story.columns)} columns")
    missing_k = [k for k in GOV_KPIS_REQUIRED if k not in set(gov["kpi_id"])]
    r.add("Gold", "KPIs used by the governance dashboard", not missing_k, f"missing {missing_k}" if missing_k else f"{gov.kpi_id.nunique()} KPI ids, {len(gov)} values")
    missing_s = [x for x in STORY_SECTIONS_REQUIRED if x not in set(story["section"])]
    r.add("Gold", "Sections used by the storytelling dashboard", not missing_s,
          f"missing {missing_s}" if missing_s else f"{story.section.nunique()} sections, {story.storm_id.nunique()} storms")
    f1 = gov.loc[gov.kpi_id == "F1", "value"]
    r.add("Gold", "Silver schema compliance (KPI F1) = 100 %", bool(len(f1)) and float(f1.iloc[0]) == 100.0,
          f"{float(f1.iloc[0]) if len(f1) else 'n/a'} %")
    if not man.empty:
        newest_silver = pd.to_datetime(man["processed_at_utc"], utc=True).max()
        computed = pd.to_datetime(gov["computed_at_utc"].iloc[0], utc=True)
        r.add("Gold", "Gold computed after the newest Silver run", computed >= newest_silver,
              f"Gold {computed:%Y-%m-%d %H:%M} UTC, Silver {newest_silver:%Y-%m-%d %H:%M} UTC")
    nulls = story.loc[story.section == "current_status", "storm_id"].isna().sum()
    r.add("Gold", "Every current storm has an id", nulls == 0, "")


def main() -> int:
    r = Report()
    brz = check_bronze(r)
    man = check_silver(r, brz)
    check_gold(r, man)
    stamp = datetime.now(timezone.utc).strftime(paths.TS_FORMAT)
    md = f"# Integration check {stamp} UTC\n\n" + r.markdown()
    out = paths.gold_dir() / "_checks" / f"integration_{stamp}.md"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(md, encoding="utf-8")
    print(md)
    print(f"Saved to {out}")
    return 1 if r.failed else 0


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
