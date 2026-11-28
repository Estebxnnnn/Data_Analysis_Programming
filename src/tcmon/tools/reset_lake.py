"""Bring the data lake back to a clean state before an end-to-end run (Workshop 4).

Nothing is deleted: every data file of Bronze, Silver and Gold (including the run
state, the error bodies and the historical reference) is MOVED to
datalake_backup/<UTC timestamp>/, keeping the folder structure. Placeholder files
(.gitkeep) stay where they are, so the lake layout is intact.

After the reset the next runs behave as on a fresh clone: IBTrACS ACTIVE is downloaded
again (no stored validators), the 1980-2025 reference is rebuilt by the first Gold run,
and Silver and Gold start from empty folders. The Airflow metadata database is not
touched, so the DAG run history stays visible in the UI.

Run it inside the scheduler container, ideally with the three DAGs paused:
    docker compose exec airflow-scheduler python -m tcmon.tools.reset_lake --yes
    docker compose exec airflow-scheduler python -m tcmon.tools.reset_lake --dry-run
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
from datetime import datetime, timezone
from pathlib import Path

from ..pipeline import paths

KEEP = {".gitkeep"}
LAYERS = ("datalake_bronze", "datalake_silver", "datalake_gold")


def backup_root() -> Path:
    return Path(os.getenv("TCMON_BACKUP_ROOT", str(paths.datalake_root() / "datalake_backup")))


def plan() -> list[Path]:
    """Every file that the reset would move."""
    files = []
    for layer in LAYERS:
        root = paths.datalake_root() / layer
        if root.exists():
            files += [f for f in sorted(root.rglob("*")) if f.is_file() and f.name not in KEEP]
    return files


def reset(dry_run: bool = False) -> dict:
    files = plan()
    stamp = datetime.now(timezone.utc).strftime(paths.TS_FORMAT)
    target = backup_root() / stamp
    summary = {"backup": str(target), "files": len(files),
               "bytes": sum(f.stat().st_size for f in files), "dry_run": dry_run, "by_layer": {}}
    for layer in LAYERS:
        summary["by_layer"][layer] = sum(1 for f in files if f.relative_to(paths.datalake_root()).parts[0] == layer)
    if dry_run:
        return summary
    for f in files:
        dest = target / f.relative_to(paths.datalake_root())
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.move(str(f), str(dest))
    # remove folders left empty, except the lake layout itself (recreated with .gitkeep below)
    for layer in LAYERS:
        root = paths.datalake_root() / layer
        for d in sorted((p for p in root.rglob("*") if p.is_dir()), key=lambda p: len(p.parts), reverse=True):
            if not any(d.iterdir()):
                d.rmdir()
    paths.ensure_layout()
    (target / "reset_summary.json").write_text(json.dumps(summary, indent=1), encoding="utf-8")
    return summary


if __name__ == "__main__":  # pragma: no cover
    ap = argparse.ArgumentParser(description="Move the lake contents to datalake_backup/ (clean state).")
    ap.add_argument("--yes", action="store_true", help="really move the files")
    ap.add_argument("--dry-run", action="store_true", help="only report what would be moved")
    a = ap.parse_args()
    if not (a.yes or a.dry_run):
        ap.error("use --dry-run to preview or --yes to reset")
    out = reset(dry_run=a.dry_run)
    print(json.dumps(out, indent=1))
    if not a.dry_run:
        print(f"Lake reset. Previous contents in {out['backup']}")
