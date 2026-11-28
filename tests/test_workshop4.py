"""Workshop 4: clean-state reset and cross-layer verification tools."""
import json
import shutil

import pytest

from tcmon.pipeline import bronze, paths, silver
from tcmon.tools import reset_lake, verify_pipeline

from test_workshop3 import FIX

RUN = "20261128_100000"


@pytest.fixture()
def lake(tmp_path, monkeypatch):
    monkeypatch.setenv("TCMON_DATALAKE_ROOT", str(tmp_path))
    paths.ensure_layout()
    for d in (paths.bronze_dir(), paths.silver_dir(), paths.gold_dir()):
        (d / ".gitkeep").write_text("")
    return tmp_path


def _bronze_run(run):
    names = []
    for source, fixture, ext in [(bronze.IBTRACS_SOURCE, "ibtracs_active_20261114.csv", "csv"),
                                 (bronze.GDACS_SOURCE, "gdacs_tc_current_20261114.json", "json")]:
        staged = paths.staging_dir() / f"{source}_{run}.{ext}"
        shutil.copyfile(FIX / fixture, staged)
        ex = {"source": source, "staged": [str(staged)], "not_modified": False,
              "http": [{"status": 200, "sha256": "f", "size_bytes": 1, "elapsed_s": 1.0, "headers": {}}]}
        names.append(bronze.persist(ex, bronze.validate(ex), run))
    bronze.signal_silver(run, names)
    return names


def test_reset_moves_everything_and_keeps_layout(lake):
    _bronze_run(RUN)
    (paths.gold_dir() / "governance_20261128_104000.parquet").write_bytes(b"x")
    preview = reset_lake.reset(dry_run=True)
    assert preview["files"] >= 4 and preview["by_layer"]["datalake_gold"] == 1
    out = reset_lake.reset()
    backup = lake / "datalake_backup"
    moved = [p for p in backup.rglob("*") if p.is_file() and p.name != "reset_summary.json"]
    assert len(moved) == out["files"] == preview["files"]
    assert not reset_lake.plan()                                   # lake is empty again ...
    assert (paths.gold_dir() / ".gitkeep").exists()                # ... but keeps its layout
    assert paths.pending_dir().is_dir() and paths.state_dir().is_dir()
    summary = json.loads(next(backup.rglob("reset_summary.json")).read_text())
    assert summary["files"] == out["files"]


def test_verify_flags_missing_gold(lake, capsys):
    pytest.importorskip("pyarrow")
    names = _bronze_run(RUN)
    silver.process(silver.bronze_files_of(silver.claim_batch(RUN)), RUN)
    assert len(names) == 2
    code = verify_pipeline.main()
    out = capsys.readouterr().out
    assert code == 1                                   # no Gold file yet
    assert "| Bronze | record_count equals stored records | PASS |" in out
    assert "| Silver | Parquet schema = 38-field Silver schema | PASS |" in out
    assert "| Gold | Latest governance file | FAIL |" in out
    assert list((paths.gold_dir() / "_checks").glob("integration_*.md"))
