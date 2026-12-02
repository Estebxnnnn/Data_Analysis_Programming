"""Final delivery: ingest.py runs the historical and incremental loads (no network: sources are faked)."""
from __future__ import annotations

import json
from datetime import date
from types import SimpleNamespace

import pytest

ingest = pytest.importorskip("ingest")


def test_months_cover_every_month_once():
    months = list(ingest._months(date(2015, 11, 1), date(2016, 3, 1)))
    assert [m[0] for m in months] == [date(2015, 11, 1), date(2015, 12, 1), date(2016, 1, 1), date(2016, 2, 1)]
    assert months[1][1] == date(2016, 1, 1)


def test_wrong_role_is_rejected():
    with pytest.raises(SystemExit):
        ingest.main(["--mode", "historical", "--source", "ibtracs_active"])


def test_gdacs_archive_resumes_from_watermark(tmp_path, monkeypatch):
    from tcmon.sources import gdacs

    monkeypatch.setenv("TCMON_DATALAKE_ROOT", str(tmp_path))
    calls = []

    def fake_window(client, first, last, out_dir, max_pages=50):
        calls.append(first)
        out_dir.mkdir(parents=True, exist_ok=True)
        p = out_dir / f"gdacs_tc_{first}_{last}_p01.json"
        p.write_text(json.dumps({"features": [{"id": 1}, {"id": 2}]}), encoding="utf-8")
        yield SimpleNamespace(status=200, path=str(p))
        yield SimpleNamespace(status=204, path=None)

    monkeypatch.setattr(gdacs, "fetch_window", fake_window)
    first = ingest.historical_gdacs(force=False, since=date(2026, 9, 1))
    assert first["months_fetched"] >= 1 and first["event_records"] == 2 * first["months_fetched"]
    state = json.loads((tmp_path / "data/raw/gdacs_tc_archive/_state.json").read_text())
    assert state["last_completed_month"] == first["watermark"]
    calls.clear()
    again = ingest.historical_gdacs(force=False, since=None)     # nothing new until the next month ends
    assert again["months_fetched"] == 0 and calls == []


def test_status_dry_run():
    assert ingest.main(["--mode", "status", "--dry-run"]) == 0


def test_historical_dry_run_accepts_dates():
    assert ingest.main(["--mode", "historical", "--start", "2020-01-01", "--end", "2020-12-31", "--dry-run"]) == 0


def test_incremental_writes_bronze_and_manifest(monkeypatch):
    from tcmon.pipeline import bronze

    stored = []
    monkeypatch.setattr(bronze, "extract_gdacs", lambda ts: {"source": "gdacs_tc"})
    monkeypatch.setattr(bronze, "extract_ibtracs_active", lambda ts: {"source": "ibtracs_active", "not_modified": True})
    monkeypatch.setattr(bronze, "validate", lambda e: {"ok": True})
    monkeypatch.setattr(bronze, "persist", lambda e, r, ts: "" if e.get("not_modified") else f"{e['source']}_{ts}.json")
    monkeypatch.setattr(bronze, "signal_silver", lambda ts, files: stored.extend(files) or f"bronze_run_{ts}.json")
    out = ingest.incremental(["gdacs_tc_current", "ibtracs_active"], process=False)
    assert stored == [f"gdacs_tc_{out['run_ts']}.json"]
    assert "not modified" in out["files"]["ibtracs_active"]
    assert out["manifest"] == f"bronze_run_{out['run_ts']}.json"
