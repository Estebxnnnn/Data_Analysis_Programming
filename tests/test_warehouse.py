"""Final delivery: canonical model, idempotent loads and event matching.

Unit tests run anywhere. The database tests need psycopg2 and a PostgreSQL server; they use a
separate database (<TCMON_DB_URL>_test) so they never touch the real one. In the Airflow container:
    docker compose run --rm --no-deps -v "<repo>:/work" -w /work airflow-scheduler \\
        python -m pytest -p no:cacheprovider tests/test_warehouse.py
"""
from __future__ import annotations

import os

import numpy as np
import pandas as pd
import pytest

from tcmon.pipeline.schema import COLUMNS
from tcmon.warehouse import load, matching

T0 = pd.Timestamp("2026-11-24 06:00", tz="UTC")


def silver_rows(n=4, wind0=40.0, sid="2026320S11172", name="XAVIER", bronze="ibtracs_active_20261128_155654.json"):
    rows = []
    for k in range(n):
        rows.append(dict(event_id=f"x{k}", source="ibtracs_active", event_type="tc_track_fix", storm_id=sid,
                         storm_name=name, storm_name_raw=name, is_unnamed=False, basin="SP",
                         timestamp_utc=T0 + pd.Timedelta(hours=3 * k), latitude=-12.0 + 0.2 * k,
                         longitude=-170.0 - 0.3 * k, wind_kt=wind0 + k, wind_avg_period="1-min", sshs_category=0,
                         pressure_hpa=990.0, peak_wind_kt=np.nan, nature="TS", track_type="main",
                         is_provisional=True, is_spur=False, storm_speed_kt=7.0, storm_dir_deg=300.0,
                         dist2land_km=200.0, bronze_file=bronze))
    return rows


def alert_rows(eid="1001234", name="XAVIER", episodes=(21, 22), lat=-11.8, lon=-170.4):
    return [dict(event_id=f"g{e}", source="gdacs_tc", event_type="tc_alert_episode", storm_id=eid, storm_name=name,
                 storm_name_raw=name, is_unnamed=name is None, basin="UN", timestamp_utc=T0 + pd.Timedelta(hours=6 * j),
                 latitude=lat, longitude=lon, wind_kt=np.nan, wind_avg_period="unknown", peak_wind_kt=120.0,
                 alert_level="Green", alert_score=1.0, is_current=True, gdacs_episode_id=e, is_provisional=False,
                 is_spur=False, bronze_file="gdacs_tc_20261128_155654.json") for j, e in enumerate(episodes)]


def frame(rows):
    df = pd.DataFrame(rows)
    for c in COLUMNS:
        if c not in df:
            df[c] = None
    return df[COLUMNS]


# ------------------------------------------------------------------ unit tests
def test_event_ids_are_provider_level_and_hash_is_stable():
    ev, fix, alert = load.canonical_from_silver(frame(silver_rows() + alert_rows()))
    assert ev["event_id"].str.startswith("IB:2026320S11172:").sum() == 4
    assert set(ev.loc[ev["event_type"] == "tc_alert_episode", "event_id"]) == {"GD:1001234:21", "GD:1001234:22"}
    assert len(fix) == 4 and len(alert) == 2 and ev["content_hash"].notna().all()
    # the same fix arriving alone, from another file, gets the same hash (no false "changed")
    ev2, _, _ = load.canonical_from_silver(frame(silver_rows(bronze="ibtracs_active_20261129_000000.json")))
    h1 = ev.set_index("event_id")["content_hash"]
    h2 = ev2.set_index("event_id")["content_hash"]
    assert (h1.loc[h2.index] == h2).all()
    ev3, _, _ = load.canonical_from_silver(frame(silver_rows(wind0=41.0)))
    assert (ev3.set_index("event_id")["content_hash"] != h2).all()


def test_matching_rule_time_distance_and_name():
    alerts = pd.DataFrame({"event_id": ["a1", "a2", "a3"], "gdacs_event_id": [1, 1, 2],
                           "ts": [T0, T0 + pd.Timedelta(hours=48), T0], "latitude": [-12.1, -30.0, 15.0],
                           "longitude": [-170.1, -150.0, 130.0], "storm_name": ["XAVIER", "XAVIER", None]})
    fixes = pd.DataFrame({"sid": ["S1", "S1", "S2"], "ts": [T0, T0 + pd.Timedelta(hours=3), T0],
                          "latitude": [-12.0, -12.2, -14.0], "longitude": [-170.0, -170.3, -171.0],
                          "storm_name": ["XAVIER", "XAVIER", "OTHER"]})
    res = matching.match(alerts, fixes, {"max_hours": 6, "max_km": 300, "name_bonus": 0.5}).set_index("event_id")
    assert res.loc["a1", "group_id"] == "TC:S1" and res.loc["a1", "rule"] == "time_distance_name"
    assert res.loc["a1", "distance_km"] < 20
    assert res.loc["a2", "group_id"] == "TC:S1" and res.loc["a2", "rule"] == "gdacs_event"   # same GDACS event
    assert res.loc["a3", "group_id"] == "GDACS:2" and res.loc["a3", "rule"] == "unmatched"
    ev = matching.evaluate(res.reset_index(), alerts, fixes)
    assert ev["matched"] == 2 and ev["name_agreement_pct"] == 100.0


def test_matching_distance_threshold_is_a_parameter():
    alerts = pd.DataFrame({"event_id": ["a"], "gdacs_event_id": [9], "ts": [T0], "latitude": [-12.0],
                           "longitude": [-167.0], "storm_name": [None]})          # ~330 km east of the fix
    fixes = pd.DataFrame({"sid": ["S1"], "ts": [T0], "latitude": [-12.0], "longitude": [-170.0],
                          "storm_name": ["X"]})
    assert matching.match(alerts, fixes, {"max_hours": 6, "max_km": 300, "name_bonus": 0.5})["rule"][0] == "unmatched"
    assert matching.match(alerts, fixes, {"max_hours": 6, "max_km": 400, "name_bonus": 0.5})["rule"][0] == "time_distance"


# -------------------------------------------------------------- database tests
def _test_url():
    url = os.getenv("TCMON_DB_URL")
    if not url:
        return None
    base, _, query = url.partition("?")
    return base.rstrip("/") + "_test" + (("?" + query) if query else "")


@pytest.fixture(scope="module")
def cur():
    pytest.importorskip("psycopg2")
    url = _test_url()
    if not url:
        pytest.skip("TCMON_DB_URL not set")
    from tcmon.warehouse import db
    try:
        db.ensure_database(url)
    except Exception as exc:                                  # server not reachable
        pytest.skip(f"PostgreSQL not reachable: {exc}")
    with db.connect(url) as conn, conn.cursor() as c:
        c.execute("TRUNCATE event, ingestion_run, rejected_record, match_evaluation, loaded_file CASCADE")
        load.sync_sources(c)
        yield c


def test_upsert_is_idempotent_and_detects_changes(cur):
    run = load.start_run(cur, "ibtracs_active", "incremental", "20261128_155654")
    ev, fix, alert = load.canonical_from_silver(frame(silver_rows() + alert_rows()))
    assert load.upsert_events(cur, ev, fix, alert, run) == (6, 0)
    assert load.upsert_events(cur, ev, fix, alert, run) == (0, 0)          # same records again: nothing
    ev2, fix2, alert2 = load.canonical_from_silver(frame(silver_rows(n=5, wind0=41.0)))
    assert load.upsert_events(cur, ev2, fix2, alert2, run) == (1, 4)       # 1 new fix, 4 revised
    cur.execute("SELECT count(*), count(DISTINCT event_id) FROM event")
    n, d = cur.fetchone()
    assert int(n) == int(d) == 7


def test_runs_are_unique_and_matching_is_stored(cur):
    a = load.start_run(cur, "gdacs_tc_current", "incremental", "20261128_160000")
    b = load.start_run(cur, "gdacs_tc_current", "incremental", "20261128_160000")
    assert a == b
    metrics = matching.match_and_store(cur)
    assert metrics["matched"] == 2
    cur.execute("SELECT group_id FROM event_group WHERE event_id LIKE 'GD:%' GROUP BY group_id")
    assert [r[0] for r in cur.fetchall()] == ["TC:2026320S11172"]
    cur.execute("SELECT count(*) FROM v_data_health")
    assert int(cur.fetchone()[0]) >= 4


def test_archive_does_not_overwrite_live_fixes(cur):
    """The weekly archive copy of a running storm must not undo the newer ACTIVE fix (no flip-flop)."""
    ref = pd.DataFrame({"sid": ["2026320S11172"], "season": [2026], "basin": ["SP"], "name": ["XAVIER"],
                        "iso_time": [T0], "lat": [-12.5], "lon": [-170.0], "wind_kt": [35.0],
                        "wind_avg_period": ["1-min"], "pressure_hpa": [995.0], "sshs_category": [0], "nature": ["TS"],
                        "track_type": ["PROVISIONAL"], "is_spur": [False], "dist2land_km": [200.0],
                        "storm_speed_kt": [7.0], "storm_dir_deg": [300.0]})
    run = load.start_run(cur, "ibtracs_since1980", "historical", "20261202_000000")
    ev, fix, alert = load.canonical_from_reference(ref, "ibtracs_since1980.parquet")
    assert load.upsert_events(cur, ev, fix, alert, run) == (0, 0)     # the fix exists from ACTIVE: untouched
