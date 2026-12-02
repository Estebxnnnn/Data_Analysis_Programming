"""Event identification across sources: which IBTrACS storm does a GDACS alert episode describe?

Rule (parameters in config/matching.yaml, overridable with environment variables):
  1. candidates = IBTrACS fixes within +/- MAX_HOURS of the alert time (best-track fixes are 3-hourly);
  2. for every candidate storm keep its fix closest in time; it must lie within MAX_KM (great circle)
     of the alert position;
  3. score = distance / MAX_KM + |time difference| / MAX_HOURS - NAME_BONUS if the normalized names agree;
     the storm with the lowest score wins;
  4. the episodes of one GDACS event that found no candidate inherit the storm most of the event's other
     episodes matched (rule "gdacs_event"), because GDACS keeps one eventid for the whole storm;
  5. anything left is its own group, GDACS:<eventid> (rule "unmatched").
IBTrACS fixes belong to their own SID (rule "sid"). The name is a tie-breaker, not a requirement: GDACS
often publishes a storm before it is named, or under a different spelling.

Evaluation (stored in match_evaluation): agreement of the rule with the storm names, where both sources
name the storm, and the share of alerts matched.
"""
from __future__ import annotations

import json
import logging
import os
from pathlib import Path

import numpy as np
import pandas as pd

log = logging.getLogger(__name__)
CONFIG = Path(__file__).resolve().parents[3] / "config" / "matching.yaml"


def params() -> dict:
    base = {"max_hours": 6.0, "max_km": 300.0, "name_bonus": 0.5}
    if CONFIG.exists():
        import yaml
        base.update({k: float(v) for k, v in (yaml.safe_load(CONFIG.read_text(encoding="utf-8")) or {}).items()
                     if k in base})
    for k in base:
        env = os.getenv(f"TCMON_MATCH_{k.upper()}")
        if env:
            base[k] = float(env)
    return base


def haversine_km(lat1, lon1, lat2, lon2):
    lat1, lon1, lat2, lon2 = map(np.radians, (lat1, lon1, lat2, lon2))
    a = np.sin((lat2 - lat1) / 2) ** 2 + np.cos(lat1) * np.cos(lat2) * np.sin((lon2 - lon1) / 2) ** 2
    return 6371.0 * 2 * np.arcsin(np.sqrt(np.clip(a, 0, 1)))


def match(alerts: pd.DataFrame, fixes: pd.DataFrame, p: dict | None = None) -> pd.DataFrame:
    """alerts: event_id, gdacs_event_id, ts, latitude, longitude, storm_name
       fixes:  sid, ts, latitude, longitude, storm_name
       -> event_id, group_id, rule, time_diff_h, distance_km, name_match"""
    p = p or params()
    cols = ["event_id", "group_id", "rule", "time_diff_h", "distance_km", "name_match"]
    if alerts.empty:
        return pd.DataFrame(columns=cols)
    fx = fixes.sort_values("ts").reset_index(drop=True)
    f_ts = pd.to_datetime(fx["ts"], utc=True).values.astype("datetime64[s]").astype("int64")
    f_lat, f_lon = fx["latitude"].to_numpy(float), fx["longitude"].to_numpy(float)
    f_sid, f_name = fx["sid"].astype(str).to_numpy(), fx["storm_name"].astype("string").fillna("").to_numpy()
    win = int(p["max_hours"] * 3600)
    out = []
    for a in alerts.itertuples(index=False):
        t = int(pd.Timestamp(a.ts).timestamp())
        lo, hi = np.searchsorted(f_ts, t - win, "left"), np.searchsorted(f_ts, t + win, "right")
        best = None
        if hi > lo:
            dt = np.abs(f_ts[lo:hi] - t) / 3600.0
            dist = haversine_km(a.latitude, a.longitude, f_lat[lo:hi], f_lon[lo:hi])
            cand = pd.DataFrame({"sid": f_sid[lo:hi], "name": f_name[lo:hi], "dt": dt, "dist": dist})
            cand = cand.sort_values("dt").drop_duplicates("sid")          # closest fix in time per storm
            cand = cand[cand["dist"] <= p["max_km"]]
            if len(cand):
                name = a.storm_name if isinstance(a.storm_name, str) and a.storm_name else None
                cand["name_match"] = (cand["name"] == name) if name else False
                cand["score"] = cand["dist"] / p["max_km"] + cand["dt"] / p["max_hours"] \
                    - p["name_bonus"] * cand["name_match"]
                best = cand.sort_values("score").iloc[0]
        if best is not None:
            out.append((a.event_id, f"TC:{best['sid']}", "time_distance_name" if best["name_match"] else "time_distance",
                        round(float(best["dt"]), 2), round(float(best["dist"]), 1), bool(best["name_match"])))
        else:
            out.append((a.event_id, None, None, None, None, None))
    res = pd.DataFrame(out, columns=cols)
    # step 4: propagate within one GDACS event
    res["gdacs_event_id"] = alerts["gdacs_event_id"].astype(str).values
    majority = res.dropna(subset=["group_id"]).groupby("gdacs_event_id")["group_id"] \
        .agg(lambda s: s.value_counts().index[0])
    miss = res["group_id"].isna() & res["gdacs_event_id"].isin(majority.index)
    res.loc[miss, "group_id"] = res.loc[miss, "gdacs_event_id"].map(majority)
    res.loc[miss, "rule"] = "gdacs_event"
    left = res["group_id"].isna()
    res.loc[left, "group_id"] = "GDACS:" + res.loc[left, "gdacs_event_id"]
    res.loc[left, "rule"] = "unmatched"
    return res[cols]


def evaluate(res: pd.DataFrame, alerts: pd.DataFrame, fixes: pd.DataFrame) -> dict:
    """Coverage and agreement with the names (an independent check: names are only a tie-breaker)."""
    if res.empty:
        return {"alerts": 0}
    names = fixes.dropna(subset=["storm_name"]).groupby("sid")["storm_name"].agg(lambda s: s.mode().iloc[0])
    m = res.merge(alerts[["event_id", "storm_name"]], on="event_id", how="left")
    m["sid"] = m["group_id"].str.removeprefix("TC:").where(m["group_id"].str.startswith("TC:"))
    m["ib_name"] = m["sid"].map(names)
    matched = m["sid"].notna()
    both = matched & m["storm_name"].notna() & m["ib_name"].notna()
    agree = both & (m["storm_name"] == m["ib_name"])
    return {"alerts": int(len(m)), "matched": int(matched.sum()),
            "coverage_pct": round(float(100 * matched.mean()), 1),
            "by_rule": {k: int(v) for k, v in m["rule"].value_counts().items()},
            "named_in_both": int(both.sum()), "name_agreement_pct": round(float(100 * agree.sum() / both.sum()), 1)
            if both.sum() else None,
            "median_distance_km": float(m.loc[matched, "distance_km"].median()) if matched.any()
            and m.loc[matched, "distance_km"].notna().any() else None}


def _df(cur, sql: str, params=None) -> pd.DataFrame:
    cur.execute(sql, params)
    cols = [d[0] for d in cur.description] if cur.description else []
    return pd.DataFrame(cur.fetchall(), columns=cols)


def match_and_store(cur) -> dict:
    """Assign every event to a group and record the evaluation."""
    from psycopg2.extras import Json

    from .load import _execute_values
    p = params()
    cur.execute("""INSERT INTO event_group (event_id, group_id, rule)
                   SELECT f.event_id, 'TC:' || f.sid, 'sid' FROM tc_track_fix f
                   ON CONFLICT (event_id) DO NOTHING""")
    alerts = _df(cur, """SELECT e.event_id, a.gdacs_event_id, e.ts, e.latitude, e.longitude, a.storm_name
                         FROM event e JOIN tc_alert_episode a USING (event_id)""")
    if alerts.empty:
        return {"alerts": 0}
    alerts["ts"] = pd.to_datetime(alerts["ts"], utc=True)
    for c in ("latitude", "longitude"):
        alerts[c] = pd.to_numeric(alerts[c])
    lo, hi = alerts["ts"].min() - pd.Timedelta(days=1), alerts["ts"].max() + pd.Timedelta(days=1)
    fixes = _df(cur, """SELECT f.sid, e.ts, e.latitude, e.longitude, f.storm_name
                        FROM event e JOIN tc_track_fix f USING (event_id)
                        WHERE e.ts BETWEEN %s AND %s AND NOT f.is_spur""", (lo.to_pydatetime(), hi.to_pydatetime()))
    if len(fixes):
        fixes["ts"] = pd.to_datetime(fixes["ts"], utc=True)
        for c in ("latitude", "longitude"):
            fixes[c] = pd.to_numeric(fixes[c])
    else:
        fixes = pd.DataFrame(columns=["sid", "ts", "latitude", "longitude", "storm_name"])
    res = match(alerts, fixes, p)
    rows = [tuple(None if (isinstance(v, float) and np.isnan(v)) else v for v in r)
            for r in res.itertuples(index=False, name=None)]
    _execute_values(cur, """
        INSERT INTO event_group (event_id, group_id, rule, time_diff_h, distance_km, name_match) VALUES %s
        ON CONFLICT (event_id) DO UPDATE SET group_id = EXCLUDED.group_id, rule = EXCLUDED.rule,
            time_diff_h = EXCLUDED.time_diff_h, distance_km = EXCLUDED.distance_km,
            name_match = EXCLUDED.name_match, matched_at = now()""", rows)
    metrics = evaluate(res, alerts, fixes)
    cur.execute("INSERT INTO match_evaluation (params, metrics) VALUES (%s, %s)", (Json(p), Json(metrics)))
    log.info("Matching: %s", json.dumps(metrics))
    return metrics
