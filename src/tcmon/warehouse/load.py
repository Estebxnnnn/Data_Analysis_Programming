"""Loaders from the data lake into the canonical PostgreSQL model.

Every loader is idempotent: re-running it inserts nothing new.
  * event rows are upserted by a provider-level key (IB:<SID>:<time>, GD:<eventid>:<episode>) and only
    rewritten when their content hash changes, so the archive and the live feed never duplicate a record;
  * files already loaded are listed in loaded_file;
  * runs are unique by (source, mode, run_key); rejected records are unique by payload hash.

Sources of the rows:
  Silver Parquet (incremental, every Bronze run) ............ event + tc_track_fix / tc_alert_episode
  Silver _rejected JSON ..................................... rejected_record
  Bronze ingestion logs + state files ....................... ingestion_run, ingestion_state
  IBTrACS since-1980 reference (historical) ................. event + tc_track_fix
  GDACS archive pages (historical) .......................... event + tc_alert_episode
  Gold Parquet .............................................. gold_governance, gold_storytelling
"""
from __future__ import annotations

import hashlib
import json
import logging
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd

from ..config import load_sources
from ..pipeline import bronze, paths
from . import db

log = logging.getLogger(__name__)

# file prefix / Silver "source" value -> source_id in config/sources.yaml
SOURCE_IDS = {"gdacs_tc": "gdacs_tc_current", "gdacs_tc_current": "gdacs_tc_current",
              "ibtracs_active": "ibtracs_active", "ibtracs_since1980": "ibtracs_since1980",
              "gdacs_tc_archive": "gdacs_tc_archive"}
EVENT_COLS = ["event_id", "source_id", "event_type", "storm_key", "ts", "latitude", "longitude", "severity",
              "severity_unit", "severity_kind", "raw_reference", "content_hash"]
FIX_COLS = ["event_id", "sid", "season", "storm_name", "basin", "wind_kt", "wind_avg_period", "pressure_hpa",
            "sshs_category", "nature", "track_type", "is_provisional", "is_spur", "storm_speed_kt",
            "storm_dir_deg", "dist2land_km"]
ALERT_COLS = ["event_id", "gdacs_event_id", "episode_id", "storm_name", "alert_level", "alert_score",
              "peak_wind_kt", "is_current", "date_modified"]
GOV_COLS = ["gold_run_ts", "kpi_id", "dimension", "kpi_name", "scope", "scope_value", "value", "unit", "target",
            "status", "basis_n", "detail", "user_story", "computed_at_utc"]
STORY_COLS = ["gold_run_ts", "section", "user_story", "storm_id", "storm_name", "basin", "item_id", "item_name",
              "rank", "metric", "value", "value_text", "timestamp_utc", "latitude", "longitude", "offset_h",
              "computed_at_utc"]
PAGE = 2000


# ------------------------------------------------------------------ helpers
def _py(v):
    """numpy / pandas scalar -> plain Python value accepted by psycopg2 (NaN/NaT/NA -> None)."""
    if v is None:
        return None
    try:
        if pd.isna(v):
            return None
    except (TypeError, ValueError):
        pass
    if isinstance(v, pd.Timestamp):
        return v.to_pydatetime()
    if isinstance(v, np.generic):
        return v.item()
    return v


def _rows(df: pd.DataFrame, cols: list[str]) -> list[tuple]:
    return [tuple(_py(v) for v in row) for row in df[cols].itertuples(index=False, name=None)]


def _canon(col: pd.Series) -> pd.Series:
    """Text form of a column that does not depend on its dtype (0 vs 0.0, bool vs object, NaN vs None)."""
    if pd.api.types.is_datetime64_any_dtype(col):
        return pd.to_datetime(col, utc=True).dt.strftime("%Y-%m-%dT%H:%M:%SZ").astype("string").fillna("~")
    present = col.notna()
    if col.dtype == object or pd.api.types.is_bool_dtype(col) or pd.api.types.is_numeric_dtype(col):
        num = pd.to_numeric(col.map(lambda v: int(v) if isinstance(v, (bool, np.bool_)) else v), errors="coerce")
        if (num.notna() == present).all():
            return num.map(lambda x: "~" if pd.isna(x) else format(float(x), ".6g")).astype("string")
    return col.astype("string").fillna("~")


def _hash(df: pd.DataFrame, cols: list[str]) -> pd.Series:
    text = pd.concat([_canon(df[c]) for c in cols], axis=1).agg("|".join, axis=1)
    return text.map(lambda s: hashlib.sha256(s.encode("utf-8")).hexdigest())


def _truthy(v) -> bool:
    return str(v).strip().lower() in ("true", "t", "1")


def _ts_key(ts: pd.Series) -> pd.Series:
    return pd.to_datetime(ts, utc=True).dt.strftime("%Y-%m-%dT%H:%MZ")


def _season_from_sid(sid: pd.Series) -> pd.Series:
    return pd.to_numeric(sid.astype("string").str[:4], errors="coerce").astype("Int16")


def _execute_values(cur, sql: str, rows: list[tuple], fetch: bool = False) -> list:
    from psycopg2.extras import execute_values
    out = []
    for i in range(0, len(rows), PAGE):
        res = execute_values(cur, sql, rows[i:i + PAGE], page_size=PAGE, fetch=fetch)
        if fetch and res:
            out.extend(res)
    return out


# ------------------------------------------------------------ catalogue
def sync_sources(cur) -> int:
    cfg = load_sources()["sources"]
    rows = [(sid, sid.replace("_", " "), s.get("owner"), str(s.get("url")), s.get("format"), s.get("role"),
             s.get("watermark"), s.get("license"), " ".join(str(s.get("attribution", "")).split()) or None)
            for sid, s in cfg.items()]
    _execute_values(cur, """
        INSERT INTO source (source_id, name, owner, url, format, role, watermark_kind, license, attribution)
        VALUES %s
        ON CONFLICT (source_id) DO UPDATE SET owner = EXCLUDED.owner, url = EXCLUDED.url, format = EXCLUDED.format,
            role = EXCLUDED.role, watermark_kind = EXCLUDED.watermark_kind, license = EXCLUDED.license,
            attribution = EXCLUDED.attribution, updated_at = now()""", rows)
    return len(rows)


# ------------------------------------------------------------------- runs
def start_run(cur, source_id: str, mode: str, run_key: str, rows_in: int | None = None) -> int:
    cur.execute("""
        INSERT INTO ingestion_run (source_id, mode, run_key, started_at, status, rows_in)
        VALUES (%s, %s, %s, now(), 'running', %s)
        ON CONFLICT (source_id, mode, run_key) DO UPDATE SET rows_in = coalesce(EXCLUDED.rows_in, ingestion_run.rows_in)
        RETURNING run_id""", (source_id, mode, run_key, rows_in))
    return int(cur.fetchone()[0])


def finish_run(cur, run_id: int, status: str, rows_new: int = 0, rows_changed: int = 0,
               rows_rejected: int = 0, detail: dict | None = None) -> None:
    from psycopg2.extras import Json
    cur.execute("""
        UPDATE ingestion_run SET finished_at = now(), status = %s,
               rows_new = coalesce(rows_new, 0) + %s, rows_changed = coalesce(rows_changed, 0) + %s,
               rows_rejected = coalesce(rows_rejected, 0) + %s, detail = coalesce(detail, '{}'::jsonb) || %s::jsonb
        WHERE run_id = %s""", (status, rows_new, rows_changed, rows_rejected, Json(detail or {}), run_id))


def sync_bronze_runs(cur) -> int:
    """Import the Bronze ingestion logs (one line per extraction attempt) as ingestion_run rows."""
    n = 0
    for prefix in ("gdacs_tc", "ibtracs_active"):
        source_id = SOURCE_IDS[prefix]
        for rec in paths.read_jsonl(bronze.ingestion_log(prefix)):
            status = {"stored": "success", "not_modified": "not_modified"}.get(rec.get("outcome"), "failed")
            started = pd.to_datetime(rec["run_ts"], format=paths.TS_FORMAT, utc=True).to_pydatetime()
            from psycopg2.extras import Json
            cur.execute("""
                INSERT INTO ingestion_run (source_id, mode, run_key, started_at, finished_at, status, rows_in, detail)
                VALUES (%s, 'incremental', %s, %s, %s, %s, %s, %s)
                ON CONFLICT (source_id, mode, run_key) DO UPDATE SET status = EXCLUDED.status,
                    finished_at = EXCLUDED.finished_at, rows_in = EXCLUDED.rows_in,
                    detail = coalesce(ingestion_run.detail, '{}'::jsonb) || EXCLUDED.detail""",
                        (source_id, rec["run_ts"], started, rec.get("logged_at_utc"), status, rec.get("records"),
                         Json({k: rec.get(k) for k in ("http_status", "bytes", "elapsed_s", "bronze_file", "error")})))
            n += 1
    return n


def sync_state(cur) -> int:
    """ingestion_state from the watermark files kept by each loader."""
    from psycopg2.extras import Json
    rows = []
    ib = paths.read_json(bronze.state_file("ibtracs_active"), {}) or {}
    if ib:
        rows.append(("ibtracs_active", ib.get("last_modified"), ib.get("last_checked_at_utc"),
                     ib.get("last_checked_run_ts"), ib))
    gd = [r for r in paths.read_jsonl(bronze.ingestion_log("gdacs_tc")) if r.get("outcome") == "stored"]
    if gd:
        last = gd[-1]
        rows.append(("gdacs_tc_current", f"window to {last['run_ts'][:8]}", last.get("logged_at_utc"),
                     last["run_ts"], {"bronze_file": last.get("bronze_file")}))
    ref = paths.read_json(paths.reference_dir() / "reference_stats.json", {}) or {}
    if ref:
        st = ref.get("source_state") or {}
        rows.append(("ibtracs_since1980", st.get("last_modified"), ref.get("checked_at_utc") or ref.get("built_at_utc"),
                     None, {"rows": ref.get("rows"), "storms": ref.get("storms"), "seasons": ref.get("seasons")}))
    arch = paths.read_json(archive_dir() / "_state.json", {}) or {}
    if arch:
        rows.append(("gdacs_tc_archive", arch.get("last_completed_month"), arch.get("updated_at_utc"), None, arch))
    for r in rows:
        cur.execute("""
            INSERT INTO ingestion_state (source_id, watermark, last_success, last_run_key, detail)
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (source_id) DO UPDATE SET watermark = EXCLUDED.watermark,
                last_success = EXCLUDED.last_success, last_run_key = EXCLUDED.last_run_key,
                detail = EXCLUDED.detail, updated_at = now()""", r[:4] + (Json(r[4]),))
    return len(rows)


def archive_dir() -> Path:
    return paths.datalake_root() / "data" / "raw" / "gdacs_tc_archive"


# --------------------------------------------------- canonical conversion
def canonical_from_silver(df: pd.DataFrame, source_id: str | None = None):
    """Silver rows -> (event, tc_track_fix, tc_alert_episode) frames."""
    df = df.reset_index(drop=True)
    src = df["source"].astype("string").map(lambda s: SOURCE_IDS.get(s, s)) if source_id is None \
        else pd.Series(source_id, index=df.index)
    is_fix = df["event_type"].astype("string") == "tc_track_fix"
    ts = pd.to_datetime(df["timestamp_utc"], utc=True)
    episode = pd.to_numeric(df["gdacs_episode_id"], errors="coerce").astype("Int64").astype("string")
    ev = pd.DataFrame({
        "event_id": np.where(is_fix, "IB:" + df["storm_id"].astype("string") + ":" + _ts_key(ts),
                             "GD:" + df["storm_id"].astype("string") + ":" + episode.fillna("0")),
        "source_id": src, "event_type": df["event_type"].astype("string"),
        "storm_key": df["storm_id"].astype("string"), "ts": ts,
        "latitude": pd.to_numeric(df["latitude"]), "longitude": pd.to_numeric(df["longitude"]),
        "severity": np.where(is_fix, pd.to_numeric(df["wind_kt"]), pd.to_numeric(df["peak_wind_kt"])),
        "severity_unit": "kt",
        "severity_kind": np.where(~is_fix, "peak_wind_so_far",
                                  np.where(df["wind_avg_period"].astype("string") == "1-min",
                                           "current_wind_1min", "current_wind_10min")),
        "raw_reference": df["bronze_file"].astype("string"),
    })
    fix = pd.DataFrame({
        "event_id": ev["event_id"], "sid": df["storm_id"].astype("string"), "season": _season_from_sid(df["storm_id"]),
        "storm_name": df["storm_name"], "basin": df["basin"].astype("string").fillna("UN"),
        "wind_kt": df["wind_kt"], "wind_avg_period": df["wind_avg_period"].astype("string"),
        "pressure_hpa": df["pressure_hpa"], "sshs_category": pd.to_numeric(df["sshs_category"], errors="coerce"),
        "nature": df["nature"].astype("string"), "track_type": df["track_type"].astype("string"),
        "is_provisional": df["is_provisional"], "is_spur": df["is_spur"].fillna(False),
        "storm_speed_kt": df["storm_speed_kt"], "storm_dir_deg": df["storm_dir_deg"],
        "dist2land_km": df["dist2land_km"]})[is_fix]
    alert = pd.DataFrame({
        "event_id": ev["event_id"], "gdacs_event_id": pd.to_numeric(df["storm_id"], errors="coerce").astype("Int64"),
        "episode_id": pd.to_numeric(df["gdacs_episode_id"], errors="coerce").astype("Int64"),
        "storm_name": df["storm_name"], "alert_level": df["alert_level"].astype("string"),
        "alert_score": df["alert_score"], "peak_wind_kt": df["peak_wind_kt"], "is_current": df["is_current"],
        "date_modified": pd.to_datetime(df["date_modified_utc"], utc=True)})[~is_fix]
    return _with_hash(ev, fix, alert)


def canonical_from_reference(ref: pd.DataFrame, raw_reference: str):
    """IBTrACS since-1980 reference Parquet (REF_COLUMNS) -> (event, tc_track_fix, empty alerts)."""
    from ..pipeline.silver import normalize_name
    ref = ref.reset_index(drop=True)
    ts = pd.to_datetime(ref["iso_time"], utc=True)
    ev = pd.DataFrame({
        "event_id": "IB:" + ref["sid"].astype("string") + ":" + _ts_key(ts), "source_id": "ibtracs_since1980",
        "event_type": "tc_track_fix", "storm_key": ref["sid"].astype("string"), "ts": ts,
        "latitude": ref["lat"], "longitude": ref["lon"], "severity": ref["wind_kt"], "severity_unit": "kt",
        "severity_kind": np.where(ref["wind_avg_period"].astype("string") == "1-min",
                                  "current_wind_1min", "current_wind_10min"),
        "raw_reference": raw_reference})
    names = ref["name"].map(lambda n: normalize_name(n)[0])
    fix = pd.DataFrame({
        "event_id": ev["event_id"], "sid": ref["sid"].astype("string"), "season": ref["season"],
        "storm_name": names, "basin": ref["basin"].astype("string"), "wind_kt": ref["wind_kt"],
        "wind_avg_period": ref["wind_avg_period"].astype("string"), "pressure_hpa": ref["pressure_hpa"],
        "sshs_category": ref["sshs_category"], "nature": ref["nature"].astype("string"),
        "track_type": ref["track_type"].astype("string"),
        "is_provisional": ref["track_type"].astype("string").str.contains("PROVISIONAL", na=False),
        "is_spur": ref["is_spur"], "storm_speed_kt": ref["storm_speed_kt"], "storm_dir_deg": ref["storm_dir_deg"],
        "dist2land_km": ref["dist2land_km"]})
    return _with_hash(ev, fix, pd.DataFrame(columns=ALERT_COLS))


def _with_hash(ev, fix, alert):
    ev = ev[ev["latitude"].between(-90, 90) & ev["longitude"].notna() & ev["ts"].notna()].copy()
    ev = ev.drop_duplicates("event_id", keep="last")
    business = ["event_id", "event_type", "storm_key", "ts", "latitude", "longitude", "severity", "severity_kind"]
    hashes = {}
    for detail, cols in ((fix, FIX_COLS), (alert, ALERT_COLS)):     # each record hashed with its own domain row
        if len(detail):
            both = ev[business].merge(detail.drop_duplicates("event_id", keep="last")[cols], on="event_id")
            hashes.update(zip(both["event_id"], _hash(both, business + cols[1:])))
    ev["content_hash"] = ev["event_id"].map(hashes)
    ev = ev[ev["content_hash"].notna()]
    keep = set(ev["event_id"])
    return ev, fix[fix["event_id"].isin(keep)].drop_duplicates("event_id", keep="last"), \
        alert[alert["event_id"].isin(keep)].drop_duplicates("event_id", keep="last")


# ------------------------------------------------------------------ upsert
def upsert_events(cur, ev: pd.DataFrame, fix: pd.DataFrame, alert: pd.DataFrame, run_id: int | None) -> tuple[int, int]:
    """Insert new events, rewrite changed ones, leave identical ones untouched. Returns (new, changed)."""
    if ev.empty:
        return 0, 0
    ev = ev.assign(first_run_id=run_id, last_run_id=run_id)
    res = _execute_values(cur, f"""
        INSERT INTO event ({", ".join(EVENT_COLS)}, first_run_id, last_run_id) VALUES %s
        ON CONFLICT (event_id) DO UPDATE SET source_id = EXCLUDED.source_id, ts = EXCLUDED.ts,
            latitude = EXCLUDED.latitude, longitude = EXCLUDED.longitude, severity = EXCLUDED.severity,
            severity_kind = EXCLUDED.severity_kind, raw_reference = EXCLUDED.raw_reference,
            content_hash = EXCLUDED.content_hash, last_run_id = EXCLUDED.last_run_id, updated_at = now()
        WHERE event.content_hash IS DISTINCT FROM EXCLUDED.content_hash
          AND NOT (event.source_id = 'ibtracs_active' AND EXCLUDED.source_id = 'ibtracs_since1980')
        RETURNING event_id, (xmax = 0) AS inserted""", _rows(ev, EVENT_COLS + ["first_run_id", "last_run_id"]),
                          fetch=True)
    touched = {r[0] for r in res}
    new = sum(1 for r in res if _truthy(r[1]))
    if touched:
        f = fix[fix["event_id"].isin(touched)]
        a = alert[alert["event_id"].isin(touched)]
        if len(f):
            _execute_values(cur, f"""
                INSERT INTO tc_track_fix ({", ".join(FIX_COLS)}) VALUES %s
                ON CONFLICT (event_id) DO UPDATE SET {", ".join(f"{c} = EXCLUDED.{c}" for c in FIX_COLS[1:])}""",
                            _rows(f, FIX_COLS))
        if len(a):
            _execute_values(cur, f"""
                INSERT INTO tc_alert_episode ({", ".join(ALERT_COLS)}) VALUES %s
                ON CONFLICT (event_id) DO UPDATE SET {", ".join(f"{c} = EXCLUDED.{c}" for c in ALERT_COLS[1:])}""",
                            _rows(a, ALERT_COLS))
    return new, len(touched) - new


def _already_loaded(cur, kind: str) -> set[str]:
    cur.execute("SELECT file_name FROM loaded_file WHERE kind = %s", (kind,))
    return {r[0] for r in cur.fetchall()}


def _mark_loaded(cur, name: str, kind: str, rows: int) -> None:
    cur.execute("""INSERT INTO loaded_file (file_name, kind, rows) VALUES (%s, %s, %s)
                   ON CONFLICT (file_name) DO UPDATE SET rows = EXCLUDED.rows, loaded_at = now()""",
                (name, kind, rows))


# ------------------------------------------------------- incremental loads
def sync_silver(cur) -> dict:
    """Load every Silver file not loaded yet; credit new/changed rows to the Bronze run they came from."""
    done = _already_loaded(cur, "silver")
    totals = {"files": 0, "rows": 0, "new": 0, "changed": 0}
    for path in sorted(paths.silver_dir().glob(f"{paths.SILVER_TOPIC}_*.parquet")):
        if path.name in done:
            continue
        df = pd.read_parquet(path)
        for bronze_name, part in df.groupby(df["bronze_file"].astype("string"), dropna=False):
            run_key = str(bronze_name).removesuffix(".json")[-15:]      # <source>_YYYYMMDD_HHMMSS.json
            source_id = SOURCE_IDS.get(str(part["source"].iloc[0]), str(part["source"].iloc[0]))
            run_id = start_run(cur, source_id, "incremental", run_key)
            ev, fix, alert = canonical_from_silver(part)
            new, changed = upsert_events(cur, ev, fix, alert, run_id)
            finish_run(cur, run_id, "success", new, changed, 0, {"silver_file": path.name})
            totals["new"] += new
            totals["changed"] += changed
        _mark_loaded(cur, path.name, "silver", len(df))
        totals["files"] += 1
        totals["rows"] += len(df)
    return totals


def _reject_rows(cur, records: list[dict], source_default: str, run_key: str | None, reason_default: str) -> int:
    from psycopg2.extras import Json
    rows = []
    for rec in records:
        payload = json.dumps(rec, sort_keys=True, default=str)
        src = SOURCE_IDS.get(str(rec.get("source")), source_default)
        rows.append((run_key, src, rec.get("reject_reason") or reason_default, Json(rec),
                     hashlib.sha256(payload.encode("utf-8")).hexdigest()))
    if not rows:
        return 0
    res = _execute_values(cur, """
        INSERT INTO rejected_record (run_key, source_id, reason, payload, payload_hash) VALUES %s
        ON CONFLICT (payload_hash) DO NOTHING RETURNING rejected_id""", rows, fetch=True)
    return len(res)


def sync_rejected(cur) -> int:
    done = _already_loaded(cur, "rejected")
    n = 0
    folder = paths.rejected_file("00000000_000000").parent
    for path in sorted(folder.glob("*.json")) if folder.exists() else []:
        if path.name in done:
            continue
        records = json.loads(path.read_text(encoding="utf-8"))
        run_key = path.stem[-15:]
        n += _reject_rows(cur, records, "gdacs_tc_current", run_key, "silver validation")
        _mark_loaded(cur, path.name, "rejected", len(records))
    return n


def sync_gold(cur, keep_runs: int = 48) -> dict:
    """Copy Gold Parquet runs into gold_governance / gold_storytelling (the dashboards read the views)."""
    done = _already_loaded(cur, "gold")
    loaded = []
    for kind, cols, table in (("governance", GOV_COLS, "gold_governance"),
                              ("storytelling", STORY_COLS, "gold_storytelling")):
        for path in sorted(paths.gold_dir().glob(f"{kind}_????????_??????.parquet")):
            if path.name in done:
                continue
            df = pd.read_parquet(path)
            run_ts = path.stem[-15:]
            df = df.assign(gold_run_ts=run_ts)
            if "computed_at_utc" not in df:
                df["computed_at_utc"] = pd.NaT
            for c in cols:
                if c not in df:
                    df[c] = None
            text_cols = [c for c in cols if c not in ("value", "basis_n", "rank", "latitude", "longitude",
                                                      "offset_h", "timestamp_utc", "computed_at_utc")]
            for c in text_cols:
                df[c] = df[c].astype("string")
            cur.execute(f"DELETE FROM {table} WHERE gold_run_ts = %s", (run_ts,))
            _execute_values(cur, f"INSERT INTO {table} ({', '.join(cols)}) VALUES %s", _rows(df, cols))
            _mark_loaded(cur, path.name, "gold", len(df))
            loaded.append(path.name)
        cur.execute(f"""DELETE FROM {table} WHERE gold_run_ts NOT IN
                        (SELECT gold_run_ts FROM (SELECT DISTINCT gold_run_ts FROM {table}
                         ORDER BY gold_run_ts DESC LIMIT %s) k)""", (keep_runs,))
    return {"gold_files": len(loaded)}


# ------------------------------------------------------- historical loads
def load_reference(cur, start: str | None = None, end: str | None = None) -> dict:
    """IBTrACS since 1980 (reference Parquet built by tcmon.pipeline.reference) -> event / tc_track_fix."""
    from ..pipeline import reference
    path = reference.parquet_path()
    if not path.exists():
        raise FileNotFoundError(f"{path} not found: run the historical download first")
    ref = pd.read_parquet(path)
    ref["iso_time"] = pd.to_datetime(ref["iso_time"], utc=True)
    if start:
        ref = ref[ref["iso_time"] >= pd.Timestamp(start, tz="UTC")]
    if end:
        ref = ref[ref["iso_time"] < pd.Timestamp(end, tz="UTC") + pd.Timedelta(days=1)]
    run_key = datetime.now(timezone.utc).strftime(paths.TS_FORMAT)
    run_id = start_run(cur, "ibtracs_since1980", "historical", run_key, len(ref))
    new = changed = 0
    for i in range(0, len(ref), 50_000):
        ev, fix, alert = canonical_from_reference(ref.iloc[i:i + 50_000], path.name)
        n, c = upsert_events(cur, ev, fix, alert, run_id)
        new, changed = new + n, changed + c
        log.info("IBTrACS reference -> database: %s/%s rows, %s new, %s changed", min(i + 50_000, len(ref)),
                 len(ref), new, changed)
    finish_run(cur, run_id, "success", new, changed, 0, {"start": start, "end": end, "file": path.name})
    return {"rows_in": len(ref), "rows_new": new, "rows_changed": changed, "run_key": run_key}


def load_gdacs_archive(cur) -> dict:
    """GDACS archive pages (data/raw/gdacs_tc_archive/YYYY/*.json) -> event / tc_alert_episode."""
    from ..pipeline.silver import clean, conform_gdacs
    from ..sources import gdacs
    done = _already_loaded(cur, "gdacs_archive")
    pages = sorted(p for p in archive_dir().glob("*/gdacs_tc_*.json")
                   if not p.name.endswith(".meta.json") and p.name not in done)
    run_key = datetime.now(timezone.utc).strftime(paths.TS_FORMAT)
    totals = {"pages": 0, "rows_in": 0, "rows_new": 0, "rows_changed": 0, "rows_rejected": 0, "run_key": run_key}
    if not pages:
        return totals
    run_id = start_run(cur, "gdacs_tc_archive", "historical", run_key)
    for p in pages:
        feats = gdacs.load_features(p)
        totals["pages"] += 1
        if feats:
            env = {"source": "gdacs_tc_archive", "records": feats, "http": []}
            raw = conform_gdacs(env, f"{p.parent.name}/{p.name}")
            good, bad = clean(raw)
            totals["rows_in"] += len(raw)
            totals["rows_rejected"] += _reject_rows(cur, json.loads(bad.to_json(orient="records", date_format="iso")),
                                                    "gdacs_tc_archive", run_key, "archive validation")
            ev, fix, alert = canonical_from_silver(good, "gdacs_tc_archive")
            n, c = upsert_events(cur, ev, fix, alert, run_id)
            totals["rows_new"] += n
            totals["rows_changed"] += c
        _mark_loaded(cur, p.name, "gdacs_archive", len(feats))
    cur.execute("UPDATE ingestion_run SET rows_in = %s WHERE run_id = %s", (totals["rows_in"], run_id))
    finish_run(cur, run_id, "success", totals["rows_new"], totals["rows_changed"], totals["rows_rejected"],
               {"pages": totals["pages"]})
    return totals


# --------------------------------------------------------------- one call
def sync_all() -> dict:
    """Everything incremental, in dependency order (used by the DAG and by ingest.py)."""
    from . import matching
    db.ensure_database()
    with db.connect() as conn, conn.cursor() as cur:
        out = {"sources": sync_sources(cur), "bronze_runs": sync_bronze_runs(cur)}
        out["silver"] = sync_silver(cur)
        out["rejected_new"] = sync_rejected(cur)
        out["state"] = sync_state(cur)
        out["matching"] = matching.match_and_store(cur)
        out.update(sync_gold(cur))
    log.info("Warehouse sync: %s", out)
    return out
