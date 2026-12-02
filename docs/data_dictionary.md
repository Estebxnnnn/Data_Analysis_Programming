# Data dictionary — canonical model (database `tcmon`)

PostgreSQL 16, same server as the Airflow metadata database (`postgres` service). DDL:
[`sql/002_canonical_schema.sql`](../sql/002_canonical_schema.sql); loaders: `src/tcmon/warehouse/`.
Times are UTC (`timestamptz`), positions WGS84 degrees, longitudes normalized to [-180, 180),
wind speeds in knots (kt), distances in km, pressure in hPa.

## Lineage

```
sources ──► raw landing zone ─────────────► Silver Parquet ───────────────► canonical tables ──► views ──► dashboards
            data/raw/gdacs_tc_archive/       (clean, deduplicate,            event, tc_track_fix,   v_latest_*,  :8050 / :8051
            datalake_bronze/<src>_<ts>.json   quarantine)                    tc_alert_episode, ...  v_data_health,
            datalake_bronze/_reference/*.csv  datalake_silver/_reference/                           v_recent_events
```

## `source` — catalogue (from `config/sources.yaml`)

| Column | Type | Description |
| --- | --- | --- |
| source_id | text PK | `ibtracs_since1980`, `gdacs_tc_archive` (historical); `ibtracs_active`, `gdacs_tc_current` (incremental); `nhc_current_storms` (optional, not loaded) |
| name, owner, url, format | text | provider, endpoint, `csv` / `geojson` / `json` |
| role | text | historical, incremental, optional_incremental |
| watermark_kind | text | `http_etag_last_modified` (IBTrACS), `last_completed_month` (GDACS archive), `datemodified` (GDACS current) |
| license, attribution | text | terms of use and the citation required by the provider |

## `ingestion_run` — audit trail (one row per execution and source)

| Column | Type | Description |
| --- | --- | --- |
| run_id | bigserial PK | |
| source_id | text FK | |
| mode | text | historical, incremental, load |
| run_key | text | YYYYMMDD_HHMMSS (UTC) of the run; UNIQUE (source_id, mode, run_key) makes re-imports idempotent |
| started_at, finished_at | timestamptz | |
| status | text | running, success, not_modified (HTTP 304 / same SHA-256), failed |
| rows_in | integer | records received from the source |
| rows_new / rows_changed | integer | events inserted / events whose content hash changed |
| rows_rejected | integer | records sent to `rejected_record` |
| detail | jsonb | HTTP status codes, bytes, Bronze file, Silver file, error text |

## `ingestion_state` — watermark per source

| Column | Type | Description |
| --- | --- | --- |
| source_id | text PK FK | |
| watermark | text | IBTrACS: `Last-Modified` of the last stored file; GDACS archive: last completed month (YYYY-MM); GDACS current: end of the last 7-day window |
| last_success | timestamptz | last successful check (the watermark advances only after the data is safely written) |
| last_run_key | text | run that set the watermark |
| detail | jsonb | ETag, SHA-256, reference statistics |

## `event` — canonical observation (one row per source record)

| Column | Type | Unit | Source mapping |
| --- | --- | --- | --- |
| event_id | text PK | | `IB:<SID>:<ISO time>` for IBTrACS fixes, `GD:<eventid>:<episodeid>` for GDACS episodes. Provider-level key: the archive and the live feed of one provider update the same row |
| source_id | text FK | | last source that delivered the record |
| event_type | text | | `tc_track_fix` (IBTrACS), `tc_alert_episode` (GDACS) |
| storm_key | text | | IBTrACS `SID`; GDACS `eventid` |
| ts | timestamptz | UTC | IBTrACS `ISO_TIME`; GDACS `todate` of the episode (published without offset, verified as UTC) |
| latitude, longitude | double | degrees | IBTrACS `LAT`, `LON` (normalized from 0–360); GDACS point geometry |
| severity | double | kt | IBTrACS `USA_WIND` (1-min), else `WMO_WIND` (10-min agency); GDACS `severitydata.severity` (km/h ÷ 1.852) |
| severity_unit | text | | always `kt` |
| severity_kind | text | | `current_wind_1min`, `current_wind_10min`, `peak_wind_so_far` (GDACS: peak of the storm until that episode, not the current wind) |
| raw_reference | text | | raw file the record came from (Bronze JSON, archive page or reference file) |
| content_hash | text | | SHA-256 of the business fields; an event is rewritten only when it changes |
| first_run_id / last_run_id | bigint FK | | run that inserted / last changed the row |

## Domain tables

`tc_track_fix` (IBTrACS, one row per fix): `sid`, `season`, `storm_name` (normalized, NULL if unnamed),
`basin` (NA, EP, WP, NI, SI, SP, SA), `wind_kt`, `wind_avg_period` (1-min, 10-min agency, unknown),
`pressure_hpa` (`USA_PRES`, else `WMO_PRES`), `sshs_category` (−1 TD, 0 TS, 1–5; only from 1-min winds),
`nature` (DS, TS, ET, SS, MX, NR), `track_type` (main, PROVISIONAL, spur-*), `is_provisional`, `is_spur`
(spurs are excluded from analogs and matching), `storm_speed_kt`, `storm_dir_deg`, `dist2land_km`.

`tc_alert_episode` (GDACS, one row per episode): `gdacs_event_id`, `episode_id`, `storm_name`,
`alert_level` (Green, Orange, Red), `alert_score`, `peak_wind_kt`, `is_current`, `date_modified`.

## `event_group` — event identification

| Column | Type | Description |
| --- | --- | --- |
| event_id | text PK FK | |
| group_id | text | real-world storm: `TC:<SID>`, or `GDACS:<eventid>` when no IBTrACS storm matches |
| rule | text | `sid` (IBTrACS fix), `time_distance`, `time_distance_name`, `gdacs_event` (inherited from the other episodes of the same GDACS event), `unmatched` |
| time_diff_h, distance_km | double | gap between the alert and the closest fix of the chosen storm |
| name_match | boolean | normalized names agree |

Rule parameters: `config/matching.yaml` (±6 h, 300 km, name bonus 0.5). `match_evaluation` stores, for
every run of the matcher, the parameters and the metrics (coverage, agreement with the names, median distance).

## `rejected_record` — quarantine

`run_key`, `source_id`, `reason` (e.g. *missing or invalid event_id/time/position*), `payload` (jsonb, the
record as received), `payload_hash` (UNIQUE: a rejected record is stored once), `rejected_at`.

## Analytical tables and views

| Object | Content |
| --- | --- |
| `gold_governance`, `gold_storytelling` | copies of the Gold Parquet runs (last 48 runs), same columns as the files plus `gold_run_ts` |
| `v_latest_governance`, `v_latest_storytelling` | newest Gold run; read by the dashboards |
| `v_data_health` | per source: watermark, hours since last success, last run and status, runs and failures in 24 h, records, rejected records |
| `v_recent_events` | latest record of every storm group in the last 30 days of data, both sources |
| `loaded_file` | files already loaded (Silver, rejected, Gold, archive pages): makes every loader idempotent |
