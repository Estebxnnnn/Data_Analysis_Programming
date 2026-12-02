-- TC-Analog Monitor - canonical data model (final delivery)
-- PostgreSQL 16, database "tcmon" (same server as the Airflow metadata database).
-- Applied by tcmon.warehouse.db.apply_schema(); every statement is idempotent.
--
-- Lineage: raw landing zone (data/raw, datalake_bronze) -> Silver Parquet (cleaned, deduplicated)
--          -> this database (canonical model) -> analytical views read by the dashboards.

-- ------------------------------------------------------------------ catalogue
CREATE TABLE IF NOT EXISTS source (
    source_id       text PRIMARY KEY,                -- id in config/sources.yaml
    name            text NOT NULL,
    owner           text,
    url             text NOT NULL,
    format          text NOT NULL,                   -- csv | geojson | json
    role            text NOT NULL,                   -- historical | incremental | optional_incremental
    watermark_kind  text,                            -- http_etag_last_modified | last_completed_month | datemodified ...
    license         text,
    attribution     text,
    updated_at      timestamptz NOT NULL DEFAULT now()
);

-- ------------------------------------------------------------- audit trail
CREATE TABLE IF NOT EXISTS ingestion_run (
    run_id          bigserial PRIMARY KEY,
    source_id       text NOT NULL REFERENCES source,
    mode            text NOT NULL CHECK (mode IN ('historical', 'incremental', 'load')),
    run_key         text NOT NULL,                   -- YYYYMMDD_HHMMSS of the run (UTC)
    started_at      timestamptz,
    finished_at     timestamptz,
    status          text NOT NULL CHECK (status IN ('running', 'success', 'not_modified', 'failed')),
    rows_in         integer,                         -- records received from the source
    rows_new        integer,                         -- inserted into event
    rows_changed    integer,                         -- existing events whose content changed
    rows_rejected   integer,                         -- sent to rejected_record
    detail          jsonb,
    UNIQUE (source_id, mode, run_key)                -- re-importing a run never duplicates it
);

CREATE TABLE IF NOT EXISTS ingestion_state (
    source_id       text PRIMARY KEY REFERENCES source,
    watermark       text,                            -- Last-Modified, last completed month, ...
    last_success    timestamptz,
    last_run_key    text,
    detail          jsonb,
    updated_at      timestamptz NOT NULL DEFAULT now()
);

-- --------------------------------------------------------- canonical events
-- One row per source record: an IBTrACS track fix or a GDACS alert episode.
-- event_id is source-independent for the same provider (IB:<SID>:<time>, GD:<eventid>:<episode>),
-- so the historical archive and the live feed of one provider never create two rows for one record.
CREATE TABLE IF NOT EXISTS event (
    event_id        text PRIMARY KEY,
    source_id       text NOT NULL REFERENCES source, -- last source that delivered the record
    event_type      text NOT NULL CHECK (event_type IN ('tc_track_fix', 'tc_alert_episode')),
    storm_key       text NOT NULL,                   -- IBTrACS SID or GDACS eventid
    ts              timestamptz NOT NULL,            -- UTC
    latitude        double precision NOT NULL CHECK (latitude BETWEEN -90 AND 90),
    longitude       double precision NOT NULL CHECK (longitude >= -180 AND longitude < 180),
    severity        double precision,                -- maximum sustained wind
    severity_unit   text NOT NULL DEFAULT 'kt',
    severity_kind   text NOT NULL,                   -- current_wind_1min | current_wind_10min | peak_wind_so_far
    raw_reference   text NOT NULL,                   -- raw file (Bronze / archive page) the record came from
    content_hash    text NOT NULL,                   -- SHA-256 of the business fields: change detection
    first_run_id    bigint REFERENCES ingestion_run,
    last_run_id     bigint REFERENCES ingestion_run,
    first_seen      timestamptz NOT NULL DEFAULT now(),
    updated_at      timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS event_storm_ts_idx ON event (storm_key, ts);
CREATE INDEX IF NOT EXISTS event_ts_idx ON event (ts);

-- ----------------------------------------------------------- domain tables
CREATE TABLE IF NOT EXISTS tc_track_fix (
    event_id        text PRIMARY KEY REFERENCES event ON DELETE CASCADE,
    sid             text NOT NULL,
    season          smallint,
    storm_name      text,                            -- normalized; NULL when unnamed
    basin           text NOT NULL,                   -- NA EP WP NI SI SP SA
    wind_kt         double precision,
    wind_avg_period text,                            -- 1-min | 10-min agency | unknown
    pressure_hpa    double precision,
    sshs_category   smallint,                        -- -1 TD, 0 TS, 1..5
    nature          text,
    track_type      text,
    is_provisional  boolean,
    is_spur         boolean NOT NULL DEFAULT false,
    storm_speed_kt  double precision,
    storm_dir_deg   double precision,
    dist2land_km    double precision
);

CREATE TABLE IF NOT EXISTS tc_alert_episode (
    event_id        text PRIMARY KEY REFERENCES event ON DELETE CASCADE,
    gdacs_event_id  bigint NOT NULL,
    episode_id      integer NOT NULL,
    storm_name      text,
    alert_level     text CHECK (alert_level IN ('Green', 'Orange', 'Red')),
    alert_score     double precision,
    peak_wind_kt    double precision,
    is_current      boolean,
    date_modified   timestamptz
);

-- ------------------------------------------------- event identification
-- Links every record to the real-world storm it describes. IBTrACS fixes belong to their SID;
-- GDACS episodes are matched to an IBTrACS storm by time, distance and name (tcmon.warehouse.matching).
CREATE TABLE IF NOT EXISTS event_group (
    event_id        text PRIMARY KEY REFERENCES event ON DELETE CASCADE,
    group_id        text NOT NULL,                   -- TC:<SID>  or  GDACS:<eventid> when unmatched
    rule            text NOT NULL,                   -- sid | time_distance | time_distance_name | unmatched
    time_diff_h     double precision,
    distance_km     double precision,
    name_match      boolean,
    matched_at      timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS event_group_group_idx ON event_group (group_id);

-- evaluation of the matching rule, one row per run of the matcher
CREATE TABLE IF NOT EXISTS match_evaluation (
    evaluation_id   bigserial PRIMARY KEY,
    evaluated_at    timestamptz NOT NULL DEFAULT now(),
    params          jsonb NOT NULL,
    metrics         jsonb NOT NULL
);

-- --------------------------------------------------------------- quarantine
CREATE TABLE IF NOT EXISTS rejected_record (
    rejected_id     bigserial PRIMARY KEY,
    run_key         text,
    source_id       text REFERENCES source,
    reason          text NOT NULL,
    payload         jsonb NOT NULL,
    payload_hash    text NOT NULL UNIQUE,            -- the same rejected record is stored once
    rejected_at     timestamptz NOT NULL DEFAULT now()
);

-- files already loaded (Silver Parquet, rejected JSON, Gold Parquet, archive pages): idempotent loads
CREATE TABLE IF NOT EXISTS loaded_file (
    file_name       text PRIMARY KEY,
    kind            text NOT NULL,
    rows            integer,
    loaded_at       timestamptz NOT NULL DEFAULT now()
);

-- -------------------------------------------------- analytical (Gold) tables
CREATE TABLE IF NOT EXISTS gold_governance (
    gold_run_ts     text NOT NULL,
    kpi_id          text NOT NULL,
    dimension       text,
    kpi_name        text,
    scope           text,
    scope_value     text,
    value           double precision,
    unit            text,
    target          text,
    status          text,
    basis_n         double precision,
    detail          text,
    user_story      text,
    computed_at_utc timestamptz
);
CREATE INDEX IF NOT EXISTS gold_governance_run_idx ON gold_governance (gold_run_ts);

CREATE TABLE IF NOT EXISTS gold_storytelling (
    gold_run_ts     text NOT NULL,
    section         text NOT NULL,
    user_story      text,
    storm_id        text,
    storm_name      text,
    basin           text,
    item_id         text,
    item_name       text,
    rank            double precision,
    metric          text,
    value           double precision,
    value_text      text,
    timestamp_utc   timestamptz,
    latitude        double precision,
    longitude       double precision,
    offset_h        double precision,
    computed_at_utc timestamptz
);
CREATE INDEX IF NOT EXISTS gold_storytelling_run_idx ON gold_storytelling (gold_run_ts);

-- ------------------------------------------------------------------- views
CREATE OR REPLACE VIEW v_latest_governance AS
SELECT * FROM gold_governance WHERE gold_run_ts = (SELECT max(gold_run_ts) FROM gold_governance);

CREATE OR REPLACE VIEW v_latest_storytelling AS
SELECT * FROM gold_storytelling WHERE gold_run_ts = (SELECT max(gold_run_ts) FROM gold_storytelling);

-- data-health panel: last run, watermark age and rejected records per source
CREATE OR REPLACE VIEW v_data_health AS
SELECT s.source_id, s.role, st.watermark, st.last_success,
       round((extract(epoch FROM now() - st.last_success) / 3600.0)::numeric, 1) AS hours_since_success,
       lr.last_run_key, lr.last_status, lr.last_mode, lr.last_finished,
       coalesce(c.runs_24h, 0) AS runs_24h, coalesce(c.failed_24h, 0) AS failed_24h,
       (SELECT count(*) FROM event e WHERE e.source_id = s.source_id) AS events,
       (SELECT count(*) FROM rejected_record q WHERE q.source_id = s.source_id) AS rejected_total,
       (SELECT count(*) FROM rejected_record q WHERE q.source_id = s.source_id
                                              AND q.rejected_at > now() - interval '7 days') AS rejected_7d
FROM source s
LEFT JOIN ingestion_state st ON st.source_id = s.source_id
LEFT JOIN LATERAL (SELECT run_key AS last_run_key, status AS last_status, mode AS last_mode,
                          coalesce(finished_at, started_at) AS last_finished
                   FROM ingestion_run r WHERE r.source_id = s.source_id
                   ORDER BY run_key DESC LIMIT 1) lr ON true
LEFT JOIN LATERAL (SELECT count(*) AS runs_24h, count(*) FILTER (WHERE status = 'failed') AS failed_24h
                   FROM ingestion_run r WHERE r.source_id = s.source_id
                     AND coalesce(r.finished_at, r.started_at) > now() - interval '24 hours') c ON true;

-- latest record of every storm seen in the last 30 days (both sources), with its group
CREATE OR REPLACE VIEW v_recent_events AS
SELECT DISTINCT ON (coalesce(g.group_id, e.storm_key), e.event_type)
       coalesce(g.group_id, e.storm_key) AS group_id, e.event_type, e.source_id, e.storm_key,
       coalesce(f.storm_name, a.storm_name) AS storm_name, f.basin, e.ts, e.latitude, e.longitude,
       e.severity, e.severity_kind, a.alert_level
FROM event e
LEFT JOIN event_group g ON g.event_id = e.event_id
LEFT JOIN tc_track_fix f ON f.event_id = e.event_id
LEFT JOIN tc_alert_episode a ON a.event_id = e.event_id
WHERE e.ts > (SELECT max(ts) FROM event) - interval '30 days'
ORDER BY coalesce(g.group_id, e.storm_key), e.event_type, e.ts DESC;
