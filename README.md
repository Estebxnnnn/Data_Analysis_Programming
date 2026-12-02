# TC-Analog Monitor

**Multi-source ingestion and analysis system for global tropical-cyclone monitoring.**
Data Analysis Programming · Semester 2026-II · Universidad Distrital Francisco José de Caldas ·
Instructor: Eng. Carlos Andrés Sierra, M.Sc.

## Hazard
Tropical cyclones (tropical depressions, tropical storms, hurricanes/typhoons/cyclones), **global scope**,
historical window **1980–present**. Severity = maximum sustained wind in **knots** (secondary: minimum central
pressure in hPa). Team output: **comparison of the current storm with similar historical storms** (Storm Analog
Similarity, SAS). The system monitors and compares; it does **not** forecast.

## Team 4
| Student ID | Name |
| --- | --- |
| 20222020108 | Omar Peña |
| 20222020134 | Rosa López |
| 20222020139 | Brayan Ramírez |

## Sources
| ID | Role | Source | Format | Watermark |
| --- | --- | --- | --- | --- |
| S1 | Historical | [IBTrACS v04r01](https://www.ncei.noaa.gov/node/1660) `since1980` (NOAA NCEI) | CSV | ETag / Last-Modified |
| S2 | Historical | GDACS tropical-cyclone events, archive 2015–present (`gdacsapi` SEARCH) | GeoJSON | last completed month |
| S3 | Incremental | IBTrACS v04r01 `ACTIVE` (storms active in the last 7 days) | CSV | ETag / Last-Modified |
| S4 | Incremental | GDACS tropical-cyclone events, last 7 days | GeoJSON | `datemodified` |
| S5 | Optional | NHC [`CurrentStorms.json`](https://www.nhc.noaa.gov/CurrentStorms.json) (Atlantic, E/C Pacific) | JSON | `lastUpdate` |

Full details, licenses and attribution: [`config/sources.yaml`](config/sources.yaml).

**Attribution.** IBTrACS: Knapp et al. (2010), *BAMS* 91, 363–376, doi:10.1175/2009BAMS2755.1; Gahtan et al. (2024),
IBTrACS v04r01, NOAA NCEI, doi:10.25921/82ty-9e16. GDACS: Global Disaster Alert and Coordination System, a cooperation
framework of the UN and the European Commission. NHC: NOAA National Hurricane Center.

## Run the whole system (final delivery)
Requirements: Docker Desktop (≈4 GB RAM for Docker) and Git. Every command is run from the repository folder;
on Windows use **cmd** (in Git Bash put `MSYS_NO_PATHCONV=1` before the `docker compose run` commands and use
`$(pwd -W)` instead of `%cd%`).

```bat
git clone https://github.com/Estebxnnnn/Data_Analysis_Programming.git
cd Data_Analysis_Programming
docker compose build airflow-init
docker compose up airflow-init
docker compose up -d --build
```
Then:

| Step | Command | What you get |
| --- | --- | --- |
| 1. Historical load (once, ~10 min; safe to repeat) | `docker compose run --rm --no-deps -v "%cd%:/work" -w /work airflow-scheduler python ingest.py --mode historical` | IBTrACS 1980–present and the GDACS archive 2015–present in the database `tcmon`; restrict with `--start 2015-01-01 --end 2025-12-31` |
| 2. Incremental run (repeat any time) | `docker compose run --rm --no-deps -v "%cd%:/work" -w /work airflow-scheduler python ingest.py --mode incremental` | only what appeared or changed since the last run; prints `rows_new` / `rows_changed` |
| 3. Status | `docker compose run --rm --no-deps -v "%cd%:/work" -w /work airflow-scheduler python ingest.py --mode status` | watermarks, last runs, row counts, data health, matching metrics |
| 4. Scheduler | <http://localhost:8080> (`airflow` / `airflow`): unpause `bronze_ingestion`, `silver_processing`, `gold_processing`, `warehouse_load` | hourly incremental ingestion, Silver every 15 min, Gold hourly, database load every 15 min |
| 5. Dashboard | <http://localhost:8050> (main) and <http://localhost:8051> (data quality) | both read the database views; with an empty database they show the committed Gold sample |
| 6. Database (optional) | pgAdmin or psql: host `localhost`, port `5433`, database `tcmon`, user / password `airflow` / `airflow` | browse the canonical tables and views |

Idempotency check: run step 2 twice in a row; the second run reports `rows_new: 0` and the row counts of
step 3 do not change. Tests: `docker compose run --rm --no-deps -v "%cd%:/work" -w /work airflow-scheduler python -m pytest -q -p no:cacheprovider tests`
(Spark and Dash tests run in their own images, see below).

## Architecture
```
IBTrACS since1980 (CSV) ─┐                                   ┌─► event, tc_track_fix, tc_alert_episode
GDACS archive (GeoJSON) ─┤  historical: ingest.py            │   event_group (GDACS ↔ IBTrACS matching)
                         ├─► raw landing zone ─► Silver ─────┤   ingestion_run, ingestion_state
IBTrACS ACTIVE (CSV) ────┤  incremental: Airflow hourly      │   rejected_record          (PostgreSQL "tcmon")
GDACS last 7 days ───────┘  (or ingest.py --mode incremental)└─► Gold (PySpark): KPIs, analogs ─► views ─► Dash :8050 / :8051
```
Canonical model and units: [`docs/data_dictionary.md`](docs/data_dictionary.md) ·
DDL: [`sql/002_canonical_schema.sql`](sql/002_canonical_schema.sql) ·
indicator parameters: [`config/indicator.yaml`](config/indicator.yaml) ·
matching rule: [`config/matching.yaml`](config/matching.yaml).

## Pipeline (Workshops 2–3)
Medallion data lake orchestrated by **Apache Airflow 2.10.5** in Docker Compose (LocalExecutor, PostgreSQL metadata DB):

| Layer | Folder | Produced by | Format |
| --- | --- | --- | --- |
| Bronze | `datalake_bronze/` | `bronze_ingestion` DAG (hourly, minute 0): GDACS API (7-day window) + IBTrACS ACTIVE file (conditional GET) | raw JSON, `<source>_YYYYMMDD_HHMMSS.json` |
| Silver | `datalake_silver/` | `silver_processing` DAG (every 15 min, FileSensor on Bronze): Pandas cleaning, dedup, schema | Parquet, `tropical_cyclones_YYYYMMDD_HHMMSS.parquet` |
| Gold | `datalake_gold/` | `gold_processing` DAG (hourly, minute 40): **PySpark local mode** over `datalake_silver/` | Parquet, `governance_YYYYMMDD_HHMMSS.parquet`, `storytelling_YYYYMMDD_HHMMSS.parquet` |

* **Governance** — over 100 KPI values per run on completeness, uniqueness, validity, conformity, timeliness,
  consistency, efficiency and volume, each with target and status.
* **Storytelling** — every current storm, its **top-5 historical analogs** from IBTrACS since 1980 (Storm Analog
  Similarity), what those analogs did in the next 72 h, alerts, source comparison, basin climatology and a narrative.
  Analogs describe resemblance; they are not a forecast.

```bat
docker compose build airflow-init
docker compose up airflow-init
docker compose up -d
```
Airflow UI: <http://localhost:8080> (`airflow` / `airflow`). Unpause the three DAGs. **Trigger Gold manually:**
UI → `gold_processing` → ▶ *Trigger DAG*, or `docker compose exec airflow-scheduler airflow dags trigger gold_processing`.
Details: [`workshop_2/README.md`](workshop_2/README.md) (stack) and [`workshop_3/README.md`](workshop_3/README.md) (Gold).

## Dashboards (Workshop 4, final delivery)
Two separate Plotly Dash apps. Final delivery: both read the analytical views of the database (`v_latest_*`,
`v_data_health`, `v_recent_events`); when the database is not reachable they fall back to the newest Gold Parquet
file, as in Workshop 4. With an empty lake (fresh clone) they show the committed Gold sample in
`workshop_4/samples/gold/` and say so in a yellow banner. **Ports changed for the final delivery**: the storytelling
dashboard is now the main monitoring dashboard on 8050 (it gained section 6, *Can I trust the data right now?*:
recent events map and data-health table) and the governance dashboard moved to 8051.

| App | URL | Audience | Reads |
| --- | --- | --- | --- |
| `dashboard/governance_app.py` | <http://localhost:8051> | data team: KPI cards, null rate per field, volume per day and source, outlier rate per field, KPI table with thresholds | `v_latest_governance` |
| `dashboard/storytelling_app.py` | <http://localhost:8050> | emergency-management analyst: the current storm, its five most similar past storms, what they did next, alerts and sources, recent events and data health | `v_latest_storytelling`, `v_data_health`, `v_recent_events` |

**From a fresh clone (Docker only), one command per app:**
```bat
git clone https://github.com/Estebxnnnn/Data_Analysis_Programming.git
cd Data_Analysis_Programming
docker compose up -d --build dashboard-storytelling
docker compose up -d --build dashboard-governance
```
The dashboard image (`dashboard/Dockerfile`, python:3.12-slim + Dash) is independent of the Airflow image; the first
build downloads Dash and takes 1–5 minutes, later builds use the cache. To see live data instead of the sample, start the pipeline as above (`airflow-init`, then
`docker compose up -d`, unpause the DAGs at <http://localhost:8080>, trigger `gold_processing`). Both pages reload the
newest Gold file every 5 minutes and with their **Refresh** button.

**Without Docker** (Python 3.10+):
```bat
pip install -r dashboard/requirements.txt
python dashboard/governance_app.py
python dashboard/storytelling_app.py
```

Tests of both apps: `docker compose run --rm dashboard-governance python -m pytest -p no:cacheprovider tests/test_dashboards.py`.
Design and component list: [`workshop_4/dashboard_design.md`](workshop_4/dashboard_design.md); integration changes and
clean-state run: [`workshop_4/integration_log.md`](workshop_4/integration_log.md).

## Ingestion CLI (common technical contract)
`ingest.py` runs the same code as the pipeline, without Airflow:

| Command | What it does | Output |
| --- | --- | --- |
| `python ingest.py --mode historical --source ibtracs_since1980` | conditional download of the IBTrACS since-1980 CSV and build of the 1980–present reference used by the analog search; skipped when the archive has not changed | `datalake_silver/_reference/` |
| `python ingest.py --mode historical --source gdacs_tc_archive` | GDACS tropical-cyclone events, one window per month since 2015, every page saved unmodified; watermark = last completed month, so a second run fetches only new months (`--since YYYY-MM`, `--force`) | `data/raw/gdacs_tc_archive/` |
| `python ingest.py --mode incremental` | one Bronze run: GDACS last 7 days + IBTrACS ACTIVE (conditional GET), validation, raw JSON and the run manifest that starts Silver | `datalake_bronze/` |

## Deliverables
| Workshop | Report (IEEE, PDF) | Main material |
| --- | --- | --- |
| 1 | [`docs/report/group4_workshop1.pdf`](docs/report/group4_workshop1.pdf) | [`workshop_1/`](workshop_1/README.md): sources, mapping, ingestion contract |
| 2 | [`workshop_2/report/group4_workshop2.pdf`](workshop_2/report/group4_workshop2.pdf) | [`workshop_2/`](workshop_2/README.md): Docker + Airflow, Bronze and Silver DAGs |
| 3 | [`workshop_3/report/group4_workshop3.pdf`](workshop_3/report/group4_workshop3.pdf) | [`workshop_3/`](workshop_3/README.md): PySpark Gold, governance KPIs, analogs |
| 4 | [`workshop_4/report/group4_workshop4.pdf`](workshop_4/report/group4_workshop4.pdf) | [`workshop_4/`](workshop_4/README.md): dashboards, integration log |
| Final | [`final/report/group4_final_report.pdf`](final/report/group4_final_report.pdf) | [`final/`](final/README.md): paper, slides, poster, evidence |

## Repository structure
```
.
├── docker-compose.yml        # Airflow (webserver, scheduler, triggerer) + PostgreSQL metadata DB
├── airflow/                  # Dockerfile, requirements-airflow.txt, dags/, logs/, plugins/
├── datalake_bronze/          # raw JSON per source and run (+ _pending/_claimed manifests, _state/, _errors/)
├── datalake_silver/          # Parquet per Silver run (+ _manifest.jsonl, _rejected/, _reference/ 1980- baseline)
├── datalake_gold/            # governance_*.parquet and storytelling_*.parquet (PySpark)
├── ingest.py                 # CLI: --mode historical (IBTrACS since 1980, GDACS archive) | incremental (one Bronze run)
├── config/                   # sources.yaml (URL, format, schedule, watermark, license), indicator.yaml, matching.yaml
├── src/tcmon/                # ingestion package
│   ├── http_client.py        # polite client: UA, throttling, retries, conditional GET, raw + .meta.json
│   ├── sources/              # ibtracs.py, gdacs.py, nhc.py
│   ├── normalization/        # units.py, canonical.py (canonical event model)
│   ├── pipeline/             # bronze.py, silver.py, schema.py, paths.py, reference.py
│   ├── gold/                 # spark.py, inventory.py, governance.py, analogs.py, storytelling.py (Workshop 3)
│   ├── warehouse/            # db.py, load.py (idempotent loads), matching.py (event identification) - final
│   ├── tools/                # reset_lake, verify_pipeline, sas_sensitivity
│   └── storage/              # landing zone paths (DB writer in Workshop 2)
├── data/raw/                 # raw landing zone (git-ignored)
├── sql/                      # 001 schema draft (Workshop 1), 002 canonical schema + views (final)
├── dashboard/                # storytelling_app.py (:8050), governance_app.py (:8051), common.py, Dockerfile
├── tests/                    # pytest; tests/fixtures/ = recorded responses
├── notebooks/                # 01 source profiling, 02 Silver, 03 data-quality findings, 04 Gold preview
├── docs/architecture.md      # architecture overview + diagram
├── docs/data_dictionary.md   # canonical model: tables, units, source mappings
├── docs/report/              # Workshop 1 report: IEEE-format PDF + LaTeX source
├── workshop_1/               # mapping, ER diagram, ingestion contract, samples, evidence, tools
├── workshop_2/               # report, preprocessing specification, evidence
├── workshop_3/               # report, data-quality findings, Gold specification, evidence, Gold samples
├── workshop_4/               # report, dashboard design, integration log, evidence, Gold samples
├── .env.example
└── requirements.txt
```

## Quick start
```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env                     # set TCMON_USER_AGENT with a contact e-mail
python -m pytest -q                      # offline tests (Spark and Dash tests skip when not installed)
python ingest.py --list-sources
python ingest.py --mode historical --dry-run   # print the plan
python ingest.py --mode historical             # IBTrACS since 1980 (~145 MB) + GDACS archive 2015-, resumable
python ingest.py --mode incremental            # one Bronze run (what the bronze_ingestion DAG does every hour)
python workshop_1/tools/collect_samples.py   # real queries -> workshop_1/samples, data/raw
jupyter notebook notebooks/01_source_profiling.ipynb
python dashboard/storytelling_app.py     # http://localhost:8050
python dashboard/governance_app.py       # http://localhost:8051
```

## Status
| Workshop | Scope | Status |
| --- | --- | --- |
| 1 | Hazard definition, four sources validated, profiling, canonical mapping, ingestion contract, project definition | done — evidence captured 14 Nov 2026 (`workshop_1/evidence/`) |
| 2 | Docker + Airflow stack, Bronze ingestion DAG, Silver preprocessing DAG with FileSensor | done |
| 3 | Pipeline improvements from real findings, PySpark Gold layer, governance KPIs, storytelling with historical analogs | done (branch `workshop-3`) |
| 4 | Clean-state end-to-end run, integration checks, governance and storytelling dashboards | done (branch `workshop-4`, tag `v1.0-workshop4`) |
| Final | Canonical PostgreSQL model, `ingest.py` historical / incremental / status, event matching, data-health panel, integrated report, paper, poster and slides | done (tag `v1.0-final`, folder `final/`) |
