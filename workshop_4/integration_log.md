# Workshop 4 — Integration Log

Adjustments made in Workshop 4 to connect the pipeline to the dashboards. Improvements
made in Workshop 3 (see `workshop_3/data_quality_findings.md`) are not repeated here.

| # | Date | Adjustment | Why | Files |
| --- | --- | --- | --- | --- |
| I1 | 2026-11-28 | Clean-state tool `python -m tcmon.tools.reset_lake` | The guide asks for an end-to-end run from a clean state. The tool moves every Bronze, Silver and Gold file (run state, error bodies and historical reference included) to `datalake_backup/<UTC>/` instead of deleting it, keeps the folder layout, and leaves the Airflow run history untouched. | `src/tcmon/tools/reset_lake.py`, `docker-compose.yml` (mount `./datalake_backup`), `.gitignore` |
| I2 | 2026-11-28 | Cross-layer check `python -m tcmon.tools.verify_pipeline` | Integration has to be verified, not assumed: Bronze record counts, manifest ↔ Parquet files, Silver schema and row counts, lineage to existing Bronze files, latest Gold pair from the same run, columns and sections the dashboards need, Gold computed after the newest Silver run. Saves a Markdown report in `datalake_gold/_checks/`. | `src/tcmon/tools/verify_pipeline.py` |
| I3 | 2026-11-28 | New governance KPI **V10 — outlier rate per numeric field** | The governance dashboard must show outlier rates *per numeric field*; Workshop 3 only had them per rule (V2, V4, V5). V10 gives one value per field (`wind_kt`, `peak_wind_kt`, `pressure_hpa`, `storm_speed_kt`, `storm_dir_deg`, `dist2land_km`): values outside physical bounds, plus the statistical flag for wind and speed. | `src/tcmon/gold/governance.py`, `workshop_3/gold_specification.md`, `tests/test_gold_spark.py` |
| I4 | 2026-11-28 | Delivered samples moved out of the live lake: Workshop 2 Bronze/Silver samples to `workshop_2/samples/`, Workshop 3 Gold samples and fences to `workshop_3/samples/`; the `datalake_*` folders are git-ignored except their layout | A clean-state run would otherwise remove files that earlier deliveries point to, and live data kept appearing as untracked or modified in `git status`. The samples are byte-identical to the committed ones. | `.gitignore`, `workshop_2/samples/`, `workshop_3/samples/`, both READMEs |
| I5 | 2026-11-28 | Dashboard services `dashboard-governance` (:8050) and `dashboard-storytelling` (:8051) in `docker-compose.yml`, built from a small separate image | Installing Dash in the Airflow image would rebuild the 2 GB image (PySpark, Java) and tie Dash to the Airflow constraints file. The dashboards only need pandas, pyarrow and Dash, so `dashboard/Dockerfile` uses `python:3.12-slim`. The repository is mounted read-only; `TCMON_GOLD_DIR` points the apps to `datalake_gold/`. | `dashboard/Dockerfile`, `dashboard/requirements.txt`, `docker-compose.yml`, `requirements.txt` |
| I6 | 2026-11-28 | Workshop 4 Gold sample `workshop_4/samples/gold/*_20261128_160418.parquet` (the first Gold run after the clean reset) | A fresh clone has an empty lake; the dashboards fall back to the newest committed sample and show a banner, so the README procedure works without running the pipeline. | `workshop_4/samples/gold/`, `dashboard/common.py` |
| I7 | 2026-11-28 | Workshop 1 stub `dashboard/app.py` removed | Replaced by the two apps; the guide asks for two separate dashboards. | `dashboard/` |

## End-to-end run from a clean state

1. Pause the three DAGs in the Airflow UI.
2. `docker compose exec airflow-scheduler python -m tcmon.tools.reset_lake --dry-run`, then `--yes`.
3. Trigger `bronze_ingestion`; `silver_processing` picks the batch up through its FileSensor; trigger `gold_processing`.
4. `docker compose exec airflow-scheduler python -m tcmon.tools.verify_pipeline` — every check must be PASS (WARN only for history).
5. Unpause the three DAGs.

## Result of the clean-state run (28 Nov 2026)

| Step | Time (UTC) | Result |
| --- | --- | --- |
| Reset | 15:54:15 | 159 files (159 MB) moved to `datalake_backup/20261128_155415/` |
| Bronze | 15:56:54 | 3 files (GDACS, IBTrACS ACTIVE, run manifest) |
| Silver | 16:01 | 1 Parquet file, 38-field schema, picked up by the FileSensor |
| Gold | 16:04:18 | `governance_20261128_160418.parquet` (128 KPI values, 36 KPI ids), `storytelling_20261128_160418.parquet` (10 sections, 4 storms) |
| Verification | 16:36:13 | 22 checks, all PASS (`evidence/integration_20261128_163613.md`, `evidence/screenshots/integration_check.png`) |
| Dashboards | after the Gold run | both apps on the live Gold files; `tests/test_dashboards.py`: 4 passed |

The two red runs of `gold_processing` in the Airflow list are the Workshop 3 out-of-memory runs of 21 Nov (fixed in
Workshop 3); no run failed after the reset.
