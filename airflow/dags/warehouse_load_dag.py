"""Load the data lake into the canonical PostgreSQL model (final delivery).

Every 15 minutes (minute 10, 25, 40, 55, after the Silver runs) it loads, in this order:
the source catalogue, the Bronze ingestion log as ingestion_run rows, new Silver files as
event + domain rows (upsert by provider key, rewritten only when the content hash changes),
quarantined records, watermarks (ingestion_state), the GDACS<->IBTrACS event matching
(event_group) and new Gold files (gold_* tables read by the dashboards).
Everything is idempotent: a re-run with nothing new changes nothing.
"""
from __future__ import annotations

import logging
import sys
from datetime import timedelta

import pendulum
from airflow.decorators import dag, task

sys.path.insert(0, "/opt/airflow/src")

log = logging.getLogger(__name__)


@dag(
    dag_id="warehouse_load",
    description="Silver/Gold -> canonical PostgreSQL model (event, event_group, ingestion_run, ...)",
    schedule="10,25,40,55 * * * *",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "team4", "retries": 2, "retry_delay": timedelta(minutes=2),
                  "retry_exponential_backoff": True, "execution_timeout": timedelta(minutes=20)},
    tags=["warehouse", "postgres", "tropical-cyclones"],
    doc_md=__doc__,
)
def warehouse_load():

    @task
    def sync() -> dict:
        from tcmon.warehouse import load
        out = load.sync_all()
        log.info("Warehouse sync result: %s", out)
        return {k: v for k, v in out.items() if k != "matching"}

    sync()


warehouse_load()
