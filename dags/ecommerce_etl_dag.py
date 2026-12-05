"""Airflow DAG: E-commerce data integration & analytics pipeline (SQL Server warehouse).

                  ┌─ extract_olist   (Hugging Face: Olist CSV + JSON monthly batches) ─┐
    init_schema ──┼─ extract_amazon  (Hugging Face: Amazon Reviews 2023, streamed)    ─┼─► validate
                  └─ scrape_states   (Wikipedia, robots.txt honoured)                 ─┘
    validate ─► transform ─► load ─► quality_check ─► finalize_run

* Each task calls one stage function from ``etl.pipeline``. The Airflow ``run_id`` is the
  pipeline run id, so every artefact (work files, rejects, DQ results, file registry rows)
  traces back to the DAG run that produced it.
* Extract tasks hit the network: more retries with exponential backoff. Validation and
  quality failures are about the data, so they get one retry only.
* Stages are idempotent (single-transaction load + MERGE), so retries are always safe.
* ``on_failure_callback`` records the error in ``etl.pipeline_runs``.
"""
from __future__ import annotations

import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

log = logging.getLogger("airflow.task")

XCOM_TASKS = {"extract_olist": "extract_olist", "extract_amazon": "extract_amazon",
              "scrape_states": "extract_states", "validate": "validate", "transform": "transform",
              "load": "load", "quality_check": "quality"}


def run_stage(stage: str, **context) -> dict:
    from etl.pipeline import STAGES  # imported lazily: keeps DAG parsing fast

    run_id = context["run_id"]
    log.info("Running stage '%s' for run_id=%s (try %s)", stage, run_id, context["ti"].try_number)
    result = STAGES[stage](run_id)
    log.info("Stage '%s' result: %s", stage, result)
    return result  # pushed to XCom -> visible in the UI and collected by finalize_run


def finalize_run(**context) -> dict:
    from etl import db

    ti = context["ti"]
    stats = {task: ti.xcom_pull(task_ids=task) for task in XCOM_TASKS}
    db.finish_run(context["run_id"], "success", stats)
    log.info("Pipeline run %s finished successfully", context["run_id"])
    return {"status": "success"}


def on_failure(context) -> None:
    """Called after the last retry of a task failed."""
    from etl import db

    ti = context["task_instance"]
    error = f"{ti.task_id}: {context.get('exception')}"
    log.error("Pipeline run %s FAILED - %s", context["run_id"], error)
    try:
        db.finish_run(context["run_id"], "failed", error=error[:2000])
    except Exception:  # never let the callback hide the original error
        log.exception("Could not record failure in etl.pipeline_runs")


def on_retry(context) -> None:
    ti = context["task_instance"]
    log.warning("Task %s failed (try %s) - will retry: %s", ti.task_id, ti.try_number,
                context.get("exception"))


default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(seconds=30),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=10),
    "execution_timeout": timedelta(minutes=45),
    "on_failure_callback": on_failure,
    "on_retry_callback": on_retry,
}


def _task(task_id: str, stage: str, **kwargs) -> PythonOperator:
    return PythonOperator(task_id=task_id, python_callable=run_stage, op_kwargs={"stage": stage}, **kwargs)


with DAG(
    dag_id="ecommerce_etl_pipeline",
    description="Olist + Amazon + Wikipedia -> Validate -> Transform -> SQL Server star schema -> DQ",
    default_args=default_args,
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,  # incremental loads must not overlap
    tags=["ecommerce", "etl", "sql-server", "star-schema"],
    doc_md=__doc__,
) as dag:
    init_schema = _task("init_schema", "init", retries=5)
    extracts = [
        _task("extract_olist", "extract_olist", retries=3),
        _task("extract_amazon", "extract_amazon", retries=3),
        _task("scrape_states", "extract_states", retries=3),
    ]
    validate = _task("validate", "validate", retries=1)        # bad data won't fix itself
    transform = _task("transform", "transform")
    load = _task("load", "load")
    quality_check = _task("quality_check", "quality", retries=1)
    finalize = PythonOperator(task_id="finalize_run", python_callable=finalize_run)

    init_schema >> extracts >> validate >> transform >> load >> quality_check >> finalize
