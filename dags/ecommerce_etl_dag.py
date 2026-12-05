"""Airflow DAG: E-commerce data integration & analytics pipeline.

init_schema >> extract >> validate >> transform >> load >> quality_check >> finalize_run

* Each task calls one stage function from ``etl.pipeline``; the Airflow ``run_id`` is
  the pipeline run id, so every artefact (work files, rejects, DQ results, file
  registry rows) can be traced back to the DAG run that produced it.
* Retries with exponential backoff are configured for every task. Stages are
  idempotent (load is a single transaction + upserts), so a retry is always safe.
* When a task fails for good, ``on_failure_callback`` marks the run as failed in
  ``etl.pipeline_runs`` with the error message.
"""
from __future__ import annotations

import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

log = logging.getLogger("airflow.task")

STAGE_TASKS = ["extract", "validate", "transform", "load", "quality"]


def run_stage(stage: str, **context) -> dict:
    from etl.pipeline import STAGES  # imported lazily: keeps DAG parsing fast

    run_id = context["run_id"]
    log.info("Running stage '%s' for run_id=%s (try %s)", stage, run_id, context["ti"].try_number)
    result = STAGES[stage](run_id)
    log.info("Stage '%s' result: %s", stage, result)
    return result  # pushed to XCom -> visible in the UI and used by finalize_run


def finalize_run(**context) -> dict:
    from etl import db

    ti = context["ti"]
    stats = {t: ti.xcom_pull(task_ids=t if t != "quality" else "quality_check") for t in STAGE_TASKS}
    db.finish_run(context["run_id"], "success", stats)
    log.info("Pipeline run %s finished successfully", context["run_id"])
    return stats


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
    "retries": 3,
    "retry_delay": timedelta(seconds=30),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=10),
    "execution_timeout": timedelta(minutes=30),
    "on_failure_callback": on_failure,
    "on_retry_callback": on_retry,
}

with DAG(
    dag_id="ecommerce_etl_pipeline",
    description="Extract -> Validate -> Transform -> Load -> Quality Check into the sales star schema",
    default_args=default_args,
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,  # incremental loads must not overlap
    tags=["ecommerce", "etl", "star-schema"],
    doc_md=__doc__,
) as dag:
    init_schema = PythonOperator(task_id="init_schema", python_callable=run_stage,
                                 op_kwargs={"stage": "init"})
    extract = PythonOperator(task_id="extract", python_callable=run_stage,
                             op_kwargs={"stage": "extract"})
    validate = PythonOperator(task_id="validate", python_callable=run_stage,
                              op_kwargs={"stage": "validate"}, retries=1)  # bad data won't fix itself
    transform = PythonOperator(task_id="transform", python_callable=run_stage,
                               op_kwargs={"stage": "transform"})
    load = PythonOperator(task_id="load", python_callable=run_stage,
                          op_kwargs={"stage": "load"})
    quality_check = PythonOperator(task_id="quality_check", python_callable=run_stage,
                                   op_kwargs={"stage": "quality"}, retries=1)
    finalize = PythonOperator(task_id="finalize_run", python_callable=finalize_run)

    init_schema >> extract >> validate >> transform >> load >> quality_check >> finalize
