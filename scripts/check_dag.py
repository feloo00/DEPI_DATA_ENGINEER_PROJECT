"""Fail if the DAG folder has import errors or the pipeline DAG has an unexpected shape.

Run inside the Airflow image (CI does this):  python scripts/check_dag.py
"""
import sys

from airflow.models import DagBag

EXPECTED_UPSTREAM = {
    "init_schema": set(),
    "extract_olist": {"init_schema"},
    "extract_amazon": {"init_schema"},
    "scrape_states": {"init_schema"},
    "validate": {"extract_olist", "extract_amazon", "scrape_states"},
    "transform": {"validate"},
    "load": {"transform"},
    "quality_check": {"load"},
    "finalize_run": {"quality_check"},
}

bag = DagBag(dag_folder="/opt/airflow/dags", include_examples=False)
if bag.import_errors:
    print("DAG import errors:", bag.import_errors)
    sys.exit(1)
dag = bag.get_dag("ecommerce_etl_pipeline")
actual = {t.task_id: set(t.upstream_task_ids) for t in dag.tasks}
print("tasks:", " >> ".join(t.task_id for t in dag.topological_sort()))
if actual != EXPECTED_UPSTREAM:
    print("unexpected dependencies:", actual)
    sys.exit(1)
print("DAG OK")
