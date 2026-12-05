"""Fail if the DAG folder has import errors or the pipeline DAG has an unexpected shape.

Run inside the Airflow image (CI does this):  python scripts/check_dag.py
"""
import sys

from airflow.models import DagBag

EXPECTED = ["init_schema", "extract", "validate", "transform", "load", "quality_check", "finalize_run"]

bag = DagBag(dag_folder="/opt/airflow/dags", include_examples=False)
if bag.import_errors:
    print("DAG import errors:", bag.import_errors)
    sys.exit(1)
dag = bag.get_dag("ecommerce_etl_pipeline")
order = [t.task_id for t in dag.topological_sort()]
print("task order:", " >> ".join(order))
if order != EXPECTED:
    print("unexpected task order, expected:", EXPECTED)
    sys.exit(1)
print("DAG OK")
