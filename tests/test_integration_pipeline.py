"""End-to-end test: three incremental runs against a real PostgreSQL + the mock API.

Opt-in because it DROPS the dw/etl/staging schemas of the target database:

    RUN_INTEGRATION_TESTS=1 WAREHOUSE_DB_URL=postgresql+psycopg2://etl:etl@127.0.0.1:5433/ecommerce_dw \
        pytest tests/test_integration_pipeline.py
"""
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path

import pytest
import requests

pytestmark = pytest.mark.skipif(os.getenv("RUN_INTEGRATION_TESTS") != "1",
                                reason="set RUN_INTEGRATION_TESTS=1 to run against PostgreSQL")
ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture(scope="module")
def env(tmp_path_factory):
    data_dir = tmp_path_factory.mktemp("data")
    shutil.copytree(ROOT / "data" / "incoming", data_dir / "incoming")
    os.environ["ETL_DATA_DIR"] = str(data_dir)
    os.environ.setdefault("PRODUCT_API_URL", "http://127.0.0.1:8000")
    os.environ.setdefault("PRODUCT_SITE_URL", "http://127.0.0.1:8000")

    server = None
    try:
        requests.get(os.environ["PRODUCT_API_URL"] + "/health", timeout=2)
    except requests.RequestException:
        server = subprocess.Popen([sys.executable, str(ROOT / "mock_api" / "server.py")])
        time.sleep(1.5)

    from sqlalchemy import text

    from etl.db import get_engine
    with get_engine().begin() as conn:
        for schema in ("dw", "etl", "staging"):
            conn.execute(text(f"DROP SCHEMA IF EXISTS {schema} CASCADE"))
    yield get_engine()
    if server:
        server.terminate()


def scalar(engine, sql):
    from sqlalchemy import text
    with engine.connect() as conn:
        return conn.execute(text(sql)).scalar()


def test_three_incremental_runs(env):
    from etl.pipeline import run_all

    counts = []
    for i in (1, 2, 3):
        run_all(f"it_run_{i}")
        counts.append(scalar(env, "SELECT count(*) FROM dw.fact_sales"))
    assert counts[0] < counts[1] < counts[2], "each run should append the next batch"
    assert scalar(env, "SELECT count(*) FROM etl.file_registry") == 9

    # SCD2: changed customers have a closed historical version + one current version
    assert scalar(env, "SELECT count(*) FROM dw.dim_customer WHERE NOT is_current") > 0
    assert scalar(env, """SELECT count(*) FROM (SELECT customer_id FROM dw.dim_customer
                          GROUP BY 1 HAVING count(*) FILTER (WHERE is_current) <> 1) x""") == 0
    # status updates arriving in later batches changed existing fact rows instead of duplicating them
    assert scalar(env, "SELECT count(*) FROM dw.fact_sales WHERE updated_at > inserted_at") > 0
    assert scalar(env, "SELECT count(*) FROM etl.pipeline_runs WHERE status = 'success'") == 3
    assert scalar(env, "SELECT count(*) FROM etl.dq_results WHERE severity='error' AND NOT passed") == 0
    assert scalar(env, "SELECT count(*) FROM dw.vw_monthly_category_sales") > 0


def test_rerun_without_new_files_is_idempotent(env):
    from etl.pipeline import run_all

    before = scalar(env, "SELECT count(*) || ':' || sum(net_amount) FROM dw.fact_sales")
    run_all("it_run_noop")
    after = scalar(env, "SELECT count(*) || ':' || sum(net_amount) FROM dw.fact_sales")
    assert before == after
