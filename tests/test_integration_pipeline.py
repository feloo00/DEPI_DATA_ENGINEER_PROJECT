"""End-to-end test against a real SQL Server, the committed Olist sample and live Hugging Face /
Wikipedia sources (small caps). Opt-in because it DROPS the target database:

    RUN_INTEGRATION_TESTS=1 WAREHOUSE_DB_URL=mssql+pymssql://sa:Etl_Local_2026x@127.0.0.1:14330/ecommerce_dw_test \
        pytest tests/test_integration_pipeline.py
"""
import os

import pytest

pytestmark = pytest.mark.skipif(os.getenv("RUN_INTEGRATION_TESTS") != "1",
                                reason="set RUN_INTEGRATION_TESTS=1 to run against SQL Server")


@pytest.fixture(scope="module")
def engine(tmp_path_factory):
    os.environ.update({
        "ETL_DATA_DIR": str(tmp_path_factory.mktemp("data")),
        "OLIST_SOURCE": "sample",
        "ETL_MAX_BATCHES_PER_RUN": "1",
        "AMAZON_MAX_PRODUCTS": os.getenv("AMAZON_MAX_PRODUCTS", "1500"),
        "AMAZON_MAX_REVIEWS": os.getenv("AMAZON_MAX_REVIEWS", "15000"),
    })
    from sqlalchemy import create_engine, text
    from sqlalchemy.engine import make_url

    from etl.config import get_settings
    from etl.db import get_engine

    url = make_url(get_settings().db_url)
    master = create_engine(url.set(database="master"), isolation_level="AUTOCOMMIT")
    with master.connect() as conn:
        conn.execute(text(f"IF DB_ID(N'{url.database}') IS NOT NULL BEGIN "
                          f"ALTER DATABASE [{url.database}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; "
                          f"DROP DATABASE [{url.database}]; END"))
    master.dispose()
    yield get_engine()


def scalar(engine, sql):
    from sqlalchemy import text
    with engine.connect() as conn:
        return conn.execute(text(sql)).scalar()


def test_three_monthly_runs_then_noop(engine):
    from etl.pipeline import run_all

    facts = []
    for i in (1, 2, 3):
        run_all(f"it_run_{i}")
        facts.append(scalar(engine, "SELECT COUNT(*) FROM dw.fact_sales"))
    assert facts[0] < facts[1] < facts[2], "each run appends the next monthly batch"
    assert scalar(engine, "SELECT COUNT(DISTINCT LEFT(file_name, 13)) FROM etl.file_registry "
                          "WHERE file_name LIKE 'olist/20%'") == 3

    # SCD2: real customers who moved have a closed version and one current version
    assert scalar(engine, "SELECT COUNT(*) FROM dw.dim_customer WHERE is_current = 0") > 0
    assert scalar(engine, """SELECT COUNT(*) FROM (SELECT customer_unique_id FROM dw.dim_customer
                             GROUP BY customer_unique_id HAVING SUM(CAST(is_current AS INT)) <> 1) x""") == 0
    assert scalar(engine, "SELECT COUNT(*) FROM dw.dim_state") == 27
    assert scalar(engine, "SELECT COUNT(*) FROM dw.fact_amazon_review") > 0
    assert scalar(engine, "SELECT COUNT(*) FROM etl.pipeline_runs WHERE status = 'success'") == 3
    assert scalar(engine, "SELECT COUNT(*) FROM etl.dq_results WHERE severity = 'error' AND passed = 0") == 0
    assert scalar(engine, "SELECT COUNT(*) FROM dw.vw_monthly_sales") == 3

    # a re-run without new data changes nothing
    before = scalar(engine, "SELECT CONCAT(COUNT(*), ':', SUM(price)) FROM dw.fact_sales")
    run_all("it_run_noop")
    assert scalar(engine, "SELECT CONCAT(COUNT(*), ':', SUM(price)) FROM dw.fact_sales") == before


def test_dashboard_renders_on_loaded_warehouse(engine):
    """Runs after the pipeline test: the Streamlit app renders every tab on the loaded warehouse."""
    from streamlit.testing.v1 import AppTest

    from dashboard import data
    from etl.config import get_settings

    os.environ["WAREHOUSE_DB_URL"] = get_settings().db_url
    data.get_engine.cache_clear()
    at = AppTest.from_file("../dashboard/app.py", default_timeout=120).run()
    assert not at.exception, [e.value for e in at.exception]
    assert not at.error, [e.value for e in at.error]
    assert len(at.tabs) == 6
    labels = {mt.label: mt.value for mt in at.metric}
    assert labels["Orders"] != "0" and labels["Revenue (R$)"] not in ("0", "0.00")
