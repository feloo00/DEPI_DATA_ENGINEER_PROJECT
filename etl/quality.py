"""QUALITY CHECK stage - post-load data-quality tests on the warehouse (T-SQL).

Each check is a query returning one number (the observed value) and a rule deciding whether
it passes. Results are stored in ``etl.dq_results``. A failed ``error`` check fails the run;
a failed ``warning`` check is only logged / recorded.
"""
from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass

from sqlalchemy import text
from sqlalchemy.engine import Engine

from etl.db import get_engine
from etl.logger import get_logger

log = get_logger("quality")


class DataQualityError(Exception):
    """At least one error-severity data-quality check failed."""


@dataclass(frozen=True)
class Check:
    name: str
    sql: str
    passes: Callable[[float], bool]
    severity: str = "error"
    description: str = ""


CHECKS: list[Check] = [
    # --- completeness & reconciliation (this batch) ---------------------------------
    Check("fact_sales_not_empty", "SELECT COUNT(*) FROM dw.fact_sales", lambda v: v > 0,
          description="fact table has rows"),
    Check("batch_items_all_loaded",
          """SELECT COUNT(*) FROM staging.batch_sales s
             WHERE NOT EXISTS (SELECT 1 FROM dw.fact_sales f
                               WHERE f.order_id = s.order_id AND f.order_item_id = s.order_item_id)""",
          lambda v: v == 0, description="every cleaned order item of this batch reached the fact"),
    Check("batch_revenue_reconciles",
          """SELECT ABS(ISNULL(SUM(s.price), 0) - ISNULL(SUM(f.price), 0))
             FROM staging.batch_sales s
             JOIN dw.fact_sales f ON f.order_id = s.order_id AND f.order_item_id = s.order_item_id""",
          lambda v: v < 0.01, description="price total in staging == price total in fact"),
    Check("amazon_batch_reviews_loaded",
          """SELECT COUNT(*) FROM staging.batch_amazon_reviews r
             WHERE NOT EXISTS (SELECT 1 FROM dw.fact_amazon_review x WHERE x.review_id = r.review_id)""",
          lambda v: v == 0, description="every cleaned Amazon review reached the fact"),
    # --- integrity --------------------------------------------------------------------
    Check("fact_orphan_keys",
          """SELECT COUNT(*) FROM dw.fact_sales f
             WHERE NOT EXISTS (SELECT 1 FROM dw.dim_customer c WHERE c.customer_key = f.customer_key)
                OR NOT EXISTS (SELECT 1 FROM dw.dim_product p WHERE p.product_key = f.product_key)
                OR NOT EXISTS (SELECT 1 FROM dw.dim_seller s WHERE s.seller_key = f.seller_key)
                OR NOT EXISTS (SELECT 1 FROM dw.dim_date d WHERE d.date_key = f.date_key)""",
          lambda v: v == 0, description="referential integrity fact -> dimensions"),
    Check("fact_amounts_consistent",
          "SELECT COUNT(*) FROM dw.fact_sales WHERE ABS(price + freight_value - item_total) > 0.01",
          lambda v: v == 0, description="item_total = price + freight"),
    Check("fact_customer_version_matches_order_date",
          """SELECT COUNT(*) FROM dw.fact_sales f JOIN dw.dim_customer c ON c.customer_key = f.customer_key
             WHERE f.purchase_ts < c.valid_from OR f.purchase_ts >= c.valid_to""",
          lambda v: v == 0, description="SCD2: facts point to the version valid at purchase time"),
    Check("customer_single_current_version",
          """SELECT COUNT(*) FROM (SELECT customer_unique_id FROM dw.dim_customer GROUP BY customer_unique_id
             HAVING SUM(CAST(is_current AS INT)) <> 1) x""",
          lambda v: v == 0, description="SCD2: exactly one current row per customer"),
    Check("customer_no_overlapping_versions",
          """SELECT COUNT(*) FROM dw.dim_customer a JOIN dw.dim_customer b
               ON a.customer_unique_id = b.customer_unique_id AND a.customer_key < b.customer_key
              AND a.valid_from < b.valid_to AND b.valid_from < a.valid_to""",
          lambda v: v == 0, description="SCD2: validity windows do not overlap"),
    Check("state_dimension_complete",
          "SELECT COUNT(*) FROM dw.dim_state",
          lambda v: v == 27, description="26 states + Federal District scraped"),
    Check("customer_state_known",
          """SELECT COUNT(*) FROM dw.dim_customer c
             WHERE NOT EXISTS (SELECT 1 FROM dw.dim_state s WHERE s.state_code = c.state)""",
          lambda v: v == 0, description="every customer state exists in dim_state"),
    Check("amazon_review_orphans",
          """SELECT COUNT(*) FROM dw.fact_amazon_review r
             WHERE NOT EXISTS (SELECT 1 FROM dw.dim_amazon_product p
                               WHERE p.amazon_product_key = r.amazon_product_key)""",
          lambda v: v == 0),
    # --- warnings: plausibility of real-world data ------------------------------------
    Check("order_payment_mismatch_ratio",
          """SELECT ISNULL(AVG(CASE WHEN ABS(o.total - o.paid) > 0.05 * o.total THEN 1.0 ELSE 0 END), 0)
             FROM (SELECT order_id, SUM(item_total) AS total, MAX(order_paid_amount) AS paid
                   FROM dw.fact_sales WHERE order_paid_amount IS NOT NULL GROUP BY order_id) o""",
          lambda v: v <= 0.05, severity="warning",
          description="orders whose payments differ >5% from items + freight"),
    Check("product_unknown_category_ratio",
          "SELECT ISNULL(AVG(CASE WHEN category = 'Unknown' THEN 1.0 ELSE 0 END), 0) FROM dw.dim_product",
          lambda v: v <= 0.03, severity="warning"),
    Check("sales_without_review_ratio",
          "SELECT ISNULL(AVG(CASE WHEN review_score IS NULL THEN 1.0 ELSE 0 END), 0) FROM dw.fact_sales",
          lambda v: v <= 0.05, severity="warning"),
    Check("amazon_missing_price_ratio",
          "SELECT ISNULL(AVG(CASE WHEN price_usd IS NULL THEN 1.0 ELSE 0 END), 0) FROM dw.dim_amazon_product",
          lambda v: v <= 0.90, severity="warning",
          description="Amazon metadata often has no price - informational"),
]


def run_quality_checks(run_id: str, engine: Engine | None = None, checks: list[Check] | None = None) -> dict:
    engine = engine or get_engine()
    checks = checks or CHECKS
    results = []
    with engine.connect() as conn:
        for chk in checks:
            value = float(conn.execute(text(chk.sql)).scalar() or 0)
            ok = bool(chk.passes(value))
            results.append({"run_id": run_id, "check_name": chk.name, "severity": chk.severity,
                            "passed": ok, "observed_value": round(value, 4), "details": chk.description})
            level = log.info if ok else (log.error if chk.severity == "error" else log.warning)
            level("DQ %-42s %-5s observed=%s", chk.name, "PASS" if ok else "FAIL", round(value, 4))

    with engine.begin() as conn:
        conn.execute(text("DELETE FROM etl.dq_results WHERE run_id = :r"), {"r": run_id})
        conn.execute(text("""
            INSERT INTO etl.dq_results (run_id, check_name, severity, passed, observed_value, details)
            VALUES (:run_id, :check_name, :severity, :passed, :observed_value, :details)
        """), results)

    failed_errors = [r["check_name"] for r in results if not r["passed"] and r["severity"] == "error"]
    summary = {"checks": len(results), "passed": sum(r["passed"] for r in results),
               "failed_errors": failed_errors,
               "failed_warnings": [r["check_name"] for r in results
                                   if not r["passed"] and r["severity"] == "warning"]}
    if failed_errors:
        raise DataQualityError(f"Data-quality checks failed: {failed_errors}")
    log.info("Quality checks passed: %s", summary)
    return summary
