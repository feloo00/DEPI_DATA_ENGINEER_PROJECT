"""QUALITY CHECK stage - post-load data-quality tests on the warehouse.

Each check is a SQL query returning one number (the "observed value") and a rule
deciding whether that number passes. Results are stored in ``etl.dq_results``.
A failed check with severity ``error`` fails the run; ``warning`` only logs.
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
    Check("fact_sales_not_empty",
          "SELECT count(*) FROM dw.fact_sales",
          lambda v: v > 0, description="fact table has rows"),
    Check("batch_lines_all_loaded",
          """SELECT count(*) FROM staging.batch_sales s
             LEFT JOIN dw.fact_sales f USING (order_id, line_number)
             WHERE f.sales_key IS NULL""",
          lambda v: v == 0, description="every cleaned order line of this batch reached the fact"),
    Check("batch_revenue_reconciles",
          """SELECT coalesce(abs(sum(s.net_amount) - sum(f.net_amount)), 0)
             FROM staging.batch_sales s JOIN dw.fact_sales f USING (order_id, line_number)""",
          lambda v: v < 0.01, description="net amount in staging == net amount in fact"),
    Check("fact_orphan_keys",
          """SELECT count(*) FROM dw.fact_sales f
             LEFT JOIN dw.dim_customer c ON c.customer_key = f.customer_key
             LEFT JOIN dw.dim_product  p ON p.product_key  = f.product_key
             LEFT JOIN dw.dim_date     d ON d.date_key     = f.date_key
             WHERE c.customer_key IS NULL OR p.product_key IS NULL OR d.date_key IS NULL""",
          lambda v: v == 0, description="referential integrity fact -> dimensions"),
    Check("fact_amounts_consistent",
          """SELECT count(*) FROM dw.fact_sales
             WHERE net_amount < 0 OR abs(gross_amount - discount_amount - net_amount) > 0.01
                OR abs(quantity * unit_price - gross_amount) > 0.01""",
          lambda v: v == 0, description="gross - discount = net, no negative revenue"),
    Check("customer_single_current_version",
          """SELECT count(*) FROM (SELECT customer_id FROM dw.dim_customer
             GROUP BY customer_id HAVING count(*) FILTER (WHERE is_current) <> 1) x""",
          lambda v: v == 0, description="SCD2: exactly one current row per customer"),
    Check("customer_no_overlapping_versions",
          """SELECT count(*) FROM dw.dim_customer a JOIN dw.dim_customer b
               ON a.customer_id = b.customer_id AND a.customer_key < b.customer_key
              AND a.valid_from < b.valid_to AND b.valid_from < a.valid_to""",
          lambda v: v == 0, description="SCD2: validity windows do not overlap"),
    Check("product_unique_business_key",
          "SELECT count(*) - count(DISTINCT product_id) FROM dw.dim_product",
          lambda v: v == 0),
    Check("product_price_present",
          "SELECT count(*) FROM dw.dim_product WHERE list_price IS NULL",
          lambda v: v == 0, description="every product has a price (imputed if missing)"),
    Check("product_imputed_price_ratio",
          "SELECT coalesce(avg(price_imputed::int), 0) FROM dw.dim_product",
          lambda v: v <= 0.10, severity="warning"),
    Check("customer_missing_email_ratio",
          "SELECT coalesce(avg((email IS NULL)::int), 0) FROM dw.dim_customer WHERE is_current",
          lambda v: v <= 0.10, severity="warning"),
    Check("sales_pending_payment_ratio",
          "SELECT coalesce(avg((payment_status = 'pending')::int), 0) FROM dw.fact_sales",
          lambda v: v <= 0.05, severity="warning",
          description="share of order lines without a payment record"),
    Check("payment_amount_mismatch_orders",
          """SELECT count(*) FROM (
               SELECT f.order_id, sum(f.net_amount) AS order_total
               FROM dw.fact_sales f GROUP BY f.order_id) o
             JOIN (SELECT order_id, max(amount) AS paid FROM staging.payments
                   WHERE payment_status = 'success' GROUP BY order_id) p USING (order_id)
             WHERE abs(o.order_total - p.paid) > 0.05 * greatest(o.order_total, 1)""",
          lambda v: v <= 25, severity="warning",
          description="orders whose paid amount differs >5% from the order total"),
]


def run_quality_checks(run_id: str, engine: Engine | None = None,
                       checks: list[Check] | None = None) -> dict:
    engine = engine or get_engine()
    checks = checks or CHECKS
    results = []
    with engine.connect() as conn:
        for chk in checks:
            value = float(conn.execute(text(chk.sql)).scalar() or 0)
            ok = bool(chk.passes(value))
            results.append({"run_id": run_id, "check_name": chk.name, "severity": chk.severity,
                            "passed": ok, "observed_value": value, "details": chk.description})
            level = log.info if ok else (log.error if chk.severity == "error" else log.warning)
            level("DQ %-34s %-7s observed=%s", chk.name, "PASS" if ok else "FAIL", round(value, 4))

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
