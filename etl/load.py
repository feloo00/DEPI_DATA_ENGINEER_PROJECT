"""LOAD stage - incremental, idempotent load into the PostgreSQL star schema.

All steps run inside ONE database transaction: either the whole batch lands or nothing
does (a failure rolls back, the source files stay unregistered and are picked up again
by the retry / next run).

  1. clean frames  -> staging.batch_*  (truncate + append)
  2. dim_date      -> make sure every order date has a row
  3. dim_product   -> SCD Type 1 upsert (only rows whose attribute hash changed)
  4. dim_customer  -> SCD Type 2: close changed versions, insert new versions
  5. payments      -> staging.payments upsert (keeps full payment history)
  6. fact_sales    -> upsert on (order_id, line_number); point-in-time customer key
  7. fact_sales    -> refresh payment columns from the latest payment per order
  8. etl.file_registry -> mark the batch files as processed
"""
from __future__ import annotations

import json

import pandas as pd
from sqlalchemy import text
from sqlalchemy.engine import Connection, Engine

from etl.config import Settings, get_settings
from etl.db import get_engine
from etl.logger import get_logger
from etl.utils import read_frame, run_dir

log = get_logger("load")

STAGING_COLUMNS = {
    "batch_customers": ["customer_id", "first_name", "last_name", "email", "phone", "city",
                        "country", "segment", "signup_date", "effective_from", "row_hash",
                        "source_file"],
    "batch_products": ["product_id", "product_name", "category", "brand", "list_price",
                       "price_imputed", "currency", "rating", "review_count", "stock_status",
                       "low_stock_units", "row_hash"],
    "batch_sales": ["order_id", "line_number", "customer_id", "product_id", "order_date",
                    "date_key", "quantity", "unit_price", "discount_pct", "gross_amount",
                    "discount_amount", "net_amount", "order_status", "payment_method",
                    "payment_status", "shipping_city", "source_file"],
    "batch_payments": ["transaction_id", "order_id", "payment_method", "amount", "currency",
                       "payment_status", "processed_at", "source_file"],
}

SQL_DIM_DATE_GAPS = """
INSERT INTO dw.dim_date
SELECT to_char(d, 'YYYYMMDD')::int, d::date, extract(day FROM d)::smallint, trim(to_char(d, 'Day')),
       extract(isodow FROM d)::smallint, extract(isodow FROM d) IN (6, 7), extract(week FROM d)::smallint,
       extract(month FROM d)::smallint, trim(to_char(d, 'Month')), extract(quarter FROM d)::smallint,
       extract(year FROM d)::smallint, to_char(d, 'YYYY-MM')
FROM (SELECT DISTINCT order_date::timestamp AS d FROM staging.batch_sales WHERE order_date IS NOT NULL) s
ON CONFLICT (date_key) DO NOTHING
"""

SQL_UPSERT_PRODUCTS = """
INSERT INTO dw.dim_product AS t (product_id, product_name, category, brand, list_price, price_imputed,
                                 currency, rating, review_count, stock_status, low_stock_units, row_hash)
SELECT product_id, product_name, category, brand, list_price, coalesce(price_imputed, false),
       currency, rating, review_count, stock_status, low_stock_units, row_hash
FROM staging.batch_products
ON CONFLICT (product_id) DO UPDATE
   SET product_name = EXCLUDED.product_name, category = EXCLUDED.category, brand = EXCLUDED.brand,
       list_price = EXCLUDED.list_price, price_imputed = EXCLUDED.price_imputed,
       currency = EXCLUDED.currency, rating = EXCLUDED.rating, review_count = EXCLUDED.review_count,
       stock_status = EXCLUDED.stock_status, low_stock_units = EXCLUDED.low_stock_units,
       row_hash = EXCLUDED.row_hash, updated_at = now()
 WHERE t.row_hash IS DISTINCT FROM EXCLUDED.row_hash
"""

# SCD2 step 1: expire the current version of customers whose tracked attributes changed
SQL_SCD2_EXPIRE = """
UPDATE dw.dim_customer d
   SET valid_to = s.effective_from, is_current = FALSE
  FROM staging.batch_customers s
 WHERE d.customer_id = s.customer_id
   AND d.is_current
   AND d.row_hash <> s.row_hash
   AND s.effective_from > d.valid_from
"""

# SCD2 step 2: insert a new current version for new customers and the ones expired above.
# The first version of a customer is valid from its signup date so that historical
# orders resolve to it.
SQL_SCD2_INSERT = """
INSERT INTO dw.dim_customer (customer_id, first_name, last_name, email, phone, city, country, segment,
                             signup_date, row_hash, valid_from, valid_to, is_current, source_file)
SELECT s.customer_id, s.first_name, s.last_name, s.email, s.phone, s.city, s.country, s.segment,
       s.signup_date, s.row_hash,
       CASE WHEN EXISTS (SELECT 1 FROM dw.dim_customer h WHERE h.customer_id = s.customer_id)
            THEN s.effective_from
            ELSE least(s.signup_date::timestamp, s.effective_from) END,
       '9999-12-31', TRUE, s.source_file
FROM staging.batch_customers s
WHERE NOT EXISTS (SELECT 1 FROM dw.dim_customer d WHERE d.customer_id = s.customer_id AND d.is_current)
"""

SQL_UPSERT_PAYMENTS = """
INSERT INTO staging.payments AS t (transaction_id, order_id, payment_method, amount, currency,
                                   payment_status, processed_at, source_file, run_id)
SELECT transaction_id, order_id, payment_method, amount, currency, payment_status, processed_at,
       source_file, :run_id
FROM staging.batch_payments
ON CONFLICT (transaction_id) DO UPDATE
   SET payment_status = EXCLUDED.payment_status, processed_at = EXCLUDED.processed_at,
       loaded_at = now()
 WHERE (t.payment_status, t.processed_at) IS DISTINCT FROM (EXCLUDED.payment_status, EXCLUDED.processed_at)
"""

SQL_UPSERT_FACT = """
INSERT INTO dw.fact_sales AS f (order_id, line_number, date_key, customer_key, product_key, quantity,
                                unit_price, discount_pct, gross_amount, discount_amount, net_amount,
                                order_status, payment_method, payment_status, shipping_city,
                                source_file, run_id)
SELECT s.order_id, s.line_number, s.date_key,
       coalesce(c_pit.customer_key, c_cur.customer_key),
       p.product_key, s.quantity, s.unit_price, s.discount_pct, s.gross_amount, s.discount_amount,
       s.net_amount, s.order_status, s.payment_method, s.payment_status, s.shipping_city,
       s.source_file, :run_id
FROM staging.batch_sales s
JOIN dw.dim_product p ON p.product_id = s.product_id
LEFT JOIN dw.dim_customer c_pit                     -- version valid on the order date
       ON c_pit.customer_id = s.customer_id
      AND s.order_date >= c_pit.valid_from AND s.order_date < c_pit.valid_to
LEFT JOIN dw.dim_customer c_cur                     -- fallback: current version
       ON c_cur.customer_id = s.customer_id AND c_cur.is_current
WHERE coalesce(c_pit.customer_key, c_cur.customer_key) IS NOT NULL
ON CONFLICT (order_id, line_number) DO UPDATE
   SET quantity = EXCLUDED.quantity, unit_price = EXCLUDED.unit_price,
       discount_pct = EXCLUDED.discount_pct, gross_amount = EXCLUDED.gross_amount,
       discount_amount = EXCLUDED.discount_amount, net_amount = EXCLUDED.net_amount,
       order_status = EXCLUDED.order_status, shipping_city = EXCLUDED.shipping_city,
       source_file = EXCLUDED.source_file, run_id = EXCLUDED.run_id, updated_at = now()
 WHERE (f.quantity, f.unit_price, f.discount_pct, f.order_status, f.shipping_city)
       IS DISTINCT FROM
       (EXCLUDED.quantity, EXCLUDED.unit_price, EXCLUDED.discount_pct, EXCLUDED.order_status,
        EXCLUDED.shipping_city)
"""

# payments can arrive in a later batch than their order -> refresh from full history
SQL_REFRESH_FACT_PAYMENTS = """
UPDATE dw.fact_sales f
   SET payment_method = lp.payment_method, payment_status = lp.payment_status, updated_at = now()
  FROM (SELECT DISTINCT ON (order_id) order_id, payment_method, payment_status
          FROM staging.payments
         ORDER BY order_id, (payment_status = 'success') DESC, processed_at DESC) lp
 WHERE f.order_id = lp.order_id
   AND (f.payment_method, f.payment_status) IS DISTINCT FROM (lp.payment_method, lp.payment_status)
"""

SQL_REGISTER_FILE = """
INSERT INTO etl.file_registry (file_name, source, checksum, row_count, run_id)
VALUES (:file_name, :source, :checksum, :rows, :run_id)
ON CONFLICT (file_name) DO UPDATE
   SET checksum = EXCLUDED.checksum, row_count = EXCLUDED.row_count,
       run_id = EXCLUDED.run_id, loaded_at = now()
"""


def _stage(conn: Connection, table: str, df: pd.DataFrame) -> int:
    conn.execute(text(f"TRUNCATE staging.{table}"))
    if df.empty:
        return 0
    cols = STAGING_COLUMNS[table]
    frame = df[cols].astype(object).where(df[cols].notna(), None)
    frame.to_sql(table, conn, schema="staging", if_exists="append", index=False,
                 method="multi", chunksize=1000)
    return len(frame)


def save_rejects(run_id: str, rejected: pd.DataFrame, engine: Engine | None = None) -> int:
    """Persist quarantined rows (called from the validate stage)."""
    if rejected.empty:
        return 0
    engine = engine or get_engine()
    rows = [{"run_id": run_id, "dataset": r.dataset, "source_file": r.source_file,
             "reasons": r.reject_reasons, "record": r.record} for r in rejected.itertuples()]
    with engine.begin() as conn:
        conn.execute(text("DELETE FROM etl.rejected_records WHERE run_id = :r"), {"r": run_id})
        conn.execute(text("""
            INSERT INTO etl.rejected_records (run_id, dataset, source_file, reject_reasons, record)
            VALUES (:run_id, :dataset, :source_file, :reasons, CAST(:record AS jsonb))
        """), rows)
    return len(rows)


def run_load(run_id: str, settings: Settings | None = None, engine: Engine | None = None) -> dict:
    settings = settings or get_settings()
    engine = engine or get_engine()
    work = run_dir(settings.work_dir, run_id)
    manifest = json.loads((work / "manifest.json").read_text(encoding="utf-8"))

    frames = {
        "batch_customers": read_frame(work, "customers_clean"),
        "batch_products": read_frame(work, "products_clean"),
        "batch_sales": read_frame(work, "sales_clean"),
        "batch_payments": read_frame(work, "payments_clean"),
    }
    stats: dict[str, int] = {}
    with engine.begin() as conn:  # single transaction -> all or nothing
        for table, df in frames.items():
            stats[f"staged_{table}"] = _stage(conn, table, df)

        steps = [
            ("dim_date_added", SQL_DIM_DATE_GAPS),
            ("dim_product_upserted", SQL_UPSERT_PRODUCTS),
            ("dim_customer_expired", SQL_SCD2_EXPIRE),
            ("dim_customer_inserted", SQL_SCD2_INSERT),
            ("payments_upserted", SQL_UPSERT_PAYMENTS),
            ("fact_sales_upserted", SQL_UPSERT_FACT),
            ("fact_payments_refreshed", SQL_REFRESH_FACT_PAYMENTS),
        ]
        for name, sql in steps:
            stats[name] = conn.execute(text(sql), {"run_id": run_id}).rowcount
            log.info("%-26s %d rows", name, stats[name])

        for f in manifest["files"]:
            conn.execute(text(SQL_REGISTER_FILE), {**f, "run_id": run_id})
        stats["files_registered"] = len(manifest["files"])

    log.info("Load committed: %s", stats)
    return stats
