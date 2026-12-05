"""LOAD stage - incremental, idempotent load into the SQL Server star schema.

All steps run inside ONE transaction: the whole batch lands or nothing does. On failure the
source files stay unregistered and are picked up again by the retry / next run.

  1. clean frames   -> staging.batch_*   (truncate + bulk insert)
  2. dim_date       -> add any missing dates
  3. dim_state      -> MERGE (scraped Wikipedia data, SCD1)
  4. dim_product    -> MERGE (SCD1, only rows whose attribute hash changed)
  5. dim_seller     -> MERGE (SCD1)
  6. dim_customer   -> SCD2: expire changed versions, insert new versions
  7. fact_sales     -> MERGE on (order_id, order_item_id), point-in-time customer key
  8. Amazon         -> MERGE dim_amazon_product, insert new fact_amazon_review rows
  9. etl.file_registry -> mark the source files / versions as processed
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
    "batch_customers": ["customer_unique_id", "zip_code_prefix", "city", "state", "first_seen",
                        "effective_from", "row_hash", "source_file"],
    "batch_products": ["product_id", "category_pt", "category", "name_length", "description_length",
                       "photos_qty", "weight_g", "length_cm", "height_cm", "width_cm", "volume_cm3",
                       "row_hash"],
    "batch_sellers": ["seller_id", "zip_code_prefix", "city", "state", "row_hash"],
    "batch_states": ["state_code", "state_name", "capital", "region", "area_km2", "population", "hdi",
                     "source_url", "row_hash"],
    "batch_sales": ["order_id", "order_item_id", "customer_unique_id", "product_id", "seller_id",
                    "date_key", "purchase_ts", "approved_ts", "delivered_carrier_ts",
                    "delivered_customer_ts", "estimated_delivery_ts", "order_status", "price",
                    "freight_value", "item_total", "payment_type", "payment_installments",
                    "payment_count", "paid_amount", "voucher_used", "review_score", "review_count",
                    "has_review_comment", "delivery_days", "is_delivered", "is_late", "source_file"],
    "batch_amazon_products": ["parent_asin", "title", "main_category", "store", "price_usd",
                              "average_rating", "rating_number", "row_hash"],
    "batch_amazon_reviews": ["review_id", "parent_asin", "user_id", "review_ts", "date_key", "rating",
                             "title", "text_length", "helpful_votes", "verified_purchase"],
}

_DATE_ROW = """CONVERT(INT, FORMAT(dt, 'yyyyMMdd')), dt, DAY(dt), DATENAME(WEEKDAY, dt),
       (DATEPART(WEEKDAY, dt) + @@DATEFIRST - 2) % 7 + 1,
       CASE WHEN (DATEPART(WEEKDAY, dt) + @@DATEFIRST - 2) % 7 + 1 IN (6, 7) THEN 1 ELSE 0 END,
       DATEPART(ISO_WEEK, dt), MONTH(dt), DATENAME(MONTH, dt), DATEPART(QUARTER, dt), YEAR(dt),
       FORMAT(dt, 'yyyy-MM')"""

SQL_DIM_DATE_GAPS = f"""
INSERT INTO dw.dim_date
SELECT {_DATE_ROW}
FROM (SELECT DISTINCT CAST(purchase_ts AS DATE) AS dt FROM staging.batch_sales
      UNION SELECT DISTINCT CAST(review_ts AS DATE) FROM staging.batch_amazon_reviews) s
WHERE dt IS NOT NULL AND NOT EXISTS (SELECT 1 FROM dw.dim_date d WHERE d.full_date = s.dt)
"""

SQL_MERGE_STATES = """
MERGE dw.dim_state AS t
USING staging.batch_states AS s ON t.state_code = s.state_code
WHEN MATCHED AND t.row_hash <> s.row_hash THEN UPDATE SET
     state_name = s.state_name, capital = s.capital, region = s.region, area_km2 = s.area_km2,
     population = s.population, hdi = s.hdi, source_url = s.source_url, row_hash = s.row_hash,
     updated_at = SYSUTCDATETIME()
WHEN NOT MATCHED BY TARGET THEN INSERT
     (state_code, state_name, capital, region, area_km2, population, hdi, source_url, row_hash)
     VALUES (s.state_code, s.state_name, s.capital, s.region, s.area_km2, s.population, s.hdi,
             s.source_url, s.row_hash);
"""

SQL_MERGE_PRODUCTS = """
MERGE dw.dim_product AS t
USING staging.batch_products AS s ON t.product_id = s.product_id
WHEN MATCHED AND t.row_hash <> s.row_hash THEN UPDATE SET
     category = s.category, category_pt = s.category_pt, name_length = s.name_length,
     description_length = s.description_length, photos_qty = s.photos_qty, weight_g = s.weight_g,
     length_cm = s.length_cm, height_cm = s.height_cm, width_cm = s.width_cm,
     volume_cm3 = s.volume_cm3, row_hash = s.row_hash, updated_at = SYSUTCDATETIME()
WHEN NOT MATCHED BY TARGET THEN INSERT
     (product_id, category, category_pt, name_length, description_length, photos_qty, weight_g,
      length_cm, height_cm, width_cm, volume_cm3, row_hash)
     VALUES (s.product_id, s.category, s.category_pt, s.name_length, s.description_length,
             s.photos_qty, s.weight_g, s.length_cm, s.height_cm, s.width_cm, s.volume_cm3, s.row_hash);
"""

SQL_MERGE_SELLERS = """
MERGE dw.dim_seller AS t
USING staging.batch_sellers AS s ON t.seller_id = s.seller_id
WHEN MATCHED AND t.row_hash <> s.row_hash THEN UPDATE SET
     zip_code_prefix = s.zip_code_prefix, city = s.city, state = s.state, row_hash = s.row_hash,
     updated_at = SYSUTCDATETIME()
WHEN NOT MATCHED BY TARGET THEN INSERT (seller_id, zip_code_prefix, city, state, row_hash)
     VALUES (s.seller_id, s.zip_code_prefix, s.city, s.state, s.row_hash);
"""

# SCD2 step 1: close the current version of people whose address changed
SQL_SCD2_EXPIRE = """
UPDATE d SET d.valid_to = s.effective_from, d.is_current = 0
FROM dw.dim_customer d
JOIN staging.batch_customers s ON s.customer_unique_id = d.customer_unique_id
WHERE d.is_current = 1 AND d.row_hash <> s.row_hash AND s.effective_from > d.valid_from
"""

# SCD2 step 2: new current version for new people and for the ones expired above.
# A person's first version is valid from their first purchase so all their orders resolve.
SQL_SCD2_INSERT = """
INSERT INTO dw.dim_customer (customer_unique_id, zip_code_prefix, city, state, first_seen, row_hash,
                             valid_from, valid_to, is_current, source_file)
SELECT s.customer_unique_id, s.zip_code_prefix, s.city, s.state, s.first_seen, s.row_hash,
       CASE WHEN EXISTS (SELECT 1 FROM dw.dim_customer h WHERE h.customer_unique_id = s.customer_unique_id)
            THEN s.effective_from ELSE s.first_seen END,
       '9999-12-31', 1, s.source_file
FROM staging.batch_customers s
WHERE NOT EXISTS (SELECT 1 FROM dw.dim_customer d
                  WHERE d.customer_unique_id = s.customer_unique_id AND d.is_current = 1)
"""

SQL_MERGE_FACT = """
MERGE dw.fact_sales AS t
USING (
    SELECT s.*, COALESCE(pit.customer_key, cur.customer_key) AS customer_key,
           p.product_key, se.seller_key
    FROM staging.batch_sales s
    JOIN dw.dim_product p ON p.product_id = s.product_id
    JOIN dw.dim_seller se ON se.seller_id = s.seller_id
    OUTER APPLY (SELECT TOP (1) c.customer_key FROM dw.dim_customer c          -- version valid at purchase
                 WHERE c.customer_unique_id = s.customer_unique_id
                   AND s.purchase_ts >= c.valid_from AND s.purchase_ts < c.valid_to) pit
    LEFT JOIN dw.dim_customer cur ON cur.customer_unique_id = s.customer_unique_id AND cur.is_current = 1
    WHERE COALESCE(pit.customer_key, cur.customer_key) IS NOT NULL
) AS s
ON t.order_id = s.order_id AND t.order_item_id = s.order_item_id
WHEN MATCHED AND (t.order_status <> s.order_status OR t.price <> s.price
                  OR t.freight_value <> s.freight_value
                  OR ISNULL(t.review_score, -1) <> ISNULL(s.review_score, -1)
                  OR ISNULL(t.delivered_customer_ts, '1900-01-01') <> ISNULL(s.delivered_customer_ts, '1900-01-01'))
THEN UPDATE SET order_status = s.order_status, price = s.price, freight_value = s.freight_value,
     item_total = s.item_total, review_score = s.review_score,
     delivered_customer_ts = s.delivered_customer_ts, delivery_days = s.delivery_days,
     is_delivered = s.is_delivered, is_late = s.is_late, source_file = s.source_file,
     run_id = :run_id, updated_at = SYSUTCDATETIME()
WHEN NOT MATCHED BY TARGET THEN INSERT
     (order_id, order_item_id, date_key, customer_key, product_key, seller_key, order_status, price,
      freight_value, item_total, payment_type, payment_installments, order_paid_amount, voucher_used,
      review_score, purchase_ts, approved_ts, delivered_customer_ts, estimated_delivery_ts,
      delivery_days, is_delivered, is_late, source_file, run_id)
     VALUES (s.order_id, s.order_item_id, s.date_key, s.customer_key, s.product_key, s.seller_key,
             s.order_status, s.price, s.freight_value, s.item_total, s.payment_type,
             s.payment_installments, s.paid_amount, s.voucher_used, s.review_score, s.purchase_ts,
             s.approved_ts, s.delivered_customer_ts, s.estimated_delivery_ts, s.delivery_days,
             s.is_delivered, s.is_late, s.source_file, :run_id);
"""

SQL_MERGE_AMAZON_PRODUCTS = """
MERGE dw.dim_amazon_product AS t
USING staging.batch_amazon_products AS s ON t.parent_asin = s.parent_asin
WHEN MATCHED AND t.row_hash <> s.row_hash THEN UPDATE SET
     title = s.title, main_category = s.main_category, store = s.store, price_usd = s.price_usd,
     average_rating = s.average_rating, rating_number = s.rating_number, row_hash = s.row_hash,
     updated_at = SYSUTCDATETIME()
WHEN NOT MATCHED BY TARGET THEN INSERT
     (parent_asin, title, main_category, store, price_usd, average_rating, rating_number, row_hash)
     VALUES (s.parent_asin, s.title, s.main_category, s.store, s.price_usd, s.average_rating,
             s.rating_number, s.row_hash);
"""

SQL_INSERT_AMAZON_REVIEWS = """
INSERT INTO dw.fact_amazon_review (review_id, amazon_product_key, date_key, rating, helpful_votes,
                                   verified_purchase, title, text_length, review_ts, run_id)
SELECT r.review_id, p.amazon_product_key, r.date_key, r.rating, r.helpful_votes,
       r.verified_purchase, r.title, r.text_length, r.review_ts, :run_id
FROM staging.batch_amazon_reviews r
JOIN dw.dim_amazon_product p ON p.parent_asin = r.parent_asin
WHERE NOT EXISTS (SELECT 1 FROM dw.fact_amazon_review x WHERE x.review_id = r.review_id)
"""

SQL_REGISTER_FILE = """
MERGE etl.file_registry AS t
USING (SELECT :file_name AS file_name) AS s ON t.file_name = s.file_name
WHEN MATCHED THEN UPDATE SET checksum = :checksum, row_count = :rows, run_id = :run_id,
                             source = :source, loaded_at = SYSUTCDATETIME()
WHEN NOT MATCHED THEN INSERT (file_name, source, checksum, row_count, run_id)
     VALUES (:file_name, :source, :checksum, :rows, :run_id);
"""


def _stage(conn: Connection, table: str, df: pd.DataFrame) -> int:
    conn.execute(text(f"TRUNCATE TABLE staging.{table}"))
    if df.empty:
        return 0
    cols = STAGING_COLUMNS[table]
    frame = df[cols].astype(object).where(df[cols].notna(), None)
    # SQL Server: max 2100 parameters and 1000 rows per INSERT ... VALUES statement
    chunk = max(1, min(1000, 2000 // len(cols)))
    frame.to_sql(table, conn, schema="staging", if_exists="append", index=False,
                 method="multi", chunksize=chunk)
    return len(frame)


def save_rejects(run_id: str, rejected: pd.DataFrame, engine: Engine | None = None) -> int:
    """Persist quarantined rows (called from the validate stage)."""
    engine = engine or get_engine()
    with engine.begin() as conn:
        conn.execute(text("DELETE FROM etl.rejected_records WHERE run_id = :r"), {"r": run_id})
        if rejected.empty:
            return 0
        clean = rejected.astype(object).where(rejected.notna(), None)  # pd.NA -> NULL
        rows = [{"run_id": run_id, "dataset": r.dataset, "source_file": r.source_file,
                 "reasons": r.reject_reasons, "record": r.record} for r in clean.itertuples()]
        conn.execute(text("""
            INSERT INTO etl.rejected_records (run_id, dataset, source_file, reject_reasons, record)
            VALUES (:run_id, :dataset, :source_file, :reasons, :record)
        """), rows)
    return len(rows)


def _manifest(work, source: str) -> dict:
    path = work / f"manifest_{source}.json"
    return json.loads(path.read_text(encoding="utf-8")) if path.exists() else {"files": []}


def run_load(run_id: str, settings: Settings | None = None, engine: Engine | None = None) -> dict:
    settings = settings or get_settings()
    engine = engine or get_engine()
    work = run_dir(settings.work_dir, run_id)
    manifests = {s: _manifest(work, s) for s in ("olist", "amazon", "states")}
    changed = {f["file_name"] for f in manifests["olist"]["files"]}
    reload_products = bool(changed & {"olist/master/products.csv", "olist/master/category_translation.csv"})
    reload_sellers = "olist/master/sellers.csv" in changed

    empty = pd.DataFrame()
    frames = {
        "batch_customers": read_frame(work, "customers_clean"),
        "batch_products": read_frame(work, "products_clean") if reload_products else empty,
        "batch_sellers": read_frame(work, "sellers_clean") if reload_sellers else empty,
        "batch_states": read_frame(work, "states_clean"),
        "batch_sales": read_frame(work, "sales_clean"),
        "batch_amazon_products": read_frame(work, "amazon_products_clean"),
        "batch_amazon_reviews": read_frame(work, "amazon_reviews_clean"),
    }
    stats: dict[str, int] = {}
    with engine.begin() as conn:  # single transaction -> all or nothing
        for table, df in frames.items():
            stats[f"staged_{table}"] = _stage(conn, table, df)
            if stats[f"staged_{table}"]:
                log.info("staged %-24s %d rows", table, stats[f"staged_{table}"])

        steps = [
            ("dim_date_added", SQL_DIM_DATE_GAPS),
            ("dim_state_merged", SQL_MERGE_STATES),
            ("dim_product_merged", SQL_MERGE_PRODUCTS),
            ("dim_seller_merged", SQL_MERGE_SELLERS),
            ("dim_customer_expired", SQL_SCD2_EXPIRE),
            ("dim_customer_inserted", SQL_SCD2_INSERT),
            ("fact_sales_merged", SQL_MERGE_FACT),
            ("dim_amazon_product_merged", SQL_MERGE_AMAZON_PRODUCTS),
            ("fact_amazon_review_inserted", SQL_INSERT_AMAZON_REVIEWS),
        ]
        for name, sql in steps:
            stats[name] = conn.execute(text(sql), {"run_id": run_id}).rowcount
            log.info("%-28s %d rows", name, stats[name])

        files = [f for m in manifests.values() for f in m["files"]]
        for f in files:
            conn.execute(text(SQL_REGISTER_FILE), {**f, "run_id": run_id})
        stats["files_registered"] = len(files)

    log.info("Load committed: %s", stats)
    return stats
