"""TRANSFORM stage (Pandas).

Turns the validated raw extracts into clean, typed, de-duplicated datasets ready
for the star schema:

  customers_clean  -> dim_customer (SCD Type 2)
  products_clean   -> dim_product  (API + scraped website data joined, SCD Type 1)
  payments_clean   -> staging.payments (latest payment per order is joined to sales)
  sales_clean      -> fact_sales   (one row per order line)
"""
from __future__ import annotations

import hashlib

import pandas as pd

from etl import cleaning as c
from etl.config import Settings, get_settings
from etl.logger import get_logger
from etl.utils import read_frame, run_dir, write_frame

log = get_logger("transform")

SCD2_ATTRIBUTES = ["first_name", "last_name", "email", "phone", "city", "country", "segment"]


def _row_hash(df: pd.DataFrame, cols: list[str]) -> pd.Series:
    joined = df[cols].astype("string").fillna("").agg("|".join, axis=1)
    return joined.map(lambda s: hashlib.md5(s.encode("utf-8")).hexdigest())


# --------------------------------------------------------------------------- customers
def transform_customers(raw: pd.DataFrame) -> pd.DataFrame:
    if raw.empty:
        return pd.DataFrame(columns=["customer_id", *SCD2_ATTRIBUTES, "signup_date",
                                     "effective_from", "row_hash", "source_file"])
    df = pd.DataFrame({
        "customer_id": c.clean_text(raw["customer_id"]).str.upper(),
        "first_name": c.title_case(raw["first_name"]),
        "last_name": c.title_case(raw["last_name"]),
        "email": c.normalize_email(raw["email"]),
        "phone": c.normalize_phone(raw["phone"]),
        "city": c.title_case(raw["city"]).fillna("Unknown"),
        "country": c.map_values(raw["country"], c.COUNTRY_MAP).fillna("Unknown"),
        "segment": c.title_case(raw["segment"]).fillna("Unknown"),
        "signup_date": c.parse_dates(raw["signup_date"]).dt.date,
        "effective_from": c.parse_dates(raw["updated_at"]),
        "source_file": raw["_source_file"],
    })
    df["effective_from"] = df["effective_from"].fillna(pd.to_datetime(df["signup_date"]))
    before = len(df)
    # newest record per customer wins (exact + near duplicates collapse after normalisation)
    df = (df.sort_values(["customer_id", "effective_from"])
            .drop_duplicates(subset=["customer_id"], keep="last")
            .reset_index(drop=True))
    df["row_hash"] = _row_hash(df, SCD2_ATTRIBUTES)
    log.info("Customers: %d -> %d after de-duplication (%d emails nulled as invalid)",
             before, len(df), int(df["email"].isna().sum()))
    return df


# --------------------------------------------------------------------------- products
def transform_products(api: pd.DataFrame, site: pd.DataFrame) -> pd.DataFrame:
    p = pd.DataFrame({
        "product_id": c.parse_int(api["id"]),
        "product_name": c.fix_shouting(api["title"]),
        "category": c.title_case(api["category"]).str.replace(" And ", " & ", regex=False),
        "brand": c.clean_text(api["brand"]).fillna("Unknown"),
        "list_price": c.parse_money(api["price"]),
        "currency": c.clean_text(api.get("currency", pd.Series("USD", index=api.index))).str.upper(),
        "source_updated_at": c.parse_timestamps_utc(api.get("updated_at", pd.Series(pd.NA, index=api.index))),
    })
    before = len(p)
    p = p.drop_duplicates(subset=["product_id"], keep="last").reset_index(drop=True)

    # missing price -> category median, flagged so analysts can tell imputed values apart
    p["price_imputed"] = p["list_price"].isna()
    p["list_price"] = p["list_price"].fillna(p.groupby("category")["list_price"].transform("median"))
    p["list_price"] = p["list_price"].round(2)

    if not site.empty:
        s = pd.DataFrame({
            "product_id": c.parse_int(site["product_id"]),
            "rating": c.parse_first_number(site["rating_text"]).round(1),
            "review_count": c.parse_first_number(site["reviews_text"]).astype("Int64"),
        })
        s = pd.concat([s, c.stock_status(site["stock_text"])], axis=1).drop_duplicates("product_id")
        p = p.merge(s, on="product_id", how="left", validate="one_to_one")   # pandas join #1
    else:
        p = p.assign(rating=pd.NA, review_count=pd.NA, stock_status="unknown", low_stock_units=pd.NA)
    p["stock_status"] = p["stock_status"].fillna("unknown")
    p["row_hash"] = _row_hash(p, ["product_name", "category", "brand", "list_price",
                                  "rating", "review_count", "stock_status"])
    log.info("Products: %d -> %d (imputed prices: %d, enriched from website: %d)", before, len(p),
             int(p["price_imputed"].sum()), int(p["rating"].notna().sum()))
    return p


# --------------------------------------------------------------------------- payments
def transform_payments(raw: pd.DataFrame) -> pd.DataFrame:
    if raw.empty:
        return pd.DataFrame(columns=["transaction_id", "order_id", "payment_method", "amount",
                                     "currency", "payment_status", "processed_at", "source_file"])
    df = pd.DataFrame({
        "transaction_id": c.clean_text(raw["transaction_id"]),
        "order_id": c.clean_text(raw["order_id"]).str.upper(),
        "payment_method": c.map_values(raw["payment_method"], c.PAYMENT_METHOD_MAP).fillna("Other"),
        "amount": c.parse_money(raw["payment_amount"]).round(2),
        "currency": c.clean_text(raw["payment_currency"]).str.upper(),
        "payment_status": c.clean_text(raw["status"]).str.lower(),
        "processed_at": c.parse_timestamps_utc(raw["processed_at"]),
        "source_file": raw["_source_file"],
    })
    before = len(df)
    df = df.drop_duplicates(subset=["transaction_id"], keep="first").reset_index(drop=True)
    log.info("Payments: %d -> %d after removing duplicate deliveries", before, len(df))
    return df


def latest_payment_per_order(payments: pd.DataFrame) -> pd.DataFrame:
    """A successful payment beats a failed one; otherwise the latest attempt wins."""
    if payments.empty:
        return pd.DataFrame(columns=["order_id", "payment_method", "payment_status", "paid_amount"])
    p = payments.assign(_ok=(payments["payment_status"] == "success").astype(int))
    p = p.sort_values(["order_id", "_ok", "processed_at"]).drop_duplicates("order_id", keep="last")
    return p[["order_id", "payment_method", "payment_status", "amount"]].rename(
        columns={"amount": "paid_amount"})


# --------------------------------------------------------------------------- sales
def transform_sales(raw: pd.DataFrame, customers: pd.DataFrame, payments: pd.DataFrame) -> pd.DataFrame:
    if raw.empty:
        return pd.DataFrame()
    df = pd.DataFrame({
        "order_id": c.clean_text(raw["order_id"]).str.upper(),
        "line_number": c.parse_int(raw["line_number"]),
        "customer_id": c.clean_text(raw["customer_id"]).str.upper(),
        "product_id": c.parse_int(raw["product_id"]),
        "order_date": c.parse_dates(raw["order_date"]),
        "quantity": c.parse_int(raw["quantity"]),
        "unit_price": c.parse_money(raw["unit_price"]),
        "discount_pct": c.parse_percent(raw["discount_pct"]),
        "order_status": c.map_values(raw["order_status"], c.ORDER_STATUS_MAP).fillna("unknown"),
        "shipping_city": c.title_case(raw.get("shipping_city", pd.Series(pd.NA, index=raw.index))),
        "source_file": raw["_source_file"],
    })
    before = len(df)
    # later rows are newer (status updates are appended) -> keep the last version of a line
    df = df.drop_duplicates(subset=["order_id", "line_number"], keep="last").reset_index(drop=True)

    # pandas join #2: fill missing shipping city from the customer's city
    if not customers.empty:
        df = df.merge(customers[["customer_id", "city"]], on="customer_id", how="left")
        df["shipping_city"] = df["shipping_city"].fillna(df.pop("city"))
    df["shipping_city"] = df["shipping_city"].fillna("Unknown")

    # measures
    df["gross_amount"] = (df["quantity"] * df["unit_price"]).round(2)
    df["discount_amount"] = (df["gross_amount"] * df["discount_pct"]).round(2)
    df["net_amount"] = (df["gross_amount"] - df["discount_amount"]).round(2)
    df["date_key"] = df["order_date"].dt.strftime("%Y%m%d").astype(int)
    df["order_date"] = df["order_date"].dt.date

    # pandas join #3: attach payment info (method/status) from the payment gateway
    pay = latest_payment_per_order(payments)
    df = df.merge(pay[["order_id", "payment_method", "payment_status"]], on="order_id",
                  how="left", validate="many_to_one")
    df["payment_method"] = df["payment_method"].fillna("Unknown")
    df["payment_status"] = df["payment_status"].fillna("pending")
    log.info("Sales lines: %d -> %d after de-duplication; net revenue in batch = %.2f",
             before, len(df), float(df["net_amount"].sum()))
    return df


# --------------------------------------------------------------------------- stage
def run_transform(run_id: str, settings: Settings | None = None) -> dict:
    settings = settings or get_settings()
    work = run_dir(settings.work_dir, run_id)

    customers = transform_customers(read_frame(work, "valid_customers"))
    products = transform_products(read_frame(work, "valid_products"),
                                  read_frame(work, "valid_product_site"))
    payments = transform_payments(read_frame(work, "valid_transactions"))
    sales = transform_sales(read_frame(work, "valid_orders"), customers, payments)

    outputs = {"customers_clean": customers, "products_clean": products,
               "payments_clean": payments, "sales_clean": sales}
    for name, df in outputs.items():
        write_frame(df, work, name)
    counts = {k: int(len(v)) for k, v in outputs.items()}
    log.info("Transform finished: %s", counts)
    return counts
