"""TRANSFORM stage (Pandas).

Turns the validated raw extracts into clean, typed, de-duplicated datasets for the warehouse:

  customers_clean        -> dw.dim_customer        (SCD Type 2 on customer_unique_id)
  products_clean         -> dw.dim_product         (SCD Type 1, English category via join)
  sellers_clean          -> dw.dim_seller          (SCD Type 1)
  states_clean           -> dw.dim_state           (scraped from Wikipedia)
  sales_clean            -> dw.fact_sales          (grain: one order item)
  amazon_products_clean  -> dw.dim_amazon_product
  amazon_reviews_clean   -> dw.fact_amazon_review
"""
from __future__ import annotations

import hashlib

import pandas as pd

from etl import cleaning as c
from etl.config import Settings, get_settings
from etl.logger import get_logger
from etl.sources.wikipedia import REGION_BY_STATE
from etl.utils import read_frame, run_dir, write_frame

log = get_logger("transform")

CUSTOMER_SCD2_ATTRIBUTES = ["zip_code_prefix", "city", "state"]


def _md5(parts: pd.Series) -> pd.Series:
    return parts.map(lambda s: hashlib.md5(s.encode("utf-8")).hexdigest())


def row_hash(df: pd.DataFrame, cols: list[str]) -> pd.Series:
    return _md5(df[cols].astype("string").fillna("").agg("|".join, axis=1))


# --------------------------------------------------------------------------- customers
def transform_customers(customers: pd.DataFrame, orders: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Return (customer versions for SCD2, customer_id -> customer_unique_id map).

    Olist creates a new ``customer_id`` for every order; the person is ``customer_unique_id``.
    Within a batch the newest address wins; its ``effective_from`` is the first purchase made
    from that address, ``first_seen`` the person's first purchase in the batch.
    """
    cols = ["customer_unique_id", *CUSTOMER_SCD2_ATTRIBUTES, "first_seen", "effective_from",
            "row_hash", "source_file"]
    if customers.empty:
        return pd.DataFrame(columns=cols), pd.DataFrame(columns=["customer_id", "customer_unique_id"])
    df = pd.DataFrame({
        "customer_id": c.clean_text(customers["customer_id"]).str.lower(),
        "customer_unique_id": c.clean_text(customers["customer_unique_id"]).str.lower(),
        "zip_code_prefix": c.clean_text(customers["customer_zip_code_prefix"]).str.zfill(5),
        "city": c.normalize_city(customers["customer_city"]),
        "state": c.clean_text(customers["customer_state"]).str.upper(),
        "source_file": customers["_source_file"],
    }).drop_duplicates("customer_id")
    purchases = pd.DataFrame({"customer_id": c.clean_text(orders["customer_id"]).str.lower(),
                              "purchase_ts": c.parse_timestamp(orders["order_purchase_timestamp"])})
    df = df.merge(purchases.groupby("customer_id", as_index=False)["purchase_ts"].min(),
                  on="customer_id", how="left")
    id_map = df[["customer_id", "customer_unique_id"]]

    df["row_hash"] = row_hash(df, CUSTOMER_SCD2_ATTRIBUTES)
    df = df.sort_values(["customer_unique_id", "purchase_ts"])
    first_seen = df.groupby("customer_unique_id")["purchase_ts"].transform("min")
    addr_start = df.groupby(["customer_unique_id", "row_hash"])["purchase_ts"].transform("min")
    df = df.assign(first_seen=first_seen, effective_from=addr_start)
    latest = df.drop_duplicates("customer_unique_id", keep="last")
    log.info("Customers: %d order-level ids -> %d people (%d changed address inside the batch)",
             len(df), len(latest),
             int((df.groupby("customer_unique_id")["row_hash"].nunique() > 1).sum()))
    return latest[cols].reset_index(drop=True), id_map


# --------------------------------------------------------------------------- products / sellers
def transform_products(products: pd.DataFrame, translation: pd.DataFrame) -> pd.DataFrame:
    if products.empty:
        return pd.DataFrame()
    p = pd.DataFrame({
        "product_id": c.clean_text(products["product_id"]).str.lower(),
        "category_pt": c.clean_text(products["product_category_name"]),
        # the source has typos in its column names ("lenght") - fixed here
        "name_length": c.parse_int(products.get("product_name_lenght")),
        "description_length": c.parse_int(products.get("product_description_lenght")),
        "photos_qty": c.parse_int(products.get("product_photos_qty")),
        "weight_g": c.parse_number(products["product_weight_g"]),
        "length_cm": c.parse_number(products.get("product_length_cm")),
        "height_cm": c.parse_number(products.get("product_height_cm")),
        "width_cm": c.parse_number(products.get("product_width_cm")),
    }).drop_duplicates("product_id", keep="last")
    t = pd.DataFrame({"category_pt": c.clean_text(translation["product_category_name"]),
                      "category_en": c.clean_text(translation["product_category_name_english"])}
                     ).drop_duplicates("category_pt")
    p = p.merge(t, on="category_pt", how="left", validate="many_to_one")            # pandas join
    untranslated = p["category_en"].isna() & p["category_pt"].notna()
    p["category_en"] = p["category_en"].fillna(p["category_pt"])                   # fallback: PT name
    p["category"] = c.humanize_category(p["category_en"]).fillna("Unknown")
    p["category_pt"] = p["category_pt"].fillna("desconhecida")
    p["volume_cm3"] = (p["length_cm"] * p["height_cm"] * p["width_cm"]).round(0)
    p = p.drop(columns="category_en")
    p["row_hash"] = row_hash(p, [col for col in p.columns if col != "product_id"])
    log.info("Products: %d (unknown category: %d, untranslated categories: %d)", len(p),
             int((p["category"] == "Unknown").sum()), int(untranslated.sum()))
    return p.reset_index(drop=True)


def transform_sellers(sellers: pd.DataFrame) -> pd.DataFrame:
    if sellers.empty:
        return pd.DataFrame()
    s = pd.DataFrame({
        "seller_id": c.clean_text(sellers["seller_id"]).str.lower(),
        "zip_code_prefix": c.clean_text(sellers["seller_zip_code_prefix"]).str.zfill(5),
        "city": c.normalize_city(sellers["seller_city"]),
        "state": c.clean_text(sellers["seller_state"]).str.upper(),
    }).drop_duplicates("seller_id", keep="last")
    s["row_hash"] = row_hash(s, ["zip_code_prefix", "city", "state"])
    return s.reset_index(drop=True)


def transform_states(states: pd.DataFrame) -> pd.DataFrame:
    if states.empty:
        return pd.DataFrame()
    st = pd.DataFrame({
        "state_code": c.clean_text(states["state_code"]).str.upper(),
        "state_name": c.clean_text(states["state_name"]),
        "capital": c.clean_text(states["capital"]),
        "area_km2": c.parse_number(states["area_km2"]),
        "population": c.parse_number(states["population"]).astype("Int64"),
        "hdi": c.parse_number(states["hdi"]),
        "source_url": c.clean_text(states["source_url"]),
    }).drop_duplicates("state_code")
    st["region"] = st["state_code"].map(REGION_BY_STATE).astype("string")
    st["row_hash"] = row_hash(st, ["state_name", "capital", "area_km2", "population", "hdi", "region"])
    return st.reset_index(drop=True)


# --------------------------------------------------------------------------- payments / reviews
def aggregate_payments(payments: pd.DataFrame) -> pd.DataFrame:
    """Order level: total paid, main payment type (largest amount), installments, #payments."""
    cols = ["order_id", "payment_type", "payment_installments", "payment_count", "paid_amount",
            "voucher_used"]
    if payments.empty:
        return pd.DataFrame(columns=cols)
    p = pd.DataFrame({
        "order_id": c.clean_text(payments["order_id"]).str.lower(),
        "payment_sequential": c.parse_int(payments["payment_sequential"]),
        "payment_type": c.clean_text(payments["payment_type"]).str.lower().map(c.PAYMENT_TYPES),
        "installments": c.parse_int(payments["payment_installments"]),
        "value": c.parse_number(payments["payment_value"]),
    }).drop_duplicates(["order_id", "payment_sequential"])
    main = p.sort_values(["order_id", "value"]).drop_duplicates("order_id", keep="last")
    agg = p.groupby("order_id").agg(payment_count=("payment_sequential", "count"),
                                    paid_amount=("value", "sum"),
                                    payment_installments=("installments", "max"),
                                    voucher_used=("payment_type", lambda s: (s == "Voucher").any()))
    out = agg.join(main.set_index("order_id")["payment_type"]).reset_index()
    out["paid_amount"] = out["paid_amount"].round(2)
    return out[cols]


def aggregate_reviews(reviews: pd.DataFrame) -> pd.DataFrame:
    """Order level review score. Duplicated review rows are collapsed first."""
    if reviews.empty:
        return pd.DataFrame(columns=["order_id", "review_score", "review_count", "has_review_comment"])
    r = pd.DataFrame({
        "review_id": c.clean_text(reviews["review_id"]).str.lower(),
        "order_id": c.clean_text(reviews["order_id"]).str.lower(),
        "score": c.parse_int(reviews["review_score"]),
        "has_comment": c.clean_text(reviews.get("review_comment_message",
                                                pd.Series(pd.NA, index=reviews.index))).notna(),
    }).drop_duplicates(["review_id", "order_id"])
    out = r.groupby("order_id").agg(review_score=("score", "mean"), review_count=("review_id", "count"),
                                    has_review_comment=("has_comment", "any")).reset_index()
    out["review_score"] = out["review_score"].round(2)
    return out


# --------------------------------------------------------------------------- sales
def transform_sales(orders: pd.DataFrame, items: pd.DataFrame, id_map: pd.DataFrame,
                    payments: pd.DataFrame, reviews: pd.DataFrame) -> pd.DataFrame:
    if orders.empty or items.empty:
        return pd.DataFrame()
    o = pd.DataFrame({
        "order_id": c.clean_text(orders["order_id"]).str.lower(),
        "customer_id": c.clean_text(orders["customer_id"]).str.lower(),
        "order_status": c.clean_text(orders["order_status"]).str.lower(),
        "purchase_ts": c.parse_timestamp(orders["order_purchase_timestamp"]),
        "approved_ts": c.parse_timestamp(orders["order_approved_at"]),
        "delivered_carrier_ts": c.parse_timestamp(orders["order_delivered_carrier_date"]),
        "delivered_customer_ts": c.parse_timestamp(orders["order_delivered_customer_date"]),
        "estimated_delivery_ts": c.parse_timestamp(orders["order_estimated_delivery_date"]),
    }).drop_duplicates("order_id")
    it = pd.DataFrame({
        "order_id": c.clean_text(items["order_id"]).str.lower(),
        "order_item_id": c.parse_int(items["order_item_id"]),
        "product_id": c.clean_text(items["product_id"]).str.lower(),
        "seller_id": c.clean_text(items["seller_id"]).str.lower(),
        "price": c.parse_number(items["price"]),
        "freight_value": c.parse_number(items["freight_value"]),
        "source_file": items["_source_file"],
    })
    before = len(it)
    it = it.drop_duplicates(["order_id", "order_item_id"], keep="last")

    df = it.merge(o, on="order_id", how="inner", validate="many_to_one")             # join: items x orders
    df = df.merge(id_map.drop_duplicates("customer_id"), on="customer_id", how="left")  # -> person id
    df = df.merge(payments, on="order_id", how="left")                                # -> payment info
    df = df.merge(reviews, on="order_id", how="left")                                 # -> review score

    df["item_total"] = (df["price"] + df["freight_value"]).round(2)
    df["date_key"] = df["purchase_ts"].dt.strftime("%Y%m%d").astype(int)
    df["delivery_days"] = ((df["delivered_customer_ts"] - df["purchase_ts"]).dt.total_seconds()
                           / 86400).round(1).astype("Float64")
    df["is_delivered"] = df["delivered_customer_ts"].notna()
    df["is_late"] = (df["delivered_customer_ts"].dt.normalize() > df["estimated_delivery_ts"]).astype("boolean")
    df.loc[~df["is_delivered"], "is_late"] = pd.NA
    df["payment_type"] = df["payment_type"].fillna("Unknown")
    log.info("Sales items: %d -> %d after de-duplication; revenue (price) = %.2f BRL", before, len(df),
             float(df["price"].sum()))
    return df.drop(columns=["customer_id"]).reset_index(drop=True)


# --------------------------------------------------------------------------- amazon
def transform_amazon_products(raw: pd.DataFrame) -> pd.DataFrame:
    if raw.empty:
        return pd.DataFrame()
    p = pd.DataFrame({
        "parent_asin": c.clean_text(raw["parent_asin"]).str.upper(),
        "title": c.unescape_html(raw["title"]).str.slice(0, 500),
        "main_category": c.clean_text(raw["main_category"]).fillna("Unknown"),
        "store": c.unescape_html(raw["store"]).fillna("Unknown").str.slice(0, 200),
        "price_usd": c.parse_number(raw["price"]),
        "average_rating": c.parse_number(raw["average_rating"]).round(1),
        "rating_number": c.parse_int(raw["rating_number"]),
    }).drop_duplicates("parent_asin", keep="last")
    p["row_hash"] = row_hash(p, ["title", "main_category", "store", "price_usd", "average_rating",
                                 "rating_number"])
    log.info("Amazon products: %d (missing price: %d)", len(p), int(p["price_usd"].isna().sum()))
    return p.reset_index(drop=True)


def transform_amazon_reviews(raw: pd.DataFrame) -> pd.DataFrame:
    if raw.empty:
        return pd.DataFrame()
    r = pd.DataFrame({
        "parent_asin": c.clean_text(raw["parent_asin"]).str.upper(),
        "user_id": c.clean_text(raw["user_id"]),
        "review_ts": c.parse_epoch_ms(raw["timestamp"]),
        "rating": c.parse_number(raw["rating"]).astype("Int64"),
        "title": c.unescape_html(raw["title"]).str.slice(0, 300),
        "text_length": c.unescape_html(raw["text"]).str.len().fillna(0).astype("Int64"),
        "helpful_votes": c.parse_int(raw["helpful_vote"]).fillna(0),
        "verified_purchase": c.parse_bool(raw["verified_purchase"]).fillna(False),
    })
    # natural key of a review: who reviewed which product when
    r["review_id"] = _md5(r["user_id"].fillna("") + "|" + r["parent_asin"] + "|"
                          + r["review_ts"].astype("string").fillna(""))
    before = len(r)
    r = r.drop_duplicates("review_id")
    r["date_key"] = r["review_ts"].dt.strftime("%Y%m%d").astype(int)
    log.info("Amazon reviews: %d -> %d after de-duplication", before, len(r))
    return r.reset_index(drop=True)


# --------------------------------------------------------------------------- stage
def run_transform(run_id: str, settings: Settings | None = None) -> dict:
    settings = settings or get_settings()
    work = run_dir(settings.work_dir, run_id)
    v = {name: read_frame(work, f"valid_{name}") for name in
         ["orders", "order_items", "customers", "payments", "reviews", "products", "sellers",
          "category_translation", "amazon_products", "amazon_reviews", "states"]}

    customers, id_map = transform_customers(v["customers"], v["orders"])
    outputs = {
        "customers_clean": customers,
        "products_clean": transform_products(v["products"], v["category_translation"]),
        "sellers_clean": transform_sellers(v["sellers"]),
        "states_clean": transform_states(v["states"]),
        "sales_clean": transform_sales(v["orders"], v["order_items"], id_map,
                                       aggregate_payments(v["payments"]), aggregate_reviews(v["reviews"])),
        "amazon_products_clean": transform_amazon_products(v["amazon_products"]),
        "amazon_reviews_clean": transform_amazon_reviews(v["amazon_reviews"]),
    }
    for name, df in outputs.items():
        write_frame(df, work, name)
    counts = {k: int(len(df)) for k, df in outputs.items()}
    log.info("Transform finished: %s", counts)
    return counts
