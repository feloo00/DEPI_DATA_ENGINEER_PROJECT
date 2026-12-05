"""Build the small *real* Olist subset committed in data/sample/olist (for CI and offline runs).

It keeps the original file names / columns, so the pipeline runs on it unchanged with
OLIST_SOURCE=sample. The subset covers three months and deliberately includes every customer
who ordered from more than one address in that window, so SCD Type 2 history is exercised.

Usage (after the full dataset was downloaded once by the pipeline or `python -m etl.pipeline stage extract_olist`):
    python scripts/build_sample_data.py
"""
from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from etl.sources.olist import RAW_FILES, read_raw_csv  # noqa: E402

SOURCE = ROOT / "data" / "source" / "olist"
TARGET = ROOT / "data" / "sample" / "olist"
MONTHS = ["2017-11", "2017-12", "2018-01"]  # Black Friday season, 16 cross-month movers
ORDERS_PER_MONTH = 350
SEED = 7


def main() -> None:
    raw = {k: read_raw_csv(SOURCE / v) for k, v in RAW_FILES.items()}
    orders, customers = raw["orders"], raw["customers"]
    orders["_month"] = orders["order_purchase_timestamp"].str[:7]
    window = orders[orders["_month"].isin(MONTHS)].merge(customers, on="customer_id")

    # people who ordered from more than one address inside the window -> SCD2 history
    addr = window.groupby("customer_unique_id")["customer_zip_code_prefix"].nunique()
    movers = set(addr[addr > 1].index)
    keep = set(window.loc[window["customer_unique_id"].isin(movers), "order_id"])
    for month in MONTHS:
        pool = window[(window["_month"] == month) & ~window["order_id"].isin(keep)]
        keep |= set(pool.sample(min(ORDERS_PER_MONTH, len(pool)), random_state=SEED)["order_id"])

    o = orders[orders["order_id"].isin(keep)].drop(columns="_month")
    items = raw["order_items"][raw["order_items"]["order_id"].isin(keep)]
    subset = {
        "orders": o,
        "order_items": items,
        "customers": customers[customers["customer_id"].isin(set(o["customer_id"]))],
        "payments": raw["payments"][raw["payments"]["order_id"].isin(keep)],
        "reviews": raw["reviews"][raw["reviews"]["order_id"].isin(keep)],
        "products": raw["products"][raw["products"]["product_id"].isin(set(items["product_id"]))],
        "sellers": raw["sellers"][raw["sellers"]["seller_id"].isin(set(items["seller_id"]))],
        "category_translation": raw["category_translation"],
    }
    TARGET.mkdir(parents=True, exist_ok=True)
    for name, df in subset.items():
        df.to_csv(TARGET / RAW_FILES[name], index=False, lineterminator="\n")
    print({k: len(v) for k, v in subset.items()}, f"movers={len(movers)}")


if __name__ == "__main__":
    main()
