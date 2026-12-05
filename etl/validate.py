"""VALIDATE stage.

1. **Schema contract** - every source must still deliver its required columns. A missing
   column means the upstream format changed: the run fails (``SchemaValidationError``).
2. **Row rules** - each rule flags invalid rows; flagged rows are quarantined
   (``data/rejected/<run_id>/*.csv`` + ``etl.rejected_records``) with the failed rule names.
3. **Reject threshold** - if any dataset rejects more than ``ETL_MAX_REJECT_RATIO`` of its
   rows the run fails (``DataValidationError``) instead of silently shrinking the warehouse.
"""
from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass

import pandas as pd

from etl import cleaning as c
from etl.config import Settings, get_settings
from etl.logger import get_logger
from etl.utils import read_frame, run_dir, write_frame

log = get_logger("validate")

REQUIRED_COLUMNS = {
    "raw_orders": ["order_id", "customer_id", "order_status", "order_purchase_timestamp",
                   "order_approved_at", "order_delivered_carrier_date",
                   "order_delivered_customer_date", "order_estimated_delivery_date"],
    "raw_order_items": ["order_id", "order_item_id", "product_id", "seller_id", "price", "freight_value"],
    "raw_customers": ["customer_id", "customer_unique_id", "customer_zip_code_prefix",
                      "customer_city", "customer_state"],
    "raw_payments": ["order_id", "payment_sequential", "payment_type", "payment_installments",
                     "payment_value"],
    "raw_reviews": ["review_id", "order_id", "review_score", "review_creation_date"],
    "raw_products": ["product_id", "product_category_name", "product_weight_g"],
    "raw_sellers": ["seller_id", "seller_zip_code_prefix", "seller_city", "seller_state"],
    "raw_category_translation": ["product_category_name", "product_category_name_english"],
    "raw_amazon_products": ["parent_asin", "title", "main_category", "price", "average_rating",
                            "rating_number"],
    "raw_amazon_reviews": ["parent_asin", "user_id", "rating", "timestamp"],
    "raw_states": ["state_name", "state_code", "capital", "area_km2", "population", "hdi"],
}


class SchemaValidationError(Exception):
    """A source no longer matches its expected structure."""


class DataValidationError(Exception):
    """Too many rows failed row-level validation."""


Rule = Callable[[pd.DataFrame], pd.Series]  # True where the row is INVALID


@dataclass
class DatasetReport:
    dataset: str
    total: int
    valid: int
    rejected: int
    failures: dict[str, int]

    @property
    def reject_ratio(self) -> float:
        return self.rejected / self.total if self.total else 0.0


def check_schema(name: str, df: pd.DataFrame) -> None:
    if df.empty and len(df.columns) == 0:
        return
    missing = [col for col in REQUIRED_COLUMNS[name] if col not in df.columns]
    if missing:
        raise SchemaValidationError(f"{name}: missing required column(s) {missing}")


def _not_in(s: pd.Series, allowed: set[str]) -> pd.Series:
    return ~c.clean_text(s).isin(allowed)


def build_rules(ctx: dict[str, set[str]]) -> dict[str, dict[str, Rule]]:
    """``ctx`` holds the reference key sets: order ids, customer ids, products, sellers."""
    return {
        "raw_orders": {
            "order_id_invalid": lambda d: ~c.matches(d["order_id"], c.HEX32),
            "customer_id_missing": lambda d: c.is_blank(d["customer_id"]),
            "customer_unknown": lambda d: _not_in(d["customer_id"], ctx["customer_ids"]),
            "status_unknown": lambda d: _not_in(c.clean_text(d["order_status"]).str.lower(),
                                                c.ORDER_STATUSES),
            "purchase_ts_invalid": lambda d: c.parse_timestamp(d["order_purchase_timestamp"]).isna(),
        },
        "raw_order_items": {
            "order_unknown": lambda d: _not_in(d["order_id"], ctx["order_ids"]),
            "item_id_invalid": lambda d: ~(c.parse_int(d["order_item_id"]) > 0).fillna(False),
            "product_unknown": lambda d: _not_in(d["product_id"], ctx["product_ids"]),
            "seller_unknown": lambda d: _not_in(d["seller_id"], ctx["seller_ids"]),
            "price_invalid": lambda d: ~(c.parse_number(d["price"]) > 0).fillna(False),
            "freight_invalid": lambda d: ~(c.parse_number(d["freight_value"]) >= 0).fillna(False),
        },
        "raw_customers": {
            "customer_id_invalid": lambda d: ~c.matches(d["customer_id"], c.HEX32),
            "unique_id_invalid": lambda d: ~c.matches(d["customer_unique_id"], c.HEX32),
            "state_invalid": lambda d: _not_in(c.clean_text(d["customer_state"]).str.upper(),
                                               c.BRAZIL_STATES),
        },
        "raw_payments": {
            "order_unknown": lambda d: _not_in(d["order_id"], ctx["order_ids"]),
            "payment_type_invalid": lambda d: _not_in(c.clean_text(d["payment_type"]).str.lower(),
                                                      set(c.PAYMENT_TYPES)),
            "payment_value_invalid": lambda d: ~(c.parse_number(d["payment_value"]) >= 0).fillna(False),
        },
        "raw_reviews": {
            "review_id_missing": lambda d: c.is_blank(d["review_id"]),
            "order_unknown": lambda d: _not_in(d["order_id"], ctx["order_ids"]),
            "score_invalid": lambda d: ~c.parse_int(d["review_score"]).between(1, 5).fillna(False),
        },
        "raw_products": {
            "product_id_invalid": lambda d: ~c.matches(d["product_id"], c.HEX32),
        },
        "raw_sellers": {
            "seller_id_invalid": lambda d: ~c.matches(d["seller_id"], c.HEX32),
            "state_invalid": lambda d: _not_in(c.clean_text(d["seller_state"]).str.upper(), c.BRAZIL_STATES),
        },
        "raw_category_translation": {
            "category_missing": lambda d: c.is_blank(d["product_category_name"])
                                          | c.is_blank(d["product_category_name_english"]),
        },
        "raw_amazon_products": {
            "asin_missing": lambda d: c.is_blank(d["parent_asin"]),
            "title_missing": lambda d: c.is_blank(d["title"]),
        },
        "raw_amazon_reviews": {
            "asin_missing": lambda d: c.is_blank(d["parent_asin"]),
            "product_unknown": lambda d: _not_in(c.clean_text(d["parent_asin"]).str.upper(),
                                                 ctx["amazon_asins"]),
            "user_missing": lambda d: c.is_blank(d["user_id"]),
            "rating_invalid": lambda d: ~c.parse_number(d["rating"]).between(1, 5).fillna(False),
            "timestamp_invalid": lambda d: c.parse_epoch_ms(d["timestamp"]).isna(),
        },
        "raw_states": {
            # the table's last row is the national total ("Brazil", BRA) - not a state
            "not_a_state": lambda d: _not_in(c.clean_text(d["state_code"]).str.upper(), c.BRAZIL_STATES),
            "population_invalid": lambda d: ~(c.parse_number(d["population"]) > 0).fillna(False),
        },
    }


# rows that are expected to be filtered (not data errors) do not count towards the threshold
EXPECTED_FILTERS = {"raw_states": {"not_a_state"}}


def apply_rules(name: str, df: pd.DataFrame, rules: dict[str, Rule]
                ) -> tuple[pd.DataFrame, pd.DataFrame, DatasetReport]:
    if df.empty:
        return df, df.assign(reject_reasons=pd.Series(dtype="string")), DatasetReport(name, 0, 0, 0, {})
    flags = pd.DataFrame({rule: fn(df).fillna(True).astype(bool) for rule, fn in rules.items()},
                         index=df.index)
    bad = flags.any(axis=1)
    reasons = flags.apply(lambda row: ",".join(row.index[row]), axis=1)
    rejected = df[bad].assign(reject_reasons=reasons[bad])
    expected = EXPECTED_FILTERS.get(name, set())
    counted = flags.drop(columns=[r for r in expected if r in flags]).any(axis=1)
    report = DatasetReport(name, len(df), int((~bad).sum()), int(counted.sum()),
                           {k: int(v) for k, v in flags.sum().items() if v})
    return df[~bad], rejected, report


def _ids(df: pd.DataFrame, col: str) -> set[str]:
    return set(c.clean_text(df[col]).dropna()) if col in df else set()


def run_validate(run_id: str, settings: Settings | None = None) -> tuple[list[DatasetReport], pd.DataFrame]:
    settings = settings or get_settings()
    work = run_dir(settings.work_dir, run_id)
    raw = {name: read_frame(work, name) for name in REQUIRED_COLUMNS}
    for name, df in raw.items():
        check_schema(name, df)

    ctx = {"customer_ids": _ids(raw["raw_customers"], "customer_id"),
           "product_ids": _ids(raw["raw_products"], "product_id"),
           "seller_ids": _ids(raw["raw_sellers"], "seller_id")}
    # validate parents first: items/payments/reviews may only reference VALID orders and
    # Amazon reviews only VALID Amazon products (otherwise they could never reach the fact)
    rules = build_rules({**ctx, "order_ids": set(), "amazon_asins": set()})
    valid_orders, _, _ = apply_rules("raw_orders", raw["raw_orders"], rules["raw_orders"])
    valid_amazon, _, _ = apply_rules("raw_amazon_products", raw["raw_amazon_products"],
                                     rules["raw_amazon_products"])
    asins = set(c.clean_text(valid_amazon["parent_asin"]).str.upper().dropna()) if not valid_amazon.empty else set()
    rules = build_rules({**ctx, "order_ids": _ids(valid_orders, "order_id"), "amazon_asins": asins})

    reports, rejected_frames = [], []
    for name, df in raw.items():
        valid, rejected, report = apply_rules(name, df, rules[name])
        write_frame(valid, work, name.replace("raw_", "valid_"))
        reports.append(report)
        if not rejected.empty:
            rejected_frames.append(pd.DataFrame({
                "dataset": name.replace("raw_", ""),
                "source_file": rejected["_source_file"] if "_source_file" in rejected else pd.NA,
                "reject_reasons": rejected["reject_reasons"],
                "record": rejected.drop(columns=["reject_reasons"]).astype("string")
                                  .apply(lambda r: r.dropna().to_json(), axis=1),
            }))
        if report.total:
            log.info("%-26s total=%-7d valid=%-7d rejected=%-5d %s", name, report.total, report.valid,
                     report.total - report.valid, report.failures or "")

    all_rejected = (pd.concat(rejected_frames, ignore_index=True) if rejected_frames
                    else pd.DataFrame(columns=["dataset", "source_file", "reject_reasons", "record"]))
    if not all_rejected.empty:
        out = run_dir(settings.rejected_dir, run_id)
        for ds, grp in all_rejected.groupby("dataset"):
            grp.to_csv(out / f"{ds}_rejected.csv", index=False)
        log.warning("Quarantined %d rejected rows -> %s", len(all_rejected), out)
    return reports, all_rejected


def enforce_thresholds(reports: list[DatasetReport], settings: Settings | None = None) -> None:
    settings = settings or get_settings()
    too_bad = [r for r in reports if r.reject_ratio > settings.max_reject_ratio]
    if too_bad:
        detail = ", ".join(f"{r.dataset}={r.reject_ratio:.1%}" for r in too_bad)
        raise DataValidationError(f"Reject ratio above {settings.max_reject_ratio:.0%} threshold: {detail}")
