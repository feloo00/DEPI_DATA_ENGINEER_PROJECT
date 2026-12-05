"""VALIDATE stage.

Two levels of checks run on the raw (text) extracts:

1. **Schema checks** - required columns must exist. A missing column means the
   source contract changed: the run fails immediately (``SchemaValidationError``).
2. **Row rules** - each rule flags offending rows. Flagged rows are quarantined
   (``data/rejected/<run_id>/*.csv`` and ``etl.rejected_records``) with the list of
   failed rules, the rest continues to the transform stage.

If the share of rejected rows in any dataset exceeds ``ETL_MAX_REJECT_RATIO`` the
stage fails (``DataValidationError``): a sudden spike of bad data should stop the
pipeline instead of silently shrinking the warehouse.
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
    "raw_customers": ["customer_id", "first_name", "last_name", "email", "phone", "city",
                      "country", "segment", "signup_date", "updated_at"],
    "raw_orders": ["order_id", "line_number", "customer_id", "product_id", "order_date",
                   "quantity", "unit_price", "discount_pct", "order_status"],
    "raw_transactions": ["transaction_id", "order_id", "status", "processed_at",
                         "payment_method", "payment_amount", "payment_currency"],
    "raw_products": ["id", "title", "category", "brand", "price"],
    "raw_product_site": ["product_id", "rating_text", "reviews_text", "stock_text"],
}


class SchemaValidationError(Exception):
    """A source no longer matches its expected structure."""


class DataValidationError(Exception):
    """Too many rows failed row-level validation."""


Rule = Callable[[pd.DataFrame], pd.Series]  # returns True where the row is INVALID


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
    if df.empty:
        return
    missing = [col for col in REQUIRED_COLUMNS[name] if col not in df.columns]
    if missing:
        raise SchemaValidationError(f"{name}: missing required column(s) {missing}")


def build_rules(known_customers: set[str], known_products: set[str]) -> dict[str, dict[str, Rule]]:
    return {
        "raw_customers": {
            "customer_id_missing": lambda d: c.is_blank(d["customer_id"]),
            "customer_id_format": lambda d: ~c.clean_text(d["customer_id"]).str.match(
                r"^C\d{5}$", na=False) & ~c.is_blank(d["customer_id"]),
            "signup_date_invalid": lambda d: c.parse_dates(d["signup_date"]).isna(),
            "name_missing": lambda d: c.is_blank(d["first_name"]) & c.is_blank(d["last_name"]),
        },
        "raw_orders": {
            "order_id_missing": lambda d: c.is_blank(d["order_id"]),
            "line_number_invalid": lambda d: c.parse_int(d["line_number"]).isna(),
            "customer_id_missing": lambda d: c.is_blank(d["customer_id"]),
            "customer_unknown": lambda d: ~c.is_blank(d["customer_id"])
                                          & ~c.clean_text(d["customer_id"]).isin(known_customers),
            "product_unknown": lambda d: ~c.clean_text(d["product_id"]).isin(known_products),
            "order_date_invalid": lambda d: c.parse_dates(d["order_date"]).isna(),
            "quantity_invalid": lambda d: ~(c.parse_int(d["quantity"]) > 0).fillna(False),
            "unit_price_invalid": lambda d: ~(c.parse_money(d["unit_price"]) >= 0).fillna(False),
        },
        "raw_transactions": {
            "transaction_id_missing": lambda d: c.is_blank(d["transaction_id"]),
            "order_id_missing": lambda d: c.is_blank(d["order_id"]),
            "amount_invalid": lambda d: ~(c.parse_money(d["payment_amount"]) > 0).fillna(False),
            "processed_at_invalid": lambda d: c.parse_timestamps_utc(d["processed_at"]).isna(),
        },
        "raw_products": {
            "product_id_invalid": lambda d: c.parse_int(d["id"]).isna(),
            "title_missing": lambda d: c.is_blank(d["title"]),
        },
        "raw_product_site": {
            "product_id_invalid": lambda d: c.parse_int(d["product_id"]).isna(),
        },
    }


def apply_rules(name: str, df: pd.DataFrame, rules: dict[str, Rule]
                ) -> tuple[pd.DataFrame, pd.DataFrame, DatasetReport]:
    if df.empty:
        return df, df.assign(reject_reasons=pd.Series(dtype="string")), DatasetReport(name, 0, 0, 0, {})
    flags = pd.DataFrame({rule: fn(df).fillna(True).astype(bool) for rule, fn in rules.items()},
                         index=df.index)
    bad = flags.any(axis=1)
    reasons = flags.apply(lambda row: ",".join(row.index[row]), axis=1)
    rejected = df[bad].assign(reject_reasons=reasons[bad])
    valid = df[~bad]
    report = DatasetReport(name, len(df), len(valid), int(bad.sum()),
                           {k: int(v) for k, v in flags.sum().items() if v})
    return valid, rejected, report


def run_validate(run_id: str, existing_customers: set[str],
                 settings: Settings | None = None) -> tuple[list[DatasetReport], pd.DataFrame]:
    """Validate all raw extracts of a run. Returns the reports and all rejected rows."""
    settings = settings or get_settings()
    work = run_dir(settings.work_dir, run_id)
    raw = {name: read_frame(work, name) for name in REQUIRED_COLUMNS}

    for name, df in raw.items():
        check_schema(name, df)
    if raw["raw_products"].empty:
        raise DataValidationError("Product API returned no products")

    batch_customers = set(c.clean_text(raw["raw_customers"].get("customer_id", pd.Series(dtype="string")))
                          .dropna())
    known_products = set(c.clean_text(raw["raw_products"]["id"]).dropna())
    rules = build_rules(existing_customers | batch_customers, known_products)

    reports, rejected_frames = [], []
    for name, df in raw.items():
        valid, rejected, report = apply_rules(name, df, rules[name])
        write_frame(valid, work, name.replace("raw_", "valid_"))
        reports.append(report)
        if not rejected.empty:
            rejected_frames.append(pd.DataFrame({
                "dataset": name.replace("raw_", ""),
                "source_file": rejected.get("_source_file", pd.Series(pd.NA, index=rejected.index)),
                "reject_reasons": rejected["reject_reasons"],
                "record": rejected.drop(columns=["reject_reasons"]).astype("string")
                                  .apply(lambda r: r.dropna().to_json(), axis=1),
            }))
        log.info("%-18s total=%-5d valid=%-5d rejected=%-4d %s", name, report.total, report.valid,
                 report.rejected, report.failures or "")

    all_rejected = pd.concat(rejected_frames, ignore_index=True) if rejected_frames else pd.DataFrame(
        columns=["dataset", "source_file", "reject_reasons", "record"])
    if not all_rejected.empty:
        out = run_dir(settings.rejected_dir, run_id)
        for ds, grp in all_rejected.groupby("dataset"):
            grp.to_csv(out / f"{ds}_rejected.csv", index=False)
        log.warning("Quarantined %d rejected rows -> %s", len(all_rejected), out)
    return reports, all_rejected


def enforce_thresholds(reports: list[DatasetReport], settings: Settings | None = None) -> None:
    """Fail the run when any dataset's reject ratio is above the configured limit."""
    settings = settings or get_settings()
    too_bad = [r for r in reports if r.reject_ratio > settings.max_reject_ratio]
    if too_bad:
        detail = ", ".join(f"{r.dataset}={r.reject_ratio:.1%}" for r in too_bad)
        raise DataValidationError(
            f"Reject ratio above {settings.max_reject_ratio:.0%} threshold: {detail}")
