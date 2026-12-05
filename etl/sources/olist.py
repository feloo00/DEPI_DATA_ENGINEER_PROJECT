"""Olist Brazilian E-Commerce dataset (real, anonymised marketplace data, 2016-2018).

Source: Hugging Face dataset ``bulutttt/olist-raw-data`` (mirror of the public Kaggle dataset
"Brazilian E-Commerce Public Dataset by Olist", CC BY-NC-SA 4.0).

Real systems deliver order data continuously. To reproduce that with a historical dataset the
pipeline *replays* it: the raw files are partitioned once into monthly landing batches

    data/landing/olist/2017_01/orders.csv
                              /order_items.csv
                              /customers.csv
                              /payments.json      <- nested JSON, like a payment-gateway export
                              /reviews.csv
    data/landing/olist/master/products.csv, sellers.csv, category_translation.csv

and every pipeline run loads the oldest month(s) that are not yet in ``etl.file_registry``.
"""
from __future__ import annotations

import json
import shutil
from pathlib import Path

import pandas as pd

from etl.config import Settings
from etl.logger import get_logger
from etl.sources.http import download, http_session
from etl.utils import file_checksum

log = get_logger("olist")

RAW_FILES = {
    "customers": "olist_customers_dataset.csv",
    "orders": "olist_orders_dataset.csv",
    "order_items": "olist_order_items_dataset.csv",
    "payments": "olist_order_payments_dataset.csv",
    "reviews": "olist_order_reviews_dataset.csv",
    "products": "olist_products_dataset.csv",
    "sellers": "olist_sellers_dataset.csv",
    "category_translation": "product_category_name_translation.csv",
}
BATCH_DATASETS = ["orders", "order_items", "customers", "payments", "reviews"]
MASTER_DATASETS = ["products", "sellers", "category_translation"]


def read_raw_csv(path: Path) -> pd.DataFrame:
    """Everything as text; utf-8-sig strips the byte-order mark some files carry."""
    return pd.read_csv(path, dtype=str, keep_default_na=False, na_values=[""], encoding="utf-8-sig")


# --------------------------------------------------------------------------- acquire
def ensure_raw_files(settings: Settings) -> Path:
    """Return the folder holding the raw Olist CSVs, downloading them from Hugging Face if needed."""
    if settings.olist_source == "sample":
        return settings.sample_dir / "olist"
    raw_dir = settings.source_dir / "olist"
    missing = [f for f in RAW_FILES.values() if not (raw_dir / f).exists()]
    if missing:
        session = http_session(settings)
        base = f"{settings.hf_base_url}/{settings.olist_hf_repo}/resolve/main"
        log.info("Downloading %d Olist file(s) from Hugging Face %s", len(missing), settings.olist_hf_repo)
        for name in missing:
            download(session, f"{base}/{name}", raw_dir / name, settings.http_timeout)
    return raw_dir


def land_monthly_batches(raw_dir: Path, landing_dir: Path) -> list[str]:
    """Partition the raw files into monthly batches (idempotent: skipped if already done)."""
    target = landing_dir / "olist"
    marker = target / "_landed.json"
    fingerprint = {f: file_checksum(raw_dir / f) for f in RAW_FILES.values()}
    if marker.exists() and json.loads(marker.read_text())["fingerprint"] == fingerprint:
        return json.loads(marker.read_text())["batches"]

    log.info("Partitioning raw Olist files from %s into monthly batches", raw_dir)
    raw = {k: read_raw_csv(raw_dir / v) for k, v in RAW_FILES.items()}
    orders = raw["orders"]
    month = orders["order_purchase_timestamp"].str.extract(r"^(\d{4})-(\d{2})")
    orders["_batch"] = (month[0] + "_" + month[1]).fillna("undated")

    if target.exists():
        shutil.rmtree(target)
    batch_of_order = orders.set_index("order_id")["_batch"]
    batch_of_customer = orders.drop_duplicates("customer_id").set_index("customer_id")["_batch"]

    def split(df: pd.DataFrame, key: str, mapping: pd.Series) -> dict:
        b = df[key].map(mapping)
        if b.isna().any():
            log.warning("%d %s rows reference unknown %s - landed in batch 'orphans'",
                        int(b.isna().sum()), key, key)
        return dict(tuple(df.groupby(b.fillna("orphans"), sort=False)))

    parts = {
        "orders": dict(tuple(orders.groupby("_batch", sort=False))),
        "order_items": split(raw["order_items"], "order_id", batch_of_order),
        "customers": split(raw["customers"], "customer_id", batch_of_customer),
        "reviews": split(raw["reviews"], "order_id", batch_of_order),
        "payments": split(raw["payments"], "order_id", batch_of_order),
    }
    batches = sorted(set().union(*[p.keys() for p in parts.values()]))
    empty = {k: raw[k].iloc[0:0] for k in ("order_items", "customers", "reviews", "payments")}
    empty["orders"] = orders.iloc[0:0]
    for batch in batches:
        out = target / batch
        out.mkdir(parents=True, exist_ok=True)
        for name in ("orders", "order_items", "customers", "reviews"):
            df = parts[name].get(batch, empty[name])
            df.drop(columns="_batch", errors="ignore").to_csv(out / f"{name}.csv", index=False)
        # payments delivered as nested JSON documents grouped by order
        p = parts["payments"].get(batch, empty["payments"])
        docs = [{"order_id": oid, "payments": grp.drop(columns="order_id").to_dict("records")}
                for oid, grp in p.groupby("order_id", sort=False)]
        (out / "payments.json").write_text(
            json.dumps({"source": "olist-payment-gateway", "batch": batch, "orders": docs}),
            encoding="utf-8")

    master = target / "master"
    master.mkdir(parents=True, exist_ok=True)
    for name in MASTER_DATASETS:
        shutil.copyfile(raw_dir / RAW_FILES[name], master / f"{name}.csv")
    marker.write_text(json.dumps({"fingerprint": fingerprint, "batches": batches}, indent=1))
    log.info("Landed %d monthly batches (%s .. %s)", len(batches), batches[0], batches[-1])
    return batches


# --------------------------------------------------------------------------- read
def pending_batches(landing_dir: Path, already_loaded: dict[str, str], limit: int) -> list[Path]:
    """Oldest monthly batch folders that contain at least one file not yet loaded."""
    root = landing_dir / "olist"
    pending = []
    for folder in sorted(p for p in root.iterdir() if p.is_dir() and p.name != "master"):
        for f in folder.iterdir():
            key = registry_key(f)
            if already_loaded.get(key) != file_checksum(f):
                pending.append(folder)
                break
    return pending[:limit]


def registry_key(path: Path) -> str:
    return f"olist/{path.parent.name}/{path.name}"


def read_payments_json(path: Path) -> pd.DataFrame:
    doc = json.loads(path.read_text(encoding="utf-8"))
    if not doc["orders"]:
        return pd.DataFrame(columns=["order_id", "payment_sequential", "payment_type",
                                     "payment_installments", "payment_value"])
    return pd.json_normalize(doc["orders"], record_path="payments", meta=["order_id"]).astype("string")


def read_batches(folders: list[Path]) -> tuple[dict[str, pd.DataFrame], list[dict]]:
    """Read the given monthly batches. Returns frames per dataset and the file manifest."""
    frames: dict[str, list[pd.DataFrame]] = {d: [] for d in BATCH_DATASETS}
    files = []
    for folder in folders:
        for dataset in BATCH_DATASETS:
            path = folder / (f"{dataset}.json" if dataset == "payments" else f"{dataset}.csv")
            df = read_payments_json(path) if dataset == "payments" else read_raw_csv(path)
            df["_source_file"] = registry_key(path)
            frames[dataset].append(df)
            files.append({"source": f"olist_{dataset}", "file_name": registry_key(path),
                          "checksum": file_checksum(path), "rows": len(df)})
        log.info("Batch %s: %s", folder.name,
                 {d: len(frames[d][-1]) for d in BATCH_DATASETS})
    out = {d: (pd.concat(v, ignore_index=True) if v else pd.DataFrame()) for d, v in frames.items()}
    return out, files


def read_master(landing_dir: Path, already_loaded: dict[str, str]) -> tuple[dict[str, pd.DataFrame], list[dict]]:
    """Master data snapshots. Always read (validation needs them); flagged when changed."""
    frames, files = {}, []
    for name in MASTER_DATASETS:
        path = landing_dir / "olist" / "master" / f"{name}.csv"
        df = read_raw_csv(path)
        df["_source_file"] = f"olist/master/{name}.csv"
        frames[name] = df
        checksum = file_checksum(path)
        if already_loaded.get(f"olist/master/{name}.csv") != checksum:
            files.append({"source": f"olist_{name}", "file_name": f"olist/master/{name}.csv",
                          "checksum": checksum, "rows": len(df)})
    return frames, files
