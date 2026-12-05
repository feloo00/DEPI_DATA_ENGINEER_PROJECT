"""EXTRACT stage - three independent extractors (run as parallel Airflow tasks).

* ``extract_olist``   - Olist CSV + JSON batches (downloaded from Hugging Face, landed monthly)
* ``extract_amazon``  - Amazon Reviews 2023 products + reviews (streamed from Hugging Face)
* ``extract_states``  - Brazilian states scraped from Wikipedia (robots.txt honoured)

Everything is kept as text; typing happens in the transform stage. Each extractor writes
``data/work/<run_id>/raw_*.parquet`` and a ``manifest_<source>.json`` listing the source
files it read (used by the load stage to register them as processed).
"""
from __future__ import annotations

import json

import pandas as pd

from etl.config import Settings, get_settings
from etl.logger import get_logger
from etl.sources import amazon, olist, wikipedia
from etl.utils import run_dir, write_frame

log = get_logger("extract")


def _write_manifest(out, source: str, files: list[dict], frames: dict[str, pd.DataFrame]) -> dict:
    counts = {k: int(len(v)) for k, v in frames.items()}
    manifest = {"source": source, "files": files, "row_counts": counts}
    (out / f"manifest_{source}.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    for name, df in frames.items():
        write_frame(df, out, name)
    log.info("Extract %s finished: %s", source, counts)
    return counts


def extract_olist(run_id: str, already_loaded: dict[str, str], settings: Settings | None = None) -> dict:
    settings = settings or get_settings()
    out = run_dir(settings.work_dir, run_id)

    raw_dir = olist.ensure_raw_files(settings)
    olist.land_monthly_batches(raw_dir, settings.landing_dir)
    folders = olist.pending_batches(settings.landing_dir, already_loaded, settings.max_batches_per_run)
    log.info("Monthly batches picked this run: %s", [f.name for f in folders] or "none (up to date)")

    batch, batch_files = olist.read_batches(folders)
    master, master_files = olist.read_master(settings.landing_dir, already_loaded)
    frames = {f"raw_{k}": v for k, v in batch.items()}
    frames.update({f"raw_{k}": v for k, v in master.items()})
    counts = _write_manifest(out, "olist", batch_files + master_files, frames)
    counts["batches"] = [f.name for f in folders]
    counts["master_changed"] = [f["file_name"] for f in master_files]
    return counts


def extract_amazon(run_id: str, already_loaded: dict[str, str], settings: Settings | None = None) -> dict:
    settings = settings or get_settings()
    out = run_dir(settings.work_dir, run_id)
    entry = amazon.registry_entry(settings)
    if already_loaded.get(entry["file_name"]) == entry["checksum"]:
        log.info("Amazon source unchanged since last load (version %s) - skipping", entry["checksum"])
        products = pd.DataFrame(columns=amazon.PRODUCT_FIELDS)
        reviews = pd.DataFrame(columns=amazon.REVIEW_FIELDS)
        files = []
    else:
        products, reviews = amazon.fetch(settings)
        entry["rows"] = len(products) + len(reviews)
        files = [entry]
    return _write_manifest(out, "amazon", files,
                           {"raw_amazon_products": products, "raw_amazon_reviews": reviews})


def extract_states(run_id: str, already_loaded: dict[str, str] | None = None,
                   settings: Settings | None = None) -> dict:
    """Scrape on every run (the page is small); the table is only re-registered when it changed.

    The scraped rows are always passed on: the dim_state MERGE only updates rows whose hash changed.
    """
    settings = settings or get_settings()
    out = run_dir(settings.work_dir, run_id)
    states = wikipedia.scrape_states(settings)
    entry = {"source": "wikipedia", "file_name": "wikipedia/federative_units_of_brazil",
             "checksum": str(int(pd.util.hash_pandas_object(states, index=False).sum())),
             "rows": len(states)}
    unchanged = (already_loaded or {}).get(entry["file_name"]) == entry["checksum"]
    if unchanged:
        log.info("Wikipedia states table unchanged since last load")
    return _write_manifest(out, "states", [] if unchanged else [entry], {"raw_states": states})
