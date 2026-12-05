"""Amazon Reviews 2023 (McAuley Lab, UCSD) - real Amazon product metadata and customer reviews.

Source: Hugging Face dataset ``McAuley-Lab/Amazon-Reviews-2023`` (one JSON-lines file per
category). Scraping amazon.com itself is not allowed by its terms of use / robots.txt, so this
published research dataset is the legitimate way to work with real Amazon data.

The category files are hundreds of MB, so they are *streamed* over HTTP and only the first
``AMAZON_MAX_PRODUCTS`` products / ``AMAZON_MAX_REVIEWS`` reviews are read. Reviews are kept
when their product is in the fetched product set.

Change detection: the remote ETag of both files (plus the caps) is the "checksum" stored in
``etl.file_registry``; when it has not changed, the source is skipped on later runs.
"""
from __future__ import annotations

import json

import pandas as pd

from etl.config import Settings
from etl.logger import get_logger
from etl.sources.http import http_session, remote_version

log = get_logger("amazon")

PRODUCT_FIELDS = ["parent_asin", "title", "main_category", "store", "price", "average_rating",
                  "rating_number", "categories", "features", "details"]
REVIEW_FIELDS = ["parent_asin", "asin", "user_id", "rating", "title", "text", "timestamp",
                 "helpful_vote", "verified_purchase"]


def urls(settings: Settings) -> dict[str, str]:
    base = f"{settings.hf_base_url}/{settings.amazon_hf_repo}/resolve/main/raw"
    cat = settings.amazon_category
    return {"meta": f"{base}/meta_categories/meta_{cat}.jsonl",
            "reviews": f"{base}/review_categories/{cat}.jsonl"}


def registry_entry(settings: Settings) -> dict:
    """File-registry row describing the current remote version of the Amazon source."""
    session = http_session(settings)
    u = urls(settings)
    version = "|".join([remote_version(session, u["meta"], settings.http_timeout),
                        remote_version(session, u["reviews"], settings.http_timeout),
                        str(settings.amazon_max_products), str(settings.amazon_max_reviews)])
    return {"source": "amazon_reviews_2023",
            "file_name": f"amazon/{settings.amazon_category}.jsonl", "checksum": version, "rows": 0}


def _stream_jsonl(session, url: str, limit: int, timeout: int):
    with session.get(url, stream=True, timeout=timeout) as resp:
        resp.raise_for_status()
        for n, line in enumerate(resp.iter_lines()):
            if n >= limit:
                break
            if line:
                yield json.loads(line)


def _as_text(value) -> str | None:
    if value is None:
        return None
    if isinstance(value, list | dict):
        return json.dumps(value, ensure_ascii=False)
    return str(value)


def fetch(settings: Settings) -> tuple[pd.DataFrame, pd.DataFrame]:
    session = http_session(settings)
    u = urls(settings)

    products = [{k: _as_text(rec.get(k)) for k in PRODUCT_FIELDS}
                for rec in _stream_jsonl(session, u["meta"], settings.amazon_max_products, settings.http_timeout)]
    products_df = pd.DataFrame(products, columns=PRODUCT_FIELDS).astype("string")
    wanted = set(products_df["parent_asin"].dropna())
    log.info("Amazon %s: streamed %d products", settings.amazon_category, len(products_df))

    reviews, scanned = [], 0
    for rec in _stream_jsonl(session, u["reviews"], settings.amazon_max_reviews, settings.http_timeout):
        scanned += 1
        if rec.get("parent_asin") in wanted:
            reviews.append({k: _as_text(rec.get(k)) for k in REVIEW_FIELDS})
    reviews_df = pd.DataFrame(reviews, columns=REVIEW_FIELDS).astype("string")
    log.info("Amazon %s: scanned %d reviews, kept %d for fetched products",
             settings.amazon_category, scanned, len(reviews_df))
    return products_df, reviews_df
