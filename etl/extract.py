"""EXTRACT stage.

Sources
  * customers     - CSV files    data/incoming/customers/customers_batch_NNN.csv
  * orders        - CSV files    data/incoming/orders/orders_batch_NNN.csv
  * transactions  - JSON files   data/incoming/transactions/transactions_batch_NNN.json (nested)
  * products      - REST API     GET {PRODUCT_API_URL}/api/v1/products  (paginated)
  * product page  - web scraping {PRODUCT_SITE_URL}/catalog/page/N      (robots.txt checked)

Incremental: a source file is only picked up when its (name, checksum) pair is not yet in
``etl.file_registry``. Files are grouped by batch number and the oldest
``ETL_MAX_BATCHES_PER_RUN`` unprocessed batches are extracted per run.

Everything is read as text; typing happens in the transform stage. Output is written
to ``data/work/<run_id>/raw_*.parquet`` together with a manifest.json.
"""
from __future__ import annotations

import json
import re
from pathlib import Path
from urllib import robotparser
from urllib.parse import urljoin

import pandas as pd
import requests
from bs4 import BeautifulSoup
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from etl.config import Settings, get_settings
from etl.logger import get_logger
from etl.utils import file_checksum, run_dir, write_frame

log = get_logger("extract")

SOURCES = {"customers": "*.csv", "orders": "*.csv", "transactions": "*.json"}
BATCH_RE = re.compile(r"_batch_(\d+)\.")


# --------------------------------------------------------------------------- files
def discover_new_files(settings: Settings, already_loaded: dict[str, str]) -> dict[str, list[Path]]:
    """Return {source: [files]} for the oldest unprocessed batches."""
    candidates: dict[int, dict[str, list[Path]]] = {}
    for source, pattern in SOURCES.items():
        for path in sorted((settings.incoming_dir / source).glob(pattern)):
            if already_loaded.get(path.name) == file_checksum(path):
                continue  # identical file already loaded -> skip (idempotent re-runs)
            m = BATCH_RE.search(path.name)
            batch = int(m.group(1)) if m else 0
            candidates.setdefault(batch, {}).setdefault(source, []).append(path)

    picked = sorted(candidates)[: settings.max_batches_per_run]
    result: dict[str, list[Path]] = {s: [] for s in SOURCES}
    for b in picked:
        for source, files in candidates[b].items():
            result[source].extend(files)
    log.info("New batches available: %s -> picked %s", sorted(candidates) or "none", picked or "none")
    return result


def read_csv_files(files: list[Path]) -> pd.DataFrame:
    frames = []
    for f in files:
        df = pd.read_csv(f, dtype=str, keep_default_na=False, na_values=[""], encoding="utf-8")
        df["_source_file"] = f.name
        frames.append(df)
        log.info("Read %s: %d rows, %d columns", f.name, len(df), df.shape[1] - 1)
    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()


def read_transaction_files(files: list[Path]) -> pd.DataFrame:
    """Flatten the nested payment-gateway export with ``pd.json_normalize``."""
    frames = []
    for f in files:
        doc = json.loads(f.read_text(encoding="utf-8"))
        df = pd.json_normalize(doc["transactions"], sep="_")
        df["export_batch_id"] = doc.get("batch_id")
        df["_source_file"] = f.name
        frames.append(df)
        log.info("Read %s: %d transactions", f.name, len(df))
    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()


# --------------------------------------------------------------------------- web
def http_session(settings: Settings) -> requests.Session:
    """Session with automatic retry/backoff on connection errors and 429/5xx."""
    s = requests.Session()
    retry = Retry(total=settings.http_retries, backoff_factor=1.0,
                  status_forcelist=(429, 500, 502, 503, 504), allowed_methods=("GET",))
    s.mount("http://", HTTPAdapter(max_retries=retry))
    s.mount("https://", HTTPAdapter(max_retries=retry))
    s.headers["User-Agent"] = settings.user_agent
    return s


def fetch_products_api(settings: Settings, session: requests.Session | None = None) -> pd.DataFrame:
    session = session or http_session(settings)
    url = urljoin(settings.api_base_url, "/api/v1/products")
    records, page, total_pages = [], 1, 1
    while page <= total_pages:
        resp = session.get(url, params={"page": page, "page_size": settings.api_page_size},
                           timeout=settings.http_timeout)
        resp.raise_for_status()
        body = resp.json()
        records.extend(body["data"])
        total_pages = body.get("total_pages", 1)
        page += 1
    log.info("Product API: %d records over %d page(s)", len(records), total_pages)
    df = pd.DataFrame(records)
    return df.astype("string") if not df.empty else df


def scraping_allowed(settings: Settings, path: str, session: requests.Session) -> bool:
    rp = robotparser.RobotFileParser()
    try:
        resp = session.get(urljoin(settings.site_base_url, "/robots.txt"), timeout=settings.http_timeout)
        rp.parse(resp.text.splitlines() if resp.ok else [])
    except requests.RequestException:
        return False
    return rp.can_fetch(settings.user_agent, urljoin(settings.site_base_url, path))


def scrape_product_site(settings: Settings, session: requests.Session | None = None) -> pd.DataFrame:
    """Scrape rating / review count / stock status from the (permitted) catalog website."""
    session = session or http_session(settings)
    if not scraping_allowed(settings, "/catalog", session):
        log.warning("robots.txt disallows /catalog - skipping web scraping")
        return pd.DataFrame()
    rows, next_path, pages = [], "/catalog/page/1", 0
    while next_path and pages < 50:
        resp = session.get(urljoin(settings.site_base_url, next_path), timeout=settings.http_timeout)
        resp.raise_for_status()
        soup = BeautifulSoup(resp.text, "html.parser")
        for card in soup.select("div.product-card"):
            rows.append({
                "product_id": card.get("data-product-id"),
                "scraped_name": card.select_one(".product-name").get_text(strip=True),
                "rating_text": card.select_one(".rating").get_text(strip=True),
                "reviews_text": card.select_one(".reviews").get_text(strip=True),
                "stock_text": card.select_one(".stock").get_text(strip=True),
            })
        nxt = soup.select_one("a.next")
        next_path = nxt["href"] if nxt else None
        pages += 1
    log.info("Product website: scraped %d product cards from %d page(s)", len(rows), pages)
    return pd.DataFrame(rows).astype("string")


# --------------------------------------------------------------------------- stage
def run_extract(run_id: str, already_loaded: dict[str, str],
                settings: Settings | None = None) -> dict:
    settings = settings or get_settings()
    out = run_dir(settings.work_dir, run_id)

    files = discover_new_files(settings, already_loaded)
    customers = read_csv_files(files["customers"])
    orders = read_csv_files(files["orders"])
    transactions = read_transaction_files(files["transactions"])

    session = http_session(settings)
    products = fetch_products_api(settings, session)
    product_site = scrape_product_site(settings, session)

    frames = {"raw_customers": customers, "raw_orders": orders,
              "raw_transactions": transactions.astype("string") if not transactions.empty else transactions,
              "raw_products": products, "raw_product_site": product_site}
    for name, df in frames.items():
        write_frame(df, out, name)

    rows_per_file: dict[str, int] = {}
    for df in (customers, orders, transactions):
        if not df.empty:
            rows_per_file.update({k: int(v) for k, v in df["_source_file"].value_counts().items()})
    manifest = {
        "run_id": run_id,
        "files": [{"source": s, "file_name": p.name, "checksum": file_checksum(p),
                   "rows": rows_per_file.get(p.name, 0)} for s, paths in files.items() for p in paths],
        "row_counts": {k: int(len(v)) for k, v in frames.items()},
    }
    (out / "manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    log.info("Extract finished: %s", manifest["row_counts"])
    return manifest["row_counts"]
