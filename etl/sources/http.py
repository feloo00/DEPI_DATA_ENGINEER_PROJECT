"""Shared HTTP session: retries with exponential backoff, polite user agent, streaming download."""
from __future__ import annotations

from pathlib import Path

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from etl.config import Settings
from etl.logger import get_logger

log = get_logger("http")


def http_session(settings: Settings) -> requests.Session:
    """Session that retries connection errors and 429/5xx responses with backoff."""
    s = requests.Session()
    retry = Retry(total=settings.http_retries, backoff_factor=2.0,
                  status_forcelist=(429, 500, 502, 503, 504), allowed_methods=("GET", "HEAD"))
    adapter = HTTPAdapter(max_retries=retry)
    s.mount("http://", adapter)
    s.mount("https://", adapter)
    s.headers["User-Agent"] = settings.user_agent
    return s


def remote_version(session: requests.Session, url: str, timeout: int) -> str:
    """Cheap change detection: ETag (or size) of a remote file without downloading it."""
    resp = session.head(url, allow_redirects=True, timeout=timeout)
    resp.raise_for_status()
    h = resp.headers
    return (h.get("X-Linked-Etag") or h.get("ETag") or h.get("Content-Length") or "").strip('"')


def download(session: requests.Session, url: str, target: Path, timeout: int) -> Path:
    """Stream a file to disk (atomic rename, so a failed download never leaves a partial file)."""
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_suffix(target.suffix + ".part")
    with session.get(url, stream=True, timeout=timeout) as resp:
        resp.raise_for_status()
        with tmp.open("wb") as f:
            for chunk in resp.iter_content(chunk_size=1 << 20):
                f.write(chunk)
    tmp.replace(target)
    log.info("Downloaded %s (%.1f MB)", target.name, target.stat().st_size / 1e6)
    return target
