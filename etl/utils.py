"""Small shared helpers: retry decorator, checksums, parquet I/O for stage hand-off."""
from __future__ import annotations

import functools
import hashlib
import time
from collections.abc import Callable
from pathlib import Path
from typing import TypeVar

import pandas as pd

from etl.logger import get_logger

log = get_logger("utils")
T = TypeVar("T")


def retry(attempts: int = 3, delay: float = 2.0, backoff: float = 2.0,
          exceptions: tuple[type[BaseException], ...] = (Exception,)) -> Callable:
    """Retry a function with exponential backoff; re-raise after the last attempt."""

    def decorator(fn: Callable[..., T]) -> Callable[..., T]:
        @functools.wraps(fn)
        def wrapper(*args, **kwargs) -> T:
            wait = delay
            for attempt in range(1, attempts + 1):
                try:
                    return fn(*args, **kwargs)
                except exceptions as exc:  # noqa: PERF203
                    if attempt == attempts:
                        log.error("%s failed after %d attempts: %s", fn.__name__, attempts, exc)
                        raise
                    log.warning("%s attempt %d/%d failed (%s); retrying in %.1fs",
                                fn.__name__, attempt, attempts, exc, wait)
                    time.sleep(wait)
                    wait *= backoff
            raise RuntimeError("unreachable")

        return wrapper

    return decorator


def file_checksum(path: Path) -> str:
    h = hashlib.md5()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def run_dir(base: Path, run_id: str) -> Path:
    safe = "".join(c if c.isalnum() or c in "-_." else "_" for c in run_id)
    d = base / safe
    d.mkdir(parents=True, exist_ok=True)
    return d


def write_frame(df: pd.DataFrame, directory: Path, name: str) -> Path:
    path = directory / f"{name}.parquet"
    df.to_parquet(path, index=False)
    return path


def read_frame(directory: Path, name: str) -> pd.DataFrame:
    path = directory / f"{name}.parquet"
    if not path.exists():
        return pd.DataFrame()
    return pd.read_parquet(path)
