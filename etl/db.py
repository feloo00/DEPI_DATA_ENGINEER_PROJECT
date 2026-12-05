"""SQL Server helpers: engine, database bootstrap, running T-SQL scripts, run/file bookkeeping.

Uses SQLAlchemy APIs that behave the same in 1.4 (Airflow 2.x image) and 2.0 (local dev).
Driver: pymssql (pure pip wheel - no ODBC driver installation needed).
"""
from __future__ import annotations

import json
import re
from functools import lru_cache
from pathlib import Path

from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine, make_url

from etl.config import get_settings
from etl.logger import get_logger
from etl.utils import retry

log = get_logger("db")

_GO = re.compile(r"^\s*GO\s*;?\s*$", re.IGNORECASE | re.MULTILINE)


@lru_cache(maxsize=4)
def get_engine(url: str | None = None) -> Engine:
    url = url or get_settings().db_url
    return create_engine(url, pool_pre_ping=True, future=True)


def split_batches(script: str) -> list[str]:
    """Split a T-SQL script on GO separators (like sqlcmd / SSMS do)."""
    return [b.strip() for b in _GO.split(script) if b.strip() and not _only_comments(b)]


def _only_comments(batch: str) -> bool:
    return all(not ln.strip() or ln.strip().startswith("--") for ln in batch.splitlines())


@retry(attempts=10, delay=3, backoff=1.5, exceptions=(Exception,))
def ensure_database(url: str | None = None) -> None:
    """CREATE DATABASE if it does not exist (needs autocommit, so it runs against master).

    Retried because a freshly started SQL Server container needs a few seconds to accept logins.
    """
    target = make_url(url or get_settings().db_url)
    master = create_engine(target.set(database="master"), isolation_level="AUTOCOMMIT", future=True)
    try:
        with master.connect() as conn:
            conn.execute(text(f"IF DB_ID(N'{target.database}') IS NULL CREATE DATABASE [{target.database}]"))
    finally:
        master.dispose()


def run_sql_file(path: Path, engine: Engine | None = None) -> None:
    engine = engine or get_engine()
    batches = split_batches(path.read_text(encoding="utf-8"))
    with engine.begin() as conn:
        for batch in batches:
            conn.execute(text(batch))
    log.info("Executed %s (%d batches)", path.name, len(batches))


def init_schema(engine: Engine | None = None) -> None:
    """Create the database, schemas, tables, indexes and views (idempotent)."""
    ensure_database()
    files = sorted(p for p in get_settings().sql_dir.glob("*.sql") if re.match(r"^\d{2}_", p.name))
    for f in files:
        run_sql_file(f, engine)


# ----------------------------------------------------------------- bookkeeping
def start_run(run_id: str, engine: Engine | None = None) -> None:
    engine = engine or get_engine()
    with engine.begin() as conn:
        conn.execute(text("""
            MERGE etl.pipeline_runs AS t
            USING (SELECT :r AS run_id) AS s ON t.run_id = s.run_id
            WHEN MATCHED THEN UPDATE SET status = 'running', started_at = SYSUTCDATETIME(),
                                         finished_at = NULL, error_message = NULL
            WHEN NOT MATCHED THEN INSERT (run_id, status) VALUES (s.run_id, 'running');
        """), {"r": run_id})


def finish_run(run_id: str, status: str, stats: dict | None = None, error: str | None = None,
               engine: Engine | None = None) -> None:
    engine = engine or get_engine()
    with engine.begin() as conn:
        conn.execute(text("""
            UPDATE etl.pipeline_runs
               SET status = :s, finished_at = SYSUTCDATETIME(), stats = :st, error_message = :e
             WHERE run_id = :r
        """), {"s": status, "st": json.dumps(stats or {}, default=str), "e": error, "r": run_id})


def processed_files(engine: Engine | None = None) -> dict[str, str]:
    """{file_name: checksum} of every source file/version already loaded."""
    engine = engine or get_engine()
    with engine.connect() as conn:
        rows = conn.execute(text("SELECT file_name, checksum FROM etl.file_registry")).all()
    return {r[0]: r[1] for r in rows}
