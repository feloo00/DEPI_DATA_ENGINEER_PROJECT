"""Database helpers: engine creation, running SQL scripts, run/file bookkeeping.

Written against SQLAlchemy APIs that behave the same in 1.4 (Airflow 2.x image)
and 2.0 (local development).
"""
from __future__ import annotations

import re
from functools import lru_cache
from pathlib import Path

from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine

from etl.config import get_settings
from etl.logger import get_logger
from etl.utils import retry

log = get_logger("db")


@lru_cache(maxsize=4)
def get_engine(url: str | None = None) -> Engine:
    url = url or get_settings().db_url
    return create_engine(url, pool_pre_ping=True, future=True)


def split_sql(script: str) -> list[str]:
    """Split a SQL script into statements, respecting $$-quoted function bodies."""
    statements, buf, in_dollar = [], [], False
    for line in script.splitlines():
        stripped = line.strip()
        if not in_dollar and (not stripped or stripped.startswith("--")):
            continue
        buf.append(line)
        in_dollar ^= line.count("$$") % 2 == 1
        if not in_dollar and stripped.endswith(";"):
            statements.append("\n".join(buf).strip().rstrip(";"))
            buf = []
    if "".join(buf).strip():
        statements.append("\n".join(buf).strip().rstrip(";"))
    return statements


@retry(attempts=5, delay=3, exceptions=(Exception,))
def run_sql_file(path: Path, engine: Engine | None = None) -> None:
    engine = engine or get_engine()
    stmts = split_sql(path.read_text(encoding="utf-8"))
    with engine.begin() as conn:
        for stmt in stmts:
            conn.execute(text(stmt))
    log.info("Executed %s (%d statements)", path.name, len(stmts))


def init_schema(engine: Engine | None = None) -> None:
    """Create/upgrade all schemas, tables, indexes and views (idempotent)."""
    sql_dir = get_settings().sql_dir
    files = sorted(p for p in sql_dir.glob("*.sql") if re.match(r"^\d{2}_", p.name))
    for f in files:
        run_sql_file(f, engine)


# ----------------------------------------------------------------- bookkeeping
def start_run(run_id: str, engine: Engine | None = None) -> None:
    engine = engine or get_engine()
    with engine.begin() as conn:
        conn.execute(text("""
            INSERT INTO etl.pipeline_runs (run_id, status, started_at)
            VALUES (:r, 'running', now())
            ON CONFLICT (run_id) DO UPDATE SET status = 'running', started_at = now(),
                                               finished_at = NULL, error_message = NULL
        """), {"r": run_id})


def finish_run(run_id: str, status: str, stats: dict | None = None, error: str | None = None,
               engine: Engine | None = None) -> None:
    import json

    engine = engine or get_engine()
    with engine.begin() as conn:
        conn.execute(text("""
            UPDATE etl.pipeline_runs
               SET status = :s, finished_at = now(),
                   stats = CAST(:st AS jsonb), error_message = :e
             WHERE run_id = :r
        """), {"s": status, "st": json.dumps(stats or {}, default=str), "e": error, "r": run_id})


def processed_files(engine: Engine | None = None) -> dict[str, str]:
    """Return {file_name: checksum} for every source file already loaded."""
    engine = engine or get_engine()
    with engine.connect() as conn:
        rows = conn.execute(text("SELECT file_name, checksum FROM etl.file_registry")).all()
    return {r[0]: r[1] for r in rows}


def known_customer_ids(engine: Engine | None = None) -> set[str]:
    engine = engine or get_engine()
    with engine.connect() as conn:
        rows = conn.execute(text("SELECT DISTINCT customer_id FROM dw.dim_customer")).all()
    return {r[0] for r in rows}
