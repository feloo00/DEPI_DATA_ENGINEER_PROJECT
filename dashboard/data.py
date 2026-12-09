"""Read-only access to the warehouse for the dashboard.

Every function returns a pandas DataFrame straight from the analytical views, so the
dashboard never touches staging tables and needs nothing but SELECT rights.

Demo mode: ``export_snapshot()`` saves the same frames as Parquet files in
``dashboard/snapshot/``. ``load_all()`` falls back to them when SQL Server cannot be
reached, so the dashboard can be hosted without the warehouse (e.g. Streamlit Cloud).
"""
from __future__ import annotations

import json
import os
from collections.abc import Callable
from datetime import datetime, timezone
from functools import lru_cache
from pathlib import Path

import pandas as pd
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine

DEFAULT_URL = "mssql+pymssql://sa:Etl_Local_2026x@127.0.0.1:14330/ecommerce_dw"

# capital coordinates of the 27 federative units (for the map)
STATE_COORDS = {
    "AC": (-9.97, -67.81), "AL": (-9.67, -35.74), "AP": (0.03, -51.07), "AM": (-3.12, -60.02),
    "BA": (-12.97, -38.50), "CE": (-3.73, -38.52), "DF": (-15.79, -47.88), "ES": (-20.32, -40.34),
    "GO": (-16.69, -49.26), "MA": (-2.53, -44.30), "MT": (-15.60, -56.10), "MS": (-20.47, -54.62),
    "MG": (-19.92, -43.94), "PA": (-1.46, -48.50), "PB": (-7.12, -34.86), "PR": (-25.43, -49.27),
    "PE": (-8.05, -34.88), "PI": (-5.09, -42.80), "RJ": (-22.91, -43.17), "RN": (-5.79, -35.21),
    "RS": (-30.03, -51.23), "RO": (-8.76, -63.90), "RR": (2.82, -60.67), "SC": (-27.59, -48.55),
    "SP": (-23.55, -46.63), "SE": (-10.91, -37.07), "TO": (-10.18, -48.33),
}


@lru_cache(maxsize=1)
def get_engine(url: str | None = None) -> Engine:
    return create_engine(url or os.getenv("WAREHOUSE_DB_URL", DEFAULT_URL), pool_pre_ping=True)


def _query(sql: str, engine: Engine | None = None) -> pd.DataFrame:
    with (engine or get_engine()).connect() as conn:
        return pd.read_sql(text(sql), conn)


def load_sales(engine: Engine | None = None) -> pd.DataFrame:
    """One row per order item (~110k rows) - small enough to filter in memory."""
    df = _query("""
        SELECT order_id, order_item_id, order_date, year_month, day_name, is_weekend,
               customer_unique_id, customer_state, customer_region, category, seller_id, seller_state,
               order_status, price, freight_value, payment_type, payment_installments,
               review_score, delivery_days, is_delivered, is_late, is_revenue
        FROM dw.vw_sales_detail""", engine)
    for col in ("price", "freight_value", "review_score", "delivery_days"):
        df[col] = pd.to_numeric(df[col], errors="coerce")
    for col in ("is_weekend", "is_delivered", "is_revenue"):
        df[col] = df[col].astype(bool)
    df["is_late"] = df["is_late"].astype("boolean")
    df["order_date"] = pd.to_datetime(df["order_date"])
    return df


def load_states(engine: Engine | None = None) -> pd.DataFrame:
    df = _query("SELECT state_code, state_name, capital, region, population, hdi FROM dw.dim_state", engine)
    df["population"] = pd.to_numeric(df["population"], errors="coerce")
    df["hdi"] = pd.to_numeric(df["hdi"], errors="coerce")
    df["lat"] = df["state_code"].map(lambda s: STATE_COORDS.get(s, (None, None))[0])
    df["lon"] = df["state_code"].map(lambda s: STATE_COORDS.get(s, (None, None))[1])
    return df


def load_rating_benchmark(engine: Engine | None = None) -> pd.DataFrame:
    return _query("SELECT stars, olist_beauty_pct, amazon_beauty_pct FROM dw.vw_rating_benchmark ORDER BY stars",
                  engine).astype(float)


def load_amazon_top(engine: Engine | None = None, n: int = 15) -> pd.DataFrame:
    return _query(f"""
        SELECT TOP ({int(n)}) parent_asin, title, store, price_usd, average_rating, rating_number,
               reviews_loaded, verified_reviews
        FROM dw.vw_amazon_top_products
        ORDER BY average_rating DESC, rating_number DESC""", engine)


def load_amazon_by_year(engine: Engine | None = None) -> pd.DataFrame:
    return _query("""
        SELECT d.year, COUNT(*) AS reviews,
               AVG(CAST(r.rating AS FLOAT)) AS avg_rating,
               100.0 * AVG(CAST(r.verified_purchase AS FLOAT)) AS verified_pct
        FROM dw.fact_amazon_review r JOIN dw.dim_date d ON d.date_key = r.date_key
        GROUP BY d.year ORDER BY d.year""", engine)


def load_runs(engine: Engine | None = None) -> pd.DataFrame:
    return _query("""
        SELECT run_id, status, started_at, finished_at, duration_sec, files_loaded,
               dq_checks, dq_failed, rejected_rows, error_message
        FROM etl.vw_run_summary ORDER BY started_at""", engine)


def load_latest_dq(engine: Engine | None = None) -> pd.DataFrame:
    return _query("""
        SELECT check_name, severity, passed, observed_value, details
        FROM etl.dq_results
        WHERE run_id = (SELECT TOP 1 run_id FROM etl.dq_results ORDER BY checked_at DESC, check_id DESC)
        ORDER BY severity, check_name""", engine)


def load_rejects(engine: Engine | None = None) -> pd.DataFrame:
    return _query("""
        SELECT dataset, reject_reasons, COUNT(*) AS rows_rejected
        FROM etl.rejected_records GROUP BY dataset, reject_reasons ORDER BY rows_rejected DESC""", engine)


# ---------------------------------------------------------------- demo mode (Parquet snapshot)
SNAPSHOT_DIR = Path(__file__).resolve().parent / "snapshot"
META_FILE = "snapshot_meta.json"

# everything the dashboard reads: name -> loader
LOADERS: dict[str, Callable[..., pd.DataFrame]] = {
    "sales": load_sales, "states": load_states, "benchmark": load_rating_benchmark,
    "amazon_top": load_amazon_top, "amazon_year": load_amazon_by_year,
    "runs": load_runs, "dq": load_latest_dq, "rejects": load_rejects,
}


def save_snapshot(frames: dict[str, pd.DataFrame], directory: Path = SNAPSHOT_DIR) -> dict:
    """Write each frame to <directory>/<name>.parquet plus a small metadata file."""
    directory.mkdir(parents=True, exist_ok=True)
    for name, frame in frames.items():
        frame.to_parquet(directory / f"{name}.parquet", index=False, compression="zstd")
    meta = {"exported_at": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC"),
            "rows": {name: int(len(frame)) for name, frame in frames.items()}}
    (directory / META_FILE).write_text(json.dumps(meta, indent=2), encoding="utf-8")
    return meta


def export_snapshot(directory: Path = SNAPSHOT_DIR, engine: Engine | None = None) -> dict:
    """Read every dashboard frame from the warehouse and save it as a snapshot."""
    return save_snapshot({name: loader(engine) for name, loader in LOADERS.items()}, directory)


def snapshot_meta(directory: Path = SNAPSHOT_DIR) -> dict | None:
    path = directory / META_FILE
    return json.loads(path.read_text(encoding="utf-8")) if path.exists() else None


def load_snapshot(directory: Path = SNAPSHOT_DIR) -> dict[str, pd.DataFrame]:
    missing = [name for name in LOADERS if not (directory / f"{name}.parquet").exists()]
    if missing:
        raise FileNotFoundError(f"snapshot in {directory} is missing: {', '.join(missing)}")
    return {name: pd.read_parquet(directory / f"{name}.parquet") for name in LOADERS}


def load_all(mode: str | None = None, directory: Path = SNAPSHOT_DIR) -> tuple[dict[str, pd.DataFrame], str]:
    """Return (frames, source) where source is "warehouse" or "snapshot".

    mode (or env DASHBOARD_MODE): "warehouse" = SQL Server only, "snapshot" = files only,
    "auto" (default) = SQL Server, falling back to the snapshot if it cannot be reached.
    """
    mode = (mode or os.getenv("DASHBOARD_MODE", "auto")).lower()
    if mode not in {"auto", "warehouse", "snapshot"}:
        raise ValueError(f"DASHBOARD_MODE must be auto, warehouse or snapshot, not {mode!r}")
    if mode == "snapshot":
        return load_snapshot(directory), "snapshot"
    try:
        return {name: loader() for name, loader in LOADERS.items()}, "warehouse"
    except Exception:
        if mode == "warehouse" or snapshot_meta(directory) is None:
            raise
        return load_snapshot(directory), "snapshot"


if __name__ == "__main__":  # python -m dashboard.data export
    import sys

    if sys.argv[1:] != ["export"]:
        sys.exit("usage: python -m dashboard.data export")
    info = export_snapshot()
    print(f"snapshot written to {SNAPSHOT_DIR} at {info['exported_at']}")
    for table, rows in info["rows"].items():
        print(f"  {table:<12} {rows:>8,} rows")
