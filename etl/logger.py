"""Consistent logging for every pipeline module (works standalone and inside Airflow)."""
from __future__ import annotations

import logging
import os
import sys

_FORMAT = "%(asctime)s | %(levelname)-7s | %(name)s | %(message)s"


def get_logger(name: str) -> logging.Logger:
    """Return a child of the ``etl`` logger.

    Standalone runs get a stdout handler. Inside Airflow no handler is added: the
    records propagate to Airflow's task-log handler, so they show up in the UI.
    """
    root = logging.getLogger("etl")
    if not getattr(root, "_configured", False):
        root.setLevel(os.getenv("ETL_LOG_LEVEL", "INFO"))
        if "AIRFLOW_CTX_DAG_ID" not in os.environ and "AIRFLOW_HOME" not in os.environ:
            handler = logging.StreamHandler(sys.stdout)
            handler.setFormatter(logging.Formatter(_FORMAT))
            root.addHandler(handler)
            root.propagate = False
        root._configured = True  # type: ignore[attr-defined]
    return logging.getLogger(f"etl.{name}")
