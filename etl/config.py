"""Central configuration, read from environment variables with sensible defaults."""
from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def _env(name: str, default: str) -> str:
    return os.getenv(name, default)


@dataclass(frozen=True)
class Settings:
    # warehouse connection
    db_url: str = field(default_factory=lambda: _env(
        "WAREHOUSE_DB_URL", "postgresql+psycopg2://etl:etl@127.0.0.1:5433/ecommerce_dw"))

    # sources
    api_base_url: str = field(default_factory=lambda: _env("PRODUCT_API_URL", "http://127.0.0.1:8000"))
    site_base_url: str = field(default_factory=lambda: _env("PRODUCT_SITE_URL", "http://127.0.0.1:8000"))
    api_page_size: int = field(default_factory=lambda: int(_env("PRODUCT_API_PAGE_SIZE", "20")))
    http_timeout: int = field(default_factory=lambda: int(_env("HTTP_TIMEOUT_SECONDS", "10")))
    http_retries: int = field(default_factory=lambda: int(_env("HTTP_RETRIES", "3")))
    user_agent: str = "ecommerce-etl-bot/1.0"

    # file system layout
    data_dir: Path = field(default_factory=lambda: Path(_env("ETL_DATA_DIR", str(PROJECT_ROOT / "data"))))
    sql_dir: Path = field(default_factory=lambda: Path(_env("ETL_SQL_DIR", str(PROJECT_ROOT / "sql"))))

    # incremental loading: how many unprocessed source batches one run picks up
    max_batches_per_run: int = field(default_factory=lambda: int(_env("ETL_MAX_BATCHES_PER_RUN", "1")))

    # quality: maximum share of rejected rows per dataset before validation fails the run
    max_reject_ratio: float = field(default_factory=lambda: float(_env("ETL_MAX_REJECT_RATIO", "0.10")))

    @property
    def incoming_dir(self) -> Path:
        return self.data_dir / "incoming"

    @property
    def work_dir(self) -> Path:
        """Per-run intermediate files (parquet) passed between pipeline stages."""
        return self.data_dir / "work"

    @property
    def rejected_dir(self) -> Path:
        return self.data_dir / "rejected"


def get_settings() -> Settings:
    return Settings()
