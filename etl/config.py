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
    # ------------------------------------------------------------------ warehouse (SQL Server)
    db_url: str = field(default_factory=lambda: _env(
        "WAREHOUSE_DB_URL", "mssql+pymssql://sa:Etl_Local_2026x@127.0.0.1:14330/ecommerce_dw"))

    # ------------------------------------------------------------------ sources
    hf_base_url: str = field(default_factory=lambda: _env("HF_BASE_URL", "https://huggingface.co/datasets"))
    # Olist Brazilian e-commerce dataset (real, anonymised). "huggingface" = full dataset,
    # "sample" = the small real subset committed in data/sample/olist (offline / CI)
    olist_source: str = field(default_factory=lambda: _env("OLIST_SOURCE", "huggingface"))
    olist_hf_repo: str = field(default_factory=lambda: _env("OLIST_HF_REPO", "bulutttt/olist-raw-data"))
    # Amazon Reviews 2023 (McAuley Lab) - product metadata + reviews of one category
    amazon_hf_repo: str = field(default_factory=lambda: _env("AMAZON_HF_REPO", "McAuley-Lab/Amazon-Reviews-2023"))
    amazon_category: str = field(default_factory=lambda: _env("AMAZON_CATEGORY", "All_Beauty"))
    amazon_max_products: int = field(default_factory=lambda: int(_env("AMAZON_MAX_PRODUCTS", "20000")))
    amazon_max_reviews: int = field(default_factory=lambda: int(_env("AMAZON_MAX_REVIEWS", "150000")))
    # permitted web scraping: Wikipedia table of Brazilian federative units
    states_url: str = field(default_factory=lambda: _env(
        "STATES_URL", "https://en.wikipedia.org/wiki/Federative_units_of_Brazil"))

    http_timeout: int = field(default_factory=lambda: int(_env("HTTP_TIMEOUT_SECONDS", "60")))
    http_retries: int = field(default_factory=lambda: int(_env("HTTP_RETRIES", "3")))
    user_agent: str = "ecommerce-etl-bot/1.0 (educational data-engineering project; python-requests)"

    # ------------------------------------------------------------------ file system layout
    data_dir: Path = field(default_factory=lambda: Path(_env("ETL_DATA_DIR", str(PROJECT_ROOT / "data"))))
    sql_dir: Path = field(default_factory=lambda: Path(_env("ETL_SQL_DIR", str(PROJECT_ROOT / "sql"))))
    sample_dir: Path = field(default_factory=lambda: Path(_env(
        "ETL_SAMPLE_DIR", str(PROJECT_ROOT / "data" / "sample"))))

    # incremental loading: how many unprocessed monthly batches one run picks up
    max_batches_per_run: int = field(default_factory=lambda: int(_env("ETL_MAX_BATCHES_PER_RUN", "6")))
    # validation fails when a dataset rejects more than this share of its rows
    max_reject_ratio: float = field(default_factory=lambda: float(_env("ETL_MAX_REJECT_RATIO", "0.05")))

    @property
    def source_dir(self) -> Path:
        """Raw downloads cache (Hugging Face files)."""
        return self.data_dir / "source"

    @property
    def landing_dir(self) -> Path:
        """Monthly batch files, as the source systems would deliver them."""
        return self.data_dir / "landing"

    @property
    def work_dir(self) -> Path:
        """Per-run intermediate files (parquet) passed between pipeline stages."""
        return self.data_dir / "work"

    @property
    def rejected_dir(self) -> Path:
        return self.data_dir / "rejected"


def get_settings() -> Settings:
    return Settings()
