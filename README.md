# E-Commerce Data Integration & Analytics Pipeline

An automated, end-to-end batch pipeline that collects **customer, order, transaction and
product** data from CSV files, a nested JSON export, a REST API and a product website,
validates and cleans it with **Pandas**, and loads it incrementally into a **PostgreSQL star
schema** with analytical SQL views. The pipeline is orchestrated by **Apache Airflow**,
containerised with **Docker Compose**, and tested in **GitHub Actions**.

```
Extract ─► Validate ─► Transform ─► Load ─► Quality Check
```

![Airflow DAG runs](docs/screenshots/airflow_dag_grid.jpg)

---

## Contents

- [Architecture](#architecture)
- [Repository layout](#repository-layout)
- [Quick start (Docker)](#quick-start-docker)
- [Running without Docker](#running-without-docker)
- [Data sources & data problems handled](#data-sources--data-problems-handled)
- [Data model](#data-model)
- [Incremental loading](#incremental-loading)
- [Data-quality checks](#data-quality-checks)
- [Error handling, retries & logging](#error-handling-retries--logging)
- [Example analytical queries](#example-analytical-queries)
- [Testing & CI/CD](#testing--cicd)
- [Screenshots](#screenshots)

---

## Architecture

```mermaid
flowchart LR
    subgraph Sources
        CSV[/"CSV: customers, orders"/]
        JSON[/"JSON: payment transactions"/]
        API["REST API: products"]
        WEB["Website: ratings & stock"]
    end
    subgraph Airflow["Airflow DAG (daily)"]
        E[extract] --> V[validate] --> T[transform] --> L[load] --> Q[quality_check]
    end
    subgraph PG["PostgreSQL warehouse"]
        STG[(staging)] --> DW[(dw star schema)] --> VW[[analytical views]]
        META[(etl metadata:<br/>runs, files, rejects, DQ)]
    end
    CSV & JSON & API & WEB --> E
    V -. rejected rows .-> META
    L --> STG
    Q -. results .-> META
    VW --> BI[Analysts / BI]
```

Full write-up with stage-by-stage responsibilities: **[docs/architecture.md](docs/architecture.md)**.
ERD, index and view catalogue: **[docs/erd.md](docs/erd.md)**. Column-level documentation:
**[docs/data_dictionary.md](docs/data_dictionary.md)**.

| Layer | Technology |
|---|---|
| Ingestion | `pandas.read_csv`, `pd.json_normalize`, `requests` (retry/backoff), `BeautifulSoup` + `robots.txt` check |
| Processing | Pandas (validation rules, cleaning, de-duplication, joins, SCD hashing) |
| Hand-off between tasks | Parquet files in `data/work/<run_id>/` |
| Storage | PostgreSQL 16 – `staging`, `dw` (star schema), `etl` (metadata) |
| Orchestration | Apache Airflow 2.10 (LocalExecutor) |
| Packaging / CI | Docker, Docker Compose, GitHub Actions |

## Repository layout

```
├── dags/ecommerce_etl_dag.py      Airflow DAG (retries, callbacks, XCom stats)
├── etl/                           Python ETL package
│   ├── config.py                  settings from environment variables
│   ├── extract.py                 CSV / JSON / REST API / web scraping
│   ├── validate.py                schema contract + row rules + quarantine
│   ├── cleaning.py                reusable vectorised cleaning functions
│   ├── transform.py               Pandas transformations & joins
│   ├── load.py                    transactional, incremental load (SCD1 / SCD2 / upserts)
│   ├── quality.py                 post-load data-quality checks
│   ├── db.py, utils.py, logger.py helpers (engine, retry, parquet, logging)
│   └── pipeline.py                stage entry points + CLI
├── sql/
│   ├── 01_schema.sql              schemas, tables, constraints, dim_date seed
│   ├── 02_indexes.sql             indexes on frequently queried fields
│   ├── 03_views.sql               analytical views
│   └── analysis/sample_queries.sql
├── data/incoming/                 sample input datasets (3 batches per source)
├── mock_api/                      mock product REST API + catalog website (stdlib only)
├── scripts/                       sample-data generator, DAG integrity check
├── tests/                         unit tests + end-to-end integration test
├── docs/                          architecture, ERD, data dictionary, screenshots
├── Dockerfile, docker-compose.yml
└── .github/workflows/ci.yml
```

## Quick start (Docker)

Requirements: Docker Desktop (or Docker Engine + Compose v2.24+).

```bash
cp .env.example .env          # change host ports in .env if 5433/8000/8080 are taken
docker compose up -d --build  # Airflow, 2x PostgreSQL, mock product API
```

| What | Where |
|---|---|
| Airflow UI | http://localhost:8080 – user `admin` / password `admin` (local dev only) |
| Product API | http://localhost:8000/api/v1/products?page=1 |
| Product website | http://localhost:8000/catalog/page/1 |
| Warehouse | `postgresql://etl:etl@localhost:5433/ecommerce_dw` |

In the Airflow UI un-pause **`ecommerce_etl_pipeline`** and trigger it. Each run loads the
oldest *unprocessed* batch (`ETL_MAX_BATCHES_PER_RUN=1`), so three runs load January, February
and March; a fourth run finds no new files and changes nothing. From the CLI:

```bash
docker compose exec airflow-scheduler airflow dags unpause ecommerce_etl_pipeline
docker compose exec airflow-scheduler airflow dags trigger ecommerce_etl_pipeline
docker compose exec warehouse-db psql -U etl -d ecommerce_dw -c "SELECT * FROM etl.vw_run_summary"
```

To see the retry logic in action set `MOCK_API_FAIL_RATE=0.3` in `.env` and
`docker compose up -d product-api` – the API then answers 30 % of requests with HTTP 503.

## Running without Docker

```bash
pip install -r requirements.txt
python mock_api/server.py &                         # product API + website on :8000
export WAREHOUSE_DB_URL=postgresql+psycopg2://etl:etl@localhost:5433/ecommerce_dw
python -m etl.pipeline run                          # all stages, one batch
python -m etl.pipeline stage validate --run-id X    # or a single stage
```

`python scripts/generate_sample_data.py` regenerates the sample inputs deterministically.

## Data sources & data problems handled

| Source | Format | Problems deliberately present in the sample data | Handling |
|---|---|---|---|
| Customers | CSV, 3 batches | exact & case-only duplicates, missing IDs, invalid emails, empty cities, `EG/egypt/ EGY ` country spellings, 4 phone formats, 5 date formats, **changed records** (moved city / new segment) | reject missing IDs, null invalid emails, `Unknown` for empty city, country map, E.164 phones, multi-format date parser, newest record wins, **SCD Type 2** |
| Orders | CSV, 3 batches (order lines) | duplicate lines, `$` prices, `15%` / empty discounts, mixed-case statuses (`Canceled`/`cancelled`), negative or missing quantity, unknown product, unparseable date, **status updates of earlier orders** | rule-based rejection, money/percent parsers, status mapping, de-dup on `(order_id, line_number)`, **upsert** |
| Transactions | nested JSON | duplicate deliveries, failed + retried payments, `usd`/`USD`, missing transaction ID, negative amount | `json_normalize`, de-dup on `transaction_id`, successful payment beats failed, rejects |
| Products | paginated REST API | duplicate product, `$` prices, missing price, missing brand, `  UPPERCASE ` titles, inconsistent category case | de-dup, price imputation (category median, flagged `price_imputed`), `Unknown` brand, title case |
| Product page | HTML website | ratings / reviews / stock as free text (`Only 3 left`) | `robots.txt` honoured, BeautifulSoup parsing, regex extraction, joined to products |

Rows that fail validation are never silently dropped: they are written to
`data/rejected/<run_id>/*.csv` **and** `etl.rejected_records` with the list of failed rules.

## Data model

Star schema in the `dw` schema (see [docs/erd.md](docs/erd.md)):

* **`fact_sales`** – one row per order line: quantity, unit price, discount, gross/discount/net amount, order & payment status.
* **`dim_customer`** – SCD Type 2 (`valid_from`, `valid_to`, `is_current`, `row_hash`); facts point to the version valid on the order date.
* **`dim_product`** – SCD Type 1, API attributes + scraped rating/reviews/stock.
* **`dim_date`** – calendar attributes (day, week, month, quarter, year, weekend flag).

## Incremental loading

1. `etl.file_registry` remembers every loaded file by name **and MD5 checksum** → re-runs skip loaded files, corrected files are re-processed.
2. Every table is loaded with an upsert on its business key → re-processing is idempotent.
3. The whole load is one database transaction → a failed load leaves no partial data and the batch is retried.

## Data-quality checks

Validation (before load) – schema contract per source, 20 row-level rules, reject-ratio
threshold (`ETL_MAX_REJECT_RATIO`, default 10 %).

Quality check (after load) – stored in `etl.dq_results`:

| Check | Severity |
|---|---|
| fact table not empty | error |
| every cleaned order line of the batch is in the fact | error |
| batch revenue reconciles staging ↔ fact | error |
| no orphan foreign keys | error |
| `gross − discount = net`, `qty × price = gross`, no negative revenue | error |
| SCD2: exactly one current row per customer, no overlapping validity windows | error |
| product business key unique, every product has a price | error |
| imputed-price ratio, missing-email ratio, pending-payment ratio, paid ≠ ordered amount | warning |

## Error handling, retries & logging

* **HTTP** – `urllib3.Retry` (3 retries, exponential backoff, on 429/5xx) for the API and website.
* **Database** – `@retry` decorator with backoff for schema setup; connection `pool_pre_ping`.
* **Airflow** – `retries=3` with exponential backoff (max 10 min), `execution_timeout`, `max_active_runs=1`;
  `on_retry_callback` logs, `on_failure_callback` writes the error to `etl.pipeline_runs`.
* **Fail fast on bad data** – schema drift or too many rejects fail the `validate` task (only 1 retry: bad data does not fix itself).
* **Logging** – structured `etl.*` loggers in every module, visible in the Airflow task logs.

## Example analytical queries

```sql
-- monthly revenue per category with month-over-month growth
SELECT * FROM dw.vw_monthly_category_sales ORDER BY year_month, revenue DESC;

-- top 10 products
SELECT product_name, category, units_sold, revenue FROM dw.vw_top_products WHERE revenue_rank <= 10;

-- most valuable customers
SELECT customer_id, full_name, country, total_orders, lifetime_revenue
FROM dw.vw_customer_lifetime_value ORDER BY lifetime_revenue DESC LIMIT 10;
```

More in [sql/analysis/sample_queries.sql](sql/analysis/sample_queries.sql).

## Testing & CI/CD

```bash
pytest -q                                   # unit tests (cleaning, validation, transforms)
RUN_INTEGRATION_TESTS=1 WAREHOUSE_DB_URL=postgresql+psycopg2://etl:etl@localhost:5433/ecommerce_dw \
  pytest tests/test_integration_pipeline.py # 3 incremental runs + idempotent re-run on PostgreSQL
```

`.github/workflows/ci.yml` runs on every push / pull request:

1. **lint-and-unit-tests** – `ruff` + unit tests.
2. **integration-tests** – PostgreSQL service container, sample-data reproducibility check, full pipeline test.
3. **docker-and-dag** – builds the Airflow image, checks the DAG imports with the expected task order, validates the compose file.

## Screenshots

| | |
|---|---|
| DAG grid – successful runs | ![grid](docs/screenshots/airflow_dag_grid.jpg) |
| DAG graph | ![graph](docs/screenshots/airflow_dag_graph.jpg) |
| Task log (quality checks) | ![log](docs/screenshots/airflow_task_log.jpg) |
