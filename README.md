# E-Commerce Data Integration & Analytics Pipeline

An automated, end-to-end batch pipeline built on **real public data**:

* **~100k real orders** from Olist, the Brazilian e-commerce marketplace (customers, orders, items,
  payments, reviews, products, sellers), published on Hugging Face.
* **Real Amazon products and customer reviews** from the *Amazon Reviews 2023* dataset (McAuley Lab,
  UC San Diego), streamed from Hugging Face.
* **Web scraping** of the Brazilian states table on Wikipedia (population, HDI, capital, area), which
  enriches the customer and seller geography.

The data is validated and cleaned with **Pandas** and loaded incrementally into a **Microsoft SQL Server
2022** star schema with SCD Type 2, MERGE upserts, indexes and analytical views. **Apache Airflow**
orchestrates the pipeline, a **Streamlit** dashboard presents the results, **Docker Compose** runs it
all and **GitHub Actions** tests it against a real SQL Server.

```
                 ┌─ extract_olist  (Hugging Face CSV → monthly CSV/JSON batches)
init_schema ──►  ├─ extract_amazon (Hugging Face JSONL stream)                    ──► validate ──► transform ──► load ──► quality_check ──► finalize_run
                 └─ scrape_states  (Wikipedia HTML, robots.txt checked)
```

![Airflow DAG runs](docs/screenshots/airflow_dag_grid.jpg)

---

## Contents

- [Architecture](#architecture)
- [Data sources](#data-sources)
- [Repository layout](#repository-layout)
- [Quick start (Docker)](#quick-start-docker)
- [Connecting with SSMS](#connecting-with-ssms--azure-data-studio)
- [Running without Docker](#running-without-docker)
- [Data problems handled](#data-problems-handled)
- [Data model](#data-model)
- [Incremental loading](#incremental-loading)
- [Data-quality checks](#data-quality-checks)
- [Error handling, retries & logging](#error-handling-retries--logging)
- [Example analytical queries](#example-analytical-queries)
- [Analytics dashboard (Streamlit)](#analytics-dashboard-streamlit)
- [Testing & CI/CD](#testing--cicd)
- [Screenshots](#screenshots)
- [Data licences & attribution](#data-licences--attribution)

---

## Architecture

```mermaid
flowchart LR
    subgraph Sources["Real data sources"]
        HF1["Hugging Face: Olist<br/>100k orders (CSV)"]
        HF2["Hugging Face: Amazon Reviews 2023<br/>All_Beauty (JSONL)"]
        WIKI["Wikipedia: Brazilian states<br/>(HTML scraping)"]
    end
    subgraph Landing["data/ landing zone"]
        LAND[("landing/olist/YYYY_MM/<br/>CSV + nested JSON")]
    end
    subgraph Airflow["Airflow DAG"]
        E["3 parallel extracts"] --> V[validate] --> T[transform] --> L[load] --> Q[quality_check]
    end
    subgraph MSSQL["SQL Server 2022"]
        STG[(staging)] --> DW[(dw star schema)] --> VW[[analytical views]]
        META[(etl metadata:<br/>runs, files, rejects, DQ)]
    end
    HF1 --> LAND --> E
    HF2 & WIKI --> E
    V -. rejected rows .-> META
    L --> STG
    Q -. results .-> META
    VW --> BI[Streamlit dashboard / SSMS]
```

Stage-by-stage write-up: **[docs/architecture.md](docs/architecture.md)**. The ERD, indexes and view
catalogue are in **[docs/erd.md](docs/erd.md)**; column-level documentation and cleaning rules are in
**[docs/data_dictionary.md](docs/data_dictionary.md)**.

| Layer | Technology |
|---|---|
| Ingestion | `requests` + `urllib3.Retry` (HTTP download / JSONL streaming, ETag change detection), `BeautifulSoup` + `pandas.read_html` + `urllib.robotparser` |
| Processing | Pandas: validation rules, cleaning, de-duplication, `json_normalize`, joins, aggregations, SCD hashing |
| Hand-off between tasks | Parquet files in `data/work/<run_id>/` |
| Storage | **Microsoft SQL Server 2022** with schemas `staging`, `dw` (star schema) and `etl` (metadata); driver `pymssql` via SQLAlchemy |
| Orchestration | Apache Airflow 2.10 (LocalExecutor, parallel extract tasks) |
| Presentation | Streamlit + Plotly dashboard on the `dw.vw_*` views |
| Packaging / CI | Docker, Docker Compose, GitHub Actions (SQL Server service container) |

## Data sources

| Source | What | Ingestion |
|---|---|---|
| [Olist Brazilian E-Commerce](https://huggingface.co/datasets/bulutttt/olist-raw-data) | 99,441 orders, 112,650 order items, 103,886 payments, 99,224 reviews, 32,951 products, 3,095 sellers (Sep 2016 – Oct 2018) | Downloaded once over HTTPS, then **replayed as 25 monthly batches** into `data/landing/olist/YYYY_MM/`, each with `orders.csv`, `order_items.csv`, `customers.csv`, `reviews.csv` and `payments.json` (nested JSON). Every Airflow run ingests the next unprocessed months, the way a daily export from an operational system would arrive. |
| [Amazon Reviews 2023](https://huggingface.co/datasets/McAuley-Lab/Amazon-Reviews-2023), category *All_Beauty* | Real Amazon product metadata (title, store, price, rating) and customer reviews (rating, verified purchase, helpful votes, text) | Streamed as JSON Lines (default: the first 20,000 products and the matching reviews among the first 150,000). The remote ETag is stored, so the source is only re-read when it changes. |
| [Wikipedia: Federative units of Brazil](https://en.wikipedia.org/wiki/Federative_units_of_Brazil) | 27 states: code, capital, area, population, HDI | **Web scraping**: `robots.txt` is checked first, then the page is fetched with a descriptive User-Agent and the table is parsed with BeautifulSoup. |

> **Why not scrape amazon.com directly?** Amazon's conditions of use and its `robots.txt` forbid
> automated scraping, and the site blocks bots with CAPTCHAs. The pipeline uses *Amazon Reviews 2023*
> instead, which is the published, permitted way to work with real Amazon data. Web scraping is shown on
> a site that allows it (Wikipedia, with the `robots.txt` check built in).

## Repository layout

```
├── dags/ecommerce_etl_dag.py      Airflow DAG (parallel extracts, retries, callbacks, XCom stats)
├── etl/                           Python ETL package
│   ├── config.py                  settings from environment variables
│   ├── sources/
│   │   ├── http.py                HTTP session with retry/backoff, streaming download, ETag
│   │   ├── olist.py               Hugging Face download + monthly landing (CSV + nested JSON)
│   │   ├── amazon.py              Amazon Reviews 2023 JSONL streaming
│   │   └── wikipedia.py           robots.txt-aware scraper for the Brazilian states table
│   ├── extract.py                 extract tasks → raw parquet + manifest
│   ├── validate.py                schema contract + row rules + quarantine + reject threshold
│   ├── cleaning.py                reusable vectorised cleaning functions
│   ├── transform.py               Pandas transformations, aggregations & joins
│   ├── load.py                    one-transaction incremental load (MERGE, SCD1, SCD2)
│   ├── quality.py                 16 post-load data-quality checks
│   ├── db.py, utils.py, logger.py helpers (engine, CREATE DATABASE, GO-batch runner, retry, parquet)
│   └── pipeline.py                stage entry points + CLI
├── sql/
│   ├── 01_schema.sql              schemas, tables, constraints, dim_date seed (T-SQL)
│   ├── 02_indexes.sql             15 indexes (covering, filtered unique)
│   ├── 03_views.sql               11 analytical views
│   └── analysis/sample_queries.sql
├── dashboard/                     Streamlit dashboard (app.py, metrics.py, data.py, Dockerfile)
│   └── snapshot/                  Parquet copy of the warehouse for demo mode / Streamlit Cloud
├── data/sample/olist/             real Olist subset (3 months, ~1,100 orders) for tests / offline runs
├── scripts/                       sample-data builder, DAG integrity check
├── tests/                         unit tests + end-to-end integration test on SQL Server
├── docs/                          architecture, ERD, data dictionary, screenshots
├── Dockerfile, docker-compose.yml
└── .github/workflows/ci.yml
```

`data/source/`, `data/landing/`, `data/work/` and `data/rejected/` are created at runtime and are not committed.

## Quick start (Docker)

Requirements: Docker Desktop (or Docker Engine + Compose v2.24+), about 4 GB of free RAM for SQL Server, and internet access.

```bash
cp .env.example .env          # change MSSQL_SA_PASSWORD / ports here if needed
docker compose up -d --build  # SQL Server 2022, Airflow (webserver + scheduler), dashboard, Airflow metadata DB
```

| What | Where |
|---|---|
| Airflow UI | http://localhost:8080 (user `admin`, password `admin`; local development only) |
| Dashboard | http://localhost:8501 |
| SQL Server warehouse | `localhost,14330`, login `sa`, password from `.env` (`MSSQL_SA_PASSWORD`), database `ecommerce_dw` |

In the Airflow UI, un-pause **`ecommerce_etl_pipeline`** and trigger it. The first run downloads Olist
(about 60 MB), lands the monthly batches and loads the 6 oldest months (`ETL_MAX_BATCHES_PER_RUN=6`);
it also loads the Amazon and Wikipedia data. Each further run loads the next 6 months, so 5 runs load
all 25 months. A run after that finds no new files and changes nothing. From the CLI:

```bash
docker compose exec airflow-scheduler airflow dags unpause ecommerce_etl_pipeline
docker compose exec airflow-scheduler airflow dags trigger ecommerce_etl_pipeline
docker compose exec warehouse-db /opt/mssql-tools18/bin/sqlcmd -C -S localhost -U sa -P "<password>" \
  -d ecommerce_dw -Q "SELECT * FROM etl.vw_run_summary"
```

Useful settings in `.env`:

| Variable | Default | Meaning |
|---|---|---|
| `OLIST_SOURCE` | `huggingface` | `sample` = use the committed subset in `data/sample/olist` (offline) |
| `ETL_MAX_BATCHES_PER_RUN` | `6` | monthly batches loaded per run |
| `AMAZON_CATEGORY` | `All_Beauty` | any category of Amazon Reviews 2023 |
| `AMAZON_MAX_PRODUCTS` / `AMAZON_MAX_REVIEWS` | `20000` / `150000` | streaming caps |
| `ETL_MAX_REJECT_RATIO` | `0.05` | validation fails if more than 5% of a dataset is rejected |
| `WAREHOUSE_PORT` / `AIRFLOW_PORT` / `DASHBOARD_PORT` | `14330` / `8080` / `8501` | host ports |
| `MSSQL_MEMORY_LIMIT_MB` | `2048` | RAM cap for SQL Server |

## Connecting with SSMS / Azure Data Studio

* **Server name:** `localhost,14330` (note the comma)
* **Authentication:** SQL Server Authentication, login `sa`, password from `.env`
* **Options:** tick *Trust server certificate*
* Open `sql/analysis/sample_queries.sql` and run the queries.

## Running without Docker

You need a reachable SQL Server (for example `docker compose up -d warehouse-db`) and Python 3.11.

```bash
pip install -r requirements.txt
export WAREHOUSE_DB_URL="mssql+pymssql://sa:<password>@127.0.0.1:14330/ecommerce_dw"
python -m etl.pipeline init-db                      # database, schemas, tables, indexes, views
python -m etl.pipeline run                          # all stages, next batches
python -m etl.pipeline stage validate --run-id X    # or a single stage
```

`python scripts/build_sample_data.py` rebuilds the committed sample subset from the full Olist download.

## Data problems handled

All of these come from the real data; nothing was injected.

| Problem in the real data | Handling |
|---|---|
| Olist issues a new `customer_id` for every order; the person is `customer_unique_id` | the customer dimension is keyed on the person; orders are mapped through a `customer_id → unique_id` map |
| The same person appears with **different addresses over time** | **SCD Type 2** in `dim_customer`; each sale points to the address valid at purchase time |
| Cities written as `sao paulo`, `São Paulo`, `SAO PAULO` | accents stripped, trimmed, title case |
| Orders with several payments (credit card + voucher) | `json_normalize` of the nested JSON, then aggregated per order (main type = highest value, voucher flag, total paid) |
| Several reviews for one order, duplicated review rows | de-duplication, mean score per order |
| Portuguese product categories, some missing or untranslated | joined to the translation table, humanised fallback, `Unknown` |
| Column-name typos in the source (`product_name_lenght`) | fixed in the transform |
| Orders without delivery date (canceled, shipped) | `is_delivered` / `is_late` flags; `delivery_days` left NULL |
| Payments that don't match the order total | `order_payment_mismatch_ratio` warning check |
| Amazon: HTML entities in titles, missing prices, epoch-millisecond timestamps, no review ID | unescaping, NULL prices allowed (warning check), timestamp conversion, `review_id = md5(user, asin, ts)` |
| Amazon reviews of products that failed validation | rejected as `product_unknown` before the load |
| Wikipedia: two-level table headers, footnote markers, a "Brazil" total row | header flattening, regex cleaning, total row filtered |

Rows that fail validation are never silently dropped. They are written to `data/rejected/<run_id>/*.csv`
**and** to `etl.rejected_records`, together with the names of the failed rules.

## Data model

A star schema in the `dw` schema (see [docs/erd.md](docs/erd.md)):

* **`fact_sales`** has one row per order item: price, freight, item total, payment type and installments, review score, delivery days, and the late/delivered flags.
* **`dim_customer`** is SCD Type 2 (`valid_from`, `valid_to`, `is_current`, `row_hash`), with a filtered unique index for one current row per person.
* **`dim_product`** and **`dim_seller`** are SCD Type 1.
* **`dim_date`** holds calendar attributes (ISO week, quarter, weekend flag, `year_month`).
* **`dim_state`** is the scraped outrigger with population, HDI and region.
* An **Amazon benchmark area** (`dim_amazon_product`, `fact_amazon_review`) is compared with Olist in `vw_rating_benchmark`.

## Incremental loading

1. `etl.file_registry` remembers every landed file (`olist/2017_03/orders.csv`) by name **and MD5
   checksum**. It also stores master-data snapshots, the Amazon source version (ETag) and the hash of
   the scraped table. Already-loaded entries are skipped and changed ones are re-processed.
2. Every table is written with `MERGE` (or `INSERT … WHERE NOT EXISTS`) on its business key, so
   re-processing is idempotent.
3. The whole load is **one SQL Server transaction**. A failed load leaves no partial data, and the
   batch is picked up again by the retry.

## Data-quality checks

**Validation (before load):** a schema contract for 11 datasets, 33 row rules (ID format,
references between orders, items, payments, reviews and Amazon products, value ranges, states) and a
reject-ratio threshold.

**Quality check (after load):** 16 checks stored in `etl.dq_results`.

| Check | Severity |
|---|---|
| fact not empty; every cleaned item of the batch reached the fact; batch revenue reconciles staging ↔ fact | error |
| every cleaned Amazon review reached the fact; no orphan Amazon reviews | error |
| no orphan foreign keys; `item_total = price + freight` | error |
| SCD2: fact points to the version valid at purchase time; one current version; no overlapping windows | error |
| 27 states scraped; every customer state exists in `dim_state` | error |
| payment ≠ order total ratio, unknown-category ratio, sales without review, Amazon missing price | warning |

## Error handling, retries & logging

* **HTTP:** `urllib3.Retry` (3 retries, exponential backoff, on 429/5xx), timeouts, and atomic downloads (`.part` file, then rename).
* **SQL Server:** `@retry` with backoff while the container starts (`CREATE DATABASE` on the first run), and `pool_pre_ping`.
* **Airflow:** retries with exponential backoff (3 for extracts, 1 for data checks), `execution_timeout` and `max_active_runs=1`. `on_retry_callback` logs each retry and `on_failure_callback` writes the error to `etl.pipeline_runs`.
* **Fail fast on bad data:** schema drift or too many rejects fail the `validate` task.
* **Logging:** `etl.*` loggers in every module, visible in the Airflow task logs. Monitoring is in `etl.vw_run_summary`.

## Example analytical queries

```sql
-- monthly KPIs with month-over-month growth
SELECT year_month, orders, revenue, avg_order_value, mom_growth_pct FROM dw.vw_monthly_sales ORDER BY year_month;

-- revenue per 1,000 inhabitants (population scraped from Wikipedia)
SELECT state, state_name, revenue, population, revenue_per_1000_inhabitants
FROM dw.vw_sales_by_state ORDER BY revenue_per_1000_inhabitants DESC;

-- do late deliveries hurt review scores?
SELECT state, late_pct, score_on_time, score_late FROM dw.vw_delivery_performance ORDER BY late_pct DESC;

-- Olist health & beauty vs. Amazon beauty: star-rating distribution
SELECT * FROM dw.vw_rating_benchmark ORDER BY stars;
```

There are 16 more queries in [sql/analysis/sample_queries.sql](sql/analysis/sample_queries.sql).

## Analytics dashboard (Streamlit)

`docker compose up -d dashboard` serves it at **http://localhost:8501**. To run it without Docker:
`streamlit run dashboard/app.py`, with `WAREHOUSE_DB_URL` set. It only reads the `dw.vw_*` and `etl.*` views.

| Tab | What it shows |
|---|---|
| Overview | revenue, orders, customers, AOV, review score and late-delivery %, each compared with the previous period of the same length; monthly revenue and orders; payment mix; weekday pattern; repeat-customer rate |
| Geography | map of revenue by state, revenue per 1,000 inhabitants (population scraped from Wikipedia), region table |
| Products & sellers | top categories, late deliveries vs. review score per category, top sellers |
| Delivery & satisfaction | review score by delivery time: about 4.4 ★ under a week, 2.2 ★ after 30 days; delivery days per state |
| Amazon benchmark | Olist vs. Amazon star-rating distribution, Amazon reviews per year, best-rated Amazon products |
| Pipeline health | Airflow runs, data-quality checks of the latest run, quarantined rows by rule |

The sidebar filters (order month, customer region, product category) apply to the Olist tabs. All metric
logic lives in `dashboard/metrics.py`, which is plain pandas with unit tests. The integration test renders
the whole app on the freshly loaded warehouse with Streamlit's `AppTest`.

![dashboard](docs/screenshots/dashboard_overview.jpg)

### Demo mode (hosting without SQL Server)

`dashboard/snapshot/` holds a Parquet copy of everything the dashboard reads (~5 MB). When SQL Server
cannot be reached, the app serves that snapshot and shows a **Demo mode** banner, so it can run anywhere,
e.g. on Streamlit Community Cloud. `DASHBOARD_MODE` controls this: `auto` (default: warehouse, falling
back to the snapshot), `warehouse` (never fall back) or `snapshot` (files only).

Refresh the snapshot after a pipeline run:

```bash
python -m dashboard.data export
```

**Deploy on Streamlit Community Cloud:** push the repository, then at share.streamlit.io choose
*Create app*, pick this repository and branch, set the main file to `dashboard/app.py`, and deploy.
`dashboard/requirements.txt` holds the dependencies for the hosted app.

## Testing & CI/CD

```bash
pytest -q tests --ignore=tests/test_integration_pipeline.py   # unit tests
RUN_INTEGRATION_TESTS=1 WAREHOUSE_DB_URL="mssql+pymssql://sa:<password>@127.0.0.1:14330/ecommerce_dw" \
  pytest tests/test_integration_pipeline.py                   # 3 incremental runs + idempotent re-run
```

`.github/workflows/ci.yml` runs on every push and pull request:

1. **lint-and-unit-tests:** `ruff` plus the unit tests.
2. **integration-tests:** a SQL Server 2022 service container runs the full pipeline on the sample data. It does three monthly runs (with real SCD2 address changes), then a re-run that must change nothing, and then renders the dashboard.
3. **docker-and-dag:** builds the Airflow and dashboard images, checks that the DAG imports with the expected dependencies, and validates the compose file.

## Screenshots

| | |
|---|---|
| DAG grid: successful incremental runs | ![grid](docs/screenshots/airflow_dag_grid.jpg) |
| DAG graph: parallel extracts | ![graph](docs/screenshots/airflow_dag_graph.jpg) |
| Task log: quality checks | ![log](docs/screenshots/airflow_task_log.jpg) |
| Dashboard: overview | ![dashboard](docs/screenshots/dashboard_overview.jpg) |
| Dashboard: delivery vs. satisfaction | ![delivery](docs/screenshots/dashboard_delivery.jpg) |

## Data licences & attribution

* **Olist Brazilian E-Commerce Public Dataset** by Olist, licensed
  [CC BY-NC-SA 4.0](https://creativecommons.org/licenses/by-nc-sa/4.0/). It is used here for
  non-commercial, educational purposes. The Hugging Face mirror is `bulutttt/olist-raw-data`.
* **Amazon Reviews 2023**, McAuley Lab (UC San Diego). Hou et al., *Bridging Language and Items for
  Retrieval and Recommendation*, arXiv:2403.03952 (2024). Used for research and education.
* **Wikipedia**, "Federative units of Brazil", licensed
  [CC BY-SA 4.0](https://creativecommons.org/licenses/by-sa/4.0/).
