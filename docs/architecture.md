# Architecture

## End-to-end flow

```mermaid
flowchart LR
    subgraph Sources["Real data sources"]
        HF1["Hugging Face<br/>bulutttt/olist-raw-data<br/>(Olist: 100k real orders)"]
        HF2["Hugging Face<br/>McAuley-Lab/Amazon-Reviews-2023<br/>(All_Beauty, streamed JSONL)"]
        WIKI["Wikipedia<br/>Federative units of Brazil<br/>(robots.txt checked)"]
    end

    subgraph Landing["data/ (local file landing zone)"]
        RAW[("source/olist<br/>raw CSV cache")]
        LAND[("landing/olist/YYYY_MM<br/>orders.csv, order_items.csv,<br/>customers.csv, reviews.csv,<br/>payments.json")]
        WORK[("work/&lt;run_id&gt;/*.parquet<br/>stage hand-off")]
    end

    subgraph Airflow["Airflow DAG: ecommerce_etl_pipeline"]
        direction LR
        I[init_schema] --> EO[extract_olist] & EA[extract_amazon] & ES[scrape_states]
        EO & EA & ES --> V[validate] --> T[transform] --> L[load] --> Q[quality_check] --> F[finalize_run]
    end

    subgraph MSSQL["Microsoft SQL Server 2022 - ecommerce_dw"]
        STG[(staging.batch_*)]
        DW[(dw: fact_sales + dim_customer SCD2,<br/>dim_product, dim_seller, dim_date, dim_state<br/>+ Amazon benchmark area)]
        VIEWS[[dw.vw_* analytical views]]
        META[(etl: pipeline_runs, file_registry,<br/>rejected_records, dq_results)]
    end

    HF1 -- HTTP download --> RAW -- monthly replay --> LAND --> EO
    HF2 -- HTTP streaming, ETag change detection --> EA
    WIKI -- requests + BeautifulSoup --> ES
    EO & EA & ES --> WORK
    V -- quarantined rows --> META
    L --> STG -- MERGE / SCD2 --> DW --> VIEWS --> BI["Analysts / BI / SSMS"]
    L -- processed files --> META
    Q -- check results --> META
```

## Data sources

| Source | What | How it is ingested | Format |
|---|---|---|---|
| **Olist Brazilian E-Commerce** (Hugging Face `bulutttt/olist-raw-data`) | ~99k real orders (Sep 2016 – Oct 2018): customers, orders, items, payments, reviews, products, sellers, category translation | Downloaded once over HTTPS, then *replayed* as monthly batches into `data/landing/olist/YYYY_MM/` (payments are delivered as nested JSON documents) | CSV + JSON |
| **Amazon Reviews 2023** (McAuley Lab, Hugging Face `McAuley-Lab/Amazon-Reviews-2023`) | Real Amazon product metadata and customer reviews, category `All_Beauty` | Streamed line by line over HTTPS (first `AMAZON_MAX_PRODUCTS` products / `AMAZON_MAX_REVIEWS` reviews); remote ETag stored in the file registry so an unchanged source is skipped | JSON Lines |
| **Wikipedia** – Federative units of Brazil | State name, code, capital, area, population, HDI | `robots.txt` checked with `urllib.robotparser`, page fetched with a descriptive User-Agent, table parsed with BeautifulSoup + `pandas.read_html` | HTML |

Why not scrape amazon.com? Amazon's conditions of use and `robots.txt` forbid automated scraping and the
site actively blocks bots. The Amazon Reviews 2023 dataset is the published, permitted way to work with
real Amazon product and review data.

## Stage responsibilities

| Task | Module | What it does | Fails when |
|---|---|---|---|
| init_schema | `etl/db.py`, `sql/0*.sql` | `CREATE DATABASE` if needed, then schemas, tables, indexes, views (idempotent T-SQL split on `GO`); opens the run in `etl.pipeline_runs` | SQL Server unreachable (retried) |
| extract_olist | `etl/sources/olist.py` | downloads Olist (first time), lands monthly batches, picks the oldest `ETL_MAX_BATCHES_PER_RUN` months whose files are not in `etl.file_registry`; reads master data snapshots | Hugging Face down after retries |
| extract_amazon | `etl/sources/amazon.py` | compares the remote ETag with the registry; streams products and matching reviews only when the source changed | Hugging Face down after retries |
| scrape_states | `etl/sources/wikipedia.py` | robots.txt check, page fetch, table parsing | robots.txt disallows / table layout changed |
| validate | `etl/validate.py` | schema contract per dataset (11 datasets); 33 row rules (IDs, references between orders/items/payments/reviews, prices, scores, states…); quarantine to CSV + `etl.rejected_records` | missing column, or reject ratio > `ETL_MAX_REJECT_RATIO` |
| transform | `etl/transform.py` | typing, accent/case normalisation, de-duplication, category translation join, order-level payment & review aggregation, 4 joins into the sales grain, delivery metrics, SCD hashes | unexpected exception |
| load | `etl/load.py` | **one transaction**: `staging.batch_*` → dim_date gaps → `MERGE` dim_state / dim_product / dim_seller → SCD2 dim_customer → `MERGE` fact_sales → Amazon dims/facts → file registry | any SQL error → rollback, batch retried |
| quality_check | `etl/quality.py` | 16 SQL checks stored in `etl.dq_results` | any `error` check fails |
| finalize_run | DAG | marks the run `success` with the XCom stats of every task | – |

## Incremental loading

* **File level** – `etl.file_registry` stores each landed file (`olist/2017_03/orders.csv`) with its MD5,
  each master-data snapshot, the Amazon source version (ETags + caps) and the scraped table hash.
  A run only processes new or changed entries.
* **Row level** – every target is written with `MERGE` (or `INSERT … WHERE NOT EXISTS`) on its business key,
  so re-processing a batch never duplicates data.
* **SCD Type 2** – `dim_customer` keeps every address of a person (`customer_unique_id`). When the
  address hash changes, the current version is closed and a new one inserted; each sale points to
  the version that was valid **at purchase time** (`OUTER APPLY` on the validity window).
* **Atomicity** – the whole load is one transaction.

## Error handling & observability

* HTTP: `urllib3.Retry` (3 retries, exponential backoff, on 429/5xx), timeouts, atomic downloads (`.part` + rename).
* SQL Server bootstrap: `@retry` with backoff while the container starts; `pool_pre_ping`.
* Airflow: retries with exponential backoff (extract tasks 3, data checks 1), `execution_timeout`,
  `max_active_runs=1`, `on_retry_callback` logging, `on_failure_callback` writing the error to `etl.pipeline_runs`.
* Logging: `etl.*` loggers in every module, visible in the Airflow task logs.
* Monitoring view: `etl.vw_run_summary`.

## Deployment (Docker Compose)

| Service | Image | Host port | Purpose |
|---|---|---|---|
| warehouse-db | mcr.microsoft.com/mssql/server:2022-latest | 14330 (`WAREHOUSE_PORT`) | the data warehouse |
| airflow-webserver | built from `Dockerfile` (Airflow 2.10.5 + pymssql) | 8080 | Airflow UI |
| airflow-scheduler | same | – | runs tasks (LocalExecutor, parallel extracts) |
| airflow-init | same | – | `airflow db migrate` + admin user |
| airflow-db | postgres:16 | – | Airflow's own metadata DB (not the warehouse) |
| dashboard | built from `dashboard/Dockerfile` (Streamlit + Plotly) | 8501 (`DASHBOARD_PORT`) | analytics dashboard on the `dw.vw_*` views |
