# Architecture

## End-to-end flow

```mermaid
flowchart LR
    subgraph Sources
        CSV1[/"customers_batch_NNN.csv"/]
        CSV2[/"orders_batch_NNN.csv"/]
        JSON[/"transactions_batch_NNN.json<br/>(nested payment export)"/]
        API["Product REST API<br/>/api/v1/products (paginated)"]
        WEB["Product website<br/>/catalog/page/N (robots.txt allows)"]
    end

    subgraph Airflow["Airflow DAG: ecommerce_etl_pipeline (LocalExecutor)"]
        direction LR
        I[init_schema] --> E[extract] --> V[validate] --> T[transform] --> L[load] --> Q[quality_check] --> F[finalize_run]
    end

    subgraph Work["data/work/&lt;run_id&gt; (parquet hand-off)"]
        RAW[(raw_*)] --> VAL[(valid_*)] --> CLEAN[(*_clean)]
    end

    subgraph PG["PostgreSQL warehouse (ecommerce_dw)"]
        STG[(staging.batch_*<br/>staging.payments)]
        DW[(dw: star schema<br/>fact_sales + 3 dims)]
        VIEWS[[dw.vw_* analytical views]]
        META[(etl: pipeline_runs, file_registry,<br/>rejected_records, dq_results)]
    end

    CSV1 & CSV2 & JSON --> E
    API -- requests + retry/backoff --> E
    WEB -- BeautifulSoup --> E
    E --> RAW
    V --> VAL
    V -- quarantined rows --> META
    T --> CLEAN
    L --> STG --> DW --> VIEWS
    L -- processed files --> META
    Q -- check results --> META
    VIEWS --> BI["Analysts / BI tools"]
```

## Stage responsibilities

| Stage | Module | What it does | Fails when |
|---|---|---|---|
| init_schema | `etl/db.py` + `sql/0*.sql` | Creates schemas, tables, indexes, views (idempotent); opens a row in `etl.pipeline_runs` | DB unreachable (retried 5x inside, 3x by Airflow) |
| extract | `etl/extract.py` | Finds **new** source files (name+MD5 not in `etl.file_registry`), takes the oldest `ETL_MAX_BATCHES_PER_RUN` batches; reads CSV/JSON as text; calls the paginated API; scrapes the catalog after checking `robots.txt` | API/website down after HTTP retries |
| validate | `etl/validate.py` | Schema contract check per dataset; row rules (missing keys, bad dates, negative quantity, unknown product/customer, bad amounts); quarantines bad rows to CSV + `etl.rejected_records` | Missing column, or reject ratio > `ETL_MAX_REJECT_RATIO` (10%) |
| transform | `etl/transform.py` | Typing, trimming, case/format standardisation, country/payment/status mapping, phone → E.164, de-duplication, price imputation, 3 Pandas joins (products⋈website, sales⋈customers, sales⋈latest payment), measures, `date_key`, SCD hashes | Unexpected exception |
| load | `etl/load.py` | **One transaction**: staging tables → dim_date gaps → dim_product (SCD1 upsert) → dim_customer (SCD2) → payments upsert → fact_sales upsert → payment refresh → register files | Any SQL error → full rollback, files stay "new" |
| quality_check | `etl/quality.py` | 13 SQL checks (completeness, reconciliation, referential integrity, SCD2 integrity, business rules) stored in `etl.dq_results` | Any `error`-severity check fails |
| finalize_run | DAG | Marks the run `success` with the XCom stats of every stage | – |

## Incremental / append-based loading

* **File level** – `etl.file_registry` stores `file_name + checksum`. A re-run never re-reads a loaded file; a *corrected* file (same name, new checksum) is picked up again.
* **Row level** – every target uses an upsert on its business key, so re-processing is idempotent:
  * `fact_sales` – `ON CONFLICT (order_id, line_number) DO UPDATE … WHERE values changed` (late status changes such as *shipped → delivered/returned* update the existing row).
  * `dim_product` – SCD Type 1, overwrite only when the attribute hash changed.
  * `dim_customer` – SCD Type 2: when the attribute hash changes, the current version is closed (`valid_to`, `is_current = false`) and a new version is inserted. Facts are linked to the version valid **on the order date**.
  * `staging.payments` – keeps the full payment history; fact payment columns are refreshed from it, so a payment arriving in a later batch than its order is still attached.
* **Atomicity** – the whole load is one transaction; if it fails nothing is committed and the batch is retried.

## Error handling & observability

* HTTP: `requests` session with `urllib3.Retry` (3 retries, exponential backoff, on 429/5xx). Try it with `MOCK_API_FAIL_RATE=0.3`.
* DB: `@retry` decorator around schema creation; `pool_pre_ping` on the engine.
* Airflow: `retries=3`, exponential backoff up to 10 min, `execution_timeout=30m`, `max_active_runs=1`; `on_retry_callback` logs, `on_failure_callback` records the error in `etl.pipeline_runs`.
* Logging: every module logs through the `etl.*` logger (shown in the Airflow task log).
* Monitoring view: `etl.vw_run_summary` (status, duration, stats, DQ failures, rejected rows per run).

## Deployment (Docker Compose)

| Service | Image | Port (host) | Purpose |
|---|---|---|---|
| airflow-webserver | built from `Dockerfile` | 8080 | Airflow UI |
| airflow-scheduler | built from `Dockerfile` | – | runs tasks (LocalExecutor) |
| airflow-init | built from `Dockerfile` | – | `airflow db migrate` + admin user |
| airflow-db | postgres:16 | – | Airflow metadata |
| warehouse-db | postgres:16 | 5433 (`WAREHOUSE_PORT`) | the data warehouse |
| product-api | python:3.11-slim | 8000 | mock REST API + catalog website |
