# Database schema / ERD

## Star schema (`dw`)

```mermaid
erDiagram
    DIM_DATE ||--o{ FACT_SALES : "date_key"
    DIM_CUSTOMER ||--o{ FACT_SALES : "customer_key"
    DIM_PRODUCT ||--o{ FACT_SALES : "product_key"

    FACT_SALES {
        bigint sales_key PK
        text order_id "UK (order_id, line_number)"
        smallint line_number
        int date_key FK
        int customer_key FK
        int product_key FK
        int quantity
        numeric unit_price
        numeric discount_pct
        numeric gross_amount
        numeric discount_amount
        numeric net_amount
        text order_status
        text payment_method
        text payment_status
        text shipping_city
        text source_file
        text run_id
        timestamptz inserted_at
        timestamptz updated_at
    }
    DIM_CUSTOMER {
        int customer_key PK "surrogate"
        text customer_id "business key"
        text first_name
        text last_name
        text full_name "generated"
        text email
        text phone "E.164"
        text city
        text country
        text segment
        date signup_date
        char32 row_hash "SCD2 change detection"
        timestamp valid_from
        timestamp valid_to
        boolean is_current
    }
    DIM_PRODUCT {
        int product_key PK "surrogate"
        int product_id UK "business key"
        text product_name
        text category
        text brand
        numeric list_price
        boolean price_imputed
        numeric rating "scraped"
        int review_count "scraped"
        text stock_status "scraped"
        int low_stock_units
        char32 row_hash
    }
    DIM_DATE {
        int date_key PK "YYYYMMDD"
        date full_date UK
        smallint day_of_month
        text day_name
        smallint day_of_week
        boolean is_weekend
        smallint week_of_year
        smallint month_number
        text month_name
        smallint quarter
        smallint year
        char7 year_month
    }
```

* **Grain of `fact_sales`**: one row per order line (`order_id`, `line_number`).
* **`dim_customer` is SCD Type 2** – history of city / segment / contact changes. The unique partial index `ux_dim_customer_current` guarantees one current row per customer.
* **`dim_product` is SCD Type 1** – latest attributes from the API, enriched with rating / reviews / stock scraped from the website.
* **`dim_date`** is pre-seeded for 2024-2028 and extended automatically for any new order date.

## Supporting schemas

```mermaid
erDiagram
    PIPELINE_RUNS ||--o{ FILE_REGISTRY : "run_id"
    PIPELINE_RUNS ||--o{ REJECTED_RECORDS : "run_id"
    PIPELINE_RUNS ||--o{ DQ_RESULTS : "run_id"

    PIPELINE_RUNS { text run_id PK
        text status
        timestamptz started_at
        timestamptz finished_at
        jsonb stats
        text error_message }
    FILE_REGISTRY { text file_name PK
        text source
        text checksum
        int row_count
        text run_id FK }
    REJECTED_RECORDS { bigint reject_id PK
        text run_id
        text dataset
        text source_file
        text reject_reasons
        jsonb record }
    DQ_RESULTS { bigint check_id PK
        text run_id
        text check_name
        text severity
        boolean passed
        numeric observed_value }
    PAYMENTS { text transaction_id PK
        text order_id
        text payment_method
        numeric amount
        text payment_status
        timestamp processed_at }
```

* `etl.*` – pipeline bookkeeping (runs, processed files for incremental loading, quarantine, DQ results).
* `staging.payments` – full payment history; `staging.batch_*` – the current run's cleaned data.

## Indexes (`sql/02_indexes.sql`)

| Index | Why |
|---|---|
| `fact_sales(date_key)`, `(customer_key)`, `(product_key)` | every view joins / filters the fact on its FKs |
| `fact_sales(order_status)` | revenue views exclude cancelled/returned lines |
| `uq_fact_sales_order_line` (unique) | upsert target for incremental loads |
| `dim_customer(customer_id, valid_from, valid_to)` | point-in-time SCD2 lookup during the fact load |
| `ux_dim_customer_current` (partial unique) | current-row lookups + integrity |
| `dim_customer(country)`, `dim_product(category)`, `dim_date(year, month_number)` | common slicing attributes |
| `staging.payments(order_id)` | latest-payment refresh |

## Analytical views (`sql/03_views.sql`)

| View | Answers |
|---|---|
| `dw.vw_sales_detail` | flat, BI-friendly fact + all dimension attributes |
| `dw.vw_daily_sales` | orders, units, revenue, AOV per day |
| `dw.vw_monthly_category_sales` | monthly revenue per category with MoM growth % |
| `dw.vw_top_products` | product ranking by revenue |
| `dw.vw_customer_lifetime_value` | orders, revenue, AOV, first/last order per customer |
| `dw.vw_sales_by_geography` | revenue by country and segment |
| `dw.vw_payment_status_summary` | payment-method mix vs. order status |
| `etl.vw_run_summary` | pipeline monitoring |
