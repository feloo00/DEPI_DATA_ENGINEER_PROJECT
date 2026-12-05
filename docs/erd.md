# Database schema / ERD (SQL Server `ecommerce_dw`)

## Sales star schema (`dw`)

```mermaid
erDiagram
    DIM_DATE ||--o{ FACT_SALES : date_key
    DIM_CUSTOMER ||--o{ FACT_SALES : customer_key
    DIM_PRODUCT ||--o{ FACT_SALES : product_key
    DIM_SELLER ||--o{ FACT_SALES : seller_key
    DIM_STATE ||--o{ DIM_CUSTOMER : "state (outrigger)"
    DIM_STATE ||--o{ DIM_SELLER : "state (outrigger)"

    FACT_SALES {
        bigint sales_key PK
        char32 order_id "UK with order_item_id"
        int order_item_id
        int date_key FK
        int customer_key FK "version valid at purchase"
        int product_key FK
        int seller_key FK
        varchar order_status
        decimal price
        decimal freight_value
        decimal item_total
        varchar payment_type
        int payment_installments
        decimal order_paid_amount
        bit voucher_used
        decimal review_score
        datetime2 purchase_ts
        datetime2 delivered_customer_ts
        datetime2 estimated_delivery_ts
        decimal delivery_days
        bit is_delivered
        bit is_late
    }
    DIM_CUSTOMER {
        int customer_key PK
        char32 customer_unique_id "business key"
        char5 zip_code_prefix
        nvarchar city
        char2 state
        datetime2 first_seen
        char32 row_hash
        datetime2 valid_from
        datetime2 valid_to
        bit is_current
    }
    DIM_PRODUCT {
        int product_key PK
        char32 product_id UK
        nvarchar category "English"
        nvarchar category_pt
        decimal weight_g
        decimal volume_cm3
        int photos_qty
        char32 row_hash
    }
    DIM_SELLER {
        int seller_key PK
        char32 seller_id UK
        nvarchar city
        char2 state
    }
    DIM_DATE {
        int date_key PK "YYYYMMDD"
        date full_date UK
        varchar day_name
        tinyint day_of_week "ISO"
        bit is_weekend
        tinyint week_of_year "ISO"
        tinyint month_number
        tinyint quarter
        smallint year
        char7 year_month
    }
    DIM_STATE {
        char2 state_code PK
        nvarchar state_name
        nvarchar capital
        varchar region
        bigint population "scraped"
        decimal hdi "scraped"
        decimal area_km2
    }
```

* **Grain of `fact_sales`**: one row per order item (`order_id`, `order_item_id`).
* **`dim_customer` – SCD Type 2** on the person (`customer_unique_id`): every address change becomes a new
  version. Filtered unique index `ux_dim_customer_current` enforces one current row per person.
* **`dim_product`, `dim_seller`, `dim_state` – SCD Type 1** (`MERGE`, update only when the attribute hash changed).
* **`dim_date`** – pre-seeded 2000-2030, extended automatically for any new date.

## Amazon benchmark area

```mermaid
erDiagram
    DIM_AMAZON_PRODUCT ||--o{ FACT_AMAZON_REVIEW : amazon_product_key
    DIM_DATE ||--o{ FACT_AMAZON_REVIEW : date_key
    DIM_AMAZON_PRODUCT {
        int amazon_product_key PK
        varchar parent_asin UK
        nvarchar title
        nvarchar store
        decimal price_usd
        decimal average_rating
        int rating_number
    }
    FACT_AMAZON_REVIEW {
        bigint review_key PK
        char32 review_id UK "md5(user, asin, timestamp)"
        int amazon_product_key FK
        int date_key FK
        tinyint rating
        int helpful_votes
        bit verified_purchase
        int text_length
    }
```

Amazon products do not share keys with Olist products, so this area is analysed side by side
(e.g. `dw.vw_rating_benchmark` compares the 1-5 star distribution of Olist health & beauty orders
with Amazon All Beauty reviews).

## Supporting schemas

* `etl.pipeline_runs`, `etl.file_registry` (incremental loading), `etl.rejected_records` (quarantine),
  `etl.dq_results` (quality checks).
* `staging.batch_*` – the current run's cleaned data, truncated and re-filled by every load.

## Indexes (`sql/02_indexes.sql`)

| Index | Why |
|---|---|
| `fact_sales(date_key) INCLUDE (price, freight_value, order_status)` | time-series views without key lookups |
| `fact_sales(customer_key)`, `(product_key) INCLUDE (price)`, `(seller_key)`, `(order_status)` | joins / filters of every view |
| `uq_fact_sales_order_item` (unique) | `MERGE` target for incremental loads |
| `dim_customer(customer_unique_id, valid_from, valid_to)` | point-in-time SCD2 lookup during the fact load |
| `ux_dim_customer_current` (filtered unique, `WHERE is_current = 1`) | current-row lookups + integrity |
| `dim_customer(state)`, `dim_seller(state)`, `dim_product(category)`, `dim_date(year, month_number)` | common slicing attributes |
| `fact_amazon_review(amazon_product_key) INCLUDE (rating)`, `(date_key)` | Amazon views |

## Analytical views (`sql/03_views.sql`)

| View | Answers |
|---|---|
| `dw.vw_sales_detail` | flat fact + all dimension attributes (BI source) |
| `dw.vw_monthly_sales` | orders, items, customers, revenue, freight, GMV, AOV, MoM growth |
| `dw.vw_category_performance` | revenue, avg price, review score and late-delivery % per category |
| `dw.vw_sales_by_state` | revenue per state incl. revenue per 1,000 inhabitants (scraped population) and HDI |
| `dw.vw_delivery_performance` | delivery days, late %, review score on-time vs. late per state |
| `dw.vw_customer_lifetime_value` | orders, revenue, AOV, first/last order, address versions per person |
| `dw.vw_top_sellers` | seller ranking |
| `dw.vw_payment_mix` | payment types and installments |
| `dw.vw_amazon_top_products` | best-rated Amazon beauty products |
| `dw.vw_rating_benchmark` | Olist vs. Amazon star-rating distribution |
| `etl.vw_run_summary` | pipeline monitoring |
