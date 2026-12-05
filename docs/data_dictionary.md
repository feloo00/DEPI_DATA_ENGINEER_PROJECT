# Data dictionary

## Source → target mapping

| Source field | Cleaning rule | Target |
|---|---|---|
| customers.customer_id | trim, upper; required, format `C#####` | dim_customer.customer_id |
| customers.first_name / last_name | trim, collapse spaces, Title Case | dim_customer.first_name / last_name |
| customers.email | trim, lower; invalid format → NULL | dim_customer.email |
| customers.phone | digits only, `01…`/`00201…`/`+201…` → E.164 `+201…`; invalid → NULL | dim_customer.phone |
| customers.city | Title Case; empty → `Unknown` | dim_customer.city |
| customers.country | mapped (`EG`, `egypt`, ` EGY ` → `Egypt`, `KSA` → `Saudi Arabia`, …); unmapped → `Unknown` | dim_customer.country |
| customers.signup_date | 5 accepted formats; unparseable → row rejected | dim_customer.signup_date |
| customers.updated_at | parsed; used as SCD2 `valid_from` of changed versions | dim_customer.valid_from |
| orders.order_id + line_number | required; de-dup key (last occurrence wins) | fact_sales (unique key) |
| orders.order_date | 5 accepted formats; unparseable → rejected | fact_sales.date_key (YYYYMMDD) |
| orders.quantity | integer > 0, else rejected | fact_sales.quantity |
| orders.unit_price | strip `$`, `,`; ≥ 0, else rejected | fact_sales.unit_price |
| orders.discount_pct | `15%` / `15` → 0.15; empty → 0 | fact_sales.discount_pct |
| orders.order_status | lower/trim, `Canceled` → `cancelled` | fact_sales.order_status |
| orders.shipping_city | Title Case; empty → customer's city (join) → `Unknown` | fact_sales.shipping_city |
| transactions.transaction_id | required; de-dup key | staging.payments.transaction_id |
| transactions.payment.method | mapped (`COD` → `Cash on Delivery`, `paypal` → `PayPal`, …) | fact_sales.payment_method |
| transactions.payment.amount | > 0, else rejected | staging.payments.amount |
| transactions.status | lower; success preferred over failed per order | fact_sales.payment_status |
| api.id | integer, required; de-dup key | dim_product.product_id |
| api.title | trim; ALL-CAPS → Title Case | dim_product.product_name |
| api.category | Title Case | dim_product.category |
| api.brand | empty → `Unknown` | dim_product.brand |
| api.price | strip `$`; missing → category median, `price_imputed = true` | dim_product.list_price |
| website `.rating` | `4.3 out of 5` → 4.3 | dim_product.rating |
| website `.reviews` | `(120 reviews)` → 120 | dim_product.review_count |
| website `.stock` | `In stock` / `Out of stock` / `Only 3 left` → `in_stock` / `out_of_stock` / `low_stock` (+3) | dim_product.stock_status, low_stock_units |

## Derived measures (fact_sales)

| Column | Formula |
|---|---|
| gross_amount | quantity × unit_price |
| discount_amount | gross_amount × discount_pct |
| net_amount | gross_amount − discount_amount |
| "revenue" (views) | net_amount of lines whose order_status is not `cancelled` / `returned` |

## Validation rules (rows failing any rule are quarantined)

| Dataset | Rules |
|---|---|
| customers | `customer_id_missing`, `customer_id_format`, `signup_date_invalid`, `name_missing` |
| orders | `order_id_missing`, `line_number_invalid`, `customer_id_missing`, `customer_unknown`, `product_unknown`, `order_date_invalid`, `quantity_invalid`, `unit_price_invalid` |
| transactions | `transaction_id_missing`, `order_id_missing`, `amount_invalid`, `processed_at_invalid` |
| products (API) | `product_id_invalid`, `title_missing` |
| products (website) | `product_id_invalid` |

## Configuration (environment variables)

| Variable | Default | Meaning |
|---|---|---|
| `WAREHOUSE_DB_URL` | `postgresql+psycopg2://etl:etl@127.0.0.1:5433/ecommerce_dw` | target warehouse |
| `PRODUCT_API_URL` / `PRODUCT_SITE_URL` | `http://127.0.0.1:8000` | product API / website |
| `ETL_DATA_DIR` | `./data` | incoming / work / rejected folders |
| `ETL_MAX_BATCHES_PER_RUN` | `1` | unprocessed source batches loaded per run |
| `ETL_MAX_REJECT_RATIO` | `0.10` | validation fails above this share of rejected rows |
| `HTTP_RETRIES`, `HTTP_TIMEOUT_SECONDS` | `3`, `10` | HTTP resilience |
| `MOCK_API_FAIL_RATE` | `0` | share of mock API requests answered with HTTP 503 |
