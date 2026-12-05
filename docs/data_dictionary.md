# Data dictionary

## Source → warehouse lineage

| Source file / feed | Raw dataset | Warehouse target |
|---|---|---|
| `landing/olist/YYYY_MM/orders.csv` | raw_orders | `dw.fact_sales` (status, timestamps, delivery metrics) |
| `landing/olist/YYYY_MM/order_items.csv` | raw_order_items | `dw.fact_sales` (grain, price, freight) |
| `landing/olist/YYYY_MM/customers.csv` | raw_customers | `dw.dim_customer` (SCD2) |
| `landing/olist/YYYY_MM/payments.json` (nested) | raw_payments | `fact_sales.payment_type / payment_installments / order_paid_amount / voucher_used` |
| `landing/olist/YYYY_MM/reviews.csv` | raw_reviews | `fact_sales.review_score` |
| `source/olist/olist_products_dataset.csv` + `product_category_name_translation.csv` | raw_products, raw_category_translation | `dw.dim_product` |
| `source/olist/olist_sellers_dataset.csv` | raw_sellers | `dw.dim_seller` |
| Hugging Face `meta_All_Beauty.jsonl` | raw_amazon_products | `dw.dim_amazon_product` |
| Hugging Face `All_Beauty.jsonl` | raw_amazon_reviews | `dw.fact_amazon_review` |
| Wikipedia "Federative units of Brazil" | raw_states | `dw.dim_state` |

## Cleaning rules (raw → clean)

| Field | Rule |
|---|---|
| IDs (`order_id`, `customer_id`, `product_id`, …) | must be 32-char hex, otherwise rejected |
| `order_status` | lower-cased, must be one of the 8 Olist statuses |
| timestamps | parsed to `datetime64`; `purchase_ts` required |
| `price`, `freight_value`, `payment_value` | numeric; price > 0, freight ≥ 0, payment ≥ 0 |
| `customer_city`, `seller_city` | accents removed, trimmed, title-cased (`sao paulo` → `Sao Paulo`) |
| `state` | upper-cased, must be one of the 27 Brazilian UF codes |
| `zip_code_prefix` | left-padded to 5 digits |
| product category | joined to the English translation; untranslated names humanised; missing → `Unknown` |
| product dimensions | source typos `product_name_lenght` / `product_description_lenght` fixed; `volume_cm3 = l × h × w` |
| payments | `payment_type` mapped to readable names; per order: main type = highest value, `voucher_used`, sum of values, max installments |
| reviews | duplicate review rows removed; order score = mean of its reviews |
| Amazon text | HTML entities unescaped, titles trimmed to 300/500 chars |
| Amazon `timestamp` | epoch milliseconds → UTC datetime |
| Amazon `review_id` | `md5(user_id | parent_asin | timestamp)` – the dataset has no review ID |
| Wikipedia table | two-level headers flattened, footnote markers removed, numbers parsed, national total row filtered |

## `dw.fact_sales` (grain: one order item)

| Column | Type | Description |
|---|---|---|
| sales_key | BIGINT | surrogate key |
| order_id, order_item_id | CHAR(32), INT | business key (unique) |
| date_key | INT | purchase date → `dim_date` |
| customer_key | INT | customer **version valid at purchase time** → `dim_customer` |
| product_key, seller_key | INT | → `dim_product`, `dim_seller` |
| order_status | VARCHAR(20) | delivered, shipped, canceled, unavailable, invoiced, processing, created, approved |
| price | DECIMAL(12,2) | item price (BRL) |
| freight_value | DECIMAL(12,2) | freight allocated to the item |
| item_total | DECIMAL(12,2) | price + freight |
| payment_type | VARCHAR(20) | main payment method of the order |
| payment_installments | INT | max installments of the order |
| order_paid_amount | DECIMAL(12,2) | total paid for the order (order level, repeated per item) |
| voucher_used | BIT | a voucher was part of the payment |
| review_score | DECIMAL(3,2) | average review score of the order (1-5) |
| purchase_ts, approved_ts, delivered_customer_ts, estimated_delivery_ts | DATETIME2 | order lifecycle |
| delivery_days | DECIMAL(6,1) | delivered − purchased, in days |
| is_delivered | BIT | delivered to customer |
| is_late | BIT | delivered after the estimated date (NULL if not delivered) |
| source_file, run_id | | lineage |

## `dw.dim_customer` (SCD Type 2)

| Column | Description |
|---|---|
| customer_key | surrogate key (one per version) |
| customer_unique_id | the person (Olist issues a new `customer_id` per order; `customer_unique_id` identifies the person) |
| zip_code_prefix, city, state | address – changes create a new version |
| first_seen | first purchase of the person |
| row_hash | MD5 of the tracked attributes |
| valid_from / valid_to | validity window (`9999-12-31` = open) |
| is_current | 1 for the latest version |

## `dw.dim_product` (SCD1)

`product_id`, `category` (English), `category_pt`, `name_length`, `description_length`, `photos_qty`,
`weight_g`, `length_cm`, `height_cm`, `width_cm`, `volume_cm3`, `row_hash`.

## `dw.dim_seller` (SCD1)

`seller_id`, `zip_code_prefix`, `city`, `state`, `row_hash`.

## `dw.dim_state` (scraped, SCD1)

| Column | Description |
|---|---|
| state_code | UF code (SP, RJ, …) |
| state_name, capital | from Wikipedia |
| region | North, Northeast, Central-West, Southeast, South (mapping in `etl/sources/wikipedia.py`) |
| area_km2, population, hdi | from Wikipedia |
| source_url | page the row was scraped from |

## `dw.dim_date`

`date_key` (YYYYMMDD), `full_date`, `day_of_month`, `day_name`, `day_of_week` (ISO, 1 = Monday),
`is_weekend`, `week_of_year` (ISO), `month_number`, `month_name`, `quarter`, `year`, `year_month`.

## Amazon benchmark area

**`dw.dim_amazon_product`** – `parent_asin` (business key), `title`, `main_category`, `store`,
`price_usd` (often missing in the source), `average_rating`, `rating_number` (total ratings on Amazon).

**`dw.fact_amazon_review`** – `review_id`, `amazon_product_key`, `date_key`, `rating` (1-5),
`helpful_votes`, `verified_purchase`, `title`, `text_length`, `review_ts`.

## `etl` schema

| Table | Purpose |
|---|---|
| pipeline_runs | one row per Airflow run: status, start/end, JSON stats of every task, error message |
| file_registry | processed files / source versions with checksum → incremental loading |
| rejected_records | quarantined rows with the failed rule names and the raw record as JSON |
| dq_results | result of every post-load quality check per run |
