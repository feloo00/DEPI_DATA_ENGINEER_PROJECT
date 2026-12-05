import pandas as pd

from etl.transform import (
    aggregate_payments,
    aggregate_reviews,
    transform_amazon_reviews,
    transform_customers,
    transform_products,
    transform_sales,
    transform_states,
)

A = "a" * 32
B = "b" * 32
P1, P2 = "1" * 32, "2" * 32
SELLER = "5" * 32


def df(rows):
    return pd.DataFrame(rows).astype("string")


def orders():
    base = {"order_status": "delivered", "order_approved_at": "2017-01-01 11:00:00",
            "order_delivered_carrier_date": "2017-01-02 10:00:00",
            "order_estimated_delivery_date": "2017-01-10 00:00:00"}
    return df([
        {**base, "order_id": "o1" + "0" * 30, "customer_id": "c1" + "0" * 30,
         "order_purchase_timestamp": "2017-01-01 10:00:00", "order_delivered_customer_date": "2017-01-08 12:00:00"},
        {**base, "order_id": "o2" + "0" * 30, "customer_id": "c2" + "0" * 30,
         "order_purchase_timestamp": "2017-01-20 10:00:00", "order_delivered_customer_date": "2017-01-12 09:00:00"},
    ])


def customers():
    return df([
        {"customer_id": "c1" + "0" * 30, "customer_unique_id": A, "customer_zip_code_prefix": "1001",
         "customer_city": "sao paulo", "customer_state": "sp", "_source_file": "f"},
        {"customer_id": "c2" + "0" * 30, "customer_unique_id": A, "customer_zip_code_prefix": "22000",
         "customer_city": "rio de janeiro", "customer_state": "RJ", "_source_file": "f"},
    ])


def test_customers_one_row_per_person_latest_address_wins():
    out, id_map = transform_customers(customers(), orders())
    assert len(out) == 1 and len(id_map) == 2
    rec = out.iloc[0]
    assert (rec.city, rec.state, rec.zip_code_prefix) == ("Rio De Janeiro", "RJ", "22000")
    assert rec.first_seen == pd.Timestamp("2017-01-01 10:00:00")       # person's first purchase
    assert rec.effective_from == pd.Timestamp("2017-01-20 10:00:00")   # first purchase at new address


def test_products_translation_and_fallbacks():
    products = df([
        {"product_id": P1, "product_category_name": "beleza_saude", "product_weight_g": "200",
         "product_name_lenght": "40", "product_description_lenght": "300", "product_photos_qty": "1",
         "product_length_cm": "10", "product_height_cm": "2", "product_width_cm": "5"},
        {"product_id": P2, "product_category_name": None, "product_weight_g": "50",
         "product_name_lenght": None, "product_description_lenght": None, "product_photos_qty": None,
         "product_length_cm": None, "product_height_cm": None, "product_width_cm": None},
    ])
    translation = df([{"product_category_name": "beleza_saude", "product_category_name_english": "health_beauty"}])
    out = transform_products(products, translation).set_index("product_id")
    assert out.loc[P1, "category"] == "Health Beauty" and out.loc[P1, "volume_cm3"] == 100
    assert out.loc[P2, "category"] == "Unknown"


def test_payments_aggregate_main_type_and_voucher():
    pays = df([
        {"order_id": "o1", "payment_sequential": "1", "payment_type": "credit_card",
         "payment_installments": "3", "payment_value": "80.00"},
        {"order_id": "o1", "payment_sequential": "2", "payment_type": "voucher",
         "payment_installments": "1", "payment_value": "20.00"},
        {"order_id": "o1", "payment_sequential": "2", "payment_type": "voucher",     # duplicate row
         "payment_installments": "1", "payment_value": "20.00"},
    ])
    rec = aggregate_payments(pays).iloc[0]
    assert (rec.payment_type, rec.paid_amount, rec.payment_count, rec.payment_installments, rec.voucher_used) \
        == ("Credit Card", 100.0, 2, 3, True)


def test_reviews_collapse_duplicates_to_order_score():
    rev = df([
        {"review_id": "r1", "order_id": "o1", "review_score": "5", "review_comment_message": None},
        {"review_id": "r1", "order_id": "o1", "review_score": "5", "review_comment_message": None},
        {"review_id": "r2", "order_id": "o1", "review_score": "2", "review_comment_message": "ruim"},
    ])
    rec = aggregate_reviews(rev).iloc[0]
    assert (rec.review_score, rec.review_count, rec.has_review_comment) == (3.5, 2, True)


def test_sales_measures_delivery_and_joins():
    items = df([
        {"order_id": "o1" + "0" * 30, "order_item_id": "1", "product_id": P1, "seller_id": SELLER,
         "price": "100.00", "freight_value": "15.50", "_source_file": "f"},
        {"order_id": "o1" + "0" * 30, "order_item_id": "1", "product_id": P1, "seller_id": SELLER,
         "price": "100.00", "freight_value": "15.50", "_source_file": "f"},             # duplicate
        {"order_id": "o2" + "0" * 30, "order_item_id": "1", "product_id": P2, "seller_id": SELLER,
         "price": "50.00", "freight_value": "0", "_source_file": "f"},
    ])
    _, id_map = transform_customers(customers(), orders())
    out = transform_sales(orders(), items, id_map, aggregate_payments(pd.DataFrame()),
                          aggregate_reviews(pd.DataFrame())).set_index("order_id")
    assert len(out) == 2
    first = out.loc["o1" + "0" * 30]
    assert first.item_total == 115.5 and first.date_key == 20170101
    assert first.delivery_days == 7.1 and not first.is_late and first.customer_unique_id == A
    assert first.payment_type == "Unknown"


def test_states_region_mapping():
    raw = df([{"state_name": "São Paulo", "state_code": "SP", "capital": "São Paulo", "area_km2": "248223",
               "population": "46179008", "hdi": "0.838", "source_url": "u"}])
    rec = transform_states(raw).iloc[0]
    assert (rec.region, rec.population, rec.hdi) == ("Southeast", 46179008, 0.838)


def test_amazon_reviews_natural_key_dedup():
    raw = df([{"parent_asin": "b0001", "asin": "B0001", "user_id": "U1", "rating": "5.0",
               "title": "Great &amp; cheap", "text": "ok<br />good", "timestamp": "1634275259292",
               "helpful_vote": "2", "verified_purchase": "True"}] * 2)
    out = transform_amazon_reviews(raw)
    assert len(out) == 1
    rec = out.iloc[0]
    assert (rec.parent_asin, rec.rating, rec.title, rec.date_key, bool(rec.verified_purchase)) == \
        ("B0001", 5, "Great & cheap", 20211015, True)
