import pandas as pd
import pytest

from etl.config import Settings
from etl.transform import latest_payment_per_order, transform_customers, transform_products, transform_sales
from etl.validate import (
    DatasetReport,
    DataValidationError,
    SchemaValidationError,
    apply_rules,
    build_rules,
    check_schema,
    enforce_thresholds,
)


def raw_orders(**overrides):
    row = {"order_id": "ORD-1", "line_number": "1", "customer_id": "C00001", "product_id": "1001",
           "order_date": "2026-01-05", "quantity": "2", "unit_price": "$10.00",
           "discount_pct": "10%", "order_status": "Delivered ", "shipping_city": "",
           "_source_file": "orders_batch_001.csv"}
    row.update(overrides)
    return row


def test_schema_check_fails_on_missing_column():
    df = pd.DataFrame([{"customer_id": "C00001"}])
    with pytest.raises(SchemaValidationError):
        check_schema("raw_customers", df)


def test_order_rules_flag_each_problem():
    rows = pd.DataFrame([
        raw_orders(),
        raw_orders(line_number="2", quantity="-1"),
        raw_orders(line_number="3", customer_id=""),
        raw_orders(line_number="4", product_id="999"),
        raw_orders(line_number="5", order_date="not a date"),
        raw_orders(line_number="6", unit_price="abc"),
        raw_orders(line_number="7", customer_id="C99999"),
    ]).astype("string")
    rules = build_rules({"C00001"}, {"1001"})["raw_orders"]
    valid, rejected, report = apply_rules("raw_orders", rows, rules)
    assert len(valid) == 1
    assert report.rejected == 6
    reasons = rejected.set_index("line_number")["reject_reasons"].to_dict()
    assert reasons["2"] == "quantity_invalid"
    assert reasons["3"] == "customer_id_missing"
    assert reasons["4"] == "product_unknown"
    assert reasons["5"] == "order_date_invalid"
    assert reasons["6"] == "unit_price_invalid"
    assert reasons["7"] == "customer_unknown"


def test_reject_threshold():
    settings = Settings(max_reject_ratio=0.1)
    enforce_thresholds([DatasetReport("raw_orders", 100, 95, 5, {})], settings)
    with pytest.raises(DataValidationError):
        enforce_thresholds([DatasetReport("raw_orders", 100, 80, 20, {})], settings)


def test_customers_deduplicated_newest_wins():
    base = {"first_name": " ahmed ", "last_name": "ali", "email": "A@X.COM", "phone": "01012345678",
            "city": "cairo", "country": "EG", "segment": "consumer", "signup_date": "2026-01-01",
            "_source_file": "customers_batch_001.csv"}
    raw = pd.DataFrame([
        {**base, "customer_id": "C00001", "updated_at": "2026-01-01 09:00:00"},
        {**base, "customer_id": "C00001", "updated_at": "2026-01-01 09:00:00"},   # exact dup
        {**base, "customer_id": "c00001", "updated_at": "2026-02-01 10:00:00", "city": "Giza"},
    ]).astype("string")
    out = transform_customers(raw)
    assert len(out) == 1
    rec = out.iloc[0]
    assert (rec.customer_id, rec.first_name, rec.email, rec.city, rec.country) == \
           ("C00001", "Ahmed", "a@x.com", "Giza", "Egypt")
    assert len(rec.row_hash) == 32


def test_products_imputes_missing_price_and_joins_site():
    api = pd.DataFrame([
        {"id": "1", "title": " MOUSE ", "category": "electronics", "brand": None, "price": "$10"},
        {"id": "2", "title": "Keyboard", "category": "Electronics", "brand": "Nova", "price": "30"},
        {"id": "3", "title": "Cable", "category": "ELECTRONICS", "brand": "Nova", "price": None},
        {"id": "2", "title": "Keyboard", "category": "Electronics", "brand": "Nova", "price": "30"},
    ]).astype("string")
    site = pd.DataFrame([{"product_id": "1", "rating_text": "4.5 out of 5",
                          "reviews_text": "(12 reviews)", "stock_text": "Only 2 left"}]).astype("string")
    out = transform_products(api, site).set_index("product_id")
    assert len(out) == 3
    assert out.loc[1, "product_name"] == "Mouse" and out.loc[1, "brand"] == "Unknown"
    assert out.loc[3, "price_imputed"] and out.loc[3, "list_price"] == 20.0   # category median
    assert out.loc[1, "rating"] == 4.5 and out.loc[1, "stock_status"] == "low_stock"
    assert out.loc[2, "stock_status"] == "unknown"


def test_latest_payment_prefers_success():
    pays = pd.DataFrame({
        "order_id": ["O1", "O1", "O2"],
        "payment_method": ["PayPal", "PayPal", "Wallet"],
        "payment_status": ["success", "failed", "failed"],
        "amount": [10.0, 10.0, 5.0],
        "processed_at": pd.to_datetime(["2026-01-01 10:00", "2026-01-01 11:00", "2026-01-02 09:00"]),
    })
    out = latest_payment_per_order(pays).set_index("order_id")
    assert out.loc["O1", "payment_status"] == "success"
    assert out.loc["O2", "payment_status"] == "failed"


def test_sales_measures_dedup_and_joins():
    raw = pd.DataFrame([
        raw_orders(),
        raw_orders(),                                  # duplicate line
        raw_orders(line_number="2", order_status="SHIPPED", shipping_city="alexandria"),
    ]).astype("string")
    customers = pd.DataFrame({"customer_id": ["C00001"], "city": ["Cairo"]})
    payments = pd.DataFrame({"order_id": ["ORD-1"], "payment_method": ["PayPal"],
                             "payment_status": ["success"], "amount": [36.0],
                             "processed_at": pd.to_datetime(["2026-01-05"])})
    out = transform_sales(raw, customers, payments).set_index("line_number")
    assert len(out) == 2
    line = out.loc[1]
    assert (line.gross_amount, line.discount_amount, line.net_amount) == (20.0, 2.0, 18.0)
    assert line.order_status == "delivered" and line.shipping_city == "Cairo"   # filled from customer
    assert line.date_key == 20260105 and line.payment_method == "PayPal"
    assert out.loc[2, "shipping_city"] == "Alexandria"
