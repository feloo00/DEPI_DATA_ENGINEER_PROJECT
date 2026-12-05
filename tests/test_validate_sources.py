import pandas as pd
import pytest

from etl.config import Settings
from etl.sources.wikipedia import parse_states_table
from etl.validate import (
    DatasetReport,
    DataValidationError,
    SchemaValidationError,
    apply_rules,
    build_rules,
    check_schema,
    enforce_thresholds,
)

O1, C1, P1, S1 = "a" * 32, "b" * 32, "c" * 32, "d" * 32


def test_schema_drift_is_detected():
    with pytest.raises(SchemaValidationError):
        check_schema("raw_orders", pd.DataFrame([{"order_id": O1}]))


def test_order_item_rules():
    base = {"order_id": O1, "order_item_id": "1", "product_id": P1, "seller_id": S1,
            "price": "10.0", "freight_value": "1.5"}
    rows = pd.DataFrame([
        base,
        {**base, "order_item_id": "2", "price": "0"},
        {**base, "order_item_id": "3", "product_id": "e" * 32},
        {**base, "order_item_id": "4", "order_id": "f" * 32},
        {**base, "order_item_id": "x"},
    ]).astype("string")
    rules = build_rules({"order_ids": {O1}, "customer_ids": {C1}, "product_ids": {P1},
                         "seller_ids": {S1}})["raw_order_items"]
    valid, rejected, report = apply_rules("raw_order_items", rows, rules)
    assert len(valid) == 1 and report.rejected == 4
    assert set(rejected["reject_reasons"]) == {"price_invalid", "product_unknown", "order_unknown",
                                               "item_id_invalid"}


def test_expected_filter_not_counted_as_error():
    rows = pd.DataFrame([{"state_name": "Acre", "state_code": "AC", "capital": "x", "area_km2": "1",
                          "population": "10", "hdi": "0.7"},
                         {"state_name": "Brazil", "state_code": "BRA", "capital": "x", "area_km2": "1",
                          "population": "10", "hdi": "0.7"}]).astype("string")
    rules = build_rules({k: set() for k in ("order_ids", "customer_ids", "product_ids", "seller_ids")})
    valid, rejected, report = apply_rules("raw_states", rows, rules["raw_states"])
    assert len(valid) == 1 and len(rejected) == 1 and report.rejected == 0


def test_amazon_review_must_reference_valid_product():
    rows = pd.DataFrame([{"parent_asin": "b0good", "user_id": "u1", "rating": "5.0", "timestamp": "1600000000000"},
                         {"parent_asin": "B0GONE", "user_id": "u2", "rating": "4.0",
                          "timestamp": "1600000000000"}]).astype("string")
    rules = build_rules({"amazon_asins": {"B0GOOD"}})["raw_amazon_reviews"]
    valid, rejected, _ = apply_rules("raw_amazon_reviews", rows, rules)
    assert list(valid["user_id"]) == ["u1"] and list(rejected["reject_reasons"]) == ["product_unknown"]


def test_reject_threshold():
    settings = Settings(max_reject_ratio=0.05)
    enforce_thresholds([DatasetReport("raw_orders", 100, 97, 3, {})], settings)
    with pytest.raises(DataValidationError):
        enforce_thresholds([DatasetReport("raw_orders", 100, 90, 10, {})], settings)


def test_wikipedia_table_parser_handles_two_level_headers():
    html = """<table class="wikitable"><tr><th rowspan=2>Flag and name</th><th rowspan=2>Code</th>
      <th rowspan=2>Capital</th><th colspan=2>Area[20]</th><th rowspan=2>Population (2026)[21]</th>
      <th rowspan=2>HDI (2024)[23]</th></tr><tr><th>km2</th><th>sq mi</th></tr>
      <tr><td>Acre</td><td>AC</td><td>Rio Branco</td><td>164123</td><td>63368</td><td>887794</td><td>0.754</td></tr>
      </table>"""
    out = parse_states_table(html, "u")
    rec = out.iloc[0]
    assert (rec.state_name, rec.state_code, rec.area_km2, rec.population, rec.hdi) == \
        ("Acre", "AC", "164123", "887794", "0.754")
