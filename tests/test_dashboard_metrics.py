import pandas as pd
import pytest

from dashboard import metrics as m


@pytest.fixture
def sales():
    rows = [
        # order A: 2 items, delivered on time, credit card
        ("A", "2018-01", "c1", "SP", "Southeast", "Toys", "s1", 100.0, 5.0, 4, False, True, "Credit Card", 1, True),
        ("A", "2018-01", "c1", "SP", "Southeast", "Toys", "s1", 50.0, 5.0, 4, False, True, "Credit Card", 1, True),
        # order B: same customer again (repeat), late
        ("B", "2018-02", "c1", "SP", "Southeast", "Books", "s2", 30.0, 25.0, 2, True, True, "Boleto", 1, True),
        # order C: canceled -> not revenue
        ("C", "2018-02", "c2", "AM", "North", "Toys", "s1", 999.0, None, None, None, False, "Boleto", 1, False),
        # order D: other customer, north
        ("D", "2018-02", "c3", "AM", "North", "Books", "s2", 20.0, 40.0, 1, True, True, "Credit Card", 3, True),
    ]
    cols = ["order_id", "year_month", "customer_unique_id", "customer_state", "customer_region", "category",
            "seller_id", "price", "delivery_days", "review_score", "is_late", "is_delivered", "payment_type",
            "payment_installments", "is_revenue"]
    df = pd.DataFrame(rows, columns=cols)
    df["is_late"] = df["is_late"].astype("boolean")
    df["seller_state"] = "SP"
    df["day_name"] = "Monday"
    return df


def test_kpis_use_revenue_orders_and_distinct_orders(sales):
    k = m.kpis(sales)
    assert k.revenue == 200.0          # canceled order C excluded
    assert k.orders == 3 and k.items == 4 and k.customers == 2
    assert k.aov == pytest.approx(200 / 3)
    assert k.avg_review == pytest.approx((4 + 2 + 1) / 3)   # per order, not per item
    assert k.late_pct == pytest.approx(200 / 3)


def test_filters_and_previous_window(sales):
    assert len(m.filter_sales(sales, "2018-02", "2018-02", regions=["North"])) == 2
    assert len(m.filter_sales(sales, "2018-01", "2018-02", categories=["Books"])) == 2
    months = ["2017-11", "2017-12", "2018-01", "2018-02"]
    assert m.previous_window(months, "2018-01", "2018-02") == ("2017-11", "2017-12")
    assert m.previous_window(months, "2017-12", "2018-02") is None
    assert m.pct_change(110, 100) == pytest.approx(10.0) and m.pct_change(1, 0) is None


def test_breakdowns(sales):
    states = pd.DataFrame({"state_code": ["SP", "AM", "RR"], "state_name": ["Sao Paulo", "Amazonas", "Roraima"],
                           "region": ["Southeast", "North", "North"], "population": [1000, 500, 100]})
    geo = m.by_state(sales, states).set_index("state_code")
    assert geo.loc["SP", "revenue"] == 180 and geo.loc["SP", "revenue_per_1000"] == 180
    assert geo.loc["RR", "revenue"] == 0       # states without sales are kept

    assert list(m.monthly(sales)["orders"]) == [1, 2]
    assert m.repeat_rate(sales) == pytest.approx(50.0)
    pay = m.payment_mix(sales).set_index("payment_type")
    assert pay.loc["Credit Card", "orders"] == 2 and pay["share_pct"].sum() == pytest.approx(100)

    buckets = m.delivery_vs_review(sales).set_index("bucket")
    assert buckets.loc["≤ 7 days", "orders"] == 1 and buckets.loc["> 30 days", "avg_review"] == 1
    lvo = m.late_vs_on_time(sales).set_index("delivery")
    assert lvo.loc["Late", "orders"] == 2 and lvo.loc["On time", "avg_review"] == 4

    cat = m.by_category(sales).set_index("category")
    assert cat.loc["Toys", "revenue"] == 150 and cat.loc["Toys", "orders"] == 1
