import pandas as pd

from etl import cleaning as c


def s(*values):
    return pd.Series(list(values), dtype="string")


def test_parse_dates_handles_mixed_formats():
    out = c.parse_dates(s("2026-01-05", "2026/01/05", "05-Jan-2026", "Jan 05 2026", "garbage", None))
    assert list(out[:4].dt.strftime("%Y-%m-%d")) == ["2026-01-05"] * 4
    assert out[4:].isna().all()


def test_parse_money_strips_symbols():
    out = c.parse_money(s("$12.50", "12.5", " 1,200.00 ", "abc", None))
    assert out.tolist()[:3] == [12.5, 12.5, 1200.0]
    assert out[3:].isna().all()


def test_parse_percent_defaults_to_zero():
    assert c.parse_percent(s("15%", "10", "", None)).tolist() == [0.15, 0.10, 0.0, 0.0]


def test_parse_int_rejects_fractions_and_text():
    out = c.parse_int(s("3", "2.0", "2.5", "x"))
    assert out[:2].tolist() == [3, 2]
    assert out[2:].isna().all()


def test_normalize_email_lowercases_and_nulls_invalid():
    out = c.normalize_email(s(" John.Doe@Example.COM ", "not-an-email", ""))
    assert out[0] == "john.doe@example.com"
    assert out[1:].isna().all()


def test_normalize_phone_to_e164():
    out = c.normalize_phone(s("01012345678", "+201012345678", "00201012345678", "(01) 012-345678", "12"))
    assert out[:4].tolist() == ["+201012345678"] * 4
    assert pd.isna(out[4])


def test_country_mapping():
    out = c.map_values(s("EG", " egypt ", "KSA", "UAE", "Narnia"), c.COUNTRY_MAP)
    assert out[:4].tolist() == ["Egypt", "Egypt", "Saudi Arabia", "United Arab Emirates"]
    assert pd.isna(out[4])


def test_stock_status_parsing():
    out = c.stock_status(s("In stock", "Out of stock", "Only 3 left", None))
    assert out["stock_status"].tolist() == ["in_stock", "out_of_stock", "low_stock", "unknown"]
    assert out["low_stock_units"][2] == 3


def test_fix_shouting_keeps_intended_casing():
    out = c.fix_shouting(s("  WIRELESS EARBUDS ", "Webcam HD", "USB-C Charger"))
    assert out.tolist() == ["Wireless Earbuds", "Webcam HD", "USB-C Charger"]
