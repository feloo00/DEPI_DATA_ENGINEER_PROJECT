"""Vectorised parsing / standardisation helpers shared by the validate and transform stages."""
from __future__ import annotations

import re

import pandas as pd

DATE_FORMATS = ["%Y-%m-%d", "%Y/%m/%d", "%d-%b-%Y", "%b %d %Y", "%Y-%m-%d %H:%M:%S", "%d/%m/%Y"]
EMAIL_RE = r"^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}$"

COUNTRY_MAP = {
    "egypt": "Egypt", "eg": "Egypt", "egy": "Egypt",
    "saudi arabia": "Saudi Arabia", "ksa": "Saudi Arabia", "sa": "Saudi Arabia",
    "uae": "United Arab Emirates", "united arab emirates": "United Arab Emirates",
    "ae": "United Arab Emirates",
    "usa": "United States", "us": "United States", "united states": "United States",
    "uk": "United Kingdom", "gb": "United Kingdom", "united kingdom": "United Kingdom",
}
PAYMENT_METHOD_MAP = {
    "credit_card": "Credit Card", "credit card": "Credit Card", "debit_card": "Debit Card",
    "paypal": "PayPal", "cash_on_delivery": "Cash on Delivery", "cod": "Cash on Delivery",
    "wallet": "Wallet",
}
ORDER_STATUS_MAP = {
    "delivered": "delivered", "shipped": "shipped", "processing": "processing",
    "cancelled": "cancelled", "canceled": "cancelled", "returned": "returned",
}


def clean_text(s: pd.Series) -> pd.Series:
    """Trim and collapse whitespace; empty strings become missing."""
    out = s.astype("string").str.strip().str.replace(r"\s+", " ", regex=True)
    return out.mask(out == "", pd.NA)


def parse_dates(s: pd.Series) -> pd.Series:
    """Parse a column that mixes several date formats. Unparseable -> NaT."""
    s = clean_text(s)
    result = pd.Series(pd.NaT, index=s.index, dtype="datetime64[ns]")
    for fmt in DATE_FORMATS:
        missing = result.isna() & s.notna()
        if not missing.any():
            break
        parsed = pd.to_datetime(s[missing], format=fmt, errors="coerce")
        result.loc[missing] = parsed
    return result


def parse_timestamps_utc(s: pd.Series) -> pd.Series:
    out = pd.to_datetime(clean_text(s), errors="coerce", utc=True, format="ISO8601")
    return out.dt.tz_convert(None)


def parse_money(s: pd.Series) -> pd.Series:
    """'$12.50', '12.5', ' 1,200.00 ' -> float; garbage -> NaN."""
    cleaned = clean_text(s).str.replace(r"[$,\s]|USD", "", regex=True)
    return pd.to_numeric(cleaned, errors="coerce").astype("Float64")


def parse_percent(s: pd.Series, default: float = 0.0) -> pd.Series:
    """'15%', '15', '' -> 0.15, 0.15, default."""
    cleaned = clean_text(s).str.rstrip("%")
    return (pd.to_numeric(cleaned, errors="coerce") / 100).fillna(default).astype("Float64")


def parse_int(s: pd.Series) -> pd.Series:
    num = pd.to_numeric(clean_text(s), errors="coerce")
    whole = num.notna() & (num % 1 == 0)
    return num.where(whole).astype("Int64")


def normalize_email(s: pd.Series) -> pd.Series:
    e = clean_text(s).str.lower()
    return e.where(e.str.match(EMAIL_RE, na=False), pd.NA)


def normalize_phone(s: pd.Series) -> pd.Series:
    """Keep digits; normalise Egyptian mobiles to E.164 (+201XXXXXXXXX)."""
    digits = clean_text(s).str.replace(r"\D", "", regex=True)
    digits = digits.str.replace(r"^00", "", regex=True)
    digits = digits.where(~digits.str.match(r"^01\d{9}$", na=False), "2" + digits)
    out = "+" + digits
    valid = digits.str.len().between(10, 15).fillna(False).astype(bool)
    return out.where(valid, pd.NA)


def map_values(s: pd.Series, mapping: dict[str, str]) -> pd.Series:
    key = clean_text(s).str.lower()
    return key.map(lambda v: mapping.get(v, pd.NA) if isinstance(v, str) else pd.NA).astype("string")


def title_case(s: pd.Series) -> pd.Series:
    return clean_text(s).str.title()


def fix_shouting(s: pd.Series) -> pd.Series:
    """Title-case only ALL-CAPS values, keeping intended casing like 'Webcam HD' or 'USB-C'."""
    t = clean_text(s)
    shouting = (t == t.str.upper()) & t.str.contains("[A-Z]", na=False)
    return t.mask(shouting.fillna(False).astype(bool), t.str.title())


def parse_first_number(s: pd.Series) -> pd.Series:
    """'4.3 out of 5' -> 4.3 ; '(120 reviews)' -> 120"""
    return pd.to_numeric(clean_text(s).str.extract(r"(\d+(?:\.\d+)?)", expand=False),
                         errors="coerce")


def stock_status(s: pd.Series) -> pd.DataFrame:
    """'In stock' / 'Out of stock' / 'Only 3 left' -> (status, approx_quantity)."""
    t = clean_text(s).str.lower()
    status = pd.Series("unknown", index=s.index, dtype="string")
    status = status.mask(t.str.contains("out of stock", na=False), "out_of_stock")
    status = status.mask(t.str.contains(r"only \d+ left", na=False), "low_stock")
    status = status.mask(t.str.fullmatch("in stock", na=False), "in_stock")
    qty = pd.to_numeric(t.str.extract(r"only (\d+) left", expand=False), errors="coerce").astype("Int64")
    return pd.DataFrame({"stock_status": status, "low_stock_units": qty})


def is_blank(s: pd.Series) -> pd.Series:
    return clean_text(s).isna()


_SLUG = re.compile(r"[^a-z0-9]+")


def slug(value: str) -> str:
    return _SLUG.sub("_", value.lower()).strip("_")
