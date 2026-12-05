"""Vectorised parsing / standardisation helpers shared by the validate and transform stages."""
from __future__ import annotations

import html
import re
import unicodedata

import pandas as pd

HEX32 = r"^[0-9a-f]{32}$"
BRAZIL_STATES = {"AC", "AL", "AP", "AM", "BA", "CE", "DF", "ES", "GO", "MA", "MT", "MS", "MG", "PA",
                 "PB", "PR", "PE", "PI", "RJ", "RN", "RS", "RO", "RR", "SC", "SP", "SE", "TO"}
ORDER_STATUSES = {"delivered", "shipped", "canceled", "unavailable", "invoiced", "processing",
                  "created", "approved"}
PAYMENT_TYPES = {"credit_card": "Credit Card", "boleto": "Boleto", "voucher": "Voucher",
                 "debit_card": "Debit Card"}


def clean_text(s: pd.Series) -> pd.Series:
    """Trim and collapse whitespace; empty strings become missing."""
    out = s.astype("string").str.strip().str.replace(r"\s+", " ", regex=True)
    return out.mask(out == "", pd.NA)


def strip_accents(s: pd.Series) -> pd.Series:
    def _strip(v):
        if not isinstance(v, str):
            return v
        return "".join(ch for ch in unicodedata.normalize("NFKD", v) if not unicodedata.combining(ch))
    return s.astype("string").map(_strip).astype("string")


def normalize_city(s: pd.Series) -> pd.Series:
    """'sao paulo', 'São Paulo ', 'SAO  PAULO' -> 'Sao Paulo'; keeps d'Oeste / Mogi-Guacu readable."""
    t = strip_accents(clean_text(s)).str.lower()
    t = t.str.replace(r"\s*-\s*", "-", regex=True)
    titled = t.str.title()
    # .title() capitalises after apostrophes ("D'Oeste") - lower the particle back: "d'Oeste"
    return titled.str.replace(r"\bD'", "d'", regex=True)


def parse_timestamp(s: pd.Series) -> pd.Series:
    return pd.to_datetime(clean_text(s), errors="coerce", format="%Y-%m-%d %H:%M:%S")


def parse_epoch_ms(s: pd.Series) -> pd.Series:
    return pd.to_datetime(pd.to_numeric(clean_text(s), errors="coerce"), unit="ms", errors="coerce")


def parse_number(s: pd.Series) -> pd.Series:
    """'12.50', '$12.50', ' 1,200.00 ' -> float; garbage -> NaN."""
    cleaned = clean_text(s).str.replace(r"[$,\s]", "", regex=True)
    return pd.to_numeric(cleaned, errors="coerce").astype("Float64")


def parse_int(s: pd.Series) -> pd.Series:
    num = pd.to_numeric(clean_text(s), errors="coerce")
    whole = num.notna() & (num % 1 == 0)
    return num.where(whole).astype("Int64")


def parse_bool(s: pd.Series) -> pd.Series:
    t = clean_text(s).str.lower()
    return t.map({"true": True, "false": False, "1": True, "0": False}).astype("boolean")


def unescape_html(s: pd.Series) -> pd.Series:
    """Amazon titles/texts contain entities and <br /> tags."""
    t = clean_text(s).map(lambda v: html.unescape(v) if isinstance(v, str) else v).astype("string")
    return clean_text(t.str.replace(r"<[^>]+>", " ", regex=True))


def is_blank(s: pd.Series) -> pd.Series:
    return clean_text(s).isna()


def matches(s: pd.Series, pattern: str) -> pd.Series:
    return clean_text(s).str.lower().str.match(pattern, na=False)


_SLUG = re.compile(r"[^a-z0-9]+")


def humanize_category(s: pd.Series) -> pd.Series:
    """'health_beauty' -> 'Health Beauty'; 'portateis_cozinha' -> 'Portateis Cozinha'."""
    return clean_text(s).str.replace("_", " ", regex=False).str.title()
