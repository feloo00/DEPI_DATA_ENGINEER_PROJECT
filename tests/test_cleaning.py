import pandas as pd

from etl import cleaning as c
from etl.db import split_batches


def s(*values):
    return pd.Series(list(values), dtype="string")


def test_normalize_city_accents_case_and_particles():
    out = c.normalize_city(s("são paulo", "SAO  PAULO ", "santa barbara d'oeste", "mogi - guacu", ""))
    assert out[:4].tolist() == ["Sao Paulo", "Sao Paulo", "Santa Barbara d'Oeste", "Mogi-Guacu"]
    assert pd.isna(out[4])


def test_parse_timestamp_and_epoch():
    ts = c.parse_timestamp(s("2017-10-02 10:56:33", "bad", None))
    assert ts[0] == pd.Timestamp("2017-10-02 10:56:33") and ts[1:].isna().all()
    ep = c.parse_epoch_ms(s("1634275259292", "x"))
    assert ep[0].strftime("%Y-%m-%d") == "2021-10-15" and pd.isna(ep[1])


def test_parse_number_and_int():
    assert c.parse_number(s("$12.50", "1,200.00", "abc")).tolist()[:2] == [12.5, 1200.0]
    out = c.parse_int(s("3", "2.0", "2.5"))
    assert out[:2].tolist() == [3, 2] and pd.isna(out[2])


def test_unescape_html_strips_tags_and_entities():
    assert c.unescape_html(s("Tom &amp; Jerry<br />great")).tolist() == ["Tom & Jerry great"]


def test_hex32_matcher():
    assert c.matches(s("06b8999e2fba1a1fbc88172c00ba8bc7", "xyz", None), c.HEX32).tolist() == [True, False, False]


def test_split_tsql_batches_on_go():
    script = "CREATE TABLE a (x INT);\nGO\n-- only a comment\nGO\nCREATE VIEW v AS SELECT 1 AS x;\ngo\n"
    assert split_batches(script) == ["CREATE TABLE a (x INT);", "CREATE VIEW v AS SELECT 1 AS x;"]
