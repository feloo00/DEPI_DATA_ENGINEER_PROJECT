"""Permitted web scraping: Brazilian federative units (states) from English Wikipedia.

* robots.txt is checked before fetching (Wikipedia allows /wiki/ pages for crawlers).
* One page request per run, with a descriptive User-Agent, as Wikipedia's bot policy asks.
* Content is CC BY-SA 4.0 - attribution in the README.

The table gives state name, code, capital, area, population and HDI. It enriches the customer
geography (revenue per capita, region analysis). Region is a fixed geographic attribute and is
mapped from the state code.
"""
from __future__ import annotations

from io import StringIO
from urllib import robotparser
from urllib.parse import urljoin, urlparse

import pandas as pd
from bs4 import BeautifulSoup

from etl.config import Settings
from etl.logger import get_logger
from etl.sources.http import http_session

log = get_logger("wikipedia")

REGION_BY_STATE = {
    **dict.fromkeys(["AC", "AP", "AM", "PA", "RO", "RR", "TO"], "North"),
    **dict.fromkeys(["AL", "BA", "CE", "MA", "PB", "PE", "PI", "RN", "SE"], "Northeast"),
    **dict.fromkeys(["DF", "GO", "MT", "MS"], "Central-West"),
    **dict.fromkeys(["ES", "MG", "RJ", "SP"], "Southeast"),
    **dict.fromkeys(["PR", "RS", "SC"], "South"),
}


class ScrapingNotAllowed(Exception):
    pass


def scraping_allowed(settings: Settings, session) -> bool:
    parts = urlparse(settings.states_url)
    robots_url = f"{parts.scheme}://{parts.netloc}/robots.txt"
    resp = session.get(robots_url, timeout=settings.http_timeout)
    rp = robotparser.RobotFileParser()
    rp.parse(resp.text.splitlines() if resp.ok else [])
    return rp.can_fetch(settings.user_agent, settings.states_url)


def _find_col(columns: list[str], *needles: str) -> str:
    for col in columns:
        if all(n.lower() in col.lower() for n in needles):
            return col
    raise KeyError(f"no column containing {needles} in {columns}")


def parse_states_table(html: str, source_url: str = "") -> pd.DataFrame:
    """Locate the table with a 'Code' and 'Capital' header and return one row per state (text)."""
    soup = BeautifulSoup(html, "html.parser")
    for table in soup.select("table.wikitable"):
        headers = " ".join(th.get_text(" ", strip=True) for th in table.select("tr th"))
        if "Code" in headers and "Capital" in headers and "Population" in headers:
            break
    else:
        raise ValueError("states table not found on page - did the page layout change?")

    df = pd.read_html(StringIO(str(table)))[0]
    # flatten 2-level headers such as ('Area[20]', 'km2'), drop footnote markers
    df.columns = [" ".join(dict.fromkeys(str(p) for p in (c if isinstance(c, tuple) else (c,))))
                  for c in df.columns]
    cols = list(df.columns)
    out = pd.DataFrame({
        "state_name": df[_find_col(cols, "name")],
        "state_code": df[_find_col(cols, "Code")],
        "capital": df[_find_col(cols, "Capital")],
        "area_km2": df[_find_col(cols, "Area", "km2")],
        "population": df[_find_col(cols, "Population")],
        "hdi": df[_find_col(cols, "HDI")],
    }).astype("string")
    out["source_url"] = source_url
    return out


def scrape_states(settings: Settings) -> pd.DataFrame:
    session = http_session(settings)
    if not scraping_allowed(settings, session):
        raise ScrapingNotAllowed(f"robots.txt disallows {settings.states_url}")
    resp = session.get(settings.states_url, timeout=settings.http_timeout)
    resp.raise_for_status()
    states = parse_states_table(resp.text, urljoin(settings.states_url, ""))
    log.info("Scraped %d federative units from %s", len(states), settings.states_url)
    return states
