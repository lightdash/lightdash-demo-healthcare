"""Unemployment, median household income, education and how rural each US county is, from the USDA Economic
Research Service's county-level data sets.

ERS republishes the Bureau of Labor Statistics' Local Area Unemployment Statistics as one keyless file
("Unemployment and median household income for the United States, States, and counties"), along with the American
Community Survey's educational attainment and ERS's own Rural-Urban Continuum Codes. BLS's own site and bulk files
refuse automated downloads, and its keyless API allows 25 requests a day, too few for every county, so the ERS copy
is the route that works. The file names carry the years they cover and change with each release, so they are read
from the download page.

Two raw tables, each as published, long: one row per area and attribute.

- `ers_unemployment`: `fips, state, area_name, attribute, value`. Attributes are `Civilian_labor_force_<year>`,
  `Employed_<year>`, `Unemployed_<year>`, `Unemployment_rate_<year>` (yearly averages from 2000),
  `Median_Household_Income_<year>`, `Rural_Urban_Continuum_Code_<year>`, `Metro_<year>` and similar.
- `ers_education`: `fips, state, area_name, attribute, value`. Attributes such as
  `Percent of adults with a bachelor's degree or higher, 2019-23`.

`fips` is padded to five digits; `00000` is the United States and `<state>000` a state.

Edition: the two file names on the download page.

Guards: both files found, the five published columns, at least 3,100 counties with an unemployment rate in the
newest year, every value a plain number, and no area and attribute twice.

Licence: public domain (US government work). Source: USDA Economic Research Service, County-level Data Sets, from
the Bureau of Labor Statistics and the Census Bureau.
"""

from __future__ import annotations

import csv
import io
import re
from pathlib import Path

import requests

from loaders.bq import Schema, replace_table
from loaders.checks import check_unique, number
from loaders.sources import http

PAGE = "https://www.ers.usda.gov/data-products/county-level-data-sets/county-level-data-sets-download-data"
BASE = "https://www.ers.usda.gov"
FILES = {
    "ers_unemployment": re.compile(r'href="(/media/\d+/unemployment-and-median-household-income-for-the-united-states-states-and-counties-[^"]+\.csv[^"]*)"'),
    "ers_education": re.compile(r'href="(/media/\d+/educational-attainment-for-adults-age-25-and-older-for-the-united-states-states-and-counties-[^"]+\.csv[^"]*)"'),
}
SCHEMA: Schema = [("fips", "STRING"), ("state", "STRING"), ("area_name", "STRING"), ("attribute", "STRING"), ("value", "FLOAT64")]
MINIMUM_COUNTIES = 3100
RATE = re.compile(r"Unemployment_rate_(\d{4})")


def links(page: str) -> dict[str, str]:
    found = {}
    for table, pattern in FILES.items():
        matches = sorted(set(pattern.findall(page)))
        if len(matches) != 1:
            raise ValueError(f"{table}: expected one link on the ERS download page, found {len(matches)}")
        found[table] = BASE + matches[0].replace("&amp;", "&")
    return found


def parse(text: str, table: str) -> list[list[str]]:
    reader = csv.reader(io.StringIO(text))
    header = [cell.strip() for cell in next(reader)]
    if len(header) != 5 or header[3] != "Attribute" or header[4] != "Value":
        raise ValueError(f"{table}: unexpected columns {header}")
    out = []
    for row in reader:
        if not any(cell.strip() for cell in row):
            continue
        fips, state, area, attribute, value = (cell.strip() for cell in row)
        fips = fips.zfill(5)
        out.append([fips, state, area, attribute, number(value.replace(",", ""), where=f"{table} {fips} {attribute}")])
    check_unique(out, key=(0, 3), label=f"{table} area, attribute")
    return out


def check_unemployment(rows: list[list[str]]) -> None:
    years = sorted({int(m.group(1)) for row in rows if (m := RATE.fullmatch(row[3]))})
    if not years:
        raise ValueError("ers_unemployment: no Unemployment_rate_<year> attributes")
    newest = f"Unemployment_rate_{years[-1]}"
    counties = sum(1 for row in rows if row[3] == newest and not row[0].endswith("000") and row[4] != "")
    if counties < MINIMUM_COUNTIES:
        raise ValueError(f"ers_unemployment: only {counties} counties with {newest}, expected at least {MINIMUM_COUNTIES}")


def _page() -> str:
    response = requests.get(PAGE, headers=http.BROWSER_HEADERS, timeout=http.TIMEOUT)
    response.raise_for_status()
    return response.text


def edition() -> str:
    return " | ".join(url.rsplit("/", 1)[-1] for url in links(_page()).values())


def load(client, workdir: Path) -> dict[str, int]:
    workdir = Path(workdir)
    loaded = {}
    for table, url in links(_page()).items():
        text = _decode(http.download(url, workdir / f"{table}.published.csv", headers=http.BROWSER_HEADERS).read_bytes())
        rows = parse(text, table)
        if table == "ers_unemployment":
            check_unemployment(rows)
        target = workdir / f"{table}.csv"
        with target.open("w", newline="", encoding="utf-8") as handle:
            csv.writer(handle, lineterminator="\n").writerows(rows)
        loaded[table] = replace_table(client, table, target, SCHEMA)
    return loaded


def _decode(data: bytes) -> str:
    """ERS writes UTF-8 with a byte order mark, but some area names have come through as Windows-1252."""
    try:
        return data.decode("utf-8-sig")
    except UnicodeDecodeError:
        return data.decode("cp1252")
