"""Poverty and median household income in every US county, each year from 2014, from the Census Bureau's Small Area
Income and Poverty Estimates (SAIPE).

The Census Bureau's API now asks for a key, so this loader reads the keyless yearly text files instead
(`www2.census.gov/programs-surveys/saipe/datasets/<year>/<year>-state-and-county/est<yy>all.txt`). Each is fixed
width, one row per county plus a row per state (county code 000) and the United States (state code 00).

Raw columns: `year, state_fips, county_fips, fips, area_name, state, people_in_poverty, poverty_pct,
children_in_poverty, child_poverty_pct, median_household_income`. Estimates are for the calendar year; a year is
published about a year after it ends.

Edition: the newest year with a file.

Guards: every line the published width, every number a plain number, at least 3,100 counties in each year, every
year from `FIRST_YEAR` to the newest present, and no area twice in a year.

Licence: public domain (US government work). Source: U.S. Census Bureau, Small Area Income and Poverty Estimates.
"""

from __future__ import annotations

import csv
from datetime import date
from pathlib import Path

import requests

from loaders.bq import Schema, replace_table
from loaders.checks import check_periods, check_unique, number
from loaders.sources import http

URL = "https://www2.census.gov/programs-surveys/saipe/datasets/{year}/{year}-state-and-county/est{yy}all.txt"
TABLE = "census_saipe"
SCHEMA: Schema = [
    ("year", "INT64"), ("state_fips", "STRING"), ("county_fips", "STRING"), ("fips", "STRING"), ("area_name", "STRING"),
    ("state", "STRING"), ("people_in_poverty", "INT64"), ("poverty_pct", "FLOAT64"), ("children_in_poverty", "INT64"),
    ("child_poverty_pct", "FLOAT64"), ("median_household_income", "INT64"),
]
FIRST_YEAR = 2014
WIDTH = 264
MINIMUM_COUNTIES = 3100
# raw column: (start, end) in the published layout, counting from 0
FIELDS = {"people_in_poverty": (7, 15), "poverty_pct": (34, 38), "children_in_poverty": (49, 57),
          "child_poverty_pct": (76, 80), "median_household_income": (133, 139)}


def parse(text: str, year: int) -> list[list]:
    out = []
    for line in text.splitlines():
        if not line.strip():
            continue
        if len(line) != WIDTH:
            raise ValueError(f"{year}: a line is {len(line)} characters wide, expected {WIDTH}: {line[:40]!r}")
        state_fips, county_fips = line[0:2], line[3:6].strip().zfill(3)
        row = [year, state_fips, county_fips, state_fips + county_fips, line[193:238].strip(), line[239:241].strip()]
        for name, (start, end) in FIELDS.items():
            cell = line[start:end].strip()
            row.append(number("" if cell == "." else cell, where=f"{year} {state_fips}{county_fips} {name}"))
        out.append(row)
    counties = sum(1 for row in out if row[2] != "000")
    if counties < MINIMUM_COUNTIES:
        raise ValueError(f"{year}: only {counties} counties, expected at least {MINIMUM_COUNTIES}")
    return out


def _fetch(year: int) -> str | None:
    response = requests.get(URL.format(year=year, yy=f"{year % 100:02d}"), headers=http.BROWSER_HEADERS, timeout=http.TIMEOUT)
    if response.status_code == 404:
        return None
    response.raise_for_status()
    return response.content.decode("latin-1")


def newest_year(today: date | None = None) -> int:
    year = (today or date.today()).year
    for candidate in range(year, year - 4, -1):
        response = requests.head(URL.format(year=candidate, yy=f"{candidate % 100:02d}"), headers=http.BROWSER_HEADERS,
                                 timeout=http.TIMEOUT, allow_redirects=True)
        if response.status_code == 200:
            return candidate
    raise ValueError(f"no SAIPE county file for {year - 3} to {year}")


def edition() -> str:
    return str(newest_year())


def load(client, workdir: Path) -> dict[str, int]:
    workdir = Path(workdir)
    last = newest_year()
    rows = []
    for year in range(FIRST_YEAR, last + 1):
        text = _fetch(year)
        if text is None:
            raise ValueError(f"no SAIPE file for {year}")
        rows += parse(text, year)
    check_unique(rows, key=(0, 3), label="year, area")
    check_periods(sorted({row[0] for row in rows}), noun="year", show=str, first=FIRST_YEAR)
    target = workdir / f"{TABLE}.csv"
    with target.open("w", newline="", encoding="utf-8") as handle:
        csv.writer(handle, lineterminator="\n").writerows(rows)
    return {TABLE: replace_table(client, TABLE, target, SCHEMA)}
