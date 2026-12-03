"""Health insurance coverage in every US county, each year from 2014, from the Census Bureau's Small Area Health
Insurance Estimates (SAHIE).

The Census Bureau's API now asks for a key, so this loader reads the keyless yearly files
(`www2.census.gov/programs-surveys/sahie/datasets/time-series/estimates-acs/sahie-<year>-csv.zip`). Each holds a
long preamble describing the layout, then one row per area, age group, race, sex and income group. Counties have
estimates only for all races, both sexes and all incomes, so this loader keeps those rows for counties and states.

Raw columns: `year, state_fips, county_fips, fips, geography, age_group_id, age_group, people,
uninsured, uninsured_moe, insured, uninsured_pct, uninsured_pct_moe, insured_pct, state_name, county_name`.
`people` is the population the estimate covers (SAHIE covers people under 65, the ages Medicare does not).
`geography` is State or County. SAHIE writes `.` where it has no estimate (Kalawao County, Hawaii), loaded as blank.

Edition: the newest year with a file.

Guards: a `year,` header line, every number a plain number, at least 3,100 counties for the under-65 group in each
year, every year from `FIRST_YEAR` to the newest present, and no area and age group twice in a year.

Licence: public domain (US government work). Source: U.S. Census Bureau, Small Area Health Insurance Estimates.
"""

from __future__ import annotations

import csv
import io
import zipfile
from datetime import date
from pathlib import Path

import requests

from loaders.bq import Schema, replace_table
from loaders.checks import check_periods, check_unique, number
from loaders.sources import http

URL = "https://www2.census.gov/programs-surveys/sahie/datasets/time-series/estimates-acs/sahie-{year}-csv.zip"
TABLE = "census_sahie"
SCHEMA: Schema = [
    ("year", "INT64"), ("state_fips", "STRING"), ("county_fips", "STRING"), ("fips", "STRING"), ("geography", "STRING"),
    ("age_group_id", "STRING"), ("age_group", "STRING"), ("people", "INT64"), ("uninsured", "INT64"), ("uninsured_moe", "INT64"),
    ("insured", "INT64"), ("uninsured_pct", "FLOAT64"), ("uninsured_pct_moe", "FLOAT64"), ("insured_pct", "FLOAT64"),
    ("state_name", "STRING"), ("county_name", "STRING"),
]
FIRST_YEAR = 2014
MINIMUM_COUNTIES = 3100
GEOGRAPHY = {"40": "State", "50": "County"}
AGE_GROUPS = {"0": "Under 65", "1": "18 to 64", "2": "40 to 64", "3": "50 to 64", "4": "Under 19", "5": "21 to 64", "6": "21 to 29"}
# raw column: published column
NUMBERS = {"people": "NIPR", "uninsured": "NUI", "uninsured_moe": "nui_moe", "insured": "NIC", "uninsured_pct": "PCTUI",
           "uninsured_pct_moe": "pctui_moe", "insured_pct": "PCTIC"}


def parse(text: str, year: int) -> list[list]:
    lines = text.splitlines()
    start = next((i for i, line in enumerate(lines) if line.startswith("year,")), None)
    if start is None:
        raise ValueError(f"{year}: no 'year,' header line")
    reader = csv.DictReader(io.StringIO("\n".join(lines[start:])))
    out = []
    for row in reader:
        row = {key.strip(): (value or "").strip() for key, value in row.items() if key}
        if row.get("geocat") not in GEOGRAPHY or row["racecat"] != "0" or row["sexcat"] != "0" or row["iprcat"] != "0":
            continue
        if row["agecat"] not in AGE_GROUPS:
            raise ValueError(f"{year}: unknown age group {row['agecat']!r}")
        state_fips, county_fips = row["statefips"].zfill(2), row["countyfips"].zfill(3)
        where = f"{year} {state_fips}{county_fips} age {row['agecat']}"
        values = [number("" if row[column] == "." else row[column], where=f"{where} {name}") for name, column in NUMBERS.items()]
        out.append([int(row["year"]), state_fips, county_fips, state_fips + county_fips, GEOGRAPHY[row["geocat"]],
                    row["agecat"], AGE_GROUPS[row["agecat"]], *values, row["state_name"], row["county_name"]])
    counties = sum(1 for row in out if row[4] == "County" and row[5] == "0")
    if counties < MINIMUM_COUNTIES:
        raise ValueError(f"{year}: only {counties} counties for people under 65, expected at least {MINIMUM_COUNTIES}")
    return out


def _url(year: int) -> str:
    return URL.format(year=year)


def newest_year(today: date | None = None) -> int:
    year = (today or date.today()).year
    for candidate in range(year, year - 4, -1):
        response = requests.head(_url(candidate), headers=http.BROWSER_HEADERS, timeout=http.TIMEOUT, allow_redirects=True)
        if response.status_code == 200:
            return candidate
    raise ValueError(f"no SAHIE file for {year - 3} to {year}")


def edition() -> str:
    return str(newest_year())


def _read(year: int, workdir: Path) -> str:
    file = http.download(_url(year), workdir / f"sahie-{year}.zip", headers=http.BROWSER_HEADERS)
    with zipfile.ZipFile(file) as archive:
        name = next(n for n in archive.namelist() if n.lower().endswith(".csv"))
        return archive.read(name).decode("latin-1")


def load(client, workdir: Path) -> dict[str, int]:
    workdir = Path(workdir)
    rows = []
    for year in range(FIRST_YEAR, newest_year() + 1):
        rows += parse(_read(year, workdir), year)
    check_unique(rows, key=(0, 3, 5), label="year, area, age group")
    check_periods(sorted({row[0] for row in rows}), noun="year", show=str, first=FIRST_YEAR)
    target = workdir / f"{TABLE}.csv"
    with target.open("w", newline="", encoding="utf-8") as handle:
        csv.writer(handle, lineterminator="\n").writerows(rows)
    return {TABLE: replace_table(client, TABLE, target, SCHEMA)}
