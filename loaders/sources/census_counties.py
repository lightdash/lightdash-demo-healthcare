"""US counties and the ZIP code areas inside them, from the Census Bureau's geography reference files.

Three tables:

- `census_counties`: one row per county or county equivalent, from the 2020 national county list
  (`national_county2020.txt`), plus the counties in the 2024 Gazetteer that the 2020 list does not have. Those
  are Connecticut's nine planning regions, which replaced its eight counties as county equivalents in 2022; some
  publishers (SAIPE, SAHIE and CDC PLACES from their 2022 data on) report Connecticut by planning region, others still
  by county, so both sets are kept and `boundary_vintage` says which is which.
  Raw columns: `fips, state, state_fips, county_fips, county_name, boundary_vintage`.
- `census_zcta_counties`: the 2020 ZIP Code Tabulation Area to county relationship file, one row per pair of a
  ZIP code area and a county it overlaps, with the land area they share in square metres. The models use it to place
  a hospital or a clinician whose county is not named, by the county holding most of its ZIP code's land.
  Raw columns: `zcta, fips, land_area_shared_m2`.
- `census_ct_towns`: Connecticut's 169 towns and the planning region each lies in, from the 2024 county subdivision
  Gazetteer (a town's FIPS code starts with its region's). Hospitals list a town, so this places a Connecticut
  hospital in its planning region; the ZIP code file above still uses the old counties.
  Raw columns: `town, fips`.

Edition: the two files' Last-Modified dates. They change only when the Census Bureau reissues them.

Guards: exactly 169 Connecticut towns, at least 3,140 counties in the 2020 list (there are 3,143 in the states and DC, plus territories), every
FIPS code five digits and each once, and at least 40,000 ZIP code to county pairs.

Licence: US government work, in the public domain. Source: U.S. Census Bureau.
"""

from __future__ import annotations

import csv
import io
import re
import zipfile
from pathlib import Path

import requests

from loaders.bq import Schema, replace_table
from loaders.checks import check_unique
from loaders.sources import http

COUNTIES_URL = "https://www2.census.gov/geo/docs/reference/codes2020/national_county2020.txt"
GAZETTEER_URL = "https://www2.census.gov/geo/docs/maps-data/data/gazetteer/2024_Gazetteer/2024_Gaz_counties_national.zip"
ZCTA_URL = "https://www2.census.gov/geo/docs/maps-data/data/rel2020/zcta520/tab20_zcta520_county20_natl.txt"
TOWNS_URL = "https://www2.census.gov/geo/docs/maps-data/data/gazetteer/2024_Gazetteer/2024_Gaz_cousubs_national.zip"
COUNTIES, ZCTAS, TOWNS = "census_counties", "census_zcta_counties", "census_ct_towns"
COUNTY_SCHEMA: Schema = [("fips", "STRING"), ("state", "STRING"), ("state_fips", "STRING"), ("county_fips", "STRING"),
                         ("county_name", "STRING"), ("boundary_vintage", "STRING")]
ZCTA_SCHEMA: Schema = [("zcta", "STRING"), ("fips", "STRING"), ("land_area_shared_m2", "INT64")]
TOWN_SCHEMA: Schema = [("town", "STRING"), ("fips", "STRING")]
CT_TOWNS = 169
MINIMUM_COUNTIES = 3140
MINIMUM_PAIRS = 40000
FIPS = re.compile(r"\d{5}")


def parse_counties(text: str) -> list[list[str]]:
    """Rows from the pipe-separated 2020 county list."""
    reader = csv.DictReader(io.StringIO(text), delimiter="|")
    out = []
    for row in reader:
        fips = row["STATEFP"] + row["COUNTYFP"]
        if not FIPS.fullmatch(fips):
            raise ValueError(f"{row['COUNTYNAME']}: {fips!r} is not a five-digit FIPS code")
        out.append([fips, row["STATE"], row["STATEFP"], row["COUNTYFP"], row["COUNTYNAME"].strip(), "2020"])
    return out


def parse_gazetteer(text: str, known: set[str]) -> list[list[str]]:
    """Counties in the 2024 Gazetteer that are not in `known` (Connecticut's planning regions)."""
    reader = csv.DictReader(io.StringIO(text), delimiter="\t")
    reader.fieldnames = [name.strip() for name in reader.fieldnames or []]
    out = []
    for row in reader:
        fips = row["GEOID"].strip()
        if fips in known:
            continue
        if not FIPS.fullmatch(fips):
            raise ValueError(f"{row['NAME']}: {fips!r} is not a five-digit FIPS code")
        out.append([fips, row["USPS"].strip(), fips[:2], fips[2:], row["NAME"].strip(), "2024"])
    return out


def parse_zctas(text: str) -> list[list]:
    """ZIP code area to county pairs. Rows with no ZIP code area are the parts of counties outside any ZIP code."""
    reader = csv.DictReader(io.StringIO(text.lstrip("﻿")), delimiter="|")
    out = []
    for row in reader:
        zcta = row["GEOID_ZCTA5_20"]
        if not zcta:
            continue
        out.append([zcta, row["GEOID_COUNTY_20"], int(row["AREALAND_PART"] or 0)])
    return out


def parse_ct_towns(text: str) -> list[list[str]]:
    """Connecticut towns and their planning region's FIPS code: `Andover town` in `0911001080` is in region 09110."""
    reader = csv.DictReader(io.StringIO(text), delimiter="\t")
    reader.fieldnames = [name.strip() for name in reader.fieldnames or []]
    out = []
    for row in reader:
        if row["USPS"].strip() != "CT":
            continue
        name = re.sub(r" town$", "", row["NAME"].strip())
        if name.startswith("County subdivisions not defined"):
            continue
        out.append([name, row["GEOID"].strip()[:5]])
    return out


def _get(url: str) -> requests.Response:
    response = requests.get(url, headers=http.BROWSER_HEADERS, timeout=http.TIMEOUT)
    response.raise_for_status()
    return response


def edition() -> str:
    stamps = []
    for url in (COUNTIES_URL, GAZETTEER_URL, ZCTA_URL, TOWNS_URL):
        response = requests.head(url, headers=http.BROWSER_HEADERS, timeout=http.TIMEOUT, allow_redirects=True)
        response.raise_for_status()
        stamps.append(response.headers.get("Last-Modified", "unknown"))
    return " | ".join(stamps)


def _write(rows: list[list], target: Path) -> Path:
    with target.open("w", newline="", encoding="utf-8") as handle:
        csv.writer(handle, lineterminator="\n").writerows(rows)
    return target


def load(client, workdir: Path) -> dict[str, int]:
    workdir = Path(workdir)
    counties = parse_counties(_get(COUNTIES_URL).content.decode("utf-8-sig"))
    if len(counties) < MINIMUM_COUNTIES:
        raise ValueError(f"only {len(counties)} counties, expected at least {MINIMUM_COUNTIES}")
    with zipfile.ZipFile(io.BytesIO(_get(GAZETTEER_URL).content)) as archive:
        name = next(n for n in archive.namelist() if n.endswith(".txt"))
        gazetteer = archive.read(name).decode("utf-8-sig")
    counties += parse_gazetteer(gazetteer, {row[0] for row in counties})
    check_unique(counties, key=(0,), label="county FIPS")
    pairs = parse_zctas(_get(ZCTA_URL).content.decode("utf-8-sig"))
    if len(pairs) < MINIMUM_PAIRS:
        raise ValueError(f"only {len(pairs)} ZIP code to county pairs, expected at least {MINIMUM_PAIRS}")
    check_unique(pairs, key=(0, 1), label="ZIP code area, county")
    with zipfile.ZipFile(io.BytesIO(_get(TOWNS_URL).content)) as archive:
        name = next(n for n in archive.namelist() if n.endswith(".txt"))
        towns = parse_ct_towns(archive.read(name).decode("utf-8-sig"))
    if len(towns) != CT_TOWNS:
        raise ValueError(f"{len(towns)} Connecticut towns, expected {CT_TOWNS}")
    check_unique(towns, key=(0,), label="Connecticut town")
    return {
        COUNTIES: replace_table(client, COUNTIES, _write(counties, workdir / f"{COUNTIES}.csv"), COUNTY_SCHEMA),
        ZCTAS: replace_table(client, ZCTAS, _write(pairs, workdir / f"{ZCTAS}.csv"), ZCTA_SCHEMA),
        TOWNS: replace_table(client, TOWNS, _write(towns, workdir / f"{TOWNS}.csv"), TOWN_SCHEMA),
    }
