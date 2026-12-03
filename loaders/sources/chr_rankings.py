"""County health measures that no open source loaded here covers, from County Health Rankings & Roadmaps.

County Health Rankings & Roadmaps (University of Wisconsin Population Health Institute) publishes one analytic file
each year with about 90 measures for every US county. Most of its health survey, poverty, insurance, unemployment
and education measures come from the federal sources this project loads directly (CDC PLACES, Census SAIPE and SAHIE,
USDA ERS), so those are left out here (`COVERED_ELSEWHERE`). What is kept is what those sources do not give: deaths
and life expectancy (from CDC's National Center for Health Statistics, whose county figures are only in its
interactive WONDER tool), preventable hospital stays (from CMS's Mapping Medicare Disparities tool, which has no
bulk download), primary care physicians, dentists and mental health providers per head, and social, environmental
and demographic measures.

Licence: NOT an open licence. The site's terms (https://www.countyhealthrankings.org/terms-use) grant use for
personal or non-profit purposes and say the content "may not be copied or otherwise used for commercial use ...
without CHR&R's express prior written consent". Josh Elston-Green decided on 2026-12-03 to include it in this demo
anyway. Every chart and the About the data page carry CHR&R's preferred citation: "University of Wisconsin
Population Health Institute. County Health Rankings & Roadmaps. www.countyhealthrankings.org."

The newest file is found on the rankings data documentation page (`analytic_data<year>[_v<n>].csv`). It has two
header rows: names (`Premature Death raw value`) and codes (`v001_rawvalue`).

Raw columns: `fips, state, county_name, release_year, measure_code, measure, raw_value, numerator, denominator,
ci_low, ci_high, flag`. Long: one row per area (the nation, states and counties) and kept measure with a value.

Edition: the file name.

Guards: both header rows, at least `MINIMUM_COUNTIES` counties, every measure in `REQUIRED_MEASURES` present, every
value a plain number (exponents are written out), and no area and measure twice.
"""

from __future__ import annotations

import csv
import io
import re
from decimal import Decimal, InvalidOperation
from pathlib import Path

import requests

from loaders.bq import Schema, replace_table
from loaders.checks import check_unique, number
from loaders.sources import http

PAGE = "https://www.countyhealthrankings.org/health-data/methodology-and-sources/rankings-data-documentation"
BASE = "https://www.countyhealthrankings.org"
LINK = re.compile(r'href="(/sites/default/files/media/document/analytic_data(\d{4})(?:_v(\d+))?\.csv)"')
TABLE = "chr_rankings"
SCHEMA: Schema = [
    ("fips", "STRING"), ("state", "STRING"), ("county_name", "STRING"), ("release_year", "INT64"), ("measure_code", "STRING"),
    ("measure", "STRING"), ("raw_value", "FLOAT64"), ("numerator", "FLOAT64"), ("denominator", "FLOAT64"),
    ("ci_low", "FLOAT64"), ("ci_high", "FLOAT64"), ("flag", "STRING"),
]
# Measures the federal sources loaded here already cover.
COVERED_ELSEWHERE = {
    "Adult Obesity", "Adult Smoking", "Diabetes Prevalence", "Physical Inactivity", "Poor or Fair Health",
    "Poor Mental Health Days", "Poor Physical Health Days", "Frequent Mental Distress", "Frequent Physical Distress",
    "Excessive Drinking", "Insufficient Sleep", "Feelings of Loneliness", "Lack of Social and Emotional Support",
    "Food Insecurity", "Mammography Screening", "Uninsured", "Uninsured Adults", "Uninsured Children",
    "Children in Poverty", "Median Household Income", "Unemployment", "Some College", "High School Completion",
    "% Disability: Functional Limitations",
}
REQUIRED_MEASURES = {"Premature Death", "Life Expectancy", "Preventable Hospital Stays", "Primary Care Physicians",
                     "Dentists", "Mental Health Providers"}
MINIMUM_COUNTIES = 3000
RAW = re.compile(r"(v\d{3})_rawvalue")


def _number(text: str, where: str) -> str:
    """CHR&R writes some small values in exponent form (`2.3282051E-6`); turn those into plain decimals first."""
    text = text.strip()
    if text and any(c in text for c in "eE"):
        try:
            text = format(Decimal(text), "f")
        except InvalidOperation:
            pass
    return number(text, where=where)


def newest(page: str) -> str:
    found = [(int(year), int(version or 0), path) for path, year, version in LINK.findall(page)]
    if not found:
        raise ValueError("no analytic_data<year>.csv link on the County Health Rankings documentation page")
    return BASE + max(found)[2]


def parse(text: str) -> list[list[str]]:
    reader = csv.reader(io.StringIO(text))
    names, codes = next(reader), next(reader)
    if codes[:6] != ["statecode", "countycode", "fipscode", "state", "county", "year"]:
        raise ValueError(f"unexpected leading codes {codes[:6]}")
    position = {code: i for i, code in enumerate(codes)}
    measures = []
    for i, code in enumerate(codes):
        match = RAW.fullmatch(code)
        if not match:
            continue
        name = re.sub(r" raw value$", "", names[i]).strip()
        if name not in COVERED_ELSEWHERE:
            measures.append((match.group(1), name))
    missing = REQUIRED_MEASURES - {name for _, name in measures}
    if missing:
        raise ValueError(f"measures missing: {sorted(missing)}")
    out = []
    for row in reader:
        fips = row[position["fipscode"]].strip().zfill(5)
        for code, name in measures:
            raw = row[position[f"{code}_rawvalue"]].strip()
            if raw == "":
                continue
            where = f"{fips} {code}"
            parts = []
            for suffix in ("numerator", "denominator", "cilow", "cihigh"):
                at = position.get(f"{code}_{suffix}")
                parts.append(_number(row[at], where=f"{where} {suffix}") if at is not None else "")
            flag_at = position.get(f"{code}_flag")
            out.append([fips, row[position["state"]].strip(), row[position["county"]].strip(), row[position["year"]].strip(), code,
                        name, _number(raw, where=where), *parts, row[flag_at].strip() if flag_at is not None else ""])
    counties = len({r[0] for r in out if not r[0].endswith("000")})
    if counties < MINIMUM_COUNTIES:
        raise ValueError(f"only {counties} counties, expected at least {MINIMUM_COUNTIES}")
    check_unique(out, key=(0, 4), label="area, measure")
    return out


def _page() -> str:
    response = requests.get(PAGE, headers=http.BROWSER_HEADERS, timeout=http.TIMEOUT)
    response.raise_for_status()
    return response.text


def edition() -> str:
    return newest(_page()).rsplit("/", 1)[-1]


def load(client, workdir: Path) -> dict[str, int]:
    workdir = Path(workdir)
    published = http.download(newest(_page()), workdir / f"{TABLE}.published.csv", headers=http.BROWSER_HEADERS)
    rows = parse(published.read_bytes().decode("latin-1"))
    target = workdir / f"{TABLE}.csv"
    with target.open("w", newline="", encoding="utf-8") as handle:
        csv.writer(handle, lineterminator="\n").writerows(rows)
    return {TABLE: replace_table(client, TABLE, target, SCHEMA)}
