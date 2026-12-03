"""Adult health in every US county, from CDC PLACES: Local Data for Better Health.

CDC publishes model-based estimates for 40 measures each year from its Behavioral Risk Factor Surveillance System
survey and the Census Bureau's population figures: diseases (diabetes, COPD, coronary heart disease, stroke, high blood
pressure and so on), risk behaviours (smoking, binge drinking, inactivity), prevention (checkups, screening, lack of
health insurance), disability, health status and health-related social needs. Each release is its own dataset on
data.cdc.gov; the "County Data" releases are found through the Socrata catalogue
(`data.cdc.gov/api/catalog/v1`) and read through their keyless SODA endpoints.

The two newest releases are loaded. A state that did not collect enough survey answers in a year is missing from
that year's release (Kentucky and Pennsylvania are missing from the 2025 release, built on 2023 answers), so the
models fall back to the release before for those counties and say which survey year each figure comes from.

Raw columns: `release, year, state, state_name, county_name, fips, category, measure_id, measure, value_type_id,
value_type, value, low_ci, high_ci, total_population, adult_population`. One row per county, measure and type of
value (`CrdPrv` crude prevalence, `AgeAdjPrv` age-adjusted prevalence). `year` is the survey year behind the
estimate, which differs between measures in one release.

Edition: the newest release's dataset id and the date CDC last changed its rows.

Guards: in each release at least `MINIMUM_ROWS` rows and 2,500 counties, every measure in `REQUIRED_MEASURES`
present, every value a plain number and no county, measure and type twice.

Licence: public domain (US government work). Source: Centers for Disease Control and Prevention, PLACES.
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

CATALOGUE = "https://data.cdc.gov/api/catalog/v1?domains=data.cdc.gov&q=PLACES%20County%20Data&limit=100"
ROWS = "https://data.cdc.gov/resource/{dataset_id}.csv?$limit=500000&$order=locationid,measureid,datavaluetypeid&$select={columns}"
NAME = re.compile(r"PLACES: Local Data for Better Health, County Data,? (\d{4}) release")
TABLE = "cdc_places"
# raw column: SODA field
COLUMNS = {
    "year": "year", "state": "stateabbr", "state_name": "statedesc", "county_name": "locationname", "fips": "locationid",
    "category": "category", "measure_id": "measureid", "measure": "measure", "value_type_id": "datavaluetypeid",
    "value_type": "data_value_type", "value": "data_value", "low_ci": "low_confidence_limit",
    "high_ci": "high_confidence_limit", "total_population": "totalpopulation", "adult_population": "totalpop18plus",
}
NUMBERS = {"value", "low_ci", "high_ci", "total_population", "adult_population"}
SCHEMA: Schema = [("release", "INT64")] + [(name, "FLOAT64" if name in NUMBERS else "INT64" if name == "year" else "STRING") for name in COLUMNS]
RELEASES = 2
REQUIRED_MEASURES = {"DIABETES", "COPD", "CHD", "STROKE", "BPHIGH", "OBESITY", "CSMOKING", "ACCESS2", "DEPRESSION"}
MINIMUM_ROWS = 200000
MINIMUM_COUNTIES = 2500


def newest(results: list[dict], count: int = 1) -> list[tuple[str, int, str]]:
    """(dataset id, release year, rows updated at) of the `count` newest County Data releases, newest first."""
    found = []
    for result in results:
        resource = result.get("resource", {})
        match = NAME.fullmatch(resource.get("name", "").strip())
        if match:
            found.append((int(match.group(1)), resource["id"], resource.get("data_updated_at", "")))
    if not found:
        raise ValueError("no 'PLACES: Local Data for Better Health, County Data' release in the CDC catalogue")
    return [(dataset_id, year, updated) for year, dataset_id, updated in sorted(found, reverse=True)[:count]]


def parse(text: str, release: int) -> list[list]:
    reader = csv.DictReader(io.StringIO(text))
    missing = [field for field in COLUMNS.values() if field not in (reader.fieldnames or [])]
    if missing:
        raise ValueError(f"missing columns: {missing}")
    out = []
    for row in reader:
        values: list = [release]
        for column, field in COLUMNS.items():
            value = (row[field] or "").strip()
            if column in NUMBERS:
                value = number(value, where=f"{row['locationid']} {row['measureid']} {column}")
            values.append(value)
        out.append(values)
    return out


def check(rows: list[list[str]]) -> None:
    if len(rows) < MINIMUM_ROWS:
        raise ValueError(f"only {len(rows)} rows, expected at least {MINIMUM_ROWS}; the download looks truncated")
    counties = {row[5] for row in rows}
    if len(counties) < MINIMUM_COUNTIES:
        raise ValueError(f"only {len(counties)} counties, expected at least {MINIMUM_COUNTIES}")
    missing = REQUIRED_MEASURES - {row[7] for row in rows}
    if missing:
        raise ValueError(f"measures missing: {sorted(missing)}")
    check_unique(rows, key=(5, 7, 9), label="county, measure, type of value")


def _releases() -> list[tuple[str, int, str]]:
    response = requests.get(CATALOGUE, timeout=http.TIMEOUT)
    response.raise_for_status()
    return newest(response.json().get("results", []), RELEASES)


def edition() -> str:
    dataset_id, year, updated = _releases()[0]
    return f"{year} release ({dataset_id}, {updated})"


def load(client, workdir: Path) -> dict[str, int]:
    workdir = Path(workdir)
    rows = []
    for dataset_id, year, _ in _releases():
        url = ROWS.format(dataset_id=dataset_id, columns=",".join(COLUMNS.values()))
        text = http.download(url, workdir / f"{TABLE}-{year}.published.csv").read_text(encoding="utf-8-sig")
        release_rows = parse(text, year)
        check(release_rows)
        rows += release_rows
    target = workdir / f"{TABLE}.csv"
    with target.open("w", newline="", encoding="utf-8") as handle:
        csv.writer(handle, lineterminator="\n").writerows(rows)
    return {TABLE: replace_table(client, TABLE, target, SCHEMA)}
