"""CMS readmission penalties: what each hospital was penalised each year, and why.

Every August CMS publishes, with its hospital payment rule, a "Hospital Readmissions Reduction Program Supplemental
Data File": one workbook holding each hospital's payment adjustment factor for the coming federal fiscal year and, for
each of six conditions, the excess readmission ratio (ERR) behind it. This is the only place the size of the penalty
is published. The Care Compare readmissions file (`cms_readmissions_program`) has the ratios but not the penalty.

The loader reads the workbook for every fiscal year from 2019, the first year hospitals were compared with peers that
treat a similar share of low-income patients, and writes two long tables:

- `hrrp_hospital_years`: `fiscal_year, ccn, payment_adjustment_factor, dual_proportion, peer_group, neutrality_modifier`
- `hrrp_condition_years`: `fiscal_year, ccn, condition, eligible_discharges, excess_readmission_ratio,
  peer_group_median_ratio, penalty_indicator, drg_payment_ratio`

The workbooks also carry a "payment reduction percentage" column from 2022, but its unit changes from year to year
(0.97, 0.0039 and 0.25 have all meant a fraction of one percent), so it is not loaded. dbt works the percentage out
from the factor: a factor of 0.9925 is a 0.75% cut.

Finding the files: the addresses of past years are fixed and listed in `FILES`. For the year after the newest one
listed, the loader looks for the file on that year's payment rule page, so a new year loads without a code change.

Edition: the newest fiscal year found.

Guards: every year must have its results sheet and the columns named above, at least 2,500 hospitals, no hospital
twice, a six-character number for every hospital, and every factor between 0.97 (the 3% legal maximum) and 1. The
years must run without a gap. Reading stops at the "End of worksheet" row CMS puts under the last hospital.

Licence: works of the US federal government, in the public domain.
"""

from __future__ import annotations

import csv
import io
import re
import zipfile
from pathlib import Path

import requests

from loaders.bq import Schema, replace_table
from loaders.checks import check_periods, check_unique
from loaders.sources import http

SITE = "https://www.cms.gov"
RULE_PAGE = SITE + "/medicare/payment/prospective-payment-systems/acute-inpatient-pps/fy-{year}-ipps-final-rule-home-page"
_ARCHIVE = SITE + "/files/zip/fy-{year}-ipps-final-rule-hospital-readmissions-reduction-program-supplemental-data-file.zip"
FILES = {
    2019: SITE + "/medicare/medicare-fee-for-service-payment/acuteinpatientpps/downloads/fy2019-cms-1694-fr-hospital-readmissions.zip",
    **{year: _ARCHIVE.format(year=year) for year in range(2020, 2026)},
    2026: SITE + "/files/zip/fy2026-hospital-readmissions-reduction-program-supplemental-data-file.zip",
    2027: SITE + "/files/zip/fy-2027-hospital-readmissions-reduction-program-supplemental-data-file.zip",
}

HOSPITAL_TABLE, CONDITION_TABLE = "hrrp_hospital_years", "hrrp_condition_years"
HOSPITAL_SCHEMA: Schema = [("fiscal_year", "INT64"), ("ccn", "STRING"), ("payment_adjustment_factor", "FLOAT64"),
                           ("dual_proportion", "FLOAT64"), ("peer_group", "INT64"), ("neutrality_modifier", "FLOAT64")]
CONDITION_SCHEMA: Schema = [("fiscal_year", "INT64"), ("ccn", "STRING"), ("condition", "STRING"),
                            ("eligible_discharges", "INT64"), ("excess_readmission_ratio", "FLOAT64"),
                            ("peer_group_median_ratio", "FLOAT64"), ("penalty_indicator", "STRING"),
                            ("drg_payment_ratio", "FLOAT64")]

# The workbook's name for each condition (lower case) -> the code used on Care Compare.
CONDITIONS = {"ami": "AMI", "copd": "COPD", "hf": "HF", "pneumonia": "PN", "cabg": "CABG", "tha/tka": "HIP-KNEE"}
_HOSPITAL_COLUMNS = ["payment adjustment factor", "dual proportion", "peer group assignment", "neutrality modifier"]
_CONDITION_COLUMNS = ["number of eligible discharges for", "err for", "peer group median err for",
                      "penalty indicator for", "drg payment ratio for"]
_SUPPLEMENTAL_LINK = re.compile(r'href="([^"]*readmissions-reduction-program-supplemental-data-file\.zip)"', re.I)
MINIMUM_HOSPITALS = 2500


def _squash(value) -> str:
    return re.sub(r"\s+", " ", str(value)).strip().lower() if value is not None else ""


def _cell(value) -> str:
    """A workbook cell as plain text: blank for an empty cell or the "." CMS uses for "no cases"."""
    text = "" if value is None else str(value).replace(",", "").strip()
    return "" if text in (".", "N/A") else text


def _ccn(value) -> str:
    text = _cell(value)
    return text.zfill(6) if text.isdigit() else text


def find_link(page: str) -> str | None:
    """The supplemental file's address on a payment rule page, or None if the page does not have one yet."""
    match = _SUPPLEMENTAL_LINK.search(page)
    if not match:
        return None
    return match.group(1) if match.group(1).startswith("http") else SITE + match.group(1)


def read_results(sheets: dict[str, list[tuple]], *, year: int) -> tuple[list[list], list[list]]:
    """(hospital rows, condition rows) for one year, from the workbook's sheets as lists of row tuples."""
    wanted = [title for title in sheets if re.fullmatch(rf"fr fy {year}", _squash(title))]
    if len(wanted) != 1:
        raise ValueError(f"FY {year}: expected one sheet named 'FR FY {year}', found {len(wanted)} among {sorted(sheets)}")
    rows = sheets[wanted[0]]
    start = next((i for i, row in enumerate(rows) if row and _squash(row[0]) == "hospital ccn"), None)
    if start is None:
        raise ValueError(f"FY {year}: no header row starting 'Hospital CCN'")
    header = {_squash(cell): position for position, cell in enumerate(rows[start]) if _squash(cell)}
    missing = [name for name in _HOSPITAL_COLUMNS if name not in header]
    if missing:
        raise ValueError(f"FY {year}: the sheet no longer has the columns {missing}")
    conditions = {}
    for published, code in CONDITIONS.items():
        columns = [f"{name} {published}" for name in _CONDITION_COLUMNS]
        present = [name in header for name in columns]
        if all(present):
            conditions[code] = [header[name] for name in columns]
        elif any(present):
            raise ValueError(f"FY {year}: {published} has only some of its columns")
    if len(conditions) < 5:
        raise ValueError(f"FY {year}: found only {sorted(conditions)} of the six conditions")

    hospitals, measures = [], []
    for row in rows[start + 1:]:
        ccn = _ccn(row[0]) if row else ""
        if not ccn:
            continue
        if _squash(ccn) == "end of worksheet":
            break
        if not re.fullmatch(r"[0-9A-Z]{6}", ccn):
            raise ValueError(f"FY {year}: {ccn!r} is not a six-character hospital number")
        factor = _cell(row[header["payment adjustment factor"]])
        if not factor or not 0.97 <= float(factor) <= 1:
            raise ValueError(f"FY {year}, hospital {ccn}: payment adjustment factor {factor!r} is not between 0.97 and 1")
        hospitals.append([year, ccn, factor, *(_cell(row[header[name]]) for name in _HOSPITAL_COLUMNS[1:])])
        for code, positions in conditions.items():
            values = [_cell(row[p]) for p in positions]
            values[0] = values[0].split(".")[0]  # discharges arrive as 273 or 273.0
            measures.append([year, ccn, code, *values])
    if len(hospitals) < MINIMUM_HOSPITALS:
        raise ValueError(f"FY {year}: only {len(hospitals)} hospitals, expected at least {MINIMUM_HOSPITALS}")
    check_unique(hospitals, key=[0, 1], label="fiscal year, hospital")
    return hospitals, measures


def workbook_sheets(archive: bytes, *, year: int) -> dict[str, list[tuple]]:
    """Every sheet of the one workbook inside a year's zip file."""
    from openpyxl import load_workbook

    with zipfile.ZipFile(io.BytesIO(archive)) as bundle:
        books = [name for name in bundle.namelist() if name.lower().endswith(".xlsx")]
        if len(books) != 1:
            raise ValueError(f"FY {year}: expected one workbook in the zip file, found {books}")
        workbook = load_workbook(io.BytesIO(bundle.read(books[0])), read_only=True, data_only=True)
        return {sheet.title: list(sheet.iter_rows(values_only=True)) for sheet in workbook.worksheets}


def _get(url: str) -> requests.Response:
    return requests.get(url, headers=http.BROWSER_HEADERS, timeout=http.TIMEOUT)


def files() -> dict[int, str]:
    """Fiscal year -> file address: the fixed list, plus the next year if CMS has published it."""
    found = dict(FILES)
    upcoming = max(found) + 1
    page = _get(RULE_PAGE.format(year=upcoming))
    if page.status_code == 200:
        link = find_link(page.text)
        if link:
            found[upcoming] = link
    elif page.status_code != 404:
        page.raise_for_status()
    return found


def edition() -> str:
    return f"FY {max(files())}"


def load(client, workdir: Path) -> dict[str, int]:
    workdir = Path(workdir)
    workdir.mkdir(parents=True, exist_ok=True)
    hospitals, measures = [], []
    available = files()
    check_periods(list(available), noun="fiscal year", show=str, first=min(FILES))
    for year, url in sorted(available.items()):
        response = _get(url)
        response.raise_for_status()
        year_hospitals, year_measures = read_results(workbook_sheets(response.content, year=year), year=year)
        hospitals.extend(year_hospitals)
        measures.extend(year_measures)
    loaded = {}
    for table, schema, rows in ((HOSPITAL_TABLE, HOSPITAL_SCHEMA, hospitals), (CONDITION_TABLE, CONDITION_SCHEMA, measures)):
        target = workdir / f"{table}.csv"
        with target.open("w", newline="", encoding="utf-8") as handle:
            csv.writer(handle, lineterminator="\n").writerows(rows)
        loaded[table] = replace_table(client, table, target, schema)
    return loaded
