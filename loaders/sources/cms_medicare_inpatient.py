"""What Original Medicare paid each general hospital for inpatient stays, every calendar year from 2013, from the
CMS Medicare Inpatient Hospitals public use files.

CMS publishes two tables a year, each as its own CSV in the data.cms.gov catalogue (`data.cms.gov/data.json`):

- "Medicare Inpatient Hospitals - by Provider and Service": one row per hospital and diagnosis related group (DRG):
  discharges, the average charge the hospital billed, the average total payment and the average Medicare payment.
  A hospital's DRGs with 10 or fewer discharges are left out, so this table does not add up to the hospital.
- "Medicare Inpatient Hospitals - by Provider": one row per hospital, totalling all its Medicare inpatient (IPPS)
  discharges, with nothing left out: beneficiaries, discharges, days, charges, total and Medicare payments, and the
  patients' average risk score.

The data are Original Medicare (fee-for-service) Part A discharges paid under the inpatient prospective payment
system, by calendar year (CMS's methodology: "inpatient data based on calendar year"). The year is read from each
file name (`..._DY23_...` is 2023). Payments include the DRG amount, outlier payments and the patient's deductible
and coinsurance; Medicare payments are what Medicare itself paid.

Raw tables, every value as text, one row per published row with the year in front:
- `cms_inpatient_by_provider_service`: `data_year` plus `SERVICE_COLUMNS`.
- `cms_inpatient_by_provider`: `data_year` plus `PROVIDER_COLUMNS`.
Column order changes between years (city and street swap places), so columns are picked by name.

Edition: the newest data year and the newest catalogue change date, so a new year or a re-release reloads.

Guards: every year from `FIRST_YEAR` to the newest must be there for both tables, each year must have at least
`MINIMUM_SERVICE_ROWS` or `MINIMUM_PROVIDER_ROWS` rows, every required column must be in each file, every count and
amount must be a number, and no hospital (and DRG) may appear twice in a year.

Licence: public domain (US government work). Source: Centers for Medicare & Medicaid Services, Medicare Inpatient
Hospitals by Provider and Service, and by Provider.
"""

from __future__ import annotations

import csv
import re
from pathlib import Path

import requests

from loaders.bq import replace_table
from loaders.checks import check_unique
from loaders.sources import http
from loaders.sources.cms_provider_data import snake

CATALOGUE = "https://data.cms.gov/data.json"
SERVICE_TITLE = "Medicare Inpatient Hospitals - by Provider and Service"
PROVIDER_TITLE = "Medicare Inpatient Hospitals - by Provider :"
SERVICE_TABLE = "cms_inpatient_by_provider_service"
PROVIDER_TABLE = "cms_inpatient_by_provider"
FIRST_YEAR = 2013
SERVICE_COLUMNS = [
    "rndrng_prvdr_ccn", "rndrng_prvdr_org_name", "rndrng_prvdr_city", "rndrng_prvdr_state_abrvtn", "drg_cd", "drg_desc",
    "tot_dschrgs", "avg_submtd_cvrd_chrg", "avg_tot_pymt_amt", "avg_mdcr_pymt_amt",
]
PROVIDER_COLUMNS = [
    "rndrng_prvdr_ccn", "rndrng_prvdr_org_name", "rndrng_prvdr_city", "rndrng_prvdr_state_abrvtn", "tot_benes",
    "tot_dschrgs", "tot_cvrd_days", "tot_days", "tot_submtd_cvrd_chrg", "tot_pymt_amt", "tot_mdcr_pymt_amt",
    "bene_avg_age", "bene_avg_risk_scre",
]
NUMBERS = {
    "tot_dschrgs", "avg_submtd_cvrd_chrg", "avg_tot_pymt_amt", "avg_mdcr_pymt_amt", "tot_benes", "tot_cvrd_days",
    "tot_days", "tot_submtd_cvrd_chrg", "tot_pymt_amt", "tot_mdcr_pymt_amt", "bene_avg_age", "bene_avg_risk_scre",
}
# Hospital totals CMS may leave blank to protect a handful of patients (three hospitals in 2013, for example); the
# discharge count and every per-DRG figure must always be there. At most MAX_BLANK_SHARE of a year's hospitals may
# have no Medicare payment.
MAY_BE_BLANK = {
    "tot_benes", "bene_avg_age", "bene_avg_risk_scre", "tot_cvrd_days", "tot_days", "tot_submtd_cvrd_chrg",
    "tot_pymt_amt", "tot_mdcr_pymt_amt",
}
MAX_BLANK_SHARE = 0.01
MINIMUM_SERVICE_ROWS = 100_000
MINIMUM_PROVIDER_ROWS = 2_500
YEAR_IN_NAME = re.compile(r"_DY(\d{2})_", re.IGNORECASE)


def files(catalogue: dict, title: str) -> dict[int, tuple[str, str]]:
    """{data year: (CSV address, catalogue change date)} for one table, the newest file for each year."""
    found: dict[int, tuple[str, str]] = {}
    for entry in catalogue.get("dataset", []):
        if not entry.get("title", "").startswith(title):
            continue
        for item in entry.get("distribution", []):
            url = item.get("downloadURL") or ""
            match = YEAR_IN_NAME.search(url.rsplit("/", 1)[-1])
            if not url.lower().endswith(".csv") or not match:
                continue
            year = 2000 + int(match.group(1))
            modified = entry.get("modified", "")
            if year not in found or modified > found[year][1]:
                found[year] = (url, modified)
    return found


def check_years(found: dict[int, tuple[str, str]], title: str) -> None:
    if not found:
        raise ValueError(f"no CSV files for '{title}' in the data.cms.gov catalogue")
    missing = [y for y in range(FIRST_YEAR, max(found) + 1) if y not in found]
    if missing:
        raise ValueError(f"'{title}': no file for {missing}")


def read(path: Path, year: int, columns: list[str], *, table: str) -> list[list[str]]:
    """The wanted columns of one year's CSV, picked by name, with the year in front."""
    with Path(path).open(newline="", encoding="utf-8-sig", errors="replace") as handle:
        reader = csv.reader(handle)
        header = [snake(cell) for cell in next(reader)]
        missing = [c for c in columns if c not in header]
        if missing:
            raise ValueError(f"{table} {year}: the file no longer has the columns {missing}")
        at = [header.index(c) for c in columns]
        out = []
        for line, row in enumerate(reader, 2):
            if not any(cell.strip() for cell in row):
                continue
            if len(row) != len(header):
                raise ValueError(f"{table} {year}: line {line} has {len(row)} cells, the header has {len(header)}")
            values = [row[i].strip() for i in at]
            for column, value in zip(columns, values):
                if column not in NUMBERS:
                    continue
                if value == "":
                    if column in MAY_BE_BLANK:
                        continue
                    raise ValueError(f"{table} {year}, line {line}: {column} is blank")
                try:
                    float(value)
                except ValueError:
                    raise ValueError(f"{table} {year}, line {line}: {column} {value!r} is not a number") from None
            out.append([str(year), *values])
    if "tot_mdcr_pymt_amt" in columns:
        at_payment = 1 + columns.index("tot_mdcr_pymt_amt")
        blank = sum(1 for r in out if r[at_payment] == "")
        if out and blank / len(out) > MAX_BLANK_SHARE:
            raise ValueError(f"{table} {year}: {blank} of {len(out)} hospitals have no Medicare payment")
    return out


def _catalogue() -> dict:
    response = requests.get(CATALOGUE, timeout=http.TIMEOUT)
    response.raise_for_status()
    return response.json()


def edition() -> str:
    catalogue = _catalogue()
    found = files(catalogue, SERVICE_TITLE)
    providers = files(catalogue, PROVIDER_TITLE)
    check_years(found, SERVICE_TITLE)
    check_years(providers, PROVIDER_TITLE)
    newest = max(m for _, m in [*found.values(), *providers.values()])
    return f"{FIRST_YEAR} to {max(found)}, catalogue {newest}"


def _load_table(client, workdir: Path, found, *, table: str, columns: list[str], minimum: int, key) -> int:
    rows: list[list[str]] = []
    for year, (url, _) in sorted(found.items()):
        published = http.download(url, workdir / f"{table}_{year}.published.csv")
        year_rows = read(published, year, columns, table=table)
        if len(year_rows) < minimum:
            raise ValueError(f"{table} {year}: only {len(year_rows)} rows, expected at least {minimum}")
        rows += year_rows
        published.unlink()
    check_unique(rows, key=key, label=f"{table} key")
    target = workdir / f"{table}.csv"
    with target.open("w", newline="", encoding="utf-8") as handle:
        csv.writer(handle, lineterminator="\n").writerows(rows)
    schema = [("data_year", "STRING"), *[(c, "STRING") for c in columns]]
    return replace_table(client, table, target, schema)


def load(client, workdir: Path) -> dict[str, int]:
    workdir = Path(workdir)
    workdir.mkdir(parents=True, exist_ok=True)
    catalogue = _catalogue()
    services, providers = files(catalogue, SERVICE_TITLE), files(catalogue, PROVIDER_TITLE)
    check_years(services, SERVICE_TITLE)
    check_years(providers, PROVIDER_TITLE)
    return {
        SERVICE_TABLE: _load_table(client, workdir, services, table=SERVICE_TABLE, columns=SERVICE_COLUMNS,
                                   minimum=MINIMUM_SERVICE_ROWS, key=(0, 1, 5)),
        PROVIDER_TABLE: _load_table(client, workdir, providers, table=PROVIDER_TABLE, columns=PROVIDER_COLUMNS,
                                    minimum=MINIMUM_PROVIDER_ROWS, key=(0, 1)),
    }
