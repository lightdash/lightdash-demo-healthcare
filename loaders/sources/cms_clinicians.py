"""How many doctors and other clinicians who bill Medicare practise in each ZIP code, by specialty, from the CMS Doctors
and Clinicians national downloadable file.

The file behind Medicare's Care Compare doctor search lists every clinician enrolled in Medicare, one row per
clinician, practice location and group (several million rows, about 900 MB). This loader streams it and counts, for each
ZIP code and primary specialty, the distinct clinicians (by National Provider Identifier) with a practice address
there. A clinician who practises at addresses in two ZIP codes is counted in both, as County Health Rankings counts
providers. The models place each ZIP code in a county.

It counts only clinicians enrolled in Medicare, which is nearly every doctor, nurse practitioner and physician
assistant who sees adults, but few dentists, so dentists come from County Health Rankings instead.

Raw columns: `zip5, state, primary_specialty, clinicians`.

Edition: the catalogue's `modified` date plus the CSV's file name.

Guards: the columns read must be in the header, at least `MINIMUM_CLINICIANS` distinct clinicians and
`MINIMUM_ZIPS` ZIP codes, and every ZIP code five digits.

Licence: public domain (US government work). Source: Centers for Medicare & Medicaid Services, Provider Data
Catalog, Doctors and Clinicians National Downloadable File.
"""

from __future__ import annotations

import csv
import re
from collections import defaultdict
from pathlib import Path

import requests

from loaders.bq import Schema, replace_table
from loaders.sources import http
from loaders.sources.cms_provider_data import CATALOGUE, release

DATASET = "mj5m-pzi6"
TABLE = "cms_clinicians"
SCHEMA: Schema = [("zip5", "STRING"), ("state", "STRING"), ("primary_specialty", "STRING"), ("clinicians", "INT64")]
COLUMNS = ("NPI", "pri_spec", "State", "ZIP Code")
MINIMUM_CLINICIANS = 1_000_000
MINIMUM_ZIPS = 15_000
ZIP = re.compile(r"\d{5}")


def count(lines) -> tuple[list[list], int]:
    """(rows of zip5, state, specialty, clinicians; distinct clinicians) from the published CSV's lines."""
    reader = csv.reader(lines)
    header = [cell.strip() for cell in next(reader)]
    missing = [name for name in COLUMNS if name not in header]
    if missing:
        raise ValueError(f"{TABLE}: the file no longer has the columns {missing}")
    npi, spec, state, zip_code = (header.index(name) for name in COLUMNS)
    seen: dict[tuple[str, str, str], set[str]] = defaultdict(set)
    clinicians = set()
    for row in reader:
        if len(row) <= max(npi, spec, state, zip_code):
            continue
        code = row[zip_code].strip()[:5]
        if not ZIP.fullmatch(code):
            continue
        seen[(code, row[state].strip(), row[spec].strip())].add(row[npi].strip())
        clinicians.add(row[npi].strip())
    rows = [[code, st, specialty, len(npis)] for (code, st, specialty), npis in sorted(seen.items())]
    return rows, len(clinicians)


def _release() -> tuple[str, str]:
    response = requests.get(CATALOGUE.format(dataset_id=DATASET), timeout=http.TIMEOUT)
    response.raise_for_status()
    return release(response.json(), dataset_id=DATASET)


def edition() -> str:
    return _release()[1]


def load(client, workdir: Path) -> dict[str, int]:
    workdir = Path(workdir)
    url, _ = _release()
    published = http.download(url, workdir / f"{TABLE}.published.csv")
    with published.open(newline="", encoding="utf-8-sig", errors="replace") as handle:
        rows, clinicians = count(handle)
    published.unlink()
    if clinicians < MINIMUM_CLINICIANS:
        raise ValueError(f"{TABLE}: only {clinicians} clinicians, expected at least {MINIMUM_CLINICIANS}; the file looks truncated")
    zips = len({row[0] for row in rows})
    if zips < MINIMUM_ZIPS:
        raise ValueError(f"{TABLE}: only {zips} ZIP codes, expected at least {MINIMUM_ZIPS}")
    target = workdir / f"{TABLE}.csv"
    with target.open("w", newline="", encoding="utf-8") as handle:
        csv.writer(handle, lineterminator="\n").writerows(rows)
    return {TABLE: replace_table(client, TABLE, target, SCHEMA)}
