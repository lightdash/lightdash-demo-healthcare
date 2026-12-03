"""How much Medicare spends and how its patients use hospitals in every US county, each year from 2014, from the CMS
Medicare Geographic Variation public use file.

CMS publishes one CSV for Original Medicare (fee-for-service) covering the nation, the states and the counties: how
many people are on Medicare, the share on Medicare Advantage, spending per person (actual and standardised, which
takes out regional differences in prices), inpatient stays, emergency department visits, readmissions within 30 days,
and use of every other kind of care. The file is listed in the data.cms.gov catalogue (`data.cms.gov/data.json`) under
"Medicare Geographic Variation - by National, State & County"; its address changes with each release, so it is
read from there.

Raw table `cms_geographic_variation` keeps every published column as text, named in snake case
(`BENE_GEO_CD` -> `bene_geo_cd`). CMS writes `NA` and `*` for suppressed figures, so dbt does the casting.
One row per year, geographic level (National, State, County) and age group (counties have All only).

Edition: the CSV's file name, which carries its years and release.

Guards: every column the models read must be in the header, at least `MINIMUM_ROWS` rows (about 3,200 counties a
year for eleven years).

Licence: public domain (US government work). Source: Centers for Medicare & Medicaid Services, Medicare Geographic
Variation Public Use File.
"""

from __future__ import annotations

from pathlib import Path

import requests

from loaders.bq import replace_table
from loaders.sources import http
from loaders.sources.cms_provider_data import tidy

CATALOGUE = "https://data.cms.gov/data.json"
TITLE = "Medicare Geographic Variation - by National, State & County"
TABLE = "cms_geographic_variation"
REQUIRED = [
    "year", "bene_geo_lvl", "bene_geo_desc", "bene_geo_cd", "bene_age_lvl", "benes_total_cnt", "benes_om_cnt",
    "ma_prtcptn_rate", "bene_avg_age", "bene_dual_pct", "tot_mdcr_pymt_pc", "tot_mdcr_stdzd_pymt_pc",
    "ip_mdcr_stdzd_pymt_pc", "ip_cvrd_stays_per_1000_benes", "acute_hosp_readmsn_cnt", "acute_hosp_readmsn_pct",
    "er_visits_per_1000_benes",
]
MINIMUM_ROWS = 30000


def release(catalogue: dict) -> str:
    """The address of the newest CSV for the national, state and county file."""
    urls = []
    for entry in catalogue.get("dataset", []):
        if not entry.get("title", "").startswith(TITLE):
            continue
        for item in entry.get("distribution", []):
            url = item.get("downloadURL") or ""
            if url.lower().endswith(".csv"):
                urls.append((entry.get("modified", ""), url))
    if not urls:
        raise ValueError(f"no CSV for '{TITLE}' in the data.cms.gov catalogue")
    return max(urls)[1]


def _release() -> str:
    response = requests.get(CATALOGUE, timeout=http.TIMEOUT)
    response.raise_for_status()
    return release(response.json())


def edition() -> str:
    return requests.utils.unquote(_release().rsplit("/", 1)[-1])


def load(client, workdir: Path) -> dict[str, int]:
    workdir = Path(workdir)
    published = http.download(_release(), workdir / f"{TABLE}.published.csv")
    target = workdir / f"{TABLE}.csv"
    schema, _ = tidy(published, target, table=TABLE, required=REQUIRED, minimum_rows=MINIMUM_ROWS)
    return {TABLE: replace_table(client, TABLE, target, schema)}
