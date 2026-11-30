"""CMS Provider Data Catalog: one hospital dataset, loaded as published.

Every dataset on https://data.cms.gov/provider-data has an id (such as `xubh-q36u`) and a catalogue entry at
`/provider-data/api/1/metastore/schemas/dataset/items/<id>` that names the current CSV and the date CMS last changed it.
The CSV's address changes with every release, so it is always read from the catalogue entry.

Raw tables keep every column as text, named from the file's own header in snake case (`Facility ID` -> `facility_id`).
CMS writes "Not Available", "N/A" and footnote codes into number columns, so dbt does the casting.

Edition: the catalogue's `modified` date plus the CSV's file name.

Guards: every column a model reads must be in the header, no two columns may share a snake-case name, and the file
must hold at least the stated number of rows.

data.cms.gov answers 403 to a request that names a browser as its User-Agent, so these requests go out with the
`requests` default and none of the shared browser headers.

Licence: works of the US federal government, in the public domain.
"""

from __future__ import annotations

import csv
import re
from collections.abc import Callable, Sequence
from pathlib import Path

import requests

from loaders.bq import Schema, replace_table
from loaders.sources import http

CATALOGUE = "https://data.cms.gov/provider-data/api/1/metastore/schemas/dataset/items/{dataset_id}?show-reference-ids=false"


def snake(heading: str) -> str:
    """`Facility ID` -> `facility_id`, `City/Town` -> `city_town`."""
    return re.sub(r"[^a-z0-9]+", "_", heading.strip().lower()).strip("_")


def release(entry: dict, *, dataset_id: str) -> tuple[str, str]:
    """(CSV address, edition label) from a catalogue entry."""
    files = [d.get("data", d) for d in entry.get("distribution", [])]
    urls = [f["downloadURL"] for f in files if f.get("downloadURL", "").lower().endswith(".csv")]
    if len(urls) != 1:
        raise ValueError(f"{dataset_id}: expected one CSV in the catalogue entry, found {len(urls)}")
    modified = entry.get("modified")
    if not modified:
        raise ValueError(f"{dataset_id}: the catalogue entry has no modified date")
    return urls[0], f"{modified} ({urls[0].rsplit('/', 1)[-1]})"


def tidy(source: Path, target: Path, *, table: str, required: Sequence[str], minimum_rows: int) -> tuple[Schema, int]:
    """Rewrite the publisher's CSV as plain UTF-8 without its header. Returns (schema, rows written)."""
    with source.open(newline="", encoding="utf-8-sig") as incoming, target.open("w", newline="", encoding="utf-8") as outgoing:
        reader = csv.reader(incoming)
        header = [snake(cell) for cell in next(reader)]
        repeated = sorted({name for name in header if header.count(name) > 1})
        if repeated or "" in header:
            raise ValueError(f"{table}: the header has blank or repeated column names: {repeated}")
        missing = [name for name in required if name not in header]
        if missing:
            raise ValueError(f"{table}: the file no longer has the columns {missing}")
        writer = csv.writer(outgoing, lineterminator="\n")
        rows = 0
        for row in reader:
            if not any(cell.strip() for cell in row):
                continue
            if len(row) != len(header):
                raise ValueError(f"{table}: row {rows + 1} has {len(row)} cells, the header has {len(header)}")
            writer.writerow(cell.strip() for cell in row)
            rows += 1
    if rows < minimum_rows:
        raise ValueError(f"{table}: only {rows} rows, expected at least {minimum_rows}; the file looks truncated")
    return [(name, "STRING") for name in header], rows


def dataset(dataset_id: str, table: str, *, required: Sequence[str], minimum_rows: int) -> tuple[Callable, Callable]:
    """The `edition` and `load` functions for one dataset."""

    def _release() -> tuple[str, str]:
        response = requests.get(CATALOGUE.format(dataset_id=dataset_id), timeout=http.TIMEOUT)
        response.raise_for_status()
        return release(response.json(), dataset_id=dataset_id)

    def edition() -> str:
        return _release()[1]

    def load(client, workdir: Path) -> dict[str, int]:
        workdir = Path(workdir)
        workdir.mkdir(parents=True, exist_ok=True)
        url, _ = _release()
        published = http.download(url, workdir / f"{table}.published.csv")
        target = workdir / f"{table}.csv"
        schema, _ = tidy(published, target, table=table, required=required, minimum_rows=minimum_rows)
        return {table: replace_table(client, table, target, schema)}

    return edition, load
