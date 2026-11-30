"""The list of data sources, read from sources.yml."""

from __future__ import annotations

import csv
from dataclasses import dataclass, fields
from pathlib import Path

import yaml

SOURCES_FILE = Path("sources.yml")
SEED_FILE = Path("seeds/source_registry.csv")


@dataclass(frozen=True)
class Source:
    id: str
    name: str
    publisher: str
    url: str
    cadence: str
    licence: str
    attribution: tuple[str, ...]
    tables: tuple[str, ...]
    module: str
    stage: int


_KEYS = {f.name for f in fields(Source)}


def load_sources(path: Path = SOURCES_FILE) -> list[Source]:
    entries = yaml.safe_load(Path(path).read_text())["sources"]
    sources: list[Source] = []
    seen: set[str] = set()
    for entry in entries:
        label = entry.get("id", "<no id>")
        unknown = set(entry) - _KEYS
        if unknown:
            raise ValueError(f"{label}: unknown key {sorted(unknown)}")
        missing = _KEYS - set(entry)
        if missing:
            raise ValueError(f"{label}: missing key {sorted(missing)}")
        if entry["id"] in seen:
            raise ValueError(f"duplicate source id: {entry['id']}")
        seen.add(entry["id"])
        sources.append(Source(**{
            **entry,
            "attribution": tuple(entry["attribution"]),
            "tables": tuple(entry["tables"]),
        }))
    return sources


def write_seed(sources: list[Source], path: Path = SEED_FILE) -> None:
    """Write one row per raw table so dbt can join sources to the load log.

    Attribution lines are joined with " | " because BigQuery seed loads reject
    line breaks inside a field.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    columns = ["source_id", "source_name", "publisher", "url", "cadence", "licence",
               "attribution", "table_name", "stage"]
    with path.open("w", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(columns)
        for s in sources:
            for table in s.tables:
                writer.writerow([s.id, s.name, s.publisher, s.url, s.cadence, s.licence,
                                 " | ".join(s.attribution), table, s.stage])


if __name__ == "__main__":
    write_seed(load_sources())
    print(f"wrote {SEED_FILE}")
