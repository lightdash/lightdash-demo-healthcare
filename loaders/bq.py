"""Loading raw tables into BigQuery safely, and the log of what was loaded."""

from __future__ import annotations

import os
from datetime import datetime, timezone
from pathlib import Path

PROJECT = os.environ.get("GCP_PROJECT", "lightdash-analytics")
RAW_DATASET = "lightdash_demo_hospitals_raw"
LOCATION = "US"
LOG_TABLE = "_load_log"

Schema = list[tuple[str, str]]


class RowCountDropError(RuntimeError):
    """The new file has far fewer rows than the table it would replace."""


def replace_table(client, table: str, file: Path, schema: Schema, *,
                  skip_leading_rows: int = 0, min_ratio: float = 0.9,
                  encoding: str = "UTF-8") -> int:
    """Load `file` into a holding table and swap it in only if it looks whole.

    The live table is untouched unless the new one has at least `min_ratio`
    of its rows, so a truncated download never replaces good data.
    """
    incoming = f"{table}__incoming"
    new_rows = client.load_file(incoming, file, schema,
                                skip_leading_rows=skip_leading_rows, encoding=encoding)
    current_rows = client.row_count(table)
    floor = (current_rows or 0) * min_ratio
    if new_rows == 0 or new_rows < floor:
        client.drop(incoming)
        raise RowCountDropError(
            f"{table}: new file has {new_rows} rows against {current_rows or 0} in the live table; kept the live table"
        )
    client.replace_with(incoming, table)
    return new_rows


def record_load(client, source_id: str, table: str, edition: str, status: str,
                row_count: int | None, message: str = "") -> None:
    client.append_log({
        "source_id": source_id,
        "table_name": table,
        "edition": edition,
        "status": status,
        "row_count": row_count,
        "message": message,
        "loaded_at": datetime.now(timezone.utc).isoformat(),
    })


def last_good_edition(client, source_id: str) -> str | None:
    good = [r for r in client.read_log() if r["source_id"] == source_id and r["status"] == "success"]
    if not good:
        return None
    return max(good, key=lambda r: str(r["loaded_at"]))["edition"]


class Warehouse:
    """The few BigQuery operations the loaders need."""

    LOG_SCHEMA: Schema = [
        ("source_id", "STRING"), ("table_name", "STRING"), ("edition", "STRING"),
        ("status", "STRING"), ("row_count", "INT64"), ("message", "STRING"),
        ("loaded_at", "TIMESTAMP"),
    ]

    def __init__(self, project: str = PROJECT, dataset: str = RAW_DATASET):
        from google.cloud import bigquery

        self._bq = bigquery
        self._client = bigquery.Client(project=project, location=LOCATION)
        self._dataset = f"{project}.{dataset}"

    def _ref(self, table: str) -> str:
        return f"{self._dataset}.{table}"

    def _fields(self, schema: Schema):
        return [self._bq.SchemaField(name, kind) for name, kind in schema]

    def load_file(self, table: str, file: Path, schema: Schema, *,
                  skip_leading_rows: int = 0, encoding: str = "UTF-8") -> int:
        config = self._bq.LoadJobConfig(
            schema=self._fields(schema),
            source_format=self._bq.SourceFormat.CSV,
            skip_leading_rows=skip_leading_rows,
            allow_quoted_newlines=True,
            encoding=encoding,
            write_disposition=self._bq.WriteDisposition.WRITE_TRUNCATE,
        )
        with Path(file).open("rb") as handle:
            self._client.load_table_from_file(handle, self._ref(table), job_config=config).result()
        return self._client.get_table(self._ref(table)).num_rows

    def row_count(self, table: str) -> int | None:
        from google.api_core.exceptions import NotFound

        try:
            return self._client.get_table(self._ref(table)).num_rows
        except NotFound:
            return None

    def replace_with(self, source: str, target: str) -> None:
        config = self._bq.CopyJobConfig(write_disposition=self._bq.WriteDisposition.WRITE_TRUNCATE)
        self._client.copy_table(self._ref(source), self._ref(target), job_config=config).result()
        self.drop(source)

    def drop(self, table: str) -> None:
        self._client.delete_table(self._ref(table), not_found_ok=True)

    def append_log(self, row: dict) -> None:
        config = self._bq.LoadJobConfig(
            schema=self._fields(self.LOG_SCHEMA),
            write_disposition=self._bq.WriteDisposition.WRITE_APPEND,
        )
        self._client.load_table_from_json([row], self._ref(LOG_TABLE), job_config=config).result()

    def read_log(self) -> list[dict]:
        from google.api_core.exceptions import NotFound

        try:
            rows = self._client.query(f"select * from `{self._ref(LOG_TABLE)}`").result()
        except NotFound:
            return []
        return [dict(row) for row in rows]
