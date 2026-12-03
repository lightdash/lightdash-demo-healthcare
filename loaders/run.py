"""Load every source that has a new edition, one at a time, and report."""

from __future__ import annotations

import argparse
import importlib
import os
import re
import sys
import tempfile
from dataclasses import dataclass
from pathlib import Path

from loaders.bq import last_good_edition, record_load
from loaders.registry import Source, load_sources


@dataclass(frozen=True)
class Result:
    source_id: str
    status: str  # "success" | "skipped" | "failed"
    edition: str
    message: str = ""


_QUERY = re.compile(r"(https?://[^\s?#'\"]+)\?[^\s'\"]*")


def redact(message: str) -> str:
    """Drop query strings from URLs and blank any known secret, so API keys never reach logs or _load_log."""
    message = _QUERY.sub(r"\1?<query removed>", message)
    for name, value in os.environ.items():
        if value and len(value) >= 8 and name.endswith(("_KEY", "_TOKEN", "_SECRET")):
            message = message.replace(value, "<redacted>")
    return message


def _run_one(source: Source, client, importer, force: bool) -> Result:
    edition = ""
    try:
        module = importer(source.module)
        edition = module.edition()
        if not force and edition == last_good_edition(client, source.id):
            record_load(client, source.id, source.tables[0], edition, "skipped", None, "edition unchanged")
            return Result(source.id, "skipped", edition, "edition unchanged")
        with tempfile.TemporaryDirectory(prefix=f"{source.id}-") as workdir:
            loaded = module.load(client, Path(workdir))
        for table, rows in loaded.items():
            record_load(client, source.id, table, edition, "success", rows)
        detail = ", ".join(f"{table}: {rows:,} rows" for table, rows in loaded.items())
        return Result(source.id, "success", edition, detail)
    except Exception as error:  # one source failing must never stop the others
        message = redact(f"{type(error).__name__}: {error}")
        try:
            record_load(client, source.id, source.tables[0], edition, "failed", None, message)
        except Exception:
            pass
        return Result(source.id, "failed", edition, message)


def run(sources: list[Source], client, *, only: str | None = None, force: bool = False,
        importer=importlib.import_module) -> list[Result]:
    if only is not None:
        chosen = [s for s in sources if s.id == only]
        if not chosen:
            raise ValueError(f"unknown source: {only}")
        sources = chosen
    return [_run_one(source, client, importer, force) for source in sources]


def summary(results: list[Result]) -> str:
    lines = ["| Source | Status | Edition | Detail |", "|---|---|---|---|"]
    for r in results:
        lines.append(f"| {r.source_id} | {r.status} | {r.edition} | {r.message} |")
    return "\n".join(lines) + "\n"


def main(argv: list[str] | None = None, *, sources=None, client=None,
         importer=importlib.import_module) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", help="load only this source id")
    parser.add_argument("--force", action="store_true", help="reload even if the edition is unchanged")
    args = parser.parse_args(argv)

    if sources is None:
        sources = load_sources()
    if client is None:
        from loaders.bq import Warehouse

        client = Warehouse()

    results = run(sources, client, only=args.source, force=args.force, importer=importer)
    text = summary(results)
    print(text)
    step_summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if step_summary:
        with open(step_summary, "a") as handle:
            handle.write("## Source loads\n\n" + text)
    return 1 if any(r.status == "failed" for r in results) else 0


if __name__ == "__main__":
    sys.exit(main())
