import csv
import json
from collections.abc import Iterator
from pathlib import Path
from typing import Any

SUPPORTED_SUFFIXES = {".csv", ".json", ".jsonl", ".ndjson"}


def discover_files(input_dir: Path) -> list[Path]:
    return sorted(
        path
        for path in input_dir.rglob("*")
        if path.is_file() and path.suffix.lower() in SUPPORTED_SUFFIXES
    )


def extract_records(path: Path) -> Iterator[tuple[int, dict[str, Any]]]:
    suffix = path.suffix.lower()
    if suffix == ".csv":
        with path.open(encoding="utf-8-sig", newline="") as stream:
            for row_number, row in enumerate(csv.DictReader(stream), start=2):
                yield row_number, dict(row)
        return

    with path.open(encoding="utf-8") as stream:
        if suffix in {".jsonl", ".ndjson"}:
            for row_number, line in enumerate(stream, start=1):
                if line.strip():
                    record = json.loads(line)
                    _require_object(record, path, row_number)
                    yield row_number, record
            return

        document = json.load(stream)
        records = document if isinstance(document, list) else [document]
        for row_number, record in enumerate(records, start=1):
            _require_object(record, path, row_number)
            yield row_number, record


def _require_object(record: Any, path: Path, row_number: int) -> None:
    if not isinstance(record, dict):
        raise ValueError(f"Registro {row_number} de {path} nao e um objeto JSON")
