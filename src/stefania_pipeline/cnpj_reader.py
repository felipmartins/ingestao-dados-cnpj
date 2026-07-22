import csv
import hashlib
import io
import zipfile
from collections.abc import Iterator
from pathlib import Path

from stefania_pipeline.cnpj_contracts import DatasetSpec


def sha256_file(path: Path, chunk_size: int = 1024 * 1024) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        while chunk := stream.read(chunk_size):
            digest.update(chunk)
    return digest.hexdigest()


def iter_zip_rows(path: Path, spec: DatasetSpec) -> Iterator[tuple[int, tuple[str | None, ...]]]:
    """Le todos os CSVs sem cabecalho de um ZIP oficial sem extrai-los para disco."""
    source_line = 0
    with zipfile.ZipFile(path) as archive:
        members = [member for member in archive.infolist() if not member.is_dir()]
        if not members:
            raise ValueError(f"ZIP sem arquivos: {path}")

        for member in members:
            with archive.open(member) as binary_stream:
                text_stream = io.TextIOWrapper(binary_stream, encoding="latin-1", newline="")
                reader = csv.reader(text_stream, delimiter=";", quotechar='"')
                for row in reader:
                    source_line += 1
                    if len(row) != len(spec.columns):
                        raise ValueError(
                            f"{path.name}, linha {source_line}: esperadas {len(spec.columns)} "
                            f"colunas, recebidas {len(row)}"
                        )
                    yield source_line, tuple(_clean_field(value) for value in row)


def _clean_field(value: str) -> str | None:
    # PostgreSQL nao aceita NUL em text. Alguns snapshots oficiais possuem esse byte
    # como residuo de preenchimento; remove-lo preserva o restante do valor publicado.
    cleaned = value.replace("\x00", "").strip()
    return cleaned if cleaned else None
