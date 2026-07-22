import zipfile
from pathlib import Path

import pytest

from stefania_pipeline.cnpj_contracts import EMPRESAS
from stefania_pipeline.cnpj_reader import iter_zip_rows, sha256_file


def _write_zip(path: Path, content: str) -> None:
    with zipfile.ZipFile(path, "w") as archive:
        archive.writestr("K3241.K03200Y0.D60101.EMPRECSV", content.encode("latin-1"))


def test_iter_zip_rows_reads_official_semicolon_layout(tmp_path: Path) -> None:
    path = tmp_path / "Empresas0.zip"
    _write_zip(path, '"12345678";"EMPRESA A";"2062";"49";"1000,50";"01";""\n')

    assert list(iter_zip_rows(path, EMPRESAS)) == [
        (1, ("12345678", "EMPRESA A", "2062", "49", "1000,50", "01", None))
    ]


def test_iter_zip_rows_rejects_wrong_column_count(tmp_path: Path) -> None:
    path = tmp_path / "Empresas0.zip"
    _write_zip(path, '"12345678";"EMPRESA A"\n')

    with pytest.raises(ValueError, match="esperadas 7 colunas"):
        list(iter_zip_rows(path, EMPRESAS))


def test_iter_zip_rows_removes_postgresql_incompatible_nul(tmp_path: Path) -> None:
    path = tmp_path / "Empresas0.zip"
    _write_zip(path, '"12345678";"EMPRESA\x00 A";"2062";"49";"1000,50";"01";""\n')

    assert list(iter_zip_rows(path, EMPRESAS))[0][1][1] == "EMPRESA A"


def test_sha256_file_is_stable(tmp_path: Path) -> None:
    path = tmp_path / "arquivo.zip"
    path.write_bytes(b"conteudo")

    assert sha256_file(path) == "92359bb294288000958de4f1f20d5778681b14bfe2f0868104f79230942a6984"
