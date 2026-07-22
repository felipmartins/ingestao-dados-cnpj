from pathlib import Path

from stefania_pipeline.extractors import discover_files, extract_records


def test_extract_csv(tmp_path: Path) -> None:
    source = tmp_path / "dados.csv"
    source.write_text("nome,idade\nAna,31\n", encoding="utf-8")

    assert list(extract_records(source)) == [(2, {"nome": "Ana", "idade": "31"})]


def test_discover_only_supported_files(tmp_path: Path) -> None:
    (tmp_path / "a.json").write_text("{}", encoding="utf-8")
    (tmp_path / "ignore.txt").write_text("x", encoding="utf-8")

    assert discover_files(tmp_path) == [tmp_path / "a.json"]
