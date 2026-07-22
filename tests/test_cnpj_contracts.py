from datetime import date

import pytest

from stefania_pipeline.cnpj_contracts import (
    ESTABELECIMENTOS,
    detect_dataset,
    parse_competencia,
)


@pytest.mark.parametrize(
    ("filename", "dataset"),
    [
        ("Empresas0.zip", "empresas"),
        ("Estabelecimentos9.zip", "estabelecimentos"),
        ("Socios3.zip", "socios"),
        ("Simples.zip", "simples"),
        ("Cnaes.zip", "cnaes"),
        ("Qualificacoes.zip", "qualificacoes"),
        ("Motivos.zip", "motivos"),
    ],
)
def test_detect_dataset(filename: str, dataset: str) -> None:
    assert detect_dataset(filename).name == dataset


def test_estabelecimentos_contract_has_all_30_columns() -> None:
    assert len(ESTABELECIMENTOS.columns) == 30
    assert ESTABELECIMENTOS.columns[0:3] == ("cnpj_basico", "cnpj_ordem", "cnpj_dv")
    assert ESTABELECIMENTOS.columns[-1] == "data_situacao_especial"


def test_parse_competencia_from_release_path() -> None:
    assert parse_competencia("/dados/cnpj/2025-01/Empresas0.zip") == date(2025, 1, 1)


def test_unknown_file_is_rejected() -> None:
    with pytest.raises(ValueError, match="nao reconhecido"):
        detect_dataset("arquivo-qualquer.zip")
