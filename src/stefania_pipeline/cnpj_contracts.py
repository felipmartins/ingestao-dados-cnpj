import re
from dataclasses import dataclass
from datetime import date
from pathlib import Path


@dataclass(frozen=True)
class DatasetSpec:
    name: str
    columns: tuple[str, ...]
    partitioned: bool


EMPRESAS = DatasetSpec(
    "empresas",
    (
        "cnpj_basico",
        "razao_social",
        "natureza_juridica",
        "qualificacao_responsavel",
        "capital_social",
        "porte_empresa",
        "ente_federativo_responsavel",
    ),
    True,
)

ESTABELECIMENTOS = DatasetSpec(
    "estabelecimentos",
    (
        "cnpj_basico",
        "cnpj_ordem",
        "cnpj_dv",
        "identificador_matriz_filial",
        "nome_fantasia",
        "situacao_cadastral",
        "data_situacao_cadastral",
        "motivo_situacao_cadastral",
        "nome_cidade_exterior",
        "pais",
        "data_inicio_atividade",
        "cnae_fiscal_principal",
        "cnaes_fiscais_secundarios",
        "tipo_logradouro",
        "logradouro",
        "numero",
        "complemento",
        "bairro",
        "cep",
        "uf",
        "municipio",
        "ddd_1",
        "telefone_1",
        "ddd_2",
        "telefone_2",
        "ddd_fax",
        "fax",
        "correio_eletronico",
        "situacao_especial",
        "data_situacao_especial",
    ),
    True,
)

SIMPLES = DatasetSpec(
    "simples",
    (
        "cnpj_basico",
        "opcao_simples",
        "data_opcao_simples",
        "data_exclusao_simples",
        "opcao_mei",
        "data_opcao_mei",
        "data_exclusao_mei",
    ),
    False,
)

SOCIOS = DatasetSpec(
    "socios",
    (
        "cnpj_basico",
        "identificador_socio",
        "nome_socio",
        "cpf_cnpj_socio",
        "qualificacao_socio",
        "data_entrada_sociedade",
        "pais",
        "representante_legal",
        "nome_representante",
        "qualificacao_representante_legal",
        "faixa_etaria",
    ),
    True,
)

DOMAIN_COLUMNS = ("codigo", "descricao")
DOMAINS = {
    name: DatasetSpec(name, DOMAIN_COLUMNS, False)
    for name in ("cnaes", "paises", "municipios", "qualificacoes", "naturezas", "motivos")
}

DATASETS = {
    spec.name: spec
    for spec in (EMPRESAS, ESTABELECIMENTOS, SIMPLES, SOCIOS, *DOMAINS.values())
}

FILENAME_PREFIXES = tuple(sorted(DATASETS, key=len, reverse=True))
COMPETENCIA_PATTERN = re.compile(r"(?<!\d)(20\d{2})-(0[1-9]|1[0-2])(?!\d)")


def detect_dataset(filename: str) -> DatasetSpec:
    normalized = Path(filename).name.lower()
    for prefix in FILENAME_PREFIXES:
        if normalized.startswith(prefix):
            return DATASETS[prefix]
    raise ValueError(f"Arquivo CNPJ nao reconhecido: {filename}")


def parse_competencia(value: str | Path) -> date:
    match = COMPETENCIA_PATTERN.search(str(value))
    if match is None:
        raise ValueError(f"Competencia YYYY-MM nao encontrada em: {value}")
    return date(int(match.group(1)), int(match.group(2)), 1)
