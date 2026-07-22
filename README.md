# Projeto Stefania — Pipeline de Dados

Base para ingerir os dados abertos do CNPJ da Receita Federal, aplicar transformacoes e
disponibiliza-los no PostgreSQL para consulta e visualizacao no Metabase.

## Arquitetura inicial

```text
data/inbox (CSV, JSON, JSONL)
        │
        ▼
pipeline Python ── normalizacao + checksum ──▶ PostgreSQL
                                                   │
                                    raw.ingested_records
                                    ops.ingestion_runs
                                                   │
                                                   ▼
                                               Metabase
```

O modelo relacional tipado do CNPJ esta descrito em [docs/database.md](docs/database.md). A tabela
`raw.ingested_records` continua disponivel apenas para fontes exploratorias; os dados oficiais do
CNPJ devem passar por `staging` e chegar aos schemas `ref` e `cnpj`.

## Inicio rapido

Requisitos: Docker e Docker Compose.

```bash
make up
```

Depois:

1. coloque os arquivos da competencia em `data/inbox/YYYY-MM`;
2. acompanhe a ingestao com `make logs` ou execute uma rodada com `make ingest`;
3. abra o Metabase em <http://localhost:3000>;
4. no primeiro acesso, conecte o banco com host `postgres`, porta `5432`, banco
   `datawarehouse` e as credenciais do `.env`.

O worker generico ainda aceita `.csv`, `.json`, `.jsonl` e `.ndjson`. O importador de ZIPs do
CNPJ usa os contratos definidos em `cnpj_contracts.py`, carga `COPY` e as tabelas temporarias
criadas pela migracao `0002`. Veja a organizacao e o roteiro em
[docs/ingestion.md](docs/ingestion.md).

## Desenvolvimento local

```bash
python -m venv .venv
source .venv/bin/activate
pip install -e '.[dev]'
cp .env.example .env
pytest
```

Comandos principais:

- `make up`: sobe banco, migracoes, pipeline e Metabase;
- `make down`: encerra os containers sem apagar os volumes;
- `make ingest`: executa uma ingestao pontual;
- `make ingest-cnpj`: ingere os ZIPs oficiais organizados por competencia;
- `make status-cnpj`: mostra competencias, contagens e falhas da carga do CNPJ;
- `make migrate`: aplica migracoes Alembic;
- `make test`: roda testes unitarios;
- `make lint`: roda Ruff e mypy.

Para apagar os bancos locais deliberadamente, use `docker compose down -v`.

## Proximas definicoes

O modelo de origem e a deduplicacao temporal estao definidos. Os proximos itens sao implementar
o download/importacao set-based dos ZIPs, definir quais competencias serao carregadas e listar as
consultas/dashboards esperados para criar agregacoes especificas.
