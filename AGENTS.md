# Guia para agentes — Projeto Stefania

## Objetivo

Manter uma pipeline auditavel que extrai dados de fontes externas, transforma-os, carrega-os
no PostgreSQL e os disponibiliza para analise no Metabase.

## Estado atual

- `src/stefania_pipeline/extractors.py`: leitura de CSV, JSON, JSONL e NDJSON.
- `src/stefania_pipeline/transform.py`: normalizacao generica; regras do dominio entram aqui ou
  em modulos de transformacao dedicados.
- `src/stefania_pipeline/loader.py`: carga idempotente no PostgreSQL.
- `src/stefania_pipeline/cnpj_ingestion.py`: COPY e merge set-based dos ZIPs oficiais.
- `raw.ingested_records`: registros tratados em JSONB, com origem e checksum.
- `ops.ingestion_runs`: auditoria das execucoes.
- `ops.data_releases` e `ops.source_files`: competencias mensais e arquivos oficiais.
- `staging`: tabelas UNLOGGED para `COPY`; nunca exponha estas tabelas ao Metabase.
- `ref` e `cnpj`: modelo tipado do CNPJ, com estado atual sem duplicacao e historico temporal.
- `analytics`: views de consumo; detalhes e chaves estao em `docs/database.md`.
- `migrations/`: fonte de verdade do schema; nunca altere o banco apenas manualmente.
- `compose.yaml`: PostgreSQL 16, migracao, worker Python e Metabase.

## Convencoes

1. Preserve o dado de origem e a rastreabilidade antes de projetar tabelas analiticas.
2. Transformacoes devem ser deterministicas e cobertas por testes.
3. Novas alteracoes de schema exigem uma migracao Alembic reversivel.
4. Credenciais nunca entram no Git; documente novas variaveis em `.env.example`.
5. Trate reprocessamento e duplicidade explicitamente; cargas devem ser idempotentes.
6. Use UTC no armazenamento de datas e converta fuso apenas na apresentacao.
7. Rode `pytest`, `ruff check .` e `mypy src` antes de concluir mudancas Python.
8. CNPJ e texto alfanumerico: raiz e ordem podem conter letras desde julho de 2026.
9. Nunca encerre estados ausentes antes de concluir todos os fragmentos de um dataset.
10. O schema CNPJ usa migracoes SQL explicitas e e excluido do Alembic `autogenerate` por design.
11. Competencias podem ser esparsas; nunca apresente observacoes como validade continua.

## Fluxo de trabalho

Antes de implementar uma fonte nova, registre formato, contrato, chave natural, frequencia,
volume, politica de atualizacao/exclusao e comportamento para registros invalidos. Prefira um
extrator por fonte e mantenha regras de negocio fora do extrator.

Para consultas do Metabase, prefira views ou tabelas no schema `analytics` em vez de expor a
estrutura interna da camada `raw` aos dashboards definitivos.

## Decisoes pendentes

- mecanismo de download, descompactacao e carga `COPY` dos ZIPs oficiais;
- regras de qualidade, rejeicao e quarentena;
- orquestracao e destino de deploy;
- SLA, observabilidade, backups e retencao;
- dashboards, metricas e controle de acesso no Metabase.
