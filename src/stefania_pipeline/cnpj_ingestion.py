import json
import logging
import uuid
from collections import defaultdict
from dataclasses import dataclass
from datetime import date
from pathlib import Path

from sqlalchemy import Connection, Engine, text

from stefania_pipeline.cnpj_contracts import DOMAINS, DatasetSpec, detect_dataset, parse_competencia
from stefania_pipeline.cnpj_reader import iter_zip_rows, sha256_file

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class CnpjIngestionResult:
    competencia: date
    files_loaded: int
    files_skipped: int
    rows_staged: int
    datasets: tuple[str, ...]


def discover_cnpj_zips(input_dir: Path) -> list[Path]:
    return sorted(path for path in input_dir.rglob("*.zip") if path.is_file())


def get_cnpj_status(engine: Engine) -> dict[str, object]:
    tables = {
        "empresas": "cnpj.empresas",
        "empresas_historico": "cnpj.empresas_historico",
        "estabelecimentos": "cnpj.estabelecimentos",
        "estabelecimentos_historico": "cnpj.estabelecimentos_historico",
        "socios": "cnpj.socios",
        "simples": "cnpj.simples",
        "cnaes_secundarios": "cnpj.estabelecimentos_cnaes_secundarios",
    }
    with engine.connect() as connection:
        counts = {
            name: int(connection.execute(text(f"SELECT count(*) FROM {table}")).scalar_one())
            for name, table in tables.items()
        }
        releases = [
            {
                "competencia": row.competencia.isoformat(),
                "status": row.status,
                "files": int(row.files),
                "rows": int(row.rows),
            }
            for row in connection.execute(
                text(
                    """
                    SELECT dr.competencia, dr.status, count(sf.id) AS files,
                           coalesce(sum(sf.rows_accepted), 0) AS rows
                      FROM ops.data_releases dr
                      LEFT JOIN ops.source_files sf ON sf.release_id = dr.id
                     GROUP BY dr.id, dr.competencia, dr.status
                     ORDER BY dr.competencia
                    """
                )
            )
        ]
        failed_files = int(
            connection.execute(
                text("SELECT count(*) FROM ops.source_files WHERE status = 'failed'")
            ).scalar_one()
        )
    return {"counts": counts, "releases": releases, "failed_files": failed_files}


def ingest_cnpj_directory(engine: Engine, input_dir: Path) -> list[CnpjIngestionResult]:
    input_dir = input_dir.resolve()
    files = discover_cnpj_zips(input_dir)
    if not files:
        raise ValueError(f"Nenhum ZIP do CNPJ encontrado em {input_dir}")

    by_competencia: dict[date, list[Path]] = defaultdict(list)
    for path in files:
        by_competencia[parse_competencia(path.relative_to(input_dir))].append(path)

    results = []
    for competencia in sorted(by_competencia):
        _ensure_chronological(engine, competencia, by_competencia[competencia])
        results.append(_ingest_release(engine, competencia, by_competencia[competencia]))
    return results


def _ensure_chronological(engine: Engine, competencia: date, paths: list[Path]) -> None:
    with engine.connect() as connection:
        latest = connection.execute(
            text("SELECT max(competencia) FROM ops.data_releases WHERE status = 'completed'")
        ).scalar_one()
        if latest is None or competencia >= latest:
            return
        rows = connection.execute(
            text(
                """
                SELECT sf.filename, sf.sha256
                  FROM ops.source_files sf
                  JOIN ops.data_releases dr ON dr.id = sf.release_id
                 WHERE dr.competencia = :competencia AND sf.status = 'completed'
                """
            ),
            {"competencia": competencia},
        )
        existing_hashes: dict[str, str | None] = {
            str(row.filename): str(row.sha256) if row.sha256 is not None else None
            for row in rows
        }
    same_files = all(existing_hashes.get(path.name) == sha256_file(path) for path in paths)
    if not same_files:
        raise ValueError(
            f"Competencia {competencia:%Y-%m} anterior a ultima carga {latest:%Y-%m}. "
            "Somente reprocessamento com hashes identicos e permitido fora de ordem."
        )


def _ingest_release(
    engine: Engine,
    competencia: date,
    paths: list[Path],
) -> CnpjIngestionResult:
    release_id = _register_release(engine, competencia, paths[0].parent)
    staged_by_dataset: dict[str, list[uuid.UUID]] = defaultdict(list)
    loaded = skipped = rows_staged = 0
    paths_by_dataset: dict[str, list[tuple[Path, DatasetSpec]]] = defaultdict(list)

    for path in paths:
        spec = detect_dataset(path.name)
        paths_by_dataset[spec.name].append((path, spec))

    try:
        for dataset in sorted(paths_by_dataset, key=_dataset_priority):
            dataset_file_ids: list[uuid.UUID] = []

            for path, spec in sorted(paths_by_dataset[dataset]):
                file_hash = sha256_file(path)

                source_file_id, already_loaded, staged_rows = _register_source_file(
                    engine,
                    release_id,
                    spec,
                    path,
                    file_hash,
                )

                if already_loaded:
                    logger.info("Arquivo ja processado, ignorando: %s", path.name)
                    skipped += 1
                    continue

                if staged_rows:
                    logger.info(
                        "Staging reaproveitado: %s (%d linha(s))",
                        path.name,
                        staged_rows,
                    )
                    dataset_file_ids.append(source_file_id)
                    rows_staged += staged_rows
                    loaded += 1
                    continue

                row_count = _stage_zip(engine, source_file_id, spec, path)
                dataset_file_ids.append(source_file_id)
                rows_staged += row_count
                loaded += 1

            if dataset_file_ids:
                staged_by_dataset[dataset].extend(dataset_file_ids)

                logger.info("Iniciando merge do dataset %s", dataset)

                _merge_dataset(
                    engine,
                    dataset,
                    dataset_file_ids,
                    competencia,
                )

                _complete_source_files(
                    engine,
                    dataset,
                    dataset_file_ids,
                )

                logger.info(
                    "Merge do dataset %s concluido; staging liberado",
                    dataset,
                )

        _complete_release(
            engine,
            release_id,
            loaded,
            skipped,
            rows_staged,
            staged_by_dataset,
        )

    except Exception as error:
        try:
            _fail_release(engine, release_id, error)
        except Exception:
            logger.exception("Nao foi possivel registrar a falha; banco indisponivel")
        raise

    return CnpjIngestionResult(
        competencia=competencia,
        files_loaded=loaded,
        files_skipped=skipped,
        rows_staged=rows_staged,
        datasets=tuple(sorted(staged_by_dataset)),
    )


def _dataset_priority(dataset: str) -> tuple[int, str]:
    if dataset in DOMAINS:
        return 0, dataset

    order = {
        "empresas": 1,
        "estabelecimentos": 2,
        "simples": 3,
        "socios": 4,
    }

    return order.get(dataset, 99), dataset


def _register_release(
    engine: Engine,
    competencia: date,
    source_dir: Path,
) -> uuid.UUID:
    with engine.begin() as connection:
        result = connection.execute(
            text(
                """
                INSERT INTO ops.data_releases (
                    competencia,
                    source_url,
                    status,
                    started_at
                )
                VALUES (
                    :competencia,
                    :source_url,
                    'loading',
                    now()
                )
                ON CONFLICT (competencia) DO UPDATE
                    SET source_url = EXCLUDED.source_url,
                        status = 'loading',
                        started_at = now(),
                        completed_at = NULL,
                        error_message = NULL
                RETURNING id
                """
            ),
            {
                "competencia": competencia,
                "source_url": source_dir.as_uri(),
            },
        ).scalar_one()

        return uuid.UUID(str(result))


def _register_source_file(
    engine: Engine,
    release_id: uuid.UUID,
    spec: DatasetSpec,
    path: Path,
    file_hash: str,
) -> tuple[uuid.UUID, bool, int]:
    with engine.begin() as connection:
        existing = connection.execute(
            text(
                """
                SELECT id, sha256, status, rows_accepted
                  FROM ops.source_files
                 WHERE release_id = :release_id
                   AND filename = :filename
                """
            ),
            {
                "release_id": release_id,
                "filename": path.name,
            },
        ).one_or_none()

        if (
            existing
            and existing.sha256 == file_hash
            and existing.status == "completed"
        ):
            return existing.id, True, int(existing.rows_accepted)

        if (
            existing
            and existing.sha256 == file_hash
            and existing.rows_accepted > 0
        ):
            staging_table = "dominios" if spec.name in DOMAINS else spec.name

            has_staging = connection.execute(
                text(
                    f"""
                    SELECT EXISTS (
                        SELECT 1
                          FROM staging.{staging_table}
                         WHERE load_id = :load_id
                         LIMIT 1
                    )
                    """
                ),
                {"load_id": existing.id},
            ).scalar_one()

            if has_staging:
                connection.execute(
                    text(
                        """
                        UPDATE ops.source_files
                           SET status = 'loading',
                               error_message = NULL
                         WHERE id = :id
                        """
                    ),
                    {"id": existing.id},
                )

                return existing.id, False, int(existing.rows_accepted)

        source_file_id = existing.id if existing else uuid.uuid4()

        connection.execute(
            text(
                """
                INSERT INTO ops.source_files (
                    id,
                    release_id,
                    dataset,
                    filename,
                    source_url,
                    byte_size,
                    sha256,
                    status
                )
                VALUES (
                    :id,
                    :release_id,
                    :dataset,
                    :filename,
                    :source_url,
                    :byte_size,
                    :sha256,
                    'loading'
                )
                ON CONFLICT (release_id, filename) DO UPDATE
                    SET dataset = EXCLUDED.dataset,
                        source_url = EXCLUDED.source_url,
                        byte_size = EXCLUDED.byte_size,
                        sha256 = EXCLUDED.sha256,
                        status = 'loading',
                        rows_read = 0,
                        rows_accepted = 0,
                        rows_rejected = 0,
                        loaded_at = NULL,
                        error_message = NULL
                """
            ),
            {
                "id": source_file_id,
                "release_id": release_id,
                "dataset": spec.name,
                "filename": path.name,
                "source_url": path.as_uri(),
                "byte_size": path.stat().st_size,
                "sha256": file_hash,
            },
        )

        return source_file_id, False, 0


def _stage_zip(
    engine: Engine,
    source_file_id: uuid.UUID,
    spec: DatasetSpec,
    path: Path,
) -> int:
    table = "dominios" if spec.name in DOMAINS else spec.name

    staging_columns = (
        "load_id",
        "source_line",
        *spec.columns,
    )

    if table == "dominios":
        staging_columns = (
            "load_id",
            "source_line",
            "dataset",
            *spec.columns,
        )

    copy_sql = f"COPY staging.{table} ({', '.join(staging_columns)}) FROM STDIN"

    with engine.begin() as connection:
        connection.execute(
            text(
                f"DELETE FROM staging.{table} "
                "WHERE load_id = :load_id"
            ),
            {"load_id": source_file_id},
        )

        driver_connection = connection.connection.driver_connection

        if driver_connection is None:
            raise RuntimeError("Conexao psycopg indisponivel para COPY")

        with driver_connection.cursor() as cursor:
            with cursor.copy(copy_sql) as copy:
                count = 0

                for source_line, row in iter_zip_rows(path, spec):
                    prefix: tuple[object, ...] = (
                        source_file_id,
                        source_line,
                    )

                    if table == "dominios":
                        prefix = (*prefix, spec.name)

                    copy.write_row((*prefix, *row))
                    count += 1

        connection.execute(
            text(
                """
                UPDATE ops.source_files
                   SET rows_read = :count,
                       rows_accepted = :count
                 WHERE id = :source_file_id
                """
            ),
            {
                "count": count,
                "source_file_id": source_file_id,
            },
        )

    logger.info("%s: %d linha(s) em staging", path.name, count)

    return count


def _merge_dataset(
    engine: Engine,
    dataset: str,
    source_file_ids: list[uuid.UUID],
    competencia: date,
) -> None:
    with engine.begin() as connection:
        if dataset in DOMAINS:
            _merge_domain(
                connection,
                dataset,
                source_file_ids,
            )

        elif dataset == "empresas":
            _merge_state_table(
                connection,
                _EMPRESAS,
                source_file_ids,
                competencia,
            )

        elif dataset == "estabelecimentos":
            _merge_state_table(
                connection,
                _ESTABELECIMENTOS,
                source_file_ids,
                competencia,
            )

            _merge_secondary_cnaes(
                connection,
                source_file_ids,
                competencia,
            )

        elif dataset == "simples":
            _merge_state_table(
                connection,
                _SIMPLES,
                source_file_ids,
                competencia,
            )

        elif dataset == "socios":
            _merge_socios(
                connection,
                source_file_ids,
                competencia,
            )

        else:
            raise ValueError(f"Merge nao implementado para {dataset}")


DOMAIN_TARGETS = {
    "cnaes": "ref.cnaes",
    "paises": "ref.paises",
    "municipios": "ref.municipios",
    "qualificacoes": "ref.qualificacoes_socios",
    "naturezas": "ref.naturezas_juridicas",
    "motivos": "ref.motivos_situacao",
}


def _merge_domain(
    connection: Connection,
    dataset: str,
    load_ids: list[uuid.UUID],
) -> None:
    target = DOMAIN_TARGETS[dataset]

    connection.execute(
        text(
            f"""
            INSERT INTO {target} (
                codigo,
                descricao,
                source_file_id,
                updated_at
            )
            SELECT DISTINCT ON (trim(codigo))
                   trim(codigo),
                   trim(descricao),
                   load_id,
                   now()
              FROM staging.dominios
             WHERE load_id = ANY(CAST(:load_ids AS uuid[]))
               AND dataset = :dataset
               AND nullif(trim(codigo), '') IS NOT NULL
             ORDER BY trim(codigo), source_line DESC
            ON CONFLICT (codigo) DO UPDATE
                SET descricao = EXCLUDED.descricao,
                    source_file_id = EXCLUDED.source_file_id,
                    updated_at = now()
            """
        ),
        {
            "load_ids": load_ids,
            "dataset": dataset,
        },
    )


@dataclass(frozen=True)
class StateTableSpec:
    dataset: str
    target: str
    history: str
    keys: tuple[str, ...]
    required_fields: tuple[str, ...]
    expressions: dict[str, str]


def _merge_state_table(
    connection: Connection,
    spec: StateTableSpec,
    load_ids: list[uuid.UUID],
    competencia: date,
) -> None:
    temp_table = f"merge_{spec.dataset}"

    selected = ",\n".join(
        f"{expression} AS {column}"
        for column, expression in spec.expressions.items()
    )

    state_columns = tuple(spec.expressions)

    hash_values = ", ".join(
        f"coalesce({column}::text, '')"
        for column in state_columns
    )

    key_join = " AND ".join(
        f"current.{key} = incoming.{key}"
        for key in spec.keys
    )

    conflict_keys = ", ".join(spec.keys)

    valid_condition = " AND ".join(
        f"{field} IS NOT NULL"
        for field in spec.required_fields
    )

    invalid_condition = " OR ".join(
        f"{field} IS NULL"
        for field in spec.required_fields
    )

    missing_fields = "concat_ws(', ', " + ", ".join(
        f"CASE WHEN {field} IS NULL THEN '{field}' END"
        for field in spec.required_fields
    ) + ")"

    data_columns = tuple(
        column
        for column in spec.expressions
        if column not in spec.keys
    )

    archived_columns = (
        *spec.keys,
        *data_columns,
        "row_hash",
        "primeira_observacao",
        "ultima_observacao",
        "source_file_id",
        "encerrado_na_observacao",
    )

    archive_select = ", ".join(
        ":competencia"
        if column == "encerrado_na_observacao"
        else f"current.{column}"
        for column in archived_columns
    )

    insert_columns = (
        *spec.keys,
        *data_columns,
        "row_hash",
        "primeira_observacao",
        "ultima_observacao",
        "source_file_id",
    )

    update_items = [
        *(
            f"{column} = EXCLUDED.{column}"
            for column in data_columns
        ),
        "row_hash = EXCLUDED.row_hash",
    ]

    updates = ",\n".join(update_items)

    #
    # Remove erros de validacao anteriores desses mesmos arquivos.
    #
    # Isso torna a reexecucao idempotente e evita criar o mesmo
    # load_error toda vez que uma carga for repetida.
    #
    connection.execute(
        text(
            """
            DELETE FROM ops.load_errors
             WHERE source_file_id = ANY(CAST(:load_ids AS uuid[]))
               AND error_code = 'REQUIRED_FIELD_MISSING'
            """
        ),
        {"load_ids": load_ids},
    )

    #
    # Normaliza os dados e registra linhas sem campos obrigatorios.
    #
    connection.execute(
        text(
            f"""
            WITH normalized AS (
                SELECT
                    {selected},
                    load_id AS source_file_id,
                    source_line
                  FROM staging.{spec.dataset}
                 WHERE load_id = ANY(CAST(:load_ids AS uuid[]))
            )
            INSERT INTO ops.load_errors (
                source_file_id,
                source_line,
                error_code,
                error_message
            )
            SELECT
                source_file_id,
                source_line,
                'REQUIRED_FIELD_MISSING',
                'Campo(s) obrigatorio(s) ausente(s): ' || {missing_fields}
              FROM normalized
             WHERE {invalid_condition}
            """
        ),
        {"load_ids": load_ids},
    )

    #
    # Corrige os contadores do arquivo.
    #
    # _stage_zip registra inicialmente tudo que conseguiu ler como accepted.
    # Aqui, depois da validacao, separamos accepted de rejected.
    #
    connection.execute(
        text(
            f"""
            WITH normalized AS (
                SELECT
                    {selected},
                    load_id AS source_file_id,
                    source_line
                  FROM staging.{spec.dataset}
                 WHERE load_id = ANY(CAST(:load_ids AS uuid[]))
            ),
            validation_counts AS (
                SELECT
                    source_file_id,
                    count(*) FILTER (
                        WHERE {valid_condition}
                    ) AS accepted,
                    count(*) FILTER (
                        WHERE {invalid_condition}
                    ) AS rejected
                  FROM normalized
                 GROUP BY source_file_id
            )
            UPDATE ops.source_files AS sf
               SET rows_accepted = validation_counts.accepted,
                   rows_rejected = validation_counts.rejected
              FROM validation_counts
             WHERE sf.id = validation_counts.source_file_id
            """
        ),
        {"load_ids": load_ids},
    )

    #
    # Somente linhas validas seguem para o merge.
    #
    incoming_query = f"""
        WITH normalized AS (
            SELECT
                {selected},
                load_id AS source_file_id,
                source_line
              FROM staging.{spec.dataset}
             WHERE load_id = ANY(CAST(:load_ids AS uuid[]))
        )
        SELECT DISTINCT ON ({conflict_keys})
               normalized.*,
               encode(
                   digest(
                       concat_ws(
                           chr(31),
                           {hash_values}
                       ),
                       'sha256'
                   ),
                   'hex'
               ) AS row_hash,
               CAST(:competencia AS date) AS primeira_observacao,
               CAST(:competencia AS date) AS ultima_observacao
          FROM normalized
         WHERE {valid_condition}
         ORDER BY {conflict_keys}, source_line DESC
    """

    upsert_clause = f"""
        ON CONFLICT ({conflict_keys}) DO UPDATE SET
            {updates},
            primeira_observacao = CASE
                WHEN {spec.target}.row_hash = EXCLUDED.row_hash
                THEN {spec.target}.primeira_observacao
                ELSE EXCLUDED.primeira_observacao
            END,
            ultima_observacao = GREATEST(
                {spec.target}.ultima_observacao,
                EXCLUDED.ultima_observacao
            ),
            source_file_id = EXCLUDED.source_file_id,
            updated_at = now()
    """

    target_is_empty = not connection.execute(
        text(
            f"""
            SELECT EXISTS (
                SELECT 1
                  FROM {spec.target}
                 LIMIT 1
            )
            """
        )
    ).scalar_one()

    if target_is_empty:
        connection.execute(
            text(
                f"""
                WITH incoming AS (
                    {incoming_query}
                )
                INSERT INTO {spec.target} (
                    {', '.join(insert_columns)}
                )
                SELECT
                    {', '.join(insert_columns)}
                  FROM incoming
                {upsert_clause}
                """
            ),
            {
                "load_ids": load_ids,
                "competencia": competencia,
            },
        )

        return

    connection.execute(
        text(f"DROP TABLE IF EXISTS {temp_table}")
    )

    connection.execute(
        text(
            f"""
            CREATE TEMP TABLE {temp_table}
            ON COMMIT DROP
            AS
            {incoming_query}
            """
        ),
        {
            "load_ids": load_ids,
            "competencia": competencia,
        },
    )

    connection.execute(
        text(
            f"""
            INSERT INTO {spec.history} (
                {', '.join(archived_columns)}
            )
            SELECT
                {archive_select}
              FROM {spec.target} current
              JOIN {temp_table} incoming
                ON {key_join}
             WHERE current.row_hash <> incoming.row_hash
               AND :competencia >= current.ultima_observacao
            ON CONFLICT DO NOTHING
            """
        ),
        {"competencia": competencia},
    )

    connection.execute(
        text(
            f"""
            INSERT INTO {spec.target} (
                {', '.join(insert_columns)}
            )
            SELECT
                {', '.join(insert_columns)}
              FROM {temp_table}
            {upsert_clause}
            """
        )
    )


def _merge_socios(
    connection: Connection,
    load_ids: list[uuid.UUID],
    competencia: date,
) -> None:
    normalized = _SOCIO_NORMALIZED_SELECT

    connection.execute(
        text(
            f"""
            WITH normalized AS (
                {normalized}
            ),
            hashed AS (
                SELECT
                    normalized.*,
                    encode(
                        digest(
                            concat_ws(
                                chr(31),
                                coalesce(cnpj_basico, ''),
                                coalesce(
                                    identificador_socio::text,
                                    ''
                                ),
                                coalesce(nome_socio, ''),
                                coalesce(cpf_cnpj_socio, ''),
                                coalesce(
                                    qualificacao_socio_codigo,
                                    ''
                                ),
                                coalesce(
                                    data_entrada_sociedade::text,
                                    ''
                                ),
                                coalesce(pais_codigo, ''),
                                coalesce(
                                    cpf_representante_legal,
                                    ''
                                ),
                                coalesce(
                                    nome_representante_legal,
                                    ''
                                ),
                                coalesce(
                                    qualificacao_representante_codigo,
                                    ''
                                ),
                                coalesce(
                                    faixa_etaria::text,
                                    ''
                                )
                            ),
                            'sha256'
                        ),
                        'hex'
                    ) AS socio_hash
                  FROM normalized
            )
            INSERT INTO cnpj.socios (
                socio_hash,
                cnpj_basico,
                identificador_socio,
                nome_socio,
                cpf_cnpj_socio,
                qualificacao_socio_codigo,
                data_entrada_sociedade,
                pais_codigo,
                cpf_representante_legal,
                nome_representante_legal,
                qualificacao_representante_codigo,
                faixa_etaria,
                primeira_observacao,
                ultima_observacao,
                source_file_id
            )
            SELECT DISTINCT ON (socio_hash)
                socio_hash,
                cnpj_basico,
                identificador_socio,
                nome_socio,
                cpf_cnpj_socio,
                qualificacao_socio_codigo,
                data_entrada_sociedade,
                pais_codigo,
                cpf_representante_legal,
                nome_representante_legal,
                qualificacao_representante_codigo,
                faixa_etaria,
                :competencia,
                :competencia,
                source_file_id
              FROM hashed
             WHERE cnpj_basico IS NOT NULL
               AND nome_socio IS NOT NULL
             ORDER BY socio_hash
            ON CONFLICT (socio_hash) DO UPDATE SET
                ultima_observacao = GREATEST(
                    cnpj.socios.ultima_observacao,
                    EXCLUDED.ultima_observacao
                ),
                source_file_id = EXCLUDED.source_file_id,
                updated_at = now()
            """
        ),
        {
            "load_ids": load_ids,
            "competencia": competencia,
        },
    )


def _merge_secondary_cnaes(
    connection: Connection,
    load_ids: list[uuid.UUID],
    competencia: date,
) -> None:
    connection.execute(
        text(
            """
            INSERT INTO cnpj.estabelecimentos_cnaes_secundarios (
                cnpj,
                cnae_codigo,
                primeira_observacao,
                ultima_observacao,
                source_file_id
            )
            SELECT DISTINCT
                   upper(
                       trim(
                           e.cnpj_basico
                           || e.cnpj_ordem
                           || e.cnpj_dv
                       )
                   ),
                   trim(cnae.codigo),
                   :competencia,
                   :competencia,
                   e.load_id
              FROM staging.estabelecimentos e
              CROSS JOIN LATERAL regexp_split_to_table(
                  coalesce(
                      e.cnaes_fiscais_secundarios,
                      ''
                  ),
                  ','
              ) AS cnae(codigo)
             WHERE e.load_id = ANY(CAST(:load_ids AS uuid[]))
               AND trim(cnae.codigo) ~ '^[0-9]{7}$'
            ON CONFLICT (cnpj, cnae_codigo) DO UPDATE SET
                ultima_observacao = GREATEST(
                    cnpj.estabelecimentos_cnaes_secundarios.ultima_observacao,
                    EXCLUDED.ultima_observacao
                ),
                source_file_id = EXCLUDED.source_file_id
            """
        ),
        {
            "load_ids": load_ids,
            "competencia": competencia,
        },
    )


def _complete_source_files(
    engine: Engine,
    dataset: str,
    source_file_ids: list[uuid.UUID],
) -> None:
    staging_table = "dominios" if dataset in DOMAINS else dataset

    with engine.begin() as connection:
        connection.execute(
            text(
                """
                UPDATE ops.source_files
                   SET status = 'completed',
                       loaded_at = now()
                 WHERE id = ANY(CAST(:load_ids AS uuid[]))
                """
            ),
            {"load_ids": source_file_ids},
        )

        connection.execute(
            text(
                f"""
                DELETE FROM staging.{staging_table}
                 WHERE load_id = ANY(CAST(:load_ids AS uuid[]))
                """
            ),
            {"load_ids": source_file_ids},
        )


def _complete_release(
    engine: Engine,
    release_id: uuid.UUID,
    loaded: int,
    skipped: int,
    rows_staged: int,
    staged_by_dataset: dict[str, list[uuid.UUID]],
) -> None:
    statistics = json.dumps(
        {
            "files_loaded": loaded,
            "files_skipped": skipped,
            "rows_staged": rows_staged,
            "datasets": sorted(staged_by_dataset),
            "complete_snapshot": False,
        }
    )

    with engine.begin() as connection:
        connection.execute(
            text(
                """
                UPDATE ops.data_releases
                   SET status = 'completed',
                       completed_at = now(),
                       statistics = CAST(:statistics AS jsonb)
                 WHERE id = :release_id
                """
            ),
            {
                "statistics": statistics,
                "release_id": release_id,
            },
        )


def _fail_release(
    engine: Engine,
    release_id: uuid.UUID,
    error: Exception,
) -> None:
    with engine.begin() as connection:
        connection.execute(
            text(
                """
                UPDATE ops.data_releases
                   SET status = 'failed',
                       completed_at = now(),
                       error_message = :error
                 WHERE id = :release_id
                """
            ),
            {
                "error": str(error)[:4000],
                "release_id": release_id,
            },
        )

        connection.execute(
            text(
                """
                UPDATE ops.source_files
                   SET status = 'failed',
                       error_message = :error
                 WHERE release_id = :release_id
                   AND status = 'loading'
                """
            ),
            {
                "error": str(error)[:4000],
                "release_id": release_id,
            },
        )


def _clean(column: str) -> str:
    return f"nullif(trim({column}), '')"


def _upper(column: str) -> str:
    return f"upper({_clean(column)})"


def _date(column: str) -> str:
    return (
        f"CASE WHEN trim(coalesce({column}, '')) ~ '^[0-9]{{8}}$' "
        f"AND trim({column}) <> '00000000' "
        f"THEN to_date(trim({column}), 'YYYYMMDD') END"
    )


def _smallint(column: str) -> str:
    return (
        f"CASE WHEN trim(coalesce({column}, '')) ~ '^[0-9]+$' "
        f"THEN trim({column})::smallint END"
    )


_EMPRESAS = StateTableSpec(
    dataset="empresas",
    target="cnpj.empresas",
    history="cnpj.empresas_historico",
    keys=("cnpj_basico",),
    required_fields=(
        "cnpj_basico",
        "razao_social",
    ),
    expressions={
        "cnpj_basico": _upper("cnpj_basico"),
        "razao_social": _clean("razao_social"),
        "natureza_juridica_codigo": _clean("natureza_juridica"),
        "qualificacao_responsavel_codigo": _clean("qualificacao_responsavel"),
        "capital_social": (
            "CASE WHEN replace(trim(coalesce(capital_social, '')), ',', '.') "
            "~ '^[0-9]+([.][0-9]+)?$' "
            "THEN replace(trim(capital_social), ',', '.')::numeric END"
        ),
        "porte_empresa": _clean("porte_empresa"),
        "ente_federativo_responsavel": _clean(
            "ente_federativo_responsavel"
        ),
    },
)


_ESTABELECIMENTOS = StateTableSpec(
    dataset="estabelecimentos",
    target="cnpj.estabelecimentos",
    history="cnpj.estabelecimentos_historico",
    keys=("cnpj",),
    required_fields=("cnpj",),
    expressions={
        "cnpj": "upper(trim(cnpj_basico || cnpj_ordem || cnpj_dv))",
        "cnpj_basico": _upper("cnpj_basico"),
        "cnpj_ordem": _upper("cnpj_ordem"),
        "cnpj_dv": _clean("cnpj_dv"),
        "identificador_matriz_filial": _smallint(
            "identificador_matriz_filial"
        ),
        "nome_fantasia": _clean("nome_fantasia"),
        "situacao_cadastral": _clean("situacao_cadastral"),
        "data_situacao_cadastral": _date(
            "data_situacao_cadastral"
        ),
        "motivo_situacao_cadastral_codigo": _clean(
            "motivo_situacao_cadastral"
        ),
        "nome_cidade_exterior": _clean(
            "nome_cidade_exterior"
        ),
        "pais_codigo": _clean("pais"),
        "data_inicio_atividade": _date(
            "data_inicio_atividade"
        ),
        "cnae_fiscal_principal_codigo": _clean(
            "cnae_fiscal_principal"
        ),
        "tipo_logradouro": _clean("tipo_logradouro"),
        "logradouro": _clean("logradouro"),
        "numero": _clean("numero"),
        "complemento": _clean("complemento"),
        "bairro": _clean("bairro"),
        "cep": _clean("cep"),
        "uf": _upper("uf"),
        "municipio_codigo": _clean("municipio"),
        "ddd_1": _clean("ddd_1"),
        "telefone_1": _clean("telefone_1"),
        "ddd_2": _clean("ddd_2"),
        "telefone_2": _clean("telefone_2"),
        "ddd_fax": _clean("ddd_fax"),
        "fax": _clean("fax"),
        "correio_eletronico": (
            "lower(" + _clean("correio_eletronico") + ")"
        ),
        "situacao_especial": _clean("situacao_especial"),
        "data_situacao_especial": _date(
            "data_situacao_especial"
        ),
    },
)


_SIMPLES = StateTableSpec(
    dataset="simples",
    target="cnpj.simples",
    history="cnpj.simples_historico",
    keys=("cnpj_basico",),
    required_fields=("cnpj_basico",),
    expressions={
        "cnpj_basico": _upper("cnpj_basico"),
        "opcao_simples": (
            "CASE upper(trim(opcao_simples)) "
            "WHEN 'S' THEN true "
            "WHEN 'N' THEN false END"
        ),
        "data_opcao_simples": _date("data_opcao_simples"),
        "data_exclusao_simples": _date(
            "data_exclusao_simples"
        ),
        "opcao_mei": (
            "CASE upper(trim(opcao_mei)) "
            "WHEN 'S' THEN true "
            "WHEN 'N' THEN false END"
        ),
        "data_opcao_mei": _date("data_opcao_mei"),
        "data_exclusao_mei": _date("data_exclusao_mei"),
    },
)


_SOCIO_NORMALIZED_SELECT = f"""
    SELECT {_upper('cnpj_basico')} AS cnpj_basico,
           {_smallint('identificador_socio')} AS identificador_socio,
           {_clean('nome_socio')} AS nome_socio,
           {_clean('cpf_cnpj_socio')} AS cpf_cnpj_socio,
           {_clean('qualificacao_socio')} AS qualificacao_socio_codigo,
           {_date('data_entrada_sociedade')} AS data_entrada_sociedade,
           {_clean('pais')} AS pais_codigo,
           {_clean('representante_legal')} AS cpf_representante_legal,
           {_clean('nome_representante')} AS nome_representante_legal,
           {_clean('qualificacao_representante_legal')}
               AS qualificacao_representante_codigo,
           {_smallint('faixa_etaria')} AS faixa_etaria,
           load_id AS source_file_id
      FROM staging.socios
     WHERE load_id = ANY(CAST(:load_ids AS uuid[]))
"""