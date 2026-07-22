import logging
from datetime import UTC, datetime
from pathlib import Path

from sqlalchemy import Engine

from stefania_pipeline.db import session_scope
from stefania_pipeline.extractors import discover_files, extract_records
from stefania_pipeline.loader import load_record
from stefania_pipeline.models import IngestionRun
from stefania_pipeline.transform import transform_record

logger = logging.getLogger(__name__)


def run_pipeline(engine: Engine, input_dir: Path) -> IngestionRun:
    input_dir = input_dir.resolve()
    if not input_dir.is_dir():
        raise ValueError(f"Diretorio de entrada inexistente: {input_dir}")

    with session_scope(engine) as session:
        run = IngestionRun()
        session.add(run)
        session.flush()
        run_id = run.id

    files_processed = 0
    records_loaded = 0
    try:
        with session_scope(engine) as session:
            for path in discover_files(input_dir):
                source_name = path.relative_to(input_dir).as_posix()
                logger.info("Processando %s", source_name)
                for source_row, raw_record in extract_records(path):
                    if load_record(
                        session,
                        run_id=run_id,
                        source_name=source_name,
                        source_row=source_row,
                        payload=transform_record(raw_record),
                    ):
                        records_loaded += 1
                files_processed += 1
    except Exception as error:
        logger.exception("Falha na ingestao")
        with session_scope(engine) as session:
            failed_run = session.get(IngestionRun, run_id)
            if failed_run is not None:
                failed_run.status = "failed"
                failed_run.error_message = str(error)[:4000]
                failed_run.finished_at = datetime.now(UTC)
        raise

    with session_scope(engine) as session:
        completed_run = session.get(IngestionRun, run_id)
        if completed_run is None:
            raise RuntimeError(f"Execucao de ingestao nao encontrada: {run_id}")
        completed_run.files_processed = files_processed
        completed_run.records_loaded = records_loaded
        completed_run.status = "completed"
        completed_run.finished_at = datetime.now(UTC)
        logger.info(
            "Ingestao concluida: %d arquivo(s), %d novo(s) registro(s)",
            files_processed,
            records_loaded,
        )
        return completed_run
