import argparse
import json
import logging
import time
from pathlib import Path

from stefania_pipeline.cnpj_ingestion import get_cnpj_status, ingest_cnpj_directory
from stefania_pipeline.config import get_settings
from stefania_pipeline.db import create_db_engine, database_is_ready
from stefania_pipeline.pipeline import run_pipeline


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Pipeline de dados do Projeto Stefania")
    subparsers = parser.add_subparsers(dest="command", required=True)

    for command in ("ingest", "watch"):
        command_parser = subparsers.add_parser(command)
        command_parser.add_argument("--input-dir", type=Path, default=Path("data/inbox"))
    watch = subparsers.choices["watch"]
    watch.add_argument("--interval", type=int, default=None)

    subparsers.add_parser("health")
    subparsers.add_parser("status-cnpj")
    cnpj_parser = subparsers.add_parser("ingest-cnpj")
    cnpj_parser.add_argument("--input-dir", type=Path, default=Path("data/inbox"))
    return parser


def main() -> None:
    args = build_parser().parse_args()
    settings = get_settings()
    logging.basicConfig(
        level=settings.log_level.upper(),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    engine = create_db_engine()

    if args.command == "health":
        raise SystemExit(0 if database_is_ready(engine) else 1)
    if args.command == "status-cnpj":
        print(json.dumps(get_cnpj_status(engine), ensure_ascii=False, indent=2))
        return
    if args.command == "ingest":
        run_pipeline(engine, args.input_dir)
        return
    if args.command == "ingest-cnpj":
        results = ingest_cnpj_directory(engine, args.input_dir)
        for result in results:
            logging.info(
                "Competencia %s: %d arquivo(s), %d linha(s), datasets=%s",
                result.competencia.strftime("%Y-%m"),
                result.files_loaded,
                result.rows_staged,
                ",".join(result.datasets),
            )
        return

    interval = args.interval or settings.pipeline_poll_interval
    while True:
        try:
            run_pipeline(engine, args.input_dir)
        except Exception:
            logging.exception("Ciclo de ingestao falhou; nova tentativa em %ds", interval)
        time.sleep(interval)


if __name__ == "__main__":
    main()
