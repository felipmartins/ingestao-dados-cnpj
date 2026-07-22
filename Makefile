.PHONY: setup up down logs ingest ingest-cnpj status-cnpj test lint migrate

setup:
	cp -n .env.example .env || true
	mkdir -p data/inbox

up: setup
	docker compose up --build -d

down:
	docker compose down

logs:
	docker compose logs -f pipeline

ingest:
	docker compose run --rm pipeline ingest --input-dir /data/inbox

ingest-cnpj:
	docker compose run --rm --build pipeline ingest-cnpj --input-dir /data/inbox

status-cnpj:
	docker compose run --rm pipeline status-cnpj

migrate:
	docker compose run --rm --entrypoint alembic pipeline upgrade head

test:
	python -m pytest

lint:
	python -m ruff check .
	python -m mypy src
