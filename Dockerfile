FROM python:3.12-slim AS runtime

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

COPY pyproject.toml README.md ./
COPY src ./src
COPY alembic.ini ./
COPY migrations ./migrations

RUN pip install --upgrade pip && pip install .

RUN useradd --create-home --uid 10001 pipeline
USER pipeline

ENTRYPOINT ["stefania-pipeline"]
CMD ["watch", "--input-dir", "/data/inbox"]
