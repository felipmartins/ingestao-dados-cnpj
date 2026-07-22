"""Cria schemas operacionais e tabela generica de ingestao."""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0001"
down_revision: str | None = None
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.execute("CREATE SCHEMA IF NOT EXISTS ops")
    op.execute("CREATE SCHEMA IF NOT EXISTS raw")
    op.create_table(
        "ingestion_runs",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("started_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("finished_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("status", sa.String(length=20), nullable=False),
        sa.Column("files_processed", sa.Integer(), nullable=False),
        sa.Column("records_loaded", sa.Integer(), nullable=False),
        sa.Column("error_message", sa.Text(), nullable=True),
        sa.PrimaryKeyConstraint("id"),
        schema="ops",
    )
    op.create_table(
        "ingested_records",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False),
        sa.Column("run_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("source_name", sa.String(length=500), nullable=False),
        sa.Column("source_row", sa.Integer(), nullable=False),
        sa.Column("checksum", sa.String(length=64), nullable=False),
        sa.Column("payload", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("ingested_at", sa.DateTime(timezone=True), nullable=False),
        sa.ForeignKeyConstraint(["run_id"], ["ops.ingestion_runs.id"]),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("source_name", "source_row", "checksum", name="uq_record_source"),
        schema="raw",
    )
    op.create_index("ix_raw_ingested_records_run_id", "ingested_records", ["run_id"], schema="raw")
    op.create_index(
        "ix_raw_ingested_records_source_name", "ingested_records", ["source_name"], schema="raw"
    )
    op.create_index(
        "ix_raw_ingested_records_ingested_at", "ingested_records", ["ingested_at"], schema="raw"
    )


def downgrade() -> None:
    op.drop_table("ingested_records", schema="raw")
    op.drop_table("ingestion_runs", schema="ops")
    op.execute("DROP SCHEMA IF EXISTS raw")
    op.execute("DROP SCHEMA IF EXISTS ops")
