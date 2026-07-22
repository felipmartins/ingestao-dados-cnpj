from logging.config import fileConfig

from alembic import context
from sqlalchemy import engine_from_config, pool

from stefania_pipeline.config import get_settings
from stefania_pipeline.models import Base

config = context.config
config.set_main_option("sqlalchemy.url", get_settings().database_url)
if config.config_file_name is not None:
    fileConfig(config.config_file_name)

target_metadata = Base.metadata

# O modelo CNPJ e grande e usa recursos PostgreSQL especificos (UNLOGGED, views e extensoes).
# Ele e mantido por migracoes SQL explicitas, portanto nao deve ser removido por autogenerate.
EXPLICIT_SCHEMAS = {"analytics", "cnpj", "ref", "staging"}
EXPLICIT_OPS_TABLES = {"data_releases", "load_errors", "source_files"}


def include_name(name: str | None, type_: str, parent_names: dict[str, str | None]) -> bool:
    if type_ == "schema":
        return name not in EXPLICIT_SCHEMAS
    schema = parent_names.get("schema_name")
    if schema in EXPLICIT_SCHEMAS:
        return False
    if type_ == "table" and schema == "ops" and name in EXPLICIT_OPS_TABLES:
        return False
    return True


def run_migrations_offline() -> None:
    context.configure(
        url=config.get_main_option("sqlalchemy.url"),
        target_metadata=target_metadata,
        literal_binds=True,
        dialect_opts={"paramstyle": "named"},
        include_schemas=True,
        include_name=include_name,
    )
    with context.begin_transaction():
        context.run_migrations()


def run_migrations_online() -> None:
    connectable = engine_from_config(
        config.get_section(config.config_ini_section, {}),
        prefix="sqlalchemy.",
        poolclass=pool.NullPool,
    )
    with connectable.connect() as connection:
        context.configure(
            connection=connection,
            target_metadata=target_metadata,
            include_schemas=True,
            include_name=include_name,
        )
        with context.begin_transaction():
            context.run_migrations()


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()
