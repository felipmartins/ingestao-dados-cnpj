from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Configuracao carregada de variaveis de ambiente e, localmente, de .env."""

    database_url: str = "postgresql+psycopg://stefania:stefania_local@localhost:5432/datawarehouse"
    pipeline_poll_interval: int = 30
    log_level: str = "INFO"

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")


@lru_cache
def get_settings() -> Settings:
    return Settings()
