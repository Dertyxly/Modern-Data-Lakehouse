from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="TRINO_", extra="ignore")

    host: str = "localhost"
    port: int = 8080
    user: str = "api_reader"
    catalog: str = "iceberg"
    schema_name: str = "gold"


settings = Settings()