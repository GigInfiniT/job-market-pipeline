from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """
    Application configuration loaded from environment variables.
    """

    # Adzuna API configuration
    api_base_url: str
    adzuna_app_id: str
    adzuna_app_key: str

    # PostgreSQL database configuration
    db_host: str
    db_port: int
    db_name: str
    db_user: str
    db_password: str

    # Configure local .env loading.
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore"
    )


@lru_cache
def get_settings() -> Settings:
    """
    Return the application's validated settings.

    The settings object is created once and reused on subsequent calls.
    """
    return Settings()
