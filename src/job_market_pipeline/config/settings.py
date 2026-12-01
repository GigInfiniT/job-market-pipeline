import json
from functools import lru_cache
from typing import Annotated

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, NoDecode, SettingsConfigDict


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

    # Job search configuration
    countries: Annotated[list[str], NoDecode] = Field(
        default=["gb", "us", "ca"],
        min_length=1,
    )
    roles: Annotated[list[str], NoDecode] = Field(
        default=[
            "data engineer",
            "data analyst",
            "analytics engineer",
        ],
        min_length=1
    )
    results_per_page: int = Field(default=50, ge=1)
    max_pages: int | None = Field(default=5, ge=1)

    @field_validator("countries", "roles", mode="before")
    @classmethod
    def parse_str_list(cls, value: object) -> object:
        if isinstance(value, str):
            raw = value.strip()

            if raw.startswith("["):
                return json.loads(raw)

            return [
                item.strip()
                for item in raw.split(",")
                if item.strip()
            ]

        return value

    # Configure local .env loading.
    model_config = SettingsConfigDict(
        env_file=".env", env_file_encoding="utf-8", case_sensitive=False, extra="ignore"
    )


@lru_cache
def get_settings() -> Settings:
    """
    Return the application's validated settings.

    The settings object is created once and reused on subsequent calls.
    """
    return Settings()
