"""Configuration helpers for the analytics API service."""

from __future__ import annotations

from functools import lru_cache
import os

from pydantic import BaseModel, Field
from sqlalchemy import URL


def _build_default_dsn() -> str:
    env_dsn = os.getenv("ANALYTICS_DATABASE_DSN")
    if env_dsn:
        return env_dsn

    values: dict[str, str] = {}
    missing = []
    for name in (
        "POSTGRES_HOST",
        "POSTGRES_PORT",
        "POSTGRES_DB",
        "POSTGRES_USER",
        "POSTGRES_PASSWORD",
    ):
        value = os.getenv(name)
        if not value:
            missing.append(name)
        else:
            values[name] = value

    if missing:
        raise RuntimeError(
            f"Missing required environment variables: {', '.join(missing)}"
        )

    return URL.create(
        drivername="postgresql+asyncpg",
        username=values["POSTGRES_USER"],
        password=values["POSTGRES_PASSWORD"],
        host=values["POSTGRES_HOST"],
        port=int(values["POSTGRES_PORT"]),
        database=values["POSTGRES_DB"],
    ).render_as_string(hide_password=False)


class Settings(BaseModel):
    """Runtime configuration sourced from environment variables."""

    database_dsn: str = Field(default_factory=_build_default_dsn)
    sparql_endpoint: str = Field(
        default_factory=lambda: os.getenv(
            "ANALYTICS_SPARQL_ENDPOINT",
            "http://virtuoso:8890/sparql",
        )
    )
    sparql_user: str | None = Field(
        default_factory=lambda: os.getenv("ANALYTICS_SPARQL_USER")
    )
    sparql_password: str | None = Field(
        default_factory=lambda: os.getenv("ANALYTICS_SPARQL_PASSWORD")
    )
    allowed_origins: list[str] = Field(
        default_factory=lambda: os.getenv(
            "ANALYTICS_ALLOWED_ORIGINS",
            "http://localhost:3000",
        ).split(",")
    )
    sparql_timeout_seconds: int = Field(
        default_factory=lambda: int(os.getenv("ANALYTICS_SPARQL_TIMEOUT", "20"))
    )
    result_cache_ttl_seconds: int = Field(
        default_factory=lambda: int(os.getenv("ANALYTICS_RESULT_CACHE_TTL", "300")),
        ge=0,
    )
    admin_token: str | None = Field(
        default_factory=lambda: os.getenv("ANALYTICS_ADMIN_TOKEN")
    )
    admin_rate_limit_seconds: float = Field(
        default_factory=lambda: float(
            os.getenv("ANALYTICS_ADMIN_RATE_LIMIT_SECONDS", "5")
        ),
        ge=0,
    )


@lru_cache
def get_settings() -> Settings:
    """Return cached settings instance."""

    return Settings()


settings = get_settings()
