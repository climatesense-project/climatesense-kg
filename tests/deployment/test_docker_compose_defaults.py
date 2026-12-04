"""Assertions for service-to-service Docker Compose defaults."""

from pathlib import Path
from typing import Any

import yaml

_REPOSITORY_ROOT = Path(__file__).parents[2]
_COMPOSE_PATH = _REPOSITORY_ROOT / "docker" / "docker-compose.yml"
_QLEVER_COMPOSE_PATH = _REPOSITORY_ROOT / "docker" / "docker-compose.qlever.yml"
_VIRTUOSO_COMPOSE_PATH = _REPOSITORY_ROOT / "docker" / "docker-compose.virtuoso.yml"


def _compose_services(path: Path) -> dict[str, dict[str, Any]]:
    compose = yaml.safe_load(path.read_text())
    return compose["services"]


def test_pipeline_requires_reachable_factors_api_url() -> None:
    pipeline_environment = _compose_services(_COMPOSE_PATH)["pipeline"]["environment"]

    assert pipeline_environment["CIMPLE_FACTORS_API_URL"] == (
        "${CIMPLE_FACTORS_API_URL:?CIMPLE_FACTORS_API_URL must point to a Factors API "
        "reachable from the pipeline container}"
    )


def test_pipeline_requires_factors_api_key() -> None:
    pipeline_environment = _compose_services(_COMPOSE_PATH)["pipeline"]["environment"]

    assert pipeline_environment["CIMPLE_FACTORS_API_KEY"] == (
        "${CIMPLE_FACTORS_API_KEY:?CIMPLE_FACTORS_API_KEY must contain a valid "
        "Factors API key}"
    )


def test_service_clients_use_postgres_container_port() -> None:
    services = _compose_services(_COMPOSE_PATH)

    assert services["pipeline"]["environment"]["POSTGRES_PORT"] == "5432"
    assert services["analytics-api"]["environment"]["POSTGRES_PORT"] == "5432"


def test_services_share_durable_postgres_database_default() -> None:
    services = _compose_services(_COMPOSE_PATH)

    assert services["postgres"]["environment"]["POSTGRES_DB"] == (
        "${POSTGRES_DB:-climatesense}"
    )
    assert services["pipeline"]["environment"]["POSTGRES_DB"] == (
        "${POSTGRES_DB:-climatesense}"
    )
    assert services["analytics-api"]["environment"]["POSTGRES_DB"] == (
        "${POSTGRES_DB:-climatesense}"
    )


def test_qlever_stack_defaults_the_analytics_endpoint_to_qlever() -> None:
    environment = _compose_services(_QLEVER_COMPOSE_PATH)["analytics-api"][
        "environment"
    ]

    assert environment["ANALYTICS_SPARQL_ENDPOINT"] == (
        "${ANALYTICS_SPARQL_ENDPOINT:-${QLEVER_ENDPOINT:-http://qlever:7019}}"
    )


def test_virtuoso_stack_defaults_the_analytics_endpoint_to_virtuoso() -> None:
    environment = _compose_services(_VIRTUOSO_COMPOSE_PATH)["analytics-api"][
        "environment"
    ]

    assert environment["ANALYTICS_SPARQL_ENDPOINT"] == (
        "${ANALYTICS_SPARQL_ENDPOINT:-http://virtuoso:8890/sparql}"
    )
