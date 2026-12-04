"""The pipeline metrics SQL queries run against the live schema and view."""

from __future__ import annotations

import asyncio
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
import importlib
import json
import os
from typing import Any

import pytest
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from climatesense_kg.database import Database

pytestmark = pytest.mark.skipif(
    not os.getenv("TEST_POSTGRES_DB"),
    reason="TEST_POSTGRES_DB does not name a disposable PostgreSQL database",
)

_NOW = datetime(2026, 12, 4, 12, 0, tzinfo=UTC)


@pytest.fixture
def database(monkeypatch: pytest.MonkeyPatch) -> Iterator[Database]:
    for name, value in {
        "POSTGRES_HOST": os.getenv("TEST_POSTGRES_HOST", "localhost"),
        "POSTGRES_PORT": os.getenv("TEST_POSTGRES_PORT", "5432"),
        "POSTGRES_DB": os.environ["TEST_POSTGRES_DB"],
        "POSTGRES_USER": os.getenv("TEST_POSTGRES_USER", "postgres"),
        "POSTGRES_PASSWORD": os.getenv("TEST_POSTGRES_PASSWORD", ""),
    }.items():
        monkeypatch.setenv(name, value)
    database = Database.from_environment()
    with database.pool.connection() as connection:
        connection.execute("TRUNCATE document_extractions, enrichment_results CASCADE")
    yield database
    database.close()


def _seed_extraction(
    database: Database,
    document_key: str,
    requested_url: str,
    status: str,
    *,
    failure_category: str | None = None,
    http_status: int | None = None,
    error_type: str | None = None,
    retry_at: datetime | None = None,
    updated_at: datetime,
) -> None:
    with database.pool.connection() as connection:
        connection.execute(
            """
            INSERT INTO document_extractions (
                document_key, requested_url, extractor_version, input_hash,
                config_hash, status, retry_at, failure_category, http_status,
                error_type, request_attempted, updated_at
            )
            VALUES (%s, %s, '1', 'input', 'config', %s, %s, %s, %s, %s, TRUE, %s)
            """,
            (
                document_key,
                requested_url,
                status,
                retry_at,
                failure_category,
                http_status,
                error_type,
                updated_at,
            ),
        )


def _seed_enrichment(
    database: Database,
    subject_key: str,
    status: str,
    payload: dict[str, Any],
    *,
    retry_at: datetime | None = None,
    updated_at: datetime,
) -> None:
    with database.pool.connection() as connection:
        connection.execute(
            """
            INSERT INTO enrichment_results (
                enricher, subject_key, enricher_version, input_hash,
                config_hash, status, retry_at, payload, updated_at
            )
            VALUES ('cards', %s, '2', 'input', 'config', %s, %s, %s, %s)
            """,
            (subject_key, status, retry_at, json.dumps(payload), updated_at),
        )


@pytest.fixture
def results(database: Database) -> Database:
    two_hours_before = _NOW - timedelta(hours=2)
    three_days_before = _NOW - timedelta(days=3)
    _seed_extraction(
        database,
        "ok-a",
        "https://aaa.example/a1",
        "success",
        updated_at=two_hours_before,
    )
    _seed_extraction(
        database,
        "retry-a1",
        "https://aaa.example/a2",
        "retryable_failure",
        failure_category="transient",
        http_status=429,
        error_type="http",
        retry_at=_NOW + timedelta(hours=1),
        updated_at=two_hours_before,
    )
    _seed_extraction(
        database,
        "retry-a2",
        "https://aaa.example/a3",
        "retryable_failure",
        failure_category="transient",
        http_status=429,
        error_type="http",
        retry_at=_NOW + timedelta(hours=2),
        updated_at=two_hours_before,
    )
    _seed_extraction(
        database,
        "gone",
        "notaurl",
        "permanent_failure",
        failure_category="permanent",
        http_status=404,
        error_type="http",
        updated_at=three_days_before,
    )
    _seed_extraction(
        database,
        "ok-b",
        "https://bbb.example/b1",
        "success",
        updated_at=two_hours_before,
    )
    _seed_enrichment(
        database, "subject-ok", "success", {"value": "3_5"}, updated_at=two_hours_before
    )
    _seed_enrichment(
        database,
        "subject-failed",
        "retryable_failure",
        {"error_type": "classifier_error", "failure_category": "transient"},
        retry_at=_NOW + timedelta(minutes=30),
        updated_at=two_hours_before,
    )
    return database


def _run_query(query_name: str, **params: object) -> list[dict[str, Any]]:
    query_registry = importlib.import_module("analytics_api.services.query_registry")
    sql = importlib.import_module("analytics_api.services.sql")
    engine = create_async_engine(
        "postgresql+asyncpg://"
        f"{os.environ['POSTGRES_USER']}:{os.environ['POSTGRES_PASSWORD']}"
        f"@{os.environ['POSTGRES_HOST']}:{os.environ['POSTGRES_PORT']}"
        f"/{os.environ['POSTGRES_DB']}"
    )
    sessions = async_sessionmaker(engine)

    async def execute() -> list[dict[str, Any]]:
        try:
            async with sessions() as session:
                return await sql.run_query(
                    session, query_registry.SQL_QUERIES[query_name], params
                )
        finally:
            await engine.dispose()

    return asyncio.run(execute())


def test_domain_failures_groups_extraction_failures_by_url_host(
    results: Database,
) -> None:
    rows = _run_query(
        "domain_failures", stage_name=None, from_ts=None, to_ts=None, limit=50
    )

    assert rows == [
        {
            "stage_name": "document.extract",
            "stage_version": "1",
            "status": "retryable_failure",
            "domain": "aaa.example",
            "failure_count": 2,
        },
        {
            "stage_name": "document.extract",
            "stage_version": "1",
            "status": "permanent_failure",
            "domain": "unknown",
            "failure_count": 1,
        },
    ]


def test_success_rate_reports_per_stage_ratio(results: Database) -> None:
    rows = _run_query("success_rate", stage_name=None, from_ts=None, to_ts=None)

    assert [(row["stage_name"], row["success_rate_percent"]) for row in rows] == [
        ("cards", 50.0),
        ("document.extract", 40.0),
    ]
    extract = rows[1]
    assert extract["total_results"] == 5
    assert extract["successful"] == 2
    assert extract["failed"] == 3


def test_error_types_group_by_payload_fields(results: Database) -> None:
    rows = _run_query(
        "error_types", stage_name=None, from_ts=None, to_ts=None, limit=200
    )

    assert [
        (
            row["stage_name"],
            row["status"],
            row["error_type"],
            row["failure_category"],
            row["http_status"],
            row["error_count"],
        )
        for row in rows
    ] == [
        ("document.extract", "retryable_failure", "http", "transient", 429, 2),
        ("cards", "retryable_failure", "classifier_error", "transient", None, 1),
        ("document.extract", "permanent_failure", "http", "permanent", 404, 1),
    ]


def test_retry_queue_orders_by_next_retry_last_without_one(results: Database) -> None:
    rows = _run_query(
        "retry_queue", stage_name=None, from_ts=None, to_ts=None, limit=200
    )

    assert [
        (row["stage_name"], row["status"], row["next_retry_at"]) for row in rows
    ] == [
        ("cards", "retryable_failure", _NOW + timedelta(minutes=30)),
        ("document.extract", "retryable_failure", _NOW + timedelta(hours=1)),
        ("document.extract", "permanent_failure", None),
    ]


def test_recent_activity_respects_the_time_window(results: Database) -> None:
    rows = _run_query(
        "recent_activity",
        stage_name=None,
        from_ts=_NOW - timedelta(hours=3),
        to_ts=None,
        limit=200,
    )

    assert [(row["stage_name"], row["recent_results"]) for row in rows] == [
        ("document.extract", 4),
        ("cards", 2),
    ]
    extract = rows[0]
    assert extract["successful"] == 2
    assert extract["failed"] == 2
    assert extract["earliest"] == _NOW - timedelta(hours=2)
    assert extract["latest"] == _NOW - timedelta(hours=2)
