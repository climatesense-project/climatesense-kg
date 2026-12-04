"""Tests for analytics SQL result caching."""

import asyncio
import importlib
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, Mock

import pytest


def _query_result(rows: list[dict[str, object]]) -> Mock:
    result = Mock()
    result.mappings.return_value.all.return_value = rows
    return result


def _query_cache(monkeypatch: pytest.MonkeyPatch) -> Any:
    for name, value in {
        "POSTGRES_HOST": "localhost",
        "POSTGRES_PORT": "5432",
        "POSTGRES_DB": "test",
        "POSTGRES_USER": "test",
        "POSTGRES_PASSWORD": "test",
    }.items():
        monkeypatch.setenv(name, value)
    return importlib.import_module("services.analytics_api.services.query_cache")


def test_result_cache_distinguishes_bound_parameters(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    query_cache = _query_cache(monkeypatch)
    sql = importlib.import_module("services.analytics_api.services.sql")
    cache = query_cache.SQL_RESULT_CACHE
    cache.clear()
    session = Mock()
    session.execute = AsyncMock(
        side_effect=[
            _query_result([{"error_count": 1}]),
            _query_result([{"error_count": 2}]),
        ]
    )

    first = asyncio.run(
        sql.run_query(session, "pipeline", "stages_error_types.sql", {"limit": 1})
    )
    second = asyncio.run(
        sql.run_query(session, "pipeline", "stages_error_types.sql", {"limit": 2})
    )
    cached_first = asyncio.run(
        sql.run_query(session, "pipeline", "stages_error_types.sql", {"limit": 1})
    )

    assert first == [{"error_count": 1}]
    assert second == [{"error_count": 2}]
    assert cached_first == first
    assert session.execute.await_count == 2


def test_expired_sql_result_is_refreshed(monkeypatch: pytest.MonkeyPatch) -> None:
    query_cache = _query_cache(monkeypatch)
    sql = importlib.import_module("services.analytics_api.services.sql")
    cache = query_cache.SQL_RESULT_CACHE
    cache.clear()
    monkeypatch.setattr(
        query_cache,
        "settings",
        SimpleNamespace(result_cache_ttl_seconds=10),
    )
    session = Mock()
    session.execute = AsyncMock(
        side_effect=[
            _query_result([{"error_count": 1}]),
            _query_result([{"error_count": 2}]),
        ]
    )

    first = asyncio.run(sql.run_query(session, "pipeline", "stages_error_types.sql"))
    cache_key = cache.result_key("pipeline", "stages_error_types.sql", None)
    inserted_at, rows = cache._results[cache_key]
    cache._results[cache_key] = (inserted_at - 11, rows)
    refreshed = asyncio.run(
        sql.run_query(session, "pipeline", "stages_error_types.sql")
    )

    assert first == [{"error_count": 1}]
    assert refreshed == [{"error_count": 2}]
    assert session.execute.await_count == 2


def test_clear_discards_in_flight_query_result(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    query_cache = _query_cache(monkeypatch)
    sql = importlib.import_module("services.analytics_api.services.sql")
    cache = query_cache.SQL_RESULT_CACHE

    async def run_race() -> list[dict[str, object]]:
        cache.clear()
        query_started = asyncio.Event()
        release_query = asyncio.Event()

        async def delayed_result(*_args: object) -> Mock:
            query_started.set()
            await release_query.wait()
            return _query_result([{"error_count": 1}])

        session = Mock()
        session.execute = AsyncMock(side_effect=delayed_result)
        task = asyncio.create_task(
            sql.run_query(session, "pipeline", "stages_error_types.sql")
        )

        await query_started.wait()
        cache.clear()
        release_query.set()
        return await task

    result = asyncio.run(run_race())

    assert result == [{"error_count": 1}]
    assert cache.stats()["entry_count"] == 0
