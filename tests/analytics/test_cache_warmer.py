"""Tests for the analytics cache refresh service."""

import asyncio
from contextlib import asynccontextmanager
import importlib
import json
from typing import Any
from unittest.mock import AsyncMock, Mock

import pytest
import requests


class EmptyBindingsResponse:
    """Minimal SPARQL response whose result set is empty."""

    def raise_for_status(self) -> None:
        return None

    def json(self) -> dict[str, Any]:
        return {"results": {"bindings": []}}


def _modules(monkeypatch: pytest.MonkeyPatch) -> Any:
    for name, value in {
        "POSTGRES_HOST": "localhost",
        "POSTGRES_PORT": "5432",
        "POSTGRES_DB": "test",
        "POSTGRES_USER": "test",
        "POSTGRES_PASSWORD": "test",
    }.items():
        monkeypatch.setenv(name, value)
    return importlib.import_module("services.analytics_api.services.cache_refresh")


def _empty_sql_result() -> Mock:
    result = Mock()
    result.mappings.return_value.all.return_value = []
    return result


def test_refresh_warms_exactly_the_registered_queries(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cache_refresh = _modules(monkeypatch)
    query_cache = importlib.import_module("services.analytics_api.services.query_cache")
    query_registry = importlib.import_module(
        "services.analytics_api.services.query_registry"
    )
    sql_cache = query_cache.SQL_RESULT_CACHE
    sparql_cache = query_cache.SPARQL_RESULT_CACHE
    sql_cache.clear()
    sparql_cache.clear()
    session = Mock()
    session.execute = AsyncMock(return_value=_empty_sql_result())
    monkeypatch.setattr(
        requests, "post", lambda *args, **kwargs: EmptyBindingsResponse()
    )

    counts = asyncio.run(cache_refresh.refresh_caches(session))

    warmed_sql = set(sql_cache.stats()["cached_queries"])
    expected_sql = {
        sql_cache.result_key(query.namespace, query.filename, dict(query.warm_params))
        for query in query_registry.SQL_QUERIES.values()
    }
    assert warmed_sql == expected_sql
    warmed_sparql = set(sparql_cache.stats()["cached_queries"])
    expected_sparql = {
        sparql_cache.result_key(query.namespace, query.filename, None)
        for query in query_registry.SPARQL_QUERIES.values()
    }
    assert warmed_sparql == expected_sparql
    assert counts.sql_cleared == 0
    assert counts.sparql_cleared == 0
    assert counts.sql_warmed == len(query_registry.SQL_QUERIES)
    assert counts.sparql_warmed == len(query_registry.SPARQL_QUERIES)


def test_refresh_raises_when_a_query_fails(monkeypatch: pytest.MonkeyPatch) -> None:
    cache_refresh = _modules(monkeypatch)
    query_cache = importlib.import_module("services.analytics_api.services.query_cache")
    query_cache.SQL_RESULT_CACHE.clear()
    query_cache.SPARQL_RESULT_CACHE.clear()
    session = Mock()
    session.execute = AsyncMock(side_effect=RuntimeError("database offline"))

    with pytest.raises(RuntimeError, match="database offline"):
        asyncio.run(cache_refresh.refresh_caches(session))

    assert query_cache.SQL_RESULT_CACHE.stats()["entry_count"] == 0


def test_refresh_script_exits_nonzero_and_reports_the_error(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _modules(monkeypatch)
    script = importlib.import_module("services.analytics_api.scripts.refresh_cache")

    async def fail(_session: object) -> object:
        raise RuntimeError("database offline")

    @asynccontextmanager
    async def fake_session_scope() -> Any:
        yield object()

    monkeypatch.setattr(script, "session_scope", fake_session_scope)
    monkeypatch.setattr(script, "refresh_caches", fail)

    exit_code = asyncio.run(script.main())

    assert exit_code == 2
    assert "database offline" in capsys.readouterr().out


def test_refresh_script_prints_the_refresh_counts(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _modules(monkeypatch)
    script = importlib.import_module("services.analytics_api.scripts.refresh_cache")
    cache_refresh = importlib.import_module(
        "services.analytics_api.services.cache_refresh"
    )

    @asynccontextmanager
    async def fake_session_scope() -> Any:
        yield object()

    async def counted(_session: object) -> object:
        return cache_refresh.CacheRefreshCounts(
            sql_cleared=2, sparql_cleared=1, sql_warmed=5, sparql_warmed=6
        )

    monkeypatch.setattr(script, "session_scope", fake_session_scope)
    monkeypatch.setattr(script, "refresh_caches", counted)

    exit_code = asyncio.run(script.main())

    assert exit_code == 0
    output = json.loads(capsys.readouterr().out)
    assert output == {
        "sql_cleared": 2,
        "sparql_cleared": 1,
        "sql_warmed": 5,
        "sparql_warmed": 6,
    }
