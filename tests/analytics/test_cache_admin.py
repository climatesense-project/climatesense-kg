"""Tests for analytics cache administration controls."""

import asyncio
import importlib
from types import ModuleType, SimpleNamespace
from typing import Any
from unittest.mock import Mock

from fastapi import HTTPException
import pytest


@pytest.fixture
def cache_router(monkeypatch: pytest.MonkeyPatch) -> ModuleType:
    for name, value in {
        "POSTGRES_HOST": "localhost",
        "POSTGRES_PORT": "5432",
        "POSTGRES_DB": "test",
        "POSTGRES_USER": "test",
        "POSTGRES_PASSWORD": "test",
    }.items():
        monkeypatch.setenv(name, value)
    module = importlib.import_module("services.analytics_api.routers.cache")
    credential = "admin-token"
    monkeypatch.setattr(
        module,
        "settings",
        SimpleNamespace(admin_token=credential, admin_rate_limit_seconds=10),
    )
    module._LAST_ADMIN_REQUESTS.clear()
    return module


def _request(authorization: str) -> Mock:
    return Mock(
        headers={"Authorization": authorization},
        client=SimpleNamespace(host="127.0.0.1"),
    )


def test_cache_mutations_require_admin_bearer_token(cache_router) -> None:
    with pytest.raises(HTTPException) as exc_info:
        cache_router._require_admin(_request("Bearer wrong-token"))

    assert isinstance(exc_info.value, HTTPException)
    assert exc_info.value.status_code == 401


def test_cache_mutations_are_rate_limited(cache_router) -> None:
    request = _request("Bearer admin-token")
    cache_router._require_admin(request)

    with pytest.raises(HTTPException) as exc_info:
        cache_router._require_admin(request)

    assert isinstance(exc_info.value, HTTPException)
    assert exc_info.value.status_code == 429


def _seed_entry(cache: Any, key: str) -> None:
    generation, _ = cache.lookup(key)
    cache.store(key, generation, [])


def test_clear_reports_cleared_entries_per_backend(cache_router) -> None:
    query_cache = importlib.import_module("services.analytics_api.services.query_cache")
    sql_cache = query_cache.SQL_RESULT_CACHE
    sparql_cache = query_cache.SPARQL_RESULT_CACHE
    sql_cache.clear()
    sparql_cache.clear()
    _seed_entry(sql_cache, "pipeline:stages_a.sql:1a2b3c4d5e6f7a8b")
    _seed_entry(sql_cache, "pipeline:stages_b.sql:1a2b3c4d5e6f7a8b")
    _seed_entry(sparql_cache, "kg:triple_volume.rq")

    result = asyncio.run(cache_router.clear_cache())

    assert result.sql_cleared == 2
    assert result.sparql_cleared == 1


def test_refresh_returns_registry_shaped_counts(
    cache_router, monkeypatch: pytest.MonkeyPatch
) -> None:
    cache_refresh = importlib.import_module(
        "services.analytics_api.services.cache_refresh"
    )

    async def counted(_session: Any) -> Any:
        return cache_refresh.CacheRefreshCounts(
            sql_cleared=2, sparql_cleared=1, sql_warmed=5, sparql_warmed=6
        )

    monkeypatch.setattr(cache_router, "refresh_caches", counted)

    result = asyncio.run(cache_router.refresh_cache(session=Mock()))

    assert (result.sql_cleared, result.sparql_cleared) == (2, 1)
    assert (result.sql_warmed, result.sparql_warmed) == (5, 6)


def test_refresh_failure_raises_instead_of_reporting_partial_success(
    cache_router, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def fail(_session: Any) -> Any:
        raise RuntimeError("database offline")

    monkeypatch.setattr(cache_router, "refresh_caches", fail)

    with pytest.raises(HTTPException) as exc_info:
        asyncio.run(cache_router.refresh_cache(session=Mock()))

    assert exc_info.value.status_code == 500
    assert "database offline" in exc_info.value.detail
