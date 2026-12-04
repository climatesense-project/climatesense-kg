"""Tests for backend-neutral SPARQL requests."""

import asyncio
from concurrent.futures import ThreadPoolExecutor
import importlib
import threading
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import pytest
import requests
from services.analytics_api.services.query_registry import SPARQL_QUERIES


class StubResponse:
    """Minimal JSON response for a SPARQL SELECT request."""

    def raise_for_status(self) -> None:
        return None

    def json(self) -> dict[str, Any]:
        return {
            "results": {
                "bindings": [
                    {
                        "tripleCount": {
                            "type": "literal",
                            "datatype": "http://www.w3.org/2001/XMLSchema#integer",
                            "value": "12",
                        }
                    }
                ]
            }
        }


class CountingResponse(StubResponse):
    def __init__(self, value: int) -> None:
        self.value = value

    def json(self) -> dict[str, Any]:
        payload = super().json()
        payload["results"]["bindings"][0]["tripleCount"]["value"] = str(self.value)
        return payload


def _modules(monkeypatch: pytest.MonkeyPatch) -> tuple[Any, Any]:
    for name, value in {
        "POSTGRES_HOST": "localhost",
        "POSTGRES_PORT": "5432",
        "POSTGRES_DB": "test",
        "POSTGRES_USER": "test",
        "POSTGRES_PASSWORD": "test",
    }.items():
        monkeypatch.setenv(name, value)
    sparql = importlib.import_module("services.analytics_api.services.sparql")
    query_cache = importlib.import_module("services.analytics_api.services.query_cache")
    return sparql, query_cache


def test_sends_standard_sparql_query_request(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sparql, query_cache = _modules(monkeypatch)
    query_cache.SPARQL_RESULT_CACHE.clear()
    monkeypatch.setattr(
        sparql,
        "settings",
        SimpleNamespace(
            sparql_endpoint="https://qlever.test",
            sparql_user=None,
            sparql_password=None,
            sparql_timeout_seconds=15,
        ),
    )
    captured: dict[str, Any] = {}

    def fake_post(url: str, **kwargs: Any) -> StubResponse:
        captured["url"] = url
        captured.update(kwargs)
        return StubResponse()

    monkeypatch.setattr(requests, "post", fake_post)

    result = sparql.sparql_select(SPARQL_QUERIES["triple_volume"])

    assert result == [{"tripleCount": 12}]
    assert captured["url"] == "https://qlever.test"
    assert "SELECT ?graph" in captured["data"]
    assert captured["headers"] == {
        "Accept": "application/sparql-results+json",
        "Content-Type": "application/sparql-query",
    }
    assert captured["auth"] is None
    assert captured["timeout"] == 15


def test_expired_sparql_result_is_refreshed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sparql, query_cache = _modules(monkeypatch)
    cache = query_cache.SPARQL_RESULT_CACHE
    cache.clear()
    monkeypatch.setattr(
        sparql,
        "settings",
        SimpleNamespace(
            sparql_endpoint="https://qlever.test",
            sparql_user=None,
            sparql_password=None,
            sparql_timeout_seconds=15,
        ),
    )
    monkeypatch.setattr(
        query_cache,
        "settings",
        SimpleNamespace(result_cache_ttl_seconds=10),
    )
    responses = iter([CountingResponse(1), CountingResponse(2)])
    monkeypatch.setattr(requests, "post", lambda *args, **kwargs: next(responses))

    first = sparql.sparql_select(SPARQL_QUERIES["triple_volume"])
    cache_key = "kg:triple_volume.rq"
    inserted_at, rows = cache._results[cache_key]
    cache._results[cache_key] = (inserted_at - 11, rows)
    refreshed = sparql.sparql_select(SPARQL_QUERIES["triple_volume"])

    assert first == [{"tripleCount": 1}]
    assert refreshed == [{"tripleCount": 2}]


def test_clear_discards_in_flight_sparql_result(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sparql, query_cache = _modules(monkeypatch)
    cache = query_cache.SPARQL_RESULT_CACHE
    cache.clear()
    monkeypatch.setattr(
        sparql,
        "settings",
        SimpleNamespace(
            sparql_endpoint="https://qlever.test",
            sparql_user=None,
            sparql_password=None,
            sparql_timeout_seconds=15,
        ),
    )
    query_started = threading.Event()
    release_query = threading.Event()

    def delayed_post(*_args: Any, **_kwargs: Any) -> CountingResponse:
        query_started.set()
        release_query.wait()
        return CountingResponse(1)

    monkeypatch.setattr(requests, "post", delayed_post)

    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(sparql.sparql_select, SPARQL_QUERIES["triple_volume"])
        query_started.wait()
        cache.clear()
        release_query.set()
        result = future.result(timeout=5)

    assert result == [{"tripleCount": 1}]
    assert cache.stats()["entry_count"] == 0


def test_async_sparql_select_offloads_blocking_client(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sparql, _query_cache = _modules(monkeypatch)
    to_thread = AsyncMock(return_value=[{"count": 1}])
    monkeypatch.setattr(sparql.asyncio, "to_thread", to_thread)

    result = asyncio.run(sparql.sparql_select_async(SPARQL_QUERIES["core_counts"]))

    assert result == [{"count": 1}]
    to_thread.assert_awaited_once_with(
        sparql.sparql_select, SPARQL_QUERIES["core_counts"]
    )
