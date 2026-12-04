"""Tests for the shared analytics query-result cache."""

import importlib
import threading
from typing import Any

import pytest

_POSTGRES_ENV = {
    "POSTGRES_HOST": "localhost",
    "POSTGRES_PORT": "5432",
    "POSTGRES_DB": "test",
    "POSTGRES_USER": "test",
    "POSTGRES_PASSWORD": "test",
}


def _query_cache_module(monkeypatch: pytest.MonkeyPatch) -> Any:
    for name, value in _POSTGRES_ENV.items():
        monkeypatch.setenv(name, value)
    return importlib.import_module("services.analytics_api.services.query_cache")


def test_stats_snapshot_survives_concurrent_stores(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    query_cache = _query_cache_module(monkeypatch)
    cache = query_cache.QueryCache()
    stores_done = threading.Event()
    errors: list[Exception] = []
    start = threading.Barrier(2)

    def store_many() -> None:
        try:
            start.wait()
            for index in range(5000):
                cache.store(f"key:{index}", 0, [])
        except Exception as exc:  # captured for the main-thread assertion
            errors.append(exc)
        finally:
            stores_done.set()

    def read_stats() -> None:
        try:
            start.wait()
            while not stores_done.is_set():
                cache.stats()
        except Exception as exc:  # captured for the main-thread assertion
            errors.append(exc)

    threads = [
        threading.Thread(target=store_many),
        threading.Thread(target=read_stats),
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert errors == []
    assert cache.stats()["entry_count"] == 5000


def test_store_after_clear_is_dropped(monkeypatch: pytest.MonkeyPatch) -> None:
    query_cache = _query_cache_module(monkeypatch)
    cache = query_cache.QueryCache()

    generation, rows = cache.lookup("ns:file.sql")
    assert rows is None
    cache.store("ns:file.sql", generation, [{"count": 1}])
    assert cache.stats()["entry_count"] == 1

    cache.clear()
    cache.store("ns:file.sql", generation, [{"count": 1}])

    assert cache.stats()["entry_count"] == 0
    _generation, rows = cache.lookup("ns:file.sql")
    assert rows is None
