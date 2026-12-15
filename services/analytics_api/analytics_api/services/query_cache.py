"""Shared result caching for analytics queries."""

from __future__ import annotations

from collections.abc import Mapping
import hashlib
import json
from pathlib import Path
import threading
import time
from typing import Any

from ..config import settings


class QueryCache:
    """Thread-safe TTL cache for query texts and query results.

    Result keys are ``namespace:filename`` for parameterless queries and
    ``namespace:filename:<params hash>`` otherwise, so distinct bound
    parameters never share an entry. Lookups report the generation they
    read; stores are dropped when a clear has bumped the generation in
    the meantime, keeping in-flight results out of the cache after it.
    """

    def __init__(self) -> None:
        self._query_texts: dict[str, str] = {}
        self._results: dict[str, tuple[float, list[dict[str, Any]]]] = {}
        self._lock = threading.RLock()
        self._generation = 0
        self._queries_dir = Path(__file__).resolve().parent.parent / "queries"

    def load_query(self, namespace: str, filename: str) -> str:
        """Load and cache a query file from disk."""
        cache_key = f"{namespace}:{filename}"
        with self._lock:
            if cache_key not in self._query_texts:
                query_path = self._queries_dir / namespace / filename
                if not query_path.exists():
                    raise FileNotFoundError(f"Query file not found: {query_path}")
                self._query_texts[cache_key] = query_path.read_text(encoding="utf-8")
            return self._query_texts[cache_key]

    def result_key(
        self, namespace: str, filename: str, params: Mapping[str, Any] | None
    ) -> str:
        """Build the result-cache identity for a query and its parameters."""
        if not params:
            return f"{namespace}:{filename}"
        normalized_params = json.dumps(
            params, sort_keys=True, separators=(",", ":"), default=str
        )
        params_hash = hashlib.sha256(normalized_params.encode("utf-8")).hexdigest()[:16]
        return f"{namespace}:{filename}:{params_hash}"

    def lookup(self, cache_key: str) -> tuple[int, list[dict[str, Any]] | None]:
        """Return the current generation and the cached rows, if fresh."""
        with self._lock:
            generation = self._generation
            cached = self._results.get(cache_key)
            if cached is None:
                return generation, None
            inserted_at, rows = cached
            if time.monotonic() - inserted_at <= settings.result_cache_ttl_seconds:
                return generation, rows
            self._results.pop(cache_key, None)
            return generation, None

    def store(
        self, cache_key: str, generation: int, rows: list[dict[str, Any]]
    ) -> None:
        """Cache rows unless the cache was cleared since they were read."""
        with self._lock:
            if generation == self._generation:
                self._results[cache_key] = (time.monotonic(), rows)

    def clear(self) -> int:
        """Drop every cached result; later in-flight stores are dropped too."""
        with self._lock:
            entries_removed = len(self._results)
            self._results.clear()
            self._generation += 1
            return entries_removed

    def stats(self) -> dict[str, Any]:
        """Return a consistent snapshot of the cache state."""
        with self._lock:
            return {
                "entry_count": len(self._results),
                "cached_queries": list(self._results.keys()),
            }


SQL_RESULT_CACHE = QueryCache()
SPARQL_RESULT_CACHE = QueryCache()
