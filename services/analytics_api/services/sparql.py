"""SPARQL query execution."""

from __future__ import annotations

import asyncio
from typing import Any

import requests

from ..config import settings
from .query_cache import SPARQL_RESULT_CACHE


def _binding_to_python(binding: dict[str, Any]) -> Any:
    value = binding.get("value")
    datatype = binding.get("datatype")
    if datatype in {
        "http://www.w3.org/2001/XMLSchema#integer",
        "http://www.w3.org/2001/XMLSchema#decimal",
    }:
        try:
            if value is not None:
                if datatype.endswith("integer"):
                    return int(value)
                return float(value)
            return value
        except (TypeError, ValueError):
            return value
    return value


def sparql_select(namespace: str, filename: str) -> list[dict[str, Any]]:
    """Execute a SELECT SPARQL query and normalize bindings.

    Args:
        namespace: Query namespace (e.g., 'kg')
        filename: SPARQL query file name

    Returns:
        List of result rows as dictionaries with normalized Python types
    """
    cache_key = SPARQL_RESULT_CACHE.result_key(namespace, filename, None)
    generation, cached_results = SPARQL_RESULT_CACHE.lookup(cache_key)
    if cached_results is not None:
        return cached_results

    query = SPARQL_RESULT_CACHE.load_query(namespace, filename)
    auth = None
    if settings.sparql_user and settings.sparql_password:
        auth = (settings.sparql_user, settings.sparql_password)

    response = requests.post(
        settings.sparql_endpoint,
        data=query,
        headers={
            "Accept": "application/sparql-results+json",
            "Content-Type": "application/sparql-query",
        },
        auth=auth,
        timeout=settings.sparql_timeout_seconds,
    )
    response.raise_for_status()
    payload = response.json()

    results: list[dict[str, Any]] = []
    for row in payload.get("results", {}).get("bindings", []):
        parsed_row = {key: _binding_to_python(value) for key, value in row.items()}
        results.append(parsed_row)

    SPARQL_RESULT_CACHE.store(cache_key, generation, results)
    return results


async def sparql_select_async(namespace: str, filename: str) -> list[dict[str, Any]]:
    """Execute the synchronous SPARQL client outside the API event loop."""
    return await asyncio.to_thread(sparql_select, namespace, filename)
