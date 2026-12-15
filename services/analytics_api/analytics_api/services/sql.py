"""SQL query execution."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from sqlalchemy import bindparam, text
from sqlalchemy.ext.asyncio import AsyncSession

from .query_cache import SQL_RESULT_CACHE
from .query_registry import SqlQuery


async def run_query(
    session: AsyncSession,
    query: SqlQuery,
    params: Mapping[str, Any] | None = None,
) -> list[dict[str, Any]]:
    """Execute a registered query and return rows as plain dictionaries.

    Args:
        session: Async database session
        query: Registered SQL query (namespace, file, bind typing)
        params: Optional query parameters

    Returns:
        List of result rows as dictionaries
    """
    cache_key = SQL_RESULT_CACHE.result_key(query.namespace, query.filename, params)
    generation, cached_rows = SQL_RESULT_CACHE.lookup(cache_key)
    if cached_rows is not None:
        return cached_rows

    raw_sql = SQL_RESULT_CACHE.load_query(query.namespace, query.filename)
    stmt = text(raw_sql)

    if params:
        for key, sa_type in query.param_types.items():
            if key in params:
                stmt = stmt.bindparams(bindparam(key, type_=sa_type))

    result = await session.execute(stmt, params or {})
    rows = [dict(row) for row in result.mappings().all()]

    SQL_RESULT_CACHE.store(cache_key, generation, rows)
    return rows
