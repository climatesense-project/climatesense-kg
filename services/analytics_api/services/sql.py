"""SQL query execution."""

from __future__ import annotations

from typing import Any

from sqlalchemy import bindparam, text
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.types import DateTime, Integer, String

from .query_cache import SQL_RESULT_CACHE


async def run_query(
    session: AsyncSession,
    namespace: str,
    filename: str,
    params: dict[str, Any] | None = None,
) -> list[dict[str, Any]]:
    """Execute a query and return rows as plain dictionaries.

    Args:
        session: Async database session
        namespace: Query namespace (e.g., 'pipeline', 'kg')
        filename: SQL file name
        params: Optional query parameters

    Returns:
        List of result rows as dictionaries
    """
    cache_key = SQL_RESULT_CACHE.result_key(namespace, filename, params)
    generation, cached_rows = SQL_RESULT_CACHE.lookup(cache_key)
    if cached_rows is not None:
        return cached_rows

    raw_sql = SQL_RESULT_CACHE.load_query(namespace, filename)
    stmt = text(raw_sql)

    type_hints: dict[str, Any] = {
        "stage_name": String(),
        "from_ts": DateTime(timezone=True),
        "to_ts": DateTime(timezone=True),
        "limit": Integer(),
    }

    if params:
        for key, sa_type in type_hints.items():
            if key in params:
                stmt = stmt.bindparams(bindparam(key, type_=sa_type))

    result = await session.execute(stmt, params or {})
    rows = [dict(row) for row in result.mappings().all()]

    SQL_RESULT_CACHE.store(cache_key, generation, rows)
    return rows
