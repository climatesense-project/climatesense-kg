"""Cache clearing and warming for the analytics API."""

from __future__ import annotations

from dataclasses import dataclass

from sqlalchemy.ext.asyncio import AsyncSession

from . import sparql, sql
from .query_cache import SPARQL_RESULT_CACHE, SQL_RESULT_CACHE
from .query_registry import SPARQL_QUERIES, SQL_QUERIES


@dataclass(frozen=True)
class CacheRefreshCounts:
    """Entries cleared and queries warmed by a cache refresh."""

    sql_cleared: int
    sparql_cleared: int
    sql_warmed: int
    sparql_warmed: int


async def refresh_caches(session: AsyncSession) -> CacheRefreshCounts:
    """Clear both result caches and execute every registered query."""
    sql_cleared = SQL_RESULT_CACHE.clear()
    sparql_cleared = SPARQL_RESULT_CACHE.clear()

    for query in SQL_QUERIES.values():
        await sql.run_query(session, query, dict(query.warm_params))
    for query in SPARQL_QUERIES.values():
        await sparql.sparql_select_async(query)

    return CacheRefreshCounts(
        sql_cleared=sql_cleared,
        sparql_cleared=sparql_cleared,
        sql_warmed=len(SQL_QUERIES),
        sparql_warmed=len(SPARQL_QUERIES),
    )
