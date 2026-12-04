"""Cache management endpoints."""

from __future__ import annotations

import hmac
import threading
import time

from fastapi import APIRouter, Depends, HTTPException, Request, status
from pydantic import BaseModel
from sqlalchemy.ext.asyncio import AsyncSession

from ..config import settings
from ..db import get_session
from ..services.cache_refresh import refresh_caches
from ..services.query_cache import SPARQL_RESULT_CACHE, SQL_RESULT_CACHE

router = APIRouter(prefix="/cache", tags=["cache"])
_ADMIN_RATE_LIMIT_LOCK = threading.Lock()
_LAST_ADMIN_REQUESTS: dict[str, float] = {}


def _require_admin(request: Request) -> None:
    """Authenticate, authorize, and rate-limit cache mutations."""
    if not settings.admin_token:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Analytics cache administration is not configured",
        )

    authorization = request.headers.get("Authorization", "")
    scheme, _, token = authorization.partition(" ")
    if (
        scheme.lower() != "bearer"
        or not token
        or not hmac.compare_digest(token, settings.admin_token)
    ):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid administrator credentials",
            headers={"WWW-Authenticate": "Bearer"},
        )

    client_host = request.client.host if request.client else "unknown"
    now = time.monotonic()
    with _ADMIN_RATE_LIMIT_LOCK:
        previous = _LAST_ADMIN_REQUESTS.get(client_host)
        if previous is not None and now - previous < settings.admin_rate_limit_seconds:
            retry_after = settings.admin_rate_limit_seconds - (now - previous)
            raise HTTPException(
                status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                detail="Cache administration rate limit exceeded",
                headers={"Retry-After": str(max(1, int(retry_after + 0.999)))},
            )
        _LAST_ADMIN_REQUESTS[client_host] = now


class CacheStats(BaseModel):
    """Cache statistics response model."""

    sql_cache_entries: int
    sparql_cache_entries: int
    sql_cached_queries: list[str]
    sparql_cached_queries: list[str]


class CacheClearResult(BaseModel):
    """Cache entries dropped by backend."""

    sql_cleared: int
    sparql_cleared: int


class CacheRefreshResult(BaseModel):
    """Cache entries dropped and queries warmed by backend."""

    sql_cleared: int
    sparql_cleared: int
    sql_warmed: int
    sparql_warmed: int


@router.get("/status", response_model=CacheStats)
async def cache_status() -> CacheStats:
    """Get current cache statistics.

    Returns:
        Statistics about SQL and SPARQL cache state
    """
    sql_stats = SQL_RESULT_CACHE.stats()
    sparql_stats = SPARQL_RESULT_CACHE.stats()

    return CacheStats(
        sql_cache_entries=sql_stats["entry_count"],
        sparql_cache_entries=sparql_stats["entry_count"],
        sql_cached_queries=sql_stats["cached_queries"],
        sparql_cached_queries=sparql_stats["cached_queries"],
    )


@router.post(
    "/clear",
    response_model=CacheClearResult,
    dependencies=[Depends(_require_admin)],
)
async def clear_cache() -> CacheClearResult:
    """Clear all cached query results (SQL and SPARQL).

    This endpoint is useful for debugging or when you want to force
    fresh data to be fetched on the next request.

    Returns:
        Result indicating how many cache entries were cleared
    """
    return CacheClearResult(
        sql_cleared=SQL_RESULT_CACHE.clear(),
        sparql_cleared=SPARQL_RESULT_CACHE.clear(),
    )


@router.post(
    "/refresh",
    response_model=CacheRefreshResult,
    dependencies=[Depends(_require_admin)],
)
async def refresh_cache(
    session: AsyncSession = Depends(get_session),
) -> CacheRefreshResult:
    """Refresh all caches by clearing and re-executing all queries.

    This endpoint should be called after the pipeline completes to ensure
    the UI displays fresh data. It executes all registered queries to
    pre-warm the cache.

    Returns:
        Result indicating cache refresh status
    """
    try:
        counts = await refresh_caches(session)
    except Exception as e:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Cache refresh failed: {e!s}",
        ) from e

    return CacheRefreshResult(
        sql_cleared=counts.sql_cleared,
        sparql_cleared=counts.sparql_cleared,
        sql_warmed=counts.sql_warmed,
        sparql_warmed=counts.sparql_warmed,
    )
