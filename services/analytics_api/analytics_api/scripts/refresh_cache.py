#!/usr/bin/env python3
"""Refresh the analytics API caches through the service layer.

ops/run-pipeline.sh runs this inside the `analytics-api` container after
deploying the stack:

    docker compose -f docker/docker-compose.yml \
        -f docker/docker-compose.<triplestore>.yml exec -T analytics-api \
        python -m analytics_api.scripts.refresh_cache

The module clears both result caches, re-executes every registered
query, and prints the cleared and warmed counts as JSON.
"""

from __future__ import annotations

import asyncio
from dataclasses import asdict
import json
import sys

from ..db import session_scope
from ..services.cache_refresh import refresh_caches


async def main() -> int:
    try:
        async with session_scope() as session:
            counts = await refresh_caches(session)
    except Exception as exc:
        print(json.dumps({"error": f"{type(exc).__name__}: {exc!s}"}))
        return 2

    print(json.dumps(asdict(counts)))
    return 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
