"""Catalog of the analytics API queries.

Every query the API executes is registered here, and cache warming
iterates these catalogs, so a query added to the registry warms
automatically.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from sqlalchemy.types import DateTime, Integer, String


@dataclass(frozen=True)
class SqlQuery:
    """A registered SQL query and its bind typing.

    ``warm_params`` holds the full bind set with the unfiltered defaults
    that cache warming binds; dynamic time defaults bind as ``None``.
    """

    namespace: str
    filename: str
    param_types: Mapping[str, Any]
    warm_params: Mapping[str, Any]


@dataclass(frozen=True)
class SparqlQuery:
    """A registered SPARQL query."""

    namespace: str
    filename: str


_STAGE_PARAM_TYPES: Mapping[str, Any] = {
    "stage_name": String(),
    "from_ts": DateTime(timezone=True),
    "to_ts": DateTime(timezone=True),
}
_LIMITED_STAGE_PARAM_TYPES: Mapping[str, Any] = {
    **_STAGE_PARAM_TYPES,
    "limit": Integer(),
}
_STAGE_WARM_PARAMS: Mapping[str, Any] = {
    "stage_name": None,
    "from_ts": None,
    "to_ts": None,
}

# The query only reports document-extraction failures; the endpoint's
# unfiltered default and the warmed parameters pin the same stage.
DOMAIN_FAILURES_STAGE = "document.extract"

SQL_QUERIES: dict[str, SqlQuery] = {
    "success_rate": SqlQuery(
        namespace="pipeline",
        filename="stages_success_rate.sql",
        param_types=_STAGE_PARAM_TYPES,
        warm_params=_STAGE_WARM_PARAMS,
    ),
    "error_types": SqlQuery(
        namespace="pipeline",
        filename="stages_error_types.sql",
        param_types=_LIMITED_STAGE_PARAM_TYPES,
        warm_params={**_STAGE_WARM_PARAMS, "limit": 200},
    ),
    "domain_failures": SqlQuery(
        namespace="pipeline",
        filename="stages_domain_failures.sql",
        param_types=_LIMITED_STAGE_PARAM_TYPES,
        warm_params={
            **_STAGE_WARM_PARAMS,
            "stage_name": DOMAIN_FAILURES_STAGE,
            "limit": 50,
        },
    ),
    "retry_queue": SqlQuery(
        namespace="pipeline",
        filename="stages_retry_queue.sql",
        param_types=_LIMITED_STAGE_PARAM_TYPES,
        warm_params={**_STAGE_WARM_PARAMS, "limit": 200},
    ),
    "recent_activity": SqlQuery(
        namespace="pipeline",
        filename="stages_recent_activity.sql",
        param_types=_LIMITED_STAGE_PARAM_TYPES,
        warm_params={**_STAGE_WARM_PARAMS, "limit": 20},
    ),
}

SPARQL_QUERIES: dict[str, SparqlQuery] = {
    "triple_volume": SparqlQuery(namespace="kg", filename="triple_volume.rq"),
    "class_distribution": SparqlQuery(namespace="kg", filename="class_distribution.rq"),
    "core_counts": SparqlQuery(namespace="kg", filename="core_counts.rq"),
    "enrichment_coverage": SparqlQuery(
        namespace="kg", filename="enrichment_coverage.rq"
    ),
    "entities": SparqlQuery(namespace="kg", filename="entities.rq"),
    "claim_factors": SparqlQuery(
        namespace="kg", filename="claim_factors_distribution.rq"
    ),
}
