"""Regression checks for the analytics query registry."""

from services.analytics_api.services.query_registry import SQL_QUERIES


def test_sql_warm_params_are_fully_typed() -> None:
    for name, query in SQL_QUERIES.items():
        untyped = set(query.warm_params) - set(query.param_types)

        assert not untyped, f"{name} warms untyped binds: {sorted(untyped)}"
