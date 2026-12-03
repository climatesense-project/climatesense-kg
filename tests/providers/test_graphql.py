"""Tests for the GraphQL data provider."""

import json
from unittest.mock import Mock, patch

import pytest

from climatesense_kg.config.schemas import GraphQLProviderConfig
from climatesense_kg.providers.graphql import GraphQLProvider, GraphQLResponseError


def _paginated_config() -> GraphQLProviderConfig:
    return GraphQLProviderConfig(
        provider_type="graphql",
        endpoint="https://example.test/graphql",
        query="query Test { items { id } }",
        batch_size=2,
        rate_limit_delay=0,
    )


def test_partial_data_with_errors_is_not_accepted_as_success() -> None:
    response = Mock()
    response.json.return_value = {
        "data": {"items": [{"id": "partial"}]},
        "errors": [{"message": "resolver failed"}],
    }

    with (
        patch("climatesense_kg.providers.graphql.requests.post", return_value=response),
        pytest.raises(GraphQLResponseError, match="resolver failed"),
    ):
        GraphQLProvider("graphql")._make_request(
            "https://example.test/graphql",
            {"query": "query Test { items { id } }"},
            timeout=10,
            max_retries=1,
        )


@pytest.mark.parametrize(
    "response_data",
    [
        {"data": {"items": {"id": "mapping-not-list"}}},
        {"data": {"items": "string-not-list"}},
        {"data": {"items": [{"id": "valid"}, "not-a-mapping"]}},
        {"data": ["not-a-mapping"]},
    ],
)
def test_fetch_rejects_unexpected_item_collection_shapes(
    response_data: object,
) -> None:
    provider = GraphQLProvider("graphql")
    config = GraphQLProviderConfig(
        provider_type="graphql",
        endpoint="https://example.test/graphql",
        query="query Test { items { id } }",
    )

    with (
        patch.object(provider, "_make_request", return_value=response_data),
        pytest.raises(
            GraphQLResponseError, match=r"must be a mapping|list of mappings"
        ),
    ):
        provider.fetch(config)


@pytest.mark.parametrize("malformed_page", [{}, {"errors": None}])
def test_malformed_response_on_later_page_aborts_fetch(
    malformed_page: dict[str, object],
) -> None:
    provider = GraphQLProvider("graphql")
    full_page = Mock()
    full_page.json.return_value = {"data": {"items": [{"id": "a"}, {"id": "b"}]}}
    broken_page = Mock()
    broken_page.json.return_value = malformed_page

    with (
        patch(
            "climatesense_kg.providers.graphql.requests.post",
            side_effect=[full_page, broken_page],
        ) as post,
        pytest.raises(GraphQLResponseError, match="must include a 'data' field"),
    ):
        provider.fetch(_paginated_config())

    assert post.call_count == 2


@pytest.mark.parametrize("body", [["a", "b"], "not-an-object", None])
def test_non_object_json_body_is_rejected(body: object) -> None:
    response = Mock()
    response.json.return_value = body

    with (
        patch("climatesense_kg.providers.graphql.requests.post", return_value=response),
        pytest.raises(GraphQLResponseError, match="must be a JSON object"),
    ):
        GraphQLProvider("graphql")._make_request(
            "https://example.test/graphql",
            {"query": "query Test { items { id } }"},
            timeout=10,
            max_retries=1,
        )


def test_fetch_stops_on_clean_short_page_and_returns_all_items() -> None:
    provider = GraphQLProvider("graphql")
    full_page = Mock()
    full_page.json.return_value = {"data": {"items": [{"id": "a"}, {"id": "b"}]}}
    short_page = Mock()
    short_page.json.return_value = {"data": {"items": [{"id": "c"}]}}

    with patch(
        "climatesense_kg.providers.graphql.requests.post",
        side_effect=[full_page, short_page],
    ) as post:
        result = provider.fetch(_paginated_config())

    assert post.call_count == 2
    assert json.loads(result) == [{"id": "a"}, {"id": "b"}, {"id": "c"}]
