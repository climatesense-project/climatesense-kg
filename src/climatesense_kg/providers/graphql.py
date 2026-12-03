"""GraphQL provider."""

from collections.abc import Mapping
import json
import time
from typing import Any, cast

import requests

from ..config.schemas import GraphQLProviderConfig
from .base import BaseProvider


class GraphQLResponseError(RuntimeError):
    """Raised when a GraphQL response is malformed or includes top-level errors."""


class GraphQLProvider(BaseProvider[GraphQLProviderConfig]):
    """Provider for fetching data from GraphQL APIs."""

    def fetch(self, config: GraphQLProviderConfig) -> bytes:
        """Fetch data from GraphQL endpoint.

        Args:
            config: Must contain 'endpoint', 'query', optionally 'variables', 'batch_size', etc.

        Returns:
            All fetched data as JSON bytes
        """
        endpoint = config.endpoint
        if not endpoint:
            raise ValueError("GraphQLProvider requires 'endpoint' in config")

        query = config.query
        if not query:
            raise ValueError("GraphQLProvider requires 'query' in config")

        variables = config.variables
        batch_size = config.batch_size
        rate_limit_delay = config.rate_limit_delay
        max_retries = config.max_retries
        timeout = config.timeout

        self.logger.info(f"Fetching data from GraphQL endpoint: {endpoint}")

        all_items: list[dict[str, Any]] = []
        offset = 0

        while True:
            # Update variables with current offset and limit
            current_variables: dict[str, Any] = {
                **variables,
                "offset": offset,
                "limit": batch_size,
            }

            payload: dict[str, Any] = {"query": query, "variables": current_variables}

            self.logger.info(f"GraphQL request: offset={offset}, limit={batch_size}")
            response_data = self._make_request(endpoint, payload, timeout, max_retries)

            if "data" not in response_data:
                raise GraphQLResponseError(
                    "GraphQL response must include a 'data' field"
                )

            data = response_data["data"]
            if not isinstance(data, Mapping):
                raise GraphQLResponseError(
                    "GraphQL response 'data' field must be a mapping"
                )
            if not data:
                break

            items = next(
                (
                    field_value
                    for field_value in data.values()
                    if field_value is not None
                ),
                None,
            )

            if not isinstance(items, list) or not all(
                isinstance(item, Mapping) for item in items
            ):
                raise GraphQLResponseError(
                    "GraphQL item collection must be a list of mappings"
                )
            if not items:
                self.logger.info("No more data to fetch")
                break

            all_items.extend(dict(item) for item in items)
            self.logger.info(f"Fetched {len(items)} items (total: {len(all_items)})")

            # If we got fewer items than requested, we've reached the end
            if len(items) < batch_size:
                break

            offset += batch_size

            if rate_limit_delay > 0:
                time.sleep(rate_limit_delay)

        self.logger.info(f"Total fetched: {len(all_items)} items")

        return json.dumps(all_items, ensure_ascii=False).encode("utf-8")

    def _make_request(
        self, endpoint: str, payload: dict[str, Any], timeout: int, max_retries: int
    ) -> dict[str, Any]:
        """Make GraphQL request with retry logic."""
        headers = {
            "Content-Type": "application/json",
        }

        for attempt in range(max_retries):
            try:
                response = requests.post(
                    endpoint, json=payload, headers=headers, timeout=timeout
                )
                response.raise_for_status()
                result = response.json()
                if not isinstance(result, dict):
                    raise GraphQLResponseError("GraphQL response must be a JSON object")
                errors = result.get("errors")
                if errors:
                    messages = (
                        [
                            error.get("message", "Unknown GraphQL error")
                            if isinstance(error, dict)
                            else str(error)
                            for error in errors
                        ]
                        if isinstance(errors, list)
                        else [str(errors)]
                    )
                    raise GraphQLResponseError("; ".join(messages))
                return cast(dict[str, Any], result)

            except requests.RequestException as e:
                self.logger.warning(
                    f"GraphQL request attempt {attempt + 1} failed: {e}"
                )
                if attempt < max_retries - 1:
                    time.sleep(2**attempt)
                else:
                    self.logger.error(
                        f"All {max_retries} GraphQL request attempts failed"
                    )
                    raise

        raise RuntimeError(
            f"GraphQL retry loop exited without a response (max_retries={max_retries})"
        )

    def get_cache_key_fields(self, config: GraphQLProviderConfig) -> dict[str, Any]:
        """Endpoint, query and variables affect cache."""
        return {
            "endpoint": config.endpoint,
            "query": config.query,
            "variables": config.variables,
        }
