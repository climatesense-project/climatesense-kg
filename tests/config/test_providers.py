"""Tests for provider configuration validation."""

from pathlib import Path

import pytest

from climatesense_kg.config import load_config
from climatesense_kg.config.schemas import GraphQLProviderConfig

_PROVIDER_BLOCKS = {
    "github": ["provider_type: github", "repository: example/data"],
    "graphql": [
        "provider_type: graphql",
        "endpoint: https://example.test/graphql",
        "query: query Test { items { id } }",
    ],
    "xwiki": ["provider_type: xwiki", "base_url: https://wiki.example"],
    "http": ["provider_type: http", "url: https://example.test/data.json"],
}


@pytest.mark.parametrize("batch_size", [0, -10])
def test_rejects_non_positive_graphql_batch_size(
    tmp_path: Path, batch_size: int
) -> None:
    config_path = tmp_path / "config.yaml"
    config_path.write_text(
        "data_sources:\n"
        "  - name: graphql-source\n"
        "    type: dbkf\n"
        "    provider:\n"
        "      provider_type: graphql\n"
        "      endpoint: https://example.test/graphql\n"
        "      query: query Test { items { id } }\n"
        f"      batch_size: {batch_size}\n",
        encoding="utf-8",
    )

    with pytest.raises(ValueError, match="batch_size must be greater than zero"):
        load_config(config_path)


@pytest.mark.parametrize("max_retries", [0, -1])
def test_rejects_non_positive_graphql_max_retries(
    tmp_path: Path, max_retries: int
) -> None:
    config_path = tmp_path / "config.yaml"
    config_path.write_text(
        "data_sources:\n"
        "  - name: graphql-source\n"
        "    type: dbkf\n"
        "    provider:\n"
        "      provider_type: graphql\n"
        "      endpoint: https://example.test/graphql\n"
        "      query: query Test { items { id } }\n"
        f"      max_retries: {max_retries}\n",
        encoding="utf-8",
    )

    with pytest.raises(ValueError, match="max_retries must be greater than zero"):
        load_config(config_path)


def test_loads_discriminated_provider_config(tmp_path: Path) -> None:
    config_path = tmp_path / "config.yaml"
    config_path.write_text(
        "data_sources:\n"
        "  - name: graphql-source\n"
        "    type: dbkf\n"
        "    provider:\n"
        "      provider_type: graphql\n"
        "      endpoint: https://example.test/graphql\n"
        "      query: query Test { items { id } }\n",
        encoding="utf-8",
    )

    provider = load_config(config_path).data_sources[0].provider

    assert isinstance(provider, GraphQLProviderConfig)


@pytest.mark.parametrize(
    ("provider_type", "missing_field", "mode"),
    [
        ("github", "repository", "missing"),
        ("github", "repository", "empty"),
        ("graphql", "endpoint", "missing"),
        ("graphql", "endpoint", "empty"),
        ("graphql", "query", "missing"),
        ("graphql", "query", "empty"),
        ("xwiki", "base_url", "missing"),
        ("xwiki", "base_url", "empty"),
        ("http", "url", "missing"),
        ("http", "url", "empty"),
    ],
)
def test_rejects_provider_block_missing_required_field_at_load(
    tmp_path: Path, provider_type: str, missing_field: str, mode: str
) -> None:
    lines = [
        line
        for line in _PROVIDER_BLOCKS[provider_type]
        if not line.startswith(f"{missing_field}:")
    ]
    if mode == "empty":
        lines.append(f'{missing_field}: ""')

    config_path = tmp_path / "config.yaml"
    config_path.write_text(
        "data_sources:\n"
        "  - name: broken-source\n"
        "    type: dbkf\n"
        "    provider:\n" + "".join(f"      {line}\n" for line in lines),
        encoding="utf-8",
    )

    if mode == "missing":
        expected = f'missing value for field "{missing_field}"'
    else:
        expected = f"requires '{missing_field}'"
    with pytest.raises(ValueError, match=expected):
        load_config(config_path)
