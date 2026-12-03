"""Tests for data source configuration validation."""

from pathlib import Path

import pytest

from climatesense_kg.config import load_config
from climatesense_kg.config.schemas import DataSourceConfig, FileProviderConfig


def _file_provider() -> FileProviderConfig:
    return FileProviderConfig(provider_type="file", file_path="samples/data.json")


@pytest.mark.parametrize("name", ["", "a/b", "a\\b", ".", ".."])
def test_rejects_source_name_unsafe_as_cache_directory(name: str) -> None:
    with pytest.raises(ValueError, match="Invalid data source name"):
        DataSourceConfig(name=name, type="dbkf", provider=_file_provider())


def test_rejects_source_without_provider_at_load(tmp_path: Path) -> None:
    config_path = tmp_path / "config.yaml"
    config_path.write_text(
        "data_sources:\n  - name: providerless-source\n    type: dbkf\n",
        encoding="utf-8",
    )

    with pytest.raises(ValueError, match="provider"):
        load_config(config_path)
