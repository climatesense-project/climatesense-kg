"""Tests for the configuration files shipped with the repository."""

from pathlib import Path

from climatesense_kg.config import load_config
from climatesense_kg.config.schemas import GitHubProviderConfig
from climatesense_kg.utils.sizes import parse_file_size

_CONFIG_DIR = Path(__file__).parents[2] / "config"


def test_shipped_configs_load_and_size_values_parse() -> None:
    config_paths = sorted(_CONFIG_DIR.glob("*.yaml"))
    assert config_paths

    for config_path in config_paths:
        config = load_config(config_path)
        parse_file_size(config.logging.max_file_size)
        for source in config.data_sources:
            if isinstance(source.provider, GitHubProviderConfig):
                parse_file_size(source.provider.max_download_size)
                parse_file_size(source.provider.max_extract_size)
