"""Tests for the processor registration catalog."""

from typing import get_args, get_type_hints

import pytest

from climatesense_kg.config.schemas import DataSourceConfig
from climatesense_kg.processor_registry import (
    PROCESSOR_REGISTRATIONS,
    build_processor_registrations,
)
from climatesense_kg.processors.base import BaseProcessor


def test_registration_requires_a_declared_source_type() -> None:
    class UndeclaredProcessor(BaseProcessor):
        pass

    with pytest.raises(
        ValueError, match="UndeclaredProcessor does not declare a source_type"
    ):
        build_processor_registrations((UndeclaredProcessor,))


def test_registration_rejects_a_source_type_outside_the_configured_vocabulary() -> None:
    class UnknownSourceProcessor(BaseProcessor):
        source_type = "not-a-configured-type"

    with pytest.raises(ValueError, match="outside the configured vocabulary"):
        build_processor_registrations((UnknownSourceProcessor,))


def test_registration_rejects_duplicate_source_types() -> None:
    class FirstDesmogProcessor(BaseProcessor):
        source_type = "desmog"

    class SecondDesmogProcessor(BaseProcessor):
        source_type = "desmog"

    with pytest.raises(ValueError, match="declared by both"):
        build_processor_registrations((FirstDesmogProcessor, SecondDesmogProcessor))


def test_catalog_covers_exactly_the_configured_vocabulary() -> None:
    configured = set(get_args(get_type_hints(DataSourceConfig)["type"]))

    assert set(PROCESSOR_REGISTRATIONS) == configured
