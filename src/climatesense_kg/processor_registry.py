"""Single registration catalog for source types and their processors."""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from typing import get_args, get_type_hints

from .config.schemas import DataSourceConfig
from .processors.base import BaseProcessor
from .processors.claimreviewdata import ClaimReviewDataProcessor
from .processors.climafacts import ClimafactsProcessor
from .processors.climatefever import ClimateFeverProcessor
from .processors.dbkf import DbkfProcessor
from .processors.defacto import DefactoProcessor
from .processors.desmog import DesmogProcessor
from .processors.euroclimatecheck import EuroClimateCheckProcessor


@dataclass(frozen=True)
class ProcessorRegistration:
    processor_type: type[BaseProcessor]


def build_processor_registrations(
    processor_types: Iterable[type[BaseProcessor]],
) -> dict[str, ProcessorRegistration]:
    """Map each processor's declared source_type to its registration.

    Raises:
        ValueError: If a processor declares no source_type, declares one
            outside the configured vocabulary, or declares one another
            processor already claimed.
    """
    configured = set(get_args(get_type_hints(DataSourceConfig)["type"]))
    registrations: dict[str, ProcessorRegistration] = {}
    for processor_type in processor_types:
        source_type = getattr(processor_type, "source_type", None)
        if not isinstance(source_type, str) or not source_type:
            raise ValueError(
                f"{processor_type.__name__} does not declare a source_type"
            )
        if source_type not in configured:
            raise ValueError(
                f"{processor_type.__name__} declares source_type "
                f"{source_type!r} outside the configured vocabulary "
                f"{sorted(configured)}"
            )
        if source_type in registrations:
            raise ValueError(
                f"Source type {source_type!r} is declared by both "
                f"{registrations[source_type].processor_type.__name__} and "
                f"{processor_type.__name__}"
            )
        registrations[source_type] = ProcessorRegistration(processor_type)
    return registrations


PROCESSOR_REGISTRATIONS = build_processor_registrations(
    (
        ClaimReviewDataProcessor,
        ClimafactsProcessor,
        ClimateFeverProcessor,
        DbkfProcessor,
        DefactoProcessor,
        DesmogProcessor,
        EuroClimateCheckProcessor,
    )
)
