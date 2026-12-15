"""Behavioral tests for the small pipeline coordinator."""

from pathlib import Path
from unittest.mock import Mock
from uuid import uuid4

from climatesense_kg.bootstrap import PipelineServices
from climatesense_kg.config.schemas import PipelineConfig
from climatesense_kg.database import PipelineRun
from climatesense_kg.export import ExportSummary, RdfArtifact
from climatesense_kg.identity import IdentitySummary
from climatesense_kg.ingestion import IngestionSummary
from climatesense_kg.pipeline import Pipeline
from climatesense_kg.processing import StageSummary


def _services(tmp_path: Path) -> tuple[PipelineServices, dict[str, Mock]]:
    database = Mock()
    database.start_run.return_value = PipelineRun(uuid4())
    ingestion = Mock()
    ingestion.run.return_value = IngestionSummary(2, ("source",), ())
    extraction = Mock()
    extraction.run.return_value = StageSummary("document.extract", eligible=2, cached=2)
    identity = Mock()
    identity.run.return_value = IdentitySummary(2, 2, 2)
    enrichment = Mock()
    enrichment.run.return_value = [StageSummary("cimple.emotion", eligible=2, cached=2)]
    exporter = Mock()
    artifact_path = tmp_path / "source.nt.gz"
    artifact_path.write_bytes(b"published graph")
    artifact = RdfArtifact("source", "source", artifact_path, 2, 0, 15)
    exporter.run.return_value = ExportSummary((artifact,), 2, 2, 0, 15, ())
    services = PipelineServices(
        database=database,
        ingestion=ingestion,
        extraction=extraction,
        identity=identity,
        enrichment=enrichment,
        exporter=exporter,
    )
    return services, {
        "database": database,
        "ingestion": ingestion,
        "extraction": extraction,
        "identity": identity,
        "enrichment": enrichment,
        "exporter": exporter,
    }


def test_pipeline_runs_single_ordered_service_path(tmp_path: Path) -> None:
    services, mocks = _services(tmp_path)
    mocks["identity"].run.return_value = IdentitySummary(2, 2, 2, 1, 1)
    pipeline = Pipeline(PipelineConfig(), services)

    result = pipeline.run()

    assert result.success
    assert result.reviews == 2
    mocks["ingestion"].run.assert_called_once()
    mocks["extraction"].run.assert_called_once()
    mocks["identity"].run.assert_called_once_with(
        mocks["database"].start_run.return_value.id
    )
    mocks["enrichment"].run.assert_called_once()
    mocks["exporter"].run.assert_called_once()
    mocks["database"].finish_run.assert_called_once()
    assert mocks["database"].finish_run.call_args.kwargs["status"] == "complete"
    summary = mocks["database"].finish_run.call_args.kwargs["summary"]
    assert summary["reviews"] == 2
    assert summary["identity"]["documents_merged"] == 1
    assert summary["identity"]["reviews_merged"] == 1
    assert summary["extraction"]["name"] == "document.extract"
    assert summary["enrichments"][0]["name"] == "cimple.emotion"


def test_failed_ingestion_stops_before_processing(tmp_path: Path) -> None:
    services, mocks = _services(tmp_path)
    mocks["ingestion"].run.return_value = IngestionSummary(0, (), ("source",))

    result = Pipeline(PipelineConfig(), services).run()

    assert not result.success
    assert result.error == "Every enabled source failed ingestion"
    mocks["extraction"].run.assert_not_called()
    mocks["identity"].run.assert_not_called()
    assert mocks["database"].finish_run.call_args.kwargs["status"] == "failed"


def test_partial_ingestion_cannot_publish_snapshot(tmp_path: Path) -> None:
    services, mocks = _services(tmp_path)
    mocks["ingestion"].run.return_value = IngestionSummary(
        2,
        ("source",),
        ("failed-source",),
    )

    result = Pipeline(PipelineConfig(), services).run()

    assert not result.success
    assert result.error is not None
    assert "RDF snapshot requires every enabled source" in result.error
    assert "failed-source" in result.error
    mocks["exporter"].run.assert_not_called()
    assert mocks["database"].finish_run.call_args.kwargs["status"] == "failed"


def test_incomplete_enrichment_publishes_degraded_snapshot(
    tmp_path: Path,
) -> None:
    services, mocks = _services(tmp_path)
    mocks["enrichment"].run.return_value = [
        StageSummary("cimple.emotion", eligible=2, cached=1, missing=1)
    ]

    result = Pipeline(PipelineConfig(), services).run()

    assert result.success
    assert result.degraded
    mocks["exporter"].run.assert_called_once()
    assert mocks["database"].finish_run.call_args.kwargs["status"] == "complete"
