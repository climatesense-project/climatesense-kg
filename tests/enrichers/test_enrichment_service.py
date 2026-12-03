"""Behavioral tests for the enrichment service contract."""

from collections.abc import Iterable
import logging
from threading import Barrier, Lock
import time
from unittest.mock import Mock

import pytest
import requests

from climatesense_kg.domain import CanonicalClaimReview
from climatesense_kg.enrichers import Enricher
from climatesense_kg.enrichment import (
    EnrichmentService,
    StoredEnrichment,
    order_enrichers,
)
from climatesense_kg.processing import ProcessingResult, StageSummary


def test_disabled_enrichment_does_not_scan_review_projections() -> None:
    reader = Mock()
    service = EnrichmentService(Mock(), reader, [])

    assert service.run() == []
    reader.count.assert_not_called()
    reader.iter_batches.assert_not_called()


class _ConcurrentFixtureEnricher(Enricher):
    def __init__(self) -> None:
        super().__init__(
            "fixture.concurrent",
            version="1",
            batch_size=1,
            max_workers=3,
        )
        self.barrier = Barrier(3)
        self.lock = Lock()
        self.active = 0
        self.max_active = 0

    def is_available(self) -> bool:
        return True

    def subject_key(self, item: CanonicalClaimReview) -> str:
        return item.claim.uri

    def input_value(self, item: CanonicalClaimReview) -> str:
        return item.claim.text

    def compute_item(self, item: CanonicalClaimReview) -> ProcessingResult:
        index = int(item.claim.text)
        with self.lock:
            self.active += 1
            self.max_active = max(self.max_active, self.active)
        try:
            if index < 3:
                self.barrier.wait(timeout=2)
            time.sleep(0.01 * (6 - index))
            return ProcessingResult.success({"value": item.claim.text})
        finally:
            with self.lock:
                self.active -= 1

    def apply_item(
        self,
        item: CanonicalClaimReview,
        payload: dict[str, object],
    ) -> None:
        item.claim.analysis.sentiment = str(payload["value"])


def test_enrichment_work_units_are_bounded_checkpointed_and_mapped(
    make_review,
    caplog,
) -> None:
    enricher = _ConcurrentFixtureEnricher()
    reviews = [make_review(claim=str(index)) for index in range(6)]
    service = EnrichmentService(
        Mock(),
        Mock(),
        [enricher],
        progress_interval_seconds=0,
    )
    service._load = Mock(return_value={})
    service._store = Mock()

    with caplog.at_level(logging.INFO, logger="climatesense_kg.enrichment"):
        summary = service._process_stage(
            enricher,
            reviews,
            offline=False,
            ignore_cache=False,
            batch_start=1,
            batch_end=6,
            total_reviews=6,
        )

    assert enricher.max_active == 3
    assert summary == StageSummary(
        enricher.name,
        eligible=6,
        succeeded=6,
        available=True,
    )
    assert service._store.call_count == 6
    assert [review.claim.analysis.sentiment for review in reviews] == [
        str(index) for index in range(6)
    ]
    assert "Enrichment [fixture.concurrent]: reviews 1-6/6" in caplog.text
    assert "Enrichment [fixture.concurrent] batch 1-6" in caplog.text


class _HTTPFailureEnricher(Enricher):
    def __init__(self) -> None:
        super().__init__("fixture.http_failure", version="1", batch_size=25)

    def is_available(self) -> bool:
        return True

    def subject_key(self, item: CanonicalClaimReview) -> str:
        return item.claim.uri

    def input_value(self, item: CanonicalClaimReview) -> str:
        return item.claim.text

    def compute_item(self, item: CanonicalClaimReview) -> ProcessingResult:
        response = requests.Response()
        response.status_code = int(item.claim.text)
        raise requests.HTTPError(
            f"{response.status_code} error for {item.claim.text}",
            response=response,
        )


def test_request_entity_too_large_is_permanent_and_other_http_errors_stay_retryable(
    make_review,
) -> None:
    enricher = _HTTPFailureEnricher()
    reviews = [
        make_review(claim="413"),
        make_review(claim="504"),
    ]

    results = enricher.compute_items(reviews)

    assert results[0].permanent
    assert results[0].payload["error_type"] == "request_too_large"
    assert results[0].payload["status_code"] == 413
    assert not results[1].permanent
    assert results[1].payload["error_type"] == "stage_error"


class _DeclaredEnricher(Enricher):
    def __init__(
        self,
        name: str,
        *,
        provides: Iterable[str] = (),
        requires: Iterable[str] = (),
    ) -> None:
        super().__init__(name, version="1", provides=provides, requires=requires)


class _RecordingEnricher(Enricher):
    """Enricher that records which reviews receive a stored payload."""

    def __init__(self) -> None:
        super().__init__("fixture.recording", version="1")
        self.applied: list[str] = []

    def is_available(self) -> bool:
        return True

    def subject_key(self, item: CanonicalClaimReview) -> str:
        return item.claim.uri

    def input_value(self, item: CanonicalClaimReview) -> str:
        return item.claim.text

    def compute_item(self, item: CanonicalClaimReview) -> ProcessingResult:
        return ProcessingResult.success({"value": item.claim.text})

    def apply_item(
        self,
        item: CanonicalClaimReview,
        payload: dict[str, object],
    ) -> None:
        self.applied.append(item.claim.uri)
        item.claim.analysis.sentiment = str(payload["value"])


def _stored_for(
    enricher: _RecordingEnricher,
    review: CanonicalClaimReview,
    *,
    version: str,
    input_hash: str,
) -> StoredEnrichment:
    return StoredEnrichment(
        version=version,
        input_hash=input_hash,
        config_hash=enricher.config_hash,
        result=ProcessingResult.success({"value": "cached"}),
    )


def test_apply_stored_applies_current_results(make_review) -> None:
    enricher = _RecordingEnricher()
    review = make_review(claim="current")
    service = EnrichmentService(Mock(), Mock(), [enricher])
    (subject,) = enricher.subjects([review])
    service._load = Mock(
        return_value={
            subject.key: _stored_for(
                enricher, review, version="1", input_hash=subject.input_hash
            )
        }
    )

    service.apply_stored([review])

    assert enricher.applied == [review.claim.uri]
    assert review.claim.analysis.sentiment == "cached"


def test_apply_stored_logs_a_stale_result_instead_of_skipping_silently(
    make_review,
    caplog,
) -> None:
    """A stored row whose version no longer matches must not degrade quietly."""
    enricher = _RecordingEnricher()
    review = make_review(claim="stale")
    service = EnrichmentService(Mock(), Mock(), [enricher])
    (subject,) = enricher.subjects([review])
    service._load = Mock(
        return_value={
            subject.key: _stored_for(
                enricher, review, version="0", input_hash=subject.input_hash
            )
        }
    )

    with caplog.at_level(logging.WARNING, logger="climatesense_kg.enrichment"):
        service.apply_stored([review])

    assert enricher.applied == []
    assert review.claim.analysis.sentiment is None
    assert "stale result" in caplog.text
    assert enricher.name in caplog.text
    assert subject.key in caplog.text


def test_apply_stored_skips_subjects_without_a_stored_result(make_review) -> None:
    enricher = _RecordingEnricher()
    review = make_review(claim="missing")
    service = EnrichmentService(Mock(), Mock(), [enricher])
    service._load = Mock(return_value={})

    service.apply_stored([review])

    assert enricher.applied == []


def test_process_stage_recomputes_a_stale_result_instead_of_applying_it(
    make_review,
) -> None:
    """The run-time stage recomputes stale rows; only export merely skips."""
    enricher = _RecordingEnricher()
    review = make_review(claim="stale")
    service = EnrichmentService(Mock(), Mock(), [enricher])
    (subject,) = enricher.subjects([review])
    service._load = Mock(
        return_value={
            subject.key: _stored_for(
                enricher, review, version="0", input_hash=subject.input_hash
            )
        }
    )
    service._store = Mock()

    summary = service._process_stage(
        enricher, [review], offline=False, ignore_cache=False
    )

    assert summary.cached == 0
    assert summary.succeeded == 1
    assert enricher.applied == [review.claim.uri]
    assert review.claim.analysis.sentiment == "stale"


def test_process_stage_respects_ignore_cache_and_reports_missing(make_review) -> None:
    enricher = _RecordingEnricher()
    review = make_review(claim="ignored")
    service = EnrichmentService(Mock(), Mock(), [enricher])
    service._load = Mock(return_value={})

    summary = service._process_stage(
        enricher, [review], offline=True, ignore_cache=True
    )

    service._load.assert_not_called()
    assert summary.eligible == 1
    assert summary.missing == 1


def test_order_enrichers_preserves_the_input_order_without_declarations() -> None:
    enrichers: list[Enricher] = [
        _DeclaredEnricher("first"),
        _DeclaredEnricher("second"),
        _DeclaredEnricher("third"),
    ]

    assert order_enrichers(enrichers) == enrichers


def test_order_enrichers_runs_a_consumer_after_its_provider() -> None:
    provider = _DeclaredEnricher("provider", provides=("climate_related",))
    consumer = _DeclaredEnricher("consumer", requires=("climate_related",))

    assert order_enrichers([consumer, provider]) == [provider, consumer]


def test_order_enrichers_runs_a_consumer_after_every_provider() -> None:
    first = _DeclaredEnricher("first", provides=("climate_related",))
    second = _DeclaredEnricher("second", provides=("climate_related",))
    consumer = _DeclaredEnricher("consumer", requires=("climate_related",))

    assert order_enrichers([consumer, first, second]) == [first, second, consumer]


def test_order_enrichers_rejects_requirements_without_a_provider() -> None:
    consumer = _DeclaredEnricher("cards", requires=("climate_related",))

    with pytest.raises(
        ValueError,
        match="Enricher cards requires analysis field 'climate_related'",
    ):
        order_enrichers([consumer])


def test_order_enrichers_rejects_a_declaration_cycle() -> None:
    first = _DeclaredEnricher("first", provides=("a",), requires=("b",))
    second = _DeclaredEnricher("second", provides=("b",), requires=("a",))

    with pytest.raises(ValueError, match="cycle"):
        order_enrichers([first, second])
