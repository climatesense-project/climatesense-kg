"""Behavioral tests for the enricher base contract."""

from typing import Any
from unittest.mock import Mock, patch

import pytest
import requests

from climatesense_kg.domain import CanonicalClaimReview
from climatesense_kg.enrichers import (
    DBpediaSpotlightEnricher,
    Enricher,
    OpenTapiocaEnricher,
    RefinedEnricher,
)
from climatesense_kg.processing import ProcessingResult, ResultStatus


class _FixtureEnricher(Enricher):
    def __init__(
        self,
        *,
        semantic_config: dict[str, Any] | None = None,
        batch_size: int = 25,
        max_workers: int = 1,
    ) -> None:
        super().__init__(
            "fixture.contract",
            version="1",
            semantic_config=semantic_config,
            batch_size=batch_size,
            max_workers=max_workers,
        )

    def subject_key(self, item: CanonicalClaimReview) -> str:
        return item.claim.uri

    def input_value(self, item: CanonicalClaimReview) -> str:
        return item.claim.text

    def compute_item(self, item: CanonicalClaimReview) -> ProcessingResult:
        if item.claim.text == "boom":
            raise RuntimeError("compute failed")
        return ProcessingResult.success({"value": item.claim.text})

    def apply_item(
        self,
        item: CanonicalClaimReview,
        payload: dict[str, Any],
    ) -> None:
        item.claim.analysis.sentiment = str(payload["value"])


def test_subjects_group_reviews_by_key_in_first_seen_order(make_review) -> None:
    enricher = _FixtureEnricher()
    first = make_review(claim="shared")
    second = make_review(claim="shared")
    third = make_review(claim="distinct")

    subjects = enricher.subjects([first, third, second])

    assert [len(subject.targets) for subject in subjects] == [2, 1]
    assert subjects[0].targets == [first, second]
    assert subjects[0].key == first.claim.uri
    assert subjects[0].input_hash == enricher.subjects([first])[0].input_hash
    assert subjects[1].targets == [third]


def test_subjects_reject_conflicting_inputs_for_one_key(make_review) -> None:
    enricher = _FixtureEnricher()
    reviews = [
        make_review(claim="one wording"),
        make_review(claim="another wording"),
    ]

    with patch.object(enricher, "subject_key", return_value="urn:fixed"):
        with pytest.raises(RuntimeError, match="conflicting input"):
            enricher.subjects(reviews)


def test_compute_batch_computes_the_first_target_per_subject(make_review) -> None:
    enricher = _FixtureEnricher()
    shared = [make_review(claim="shared"), make_review(claim="shared")]
    subjects = enricher.subjects(shared)

    results = enricher.compute_batch(subjects)

    assert results == [ProcessingResult.success({"value": "shared"})]


def test_apply_fans_the_payload_to_every_target(make_review) -> None:
    enricher = _FixtureEnricher()
    reviews = [make_review(claim="shared"), make_review(claim="shared")]
    (subject,) = enricher.subjects(reviews)

    enricher.apply(subject, {"value": "stored"})

    assert [review.claim.analysis.sentiment for review in reviews] == [
        "stored",
        "stored",
    ]


def test_compute_items_contains_one_failure_without_losing_siblings(
    make_review,
) -> None:
    enricher = _FixtureEnricher()
    reviews = [make_review(claim="boom"), make_review(claim="fine")]

    results = enricher.compute_items(reviews)

    assert [result.status for result in results] == [
        ResultStatus.RETRYABLE_FAILURE,
        ResultStatus.SUCCESS,
    ]
    assert results[0].payload["error"] == "compute failed"
    assert results[1] == ProcessingResult.success({"value": "fine"})


def test_semantic_config_changes_the_hash_but_operational_settings_do_not() -> None:
    baseline = _FixtureEnricher(semantic_config={"confidence": 0.5})
    operational_change = _FixtureEnricher(
        semantic_config={"confidence": 0.5},
        batch_size=7,
        max_workers=8,
    )
    semantic_change = _FixtureEnricher(semantic_config={"confidence": 0.9})

    assert baseline.config_hash == operational_change.config_hash
    assert baseline.config_hash != semantic_change.config_hash


def test_constructor_rejects_a_non_positive_batch_size() -> None:
    with pytest.raises(ValueError, match="must be positive"):
        _FixtureEnricher(batch_size=0)


def test_constructor_rejects_a_non_positive_worker_count() -> None:
    with pytest.raises(ValueError, match="must be positive"):
        _FixtureEnricher(max_workers=0)


def test_is_available_treats_a_probe_failure_as_unavailability() -> None:
    enricher = _FixtureEnricher()
    with patch.object(_FixtureEnricher, "_probe", return_value=Mock(status_code=200)):
        assert enricher.is_available() is True
    with patch.object(
        _FixtureEnricher,
        "_probe",
        side_effect=requests.ConnectionError("unreachable"),
    ):
        assert enricher.is_available() is False


def test_probe_default_fails_loudly() -> None:
    with pytest.raises(NotImplementedError):
        _FixtureEnricher().is_available()


_LINKER_TYPES = (
    type[RefinedEnricher] | type[DBpediaSpotlightEnricher] | type[OpenTapiocaEnricher]
)

_LINKERS = [
    pytest.param(RefinedEnricher, id="refined"),
    pytest.param(DBpediaSpotlightEnricher, id="dbpedia_spotlight"),
    pytest.param(OpenTapiocaEnricher, id="opentapioca"),
]


@pytest.mark.parametrize("linker", _LINKERS)
def test_linker_groups_claim_subjects_by_claim_uri(
    linker: _LINKER_TYPES, make_review
) -> None:
    enricher = linker(target="claim")
    reviews = [make_review(), make_review()]

    subjects = enricher.subjects(reviews)

    assert len(subjects) == 1
    assert len(subjects[0].targets) == 2
    assert subjects[0].key == reviews[0].claim.uri


@pytest.mark.parametrize("linker", _LINKERS)
def test_linker_groups_review_subjects_by_exact_body(
    linker: _LINKER_TYPES, make_review
) -> None:
    enricher = linker(target="review")
    reviews = [
        make_review(body="The same exact body"),
        make_review(body="The same exact body"),
    ]

    subjects = enricher.subjects(reviews)

    assert len(subjects) == 1
    assert subjects[0].key.startswith("review-text/")


@pytest.mark.parametrize("linker", _LINKERS)
def test_linker_operational_settings_do_not_change_the_config_hash(
    linker: _LINKER_TYPES,
) -> None:
    baseline = linker(target="claim")
    operational_change = linker(target="claim", timeout=999, max_workers=8)

    assert baseline.config_hash == operational_change.config_hash
