"""Behavioral tests for the SPARQL entity property enricher."""

from collections.abc import Callable
from unittest.mock import Mock, patch

import pytest
import requests

from climatesense_kg.domain import (
    CanonicalClaimReview,
    EntityMention,
    EntityPropertyValue,
)
from climatesense_kg.enrichers import SparqlEntityPropertyEnricher
from climatesense_kg.enrichers.base import EnrichmentSubject
from climatesense_kg.processing import ResultStatus


def _property_enricher(
    *,
    properties: list[str],
    rate_limit_delay: float = 0.1,
) -> SparqlEntityPropertyEnricher:
    return SparqlEntityPropertyEnricher(
        name="dbpedia_entity_properties",
        entity_sources=frozenset({"dbpedia_spotlight"}),
        sparql_endpoint="https://dbpedia.org/sparql",
        availability_key="dbpedia_sparql",
        availability_probe_entity="http://dbpedia.org/resource/Paris",
        availability_probe_property="http://www.w3.org/2003/01/geo/wgs84_pos#lat",
        properties=properties,
        rate_limit_delay=rate_limit_delay,
    )


def _property_subjects(
    make_review: Callable[..., CanonicalClaimReview],
    enricher: SparqlEntityPropertyEnricher,
    entity_uri: str,
) -> list[EnrichmentSubject]:
    review = make_review()
    review.claim.analysis.entities.append(
        EntityMention(uri=entity_uri, source="dbpedia_spotlight")
    )
    return enricher.subjects([review])


def test_property_enricher_rejects_invalid_property_uri_at_construction() -> None:
    with pytest.raises(ValueError, match=r"htp://dbpedia\.org/property/population"):
        _property_enricher(properties=["htp://dbpedia.org/property/population"])


def test_property_enricher_rejects_an_empty_property_list() -> None:
    with pytest.raises(ValueError, match="requires property URIs"):
        _property_enricher(properties=[])


def test_property_enricher_groups_and_applies_entity_properties(make_review) -> None:
    property_uri = "http://example.test/property"
    enricher = _property_enricher(properties=[property_uri])
    reviews = [make_review(), make_review()]
    for review in reviews:
        review.claim.analysis.entities.append(
            EntityMention(
                uri="http://dbpedia.org/resource/Climate_change",
                source="dbpedia_spotlight",
            )
        )

    subject = enricher.subjects(reviews)[0]
    payload = {
        "properties": {
            property_uri: [
                {
                    "value": "example",
                    "value_type": "literal",
                    "datatype": None,
                    "language": "en",
                }
            ]
        }
    }
    enricher.apply(subject, payload)

    assert len(subject.targets) == 2
    assert all(
        review.claim.analysis.entities[0].properties[property_uri][0].value == "example"
        for review in reviews
    )


def test_apply_item_round_trips_a_stored_payload() -> None:
    property_uri = "http://example.test/property"
    enricher = _property_enricher(properties=[property_uri])
    entity = EntityMention(
        uri="http://dbpedia.org/resource/Climate_change",
        source="dbpedia_spotlight",
    )
    payload = {
        "properties": {
            property_uri: [
                {
                    "value": "example",
                    "value_type": "literal",
                    "datatype": None,
                    "language": "en",
                }
            ]
        }
    }
    expected = [
        EntityPropertyValue(value="example", value_type="literal", language="en")
    ]

    enricher.apply_item(entity, payload)
    assert entity.properties[property_uri] == expected

    enricher.apply_item(entity, payload)
    assert entity.properties[property_uri] == expected


def test_property_dependency_healthcheck_probes_the_property_query_shape() -> None:
    enricher = _property_enricher(properties=["http://example.test/property"])
    response = Mock(status_code=200)
    with patch("requests.get", return_value=response) as request:
        assert enricher.is_available()
    query = request.call_args.kwargs["params"]["query"]
    assert query.startswith("SELECT")
    assert "http://dbpedia.org/resource/Paris" in query
    assert "wgs84_pos#lat" in query
    request.assert_called_once()


def test_property_enricher_ignores_entities_from_other_sources(make_review) -> None:
    enricher = _property_enricher(properties=["http://example.test/property"])
    review = make_review()
    review.claim.analysis.entities.append(
        EntityMention(
            uri="http://www.wikidata.org/entity/Q3052772",
            source="opentapioca",
        )
    )

    subjects = enricher.subjects([review])

    assert subjects == []


def test_property_query_rejects_an_invalid_entity_uri_permanently_without_a_request(
    make_review,
) -> None:
    property_uri = "http://example.test/property"
    enricher = _property_enricher(properties=[property_uri], rate_limit_delay=0)
    subjects = _property_subjects(
        make_review, enricher, "htp://dbpedia.org/resource/Climate_change"
    )

    with patch("requests.get", return_value=Mock()) as request:
        results = enricher.compute_batch(subjects)

    request.assert_not_called()
    assert [result.permanent for result in results] == [True]
    assert results[0].payload["error_type"] == "invalid_entity_uri"
    assert "htp://dbpedia.org/resource/Climate_change" in results[0].payload["error"]


def test_property_query_classifies_request_too_large_as_permanent(make_review) -> None:
    property_uri = "http://example.test/property"
    entity_uri = "http://dbpedia.org/resource/Climate_change"
    enricher = _property_enricher(properties=[property_uri], rate_limit_delay=0)
    too_large = Mock(status_code=413, headers={})
    too_large.raise_for_status.side_effect = requests.HTTPError(
        "413 Payload Too Large", response=too_large
    )
    with patch("requests.get", return_value=too_large) as request:
        results = enricher.compute_batch(
            _property_subjects(make_review, enricher, entity_uri)
        )

    request.assert_called_once()
    assert [result.permanent for result in results] == [True]
    assert results[0].payload["error_type"] == "request_too_large"
    assert results[0].payload["status_code"] == 413


def test_property_query_makes_one_attempt_and_stays_retryable(make_review) -> None:
    property_uri = "http://example.test/property"
    entity_uri = "http://dbpedia.org/resource/Climate_change"
    enricher = _property_enricher(properties=[property_uri], rate_limit_delay=0)
    unavailable = Mock(status_code=503, headers={})
    unavailable.raise_for_status.side_effect = requests.HTTPError(
        "503 Server Error", response=unavailable
    )
    with patch("requests.get", return_value=unavailable) as request:
        results = enricher.compute_batch(
            _property_subjects(make_review, enricher, entity_uri)
        )

    request.assert_called_once()
    assert [result.status for result in results] == [ResultStatus.RETRYABLE_FAILURE]
    assert results[0].payload["error_type"] == "stage_error"
    assert "503" in results[0].payload["error"]
