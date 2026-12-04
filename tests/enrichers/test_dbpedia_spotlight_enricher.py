"""Behavioral tests for the DBpedia Spotlight enricher."""

from unittest.mock import patch

from climatesense_kg.domain import EntityMention
from climatesense_kg.enrichers import DBpediaSpotlightEnricher


def test_spotlight_computes_and_applies_entity_payload(make_review) -> None:
    enricher = DBpediaSpotlightEnricher(target="claim")
    review = make_review()
    entity = EntityMention(
        uri="http://dbpedia.org/resource/Climate_change",
        source="dbpedia_spotlight",
    )
    with patch.object(enricher, "_extract_entities", return_value=[entity]):
        subject = enricher.subjects([review])[0]
        result = enricher.compute_batch([subject])[0]
        enricher.apply(subject, result.payload)

    assert result.succeeded
    assert review.claim.analysis.entities[0].uri == entity.uri


def test_spotlight_semantic_configuration_controls_cache_identity() -> None:
    baseline = DBpediaSpotlightEnricher(target="claim", confidence=0.5)
    semantic_change = DBpediaSpotlightEnricher(target="claim", model_id="other-model")

    assert baseline.config_hash != semantic_change.config_hash
