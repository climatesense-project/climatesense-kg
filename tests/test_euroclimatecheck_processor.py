"""Tests for EuroClimateCheck normalization."""

import json
import logging

import pytest

from climatesense_kg.processors.euroclimatecheck import EuroClimateCheckProcessor


def test_claim_reviewed_takes_precedence_over_title() -> None:
    payload = [
        {
            "url": "https://example.test/review",
            "claim_reviewed": "Falling blades from failing wind farms could be launched your way",
            "title": "No, wind turbines are not likely to fall on your head",
            "source": "Example",
            "category": "Factcheck",
        },
        {
            "url": "https://example.test/review2",
            "title": "Only the title",
            "source": "Example",
            "category": "Factcheck",
        },
    ]

    results = list(
        EuroClimateCheckProcessor("euroclimatecheck").process(
            json.dumps(payload).encode()
        )
    )

    assert [r.claim.text for r in results] == [
        "Falling blades from failing wind farms could be launched your way",
        "Only the title",
    ]


def test_content_only_record_produces_non_empty_claim() -> None:
    payload = [
        {
            "url": "https://example.test/review",
            "content": "Claim from the content field",
            "source": "Example",
            "category": "False",
        }
    ]

    results = list(
        EuroClimateCheckProcessor("euroclimatecheck").process(
            json.dumps(payload).encode()
        )
    )

    assert len(results) == 1
    assert results[0].claim.text == "Claim from the content field"


def test_corrupt_json_payload_raises() -> None:
    with pytest.raises(json.JSONDecodeError):
        list(EuroClimateCheckProcessor("euroclimatecheck").process(b'{"broken":'))


def test_non_list_payload_raises() -> None:
    with pytest.raises(ValueError, match="payload must be a list"):
        list(
            EuroClimateCheckProcessor("euroclimatecheck").process(b'{"not": "a list"}')
        )


def test_bad_item_does_not_abort_good_items(caplog) -> None:
    payload = [
        {"url": "https://bad.test/review"},
        {
            "url": "https://example.test/review",
            "content": "Claim from the content field",
            "source": "Example",
            "category": "False",
        },
    ]

    with caplog.at_level(logging.WARNING, logger="processor.euroclimatecheck"):
        results = list(
            EuroClimateCheckProcessor("euroclimatecheck").process(
                json.dumps(payload).encode()
            )
        )

    assert len(results) == 1
    assert results[0].claim.text == "Claim from the content field"
    assert "Failed to normalize item" in caplog.text


def test_unparseable_date_publishes_none_not_empty_string() -> None:
    payload = [
        {
            "url": "https://example.test/review",
            "content": "Claim from the content field",
            "source": "Example",
            "category": "False",
            "date": "not a date",
        }
    ]

    results = list(
        EuroClimateCheckProcessor("euroclimatecheck").process(
            json.dumps(payload).encode()
        )
    )

    assert len(results) == 1
    assert results[0].date_published is None
