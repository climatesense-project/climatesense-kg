"""Tests for DBKF normalization."""

import json
import logging

import pytest

from climatesense_kg.processors.dbkf import DbkfProcessor


def test_malformed_item_does_not_abort_later_records(caplog) -> None:
    payload = [
        {
            "id": "bad",
            "externalUrl": "https://bad.test/review",
            "headline": "Bad nested value",
            "itemReviewed": None,
        },
        {
            "id": "valid",
            "externalUrl": "https://example.test/review",
            "headline": "Valid review",
            "itemReviewed": {"text": "valid claim"},
            "publisher": {"name": "Example"},
        },
    ]

    with caplog.at_level(logging.WARNING, logger="processor.dbkf"):
        results = list(DbkfProcessor("dbkf").process(json.dumps(payload).encode()))

    assert len(results) == 1
    assert results[0].claim.text == "valid claim"
    assert "Failed to normalize DBKF item" in caplog.text


def test_corrupt_json_payload_raises() -> None:
    with pytest.raises(json.JSONDecodeError):
        list(DbkfProcessor("dbkf").process(b'{"broken":'))


def test_non_list_payload_raises() -> None:
    with pytest.raises(ValueError, match="payload must be a list"):
        list(DbkfProcessor("dbkf").process(b'{"not": "a list"}'))
