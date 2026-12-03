"""Tests for CLIMATE-FEVER normalization."""

import json
import logging

import pytest

from climatesense_kg.processors.climatefever import ClimateFeverProcessor


def test_undecodable_payload_raises() -> None:
    with pytest.raises(UnicodeDecodeError):
        list(ClimateFeverProcessor("climate-fever").process(b'\xff\xfe{"claim"}'))


def test_bad_line_does_not_abort_good_lines(caplog) -> None:
    payload = "\n".join(
        [
            "{not json",
            json.dumps({"claim_id": 1, "claim": "Missing evidences"}),
            json.dumps(
                {
                    "claim_id": 2,
                    "claim": "The climate is warming",
                    "evidences": [
                        {
                            "article": "Global warming",
                            "evidence": "Instrument records show warming",
                            "evidence_label": "SUPPORTS",
                        }
                    ],
                }
            ),
        ]
    ).encode()

    with caplog.at_level(logging.WARNING, logger="processor.climate-fever"):
        results = list(ClimateFeverProcessor("climate-fever").process(payload))

    assert len(results) == 1
    assert results[0].claim.text == "The climate is warming"
    assert "Skipping line 1" in caplog.text
    assert "Skipping line 2" in caplog.text
