"""Tests for DeSmog data normalization."""

import logging

import pytest

from climatesense_kg.processors.desmog import DesmogProcessor


@pytest.mark.parametrize("claim_text", ["b0", "The"])
def test_skips_extraction_artifact_claim_text(claim_text: str) -> None:
    payload = f"""
        @prefix schema: <https://schema.org/> .

        <https://source.example/claim/1>
            a schema:Claim ;
            schema:abstract "{claim_text}" ;
            schema:publisher <https://www.desmog.com/> ;
            schema:url "https://www.desmog.com/example/" .
    """.encode()
    processor = DesmogProcessor("desmog")

    assert list(processor.process(payload)) == []


def test_corrupt_turtle_payload_raises() -> None:
    with pytest.raises((SyntaxError, UnicodeDecodeError)):
        list(DesmogProcessor("desmog").process(b"not turtle {{{"))


def test_bad_claim_does_not_abort_good_claims(caplog) -> None:
    payload = b"""
        @prefix schema: <https://schema.org/> .

        <https://source.example/claim/1>
            a schema:Claim ;
            schema:publisher <https://www.desmog.com/> ;
            schema:url "https://www.desmog.com/missing-abstract/" .

        <https://source.example/claim/2>
            a schema:Claim ;
            schema:abstract "A meaningful claim about renewable energy" ;
            schema:publisher <https://www.desmog.com/> ;
            schema:url "https://www.desmog.com/example/" .
    """

    with caplog.at_level(logging.WARNING, logger="processor.desmog"):
        results = list(DesmogProcessor("desmog").process(payload))

    assert len(results) == 1
    assert results[0].claim.text == "A meaningful claim about renewable energy"
    assert "Skipping claim" in caplog.text
