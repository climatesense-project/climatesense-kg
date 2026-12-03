"""Tests for Climafacts normalization."""

import logging

import pytest

from climatesense_kg.processors.climafacts import ClimafactsProcessor

_GOOD_REVIEW_TURTLE = """
    @prefix schema: <https://schema.org/> .

    <https://climafacts.example/review/1>
        a schema:ClaimReview ;
        schema:url "https://climafacts.example/review/1" ;
        schema:claimReviewed <https://climafacts.example/claim/1> ;
        schema:publisher <https://climafacts.example/org> ;
        schema:reviewBody "Review text" .

    <https://climafacts.example/claim/1>
        a schema:Claim ;
        schema:text "The claim" .

    <https://climafacts.example/org>
        a schema:Organization ;
        schema:name "Example Org" ;
        schema:url "https://climafacts.example" .
"""


def test_corrupt_turtle_payload_raises() -> None:
    with pytest.raises((SyntaxError, UnicodeDecodeError)):
        list(ClimafactsProcessor("climafacts").process(b"not turtle {{{"))


def test_bad_review_does_not_abort_good_reviews(caplog) -> None:
    payload = (
        _GOOD_REVIEW_TURTLE
        + """
    <https://climafacts.example/review/2>
        a schema:ClaimReview .
    """
    ).encode()

    with caplog.at_level(logging.WARNING, logger="processor.climafacts"):
        results = list(ClimafactsProcessor("climafacts").process(payload))

    assert [result.document.observed_url for result in results] == [
        "https://climafacts.example/review/1"
    ]
    assert "Skipping claim review" in caplog.text
