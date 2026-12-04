"""Tests for date parsing helpers."""

import logging

from climatesense_kg.utils.dates import to_iso_date


def test_parses_to_yyyy_mm_dd() -> None:
    assert to_iso_date("2024-03-05T14:32:00Z") == "2024-03-05"
    assert to_iso_date("March 5, 2024") == "2024-03-05"


def test_unparseable_date_warns_and_returns_none(caplog) -> None:
    with caplog.at_level(logging.WARNING, logger="climatesense_kg.utils.dates"):
        assert to_iso_date("not a date") is None

    assert "Could not parse date" in caplog.text


def test_empty_date_returns_none() -> None:
    assert to_iso_date("") is None
