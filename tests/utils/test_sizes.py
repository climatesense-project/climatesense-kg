"""Tests for size-string parsing."""

import re

import pytest

from climatesense_kg.utils.sizes import parse_file_size


@pytest.mark.parametrize(
    ("size", "expected_bytes"),
    [
        ("50B", 50),
        ("50KB", 50 * 1024),
        ("50MB", 50 * 1024**2),
        ("1.5GB", int(1.5 * 1024**3)),
        ("2TB", 2 * 1024**4),
        ("1024", 1024),
        (" 50mb ", 50 * 1024**2),
    ],
)
def test_parse_file_size_matches_longest_suffix_first(
    size: str, expected_bytes: int
) -> None:
    assert parse_file_size(size) == expected_bytes


@pytest.mark.parametrize(
    "size",
    ["", "MB", "abc", "50 mbytes", "12xMB", "50 M Bs"],
)
def test_parse_file_size_rejects_unparseable_input_naming_it(size: str) -> None:
    expected = f"Cannot parse file size: {size!r}"

    with pytest.raises(ValueError, match=re.escape(expected)):
        parse_file_size(size)
