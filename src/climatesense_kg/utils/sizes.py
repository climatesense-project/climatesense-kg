"""Size-string parsing shared by download caps and log rotation."""

from __future__ import annotations


def parse_file_size(size_str: str) -> int:
    """
    Parse file size string to bytes.

    Args:
        size_str: Size string like "10MB", "1GB", or a bare byte count.

    Returns:
        int: Size in bytes

    Raises:
        ValueError: If the string cannot be parsed as a file size.
    """
    normalized = size_str.upper().strip()

    multipliers = {"B": 1, "KB": 1024, "MB": 1024**2, "GB": 1024**3, "TB": 1024**4}

    for suffix, multiplier in sorted(
        multipliers.items(), key=lambda item: len(item[0]), reverse=True
    ):
        if normalized.endswith(suffix):
            try:
                number = float(normalized[: -len(suffix)])
                return int(number * multiplier)
            except ValueError:
                continue

    try:
        return int(normalized)
    except ValueError as exc:
        raise ValueError(f"Cannot parse file size: {size_str!r}") from exc
