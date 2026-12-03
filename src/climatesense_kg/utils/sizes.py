"""Size-string parsing shared by download caps and log rotation."""

from __future__ import annotations


def parse_file_size(size_str: str) -> int:
    """
    Parse file size string to bytes.

    Args:
        size_str: Size string like "10MB", "1GB", etc.

    Returns:
        int: Size in bytes
    """
    if not size_str:
        return 10 * 1024 * 1024  # Default 10MB

    size_str = size_str.upper().strip()

    multipliers = {"B": 1, "KB": 1024, "MB": 1024**2, "GB": 1024**3, "TB": 1024**4}

    for suffix, multiplier in sorted(
        multipliers.items(), key=lambda item: len(item[0]), reverse=True
    ):
        if size_str.endswith(suffix):
            try:
                number = float(size_str[: -len(suffix)])
                return int(number * multiplier)
            except ValueError:
                continue

    try:
        return int(size_str)
    except ValueError:
        return 10 * 1024 * 1024  # Default 10MB
