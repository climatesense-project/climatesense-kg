"""Date parsing helpers."""

import logging

from dateutil import parser

logger = logging.getLogger(__name__)


def to_iso_date(value: str) -> str | None:
    """Parse a date string to YYYY-MM-DD, or None when unparseable."""

    if not value:
        return None

    try:
        return parser.parse(value).strftime("%Y-%m-%d")
    except Exception:
        logger.warning("Could not parse date: %s", value)
        return None
