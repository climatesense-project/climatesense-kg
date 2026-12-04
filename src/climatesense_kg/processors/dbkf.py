"""DBKF data processor."""

from collections.abc import Iterator
import json
from typing import Any

from ..domain import CanonicalClaim, OrganizationReference, SourceReviewRecord
from ..utils.dates import to_iso_date
from .base import BaseProcessor


class DbkfProcessor(BaseProcessor):
    """Processor for DBKF data."""

    source_type = "dbkf"

    def process(self, raw_data: bytes) -> Iterator[SourceReviewRecord]:
        """Process DBKF raw data into source observations."""
        data = json.loads(raw_data.decode("utf-8"))
        if not isinstance(data, list):
            raise ValueError("DBKF payload must be a list")

        item_count = 0
        for item in data:
            try:
                canonical_review = self._normalize_item(item)
                item_count += 1
                yield canonical_review
            except Exception as e:
                self.logger.warning("Failed to normalize DBKF item: %s", e)
                continue

        self.logger.info("Processed %d DBKF items", item_count)

    def _normalize_item(self, item: dict[str, Any]) -> SourceReviewRecord:
        """Convert a DBKF item to a source observation."""
        item_reviewed = item.get("itemReviewed", {})
        claim_text = item_reviewed.get("text", "")

        claim = CanonicalClaim(
            text=claim_text,
            appearances=(
                [item.get("externalUrl", "")] if item.get("externalUrl") else []
            ),
        )

        publisher = item.get("publisher", {})
        organization = OrganizationReference(
            name=publisher.get("name", ""),
            website=item.get("externalUrl", ""),
            language=self._get_primary_language(item.get("language", [])),
        )

        headline = item.get("headline", "")
        review_body = item.get("reviewBody", "")
        review_text = f"{headline}\n{review_body}".strip()

        return self._source_record(
            claim=claim,
            organization=organization,
            review_url=item.get("externalUrl", ""),
            native_id=str(item["id"]),
            date_published=to_iso_date(item.get("dateCreated", "")),
            language=self._get_primary_language(item.get("language", [])),
            review_text=review_text if review_text else None,
        )

    def _get_primary_language(self, languages: list[str] | str) -> str | None:
        """Get primary language from language list or string."""
        if isinstance(languages, str):
            return languages
        elif languages:
            return languages[0]
        return None
