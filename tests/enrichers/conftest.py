"""Shared fixtures for the enricher behavior tests."""

from collections.abc import Callable
from uuid import uuid4

import pytest

from climatesense_kg.domain import (
    CanonicalClaim,
    CanonicalClaimReview,
    CanonicalOrganization,
    CanonicalReviewDocument,
    OrganizationReference,
    ReviewDocument,
    SourceReference,
    SourceReviewRecord,
)


@pytest.fixture
def make_review() -> Callable[..., CanonicalClaimReview]:
    """Build a canonical claim review with defaults overridable per test."""

    def _review(
        *, claim: str = "A climate claim", body: str = "A review body"
    ) -> CanonicalClaimReview:
        observation = SourceReviewRecord(
            source=SourceReference.from_observation(
                source_name="source",
                source_type="claimreviewdata",
                observed_url="https://example.test/review",
                claim_text=claim,
            ),
            claim=CanonicalClaim(claim),
            organization=OrganizationReference(
                name="Example",
                website="https://example.test",
            ),
            document=ReviewDocument(
                observed_url="https://example.test/review",
                source_text=body,
            ),
        )
        return CanonicalClaimReview(
            id=uuid4(),
            claim=CanonicalClaim(claim),
            organization=CanonicalOrganization(
                uri="https://example.test/organization",
                name="Example",
                website="https://example.test",
            ),
            document=CanonicalReviewDocument(
                id=uuid4(),
                urls={"https://example.test/review"},
                preferred_url="https://example.test/review",
                content=body,
            ),
            observations=[observation],
        )

    return _review
