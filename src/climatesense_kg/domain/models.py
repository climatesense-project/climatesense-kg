"""Domain entities for source observations, identity, enrichment, and RDF output."""

from __future__ import annotations

from dataclasses import dataclass, field, replace
import hashlib
import json
from uuid import UUID

from ..utils.dates import to_iso_date
from ..utils.ratings import VALID_NORMALIZED_RATINGS
from ..utils.text_processing import (
    normalize_analysis_text,
    normalize_organization_url,
    validate_claim_text,
)


def _digest(namespace: str, *values: str) -> str:
    """Return an unambiguous SHA-256 digest for stable value keys."""

    payload = json.dumps(
        [namespace, *values], ensure_ascii=False, separators=(",", ":")
    )
    return hashlib.sha256(payload.encode()).hexdigest()


@dataclass(frozen=True)
class SourceReference:
    """Stable provenance for one upstream claim/rating observation."""

    source_name: str
    source_type: str
    record_key: str
    native_id: str | None = None

    @classmethod
    def from_observation(
        cls,
        *,
        source_name: str,
        source_type: str,
        observed_url: str,
        claim_text: str,
        native_id: str | None = None,
        discriminator: str = "",
    ) -> SourceReference:
        """Build a deterministic provenance key for one source observation."""

        source_name = source_name.strip()
        source_type = source_type.strip()
        if not source_name or not source_type:
            raise ValueError("Source name and type are required")
        anchor = native_id.strip() if native_id else observed_url.strip()
        if not anchor:
            raise ValueError("A native source identifier or observed URL is required")
        if native_id:
            record_key = _digest(
                "source-review-record-native", source_name, source_type, anchor
            )
        else:
            record_key = _digest(
                "source-review-record",
                source_name,
                source_type,
                anchor,
                claim_text,
                discriminator,
            )
        return cls(
            source_name=source_name,
            source_type=source_type,
            record_key=record_key,
            native_id=native_id.strip() if native_id else None,
        )


@dataclass(frozen=True)
class OrganizationReference:
    """Organization metadata as observed in a source payload."""

    name: str
    website: str
    language: str | None = None

    def __post_init__(self) -> None:
        normalized_website = normalize_organization_url(self.website)
        if not normalized_website:
            raise ValueError(
                f"Organization {self.name!r} requires a valid HTTP(S) website URL"
            )
        object.__setattr__(self, "website", normalized_website)


@dataclass(frozen=True)
class CanonicalOrganization:
    """Resolved organization from the curated catalog."""

    uri: str
    name: str
    website: str
    language: str | None = None

    def __post_init__(self) -> None:
        if not self.uri.startswith(("http://", "https://")):
            raise ValueError("Canonical organization URI must be absolute")
        normalized_website = normalize_organization_url(self.website)
        if not normalized_website:
            raise ValueError(
                f"Organization {self.name!r} requires a valid HTTP(S) website URL"
            )
        object.__setattr__(self, "website", normalized_website)


@dataclass(frozen=True)
class CanonicalPerson:
    """A person credited by a source review."""

    name: str
    website: str | None = None
    role: str | None = None
    source_uri: str | None = None

    @property
    def uri(self) -> str:
        return f"person/{_digest('person', self.name, self.website or '')}"


@dataclass(frozen=True)
class CanonicalRating:
    """Source rating value with an optional normalized ClimateSense concept."""

    label: str
    original_label: str | None = None
    explanation: str | None = None
    rating_value: float | None = None
    best_rating: float | None = None
    worst_rating: float | None = None

    @property
    def normalized_label(self) -> str | None:
        return self.label if self.label in VALID_NORMALIZED_RATINGS else None

    @property
    def fingerprint(self) -> str:
        return _digest(
            "rating",
            self.label,
            self.original_label or "",
            str(self.rating_value) if self.rating_value is not None else "",
            str(self.best_rating) if self.best_rating is not None else "",
            str(self.worst_rating) if self.worst_rating is not None else "",
        )

    def uri_for(self, organization_uri: str) -> str:
        """Return an organization-scoped source-rating URI."""

        return f"rating/{_digest('organization-rating', organization_uri, self.fingerprint)}"

    @property
    def normalized_uri(self) -> str | None:
        if self.normalized_label is None:
            return None
        return f"rating/{self.normalized_label}"


@dataclass(frozen=True)
class EntityPropertyValue:
    """One typed external property value attached to an entity."""

    value: str
    value_type: str
    datatype: str | None = None
    language: str | None = None


@dataclass
class EntityMention:
    """Typed entity mention and provider-owned descriptive properties."""

    uri: str
    source: str
    surface_form: str = ""
    types: list[str] = field(default_factory=list)
    confidence: float | None = None
    support: int | None = None
    offset: int | None = None
    properties: dict[str, list[EntityPropertyValue]] = field(default_factory=dict)


@dataclass(frozen=True)
class Conspiracies:
    """Conspiracy narratives a claim mentions or promotes."""

    mentioned: list[str] = field(default_factory=list)
    promoted: list[str] = field(default_factory=list)


@dataclass
class ClaimAnalysis:
    """Enrichment owned by claim-analysis stages."""

    entities: list[EntityMention] = field(default_factory=list)
    emotion: str | None = None
    sentiment: str | None = None
    political_leaning: str | None = None
    tropes: list[str] = field(default_factory=list)
    persuasion_techniques: list[str] = field(default_factory=list)
    conspiracies: Conspiracies = field(default_factory=Conspiracies)
    climate_related: bool | None = None
    cards_category: str | None = None
    readability_score: float | None = None


@dataclass
class ReviewAnalysis:
    """Enrichment owned by review-document analysis stages."""

    entities: list[EntityMention] = field(default_factory=list)


@dataclass
class CanonicalClaim:
    """Exact source claim and its canonical text identity."""

    text: str
    headline: str | None = None
    appearances: list[str] = field(default_factory=list)
    keywords: list[str] = field(default_factory=list)
    analysis: ClaimAnalysis = field(default_factory=ClaimAnalysis)

    def __post_init__(self) -> None:
        self.text = validate_claim_text(self.text)

    @property
    def analysis_text(self) -> str:
        return normalize_analysis_text(self.text)

    @property
    def uri(self) -> str:
        return f"claim/{_digest('claim', self.text)}"


@dataclass
class ReviewDocument:
    """One source observation of a fact-checking document before resolution."""

    observed_url: str
    final_url: str | None = None
    canonical_url: str | None = None
    extracted_text: str | None = None
    source_text: str | None = None
    description: str | None = None
    abstract: str | None = None
    normalized_text_hash: str | None = None
    word_count: int = 0

    @property
    def preferred_url(self) -> str:
        return self.canonical_url or self.final_url or self.observed_url

    @property
    def content(self) -> str | None:
        return self.extracted_text or self.source_text


@dataclass
class SourceReviewRecord:
    """A source claim/rating observation awaiting identity resolution."""

    source: SourceReference
    claim: CanonicalClaim
    organization: OrganizationReference
    document: ReviewDocument
    date_published: str | None = None
    language: str | None = None
    rating: CanonicalRating | None = None
    keywords: list[str] = field(default_factory=list)
    authors: list[CanonicalPerson] = field(default_factory=list)
    license_url: str | None = None

    def __post_init__(self) -> None:
        if self.date_published is not None:
            self.date_published = to_iso_date(self.date_published)

    @property
    def payload_hash(self) -> str:
        """Fingerprint the source fields consumed by processing stages."""

        return _digest(
            "source-review-payload",
            self.source.record_key,
            self.claim.text,
            self.organization.website,
            self.document.observed_url,
            self.document.source_text or "",
            self.date_published or "",
            self.rating.fingerprint if self.rating else "",
        )


def aggregate_keywords_and_authors(
    records: list[SourceReviewRecord],
) -> tuple[list[str], list[CanonicalPerson]]:
    """Return the sorted keyword union and order-preserving author dedupe."""

    keywords = sorted({keyword for record in records for keyword in record.keywords})
    authors: list[CanonicalPerson] = []
    for record in records:
        for author in record.authors:
            if author not in authors:
                authors.append(author)
    return keywords, authors


@dataclass
class CanonicalReviewDocument:
    """Identity-resolved document shared by one or more claim reviews."""

    id: UUID
    urls: set[str]
    preferred_url: str
    content: str | None = None
    normalized_text_hash: str | None = None
    word_count: int = 0


@dataclass
class CanonicalClaimReview:
    """Identity-resolved claim-review assertion ready for enrichment and RDF."""

    id: UUID
    claim: CanonicalClaim
    organization: CanonicalOrganization
    document: CanonicalReviewDocument
    date_published: str | None = None
    language: str | None = None
    rating: CanonicalRating | None = None
    keywords: list[str] = field(default_factory=list)
    authors: list[CanonicalPerson] = field(default_factory=list)
    license_url: str | None = None
    description: str | None = None
    abstract: str | None = None
    analysis: ReviewAnalysis = field(default_factory=ReviewAnalysis)
    observations: list[SourceReviewRecord] = field(default_factory=list)
    retired_ids: set[UUID] = field(default_factory=set)

    def __post_init__(self) -> None:
        if self.date_published is not None:
            self.date_published = to_iso_date(self.date_published)

    @property
    def uri(self) -> str:
        return f"claim-review/{self.id}"

    @property
    def review_text(self) -> str | None:
        return self.document.content

    def source_graphs(self) -> list[str]:
        return sorted({record.source.source_name for record in self.observations})

    def for_source(self, source_name: str) -> CanonicalClaimReview:
        """Project source-owned metadata for this canonical identity."""

        records = sorted(
            (
                record
                for record in self.observations
                if record.source.source_name == source_name
            ),
            key=lambda record: record.source.record_key,
        )
        if not records:
            raise ValueError(
                f"Review {self.uri} has no observations for source {source_name!r}"
            )

        selected = max(
            records,
            key=lambda record: (
                sum(
                    value is not None
                    for value in (
                        record.date_published,
                        record.language,
                        record.rating,
                        record.license_url,
                        record.document.description,
                        record.document.abstract,
                    )
                ),
                len(record.keywords),
                len(record.authors),
                record.source.record_key,
            ),
        )
        claim = replace(selected.claim, analysis=self.claim.analysis)
        keywords, authors = aggregate_keywords_and_authors(records)

        return replace(
            self,
            claim=claim,
            date_published=selected.date_published,
            language=selected.language,
            rating=selected.rating,
            keywords=keywords,
            authors=authors,
            license_url=selected.license_url,
            description=max(
                (
                    record.document.description
                    for record in records
                    if record.document.description
                ),
                key=len,
                default=None,
            ),
            abstract=max(
                (
                    record.document.abstract
                    for record in records
                    if record.document.abstract
                ),
                key=len,
                default=None,
            ),
            observations=records,
        )
