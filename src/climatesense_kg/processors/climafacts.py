"""Climafacts data processor."""

from collections.abc import Iterable, Iterator
from typing import Any

from rdflib import BNode, Graph, Literal, URIRef
from rdflib.namespace import RDF

from ..domain import (
    CanonicalClaim,
    CanonicalPerson,
    CanonicalRating,
    OrganizationReference,
    SourceReviewRecord,
)
from ..utils.ratings import normalize_rating_label
from ..utils.text_processing import collect_urls, sanitize_url
from .base import BaseProcessor
from .rdf_schema import (
    SCHEMA_NS,
    collect_literals,
    first_literal,
    first_term_str,
    is_organization,
    is_person,
    literal_to_str,
    objects,
    pick_best_literal,
    resource_label,
    term_to_str,
)

SCHEMA_CLAIM_TYPE = SCHEMA_NS["Claim"]
SCHEMA_CLAIM_REVIEW_TYPE = SCHEMA_NS["ClaimReview"]


class ClimafactsProcessor(BaseProcessor):
    """Processor for Climafacts RDF Turtle releases."""

    source_type = "climafacts"

    def process(self, raw_data: bytes) -> Iterator[SourceReviewRecord]:
        graph = Graph()
        graph.parse(data=raw_data.decode("utf-8"), format="turtle")

        processed: set[URIRef] = set()
        for review_uri in graph.subjects(RDF.type, SCHEMA_CLAIM_REVIEW_TYPE):
            if not isinstance(review_uri, URIRef):
                continue
            if review_uri in processed:
                continue
            # Skip nodes that are also Claims (multilingual aggregates)
            if (review_uri, RDF.type, SCHEMA_CLAIM_TYPE) in graph:
                continue
            processed.add(review_uri)
            try:
                canonical_review = self._build_claim_review(graph, review_uri)
            except Exception as exc:
                self.logger.warning(
                    "Skipping claim review %s due to error: %s", review_uri, exc
                )
                continue
            yield canonical_review

    def _create_canonical_review(
        self,
        claim: CanonicalClaim,
        review_url: str,
        organization: OrganizationReference,
        native_id: str,
        date_published: str | None,
        language: str | None,
        rating: CanonicalRating | None,
        review_text: str | None,
        description: str | None,
        abstract: str | None,
        keywords: list[str],
        authors: list[CanonicalPerson],
        license_url: str | None,
    ) -> SourceReviewRecord:
        """Create a source review record with the given parameters."""
        return self._source_record(
            claim=claim,
            review_url=review_url,
            organization=organization,
            native_id=native_id,
            date_published=date_published,
            language=language,
            rating=rating,
            review_text=review_text,
            description=description,
            abstract=abstract,
            keywords=keywords,
            authors=authors,
            license_url=license_url,
        )

    def _build_claim_review(
        self, graph: Graph, review_uri: URIRef
    ) -> SourceReviewRecord:
        review_url = first_term_str(graph, review_uri, "url")
        if not review_url:
            raise ValueError("claim review missing schema:url")

        claim, metadata_nodes = self._extract_claim(graph, review_uri, review_url)

        organization = self._extract_organization(graph, review_uri)
        if not organization:
            raise ValueError("claim review missing organization with schema:url")
        authors = self._extract_people(graph, review_uri)
        rating = self._extract_rating(graph, review_uri)

        date_published = self._find_creation_date(graph, metadata_nodes)

        review_body_literals = collect_literals(graph, review_uri, "reviewBody")
        review_text_literals = collect_literals(graph, review_uri, "text")
        review_description_literals = collect_literals(graph, review_uri, "description")
        review_abstract_literals = collect_literals(graph, review_uri, "abstract")

        # Combine all review text candidates
        review_text_candidates = review_body_literals + review_text_literals
        if not review_text_candidates:
            review_text_candidates = (
                review_description_literals + review_abstract_literals
            )

        review_text = pick_best_literal(review_text_candidates)
        review_description = pick_best_literal(review_description_literals)
        review_abstract = pick_best_literal(review_abstract_literals)

        review_keywords = self._collect_keywords(graph, [review_uri])
        license_url = self._extract_license(graph, metadata_nodes)

        # Extract language from inLanguage
        language = literal_to_str(first_literal(graph, review_uri, "inLanguage"))
        return self._create_canonical_review(
            claim=claim,
            review_url=review_url,
            organization=organization,
            native_id=str(review_uri),
            date_published=date_published,
            language=language,
            rating=rating,
            review_text=review_text if review_text else None,
            description=review_description if review_description else None,
            abstract=review_abstract if review_abstract else None,
            keywords=review_keywords,
            authors=authors,
            license_url=license_url,
        )

    def _extract_claim(
        self, graph: Graph, review_uri: URIRef, review_url: str
    ) -> tuple[CanonicalClaim, list[Any]]:
        claim_nodes: set[URIRef | BNode] = set()
        metadata_nodes: list[Any] = [review_uri]

        # Get claimReviewed objects
        for obj in objects(graph, review_uri, "claimReviewed"):
            if isinstance(obj, (URIRef | BNode)):
                claim_nodes.add(obj)

        # Handle claim nodes
        claim_texts: list[Literal] = []
        headlines: list[Literal] = []

        for node in claim_nodes:
            metadata_nodes.append(node)
            # Collect text
            for value in objects(graph, node, "text"):
                if isinstance(value, Literal):
                    claim_texts.append(value)
            for value in objects(graph, node, "headline"):
                if isinstance(value, Literal):
                    headlines.append(value)

        claim_text = pick_best_literal(claim_texts)
        if not claim_text:
            raise ValueError("claim review missing claim text")

        headline = pick_best_literal(headlines)
        appearances = self._collect_appearances(
            graph, review_uri, claim_nodes, review_url
        )
        all_keywords = self._collect_keywords(graph, metadata_nodes)

        claim = CanonicalClaim(
            text=claim_text,
            headline=headline if headline else None,
            appearances=appearances,
            keywords=all_keywords,
        )

        return claim, metadata_nodes

    def _collect_appearances(
        self,
        graph: Graph,
        review_uri: URIRef,
        claim_nodes: Iterable[URIRef | BNode],
        review_url: str,
    ) -> list[str]:
        candidates: list[str | None] = [review_url]

        for node in claim_nodes:
            for value in objects(graph, node, "citation"):
                candidates.append(term_to_str(value))

        return collect_urls(candidates)

    def _collect_keywords(self, graph: Graph, nodes: Iterable[Any]) -> list[str]:
        seen: set[str] = set()
        keywords: list[str] = []
        for node in nodes:
            if not isinstance(node, (URIRef | BNode)):
                continue
            for value in objects(graph, node, "keywords"):
                text = literal_to_str(value)
                if not text:
                    continue
                parts = [part.strip() for part in text.split(",") if part.strip()]
                if not parts:
                    continue
                for part in parts:
                    lowered = part.casefold()
                    if lowered in seen:
                        continue
                    seen.add(lowered)
                    keywords.append(part)
        return keywords

    def _extract_people(
        self, graph: Graph, review_uri: URIRef
    ) -> list[CanonicalPerson]:
        people: list[CanonicalPerson] = []
        seen: set[tuple[str, str | None, str | None]] = set()
        for candidate in objects(graph, review_uri, "author"):
            person = self._build_person(graph, candidate, role="author")
            if not person:
                continue
            key = (person.name, person.website, person.role)
            if key in seen:
                continue
            seen.add(key)
            people.append(person)
        return people

    def _build_person(
        self, graph: Graph, resource: Any, role: str | None = None
    ) -> CanonicalPerson | None:
        if isinstance(resource, Literal):
            name = literal_to_str(resource)
            if not name:
                return None
            return CanonicalPerson(name=name, role=role)

        if not isinstance(resource, (URIRef | BNode)):
            return None

        if is_organization(graph, resource):
            return None

        name = resource_label(graph, resource)
        website = first_term_str(graph, resource, "url")
        sanitized = sanitize_url(website) if website else None

        if not name and sanitized:
            name = sanitized

        if not name and isinstance(resource, URIRef):
            name = str(resource)

        if not name:
            return None

        source_uri = str(resource) if isinstance(resource, URIRef) else None
        return CanonicalPerson(
            name=name, website=sanitized, role=role, source_uri=source_uri
        )

    def _build_organization(
        self, graph: Graph, resource: Any
    ) -> OrganizationReference | None:
        if isinstance(resource, Literal):
            return None

        if not isinstance(resource, (URIRef | BNode)):
            return None

        if is_person(graph, resource):
            return None

        name = resource_label(graph, resource)
        website = first_term_str(graph, resource, "url")
        sanitized = sanitize_url(website) if website else None

        if not name and sanitized:
            name = sanitized

        if not name and isinstance(resource, URIRef):
            name = str(resource)

        if not name or not sanitized:
            return None

        return OrganizationReference(name=name, website=sanitized)

    def _extract_license(self, graph: Graph, nodes: Iterable[Any]) -> str | None:
        for node in nodes:
            if not isinstance(node, (URIRef | BNode)):
                continue
            text = first_term_str(graph, node, "license")
            if not text:
                continue
            sanitized = sanitize_url(text) or text.strip()
            if sanitized:
                return sanitized
        return None

    def _literal_to_float(self, literal: Any) -> float | None:
        text = literal_to_str(literal)
        if text is None:
            return None
        try:
            return float(text)
        except ValueError:
            return None

    def _extract_organization(
        self, graph: Graph, review_uri: URIRef
    ) -> OrganizationReference | None:
        for candidate in objects(graph, review_uri, "publisher"):
            organization = self._build_organization(graph, candidate)
            if organization:
                return organization

        for candidate in objects(graph, review_uri, "author"):
            if is_person(graph, candidate):
                continue
            organization = self._build_organization(graph, candidate)
            if organization:
                return organization
        return None

    def _extract_rating(
        self, graph: Graph, review_uri: URIRef
    ) -> CanonicalRating | None:
        for rating_node in objects(graph, review_uri, "reviewRating"):
            if not isinstance(rating_node, (URIRef | BNode)):
                continue

            name_literal = first_literal(graph, rating_node, "name")
            original_label = literal_to_str(name_literal)
            normalized_label = normalize_rating_label(original_label)
            if not normalized_label:
                continue

            explanation_literals: list[Literal] = []
            for value in objects(graph, rating_node, "ratingExplanation"):
                if isinstance(value, Literal):
                    explanation_literals.append(value)

            explanation = pick_best_literal(explanation_literals)
            rating_value = self._literal_to_float(
                first_literal(graph, rating_node, "ratingValue")
            )
            best_rating = self._literal_to_float(
                first_literal(graph, rating_node, "bestRating")
            )
            worst_rating = self._literal_to_float(
                first_literal(graph, rating_node, "worstRating")
            )

            return CanonicalRating(
                label=normalized_label,
                original_label=original_label,
                explanation=explanation,
                rating_value=rating_value,
                best_rating=best_rating,
                worst_rating=worst_rating,
            )
        return None

    def _find_creation_date(self, graph: Graph, nodes: list[Any]) -> str | None:
        for node in nodes:
            if not isinstance(node, (URIRef | BNode)):
                continue
            date_lit = first_literal(graph, node, "dateCreated")
            if date_lit:
                date_str = literal_to_str(date_lit)
                if date_str:
                    return date_str
        return None
