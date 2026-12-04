"""Desmog data processor for ClimateSense KG."""

from collections.abc import Iterator
from html import unescape
import re
from typing import Any
from urllib.parse import urlparse

from rdflib import Graph, Literal, URIRef
from rdflib.namespace import RDF, RDFS
from rdflib.term import Node

from ..domain import CanonicalClaim, OrganizationReference, SourceReviewRecord
from ..utils.text_processing import collect_urls
from .base import BaseProcessor
from .rdf_schema import SCHEMA_NS, term_to_str

_MIN_CLAIM_ALPHANUMERIC_CHARACTERS = 4
_MIN_CLAIM_TOKENS = 2


class DesmogProcessor(BaseProcessor):
    """Processor for DeSmog claims stored as RDF Turtle."""

    source_type = "desmog"

    def process(self, raw_data: bytes) -> Iterator[SourceReviewRecord]:
        """Parse RDF content and yield source observations."""
        graph = Graph()
        graph.parse(data=raw_data.decode("utf-8"), format="turtle")

        for claim_uri in graph.subjects(RDF.type, SCHEMA_NS.Claim):
            if not isinstance(claim_uri, URIRef):
                self.logger.warning(
                    "Skipping claim %s because it is not a URIRef", claim_uri
                )
                continue
            try:
                canonical_review = self._build_claim_review(graph, claim_uri)
            except Exception as exc:
                self.logger.warning(
                    "Skipping claim %s due to error: %s", claim_uri, exc
                )
                continue

            yield canonical_review

    def _build_claim_review(
        self, graph: Graph, claim_uri: URIRef
    ) -> SourceReviewRecord:
        """Convert a schema:Claim node into a source observation."""
        claim_text = term_to_str(graph.value(claim_uri, SCHEMA_NS.abstract))
        if not claim_text:
            raise ValueError("claim missing schema:abstract")

        review_url = term_to_str(graph.value(claim_uri, SCHEMA_NS.url))
        if not review_url:
            raise ValueError("claim missing schema:url")

        claim = CanonicalClaim(
            text=claim_text,
            appearances=self._extract_appearances(graph, claim_uri, review_url),
        )
        tokens = re.findall(r"\w+", claim.text, flags=re.UNICODE)
        alphanumeric_count = sum(character.isalnum() for character in claim.text)
        if (
            len(tokens) < _MIN_CLAIM_TOKENS
            or alphanumeric_count < _MIN_CLAIM_ALPHANUMERIC_CHARACTERS
        ):
            raise ValueError("claim text is a DeSmog extraction fragment")

        organization = self._build_organization(graph, claim_uri)
        if not organization:
            raise ValueError("claim missing publisher with an HTTP(S) URL")

        # Get date_published from the archivedAt source
        date_published = None
        archived_ref = graph.value(claim_uri, SCHEMA_NS.archivedAt)
        if archived_ref:
            date_published = term_to_str(
                graph.value(archived_ref, SCHEMA_NS.datePublished)
            )

        return self._source_record(
            claim=claim,
            review_url=review_url,
            organization=organization,
            native_id=str(claim_uri),
            date_published=date_published,
            language=term_to_str(graph.value(claim_uri, SCHEMA_NS.inLanguage)),
            rating=None,
            review_text=term_to_str(graph.value(claim_uri, SCHEMA_NS.description)),
        )

    def _extract_appearances(
        self, graph: Graph, claim_uri: URIRef, review_url: str
    ) -> list[str]:
        candidates: list[str] = []

        for archived_ref in graph.objects(claim_uri, SCHEMA_NS.archivedAt):
            citation_literal = graph.value(archived_ref, SCHEMA_NS.citation)
            for url in self._extract_urls_from_literal(citation_literal):
                candidates.append(url)

            archive_url = term_to_str(graph.value(archived_ref, SCHEMA_NS.url))
            if archive_url:
                candidates.append(archive_url)
            elif isinstance(archived_ref, URIRef):
                candidates.append(str(archived_ref))

        candidates.append(review_url)

        # Citation HTML mixes in relative hrefs; only absolute URLs qualify.
        return collect_urls(
            url
            for url in candidates
            if url.lower().startswith(("http://", "https://", "//"))
        )

    def _build_organization(
        self, graph: Graph, claim_uri: URIRef
    ) -> OrganizationReference | None:
        publisher = graph.value(claim_uri, SCHEMA_NS.publisher)
        if publisher is None:
            return None

        publisher_name = self._get_resource_label(graph, publisher)
        publisher_url = None

        if isinstance(publisher, URIRef):
            publisher_url = str(publisher)
            if not publisher_name:
                publisher_name = self._name_from_url(publisher_url)

        if not publisher_name and isinstance(publisher, Literal):
            publisher_name = str(publisher)

        if not publisher_name or not publisher_url:
            return None

        return OrganizationReference(name=publisher_name, website=publisher_url)

    def _get_resource_label(self, graph: Graph, resource: Node) -> str | None:
        if isinstance(resource, Literal):
            return str(resource)

        label = graph.value(resource, SCHEMA_NS.name)
        if isinstance(label, Literal):
            return str(label)

        label = graph.value(resource, RDFS.label)
        if isinstance(label, Literal):
            return str(label)

        return None

    def _extract_urls_from_literal(self, literal: Any) -> list[str]:
        text = term_to_str(literal)
        if not text:
            return []

        decoded = unescape(text)
        candidates: list[str] = []

        candidates.extend(
            re.findall(r"href\s*=\s*['\"]([^'\"]+)['\"]", decoded, flags=re.IGNORECASE)
        )

        candidates.extend(
            re.findall(r"https?://[\w\-._~:/?#\[\]@!$&'()*+,;=%]+", decoded)
        )

        unique: list[str] = []
        seen: set[str] = set()
        for url in candidates:
            if url in seen:
                continue
            seen.add(url)
            unique.append(url)

        return unique

    def _name_from_url(self, url: str) -> str:
        parsed = urlparse(url)
        hostname = parsed.netloc or parsed.path
        return hostname.rstrip("/") if hostname else url
