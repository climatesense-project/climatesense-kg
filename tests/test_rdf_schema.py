"""Tests for the shared schema.org RDF access used by the RDF processors."""

from rdflib import Graph, Literal, URIRef

from climatesense_kg.processors.rdf_schema import (
    first_term_str,
    is_organization,
    is_person,
    literal_to_str,
    pick_best_literal,
    resource_label,
    term_to_str,
)

_GRAPH = Graph().parse(
    data="""
        @prefix schema: <https://schema.org/> .
        @prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .

        <https://source.example/author> a schema:Person ;
            schema:name "Jane Doe" .

        <https://source.example/publisher> a schema:Organization ;
            schema:name "Example Org" ;
            rdfs:label "Unrelated label" .

        <https://source.example/review> schema:url "https://source.example/review" .
    """,
    format="turtle",
)


def test_pick_best_literal_prefers_english() -> None:
    literals = [
        Literal("Erklärung", lang="de"),
        Literal("  Statement  ", lang="en"),
    ]

    assert pick_best_literal(literals) == "Statement"


def test_pick_best_literal_falls_back_to_first_non_empty() -> None:
    literals = [Literal("Erklärung", lang="de"), Literal("Statement", lang="fr")]

    assert pick_best_literal(literals) == "Erklärung"


def test_pick_best_literal_returns_none_without_usable_text() -> None:
    assert pick_best_literal([Literal("  ", lang="fr")]) is None
    assert pick_best_literal([]) is None


def test_term_to_str_accepts_uris_and_strips() -> None:
    assert (
        term_to_str(URIRef("https://source.example/review"))
        == "https://source.example/review"
    )
    assert term_to_str(Literal("  padded  ")) == "padded"
    assert term_to_str(Literal("   ")) is None
    assert term_to_str(None) is None


def test_literal_to_str_rejects_uris() -> None:
    assert literal_to_str(URIRef("https://source.example/review")) is None
    assert literal_to_str(Literal("text")) == "text"


def test_type_discrimination_separates_person_and_organization() -> None:
    author = URIRef("https://source.example/author")
    publisher = URIRef("https://source.example/publisher")

    assert is_person(_GRAPH, author)
    assert not is_organization(_GRAPH, author)
    assert is_organization(_GRAPH, publisher)
    assert not is_person(_GRAPH, publisher)
    assert is_person(_GRAPH, Literal("Jane Doe"))
    assert not is_person(_GRAPH, URIRef("https://source.example/untyped"))
    assert not is_organization(_GRAPH, URIRef("https://source.example/untyped"))


def test_resource_label_reads_schema_name_only() -> None:
    publisher = URIRef("https://source.example/publisher")

    assert resource_label(_GRAPH, publisher) == "Example Org"
    assert resource_label(_GRAPH, Literal("  Jane  ")) == "Jane"
    assert resource_label(_GRAPH, URIRef("https://source.example/untyped")) is None


def test_first_term_str_scopes_to_schema_predicates() -> None:
    publisher = URIRef("https://source.example/publisher")

    assert first_term_str(_GRAPH, publisher, "name") == "Example Org"
    assert first_term_str(_GRAPH, publisher, "url") is None
