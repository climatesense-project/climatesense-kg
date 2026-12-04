"""Shared schema.org RDF graph access for processors."""

from collections.abc import Iterator
from typing import Any

from rdflib import BNode, Graph, Literal, URIRef
from rdflib.namespace import RDF, Namespace

SCHEMA_NS = Namespace("https://schema.org/")

_SCHEMA_PERSON_TYPE = SCHEMA_NS["Person"]
_SCHEMA_ORGANIZATION_TYPE = SCHEMA_NS["Organization"]


def objects(graph: Graph, node: Any, predicate_name: str) -> Iterator[Any]:
    yield from graph.objects(node, SCHEMA_NS[predicate_name])


def collect_literals(graph: Graph, node: Any, predicate_name: str) -> list[Literal]:
    literals: list[Literal] = []
    for value in objects(graph, node, predicate_name):
        if isinstance(value, Literal):
            literals.append(value)
    return literals


def first_literal(graph: Graph, node: Any, predicate_name: str) -> Literal | None:
    for value in objects(graph, node, predicate_name):
        if isinstance(value, Literal):
            return value
    return None


def first_term_str(graph: Graph, node: Any, predicate_name: str) -> str | None:
    for value in objects(graph, node, predicate_name):
        if text := term_to_str(value):
            return text
    return None


def term_to_str(value: Any) -> str | None:
    if isinstance(value, (Literal | URIRef)):
        text = str(value).strip()
        return text if text else None
    return None


def literal_to_str(value: Any) -> str | None:
    if isinstance(value, Literal):
        text = str(value).strip()
        return text if text else None
    return None


def resource_label(graph: Graph, resource: Any) -> str | None:
    if isinstance(resource, Literal):
        text = str(resource).strip()
        return text if text else None

    if isinstance(resource, (URIRef | BNode)):
        literal = first_literal(graph, resource, "name")
        if literal is not None:
            text = literal_to_str(literal)
            if text:
                return text

    return None


def pick_best_literal(literals: list[Literal]) -> str | None:
    if not literals:
        return None

    preferred_languages = ("en", "en-us", "en-gb")
    for lang in preferred_languages:
        for literal in literals:
            if literal.language and literal.language.lower() == lang:
                text = str(literal).strip()
                if text:
                    return text

    for literal in literals:
        text = str(literal).strip()
        if text:
            return text

    return None


def resource_types(graph: Graph, resource: Any) -> set[URIRef]:
    types: set[URIRef] = set()
    if isinstance(resource, (URIRef | BNode)):
        for value in graph.objects(resource, RDF.type):
            if isinstance(value, URIRef):
                types.add(value)
    return types


def is_person(graph: Graph, resource: Any) -> bool:
    if isinstance(resource, Literal):
        return True
    if not isinstance(resource, (URIRef | BNode)):
        return False
    return _SCHEMA_PERSON_TYPE in resource_types(graph, resource)


def is_organization(graph: Graph, resource: Any) -> bool:
    if not isinstance(resource, (URIRef | BNode)):
        return False
    return _SCHEMA_ORGANIZATION_TYPE in resource_types(graph, resource)
