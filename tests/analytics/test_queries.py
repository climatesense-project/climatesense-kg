"""Regression checks for analytics query semantics."""

from pathlib import Path

from rdflib import Dataset, URIRef
from rdflib.namespace import RDF, Namespace

_QUERY_DIR = (
    Path(__file__).parents[2]
    / "services"
    / "analytics_api"
    / "analytics_api"
    / "queries"
    / "kg"
)

_GRAPH_BASE = "http://data.climatesense-project.eu/graph/"
_SCHEMA = Namespace("http://schema.org/")
_CIMPLE = Namespace("http://data.cimple.eu/ontology#")
_CS = Namespace("http://data.climatesense-project.eu/ontology#")
_DCAT = Namespace("http://www.w3.org/ns/dcat#")


def test_enrichment_coverage_counts_distinct_claims_per_dimension() -> None:
    query = (_QUERY_DIR / "enrichment_coverage.rq").read_text(encoding="utf-8")
    # The endpoint matches unquoted patterns across every named graph.
    dataset = Dataset(default_union=True)
    claims = dataset.graph(URIRef(f"{_GRAPH_BASE}fixture"))

    def seed(name: str) -> URIRef:
        claim = URIRef(f"urn:{name}")
        claims.add((claim, RDF.type, _SCHEMA.Claim))
        return claim

    seed("plain")
    emotional = seed("emotional")
    claims.add((emotional, _CIMPLE.hasEmotion, URIRef("urn:joy")))
    claims.add((emotional, _CIMPLE.hasEmotion, URIRef("urn:anger")))
    claims.add((seed("sentimental"), _CIMPLE.hasSentiment, URIRef("urn:negative")))
    claims.add((seed("leaning"), _CIMPLE.hasPoliticalLeaning, URIRef("urn:left")))
    claims.add((seed("mentions"), _CIMPLE.mentionsConspiracy, URIRef("urn:conspiracy")))
    claims.add((seed("promotes"), _CIMPLE.promotesConspiracy, URIRef("urn:conspiracy")))
    claims.add((seed("tropes"), _CIMPLE.hasTrope, URIRef("urn:trope")))
    claims.add(
        (seed("persuasion"), _CIMPLE.hasPersuasionTechnique, URIRef("urn:technique"))
    )
    claims.add((seed("related"), _CS.isClimateRelated, URIRef("urn:climate")))

    (row,) = dataset.query(query)

    assert int(row.totalClaims) == 9
    assert int(row.claimsWithEmotion) == 1
    assert int(row.claimsWithSentiment) == 1
    assert int(row.claimsWithPoliticalLeaning) == 1
    assert int(row.claimsWithConspiracy) == 2
    assert int(row.claimsWithTropes) == 1
    assert int(row.claimsWithPersuasionTechniques) == 1
    assert int(row.claimsWithClimateRelatedness) == 1


def test_triple_volume_counts_triples_per_catalog_listed_graph() -> None:
    query = (_QUERY_DIR / "triple_volume.rq").read_text(encoding="utf-8")
    dataset = Dataset()
    catalog = dataset.graph(URIRef(f"{_GRAPH_BASE}catalog"))
    first = dataset.graph(URIRef(f"{_GRAPH_BASE}first"))
    second = dataset.graph(URIRef(f"{_GRAPH_BASE}second"))
    unlisted = dataset.graph(URIRef(f"{_GRAPH_BASE}unlisted"))

    catalog.add(
        (URIRef(f"{_GRAPH_BASE}catalog"), _DCAT.dataset, URIRef(f"{_GRAPH_BASE}first"))
    )
    catalog.add(
        (URIRef(f"{_GRAPH_BASE}catalog"), _DCAT.dataset, URIRef(f"{_GRAPH_BASE}second"))
    )
    for index in range(3):
        first.add((URIRef(f"urn:s{index}"), _SCHEMA.mentions, URIRef("urn:o")))
    for index in range(5):
        second.add((URIRef(f"urn:t{index}"), _SCHEMA.mentions, URIRef("urn:o")))
    unlisted.add((URIRef("urn:x"), _SCHEMA.mentions, URIRef("urn:o")))

    rows = {
        str(row.graph).removeprefix(_GRAPH_BASE): int(row.tripleCount)
        for row in dataset.query(query)
    }

    assert rows == {"catalog": 2, "first": 3, "second": 5}


def test_entities_query_ranks_per_graph() -> None:
    query = (_QUERY_DIR / "entities.rq").read_text(encoding="utf-8")
    dataset = Dataset()
    dbpedia = dataset.graph(URIRef(f"{_GRAPH_BASE}dbpedia-enricher"))
    wikidata = dataset.graph(URIRef(f"{_GRAPH_BASE}wikidata-enricher"))

    for rank in range(1, 27):
        for claim in range(1, rank + 1):
            dbpedia.add(
                (
                    URIRef(f"urn:c{claim}"),
                    _SCHEMA.mentions,
                    URIRef(f"urn:e{rank}"),
                )
            )
    wikidata.add((URIRef("urn:c1"), _SCHEMA.mentions, URIRef("urn:w1")))
    for claim in range(1, 10):
        wikidata.add((URIRef(f"urn:c{claim}"), _SCHEMA.mentions, URIRef("urn:e2")))

    rows = {
        (str(row.graph).removeprefix(_GRAPH_BASE), str(row.entity)): int(row.mentions)
        for row in dataset.query(query)
    }

    dbpedia_rows = {e: m for (g, e), m in rows.items() if g == "dbpedia-enricher"}
    wikidata_rows = {e: m for (g, e), m in rows.items() if g == "wikidata-enricher"}

    assert len(dbpedia_rows) == 25
    assert "urn:e1" not in dbpedia_rows
    assert dbpedia_rows["urn:e2"] == 2
    assert dbpedia_rows["urn:e26"] == 26
    assert wikidata_rows["urn:e2"] == 9
    assert wikidata_rows["urn:w1"] == 1
