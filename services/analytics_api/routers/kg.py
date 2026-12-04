"""Knowledge graph metrics endpoints."""

from __future__ import annotations

from fastapi import APIRouter

from ..schemas.kg import (
    ClaimFactorDistributions,
    ClassDistribution,
    CoreCounts,
    EnrichmentCoverage,
    EntityMentionCount,
    FactorDistributionItem,
    GraphTripleCount,
)
from ..services.query_registry import SPARQL_QUERIES
from ..services.sparql import sparql_select_async

router = APIRouter(prefix="/metrics/kg", tags=["knowledge-graph"])


def _format_factor_label(value: str, category: str | None = None) -> str:
    """Convert a slug string into a human friendly label."""
    if not value:
        return "Unknown"
    if category == "climate_related":
        lowered = value.lower()
        if lowered == "true":
            return "Climate Related"
        if lowered == "false":
            return "Not Climate Related"
    return value.replace("_", " ").replace("-", " ").title()


@router.get("/triple-volume", response_model=list[GraphTripleCount])
async def triple_volume() -> list[GraphTripleCount]:
    rows = await sparql_select_async(SPARQL_QUERIES["triple_volume"])
    return [
        GraphTripleCount(
            graph=row.get("graph"), triple_count=int(row.get("tripleCount", 0))
        )
        for row in rows
    ]


@router.get("/class-distribution", response_model=list[ClassDistribution])
async def class_distribution() -> list[ClassDistribution]:
    rows = await sparql_select_async(SPARQL_QUERIES["class_distribution"])
    return [
        ClassDistribution(class_uri=row.get("class"), count=int(row.get("count", 0)))
        for row in rows
    ]


@router.get("/core-counts", response_model=CoreCounts)
async def core_counts() -> CoreCounts:
    rows = await sparql_select_async(SPARQL_QUERIES["core_counts"])
    row = rows[0] if rows else {}
    return CoreCounts(
        total_claim_reviews=int(row.get("totalClaimReviews", 0)),
        total_claims=int(row.get("totalClaims", 0)),
        total_ratings=int(row.get("totalRatings", 0)),
    )


@router.get("/enrichment-coverage", response_model=EnrichmentCoverage)
async def enrichment_coverage() -> EnrichmentCoverage:
    rows = await sparql_select_async(SPARQL_QUERIES["enrichment_coverage"])
    row = rows[0] if rows else {}
    return EnrichmentCoverage(
        total_claims=int(row.get("totalClaims", 0)),
        claims_with_emotion=int(row.get("claimsWithEmotion", 0)),
        claims_with_sentiment=int(row.get("claimsWithSentiment", 0)),
        claims_with_political_leaning=int(row.get("claimsWithPoliticalLeaning", 0)),
        claims_with_conspiracy=int(row.get("claimsWithConspiracy", 0)),
        claims_with_tropes=int(row.get("claimsWithTropes", 0)),
        claims_with_persuasion_techniques=int(
            row.get("claimsWithPersuasionTechniques", 0)
        ),
        claims_with_climate_relatedness=int(row.get("claimsWithClimateRelatedness", 0)),
    )


@router.get("/entities", response_model=list[EntityMentionCount])
async def top_entities() -> list[EntityMentionCount]:
    rows = await sparql_select_async(SPARQL_QUERIES["entities"])
    return [
        EntityMentionCount(
            graph=row.get("graph"),
            entity_uri=row.get("entity"),
            mentions=int(row.get("mentions", 0)),
        )
        for row in rows
    ]


@router.get("/claim-factors", response_model=ClaimFactorDistributions)
async def claim_factors() -> ClaimFactorDistributions:
    rows = await sparql_select_async(SPARQL_QUERIES["claim_factors"])

    buckets: dict[str, list[FactorDistributionItem]] = {
        "sentiment": [],
        "political_leaning": [],
        "climate_related": [],
        "emotion": [],
        "tropes": [],
        "persuasion_techniques": [],
        "conspiracies_mentioned": [],
        "conspiracies_promoted": [],
    }

    for row in rows:
        category = row.get("category")
        if category not in buckets:
            continue

        raw_value = (row.get("value") or "").strip()
        count = int(row.get("count", 0))
        item = FactorDistributionItem(
            value=raw_value,
            label=_format_factor_label(raw_value, category),
            count=count,
        )
        buckets[category].append(item)

    for values in buckets.values():
        values.sort(key=lambda item: item.count, reverse=True)

    return ClaimFactorDistributions(**buckets)
