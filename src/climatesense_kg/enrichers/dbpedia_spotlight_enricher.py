"""DBpedia Spotlight entity-extraction stages."""

from __future__ import annotations

from typing import Any, Literal

import requests

from ..domain import EntityMention
from .entity_linking import TextEntityLinker


class DBpediaSpotlightEnricher(TextEntityLinker):
    """Extract entities for either canonical claim text or exact review text."""

    def __init__(
        self,
        *,
        target: Literal["claim", "review"],
        api_url: str = "https://api.dbpedia-spotlight.org/en/annotate",
        model_id: str = "dbpedia-spotlight-en",
        confidence: float = 0.5,
        support: int = 20,
        timeout: int = 20,
        max_workers: int = 8,
    ) -> None:
        super().__init__(
            source="dbpedia_spotlight",
            target=target,
            semantic_config={
                "model_id": model_id,
                "confidence": confidence,
                "support": support,
            },
            api_url=api_url,
            timeout=timeout,
            max_workers=max_workers,
        )
        self.confidence = confidence
        self.support = support

    def is_available(self) -> bool:
        try:
            response = requests.post(
                self.api_url,
                headers=self.headers,
                data={"text": "test"},
                timeout=5,
            )
            return response.status_code == 200
        except Exception as exc:
            self.logger.warning("DBpedia Spotlight unavailable: %s", exc)
            return False

    def request_payload(self, text: str) -> dict[str, Any]:
        return {
            "data": {
                "text": text,
                "confidence": str(self.confidence),
                "support": str(self.support),
            }
        }

    def parse_response(self, data: dict[str, Any]) -> list[EntityMention]:
        entities: list[EntityMention] = []
        resources = data.get("Resources", [])
        if not isinstance(resources, list):
            return entities
        for resource in resources:
            try:
                confidence = float(resource.get("@similarityScore", 0))
                if confidence < self.confidence:
                    continue
                entities.append(
                    EntityMention(
                        uri=resource.get("@URI", ""),
                        source="dbpedia_spotlight",
                        surface_form=resource.get("@surfaceForm", ""),
                        types=(
                            resource.get("@types", "").split(",")
                            if resource.get("@types")
                            else []
                        ),
                        confidence=confidence,
                        support=int(resource.get("@support", 0)),
                        offset=int(resource.get("@offset", -1)),
                    )
                )
            except (TypeError, ValueError):
                continue
        return entities
