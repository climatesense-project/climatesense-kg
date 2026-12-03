"""ReFinED entity-extraction stages."""

from __future__ import annotations

from typing import Any, Literal

import requests

from ..domain import EntityMention
from .entity_linking import TextEntityLinker
from .wikidata import wikidata_entity_uri


class RefinedEnricher(TextEntityLinker):
    """Extract Wikidata entities for either canonical claim text or exact review text."""

    def __init__(
        self,
        *,
        target: Literal["claim", "review"],
        api_url: str = "https://refined.tools.eurecom.fr/annotate_text",
        confidence: float = 0.5,
        timeout: int = 20,
        max_workers: int = 8,
    ) -> None:
        super().__init__(
            source="refined",
            target=target,
            semantic_config={"confidence": confidence},
            api_url=api_url,
            timeout=timeout,
            max_workers=max_workers,
        )
        self.confidence = confidence

    def is_available(self) -> bool:
        try:
            response = requests.post(
                self.api_url,
                headers=self.headers,
                json={"text": "test"},
                timeout=5,
            )
            return response.status_code == 200
        except Exception as exc:
            self.logger.warning("ReFinED unavailable: %s", exc)
            return False

    def request_payload(self, text: str) -> dict[str, Any]:
        return {"json": {"text": text}}

    def parse_response(self, data: dict[str, Any]) -> list[EntityMention]:
        entities: list[EntityMention] = []
        spans = data.get("spans")
        if not isinstance(spans, list):
            return entities
        for span in spans:
            if not isinstance(span, dict):
                continue
            entity = self._parse_span(span)
            if entity is not None:
                entities.append(entity)
        return entities

    def _parse_span(self, span: dict[str, Any]) -> EntityMention | None:
        if span.get("coarse_type") != "MENTION":
            return None
        linked = span.get("entity")
        if not isinstance(linked, dict):
            return None
        qid = str(linked.get("qid") or "")
        if not qid:
            return None
        confidence = self._optional_float(span.get("confidence"))
        if confidence is not None and confidence < self.confidence:
            return None
        return EntityMention(
            uri=wikidata_entity_uri(qid),
            source="refined",
            surface_form=str(span.get("text") or ""),
            types=self._type_uris(span),
            confidence=confidence,
            offset=self._optional_int(span.get("start")),
        )

    @staticmethod
    def _type_uris(span: dict[str, Any]) -> list[str]:
        types = span.get("types")
        if not isinstance(types, list):
            return []
        return [
            wikidata_entity_uri(str(item["id"]))
            for item in types
            if isinstance(item, dict) and item.get("id")
        ]
