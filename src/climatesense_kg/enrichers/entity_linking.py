"""Shared machinery for entity-linking enrichers backed by annotate APIs."""

from __future__ import annotations

from dataclasses import asdict
from typing import Any, Literal

import requests

from .. import USER_AGENT
from ..domain import CanonicalClaimReview, EntityMention
from ..processing import ProcessingResult, stable_hash
from .base import Enricher


class TextEntityLinker(Enricher):
    """Annotate claim or review text with entity mentions from one service.

    Owns the targeting semantics shared by the entity-linking providers:
    which reviews are eligible, how subjects are keyed, which text is
    annotated, and how stored mentions are applied back onto the canonical
    models. The enricher name and availability key derive from the entity
    source literal, and subclasses supply the request payload and the
    response parser.
    """

    def __init__(
        self,
        *,
        source: str,
        target: Literal["claim", "review"],
        semantic_config: dict[str, Any],
        api_url: str,
        timeout: int = 20,
        max_workers: int = 8,
    ) -> None:
        super().__init__(
            f"{source}.{target}",
            version="1",
            semantic_config=semantic_config,
            availability_key=source,
            batch_size=1,
            max_workers=max_workers,
            provides=("entities",),
        )
        self.source = source
        self.target = target
        self.api_url = api_url
        self.timeout = timeout
        self.headers = {
            "accept": "application/json",
            "User-Agent": USER_AGENT,
        }

    def eligible_items(
        self, items: list[CanonicalClaimReview]
    ) -> list[CanonicalClaimReview]:
        if self.target == "claim":
            return items
        return [item for item in items if (item.review_text or "").strip()]

    def subject_key(self, item: CanonicalClaimReview) -> str:
        if self.target == "claim":
            return item.claim.uri
        review_text = item.review_text or ""
        digest = stable_hash(review_text)
        return f"review-text/{digest}"

    def input_value(self, item: CanonicalClaimReview) -> Any:
        return {"text": self._text(item)}

    def compute_item(self, item: CanonicalClaimReview) -> ProcessingResult:
        entities = self._extract_entities(self._text(item))
        return ProcessingResult.success(
            {"entities": [asdict(entity) for entity in entities]},
        )

    def apply_item(self, item: CanonicalClaimReview, payload: dict[str, Any]) -> None:
        target_entities = (
            item.claim.analysis.entities
            if self.target == "claim"
            else item.analysis.entities
        )
        target_entities[:] = [
            entity for entity in target_entities if entity.source != self.source
        ]
        target_entities.extend(self._deserialize_entities(payload.get("entities")))

    def request_payload(self, text: str) -> dict[str, Any]:
        """Return the requests keyword arguments describing one annotate call.

        Raises:
            NotImplementedError: From the default, so a provider without
                the hook fails loudly instead of sending an empty request.
        """
        raise NotImplementedError

    def parse_response(self, data: dict[str, Any]) -> list[EntityMention]:
        """Parse one annotate response body into entity mentions.

        Raises:
            NotImplementedError: From the default, so a provider without
                the hook fails loudly instead of returning no entities.
        """
        raise NotImplementedError

    def _text(self, item: CanonicalClaimReview) -> str:
        return (
            item.claim.analysis_text
            if self.target == "claim"
            else item.review_text or ""
        )

    def _extract_entities(self, text: str) -> list[EntityMention]:
        if len(text.strip()) < 10:
            return []
        response = requests.post(
            self.api_url,
            headers=self.headers,
            timeout=self.timeout,
            **self.request_payload(text),
        )
        response.raise_for_status()
        return self.parse_response(response.json())

    @staticmethod
    def _optional_float(value: Any) -> float | None:
        try:
            return float(value)
        except (TypeError, ValueError):
            return None

    @staticmethod
    def _optional_int(value: Any) -> int | None:
        try:
            return int(value)
        except (TypeError, ValueError):
            return None

    def _deserialize_entities(self, value: Any) -> list[EntityMention]:
        if not isinstance(value, list):
            return []
        entities: list[EntityMention] = []
        for item in value:
            if not isinstance(item, dict) or not item.get("uri"):
                continue
            entities.append(
                EntityMention(
                    uri=str(item["uri"]),
                    source=str(item.get("source", self.source)),
                    surface_form=str(item.get("surface_form", "")),
                    types=[str(entity_type) for entity_type in item.get("types", [])],
                    confidence=item.get("confidence"),
                    support=item.get("support"),
                    offset=item.get("offset"),
                )
            )
        return entities
