"""OpenTapioca entity-extraction stages."""

from __future__ import annotations

from typing import Any, Literal

import requests

from ..domain import EntityMention
from .entity_linking import TextEntityLinker
from .wikidata import wikidata_entity_uri


class OpenTapiocaEnricher(TextEntityLinker):
    """Extract Wikidata entities for either canonical claim text or exact review text."""

    def __init__(
        self,
        *,
        target: Literal["claim", "review"],
        api_url: str = "https://opentapioca.tools.eurecom.fr/api/annotate",
        confidence: float = 0.5,
        timeout: int = 20,
        max_workers: int = 8,
    ) -> None:
        super().__init__(
            source="opentapioca",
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
                data={"query": "test"},
                timeout=5,
            )
            return response.status_code == 200
        except Exception as exc:
            self.logger.warning("OpenTapioca unavailable: %s", exc)
            return False

    def request_payload(self, text: str) -> dict[str, Any]:
        return {"data": {"query": text}}

    def parse_response(self, data: dict[str, Any]) -> list[EntityMention]:
        entities: list[EntityMention] = []
        annotations = data.get("annotations")
        if not isinstance(annotations, list):
            return entities
        document_text = str(data.get("text") or "")
        for annotation in annotations:
            if not isinstance(annotation, dict):
                continue
            entity = self._parse_annotation(annotation, document_text)
            if entity is not None:
                entities.append(entity)
        return entities

    def _parse_annotation(
        self, annotation: dict[str, Any], document_text: str
    ) -> EntityMention | None:
        qid = str(annotation.get("best_qid") or "")
        if not qid:
            return None
        tag = self._best_tag(annotation, qid)
        if tag is None:
            return None
        confidence = self._optional_float(tag.get("score"))
        if confidence is not None and confidence < self.confidence:
            return None
        return EntityMention(
            uri=wikidata_entity_uri(qid),
            source="opentapioca",
            surface_form=self._surface_form(annotation, document_text),
            types=self._type_uris(tag),
            support=self._optional_int(tag.get("nb_sitelinks")),
            offset=self._optional_int(annotation.get("start")),
        )

    @staticmethod
    def _best_tag(annotation: dict[str, Any], qid: str) -> dict[str, Any] | None:
        tags = annotation.get("tags")
        if not isinstance(tags, list):
            return None
        for tag in tags:
            if isinstance(tag, dict) and str(tag.get("id") or "") == qid:
                return tag
        first = tags[0] if tags else None
        return first if isinstance(first, dict) else None

    @staticmethod
    def _surface_form(annotation: dict[str, Any], document_text: str) -> str:
        start = annotation.get("start")
        end = annotation.get("end")
        if isinstance(start, int) and isinstance(end, int):
            return document_text[start:end]
        return str(annotation.get("best_tag_label") or "")

    @staticmethod
    def _type_uris(tag: dict[str, Any]) -> list[str]:
        types = tag.get("types")
        if not isinstance(types, dict):
            return []
        return [
            wikidata_entity_uri(str(qid))
            for qid, predicted in types.items()
            if predicted
        ]
