"""Opaque, lossless TextUnit records for the SWE execution seam."""
from __future__ import annotations

import hashlib
import re
from dataclasses import dataclass, field
from typing import Any, Mapping

_SHA = re.compile(r"^[0-9a-f]{64}$")
_LOCATOR = re.compile(r"^chars:(\d+)-(\d+)$")


class TextUnitError(ValueError):
    """A TextUnit mechanical validation failed."""


class TextUnitNotFoundError(TextUnitError):
    """A requested unit was not materialized in this store."""


class TextUnitCoverageError(TextUnitError):
    """Coverage is incomplete or overlaps; no silent truncation."""


class TextUnitGraphError(TextUnitError):
    """The active graph is not the store's textunit graph."""


class TextUnitReplayError(TextUnitError):
    """Replay cannot rehydrate TextUnits from the authoritative graph."""


class TextUnitRelationError(TextUnitError):
    """A relation target is external and cannot be a traversable edge here."""


@dataclass(frozen=True, slots=True)
class TextUnitRecord:
    unit_id: str
    source_uri: str
    document_version: str
    content_sha256: str
    raw_locator: str
    raw_text_sha256: str
    quote: str | None = None
    normalization_version: str = ""
    normalized_locator: str = ""
    coverage_sha256: str = ""
    parser_version: str = ""
    structure: Mapping[str, Any] = field(default_factory=dict)
    relations: tuple[Mapping[str, Any], ...] = ()

    def __post_init__(self) -> None:
        if not self.unit_id.strip():
            raise TextUnitError("unit_id must be non-empty")
        if not self.source_uri.strip() or not self.document_version.strip():
            raise TextUnitError("source_uri and document_version must be non-empty")
        if not _SHA.fullmatch(self.content_sha256) or not _SHA.fullmatch(self.raw_text_sha256):
            raise TextUnitError("sha256 fields must be 64 lowercase hex")
        m = _LOCATOR.fullmatch(self.raw_locator)
        if not m:
            raise TextUnitError("raw_locator must be chars:START-END")
        start, end = int(m.group(1)), int(m.group(2))
        if start < 0 or end <= start:
            raise TextUnitError("raw_locator must be a non-empty forward span")
        if self.quote is not None and hashlib.sha256(self.quote.encode()).hexdigest() != self.raw_text_sha256:
            raise TextUnitError("quote hash does not match raw_text_sha256")
        if self.coverage_sha256 and not _SHA.fullmatch(self.coverage_sha256):
            raise TextUnitError("coverage_sha256 must be 64 lowercase hex")
        if self.normalized_locator and not _LOCATOR.fullmatch(self.normalized_locator):
            raise TextUnitError("normalized_locator must be chars:START-END")

    def properties(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "unit_id": self.unit_id,
            "source_uri": self.source_uri,
            "document_version": self.document_version,
            "content_sha256": self.content_sha256,
            "raw_locator": self.raw_locator,
            "raw_text_sha256": self.raw_text_sha256,
            "normalization_version": self.normalization_version,
            "normalized_locator": self.normalized_locator,
            "coverage_sha256": self.coverage_sha256,
            "parser_version": self.parser_version,
            "structure": dict(self.structure),
            "relations": [dict(r) for r in self.relations],
        }
        if self.quote is not None:
            payload["quote"] = self.quote
        return payload


@dataclass(frozen=True, slots=True)
class Materialization:
    document_version: str
    units: tuple[TextUnitRecord, ...]
    replayed: bool = False
    trace: Any = None

    @property
    def coverage(self) -> tuple[tuple[int, int], ...]:
        spans = []
        for unit in self.units:
            m = _LOCATOR.fullmatch(unit.raw_locator)
            assert m is not None
            spans.append((int(m.group(1)), int(m.group(2))))
        return tuple(sorted(spans))
