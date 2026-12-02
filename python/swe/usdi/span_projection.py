"""Source-neutral span/time projection and the mechanical §5 re-slice verifier.

This module owns the *mechanism* side of exact provenance.  A source span
(character offsets, quote hash) and an optional time range (millisecond
timestamps) are projected onto the engine's generic
:class:`swe.graph_boundary.ProvenanceEnvelope`: the character window travels
in ``locator`` (``chars:start-end``) and ``content_sha256``, and the
content-agnostic span/time fields travel in ``properties`` under the frozen
keys ``span_start``, ``span_end``, ``start_ms``, ``end_ms``, ``text_sha256``
and ``time_range_ms``.  No domain unit types are defined or imported here;
the envelope stays source-neutral and the domain layer reads it back through
``locator`` + ``properties``.

The verifier is pure bytes/character mechanics run against preserved
artifacts before anything is written out (spec §5):

1. artifact/version SHA-256 equals sha256 of the preserved bytes;
2. ``document[start:end] == quote`` (re-slice);
3. ``sha256(quote) == text_hash`` (span and every unit).

Rules 4 and 5 (units resolve inside the span; the unit union covers the span
without gaps or overlaps) are generic geometry over :class:`SpanRef` and do
not need domain types either.  A mechanical check is self-checking, never
evidence promotion: every report carries ``verification_claim="UNVERIFIED"``.
"""

from __future__ import annotations

import hashlib
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from swe.graph_boundary import GraphProvenanceError, ProvenanceEnvelope

#: Frozen property keys for span/time projection (spec §8, content-agnostic).
SPAN_START = "span_start"
SPAN_END = "span_end"
START_MS = "start_ms"
END_MS = "end_ms"
TEXT_SHA256 = "text_sha256"
TIME_RANGE_MS = "time_range_ms"

#: Projection keys are reserved: callers cannot override them silently.
_RESERVED_PROPERTIES = frozenset(
    {SPAN_START, SPAN_END, START_MS, END_MS, TEXT_SHA256, TIME_RANGE_MS}
)

#: Mechanical verification is self-checking, never evidence promotion.
VERIFICATION_CLAIM = "UNVERIFIED"

_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_LOCATOR_RE = re.compile(r"^chars:([0-9]+)(-|:)([0-9]+)$")
_TIME_RE = re.compile(r"^(?:([0-9]{1,2}):)?([0-9]{2}):([0-9]{2})\.([0-9]{1,3})$")


class SpanProjectionError(Exception):
    """Base error for span/time projection mechanics."""


class LocatorError(SpanProjectionError):
    """A locator string is not ``chars:start-end`` (or the colon form)."""


class TimeFormatError(SpanProjectionError):
    """A timestamp is not ``HH:MM:SS.mmm`` (hours optional, 1-3 ms digits)."""


class SpanVerificationError(SpanProjectionError):
    """A §5 re-slice rule is broken; never written past this error.

    ``rule`` names the broken rule (see the module docstring); ``span`` is the
    offending span when one is known.
    """

    def __init__(self, rule: str, *, detail: str, span: SpanRef | None = None) -> None:
        where = f" span {span!r}" if span is not None else ""
        super().__init__(f"§5 rule {rule!r} broken{where}: {detail}")
        self.rule = rule
        self.detail = detail
        self.span = span


def sha256_text(text: str) -> str:
    """sha256 of raw UTF-8 text (quote/content hash, not canonical JSON)."""

    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def locator(start: int, end: int) -> str:
    """Format a character window as ``chars:start-end``."""

    if not isinstance(start, int) or not isinstance(end, int) or start < 0 or end < start:
        raise LocatorError(f"invalid character window ({start!r}, {end!r})")
    return f"chars:{start}-{end}"


def parse_locator(text: str) -> tuple[int, int]:
    """Parse ``chars:a-b`` or ``chars:a:b`` back into a character window."""

    match = _LOCATOR_RE.fullmatch(text or "")
    if match is None:
        raise LocatorError(f"locator {text!r} must match chars:start-end")
    start, end = int(match.group(1)), int(match.group(3))
    if end < start:
        raise LocatorError(f"locator {text!r} has end before start")
    return start, end


def timestamp_to_ms(text: str) -> int:
    """Exact milliseconds from a ``HH:MM:SS.mmm`` timestamp (hours optional)."""

    match = _TIME_RE.fullmatch(text or "")
    if match is None:
        raise TimeFormatError(f"timestamp {text!r} must be HH:MM:SS.mmm")
    hours = int(match.group(1) or 0)
    minutes, seconds = int(match.group(2)), int(match.group(3))
    millis = int(match.group(4).ljust(3, "0"))
    if minutes > 59 or seconds > 59:
        raise TimeFormatError(f"timestamp {text!r} has minutes/seconds outside 0..59")
    return ((hours * 60 + minutes) * 60 + seconds) * 1000 + millis


def ms_to_timestamp(ms: int) -> str:
    """Format milliseconds as ``HH:MM:SS.mmm`` (exact round trip)."""

    if not isinstance(ms, int) or ms < 0:
        raise TimeFormatError(f"milliseconds {ms!r} must be a non-negative integer")
    hours, rest = divmod(ms, 3_600_000)
    minutes, rest = divmod(rest, 60_000)
    seconds, millis = divmod(rest, 1_000)
    return f"{hours:02d}:{minutes:02d}:{seconds:02d}.{millis:03d}"


@dataclass(frozen=True, slots=True)
class SpanRef:
    """A character window with its exact-quote hash (no domain semantics).

    ``quote`` is optional so a host can verify a span against a document it
    has not stored the quote for; the hash is then still checked against the
    re-sliced text.
    """

    start: int
    end: int
    text_hash: str
    quote: str | None = None

    def __post_init__(self) -> None:
        if (
            not isinstance(self.start, int)
            or not isinstance(self.end, int)
            or self.start < 0
            or self.end < self.start
        ):
            raise SpanProjectionError(f"invalid span window ({self.start!r}, {self.end!r})")
        if not _SHA256_RE.fullmatch(self.text_hash):
            raise SpanProjectionError("text_hash must be 64 lowercase hex characters")
        if self.quote is not None and not isinstance(self.quote, str):
            raise SpanProjectionError("quote must be a string when present")

    @property
    def locator(self) -> str:
        return locator(self.start, self.end)

    @property
    def length(self) -> int:
        return self.end - self.start


@dataclass(frozen=True, slots=True)
class TimeRange:
    """A millisecond window anchored in the source timeline."""

    start_ms: int
    end_ms: int

    def __post_init__(self) -> None:
        if (
            not isinstance(self.start_ms, int)
            or not isinstance(self.end_ms, int)
            or self.start_ms < 0
            or self.end_ms < self.start_ms
        ):
            raise SpanProjectionError(
                f"invalid time range ({self.start_ms!r}, {self.end_ms!r})"
            )


@dataclass(frozen=True, slots=True)
class TimedSpan:
    """A span with its optional source timeline window (projection input)."""

    span: SpanRef
    time_range: TimeRange | None = None


def project_span(
    source_uri: str,
    span: SpanRef,
    *,
    time_range: TimeRange | None = None,
    media_type: str | None = None,
    observed_at: str | None = None,
    properties: Mapping[str, Any] | None = None,
) -> ProvenanceEnvelope:
    """Project a span onto a source-neutral provenance envelope.

    ``locator`` carries the character window, ``content_sha256`` the quote
    hash, and ``properties`` the content-agnostic span/time fields under the
    frozen keys.  Reserved keys collide loudly instead of being overwritten.
    """

    clashes = sorted(_RESERVED_PROPERTIES.intersection(properties or {}))
    if clashes:
        raise SpanProjectionError(
            f"properties may not override reserved projection keys: {clashes}"
        )
    projected: dict[str, Any] = {
        SPAN_START: span.start,
        SPAN_END: span.end,
        TEXT_SHA256: span.text_hash,
    }
    if time_range is not None:
        projected[START_MS] = time_range.start_ms
        projected[END_MS] = time_range.end_ms
        projected[TIME_RANGE_MS] = [time_range.start_ms, time_range.end_ms]
    projected.update(properties or {})
    envelope = ProvenanceEnvelope(
        source_uri=source_uri,
        locator=span.locator,
        content_sha256=span.text_hash,
        media_type=media_type,
        observed_at=observed_at,
        properties=projected,
    )
    try:
        envelope.validate()
    except GraphProvenanceError as error:
        raise SpanProjectionError(f"projected envelope is invalid: {error}") from error
    return envelope


def verify_artifact_hash(content: bytes, sha256_hex: str) -> bool:
    """§5 rule 1: the artifact hash equals sha256 of the preserved bytes."""

    return hashlib.sha256(content).hexdigest() == sha256_hex


def span_slice(document: str, span: SpanRef) -> str:
    """Re-slice ``document[span.start:span.end]``; out-of-range raises."""

    if span.end > len(document):
        raise SpanVerificationError(
            "span_slice_matches_quote",
            detail=f"span {span.locator} ends at {span.end}, beyond document length {len(document)}",
            span=span,
        )
    return document[span.start : span.end]


def verify_span_quote(document: str, span: SpanRef) -> str:
    """§5 rules 2+3 for one span: re-slice equals the quote, hash equals the slice.

    Returns the verified slice.  Raises :class:`SpanVerificationError` naming
    the broken rule; nothing is ever written past a broken re-slice.
    """

    quote = span_slice(document, span)
    if span.quote is not None and quote != span.quote:
        raise SpanVerificationError(
            "span_slice_matches_quote",
            detail=f"document[{span.start}:{span.end}] != stored quote",
            span=span,
        )
    if sha256_text(quote) != span.text_hash:
        raise SpanVerificationError(
            "hash_matches_quote",
            detail="sha256(re-sliced quote) != text_hash",
            span=span,
        )
    return quote


@dataclass(frozen=True, slots=True)
class SpanVerificationReport:
    """Aggregate §5 rules 1-3 over one document (self-check, never promotion)."""

    spans_total: int
    spans_verified: int
    artifact_hash_matches_bytes: bool | None = None
    span_slice_matches_quote: bool = True
    hash_matches_quote: bool = True
    violations: tuple[str, ...] = ()
    verification_claim: str = VERIFICATION_CLAIM

    @property
    def all_verified(self) -> bool:
        return (
            self.spans_verified == self.spans_total
            and self.span_slice_matches_quote
            and self.hash_matches_quote
            and self.artifact_hash_matches_bytes is not False
        )

    def to_dict(self) -> dict[str, Any]:
        result: dict[str, Any] = {
            "spans_total": self.spans_total,
            "spans_verified": self.spans_verified,
            "span_slice_matches_quote": self.span_slice_matches_quote,
            "hash_matches_quote": self.hash_matches_quote,
            "verification_claim": self.verification_claim,
        }
        if self.artifact_hash_matches_bytes is not None:
            result["artifact_hash_matches_bytes"] = self.artifact_hash_matches_bytes
        if self.violations:
            result["violations"] = list(self.violations)
        return result


def verify_document(
    *,
    document: str,
    spans: Sequence[TimedSpan | SpanRef],
    artifact_bytes: bytes | None = None,
    artifact_sha256: str | None = None,
) -> SpanVerificationReport:
    """Run §5 rules 1-3 over a whole document (offline, deterministic).

    ``artifact_bytes`` + ``artifact_sha256`` must be given together for rule
    1; each span must re-slice exactly and hash-match.  Failures are collected
    into ``violations`` instead of stopping at the first, and the rule
    booleans reflect the aggregate.
    """

    if (artifact_bytes is None) != (artifact_sha256 is None):
        raise SpanProjectionError("artifact_bytes and artifact_sha256 must be given together")
    if artifact_bytes is not None and artifact_sha256 is not None:
        if not isinstance(artifact_bytes, bytes):
            raise SpanProjectionError("artifact_bytes must be bytes")
        hash_ok = verify_artifact_hash(artifact_bytes, artifact_sha256)
    else:
        hash_ok = None

    violations: list[str] = []
    verified = 0
    if hash_ok is False:
        violations.append("artifact_hash_matches_bytes: sha256(bytes) != artifact_sha256")
    for item in spans:
        span = item.span if isinstance(item, TimedSpan) else item
        try:
            verify_span_quote(document, span)
            verified += 1
        except SpanVerificationError as error:
            violations.append(f"{span.locator}: {error.rule}: {error.detail}")
    return SpanVerificationReport(
        spans_total=len(spans),
        spans_verified=verified,
        artifact_hash_matches_bytes=hash_ok,
        span_slice_matches_quote=verified == len(spans),
        hash_matches_quote=verified == len(spans),
        violations=tuple(violations),
    )


@dataclass(frozen=True, slots=True)
class UnitCoverage:
    """§5 rules 4+5 as generic span geometry (no domain unit types)."""

    units_inside_span: bool
    cover_span_without_gap: bool
    gaps: tuple[tuple[int, int], ...] = ()
    overlaps: tuple[tuple[int, int], ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "units_inside_span": self.units_inside_span,
            "units_cover_span_without_gap": self.cover_span_without_gap,
            "gaps": [list(gap) for gap in self.gaps],
            "overlaps": [list(overlap) for overlap in self.overlaps],
        }


def verify_unit_coverage(span: SpanRef, units: Sequence[SpanRef]) -> UnitCoverage:
    """§5 rules 4+5: every unit resolves inside the span and the sorted unit
    union covers the span exactly -- no gaps, no overlaps."""

    ordered = sorted(units, key=lambda unit: (unit.start, unit.end))
    inside = all(span.start <= unit.start and unit.end <= span.end for unit in ordered)
    gaps: list[tuple[int, int]] = []
    overlaps: list[tuple[int, int]] = []
    if not ordered:
        return UnitCoverage(
            units_inside_span=True,
            cover_span_without_gap=False,
            gaps=((span.start, span.end),),
        )
    cursor = span.start
    for unit in ordered:
        if unit.start > cursor:
            gaps.append((cursor, unit.start))
        elif unit.start < cursor:
            overlaps.append((unit.start, cursor))
        cursor = max(cursor, unit.end)
    if cursor < span.end:
        gaps.append((cursor, span.end))
    if cursor > span.end:
        overlaps.append((span.end, cursor))
    return UnitCoverage(
        units_inside_span=inside,
        cover_span_without_gap=not gaps and not overlaps,
        gaps=tuple(gaps),
        overlaps=tuple(overlaps),
    )
