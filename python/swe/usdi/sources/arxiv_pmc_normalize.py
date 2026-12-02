"""Fulltext -> span/segment normalization (version-aware), §5-verified.

Ported with attribution from the verified USDI arXiv/medRxiv/Europe PMC track
(read-only source, branch ``exp-src/arxiv-pmc``):

    expansive_discovery/workstreams/arxiv_pmc/src/usdi_arxiv_pmc/normalizer.py
    expansive_discovery/workstreams/arxiv_pmc/src/usdi_arxiv_pmc/hashes.py

Adaptation to the SWE seam: the trace's domain ``TextUnit`` type stays in the
Research layer (spec v2 §7) -- this module emits source-neutral
:class:`swe.usdi.span_projection.SpanRef` windows plus a private ``_Segment``
record carrying the swe_full_doc conventions (``heading_path``, ``ordinal``)
that the Research projection layer can read from the written JSONL.  The §5
exact rule is verified mechanically through the engine verifier
(:func:`swe.usdi.span_projection.verify_document` for rules 1-3 and
:func:`swe.usdi.span_projection.verify_unit_coverage` for rules 4-5) against
preserved bytes before anything is returned; ``verification`` stays
``UNVERIFIED`` by policy (self-check, never evidence promotion).

PDF text extraction uses the workspace-vendored ``pypdf`` (see
``_vendor/pypdf``); JATS/Atom/JSON parsing is stdlib.  PDF-derived text is
lossy vs the rendered layout (figures/tables/math) and is labelled partial.
"""

from __future__ import annotations

import json
import re
import xml.etree.ElementTree as ET
from dataclasses import dataclass
from io import BytesIO
from pathlib import Path
from typing import Any, Iterable

from swe.usdi.span_projection import (
    SpanRef,
    SpanVerificationError,
    verify_document,
    verify_unit_coverage,
)

from .arxiv_pmc_common import content_id, sha256_hex

DEFAULT_MAX_CHARS = 8000  # swe_full_doc max_chars
DEFAULT_MIN_CHARS = 200
_HEADING_WORDS = {
    "abstract", "introduction", "conclusions", "conclusion", "references",
    "appendix", "acknowledgments", "acknowledgements", "related work",
    "methods", "method", "results", "result", "discussion", "summary",
    "background", "future work", "limitations",
}
_HEADING_RE = re.compile(r"^\s*(\d+(?:\.\d+)*[.)]?)\s+[A-Z][^\n]{1,80}$")
_WORD_HEADING_RE = re.compile(r"^\s*([A-Za-z][A-Za-z \-]{1,60})\s*$")

_PARAGRAPH_SEP_RE = re.compile(r"\n[ \t]*\n+")


@dataclass(frozen=True, slots=True)
class _Segment:
    """One flat unit window over the derived text artifact.

    Source-neutral: the span window travels as a ``SpanRef`` (locator
    ``chars:start-end``, ``text_hash``, exact quote); the extra fields are the
    swe_full_doc segmentation conventions for the Research projection layer.
    """

    start: int
    end: int
    quote: str
    text_hash: str
    heading_path: tuple[str, ...] = ()
    ordinal: int = 0

    def as_span(self) -> SpanRef:
        return SpanRef(self.start, self.end, self.text_hash, quote=self.quote)

    def public(self, *, unit_id: str, span_id: str) -> dict[str, Any]:
        return {
            "unit_id": unit_id,
            "span_id": span_id,
            "start": self.start,
            "end": self.end,
            "text_hash": self.text_hash,
            "parent_id": None,
            "ordinal": self.ordinal,
            "heading_path": list(self.heading_path),
            "locator": f"chars:{self.start}-{self.end}",
            "quote": self.quote,
        }


def _normalize_newlines(text: str) -> str:
    return text.replace("\r\n", "\n").replace("\r", "\n")


def _is_heading_line(line: str) -> bool:
    line = line.strip()
    if not line:
        return False
    if _HEADING_RE.match(line):
        return True
    m = _WORD_HEADING_RE.match(line)
    if m and m.group(1).strip().lower() in _HEADING_WORDS:
        return True
    return False


def _heading_level(line: str) -> int | None:
    m = _HEADING_RE.match(line)
    if m:
        return m.group(1).count(".") + 1
    return 0


def _split_paragraphs(text: str) -> list[tuple[int, int]]:
    """Spans of text split at blank-line separators; separators belong to the
    following paragraph, so spans tile [0, len(text)) exactly."""
    spans: list[tuple[int, int]] = []
    pos = 0
    for m in _PARAGRAPH_SEP_RE.finditer(text):
        if m.start() > pos:
            spans.append((pos, m.start()))
        pos = m.start()
    if pos < len(text):
        spans.append((pos, len(text)))
    return spans or ([(0, len(text))] if text else [])


def _chunk_spans(spans: list[tuple[int, int]], text: str, max_chars: int) -> list[tuple[int, int]]:
    """Merge consecutive paragraph spans into chunks of at most max_chars.

    A single paragraph longer than max_chars remains its own unit (never
    split mid-paragraph, so no quote ever re-slices differently).
    """
    chunks: list[tuple[int, int]] = []
    cur_start: int | None = None
    cur_end = 0
    for start, end in spans:
        if cur_start is None:
            cur_start, cur_end = start, end
            continue
        if end - cur_start <= max_chars:
            cur_end = end
        else:
            chunks.append((cur_start, cur_end))
            cur_start, cur_end = start, end
    if cur_start is not None:
        chunks.append((cur_start, cur_end))
    return chunks


def segment_text(
    text: str,
    *,
    max_chars: int = DEFAULT_MAX_CHARS,
    min_chars: int = DEFAULT_MIN_CHARS,
) -> list[_Segment]:
    """Deterministic paragraph-based segmentation with naive heading paths.

    Segments tile [0, len(text)) with no gap; quotes are exact slices, so the
    exact rule (re-slice + sha256) can be verified byte-for-byte later.  The
    naive heading detector is documented and tested, never trusted as ground
    truth.
    """
    text = _normalize_newlines(text)
    if not text:
        return []
    spans = _split_paragraphs(text)
    chunks = _chunk_spans(spans, text, max_chars)
    segments: list[_Segment] = []
    heading_path: list[str] = []
    for ordinal, (start, end) in enumerate(chunks):
        path_at_start = tuple(heading_path)
        # scan heading lines inside this chunk; they affect later chunks
        for line in text[start:end].split("\n"):
            if _is_heading_line(line):
                level = _heading_level(line)
                name = line.strip()
                if level is None or level == 0:
                    heading_path = [name]
                else:
                    heading_path = (heading_path[: level - 1] + [name]) if level >= 1 else [name]
        quote = text[start:end]
        segments.append(
            _Segment(
                start=start,
                end=end,
                quote=quote,
                text_hash=sha256_hex(quote),
                heading_path=path_at_start,
                ordinal=ordinal,
            )
        )
    return segments


# ---------------------------------------------------------------------------
# JATS (medRxiv / Europe PMC fullTextXML)

def _local(tag: str) -> str:
    return tag.rsplit("}", 1)[-1]


def _text_of(el) -> str:
    return "".join(el.itertext()).strip()


@dataclass(frozen=True, slots=True)
class Block:
    """A text block with a heading path (JATS structural output)."""

    kind: str  # "heading" | "text"
    text: str
    path: tuple[str, ...] = ()


def jats_blocks(xml_bytes: bytes) -> list[Block]:
    """Walk a JATS article in document order into heading/text blocks.

    Structural headings become ``heading`` blocks with a heading path; body
    paragraphs become ``text`` blocks.  Deterministic and stdlib-only.
    """
    root = ET.fromstring(xml_bytes)
    blocks: list[Block] = []
    title_path: tuple[str, ...] = ()

    def walk_sec(sec_el, path: tuple[str, ...]) -> None:
        sec_title = ""
        for sub in sec_el:
            if _local(sub.tag) == "title":
                sec_title = _text_of(sub)
        new_path = path + ((sec_title,) if sec_title else ())
        if sec_title:
            blocks.append(Block("heading", sec_title, new_path))
        for sub in sec_el:
            name = _local(sub.tag)
            if name == "title":
                continue
            if name == "sec":
                walk_sec(sub, new_path)
            elif name in ("p", "label", "caption", "table-wrap", "fig", "disp-formula", "boxed-text"):
                txt = _text_of(sub)
                if txt:
                    blocks.append(Block("text", txt, new_path))

    def walk(el) -> None:
        nonlocal title_path
        for child in el:
            name = _local(child.tag)
            if name == "article-title":
                title = _text_of(child)
                if title:
                    blocks.append(Block("heading", title, (title,)))
                    title_path = (title,)
            elif name == "abstract":
                blocks.append(Block("heading", "Abstract", title_path + ("Abstract",)))
                for sub in child:
                    subname = _local(sub.tag)
                    if subname == "title" and _text_of(sub):
                        blocks.append(Block("heading", _text_of(sub), title_path + ("Abstract",)))
                    elif subname == "p" and _text_of(sub):
                        blocks.append(Block("text", _text_of(sub), title_path + ("Abstract",)))
                    elif subname == "sec":
                        walk_sec(sub, title_path + ("Abstract",))
            elif name == "sec":
                walk_sec(child, title_path)
            elif name == "ref-list":
                blocks.append(Block("heading", "References", title_path + ("References",)))
                for ref in child:
                    if _local(ref.tag) == "ref":
                        txt = _text_of(ref)
                        if txt:
                            blocks.append(Block("text", txt, title_path + ("References",)))
            else:
                walk(child)

    walk(root)
    return blocks


def blocks_to_units(
    blocks: list[Block],
    *,
    max_chars: int = DEFAULT_MAX_CHARS,
) -> tuple[str, list[_Segment]]:
    """Assemble blocks into one artifact text (blank-line separated) and tile
    it with segments whose quotes are exact slices of that text."""
    if not blocks:
        return "", []
    parts: list[str] = []
    offsets: list[tuple[int, int, Block]] = []  # (start, end, block)
    pos = 0
    for block in blocks:
        if parts:
            sep = "\n\n"
            parts.append(sep)
            pos += len(sep)
        parts.append(block.text)
        offsets.append((pos, pos + len(block.text), block))
        pos += len(block.text)
    text = "".join(parts)

    # chunk consecutive blocks into segments <= max_chars; segment boundaries
    # are block starts and each segment's end is the NEXT block's start (or
    # the end of text), so the blank-line separators between blocks are
    # included and the segments tile [0, len(text)) with no gaps.
    segments: list[_Segment] = []
    ordinal = 0

    def emit(start: int, end: int, blks: list[tuple[int, int, Block]]) -> None:
        nonlocal ordinal
        quote = text[start:end]
        first = blks[0][2]
        segments.append(
            _Segment(
                start=start,
                end=end,
                quote=quote,
                text_hash=sha256_hex(quote),
                heading_path=first.path,
                ordinal=ordinal,
            )
        )
        ordinal += 1

    n = len(offsets)
    i = 0
    while i < n:
        chunk_start = offsets[i][0]
        j = i
        while j + 1 < n and offsets[j + 1][1] - chunk_start <= max_chars:
            j += 1
        chunk_end = offsets[j + 1][0] if j + 1 < n else len(text)
        emit(chunk_start, chunk_end, offsets[i : j + 1])
        i = j + 1
    return text, segments


# ---------------------------------------------------------------------------
# PDF (arXiv)

def pdf_extract_text(pdf_bytes: bytes) -> str:
    """Extract text from PDF bytes with the vendored pypdf.

    Extraction is lossy relative to the rendered PDF (layout, tables, figures,
    math); coverage notes must state that explicitly.  Raises ValueError if
    the PDF cannot be parsed -- the caller turns that into a typed blocker.
    """
    import sys

    from pathlib import Path as _Path

    vendor = _Path(__file__).resolve().parent / "_vendor"
    if vendor.is_dir() and str(vendor) not in sys.path:
        sys.path.insert(0, str(vendor))
    from pypdf import PdfReader

    try:
        reader = PdfReader(BytesIO(pdf_bytes))
    except Exception as exc:
        raise ValueError(f"not a parseable PDF: {exc!r}") from exc
    pages = []
    for page in reader.pages:
        try:
            pages.append(page.extract_text() or "")
        except Exception as exc:  # pypdf raises various parser errors
            raise ValueError(f"pypdf extraction failed: {exc!r}") from exc
    return "\n\n".join(pages)


# ---------------------------------------------------------------------------
# §5 exact-rule verification (engine verifier, before anything is returned)

def verify_exact(
    *,
    text: str,
    full_span: SpanRef,
    segments: list[_Segment],
    artifact_bytes: bytes | None = None,
    artifact_sha256: str | None = None,
) -> None:
    """Mechanical §5 check: rules 1-3 via :func:`verify_document` over the
    whole-text span and every segment, rules 4-5 via
    :func:`verify_unit_coverage`.  Raises :class:`SpanVerificationError` on
    any breach -- nothing is ever written past a broken re-slice."""
    report = verify_document(
        document=text,
        spans=[full_span] + [segment.as_span() for segment in segments],
        artifact_bytes=artifact_bytes,
        artifact_sha256=artifact_sha256,
    )
    if not report.all_verified:
        raise SpanVerificationError(
            "aggregate",
            detail="; ".join(report.violations),
        )
    coverage = verify_unit_coverage(full_span, [segment.as_span() for segment in segments])
    if not coverage.units_inside_span or not coverage.cover_span_without_gap:
        raise SpanVerificationError(
            "units_cover_span_without_gap",
            detail=(
                f"gaps {coverage.gaps} overlaps {coverage.overlaps} "
                f"inside={coverage.units_inside_span}"
            ),
        )


def version_delta(docs: dict[str, list[_Segment]]) -> dict[str, Any]:
    """Compare normalized versions: which segment quotes changed / were added."""
    versions = sorted(docs)
    out: dict[str, Any] = {"versions": versions}
    if len(versions) < 2:
        out["note"] = "single version; no delta"
        return out
    a, b = docs[versions[0]], docs[versions[1]]
    a_hashes = {segment.text_hash for segment in a}
    b_hashes = {segment.text_hash for segment in b}
    out["a"] = {"version": versions[0], "units": len(a)}
    out["b"] = {"version": versions[1], "units": len(b)}
    out["units_only_in_a"] = len(a_hashes - b_hashes)
    out["units_only_in_b"] = len(b_hashes - a_hashes)
    out["units_common"] = len(a_hashes & b_hashes)
    return out


def iter_all_segments(docs: Iterable[list[_Segment]]):
    for segments in docs:
        yield from segments


# ---------------------------------------------------------------------------
# Written-record helpers (out/ JSONL for the Research projection layer)

def write_units_jsonl(
    path: Path,
    segments: list[_Segment],
    *,
    doc_id: str,
    version: str,
    artifact_id: str,
    full_span: SpanRef,
    policy_tags: dict[str, Any],
) -> None:
    """Write the flat per-segment records (trace-style public payloads)."""
    span_id = content_id("span", artifact_id, full_span.locator)
    records = []
    for segment in segments:
        unit_id = content_id(
            "unit", doc_id, version, str(segment.start), str(segment.end), segment.quote
        )
        record = dict(segment.public(unit_id=unit_id, span_id=span_id))
        record.update(policy_tags)
        records.append(record)
    path.write_text(
        "".join(json.dumps(record, ensure_ascii=False) + "\n" for record in records),
        encoding="utf-8",
    )
