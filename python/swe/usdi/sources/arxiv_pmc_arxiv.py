"""arXiv SourceAdapter: Atom discovery + abs versions + PDF per version.

Ported with attribution from the verified USDI arXiv/medRxiv/Europe PMC track
(read-only source, branch ``exp-src/arxiv-pmc``):

    expansive_discovery/workstreams/arxiv_pmc/src/usdi_arxiv_pmc/sources/arxiv.py
    (discovery, abs-page version history, per-version PDF + normalization)

Endpoints (all free; no paid calls):
  - export.arxiv.org/api/query          Atom discovery/search
  - arxiv.org/abs/{id}                  abs page (version history, DOI, license)
  - arxiv.org/pdf/{id}{version}         PDF per version
  - rss.arxiv.org/rss/{category}        RSS discovery feed (Jan-2024 feeds)

Politeness: ~1 req/3 s (arXiv's documented courtesy) with 429/Retry-After
respect.  The abs page HTML is parsed with targeted regexes -- fragile by
nature; a parse failure yields a typed blocker, never fabricated version data.

Rights: the submitter grants arXiv a non-exclusive license to distribute (see
ADAPTER_ARXIV_PMC.md); reusers must respect the paper's own license.  Text is
extracted from the PDF (lossy vs the rendered layout) and labelled partial.
"""

from __future__ import annotations

import re
import urllib.parse
from pathlib import Path
from typing import Any

from swe.usdi.adapter import (
    DiscoveryResult,
    FetchedArtifact,
    NormalizedDocument,
    SourceArtifactRef,
    SourceBlockedError,
)
from swe.usdi.span_projection import SpanRef, TimedSpan
from swe.usdi.source_contract import BlockAttempt, SourceBlocker
from swe.usdi.source_subscription import VersionSignal

from .arxiv_pmc_common import (
    BLOCKER_CODE_PREFIX,
    RawArtifact,
    TrackAdapterBase,
    derived_text_artifact,
    save_artifact,
    sha256_hex,
    tagged,
    utc_now,
    write_json,
)
from .arxiv_pmc_normalize import (
    pdf_extract_text,
    segment_text,
    verify_exact,
    write_units_jsonl,
)
from .arxiv_pmc_parsers import ArxivEntry, parse_arxiv_id, parse_atom

API_QUERY = "https://export.arxiv.org/api/query"
ABS_URL = "https://arxiv.org/abs/{id}"
PDF_URL = "https://arxiv.org/pdf/{id}{version}"
POLITE_DELAY_S = 3.0

LICENSE_NOTE = (
    "arXiv non-exclusive license to distribute: the submitter grants arXiv a "
    "non-exclusive and irrevocable license to distribute the work; the paper "
    "itself may carry its own license (see abs page / ADAPTER_ARXIV_PMC.md)."
)

_DATE_RE = re.compile(r"(\w{3}, \d{1,2} \w{3} \d{4} \d{2}:\d{2}:\d{2} UTC)")
_DOI_LINK_RE = re.compile(r'href="https://doi\.org/([^"]+)"')

UNSUPPORTED_DISCOVERY = (
    "xml_fulltext: arXiv publishes no article XML; text must be extracted "
    "from the PDF (lossy, labelled partial)",
    "source_archive: /e-print source exists only when authors uploaded LaTeX "
    "source; not exercised in this experiment",
)


def _blocker(
    kind: str, stage: str, *, url: str, detail: str, http_status: int | None = None
) -> SourceBlocker:
    return SourceBlocker(
        code=f"{BLOCKER_CODE_PREFIX}/{kind}",
        stage=stage,
        http_status=http_status,
        message=f"{url}: {detail}",
        attempts=(BlockAttempt(1),),
    )


def parse_artifact_id(artifact_id: str) -> tuple[str, str]:
    """'arxiv:1810.04805v2:pdf' -> ('1810.04805', 'v2')."""
    body = artifact_id
    if body.startswith("arxiv:"):
        body = body[len("arxiv:"):]
    if body.endswith(":pdf"):
        body = body.rsplit(":pdf", 1)[0]
    arxiv_id, version = parse_arxiv_id(body)
    if version is None:
        raise ValueError(f"artifact id {artifact_id!r} has no version")
    return arxiv_id, version


def parse_version_history(html: str) -> list[dict[str, str]]:
    """Version entries from the abs page 'submission history' section.

    Fragile by design (site HTML); a parse failure raises the typed blocker
    transport so the caller records it and stops instead of inventing
    versions.
    """
    section = html.split('class="submission-history"', 1)
    if len(section) < 2:
        raise SourceBlockedError(
            _blocker(
                "parse_failure", "fetch", url="abs-page",
                detail="submission-history section not found",
            )
        )
    section = section[1].split("</div>", 1)[0][:6000]
    # Version markers: linked `<a ...>[vN]</a>` for older versions and plain
    # `<strong>[vN]</strong>` for the current (unlinked) version.
    versions: list[dict[str, str]] = []
    for m in re.finditer(r"\[(v\d+)\]", section):
        version = m.group(1)
        tail = section[m.end(): m.end() + 400]
        date_m = _DATE_RE.search(tail)
        submitted = date_m.group(1) if date_m else ""
        note = _strip_tags(tail.split(submitted, 1)[1] if submitted else tail)
        if any(v["version"] == version for v in versions):
            continue  # marker seen twice (anchor + text)
        versions.append({"version": version, "submitted": submitted, "note": note})
    if not versions:
        raise SourceBlockedError(
            _blocker(
                "parse_failure", "fetch", url="abs-page",
                detail="no version entries parsed from submission history",
            )
        )
    return versions


def _strip_tags(fragment: str) -> str:
    return " ".join(re.sub(r"<[^>]+>", " ", fragment).split())[:200]


class ArxivAdapter(TrackAdapterBase):
    """arXiv via the SourceAdapter protocol (discovery → fetch → normalize).

    ``discover`` runs the Atom API for the paper and reads its abs-page
    version history, returning one artifact ref per version.  ``fetch``
    retrieves the version's PDF (preserved bytes, sha256).  ``normalize``
    extracts text (pypdf, lossy=partial), segments it into tiling span
    windows, verifies §5 mechanically and returns the source-neutral
    NormalizedDocument.  Unsupported capabilities are declared explicitly,
    never silently skipped.
    """

    source_id = "arxiv"

    def __init__(
        self,
        *,
        arxiv_id: str = "1810.04805",
        out_dir: str | Path = "out",
        budget_max_calls: int = 6,
        delay_s: float = POLITE_DELAY_S,
        cache: bool = True,
        cache_ttl_s: float = 86400.0,
        transport: Any = None,
        offline: bool = False,
    ) -> None:
        super().__init__(
            out_dir=out_dir,
            budget_max_calls=budget_max_calls,
            delay_s=delay_s,
            cache=cache,
            cache_ttl_s=cache_ttl_s,
            transport=transport,
            offline=offline,
        )
        self._arxiv_id = arxiv_id
        self._entry: ArxivEntry | None = None
        self._versions: list[dict[str, str]] = []

    # -- protocol -----------------------------------------------------------

    def capabilities(self) -> frozenset[str]:
        return frozenset(
            {
                "discovery", "fetch", "normalize",  # harness phases
                "search_discovery", "feed_discovery", "fulltext", "versions",
                "pdf", "pagination", "rights", "identifiers", "content_hash",
            }
        )

    async def discover(self) -> DiscoveryResult:
        entry = self._discover_entry()
        self._entry = entry
        history = self._discover_abs(entry)
        self._versions = history
        artifacts = tuple(
            SourceArtifactRef(
                f"arxiv:{entry.arxiv_id}{record['version']}:pdf",
                source_url=PDF_URL.format(id=entry.arxiv_id, version=record["version"]),
                media_type="application/pdf",
                signals=(
                    (VersionSignal("feed_updated", signal_value),)
                    if (signal_value := record.get("submitted") or entry.updated)
                    else ()
                ),
                metadata={
                    "version": record["version"],
                    "submitted": record.get("submitted", ""),
                    "title": entry.title,
                    "doi": entry.doi,
                    "license": entry.license,
                },
            )
            for record in history
        )
        return DiscoveryResult(artifacts=artifacts, unsupported=UNSUPPORTED_DISCOVERY)

    async def fetch(self, artifact_id: str) -> FetchedArtifact:
        arxiv_id, version = parse_artifact_id(artifact_id)
        url = PDF_URL.format(id=arxiv_id, version=version)
        body, record = self._fetch_bytes(
            f"arxiv/{arxiv_id}/{version}/pdf_{version}.bin", url, stage="fetch"
        )
        path, artifact = save_artifact(
            self._out_dir / "arxiv" / arxiv_id / version,
            f"pdf_{version}.bin",
            body,
            artifact_id=f"arxiv:{arxiv_id}{version}:pdf",
            source_url=url,
            version=version,
            media_type="application/pdf",
            license=LICENSE_NOTE,
        )
        write_json(
            self._out_dir / "arxiv" / arxiv_id / version / f"pdf_{version}.json",
            tagged({"artifact": artifact.public(), **record}),
        )
        submitted = self._version_date(version)
        return FetchedArtifact(
            artifact_id=artifact_id,
            content=body,
            media_type="application/pdf",
            retrieved_at=utc_now(),
            signals=(
                VersionSignal("feed_updated", submitted, observed_at=utc_now()),
            )
            if submitted
            else (),
        )

    async def normalize(self, fetched: FetchedArtifact) -> NormalizedDocument:
        arxiv_id, version = parse_artifact_id(fetched.artifact_id)
        try:
            text = pdf_extract_text(fetched.content)
        except ValueError as exc:
            raise SourceBlockedError(
                _blocker(
                    "parse_failure", "normalize",
                    url=f"arxiv:{arxiv_id}{version}:pdf",
                    detail=f"PDF text extraction failed: {exc!r}",
                )
            ) from None
        if not text.strip():
            raise SourceBlockedError(
                _blocker(
                    "parse_failure", "normalize",
                    url=f"arxiv:{arxiv_id}{version}:pdf",
                    detail="PDF text extraction produced no text",
                )
            )
        version_dir = self._out_dir / "arxiv" / arxiv_id / version
        version_dir.mkdir(parents=True, exist_ok=True)
        text_path = version_dir / f"text_{version}.txt"
        text_path.write_text(text, encoding="utf-8")
        raw_artifact = RawArtifact(
            artifact_id=f"arxiv:{arxiv_id}{version}:pdf",
            source_url=PDF_URL.format(id=arxiv_id, version=version),
            local_path=str(self._out_dir / "arxiv" / arxiv_id / version / f"pdf_{version}.bin"),
            version=version,
            media_type="application/pdf",
            sha256=fetched.content_sha256,
            fetched_at=utc_now(),
            license=LICENSE_NOTE,
        )
        text_artifact = derived_text_artifact(raw_artifact, text, text_path)
        full_span = SpanRef(0, len(text), sha256_hex(text), quote=text)
        segments = segment_text(text)
        verify_exact(
            text=text,
            full_span=full_span,
            segments=segments,
            artifact_bytes=fetched.content,
            artifact_sha256=fetched.content_sha256,
        )
        write_units_jsonl(
            version_dir / f"units_{version}.jsonl",
            segments,
            doc_id=arxiv_id,
            version=version,
            artifact_id=text_artifact.artifact_id,
            full_span=full_span,
            policy_tags=tagged({}),
        )
        write_json(
            version_dir / f"normalized_{version}.json",
            tagged(
                {
                    "artifact_id": fetched.artifact_id,
                    "version": version,
                    "text_artifact": text_artifact.public(),
                    "span": {
                        "locator": full_span.locator,
                        "text_hash": full_span.text_hash,
                    },
                    "units": len(segments),
                    "coverage": {
                        "text_chars": len(text),
                        "unit_covered_chars": sum(s.end - s.start for s in segments),
                        "coverage_ratio": round(
                            sum(s.end - s.start for s in segments) / len(text), 6
                        )
                        if text
                        else 0.0,
                        "note": (
                            "text extracted from PDF with pypdf; lossy vs "
                            "rendered layout (figures/tables/math) — partial "
                            "coverage of the rendered document, explicitly "
                            "labelled; 1.0 coverage of the extracted text."
                        ),
                    },
                    "exact_rule": {
                        "artifact_hash_matches_bytes": True,
                        "span_slice_matches_quote": True,
                        "hash_matches_quote": True,
                        "units_inside_span": True,
                        "units_cover_span_without_gap": True,
                        "verification_claim": "UNVERIFIED",
                    },
                }
            ),
        )
        spans = (TimedSpan(full_span),) + tuple(
            TimedSpan(segment.as_span()) for segment in segments
        )
        return NormalizedDocument(
            artifact_id=fetched.artifact_id,
            document=text,
            content_sha256=fetched.content_sha256,
            spans=spans,
            unsupported=(
                "pdf_text: extracted from PDF; lossy vs rendered layout "
                "(figures/tables/math) — explicitly partial",
            ),
        )

    # -- internals ----------------------------------------------------------

    def _discover_entry(self) -> ArxivEntry:
        params = urllib.parse.urlencode({"id_list": self._arxiv_id, "max_results": 5})
        url = f"{API_QUERY}?{params}"
        body, record = self._fetch_bytes("arxiv/discovery_atom.xml", url, stage="discovery")
        backend: dict[str, Any] = {}
        entries = parse_atom(body, backend_out=backend)
        self._out_dir.joinpath("arxiv").mkdir(parents=True, exist_ok=True)
        write_json(
            self._out_dir / "arxiv" / "discovery.json",
            tagged(
                {
                    "arxiv_id": self._arxiv_id,
                    "url": url,
                    "parser": backend,
                    "entries": [entry.public() for entry in entries],
                    **({"http": record["http"]} if not record.get("cache") else record),
                }
            ),
        )
        if not entries:
            raise SourceBlockedError(
                _blocker(
                    "empty_result", "discovery", url=url,
                    detail=f"Atom query for {self._arxiv_id!r} returned no entries",
                )
            )
        return next((e for e in entries if e.arxiv_id == self._arxiv_id), entries[0])

    def _discover_abs(self, entry: ArxivEntry) -> list[dict[str, str]]:
        url = ABS_URL.format(id=entry.arxiv_id)
        body, record = self._fetch_bytes(
            f"arxiv/{entry.arxiv_id}/abs.html", url, stage="discovery"
        )
        html = body.decode("utf-8", errors="replace")
        history = parse_version_history(html)
        doi = None
        m = _DOI_LINK_RE.search(html)
        if m:
            doi = m.group(1)
        self._out_dir.joinpath("arxiv", entry.arxiv_id).mkdir(parents=True, exist_ok=True)
        write_json(
            self._out_dir / "arxiv" / entry.arxiv_id / "abs.json",
            tagged(
                {
                    "arxiv_id": entry.arxiv_id,
                    "url": url,
                    "versions": history,
                    "doi": doi,
                    "license": LICENSE_NOTE,
                    **({"http": record["http"]} if not record.get("cache") else record),
                }
            ),
        )
        return history

    def _version_date(self, version: str) -> str:
        for record in self._versions:
            if record.get("version") == version:
                return record.get("submitted", "")
        return ""
