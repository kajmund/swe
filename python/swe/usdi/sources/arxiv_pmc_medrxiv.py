"""medRxiv SourceAdapter: API discovery + details + JATS fulltext per version.

Ported with attribution from the verified USDI arXiv/medRxiv/Europe PMC track
(read-only source, branch ``exp-src/arxiv-pmc``):

    expansive_discovery/workstreams/arxiv_pmc/src/usdi_arxiv_pmc/sources/medrxiv.py
    (pubs discovery, details with all versions, per-version JATS fulltext)

Endpoints (free):
  - api.biorxiv.org/pubs/medrxiv/{begin}/{end}   discovery listing (cursor-paginated)
  - api.medrxiv.org/details/medrxiv/{doi}        metadata for all versions
  - per-version ``jatsxml`` URL from the details payload (preferred);
    www.medrxiv.org/content/{doi}v{version}.full as fallback.

Terms: medRxiv ToS restrict bulk/machine reuse of content; only a small
sample (1 article) is fetched here and the ToS is documented in
ADAPTER_ARXIV_PMC.md.  If full text is refused, a typed blocker is raised --
never fabricated data.

Identity: DOI + version (+ published DOI when present).  Content hash over
the preserved bytes is fetch-time independent (stability by content, not
timestamps).
"""

from __future__ import annotations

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
from .arxiv_pmc_normalize import blocks_to_units, jats_blocks, verify_exact, write_units_jsonl
from .arxiv_pmc_parsers import MedrxivVersion, jats_license, parse_medrxiv_details

API = "https://api.medrxiv.org"
PUBS_API = "https://api.biorxiv.org"  # pubs listing is served from the biorxiv API host
POLITE_DELAY_S = 2.0
# arXiv-like politeness is not required by medRxiv, but 2 s keeps the adapter
# gentle and the total volume tiny (1 article).

UNSUPPORTED_DISCOVERY = (
    "search_discovery: api.medrxiv.org has no full-text search endpoint; "
    "listing is date-window based",
    "feed_discovery: no RSS feed served by the API",
    "pdf: the API returns a pdf link, not the PDF; fetching the PDF is not "
    "exercised here (full text via JATS)",
    "source_archive: no author-source archive for medRxiv preprints",
)

TOS_NOTE = (
    "medRxiv ToS/FAQ: 'terms selected by the author determine the parameters "
    "for reuse. The copyright holder and licensing information for each "
    "manuscript are displayed beneath the Abstract and on the Info/History "
    "tab.' Only 1 small article is fetched here as experiment data; nothing "
    "is redistributed."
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
    """'medrxiv:10.1101/19004721:v2:jats' -> ('10.1101/19004721', '2')."""
    body = artifact_id
    if body.startswith("medrxiv:"):
        body = body[len("medrxiv:"):]
    for suffix in (":jats", ":html"):
        if body.endswith(suffix):
            body = body.rsplit(suffix, 1)[0]
    doi, _, version = body.rpartition(":v")
    if not doi or not version:
        raise ValueError(f"artifact id {artifact_id!r} must be medrxiv:<doi>:v<n>:jats")
    return doi, version


class MedrxivAdapter(TrackAdapterBase):
    """medRxiv via the SourceAdapter protocol.

    ``discover`` lists the pubs window (date-window discovery), reads the
    details collection (all versions) for the article and returns one
    artifact ref per version.  ``fetch`` retrieves the per-version JATS XML
    (``jatsxml`` field; ``.full`` HTML fallback).  ``normalize`` walks the
    JATS structure into tiling span windows, verifies §5 and returns the
    source-neutral NormalizedDocument.
    """

    source_id = "medrxiv"

    def __init__(
        self,
        *,
        doi: str = "10.1101/19004721",
        pubs_begin: str = "2019-09-23",
        pubs_end: str = "2019-09-25",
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
        self._doi = doi
        self._pubs_begin = pubs_begin
        self._pubs_end = pubs_end
        self._versions: list[MedrxivVersion] = []

    def capabilities(self) -> frozenset[str]:
        return frozenset(
            {
                "discovery", "fetch", "normalize",  # harness phases
                "fulltext", "versions", "xml_fulltext", "pagination",
                "rights", "identifiers", "content_hash",
            }
        )

    async def discover(self) -> DiscoveryResult:
        pubs = self._discover_pubs()
        versions = self._discover_details()
        self._versions = versions
        artifacts = tuple(
            SourceArtifactRef(
                f"medrxiv:{version.doi}:v{version.version}:jats",
                source_url=version.jatsxml
                or f"https://www.medrxiv.org/content/{version.doi}v{version.version}.full",
                media_type=("application/jats+xml" if version.jatsxml else "text/html"),
                signals=(VersionSignal("feed_updated", version.date or ""),)
                if version.date
                else (),
                metadata={
                    "version": version.version,
                    "date": version.date,
                    "title": version.title,
                    "license": version.license,
                    "published_doi": version.published,
                    "kind": "jats" if version.jatsxml else "html",
                },
            )
            for version in versions
        )
        if not artifacts:
            raise SourceBlockedError(
                _blocker(
                    "empty_result", "discovery", url=f"{API}/details/medrxiv/{self._doi}",
                    detail=f"details returned no versions for {self._doi}",
                )
            )
        if not pubs:
            raise SourceBlockedError(
                _blocker(
                    "empty_result", "discovery",
                    url=f"{PUBS_API}/pubs/medrxiv/{self._pubs_begin}/{self._pubs_end}",
                    detail="pubs window returned no preprints",
                )
            )
        return DiscoveryResult(artifacts=artifacts, unsupported=UNSUPPORTED_DISCOVERY)

    async def fetch(self, artifact_id: str) -> FetchedArtifact:
        doi, version = parse_artifact_id(artifact_id)
        record = self._version_record(version)
        if record is None:
            raise SourceBlockedError(
                _blocker(
                    "empty_result", "fetch", url=artifact_id,
                    detail=f"no details record for version v{version}",
                )
            )
        license_text = record.license or "license not machine-readable in API payload"
        if record.jatsxml:
            url = record.jatsxml
            media = "application/jats+xml"
            kind = "jats"
        else:
            url = f"https://www.medrxiv.org/content/{record.doi}v{record.version}.full"
            media = "text/html"
            kind = "html"
        body, http_record = self._fetch_bytes(
            f"medrxiv/{doi.replace('/', '_')}/v{version}/fulltext_v{version}.{('xml' if kind == 'jats' else 'html')}",
            url,
            stage="fetch",
        )
        if kind == "jats" and not body.lstrip()[:1] == b"<":
            raise SourceBlockedError(
                _blocker(
                    "parse_failure", "fetch", url=url,
                    detail="jatsxml URL returned non-XML content",
                )
            )
        out_dir = self._out_dir / "medrxiv" / doi.replace("/", "_") / f"v{version}"
        _, artifact = save_artifact(
            out_dir,
            f"fulltext_v{version}.xml" if kind == "jats" else f"fulltext_v{version}.html",
            body,
            artifact_id=f"medrxiv:{doi}:v{version}:{kind}",
            source_url=url,
            version=f"v{version}",
            media_type=media,
            license=license_text,
        )
        write_json(
            out_dir / f"fulltext_v{version}.json",
            tagged(
                {
                    "artifact": artifact.public(),
                    "kind": kind,
                    "jatsxml_url": record.jatsxml,
                    **({"http": http_record["http"]} if not http_record.get("cache") else http_record),
                }
            ),
        )
        return FetchedArtifact(
            artifact_id=artifact_id,
            content=body,
            media_type=media,
            retrieved_at=utc_now(),
            signals=(VersionSignal("feed_updated", record.date, observed_at=utc_now()),)
            if record.date
            else (),
        )

    async def normalize(self, fetched: FetchedArtifact) -> NormalizedDocument:
        doi, version = parse_artifact_id(fetched.artifact_id)
        if fetched.media_type == "text/html":
            raise SourceBlockedError(
                _blocker(
                    "unsupported", "normalize", url=f"medrxiv:{doi}:v{version}",
                    detail=(
                        "HTML fulltext normalization is not implemented; the "
                        "jatsxml field is the exercised path"
                    ),
                )
            )
        try:
            blocks = jats_blocks(fetched.content)
        except Exception as exc:
            raise SourceBlockedError(
                _blocker(
                    "parse_failure", "normalize", url=f"medrxiv:{doi}:v{version}",
                    detail=f"JATS parse failed: {exc!r}",
                )
            ) from None
        if not blocks:
            raise SourceBlockedError(
                _blocker(
                    "parse_failure", "normalize", url=f"medrxiv:{doi}:v{version}",
                    detail="JATS produced no blocks",
                )
            )
        text, segments = blocks_to_units(blocks)
        version_dir = self._out_dir / "medrxiv" / doi.replace("/", "_") / f"v{version}"
        version_dir.mkdir(parents=True, exist_ok=True)
        text_path = version_dir / f"text_v{version}.txt"
        text_path.write_text(text, encoding="utf-8")
        raw_artifact = RawArtifact(
            artifact_id=f"medrxiv:{doi}:v{version}:jats",
            source_url=str(version_dir / f"fulltext_v{version}.xml"),
            local_path=str(version_dir / f"fulltext_v{version}.xml"),
            version=f"v{version}",
            media_type="application/jats+xml",
            sha256=fetched.content_sha256,
            fetched_at=utc_now(),
            license=self._version_record(version).license
            if self._version_record(version) is not None
            else "license not machine-readable",
        )
        text_artifact = derived_text_artifact(raw_artifact, text, text_path)
        full_span = SpanRef(0, len(text), sha256_hex(text), quote=text)
        verify_exact(
            text=text,
            full_span=full_span,
            segments=segments,
            artifact_bytes=fetched.content,
            artifact_sha256=fetched.content_sha256,
        )
        write_units_jsonl(
            version_dir / f"units_v{version}.jsonl",
            segments,
            doc_id=doi,
            version=f"v{version}",
            artifact_id=text_artifact.artifact_id,
            full_span=full_span,
            policy_tags=tagged({}),
        )
        license_found = jats_license(fetched.content)
        write_json(
            version_dir / f"normalized_v{version}.json",
            tagged(
                {
                    "artifact_id": fetched.artifact_id,
                    "version": f"v{version}",
                    "text_artifact": text_artifact.public(),
                    "span": {"locator": full_span.locator, "text_hash": full_span.text_hash},
                    "units": len(segments),
                    "jats_license": license_found,
                    "coverage": {
                        "text_chars": len(text),
                        "unit_covered_chars": sum(s.end - s.start for s in segments),
                        "coverage_ratio": round(
                            sum(s.end - s.start for s in segments) / len(text), 6
                        )
                        if text
                        else 0.0,
                        "note": (
                            "JATS XML body text (title/abstract/sections/"
                            "references); figures, tables and math markup are "
                            "not text — coverage is of the XML text content, "
                            "explicitly partial vs the rendered PDF."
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
                "search_discovery: no full-text search endpoint (date-window listing)",
                "jats_text: XML text content only; figures/tables/math not text — "
                "explicitly partial",
            ),
        )

    # -- internals ----------------------------------------------------------

    def _discover_pubs(self) -> list[dict[str, Any]]:
        from .arxiv_pmc_parsers import parse_medrxiv_pubs

        url = f"{PUBS_API}/pubs/medrxiv/{self._pubs_begin}/{self._pubs_end}?cursor=0&numResults=5"
        body, record = self._fetch_bytes("medrxiv/pubs.json", url, stage="discovery")
        items = parse_medrxiv_pubs(body)
        self._out_dir.joinpath("medrxiv").mkdir(parents=True, exist_ok=True)
        write_json(
            self._out_dir / "medrxiv" / "pubs_parsed.json",
            tagged(
                {
                    "url": url,
                    "items": [
                        {
                            "doi": item.get("doi"),
                            "title": item.get("preprint_title") or item.get("title"),
                        }
                        for item in items
                    ],
                    **({"http": record["http"]} if not record.get("cache") else record),
                }
            ),
        )
        return items

    def _discover_details(self) -> list[MedrxivVersion]:
        # NOTE: the DOI must keep its "/" (no %2F) — the API 404s on encoded slashes.
        url = f"{API}/details/medrxiv/{self._doi}"
        body, record = self._fetch_bytes(
            f"medrxiv/{self._doi.replace('/', '_')}/details.json", url, stage="discovery"
        )
        versions = parse_medrxiv_details(body)
        out_dir = self._out_dir / "medrxiv" / self._doi.replace("/", "_")
        out_dir.mkdir(parents=True, exist_ok=True)
        write_json(
            out_dir / "details_parsed.json",
            tagged(
                {
                    "doi": self._doi,
                    "versions": [version.public() for version in versions],
                    "tos_note": TOS_NOTE,
                    **({"http": record["http"]} if not record.get("cache") else record),
                }
            ),
        )
        return versions

    def _version_record(self, version: str) -> MedrxivVersion | None:
        for record in self._versions:
            if record.version == version:
                return record
        return None
