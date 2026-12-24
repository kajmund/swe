"""Europe PMC SourceAdapter: REST search + fullTextXML for one OA article.

Ported with attribution from the verified USDI arXiv/medRxiv/Europe PMC track
(read-only source, branch ``exp-src/arxiv-pmc``):

    expansive_discovery/workstreams/arxiv_pmc/src/usdi_arxiv_pmc/sources/epmc.py
    (REST search, OA fullTextXML, JATS normalization)

Endpoints (free):
  - europepmc.org/webservices/rest/search                  discovery/search
  - europepmc.org/webservices/rest/{PMCID}/fullTextXML     OA full text (JATS)

Article: PMC5751017 (CC-licensed OA article; a swe_full_doc local fixture
exists for offline comparison, not refetched unnecessarily).

Identity: PMCID / DOI / PMID.  License: from the REST ``license`` field and
the JATS permissions element (both recorded; neither is VERIFIED).

REST search is cursorMark-paginated; fullTextXML exists only for OA articles
(openAccess subset) -- non-OA full text is an honest ``unsupported`` with a
typed blocker.  Europe PMC REST exposes no article version history: the
versions capability is explicitly unsupported (spec v2 phase model).
"""

from __future__ import annotations

import urllib.parse
from pathlib import Path
from typing import Any

from swe.usdi.adapter import (
    DiscoveryQuery,
    DiscoveryResult,
    FetchedArtifact,
    NormalizedDocument,
    SourceArtifactRef,
    SourceBlockedError,
)
from swe.usdi.span_projection import SpanRef, TimedSpan
from swe.usdi.source_contract import BlockAttempt, SourceBlocker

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
from .arxiv_pmc_parsers import EpmcResult, jats_ids, jats_license, parse_epmc_search

API = "https://www.ebi.ac.uk/europepmc/webservices/rest"
POLITE_DELAY_S = 2.0

UNSUPPORTED_DISCOVERY = (
    "versions: Europe PMC REST exposes no article version history; only the "
    "published record",
    "feed_discovery: no RSS in the REST API used here",
    "pdf: REST links to publisher PDF only for some records; not fetched in "
    "this experiment",
    "source_archive: no author-source archive for journal articles",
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


class EpmcAdapter(TrackAdapterBase):
    """Europe PMC via the SourceAdapter protocol.

    ``discover()`` with no query is **PMCID lookup** (``PMCID:{pmcid}``),
    not host need-search.  Pass :class:`~swe.usdi.adapter.DiscoveryQuery`
    with ``text`` for the source-neutral search surface so a host does not
    keep a second HTTP client.  ``fetch`` retrieves fullTextXML (JATS); a
    non-OA response is a typed ``unsupported`` blocker, never fabricated text.
    ``normalize`` walks the JATS structure into tiling span windows, verifies
    §5 and returns the source-neutral NormalizedDocument (single published
    version -- no version history exists).
    """

    source_id = "epmc"

    def __init__(
        self,
        *,
        pmcid: str = "PMC5751017",
        query: str | None = None,
        out_dir: str | Path = "out",
        budget_max_calls: int = 4,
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
        self._pmcid = pmcid
        self._query_text = query
        self._result: EpmcResult | None = None
        self._results: tuple[EpmcResult, ...] = ()

    def capabilities(self) -> frozenset[str]:
        return frozenset(
            {
                "discovery", "fetch", "normalize",  # harness phases
                "search_discovery", "fulltext", "xml_fulltext", "pagination",
                "rights", "identifiers", "content_hash",
            }
        )

    async def discover(self, query: DiscoveryQuery | None = None) -> DiscoveryResult:
        search_text, pmcid, page_size = self._resolve_query(query)
        results = self._discover_search(
            search_text=search_text, pmcid=pmcid, page_size=page_size
        )
        truncated = False
        if query is not None and query.limit is not None and len(results) > query.limit:
            results = results[: query.limit]
            truncated = True
        self._results = tuple(results)
        self._result = results[0] if results else None
        artifacts = tuple(self._artifact_ref(item) for item in results if item.pmcid)
        if not artifacts:
            raise SourceBlockedError(
                _blocker(
                    "empty_result",
                    "discovery",
                    url=search_text or pmcid,
                    detail=f"search {search_text or pmcid!r} returned no usable records",
                )
            )
        return DiscoveryResult(
            artifacts=artifacts,
            unsupported=UNSUPPORTED_DISCOVERY,
            truncated=truncated,
        )

    async def fetch(self, artifact_id: str) -> FetchedArtifact:
        pmcid = artifact_id
        for prefix in ("pmc:", "epmc:"):
            if pmcid.startswith(prefix):
                pmcid = pmcid[len(prefix):]
        if pmcid.endswith(":jats"):
            pmcid = pmcid.rsplit(":jats", 1)[0]
        license_text = self._license_for(pmcid)
        url = f"{API}/{urllib.parse.quote(pmcid)}/fullTextXML"
        body, record = self._fetch_bytes(
            f"epmc/{pmcid.lower()}/fulltext.xml", url, stage="fetch"
        )
        if not body.lstrip().startswith(b"<"):
            raise SourceBlockedError(
                _blocker(
                    "unsupported", "fetch", url=url,
                    detail=(
                        f"fullTextXML not available for {pmcid} (non-OA or not "
                        f"in the OA subset); metadata-only fallback applies"
                    ),
                )
            )
        out_dir = self._out_dir / "epmc" / pmcid.lower()
        _, artifact = save_artifact(
            out_dir,
            "fulltext.xml",
            body,
            artifact_id=f"pmc:{pmcid}:jats",
            source_url=url,
            version="published",  # Europe PMC exposes no article version history
            media_type="application/jats+xml",
            license=license_text,
        )
        write_json(
            out_dir / "fulltext.json",
            tagged(
                {
                    "artifact": artifact.public(),
                    **({"http": record["http"]} if "http" in record else record),
                }
            ),
        )
        return FetchedArtifact(
            artifact_id=artifact_id,
            content=body,
            media_type="application/jats+xml",
            retrieved_at=utc_now(),
        )

    async def normalize(self, fetched: FetchedArtifact) -> NormalizedDocument:
        pmcid = fetched.artifact_id
        for prefix in ("pmc:", "epmc:"):
            if pmcid.startswith(prefix):
                pmcid = pmcid[len(prefix):]
        if pmcid.endswith(":jats"):
            pmcid = pmcid.rsplit(":jats", 1)[0]
        try:
            blocks = jats_blocks(fetched.content)
        except Exception as exc:
            raise SourceBlockedError(
                _blocker(
                    "parse_failure", "normalize", url=f"pmc:{pmcid}:jats",
                    detail=f"JATS parse failed: {exc!r}",
                )
            ) from None
        if not blocks:
            raise SourceBlockedError(
                _blocker(
                    "parse_failure", "normalize", url=f"pmc:{pmcid}:jats",
                    detail="JATS produced no blocks",
                )
            )
        text, segments = blocks_to_units(blocks)
        out_dir = self._out_dir / "epmc" / pmcid.lower()
        out_dir.mkdir(parents=True, exist_ok=True)
        text_path = out_dir / "text.txt"
        text_path.write_text(text, encoding="utf-8")
        license_text = (self._result.license if self._result is not None else None) or (
            "license not machine-readable in the search record"
        )
        raw_artifact = RawArtifact(
            artifact_id=f"pmc:{pmcid}:jats",
            source_url=f"{API}/{urllib.parse.quote(pmcid)}/fullTextXML",
            local_path=str(out_dir / "fulltext.xml"),
            version="published",
            media_type="application/jats+xml",
            sha256=fetched.content_sha256,
            fetched_at=utc_now(),
            license=license_text,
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
            out_dir / "units.jsonl",
            segments,
            doc_id=pmcid,
            version="published",
            artifact_id=text_artifact.artifact_id,
            full_span=full_span,
            policy_tags=tagged({}),
        )
        license_found = jats_license(fetched.content)
        ids_found = jats_ids(fetched.content)
        write_json(
            out_dir / "normalized.json",
            tagged(
                {
                    "artifact_id": fetched.artifact_id,
                    "version": "published",
                    "text_artifact": text_artifact.public(),
                    "span": {"locator": full_span.locator, "text_hash": full_span.text_hash},
                    "units": len(segments),
                    "jats_license": license_found,
                    "jats_ids": ids_found,
                    "coverage": {
                        "text_chars": len(text),
                        "unit_covered_chars": sum(s.end - s.start for s in segments),
                        "coverage_ratio": round(
                            sum(s.end - s.start for s in segments) / len(text), 6
                        )
                        if text
                        else 0.0,
                        "note": (
                            "JATS XML text content (title/abstract/sections/"
                            "references); figures/tables/math markup not text "
                            "— explicitly partial vs the rendered article."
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
                "versions: no article version history in the REST API (single "
                "published record)",
                "jats_text: XML text content only; figures/tables/math not text "
                "— explicitly partial",
            ),
        )

    # -- internals ----------------------------------------------------------

    def _resolve_query(
        self, query: DiscoveryQuery | None
    ) -> tuple[str | None, str, int]:
        text = self._query_text
        pmcid = self._pmcid
        limit = 5
        if query is not None:
            if query.text:
                text = query.text
            if query.limit is not None:
                limit = query.limit
            if query.artifact_id:
                pmcid = _pmcid_from_artifact_id(query.artifact_id)
            field_pmcid = query.fields.get("pmcid") if query.fields else None
            if field_pmcid:
                pmcid = str(field_pmcid)
        return text, pmcid, limit

    def _artifact_ref(self, result: EpmcResult) -> SourceArtifactRef:
        return SourceArtifactRef(
            f"pmc:{result.pmcid}:jats",
            source_url=f"{API}/{urllib.parse.quote(result.pmcid)}/fullTextXML",
            media_type="application/jats+xml",
            metadata={
                "pmcid": result.pmcid,
                "pmid": result.pmid,
                "doi": result.doi,
                "title": result.title,
                "license": result.license,
                "is_open_access": result.is_open_access,
                "in_pmc": result.in_pmc,
                "version": "published",
                "source_version_id": "published",
                "adapter_id": "epmc",
                "contract_id": "usdi.arxiv_pmc.epmc",
            },
        )

    def _license_for(self, pmcid: str) -> str:
        for item in self._results:
            if item.pmcid == pmcid and item.license:
                return item.license
        if self._result is not None and self._result.license:
            return self._result.license
        return "license not machine-readable in the search record"

    def _discover_search(
        self, *, search_text: str | None, pmcid: str, page_size: int
    ) -> list[EpmcResult]:
        if search_text:
            rest_query = search_text
            cache_name = f"epmc/search_{sha256_hex(rest_query)[:12]}/search.json"
            out_dir = self._out_dir / "epmc" / f"search_{sha256_hex(rest_query)[:12]}"
        else:
            rest_query = f"PMCID:{pmcid}"
            cache_name = f"epmc/{pmcid.lower()}/search.json"
            out_dir = self._out_dir / "epmc" / pmcid.lower()
        url = (
            f"{API}/search?query={urllib.parse.quote(rest_query)}"
            f"&resultType=core&format=json&pageSize={page_size}"
        )
        body, record = self._fetch_bytes(cache_name, url, stage="discovery")
        try:
            results = parse_epmc_search(body)
        except ValueError as error:
            raise SourceBlockedError(
                _blocker(
                    "parse_failure",
                    "discovery",
                    url=url,
                    detail=str(error),
                )
            ) from None
        out_dir.mkdir(parents=True, exist_ok=True)
        write_json(
            out_dir / "search_parsed.json",
            tagged(
                {
                    "query": rest_query,
                    "results": [result.public() for result in results],
                    **({"http": record["http"]} if "http" in record else record),
                }
            ),
        )
        if not results:
            raise SourceBlockedError(
                _blocker(
                    "empty_result",
                    "discovery",
                    url=url,
                    detail=f"search {rest_query!r} returned no results",
                )
            )
        return results


def _pmcid_from_artifact_id(artifact_id: str) -> str:
    pmcid = artifact_id
    for prefix in ("pmc:", "epmc:"):
        if pmcid.startswith(prefix):
            pmcid = pmcid[len(prefix):]
    if pmcid.endswith(":jats"):
        pmcid = pmcid.rsplit(":jats", 1)[0]
    return pmcid
