"""Umbrella for the arXiv / medRxiv / Europe PMC USDI track adapters.

Ported with attribution from the verified USDI arXiv/medRxiv/Europe PMC track
(read-only source, branch ``exp-src/arxiv-pmc``):

    expansive_discovery/workstreams/arxiv_pmc/
        contract.json  (usdi.source_boundary/v1 — the trace contract)
        CONTRACT.md    (capability tables, fallbacks, budgets)
        src/usdi_arxiv_pmc/contract_defs.py (declared capabilities per source)
        ARXIV_PMC.md   (track report)

This module registers the three adapters statically with the e2e harness
(:func:`swe.usdi.run_usdi_e2e.register_adapter` -- no dynamic import
machinery) and builds the per-source schema-v2 contracts through the engine
mechanism (:func:`swe.usdi.source_contract.load_contract_file` validation +
fail-closed ``require_capability``).  The contract documents are a
SWE-technical view of the trace contract: declared capabilities are
intersected with live-run evidence (declared without evidence counts
unsupported, never the reverse).

Research consumes Europe PMC through this public track entrypoint (the
engine package ``swe.usdi`` stays source-neutral)::

    from swe.usdi.sources.epmc import EpmcAdapter, load_epmc_contract, EPMC_IDENTITY
    from swe.usdi.adapter import DiscoveryQuery
    from swe.usdi.span_projection import project_span

    adapter = EpmcAdapter(out_dir=tmpdir, offline=True)
    discovery = await adapter.discover(DiscoveryQuery(text="urban heat"))
    contract = load_epmc_contract()  # not load_contract_file(aggregate)

    python -m swe.usdi.sources.epmc --out out/ --offline
    python -m swe.usdi.sources.arxiv_pmc --adapter epmc --out out/ --offline
"""

from __future__ import annotations

import argparse
import asyncio
import json
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from swe.usdi.run_usdi_e2e import (
    UnknownAdapterError,
    exit_code,
    get_adapter,
    register_adapter,
    run_e2e,
)
from swe.usdi.source_contract import (
    SourceContract,
    SourceContractLoadError,
    load_contract_text,
)
from swe.usdi.source_matrix import SourceMatrixEntry, SourceMatrixRegistry

from .arxiv_pmc_epmc import EpmcAdapter
from .arxiv_pmc_arxiv import ArxivAdapter
from .arxiv_pmc_medrxiv import MedrxivAdapter

register_adapter("arxiv", ArxivAdapter)
register_adapter("medrxiv", MedrxivAdapter)
register_adapter("epmc", EpmcAdapter)

ADAPTERS_BY_SOURCE = {
    "arxiv": ArxivAdapter,
    "medrxiv": MedrxivAdapter,
    "epmc": EpmcAdapter,
}

#: Canonical identity for hosts. SWE names are adapter_id + contract_id.
#: Host source_type/provider strings are documented so hosts do not invent
#: aliases that bypass their own quarantine. SWE does not import host registries.
EPMC_IDENTITY = {
    "adapter_id": "epmc",
    "source_id": "epmc",
    "contract_id": "usdi.arxiv_pmc.epmc",
    "host_source_type": "europe_pmc",
    "host_provider": "europepmc.org",
    "source_version_id": "published",
    "raw_entity": "FetchedArtifact.content (JATS XML)",
    "raw_hash_field": "FetchedArtifact.content_sha256",
    "span_entity": "NormalizedDocument.document (locators index this)",
    "host_document_version": "sha256:<digest of the bound entity, not literal published>",
    "verification_claim": "UNVERIFIED",
    "swe_execution": (
        "python -m swe.usdi.sources.epmc --out <tmpdir> --offline "
        "(or --adapter epmc via swe.usdi.sources.arxiv_pmc); "
        "host handler calls SourceAdapter; no new SWE kernel/SWD node"
    ),
    "swe_graph_node": None,
}

ADAPTER_TO_CONTRACT_ID = {
    "arxiv": "usdi.arxiv_pmc.arxiv",
    "medrxiv": "usdi.arxiv_pmc.medrxiv",
    "epmc": "usdi.arxiv_pmc.epmc",
}

CONTRACT_FORMAT = "usdi.source_contract/v2"
MECHANISM = (
    "host-paced re-drive of the SWE runtime (swe.runtime.WorkflowRunner.run/"
    ".resume/resume_run) — no new poller, no background job"
)

#: Trace attribution carried by every generated contract (never lost on port).
TRACE_ATTRIBUTION = {
    "track_report": "worktrees/arxiv-pmc/expansive_discovery/workstreams/arxiv_pmc/ARXIV_PMC.md",
    "trace_contract": "usdi.source_boundary/v1 "
    "(worktrees/arxiv-pmc/expansive_discovery/workstreams/arxiv_pmc/contract.json)",
    "branch": "exp-src/arxiv-pmc",
    "policy_tags": {
        "experiment": "experiment_discovery_only",
        "trust": "untrusted_discovery",
        "claim_role": "discovery_hint",
        "verification": "UNVERIFIED",
    },
}

_BOUNDARY = {
    "swe_generic_reused": [
        "python/swe/graph_boundary.py (capability gate, ProvenanceEnvelope)",
        "python/swe/usdi/adapter.py (SourceAdapter seam, typed blocker transport)",
        "python/swe/usdi/run_usdi_e2e.py (harness, §5 verification, metrics)",
    ],
    "swe_generic_new": [
        "python/swe/usdi/source_contract.py (SourceVersion, phases, fail-closed load)",
        "python/swe/usdi/span_projection.py (§5 verifier, span/time projection)",
        "python/swe/usdi/source_matrix.py (declared∩observed, VersionLedger)",
        "python/swe/usdi/source_subscription.py (version signals, precedence)",
    ],
    "research_domain": [
        "TextUnit/MediaUnit exact schema (§5) and SourceVersion→OverGraph "
        "projection stay in Research; this track emits source-neutral spans",
    ],
    "graph_seam": (
        "ProvenanceEnvelope {source_uri, locator=chars:start-end, "
        "content_sha256, media_type, observed_at, properties}"
    ),
    "evidence_seam": (
        "per-version content_sha256 over preserved bytes (PDF/JATS/XML) + "
        "derived text artifact sha256; evidence paths in out/"
    ),
}

_EXACT_PROVENANCE = {
    "artifact_hash_matches_bytes": True,
    "span_slice_matches_quote": True,
    "hash_matches_quote": True,
    "units_inside_span": True,
    "units_cover_span_without_gap": True,
    "verifier": "swe.usdi.span_projection.verify_document + verify_unit_coverage",
    "verification_claim": "UNVERIFIED",
}

_TRUST = {
    "experiment": "experiment_discovery_only",
    "trust": "untrusted_discovery",
    "claim_role": "discovery_hint",
    "verification": "UNVERIFIED",
}

_COST = {
    "incurred_usd": 0.0,
    "note": "all three sources are free; no paid API/model call exists in the code",
}


def _capability(name: str, evidence: list[str], reason: str | None = None) -> dict[str, Any]:
    return {
        "name": name,
        "status": "supported" if reason is None else "unsupported",
        "evidence": evidence,
        **({"reason": reason} if reason is not None else {}),
        "fail_closed": "require_capability raises UnsupportedCapabilityError; never a silent degradation",
    }


def _phase(name: str, evidence: list[str] | None = None, reason: str | None = None) -> dict[str, Any]:
    return {
        "name": name,
        "status": "supported" if reason is None else "unsupported",
        **({"evidence": evidence} if evidence is not None else {}),
        **({"reason": reason} if reason is not None else {}),
        "owner": "swe_mechanism" if reason is None else "research_policy",
    }


def _source(name: str, canonical_url: str, parser: str, notes: list[str]) -> dict[str, Any]:
    return {
        "name": name,
        "canonical_url": canonical_url,
        "parser_primary": parser,
        "reference_client": "stdlib urllib.request (polite, budgeted, typed blockers); no paid calls",
        "notes": notes,
    }


def build_arxiv_contract(evidence: dict[str, Any]) -> dict[str, Any]:
    """Schema-v2 contract for arXiv (SWE-technical view of the trace contract)."""
    versions = evidence.get("versions") or []
    return {
        "format": CONTRACT_FORMAT,
        "contract_id": "usdi.arxiv_pmc.arxiv",
        "source": _source(
            "arXiv",
            "https://arxiv.org/",
            "vendored feedparser 6.0.14 (workspace-local _vendor; stdlib ElementTree fallback)",
            [
                "Politeness: ~1 req/3 s (arXiv courtesy); 429/Retry-After honoured.",
                "Text from PDF (pypdf) is lossy vs the rendered layout; coverage explicitly partial.",
            ],
        ),
        "status": "experiment_discovery_only",
        "phases": [
            _phase("discovery", ["out/arxiv/discovery_atom.xml", "out/arxiv/discovery.json"]),
            _phase("fetch", ["out/arxiv/<id>/abs.html", "out/arxiv/<id>/v*/pdf_v*.bin"]),
            _phase("normalize", ["out/arxiv/<id>/v*/units_v*.jsonl"]),
            _phase("version", ["out/arxiv/<id>/abs.json", "out/arxiv/<id>/version_delta.json"]),
            _phase("subscribe", reason=(
                "pull-based version history via the abs page; no change-signal "
                "channel exercised — host-paced re-drive not exercised in this "
                "experiment"
            )),
        ],
        "capabilities": [
            _capability("discovery", ["out/arxiv/discovery.json"]),
            _capability("search_discovery", ["out/arxiv/discovery_atom.xml"]),
            _capability("feed_discovery", ["rss.arxiv.org/rss/<category> (trace: out/arxiv/discovery_rss.xml)"]),
            _capability("fulltext", ["out/arxiv/<id>/v*/text_v*.txt (PDF-extracted, pypdf)"]),
            _capability("versions", ["out/arxiv/<id>/abs.json (submission-history parse)"]),
            _capability("pdf", ["out/arxiv/<id>/v*/pdf_v*.bin + sha256 in pdf_v*.json"]),
            _capability("source_archive", [], reason=(
                "/e-print source exists only when authors uploaded LaTeX "
                "source; not exercised in this experiment"
            )),
            _capability("xml_fulltext", [], reason="arXiv publishes no article XML; text must be extracted from PDF"),
            _capability("pagination", ["Atom start/max_results (+ opensearch:totalResults in raw xml)"]),
            _capability("rights", ["Atom rel=license link + abs page license note"]),
            _capability("identifiers", ["arXiv id + version + DOI (Atom arxiv:doi / abs page)"]),
            _capability("content_hash", ["per-version sha256 over preserved bytes (pdf_v*.json)"]),
        ],
        "identity": {
            "artifact_id": "arxiv:1810.04805",
            "fields": ["arxiv_id", "version", "doi"],
        },
        "versions": {
            "fetch_time_independent": True,
            "source_versions": [
                {
                    "version_id": version["version_id"],
                    **({"valid_from": version["valid_from"]} if version.get("valid_from") else {}),
                    "content_sha256": version["content_sha256"],
                    "signals": version.get("signals", []),
                    "evidence": version.get("evidence", []),
                }
                for version in versions
            ],
        },
        "subscribe": {
            "supported": False,
            "mechanism": MECHANISM,
            "signals": [],
            "unsupported_reason": (
                "no push/change-signal channel exercised; a re-read of the abs "
                "page would re-derive the pull-based version list"
            ),
        },
        "rights": {
            "redistribution_allowed": False,
            "restrictions": [
                "the submitter grants arXiv a non-exclusive license to "
                "distribute; reusers must respect the paper's own license",
                "local artifacts only; nothing redistributed",
            ],
            "license": "non-exclusive-distrib/1.0",
            "license_source": "Atom rel=license link + abs page (ARXIV_PMC.md §5)",
            "terms_url": "http://arxiv.org/licenses/nonexclusive-distrib/1.0/",
            "rights_status": "not_reviewed_discovery_only",
        },
        "exact_provenance": dict(_EXACT_PROVENANCE),
        "blockers": [],
        "cost": dict(_COST),
        "trust": dict(_TRUST),
        "boundary": dict(_BOUNDARY),
    }


def build_medrxiv_contract(evidence: dict[str, Any]) -> dict[str, Any]:
    """Schema-v2 contract for medRxiv (SWE-technical view of the trace contract)."""
    versions = evidence.get("versions") or []
    return {
        "format": CONTRACT_FORMAT,
        "contract_id": "usdi.arxiv_pmc.medrxiv",
        "source": _source(
            "medRxiv",
            "https://www.medrxiv.org/",
            "stdlib json + ElementTree (JATS); no third-party parser",
            [
                "medRxiv ToS restrict bulk/machine reuse; only 1 small article fetched.",
                "Version field is a string in the API payload; normalized to v<version>.",
            ],
        ),
        "status": "experiment_discovery_only",
        "phases": [
            _phase("discovery", ["out/medrxiv/pubs.json", "out/medrxiv/<doi>/details_parsed.json"]),
            _phase("fetch", ["out/medrxiv/<doi>/v*/fulltext_v*.xml (API jatsxml field)"]),
            _phase("normalize", ["out/medrxiv/<doi>/v*/units_v*.jsonl"]),
            _phase("version", ["out/medrxiv/<doi>/details_parsed.json (collection list)"]),
            _phase("subscribe", reason=(
                "versions are re-read from the details API (pull); no change-"
                "signal channel exercised in this experiment"
            )),
        ],
        "capabilities": [
            _capability("discovery", ["out/medrxiv/pubs.json (api.biorxiv.org/pubs window)"]),
            _capability("search_discovery", [], reason="api.medrxiv.org has no full-text search endpoint; listing is date-window based"),
            _capability("feed_discovery", [], reason="no RSS feed served by the API"),
            _capability("fulltext", ["out/medrxiv/<doi>/v*/text_v*.txt (from JATS)"]),
            _capability("versions", ["out/medrxiv/<doi>/details_parsed.json (collection list)"]),
            _capability("pdf", [], reason="API returns a pdf link, not the PDF; fetching the PDF is not exercised here (full text via JATS/HTML)"),
            _capability("source_archive", [], reason="no author-source archive for medRxiv preprints"),
            _capability("xml_fulltext", ["out/medrxiv/<doi>/v*/fulltext_v*.xml (API jatsxml field)"]),
            _capability("pagination", ["pubs endpoint cursor/numResults"]),
            _capability("rights", ["details license field + medRxiv ToS (cited in ADAPTER_ARXIV_PMC.md)"]),
            _capability("identifiers", ["DOI + version + published DOI"]),
            _capability("content_hash", ["per-version sha256 over preserved bytes"]),
        ],
        "identity": {
            "artifact_id": "medrxiv:10.1101/19004721",
            "fields": ["doi", "version", "published_doi"],
        },
        "versions": {
            "fetch_time_independent": True,
            "source_versions": [
                {
                    "version_id": version["version_id"],
                    **({"valid_from": version["valid_from"]} if version.get("valid_from") else {}),
                    "content_sha256": version["content_sha256"],
                    "signals": version.get("signals", []),
                    "evidence": version.get("evidence", []),
                }
                for version in versions
            ],
        },
        "subscribe": {
            "supported": False,
            "mechanism": MECHANISM,
            "signals": [],
            "unsupported_reason": (
                "version changes surface through the details API collection "
                "only; no signal channel exercised"
            ),
        },
        "rights": {
            "redistribution_allowed": False,
            "restrictions": [
                "medRxiv ToS/FAQ: 'terms selected by the author determine the "
                "parameters for reuse' — content used as experiment data only, "
                "not redistributed",
                "chosen article license: cc_no (all rights reserved)",
            ],
            "license": "cc_no",
            "license_source": "details API license field + JATS permissions (recorded, not VERIFIED)",
            "terms_url": "https://www.medrxiv.org/about/FAQ",
            "rights_status": "not_reviewed_discovery_only",
        },
        "exact_provenance": dict(_EXACT_PROVENANCE),
        "blockers": [],
        "cost": dict(_COST),
        "trust": dict(_TRUST),
        "boundary": dict(_BOUNDARY),
    }


def build_epmc_contract(evidence: dict[str, Any]) -> dict[str, Any]:
    """Schema-v2 contract for Europe PMC (SWE-technical view of the trace contract)."""
    versions = evidence.get("versions") or []
    return {
        "format": CONTRACT_FORMAT,
        "contract_id": "usdi.arxiv_pmc.epmc",
        "source": _source(
            "Europe PMC",
            "https://europepmc.org/",
            "stdlib json + ElementTree (JATS)",
            [
                "fullTextXML exists only for the OA subset; CC license recorded from API + JATS.",
                "Offline tests seed tests/fixtures/; live out/epmc bytes are gitignored.",
            ],
        ),
        "status": "experiment_discovery_only",
        "phases": [
            _phase("discovery", ["out/epmc/<pmcid>/search_parsed.json"]),
            _phase("fetch", ["out/epmc/<pmcid>/fulltext.xml (fullTextXML, OA-subset)"]),
            _phase("normalize", ["out/epmc/<pmcid>/units.jsonl"]),
            _phase("version", reason=(
                "Europe PMC REST exposes no article version history; only the "
                "published record (single version, id 'published')"
            )),
            _phase("subscribe", reason="no version history exists to subscribe to"),
        ],
        "capabilities": [
            _capability("discovery", ["out/epmc/<pmcid>/search.json"]),
            _capability("search_discovery", [
                "out/epmc/<pmcid>/search_parsed.json",
                "DiscoveryQuery.text free-text REST search (same parse_epmc_search_page)",
                "single page: pageSize=limit; host re-drives with fields.cursor_mark",
            ]),
            _capability("fetch", ["out/epmc/<pmcid>/fulltext.xml"]),
            _capability("normalize", ["out/epmc/<pmcid>/units.jsonl"]),
            _capability("feed_discovery", [], reason="no RSS in the REST API used here"),
            _capability("fulltext", ["out/epmc/<pmcid>/text.txt (JATS-derived)"]),
            _capability("versions", [], reason="Europe PMC REST exposes no article version history; only the published record"),
            _capability("pdf", [], reason="REST links to publisher PDF only for some records; not fetched in this experiment"),
            _capability("source_archive", [], reason="no author-source archive for journal articles"),
            _capability("xml_fulltext", ["out/epmc/<pmcid>/fulltext.xml"]),
            _capability(
                "pagination",
                [
                    "single-page REST: pageSize=limit; hitCount + nextCursorMark on "
                    "DiscoveryResult.metadata; truncated when hitCount > returned; "
                    "host re-drives with DiscoveryQuery.fields.cursor_mark; adapter "
                    "does not walk pages itself",
                ],
            ),
            _capability("rights", ["search license field + JATS permissions element"]),
            _capability("identifiers", ["PMCID + DOI + PMID"]),
            _capability("content_hash", ["sha256 over preserved fullTextXML bytes"]),
        ],
        "identity": {
            "artifact_id": "pmc:PMC5751017:jats",
            "fields": ["pmcid", "doi", "pmid"],
        },
        "versions": {
            "fetch_time_independent": True,
            "source_versions": [
                {
                    "version_id": version["version_id"],
                    **({"valid_from": version["valid_from"]} if version.get("valid_from") else {}),
                    "content_sha256": version["content_sha256"],
                    "signals": version.get("signals", []),
                    "evidence": version.get("evidence", []),
                }
                for version in versions
            ],
        },
        "subscribe": {
            "supported": False,
            "mechanism": MECHANISM,
            "signals": [],
            "unsupported_reason": "Europe PMC REST exposes no article version history",
        },
        "rights": {
            "redistribution_allowed": False,
            "restrictions": [
                "OA subset only; CC license recorded from REST license field "
                "and JATS permissions (neither VERIFIED)",
                "local artifacts only; nothing redistributed",
                "redistribution_allowed=false is the SWE technical boundary "
                "(not_reviewed_discovery_only), not a CC BY verdict",
            ],
            "license": "CC BY",
            "license_source": "REST license field + JATS <permissions> (PMC5751017)",
            "rights_status": "not_reviewed_discovery_only",
        },
        "exact_provenance": dict(_EXACT_PROVENANCE),
        "blockers": [],
        "cost": dict(_COST),
        "trust": dict(_TRUST),
        "boundary": dict(_BOUNDARY),
    }


CONTRACT_BUILDERS = {
    "arxiv": build_arxiv_contract,
    "medrxiv": build_medrxiv_contract,
    "epmc": build_epmc_contract,
}


def build_contract_documents(evidence: dict[str, Any] | None = None) -> dict[str, dict[str, Any]]:
    """All three per-source schema-v2 documents (validated by the caller)."""
    evidence = evidence or {}
    return {
        source: CONTRACT_BUILDERS[source](evidence.get(source) or {})
        for source in ("arxiv", "medrxiv", "epmc")
    }


def aggregate_contract(evidence: dict[str, Any] | None = None) -> dict[str, Any]:
    """The SWE-technical aggregate contract.json: per-source schema-v2
    documents plus the trace attribution and frozen trust labels."""
    documents = build_contract_documents(evidence)
    return {
        "format": "usdi.source_contract/v2 (per-source documents below)",
        "contract_id": "usdi.arxiv_pmc.aggregate",
        "status": "experiment_discovery_only",
        "sources": documents,
        "trace": TRACE_ATTRIBUTION,
        "trust": dict(_TRUST),
    }


def write_contract_json(
    path: str | Path, evidence: dict[str, Any] | None = None
) -> Path:
    """Write the aggregate contract.json; returns the path."""
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(
        json.dumps(aggregate_contract(evidence), ensure_ascii=False, indent=1) + "\n",
        encoding="utf-8",
    )
    return target


#: Committed SWE-technical aggregate (per-source schema-v2 documents).
COMMITTED_CONTRACT_PATH = Path(__file__).resolve().parent / "arxiv_pmc" / "contract.json"


def load_committed_contracts() -> dict[str, SourceContract]:
    """Typed schema-v2 contracts from the committed aggregate document.

    Keys are adapter names (``arxiv``, ``medrxiv``, ``epmc``); each value is
    fail-closed-validated.  Research uses this instead of rebuilding the
    documents.  Trust labels stay frozen at ``UNVERIFIED``.
    """
    aggregate = json.loads(COMMITTED_CONTRACT_PATH.read_text(encoding="utf-8"))
    return {
        source_id: load_contract_text(
            json.dumps(document), label=f"arxiv_pmc:{source_id}"
        )
        for source_id, document in aggregate["sources"].items()
    }


def load_epmc_contract() -> SourceContract:
    """Validated Europe PMC schema-v2 document from the committed aggregate."""

    contracts = load_committed_contracts()
    try:
        return contracts["epmc"]
    except KeyError as error:
        raise SourceContractLoadError(
            "committed aggregate has no epmc per-source document"
        ) from error


def get_source(name: str) -> type:
    """Adapter class for a canonical adapter id (``epmc``, ``arxiv``, ``medrxiv``)."""

    try:
        return ADAPTERS_BY_SOURCE[name]
    except KeyError:
        raise UnknownAdapterError(
            f"unknown source {name!r}; registered: {sorted(ADAPTERS_BY_SOURCE)}"
        ) from None


def register_source_matrix(
    registry: SourceMatrixRegistry | None = None,
) -> SourceMatrixRegistry:
    """Register committed contracts under contract id *and* adapter id.

    ``usdi.arxiv_pmc.epmc`` is the schema contract_id; ``epmc`` is the
    adapter/e2e ``source_id``.  Both lookups succeed.  Hosts still map
    ``europe_pmc`` / ``europepmc.org`` themselves (see :data:`EPMC_IDENTITY`).
    """
    target = SourceMatrixRegistry() if registry is None else registry
    contracts = load_committed_contracts()
    for adapter_id, contract in contracts.items():
        from_contract = SourceMatrixEntry.from_contract(contract)
        target.register(from_contract)
        if adapter_id != contract.contract_id:
            target.register(
                SourceMatrixEntry(
                    source_id=adapter_id,
                    declared=from_contract.declared,
                    observed=from_contract.observed,
                    unsupported=from_contract.unsupported,
                    rows=dict(from_contract.rows),
                    rights=from_contract.rights,
                )
            )
    return target


def main(argv: Sequence[str] | None = None) -> int:
    """Public CLI: importing this module registers the adapters, then the harness runs.

    Europe PMC (offline when preserved bytes are already under ``--out``)::

        python -m swe.usdi.sources.arxiv_pmc --adapter epmc --out out/
    """
    parser = argparse.ArgumentParser(
        prog="swe.usdi.sources.arxiv_pmc", description=__doc__
    )
    parser.add_argument(
        "--adapter",
        required=True,
        choices=tuple(ADAPTERS_BY_SOURCE),
        help="registered source name (arxiv, medrxiv, epmc)",
    )
    parser.add_argument("--out", default="out", help="directory for metrics + preserved bytes")
    parser.add_argument(
        "--artifact", default=None, help="artifact id filter (default: first discovered)"
    )
    parser.add_argument("--pmcid", default="PMC5751017", help="Europe PMC PMCID (adapter=epmc)")
    parser.add_argument("--query", default=None, help="free-text discovery query (adapter=epmc)")
    parser.add_argument("--arxiv-id", default="1810.04805", help="arXiv id (adapter=arxiv)")
    parser.add_argument("--doi", default="10.1101/19004721", help="medRxiv DOI (adapter=medrxiv)")
    parser.add_argument(
        "--delay",
        type=float,
        default=None,
        help="politeness delay seconds (source default if omitted)",
    )
    parser.add_argument(
        "--no-cache",
        action="store_true",
        help="disable the on-disk artifact cache (default: reuse preserved bytes)",
    )
    parser.add_argument(
        "--offline",
        action="store_true",
        help="cache/transport only; cache miss is a typed blocker, never a socket",
    )
    args = parser.parse_args(argv)

    kwargs: dict[str, Any] = {
        "out_dir": args.out,
        "cache": not args.no_cache,
        "offline": args.offline,
    }
    if args.delay is not None:
        kwargs["delay_s"] = args.delay
    if args.adapter == "epmc":
        kwargs["pmcid"] = args.pmcid
        if args.query:
            kwargs["query"] = args.query
    elif args.adapter == "arxiv":
        kwargs["arxiv_id"] = args.arxiv_id
    elif args.adapter == "medrxiv":
        kwargs["doi"] = args.doi

    adapter = ADAPTERS_BY_SOURCE[args.adapter](**kwargs)
    metrics = asyncio.run(run_e2e(adapter, artifact_id=args.artifact, out_dir=args.out))
    print(
        f"swe.usdi.sources.arxiv_pmc: {metrics.source_id} status={metrics.status} "
        f"spans={metrics.spans_verified}/{metrics.spans_total}"
    )
    if metrics.error:
        print(f"swe.usdi.sources.arxiv_pmc: {metrics.error}")
    return exit_code(metrics)


__all__ = [
    "ADAPTERS_BY_SOURCE",
    "ADAPTER_TO_CONTRACT_ID",
    "COMMITTED_CONTRACT_PATH",
    "EPMC_IDENTITY",
    "ArxivAdapter",
    "EpmcAdapter",
    "MedrxivAdapter",
    "aggregate_contract",
    "build_arxiv_contract",
    "build_contract_documents",
    "build_epmc_contract",
    "build_medrxiv_contract",
    "get_adapter",
    "get_source",
    "load_committed_contracts",
    "load_epmc_contract",
    "main",
    "register_source_matrix",
    "write_contract_json",
]


if __name__ == "__main__":
    raise SystemExit(main())
