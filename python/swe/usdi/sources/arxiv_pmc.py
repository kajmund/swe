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
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from swe.usdi.run_usdi_e2e import register_adapter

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
                "swe_full_doc local fixture (pmc5751017) reused for offline comparison; not refetched unnecessarily.",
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
            _capability("search_discovery", ["out/epmc/<pmcid>/search_parsed.json"]),
            _capability("feed_discovery", [], reason="no RSS in the REST API used here"),
            _capability("fulltext", ["out/epmc/<pmcid>/text.txt (JATS-derived)"]),
            _capability("versions", [], reason="Europe PMC REST exposes no article version history; only the published record"),
            _capability("pdf", [], reason="REST links to publisher PDF only for some records; not fetched in this experiment"),
            _capability("source_archive", [], reason="no author-source archive for journal articles"),
            _capability("xml_fulltext", ["out/epmc/<pmcid>/fulltext.xml"]),
            _capability("pagination", ["cursorMark in search.json (nextCursorMark)"]),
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
