"""Live E2E driver for the arXiv/medRxiv/Europe PMC USDI track adapters.

Runs the engine harness (:func:`swe.usdi.run_usdi_e2e.run_e2e`) once per
source article -- arXiv 1810.04805 in both versions (v1+v2, multi-version
flagship), medRxiv 10.1101/19004721 in both versions (v1+v2) and Europe PMC
PMC5751017 (single published record) -- writes the per-source metrics and
normalized artifacts under ``out/`` (resolves to ``python/out/`` per the
usage below; local, untracked), builds the per-version sha256 ledgers and
version deltas, and emits the schema-v2 contracts via
:mod:`swe.usdi.source_contract` (validated fail-closed with
``require_capability``).  The aggregate contract is written to the canonical
committed location ``python/swe/usdi/sources/arxiv_pmc/contract.json``.

Network policy: all three sources are free (no paid calls anywhere); arXiv is
fetched politely (~1 req/3 s), medRxiv/EPMC at 2 s; fresh preserved artifacts
on disk are reused instead of re-fetched (cache hits are recorded honestly).
A refusal becomes a typed blocker (exit 2) -- never fabricated data.

Total network calls in this run are capped at 12 across the three sources.

Usage::

    cd python && uv run --no-sync python tools/run_arxiv_pmc_e2e.py
"""

from __future__ import annotations

import asyncio
import json
import shutil
import sys
from pathlib import Path
from typing import Any

from swe.usdi.run_usdi_e2e import E2EMetrics, run_e2e
from swe.usdi.source_contract import load_contract_file
from swe.usdi.source_matrix import VersionLedger
from swe.usdi.source_subscription import VersionSignal

from swe.usdi.sources.arxiv_pmc import build_contract_documents, write_contract_json
from swe.usdi.sources.arxiv_pmc_arxiv import ArxivAdapter
from swe.usdi.sources.arxiv_pmc_medrxiv import MedrxivAdapter
from swe.usdi.sources.arxiv_pmc_epmc import EpmcAdapter
from swe.usdi.sources.arxiv_pmc_common import tagged, write_json, sha256_hex

TOTAL_CALL_CAP = 12
OUT = Path("out")
#: Canonical committed deliverable: the per-track contract location.
CANONICAL_AGGREGATE_CONTRACT = (
    Path(__file__).resolve().parents[1]
    / "swe" / "usdi" / "sources" / "arxiv_pmc" / "contract.json"
)


def _copy_metrics(source_id: str, label: str) -> None:
    src = OUT / f"{source_id}.metrics.json"
    dst = OUT / f"{source_id}.{label}.metrics.json"
    if src.is_file() and not dst.is_file():  # keep the first (live) run's record
        shutil.copyfile(src, dst)


def _load_json(path: Path) -> dict[str, Any]:
    return json.loads(path.read_text(encoding="utf-8"))


async def run_source(
    adapter, *, source_id: str, artifact_ids: tuple[str | None, ...], labels: tuple[str, ...]
) -> tuple[list[E2EMetrics], int]:
    metrics: list[E2EMetrics] = []
    for artifact_id, label in zip(artifact_ids, labels):
        report = await run_e2e(adapter, artifact_id=artifact_id, out_dir=OUT)
        metrics.append(report)
        _copy_metrics(source_id, label)
        if report.status != "ok":
            print(
                f"  {source_id} {label}: status={report.status} "
                f"{report.error or [dict(b) for b in report.blockers]}"
            )
            break
        else:
            print(
                f"  {source_id} {label}: status=ok spans={report.spans_verified}/"
                f"{report.spans_total} elapsed_ms={report.elapsed_ms}"
            )
    return metrics, adapter.network_calls


def _ledger_from_versions(versions: list[dict[str, Any]]) -> dict[str, Any]:
    ledger = VersionLedger()
    for version in versions:
        from swe.usdi.source_contract import SourceVersion

        ledger = ledger.append(
            SourceVersion(
                version_id=version["version_id"],
                content_sha256=version["content_sha256"],
                valid_from=version.get("valid_from"),
                signals=tuple(version.get("signals") or []),
                evidence=tuple(version.get("evidence") or []),
            )
        )
    return ledger.to_dict()


def _version_delta_jsonl(paths: list[Path]) -> dict[str, Any]:
    docs: dict[str, set[str]] = {}
    for path in paths:
        hashes = set()
        for line in path.read_text(encoding="utf-8").splitlines():
            record = json.loads(line)
            hashes.add(record["text_hash"])
        docs[path.name] = hashes
    names = sorted(docs)
    if len(names) < 2:
        return {"versions": names, "note": "single version; no delta"}
    a, b = names[0], names[1]
    return {
        "versions": names,
        "a": {"file": a, "units": len(docs[a])},
        "b": {"file": b, "units": len(docs[b])},
        "units_only_in_a": len(docs[a] - docs[b]),
        "units_only_in_b": len(docs[b] - docs[a]),
        "units_common": len(docs[a] & docs[b]),
    }


def _postprocess_arxiv(adapter: ArxivAdapter, metrics: list[E2EMetrics]) -> None:
    arxiv_id = adapter._arxiv_id
    paper_dir = OUT / "arxiv" / arxiv_id
    abs_record = _load_json(paper_dir / "abs.json")
    versions: list[dict[str, Any]] = []
    delta_paths: list[Path] = []
    norm_units: dict[str, int] = {}
    for record in abs_record["versions"]:
        v = record["version"]
        pdf_json = _load_json(paper_dir / v / f"pdf_{v}.json")
        pdf_sha = pdf_json["artifact"]["sha256"]
        text_bytes = (paper_dir / v / f"text_{v}.txt").read_bytes()
        versions.append(
            {
                "version_id": v,
                "valid_from": record.get("submitted") or None,
                "content_sha256": pdf_sha,
                "signals": [f"feed_updated:{record.get('submitted')}"],
                "evidence": [
                    f"out/arxiv/{arxiv_id}/{v}/pdf_{v}.bin",
                    f"out/arxiv/{arxiv_id}/{v}/text_{v}.txt",
                ],
                "text_sha256": sha256_hex(text_bytes),
            }
        )
        norm = _load_json(paper_dir / v / f"normalized_{v}.json")
        norm_units[v] = norm["units"]
        delta_paths.append(paper_dir / v / f"units_{v}.jsonl")
    write_json(
        paper_dir / "identity.json",
        tagged(
            {
                "canonical": {"arxiv_id": arxiv_id, "doi": abs_record.get("doi")},
                "versions": versions,
                "stability_note": (
                    "identity = arXiv id + DOI + per-version content sha256 of "
                    "the preserved bytes; fetched_at is metadata, not identity."
                ),
            }
        ),
    )
    write_json(paper_dir / "version_delta.json", tagged(_version_delta_jsonl(delta_paths)))
    write_json(paper_dir / "ledger.json", tagged(_ledger_from_versions(versions)))
    print(f"  arxiv versions: {sorted(norm_units)} units={norm_units}")


def _postprocess_medrxiv(adapter: MedrxivAdapter, metrics: list[E2EMetrics]) -> None:
    doi = adapter._doi
    article_dir = OUT / "medrxiv" / doi.replace("/", "_")
    details = _load_json(article_dir / "details_parsed.json")
    versions: list[dict[str, Any]] = []
    delta_paths: list[Path] = []
    norm_units: dict[str, int] = {}
    for record in details["versions"]:
        v = f"v{record['version']}"
        fulltext_json = _load_json(article_dir / v / f"fulltext_v{record['version']}.json")
        xml_sha = fulltext_json["artifact"]["sha256"]
        text_bytes = (article_dir / v / f"text_v{record['version']}.txt").read_bytes()
        versions.append(
            {
                "version_id": v,
                "valid_from": record.get("date") or None,
                "content_sha256": xml_sha,
                "signals": [f"feed_updated:{record.get('date')}"],
                "evidence": [
                    f"out/medrxiv/{doi.replace('/', '_')}/{v}/fulltext_v{record['version']}.xml",
                ],
                "text_sha256": sha256_hex(text_bytes),
            }
        )
        norm = _load_json(article_dir / v / f"normalized_v{record['version']}.json")
        norm_units[v] = norm["units"]
        delta_paths.append(article_dir / v / f"units_v{record['version']}.jsonl")
    write_json(
        article_dir / "identity.json",
        tagged(
            {
                "canonical": {
                    "doi": doi,
                    "published_doi": details["versions"][0].get("published"),
                },
                "versions": versions,
                "stability_note": (
                    "identity = DOI + version; content sha256 over preserved "
                    "bytes is fetch-time independent."
                ),
            }
        ),
    )
    write_json(article_dir / "version_delta.json", tagged(_version_delta_jsonl(delta_paths)))
    write_json(article_dir / "ledger.json", tagged(_ledger_from_versions(versions)))
    print(f"  medrxiv versions: {sorted(norm_units)} units={norm_units}")


def _postprocess_epmc(adapter: EpmcAdapter, metrics: list[E2EMetrics]) -> None:
    pmcid = adapter._pmcid.lower()
    article_dir = OUT / "epmc" / pmcid
    fulltext_json = _load_json(article_dir / "fulltext.json")
    xml_sha = fulltext_json["artifact"]["sha256"]
    search = _load_json(article_dir / "search_parsed.json")
    result = search["results"][0] if search["results"] else {}
    text_bytes = (article_dir / "text.txt").read_bytes()
    write_json(
        article_dir / "identity.json",
        tagged(
            {
                "canonical": {
                    "pmcid": result.get("pmcid"),
                    "doi": result.get("doi"),
                    "pmid": result.get("pmid"),
                },
                "license": result.get("license"),
                "fulltext_xml_sha256": xml_sha,
                "text_sha256": sha256_hex(text_bytes),
                "stability_note": (
                    "identity = PMCID + DOI + PMID + content sha256 of "
                    "preserved bytes; Europe PMC exposes no article version "
                    "history (unsupported capability)."
                ),
            }
        ),
    )
    versions = [
        {
            "version_id": "published",
            "content_sha256": xml_sha,
            "evidence": [f"out/epmc/{pmcid}/fulltext.xml"],
        }
    ]
    write_json(article_dir / "ledger.json", tagged(_ledger_from_versions(versions)))
    norm = _load_json(article_dir / "normalized.json")
    print(f"  epmc version: published units={norm['units']}")


async def _main() -> int:
    OUT.mkdir(parents=True, exist_ok=True)
    statuses: list[str] = []
    calls: dict[str, int] = {}

    print("arxiv (1810.04805, multi-version v1+v2):")
    arxiv = ArxivAdapter(out_dir=str(OUT), budget_max_calls=5, cache=True)
    arxiv_metrics, arxiv_calls = await run_source(
        arxiv,
        source_id="arxiv",
        artifact_ids=(None, "arxiv:1810.04805v2:pdf"),
        labels=("v1", "v2"),
    )
    calls["arxiv"] = arxiv_calls
    statuses.extend(m.status for m in arxiv_metrics)

    print("medrxiv (10.1101/19004721, versions v1+v2):")
    medrxiv = MedrxivAdapter(out_dir=str(OUT), budget_max_calls=5, cache=True)
    medrxiv_metrics, medrxiv_calls = await run_source(
        medrxiv,
        source_id="medrxiv",
        artifact_ids=(
            "medrxiv:10.1101/19004721:v1:jats",
            "medrxiv:10.1101/19004721:v2:jats",
        ),
        labels=("v1", "v2"),
    )
    calls["medrxiv"] = medrxiv_calls
    statuses.extend(m.status for m in medrxiv_metrics)

    print("epmc (PMC5751017):")
    epmc = EpmcAdapter(out_dir=str(OUT), budget_max_calls=3, cache=True)
    epmc_metrics, epmc_calls = await run_source(
        epmc, source_id="epmc", artifact_ids=("pmc:PMC5751017:jats",), labels=("published",)
    )
    calls["epmc"] = epmc_calls
    statuses.extend(m.status for m in epmc_metrics)

    # version ledger + deltas + identity (offline post-processing)
    _postprocess_arxiv(arxiv, arxiv_metrics)
    _postprocess_medrxiv(medrxiv, medrxiv_metrics)
    _postprocess_epmc(epmc, epmc_metrics)

    total_calls = sum(calls.values())
    print(f"network calls: {calls} total={total_calls} (cap {TOTAL_CALL_CAP})")

    # schema-v2 contracts via source_contract (fail-closed validation)
    evidence = {
        "arxiv": {"versions": _load_json(OUT / "arxiv" / "1810.04805" / "identity.json")["versions"]},
        "medrxiv": {"versions": _load_json(OUT / "medrxiv" / "10.1101_19004721" / "identity.json")["versions"]},
        "epmc": {"versions": _load_json(OUT / "epmc" / "pmc5751017" / "ledger.json")["versions"]},
    }
    documents = build_contract_documents(evidence)
    contracts_dir = OUT / "contracts"
    for source_id, document in documents.items():
        path = contracts_dir / f"{source_id}.contract.json"
        write_json(path, document)
        contract = load_contract_file(path)  # schema v2 + strict vocabulary
        contract.require_capability("content_hash", adapter=source_id)
        for phase in ("discovery", "fetch", "normalize"):
            contract.require_phase(phase)
        print(
            f"  contract {path}: valid; supported={sorted(contract.supported_capabilities)}"
        )
    write_contract_json(CANONICAL_AGGREGATE_CONTRACT, evidence)
    print(f"aggregate contract.json written to {CANONICAL_AGGREGATE_CONTRACT} "
          "(per-source schema-v2 documents)")

    run_summary = tagged(
        {
            "sources": {
                source_id: {
                    "statuses": [
                        m.status for m in (arxiv_metrics if source_id == "arxiv"
                                          else medrxiv_metrics if source_id == "medrxiv"
                                          else epmc_metrics)
                    ],
                    "network_calls": calls[source_id],
                }
                for source_id in ("arxiv", "medrxiv", "epmc")
            },
            "total_network_calls": total_calls,
            "cap": TOTAL_CALL_CAP,
        }
    )
    write_json(OUT / "e2e_summary.json", run_summary)

    if any(status == "blocked" for status in statuses):
        print("E2E: BLOCKED (typed blocker, exit 2)")
        return 2
    if any(status != "ok" for status in statuses):
        print("E2E: ERROR (exit 1)")
        return 1
    print("E2E: ok")
    return 0


def main() -> int:
    return asyncio.run(_main())


if __name__ == "__main__":
    raise SystemExit(main())
