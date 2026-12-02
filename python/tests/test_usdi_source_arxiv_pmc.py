"""Offline deterministic tests for the arXiv/medRxiv/Europe PMC USDI adapters.

Ported with attribution from the verified USDI arXiv/medRxiv/Europe PMC track
(read-only source, branch ``exp-src/arxiv-pmc``):

    expansive_discovery/workstreams/arxiv_pmc/tests/
        test_parsers.py  test_arxiv_abs.py  test_normalizer.py  test_contract.py

Fixtures are committed samples of the real response formats (arXiv Atom/RSS,
medRxiv details, Europe PMC search, JATS XML, arXiv abs page) plus one real
arXiv PDF — copied from the track's ``tests/fixtures/`` and ``out/``.  No
network, no randomness, no skips.  The three harness runs at the end drive
``run_e2e`` fully offline through pre-seeded disk-cache artifacts.
"""

from __future__ import annotations

import json
from dataclasses import replace
from pathlib import Path

import pytest

from swe.usdi.adapter import (
    DiscoveryResult,
    FetchedArtifact,
    NormalizedDocument,
    SourceAdapter,
    SourceBlockedError,
)
from swe.usdi.run_usdi_e2e import get_adapter, run_e2e
from swe.usdi.source_contract import (
    SourceBlocker,
    SourceContractValidationError,
    UnsupportedPhaseError,
    load_contract_text,
)
from swe.usdi.source_subscription import evaluate_subscription, subscription_from_contract
from swe.usdi.source_matrix import VersionConflictError, VersionLedger
from swe.usdi.span_projection import SpanRef, verify_document, verify_unit_coverage
from swe.graph_boundary import UnsupportedCapabilityError

from swe.usdi.sources import arxiv_pmc  # noqa: F401  (adapter registration)
from swe.usdi.sources.arxiv_pmc_common import (
    Budget,
    fetch_polite,
    sha256_hex,
    content_id,
)
from swe.usdi.sources.arxiv_pmc_parsers import (
    ArxivEntry,
    extract_doi,
    feedparser_available,
    jats_ids,
    jats_license,
    parse_arxiv_id,
    parse_arxiv_rss,
    parse_arxiv_rss_feedparser,
    parse_arxiv_rss_stdlib,
    parse_atom,
    parse_atom_feedparser,
    parse_atom_stdlib,
    parse_epmc_search,
    parse_medrxiv_details,
    parse_medrxiv_pubs,
)
from swe.usdi.sources.arxiv_pmc_normalize import (
    blocks_to_units,
    jats_blocks,
    pdf_extract_text,
    segment_text,
    verify_exact,
)
from swe.usdi.sources.arxiv_pmc_arxiv import ArxivAdapter, parse_version_history
from swe.usdi.sources.arxiv_pmc_medrxiv import MedrxivAdapter
from swe.usdi.sources.arxiv_pmc_epmc import EpmcAdapter
from swe.usdi.sources.arxiv_pmc import build_contract_documents

FIXTURES = Path(__file__).resolve().parent / "fixtures"
REPO_ROOT = Path(__file__).resolve().parents[2]

TEXT_A = """BERT: Pre-training of Deep Bidirectional Transformers

Abstract

We introduce a new language representation model called BERT.

1 Introduction

Language model pre-training has been shown to be effective.

BERT alleviates the previously mentioned unidirectionality constraint.

2 Related Work

There is a long history of pre-training general language representations.

References

Devlin et al. 2019. BERT. NAACL.
"""

TEXT_B = TEXT_A.replace(
    "BERT alleviates the previously mentioned unidirectionality constraint.",
    "BERT relaxes the unidirectionality constraint using a masked LM objective.",
)


# ---------------------------------------------------------------------------
# arXiv id / DOI


class TestArxivId:
    def test_id_with_version(self):
        assert parse_arxiv_id("1810.04805v2") == ("1810.04805", "v2")

    def test_id_without_version(self):
        assert parse_arxiv_id("1810.04805") == ("1810.04805", None)

    def test_old_style_id(self):
        assert parse_arxiv_id("hep-th/9901001v3") == ("hep-th/9901001", "v3")

    def test_invalid_id_raises(self):
        with pytest.raises(ValueError):
            parse_arxiv_id("not-an-id")

    def test_doi_extraction_trims_punctuation(self):
        assert extract_doi("see https://doi.org/10.1000/xyz.123,") == "10.1000/xyz.123"


# ---------------------------------------------------------------------------
# arXiv Atom


class TestAtomParsers:
    def setup_method(self):
        self.entries = parse_atom((FIXTURES / "atom_sample.xml").read_bytes())

    def test_single_entry_parsed(self):
        assert len(self.entries) == 1

    def test_identity_fields(self):
        e = self.entries[0]
        assert e.arxiv_id == "1810.04805"
        assert e.version == "v2"
        assert e.doi == "10.18653/v1/N19-1423"

    def test_links_and_license(self):
        e = self.entries[0]
        assert e.abs_url == "http://arxiv.org/abs/1810.04805v2"
        assert e.pdf_url == "http://arxiv.org/pdf/1810.04805v2"
        assert "nonexclusive-distrib" in (e.license or "")

    def test_authors_and_categories(self):
        e = self.entries[0]
        assert len(e.authors) == 2
        assert "cs.CL" in e.categories


class TestRssParsers:
    def test_rss_item_parsed(self):
        items = parse_arxiv_rss((FIXTURES / "rss_sample.xml").read_bytes())
        assert len(items) == 1
        assert items[0].arxiv_id == "2501.12345"
        assert items[0].version == "v1"


class TestFeedparserBackend:
    """feedparser is the primary backend (workspace-vendored); the stdlib
    ElementTree parsers are the tested fallback."""

    def test_vendor_feedparser_is_available(self):
        assert feedparser_available(), "_vendor/feedparser must be present"

    def test_atom_uses_feedparser_when_available(self):
        backend: dict = {}
        entries = parse_atom((FIXTURES / "atom_sample.xml").read_bytes(), backend_out=backend)
        assert backend.get("backend") == "feedparser"
        assert len(entries) == 1
        assert entries[0].doi == "10.18653/v1/N19-1423"
        assert "nonexclusive-distrib" in (entries[0].license or "")

    def test_rss_uses_feedparser_when_available(self):
        backend: dict = {}
        items = parse_arxiv_rss((FIXTURES / "rss_sample.xml").read_bytes(), backend_out=backend)
        assert backend.get("backend") == "feedparser"
        assert len(items) == 1

    def test_stdlib_fallback_matches_feedparser(self):
        xml = (FIXTURES / "atom_sample.xml").read_bytes()
        std = parse_atom_stdlib(xml)
        assert len(std) == 1
        if feedparser_available():
            fp = parse_atom_feedparser(xml)
            assert fp[0].public() == std[0].public()
        rss = (FIXTURES / "rss_sample.xml").read_bytes()
        std_rss = parse_arxiv_rss_stdlib(rss)
        assert len(std_rss) == 1
        if feedparser_available():
            fp_rss = parse_arxiv_rss_feedparser(rss)
            assert fp_rss[0].public() == std_rss[0].public()

    def test_malformed_atom_is_salvaged_with_bozo_flag(self):
        xml = (FIXTURES / "atom_sample.xml").read_bytes()
        malformed = xml[:-14]  # cut the closing tags -> malformed XML
        backend: dict = {}
        entries = parse_atom(malformed, backend_out=backend)
        assert backend.get("backend") == "feedparser"
        assert backend.get("bozo"), "truncated feed must be flagged bozo"
        assert entries, "feedparser should salvage the single entry"
        assert entries[0].arxiv_id == "1810.04805"

    def test_strict_stdlib_parser_rejects_malformed(self):
        import xml.etree.ElementTree as ET

        xml = (FIXTURES / "atom_sample.xml").read_bytes()
        with pytest.raises(ET.ParseError):
            parse_atom_stdlib(xml[:-14])


# ---------------------------------------------------------------------------
# medRxiv / Europe PMC / JATS parsers


class TestMedrxivParsers:
    def setup_method(self):
        self.versions = parse_medrxiv_details((FIXTURES / "medrxiv_details.json").read_bytes())

    def test_all_versions_parsed(self):
        assert len(self.versions) == 2
        assert sorted(v.version for v in self.versions) == ["1", "2"]

    def test_identity_and_license(self):
        v = self.versions[0]
        assert v.doi == "10.1101/2023.05.01.23289370"
        assert v.license == "cc_by_nc_nd"
        assert v.jatsxml.startswith("https://www.medrxiv.org/")
        assert v.abstract.startswith("Abstract of version")

    def test_published_doi_present_on_latest(self):
        published = [v.published for v in self.versions if v.published]
        assert published == ["10.1000/journal.example.1234"]

    def test_pubs_parser_rejects_junk(self):
        with pytest.raises(ValueError):
            parse_medrxiv_pubs(b'{"nope": 1}')


class TestEpmcParsers:
    def setup_method(self):
        self.results = parse_epmc_search((FIXTURES / "epmc_search.json").read_bytes())

    def test_single_result(self):
        assert len(self.results) == 1

    def test_identity_and_license(self):
        r = self.results[0]
        assert r.pmcid == "PMC5751017"
        assert r.pmid == "28792448"
        assert r.doi == "10.3390/ijerph14090941"
        assert r.license == "CC BY"
        assert r.is_open_access == "Y"
        assert r.in_pmc == "Y"

    def test_single_hit_as_object_is_normalized(self):
        payload = json.loads((FIXTURES / "epmc_search.json").read_text())
        payload["resultList"]["result"] = payload["resultList"]["result"][0]
        results = parse_epmc_search(json.dumps(payload).encode())
        assert len(results) == 1
        assert results[0].pmcid == "PMC5751017"


class TestJatsParsers:
    def setup_method(self):
        self.xml = (FIXTURES / "jats_sample.xml").read_bytes()

    def test_license_element(self):
        assert "Creative Commons Attribution (CC BY)" in (jats_license(self.xml) or "")

    def test_article_ids(self):
        ids = jats_ids(self.xml)
        assert ids["pmc"] == "5751017"
        assert ids["pmid"] == "28792448"
        assert ids["doi"] == "10.3390/ijerph14090941"


# ---------------------------------------------------------------------------
# arXiv abs-page version history


class TestAbsHistory:
    def setup_method(self):
        self.html = (FIXTURES / "abs_history_sample.html").read_text(encoding="utf-8")

    def test_all_versions_parsed_including_unlinked_latest(self):
        versions = parse_version_history(self.html)
        assert [v["version"] for v in versions] == ["v1", "v2"]

    def test_submitted_dates(self):
        versions = parse_version_history(self.html)
        assert versions[0]["submitted"] == "Thu, 11 Oct 2018 00:50:01 UTC"
        assert versions[1]["submitted"] == "Fri, 24 May 2019 20:37:26 UTC"

    def test_missing_section_raises_typed_blocker(self):
        with pytest.raises(SourceBlockedError) as ctx:
            parse_version_history("<html><body>no history here</body></html>")
        assert ctx.value.blocker.code.endswith("/parse_failure")
        assert ctx.value.blocker.fabricated is False

    def test_no_version_markers_raises_typed_blocker(self):
        with pytest.raises(SourceBlockedError) as ctx:
            parse_version_history(
                '<div class="submission-history"><h2>Submission history</h2>'
                "nothing</div>"
            )
        assert ctx.value.blocker.code.endswith("/parse_failure")

    def test_duplicate_markers_are_deduplicated(self):
        html = (
            '<div class="submission-history">'
            '<a href="/abs/1v1">[v1]</a> Thu, 01 Jan 2020 00:00:00 UTC (1 KB)<br/>'
            "<strong>[v1]</strong></div>"
        )
        versions = parse_version_history(html)
        assert len(versions) == 1


# ---------------------------------------------------------------------------
# Normalization: segmentation tiles, exact rule, version awareness


class TestSegmentTile:
    def test_units_tile_full_text_without_gaps(self):
        segments = segment_text(TEXT_A)
        assert segments
        cursor = 0
        for segment in segments:
            assert segment.start == cursor, "units must be consecutive"
            assert segment.quote == TEXT_A[segment.start : segment.end]
            cursor = segment.end
        assert cursor == len(TEXT_A), "units must cover the whole text"

    def test_unit_text_hash_is_sha256_of_quote(self):
        for segment in segment_text(TEXT_A):
            assert segment.text_hash == sha256_hex(segment.quote)

    def test_locators_are_chars_a_b_exclusive(self):
        for segment in segment_text(TEXT_A):
            assert segment.as_span().locator == f"chars:{segment.start}-{segment.end}"

    def test_heading_paths_from_naive_heading_lines(self):
        segments = segment_text(TEXT_A, max_chars=100)
        intro = [s for s in segments if "unidirectionality" in s.quote]
        assert intro
        # naive detector: "1 Introduction" heading precedes its body text
        assert "1 Introduction" in intro[0].heading_path

    def test_segmentation_is_deterministic_across_runs(self):
        first = segment_text(TEXT_A)
        second = segment_text(TEXT_A)
        assert [
            (s.start, s.end, s.text_hash) for s in first
        ] == [(s.start, s.end, s.text_hash) for s in second]

    def test_empty_text_yields_no_segments(self):
        assert segment_text("") == []

    def test_long_paragraph_stays_whole(self):
        para = "x" * 9000  # longer than max_chars
        segments = segment_text(para, max_chars=8000)
        assert len(segments) == 1
        assert segments[0].quote == para


class TestExactRule:
    def _span(self, text: str) -> SpanRef:
        return SpanRef(0, len(text), sha256_hex(text), quote=text)

    def test_verify_exact_passes_for_correct_tiles(self):
        full = self._span(TEXT_A)
        segments = segment_text(TEXT_A)
        verify_exact(text=TEXT_A, full_span=full, segments=segments)

    def test_gap_between_units_is_detected(self):
        full = self._span(TEXT_A)
        segments = segment_text(TEXT_A, max_chars=100)
        assert len(segments) >= 3
        gapped = [s for s in segments if s.ordinal != 1]
        with pytest.raises(Exception):
            verify_exact(text=TEXT_A, full_span=full, segments=gapped)

    def test_tampered_quote_is_detected(self):
        full = self._span(TEXT_A)
        segments = segment_text(TEXT_A)
        tampered = [
            replace(segments[0], quote=segments[0].quote + " ", end=segments[0].end + 1)
        ] + list(segments[1:])
        with pytest.raises(Exception):
            verify_exact(text=TEXT_A, full_span=full, segments=tampered)

    def test_rule1_sha_mismatch_is_detected(self):
        full = self._span(TEXT_A)
        segments = segment_text(TEXT_A)
        with pytest.raises(Exception):
            verify_exact(
                text=TEXT_A,
                full_span=full,
                segments=segments,
                artifact_bytes=b"other bytes",
                artifact_sha256=sha256_hex(TEXT_A),
            )

    def test_engine_verifier_geometry_rules_4_5(self):
        full = self._span(TEXT_A)
        segments = segment_text(TEXT_A)
        coverage = verify_unit_coverage(full, [s.as_span() for s in segments])
        assert coverage.units_inside_span
        assert coverage.cover_span_without_gap
        report = verify_document(document=TEXT_A, spans=[full] + [s.as_span() for s in segments])
        assert report.all_verified
        assert report.verification_claim == "UNVERIFIED"


class TestVersionAwareness:
    def test_versions_produce_different_unit_hashes(self):
        h1 = {s.text_hash for s in segment_text(TEXT_A)}
        h2 = {s.text_hash for s in segment_text(TEXT_B)}
        assert h1 != h2, "changed text must change unit content hashes"

    def test_identity_is_content_addressed(self):
        a = content_id("unit", "d", "v1", "0", "10", "same text")
        b = content_id("unit", "d", "v1", "0", "10", "same text")
        c = content_id("unit", "d", "v1", "0", "10", "other text")
        assert a == b
        assert a != c


# ---------------------------------------------------------------------------
# JATS normalization (medRxiv / Europe PMC)


class TestJatsNormalize:
    def setup_method(self):
        self.xml = (FIXTURES / "jats_sample.xml").read_bytes()

    def test_jats_blocks_structural_heading_paths(self):
        blocks = jats_blocks(self.xml)
        kinds = {b.kind for b in blocks}
        assert "heading" in kinds
        assert "text" in kinds
        nested = [b for b in blocks if b.kind == "text" and "three continents" in b.text]
        assert len(nested) == 1
        assert nested[0].path == (
            "An Evidence-Based Review of Impacts, Strategies and Tools to "
            "Mitigate Urban Heat Islands",
            "1. Introduction",
            "1.1. Scope of the Review",
        )

    def test_jats_references_block_present(self):
        blocks = jats_blocks(self.xml)
        refs = [b for b in blocks if b.kind == "text" and "sample reference" in b.text]
        assert refs

    def test_blocks_to_units_tile_and_verify_exactly(self):
        blocks = jats_blocks(self.xml)
        text, segments = blocks_to_units(blocks)
        assert text
        full = SpanRef(0, len(text), sha256_hex(text), quote=text)
        verify_exact(text=text, full_span=full, segments=segments)

    def test_multi_chunk_blocks_tile_without_gaps(self):
        """Regression: many small chunks must tile the text including the
        blank-line separators between blocks (no gaps)."""
        blocks = jats_blocks(self.xml)
        text, segments = blocks_to_units(blocks, max_chars=120)
        assert len(segments) >= 3, "small max_chars must force chunks"
        cursor = 0
        for segment in segments:
            assert segment.start == cursor, f"gap at {cursor}..{segment.start}"
            assert segment.quote == text[segment.start : segment.end]
            cursor = segment.end
        assert cursor == len(text), "trailing gap"


class TestPdfExtraction:
    def test_garbage_bytes_raise_value_error(self):
        with pytest.raises(ValueError):
            pdf_extract_text(b"this is not a pdf at all")

    def test_real_arxiv_pdf_extracts_nonempty_text(self):
        data = (FIXTURES / "arxiv_pdf_v1.bin").read_bytes()
        text = pdf_extract_text(data)
        assert len(text) > 1000
        assert "BERT" in text


# ---------------------------------------------------------------------------
# Adapters: protocol, typed blockers, offline normalize


class TestAdapterProtocol:
    def test_all_three_adapters_satisfy_the_seam(self):
        for adapter in (ArxivAdapter(), MedrxivAdapter(), EpmcAdapter()):
            assert isinstance(adapter, SourceAdapter)

    def test_static_registry_wiring(self):
        assert get_adapter("arxiv") is ArxivAdapter
        assert get_adapter("medrxiv") is MedrxivAdapter
        assert get_adapter("epmc") is EpmcAdapter

    def test_capabilities_are_declared_per_source(self):
        arxiv = ArxivAdapter().capabilities()
        assert {"discovery", "fetch", "normalize", "versions", "pdf"} <= arxiv
        assert "xml_fulltext" not in arxiv
        assert "source_archive" not in arxiv
        medrxiv = MedrxivAdapter().capabilities()
        assert {"discovery", "fetch", "normalize", "versions", "xml_fulltext"} <= medrxiv
        assert "search_discovery" not in medrxiv
        assert "pdf" not in medrxiv
        epmc = EpmcAdapter().capabilities()
        assert {"discovery", "fetch", "normalize", "search_discovery"} <= epmc
        assert "versions" not in epmc

    def test_arxiv_artifact_id_round_trip(self):
        from swe.usdi.sources.arxiv_pmc_arxiv import parse_artifact_id as arxiv_parse

        assert arxiv_parse("arxiv:1810.04805v2:pdf") == ("1810.04805", "v2")
        with pytest.raises(ValueError):
            arxiv_parse("arxiv:1810.04805:pdf")  # no version

    def test_medrxiv_artifact_id_round_trip(self):
        from swe.usdi.sources.arxiv_pmc_medrxiv import parse_artifact_id as medrxiv_parse

        assert medrxiv_parse("medrxiv:10.1101/19004721:v2:jats") == (
            "10.1101/19004721",
            "2",
        )


class TestTypedBlockers:
    def test_blocker_carries_numeric_http_status_and_never_fabricates(self):
        from swe.usdi.sources.arxiv_pmc_arxiv import _blocker

        blocker: SourceBlocker = _blocker(
            "http_status", "fetch", url="https://arxiv.org/pdf/x", detail="HTTP 403",
            http_status=403,
        )
        error = SourceBlockedError(blocker)
        assert error.blocker.http_status == 403
        assert error.blocker.fabricated is False
        assert error.blocker.code == "usdi.arxiv_pmc.blocker/v1/http_status"
        assert "fetch" in str(error)

    def test_budget_exhaustion_is_a_typed_blocker(self):
        budget = Budget(max_calls=0, source="arxiv")
        with pytest.raises(SourceBlockedError) as ctx:
            fetch_polite("https://export.arxiv.org/api/query", budget=budget, stage="discovery", delay_s=0.0)
        assert ctx.value.blocker.code.endswith("/budget_exceeded")
        assert ctx.value.blocker.fabricated is False

    def test_unreachable_host_is_a_typed_network_blocker(self):
        budget = Budget(max_calls=1, source="epmc")
        with pytest.raises(SourceBlockedError) as ctx:
            fetch_polite(
                "http://127.0.0.1:1/nope", budget=budget, stage="fetch",
                delay_s=0.0, retries=0, timeout_s=1.0,
            )
        assert ctx.value.blocker.code.endswith("/network_timeout")
        assert len(ctx.value.blocker.attempts) == 1

    def test_budget_counts_attempts(self):
        budget = Budget(max_calls=3, source="arxiv")
        budget.take()
        budget.take()
        assert budget.used == 2


class TestOfflineNormalize:
    """normalize() is pure over fetched bytes: exercises each adapter without
    any network call."""

    def test_arxiv_normalize_from_fixture_pdf(self, tmp_path: Path):
        adapter = ArxivAdapter(arxiv_id="1810.04805", out_dir=tmp_path, cache=False)
        pdf = (FIXTURES / "arxiv_pdf_v1.bin").read_bytes()
        fetched = FetchedArtifact("arxiv:1810.04805v1:pdf", pdf, media_type="application/pdf")

        import asyncio

        normalized = asyncio.run(adapter.normalize(fetched))
        assert isinstance(normalized, NormalizedDocument)
        assert len(normalized.document) > 1000
        assert normalized.content_sha256 == fetched.content_sha256
        assert normalized.spans[0].span.locator == f"chars:0-{len(normalized.document)}"
        assert "pdf_text" in " ".join(normalized.unsupported)
        # every span re-slices exactly (rules 2-3) and units tile the doc
        full = normalized.spans[0].span
        units = [item.span for item in normalized.spans[1:]]
        assert verify_document(document=normalized.document, spans=normalized.spans).all_verified
        assert verify_unit_coverage(full, units).cover_span_without_gap

    def test_medrxiv_normalize_from_fixture_jats(self, tmp_path: Path):
        adapter = MedrxivAdapter(
            doi="10.1101/2023.05.01.23289370", out_dir=tmp_path, cache=False
        )
        xml = (FIXTURES / "jats_sample.xml").read_bytes()
        fetched = FetchedArtifact(
            "medrxiv:10.1101/2023.05.01.23289370:v1:jats",
            xml,
            media_type="application/jats+xml",
        )

        import asyncio

        normalized = asyncio.run(adapter.normalize(fetched))
        assert len(normalized.document) > 500
        assert "search_discovery" in " ".join(normalized.unsupported)
        assert verify_document(document=normalized.document, spans=normalized.spans).all_verified

    def test_epmc_normalize_from_fixture_jats(self, tmp_path: Path):
        adapter = EpmcAdapter(out_dir=tmp_path, cache=False)
        xml = (FIXTURES / "jats_sample.xml").read_bytes()
        fetched = FetchedArtifact("pmc:PMC5751017:jats", xml, media_type="application/jats+xml")

        import asyncio

        normalized = asyncio.run(adapter.normalize(fetched))
        assert "versions" in " ".join(normalized.unsupported)
        assert verify_document(document=normalized.document, spans=normalized.spans).all_verified

    def test_medrxiv_html_normalize_is_a_typed_unsupported_blocker(self, tmp_path: Path):
        adapter = MedrxivAdapter(out_dir=tmp_path, cache=False)
        fetched = FetchedArtifact(
            "medrxiv:10.1101/19004721:v1:html",
            b"<html></html>",
            media_type="text/html",
        )

        import asyncio

        with pytest.raises(SourceBlockedError) as ctx:
            asyncio.run(adapter.normalize(fetched))
        assert ctx.value.blocker.code.endswith("/unsupported")
        assert ctx.value.blocker.stage == "normalize"


# ---------------------------------------------------------------------------
# Full offline harness runs (discover -> fetch -> normalize -> metrics)
# through pre-seeded disk-cache artifacts; zero network calls.


def _seed(path: Path, content: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(content)


def _seed_discovery_atom(root: Path) -> None:
    _seed(root / "arxiv" / "discovery_atom.xml", (FIXTURES / "atom_sample.xml").read_bytes())


def _seed_abs(root: Path) -> None:
    _seed(
        root / "arxiv" / "1810.04805" / "abs.html",
        (FIXTURES / "abs_history_sample.html").read_bytes(),
    )


def _seed_pdf(root: Path, version: str) -> None:
    _seed(
        root / "arxiv" / "1810.04805" / version / f"pdf_{version}.bin",
        (FIXTURES / "arxiv_pdf_v1.bin").read_bytes(),
    )


async def test_offline_harness_run_arxiv(tmp_path: Path) -> None:
    _seed_discovery_atom(tmp_path)
    _seed_abs(tmp_path)
    _seed_pdf(tmp_path, "v1")
    adapter = ArxivAdapter(arxiv_id="1810.04805", out_dir=tmp_path, cache=True)
    metrics = await run_e2e(adapter, out_dir=tmp_path)
    assert metrics.status == "ok"
    assert metrics.spans_verified == metrics.spans_total > 1
    assert metrics.projected_envelopes == metrics.spans_total
    assert metrics.verification["artifact_hash_matches_bytes"] is True
    assert metrics.verification["verification_claim"] == "UNVERIFIED"
    assert adapter.network_calls == 0, "seeded cache must skip the network entirely"
    data = json.loads((tmp_path / "arxiv.metrics.json").read_text(encoding="utf-8"))
    assert data["status"] == "ok"
    assert data["phases"]["discovery"]["artifacts"] == 2  # v1 + v2 in the abs fixture
    assert data["phases"]["discovery"]["unsupported"]


async def test_offline_harness_run_arxiv_second_version(tmp_path: Path) -> None:
    _seed_discovery_atom(tmp_path)
    _seed_abs(tmp_path)
    _seed_pdf(tmp_path, "v1")
    _seed_pdf(tmp_path, "v2")
    adapter = ArxivAdapter(arxiv_id="1810.04805", out_dir=tmp_path, cache=True)
    metrics = await run_e2e(adapter, artifact_id="arxiv:1810.04805v2:pdf", out_dir=tmp_path)
    assert metrics.status == "ok"
    assert metrics.artifact_id == "arxiv:1810.04805v2:pdf"
    assert adapter.network_calls == 0


async def test_offline_harness_run_medrxiv(tmp_path: Path) -> None:
    pubs = {
        "messages": [{"status": "ok"}],
        "collection": [
            {
                "preprint_doi": "10.1101/2023.05.01.23289370",
                "preprint_title": "An Example medRxiv Preprint",
                "preprint_date": "2023-05-02",
            }
        ],
    }
    _seed(tmp_path / "medrxiv" / "pubs.json", json.dumps(pubs).encode())
    _seed(
        tmp_path / "medrxiv" / "10.1101_2023.05.01.23289370" / "details.json",
        (FIXTURES / "medrxiv_details.json").read_bytes(),
    )
    jats = (FIXTURES / "jats_sample.xml").read_bytes()
    # both collection versions: the harness fetches the first artifact (v2)
    _seed(
        tmp_path / "medrxiv" / "10.1101_2023.05.01.23289370" / "v1" / "fulltext_v1.xml",
        jats,
    )
    _seed(
        tmp_path / "medrxiv" / "10.1101_2023.05.01.23289370" / "v2" / "fulltext_v2.xml",
        jats,
    )
    adapter = MedrxivAdapter(
        doi="10.1101/2023.05.01.23289370", out_dir=tmp_path, cache=True
    )
    metrics = await run_e2e(adapter, out_dir=tmp_path)
    assert metrics.status == "ok"
    assert metrics.spans_verified == metrics.spans_total > 1
    assert adapter.network_calls == 0
    data = json.loads((tmp_path / "medrxiv.metrics.json").read_text(encoding="utf-8"))
    assert data["phases"]["discovery"]["artifacts"] == 2  # v1 + v2 collection


async def test_offline_harness_run_epmc(tmp_path: Path) -> None:
    _seed(
        tmp_path / "epmc" / "pmc5751017" / "search.json",
        (FIXTURES / "epmc_search.json").read_bytes(),
    )
    _seed(
        tmp_path / "epmc" / "pmc5751017" / "fulltext.xml",
        (FIXTURES / "jats_sample.xml").read_bytes(),
    )
    adapter = EpmcAdapter(out_dir=tmp_path, cache=True)
    metrics = await run_e2e(adapter, out_dir=tmp_path)
    assert metrics.status == "ok"
    assert metrics.spans_verified == metrics.spans_total > 1
    assert adapter.network_calls == 0
    data = json.loads((tmp_path / "epmc.metrics.json").read_text(encoding="utf-8"))
    assert data["phases"]["discovery"]["artifacts"] == 1
    assert any("versions" in item for item in data["phases"]["discovery"]["unsupported"])


async def test_offline_harness_records_typed_blocker_exit_2(tmp_path: Path) -> None:
    """A missing discovery artifact yields a typed blocker, never fabrication."""
    adapter = ArxivAdapter(arxiv_id="9999.99999", out_dir=tmp_path, cache=True)
    # no seeded discovery_atom.xml -> cache miss -> network; block it via a
    # zero budget so the refusal is a typed blocker instead of a call.
    adapter._budget = Budget(max_calls=0, source="arxiv")
    adapter._delay_s = 0.0
    metrics = await run_e2e(adapter, out_dir=tmp_path)
    assert metrics.status == "blocked"
    assert metrics.blockers[0]["code"].endswith("/budget_exceeded")
    assert metrics.blockers[0]["fabricated"] is False
    from swe.usdi.run_usdi_e2e import exit_code

    assert exit_code(metrics) == 2


# ---------------------------------------------------------------------------
# Contracts: schema-v2 documents via source_contract (fail-closed)


def _evidence_versions() -> dict[str, dict[str, list[dict]]]:
    return {
        "arxiv": {
            "versions": [
                {
                    "version_id": "v1",
                    "valid_from": "2018-10-11T00:50:01Z",
                    "content_sha256": "a" * 64,
                    "signals": ["feed_updated:Thu, 11 Oct 2018 00:50:01 UTC"],
                    "evidence": ["out/arxiv/1810.04805/v1/pdf_v1.bin"],
                },
                {
                    "version_id": "v2",
                    "valid_from": "2019-05-24T20:37:26Z",
                    "content_sha256": "b" * 64,
                    "signals": ["feed_updated:Fri, 24 May 2019 20:37:26 UTC"],
                    "evidence": ["out/arxiv/1810.04805/v2/pdf_v2.bin"],
                },
            ]
        },
        "medrxiv": {
            "versions": [
                {
                    "version_id": "v1",
                    "valid_from": "2019-09-23",
                    "content_sha256": "c" * 64,
                    "signals": ["feed_updated:2019-09-23"],
                    "evidence": ["out/medrxiv/10.1101_19004721/v1/fulltext_v1.xml"],
                }
            ]
        },
        "epmc": {
            "versions": [
                {
                    "version_id": "published",
                    "content_sha256": "d" * 64,
                    "evidence": ["out/epmc/pmc5751017/fulltext.xml"],
                }
            ]
        },
    }


class TestContractDocuments:
    def setup_method(self):
        self.documents = build_contract_documents(_evidence_versions())

    def test_every_source_document_validates_against_schema_v2(self):
        for source_id, document in self.documents.items():
            contract = load_contract_text(json.dumps(document))
            assert contract.contract_id == f"usdi.arxiv_pmc.{source_id}"
            assert contract.status == "experiment_discovery_only"

    def test_frozen_trust_labels_are_present(self):
        contract = load_contract_text(json.dumps(self.documents["arxiv"]))
        assert contract.trust.verification == "UNVERIFIED"
        assert contract.trust.trust == "untrusted_discovery"

    def test_arxiv_versions_capability_is_supported_with_evidence(self):
        contract = load_contract_text(json.dumps(self.documents["arxiv"]))
        capability = contract.require_capability("versions", adapter="arxiv")
        assert capability.is_supported
        assert len(contract.versions.source_versions) == 2

    def test_arxiv_xml_fulltext_is_unsupported_fail_closed(self):
        contract = load_contract_text(json.dumps(self.documents["arxiv"]))
        with pytest.raises(UnsupportedCapabilityError):
            contract.require_capability("xml_fulltext", adapter="arxiv")

    def test_epmc_versions_phase_and_capability_are_unsupported(self):
        contract = load_contract_text(json.dumps(self.documents["epmc"]))
        with pytest.raises(UnsupportedCapabilityError):
            contract.require_capability("versions", adapter="epmc")
        with pytest.raises(UnsupportedPhaseError):
            contract.require_phase("version")

    def test_medrxiv_versions_supported_search_unsupported(self):
        contract = load_contract_text(json.dumps(self.documents["medrxiv"]))
        assert contract.require_capability("versions", adapter="medrxiv").is_supported
        with pytest.raises(UnsupportedCapabilityError):
            contract.require_capability("search_discovery", adapter="medrxiv")

    def test_subscribe_is_explicitly_unsupported_with_reason(self):
        for source_id in ("arxiv", "medrxiv", "epmc"):
            contract = load_contract_text(json.dumps(self.documents[source_id]))
            with pytest.raises(UnsupportedPhaseError):
                contract.require_phase("subscribe")
            assert contract.subscribe.supported is False
            assert contract.subscribe.unsupported_reason

    def test_unknown_field_is_rejected_fail_closed(self):
        document = dict(self.documents["arxiv"])
        document["capabilities"][0]["made_up_field"] = "x"
        with pytest.raises(SourceContractValidationError) as ctx:
            load_contract_text(json.dumps(document))
        assert "unknown field" in str(ctx.value)

    def test_subscription_policy_projects_from_contract(self):
        contract = load_contract_text(json.dumps(self.documents["epmc"]))
        policy = subscription_from_contract(contract)
        decision = evaluate_subscription(
            policy=policy, observed_signals=(), content_sha256="e" * 64
        )
        assert decision.outcome == "unsupported"
        assert policy.etag_never_alone_as_version is True

    def test_committed_aggregate_contract_json_validates_per_source(self):
        path = REPO_ROOT / "python" / "swe" / "usdi" / "sources" / "arxiv_pmc" / "contract.json"
        assert path.is_file(), "contract.json must be committed at python/swe/usdi/sources/arxiv_pmc/"
        aggregate = json.loads(path.read_text(encoding="utf-8"))
        assert aggregate["status"] == "experiment_discovery_only"
        for source_id, document in aggregate["sources"].items():
            contract = load_contract_text(json.dumps(document))
            assert contract.contract_id == f"usdi.arxiv_pmc.{source_id}"
        assert aggregate["trace"]["branch"] == "exp-src/arxiv-pmc"


class TestVersionLedgerIntegration:
    def _version(self, version_id: str, sha: str):
        from swe.usdi.source_contract import SourceVersion

        return SourceVersion(version_id=version_id, content_sha256=sha)

    def test_append_only_ledger_holds_per_version_hashes(self):
        ledger = VersionLedger()
        ledger = ledger.append(self._version("v1", "a" * 64))
        ledger = ledger.append(self._version("v2", "b" * 64))
        assert len(ledger) == 2
        assert ledger.latest.version_id == "v2"

    def test_identical_reappend_is_idempotent(self):
        ledger = VersionLedger()
        ledger = ledger.append(self._version("v1", "a" * 64))
        ledger = ledger.append(self._version("v1", "a" * 64))
        assert len(ledger) == 1

    def test_duplicate_version_with_different_hash_raises(self):
        ledger = VersionLedger()
        ledger = ledger.append(self._version("v1", "a" * 64))
        with pytest.raises(VersionConflictError):
            ledger.append(self._version("v1", "b" * 64))
