"""USDI adapter protocol + e2e harness + engine-package boundary checks."""

from __future__ import annotations

import ast
import importlib
import json
from pathlib import Path

import pytest

from swe.graph_boundary import UnsupportedCapabilityError
from swe.usdi.adapter import (
    TRANSPORT_MISS_CODE,
    DiscoveryQuery,
    DiscoveryResult,
    FetchedArtifact,
    MappingByteTransport,
    NormalizedDocument,
    SourceAdapter,
    SourceAdapterError,
    SourceArtifactRef,
    SourceBlockedError,
    content_addressed_id,
)
from swe.usdi.run_usdi_e2e import (
    E2EMetrics,
    UnknownAdapterError,
    exit_code,
    get_adapter,
    main,
    register_adapter,
    run_e2e,
)
from swe.usdi.source_contract import SourceBlocker
from swe.usdi.span_projection import SpanRef, TimeRange, TimedSpan
from usdi_helpers import (
    ARTIFACT_BYTES,
    ARTIFACT_SHA256,
    DOCUMENT_TEXT,
    QUOTE_HELLO,
    QUOTE_HELLO_SHA256,
    QUOTE_SECOND,
    QUOTE_SECOND_SHA256,
)

USDI_DIR = Path(__file__).resolve().parents[1] / "swe" / "usdi"
FETCH_MODULE_ROOTS = frozenset(
    {"urllib", "http", "requests", "socket", "ssl", "httpx", "aiohttp", "curl"}
)
DOMAIN_NAMES = frozenset(
    {"svt", "youtube", "podcast", "arxiv", "medrxiv", "epmc", "tavily", "overgraph"}
)
PAID_API_ROOTS = frozenset({"openai", "anthropic", "stripe", "google", "azure"})


def _fake_spans():
    return (
        TimedSpan(SpanRef(0, 11, QUOTE_HELLO_SHA256, quote=QUOTE_HELLO), TimeRange(0, 5480)),
        TimedSpan(SpanRef(12, 29, QUOTE_SECOND_SHA256, quote=QUOTE_SECOND), TimeRange(5480, 10280)),
    )


class FakeAdapter:
    """Deterministic in-memory adapter; performs no I/O of any kind."""

    def __init__(
        self,
        *,
        source_id: str = "fake-source",
        capabilities: frozenset[str] = frozenset({"discovery", "fetch", "normalize"}),
        blocker: SourceBlocker | None = None,
        spans=None,
        artifacts: tuple[SourceArtifactRef, ...] | None = None,
        normalize_blocker: SourceBlocker | None = None,
    ) -> None:
        self._source_id = source_id
        self._capabilities = capabilities
        self._blocker = blocker
        self._spans = spans
        self._artifacts = artifacts
        self._normalize_blocker = normalize_blocker

    @property
    def source_id(self) -> str:
        return self._source_id

    def capabilities(self) -> frozenset[str]:
        return self._capabilities

    async def discover(self, query: DiscoveryQuery | None = None) -> DiscoveryResult:
        if self._blocker is not None and self._blocker.stage == "discovery":
            raise SourceBlockedError(self._blocker)
        if self._artifacts is not None:
            return DiscoveryResult(artifacts=self._artifacts)
        return DiscoveryResult(
            artifacts=(SourceArtifactRef("a1", media_type="text/plain"),),
            unsupported=("fulltext: not available",),
        )

    async def fetch(self, artifact_id: str) -> FetchedArtifact:
        if self._blocker is not None and self._blocker.stage == "fetch":
            raise SourceBlockedError(self._blocker)
        return FetchedArtifact(
            artifact_id,
            ARTIFACT_BYTES,
            media_type="text/plain",
            retrieved_at="2026-12-02T00:00:00Z",
        )

    async def normalize(self, fetched: FetchedArtifact) -> NormalizedDocument:
        if self._normalize_blocker is not None:
            raise SourceBlockedError(self._normalize_blocker)
        text = fetched.content.decode("utf-8")
        spans = tuple(self._spans) if self._spans is not None else _fake_spans()
        return NormalizedDocument(
            fetched.artifact_id,
            text,
            content_sha256=fetched.content_sha256,
            spans=spans,
        )


class IncompleteAdapter:
    """Lacks normalize: must fail the protocol check."""

    source_id = "incomplete"

    def capabilities(self) -> frozenset[str]:
        return frozenset({"discovery", "fetch"})


def test_source_adapter_protocol_conformance() -> None:
    assert isinstance(FakeAdapter(), SourceAdapter)
    assert not isinstance(IncompleteAdapter(), SourceAdapter)
    assert FakeAdapter().source_id == "fake-source"
    assert FakeAdapter().capabilities() == frozenset({"discovery", "fetch", "normalize"})


def test_fetched_artifact_content_hash_and_normalized_time_ranges() -> None:
    fetched = FetchedArtifact("a1", ARTIFACT_BYTES)
    assert fetched.content_sha256 == ARTIFACT_SHA256
    spans = _fake_spans()
    normalized = NormalizedDocument("a1", DOCUMENT_TEXT, content_sha256=ARTIFACT_SHA256, spans=spans)
    assert normalized.time_ranges()["chars:0-11"].start_ms == 0
    assert normalized.span_refs()[0].quote == QUOTE_HELLO


async def test_run_e2e_happy_path_writes_metrics(tmp_path: Path) -> None:
    report: E2EMetrics = await run_e2e(FakeAdapter(), out_dir=tmp_path)
    assert report.status == "ok"
    assert report.spans_total == 2
    assert report.spans_verified == 2
    assert report.projected_envelopes == 2
    assert report.verification["artifact_hash_matches_bytes"] is True
    assert report.verification["verification_claim"] == "UNVERIFIED"
    assert exit_code(report) == 0
    metrics_path = tmp_path / "fake-source.metrics.json"
    assert metrics_path.is_file()
    data = json.loads(metrics_path.read_text(encoding="utf-8"))
    assert data["format"] == "usdi.e2e_metrics/v1"
    assert data["status"] == "ok"
    assert data["spans_verified"] == 2
    assert data["phases"]["discovery"]["unsupported"] == ["fulltext: not available"]
    assert data["phases"]["discovery"]["metadata"] == {}


async def test_run_e2e_copies_discovery_metadata(tmp_path: Path) -> None:
    class MetaAdapter(FakeAdapter):
        async def discover(self, query: DiscoveryQuery | None = None) -> DiscoveryResult:
            result = await super().discover(query)
            return DiscoveryResult(
                artifacts=result.artifacts,
                unsupported=result.unsupported,
                truncated=True,
                metadata={"hit_count": 9, "next_cursor_mark": "ABC"},
            )

    report = await run_e2e(MetaAdapter(), out_dir=tmp_path)
    assert report.phases["discovery"]["metadata"]["next_cursor_mark"] == "ABC"
    assert report.phases["discovery"]["metadata"]["hit_count"] == 9
    data = json.loads((tmp_path / "fake-source.metrics.json").read_text(encoding="utf-8"))
    assert data["phases"]["discovery"]["metadata"]["next_cursor_mark"] == "ABC"


async def test_run_e2e_records_a_typed_blocker_with_exit_2(tmp_path: Path) -> None:
    blocker = SourceBlocker(code="demo.block/v1", stage="fetch", http_status=429, message="rate limited")
    report = await run_e2e(FakeAdapter(blocker=blocker), out_dir=tmp_path)
    assert report.status == "blocked"
    assert report.blockers[0]["code"] == "demo.block/v1"
    assert report.blockers[0]["http_status"] == 429
    assert report.blockers[0]["fabricated"] is False
    assert exit_code(report) == 2
    data = json.loads((tmp_path / "fake-source.metrics.json").read_text(encoding="utf-8"))
    assert data["status"] == "blocked"


async def test_run_e2e_unexpected_normalize_exception_is_status_error(
    tmp_path: Path,
) -> None:
    class BoomNormalize(FakeAdapter):
        async def normalize(self, fetched: FetchedArtifact) -> NormalizedDocument:
            raise RuntimeError("unexpected boom")

    report = await run_e2e(BoomNormalize(), out_dir=tmp_path)
    assert report.status == "error"
    assert "RuntimeError" in (report.error or "")
    assert exit_code(report) == 1


async def test_run_e2e_normalize_blocker_is_status_blocked(tmp_path: Path) -> None:
    blocker = SourceBlocker(code="demo.parse_failure/v1", stage="normalize", message="bad xml")
    report = await run_e2e(FakeAdapter(normalize_blocker=blocker), out_dir=tmp_path)
    assert report.status == "blocked"
    assert report.blockers[0]["code"] == "demo.parse_failure/v1"
    assert report.blockers[0]["stage"] == "normalize"
    assert exit_code(report) == 2


async def test_run_e2e_capability_gate_fails_closed_before_any_call() -> None:
    adapter = FakeAdapter(capabilities=frozenset({"discovery", "normalize"}))
    with pytest.raises(UnsupportedCapabilityError):
        await run_e2e(adapter)


async def test_run_e2e_verification_breach_becomes_error_status(tmp_path: Path) -> None:
    bad_spans = (
        TimedSpan(SpanRef(0, 11, QUOTE_HELLO_SHA256, quote="Hello Bergen"), TimeRange(0, 1)),
    )
    report = await run_e2e(FakeAdapter(spans=bad_spans), out_dir=tmp_path)
    assert report.status == "error"
    assert report.spans_verified == 0
    assert "§5" in (report.error or "")
    assert exit_code(report) == 1


async def test_run_e2e_without_artifacts_is_an_error(tmp_path: Path) -> None:
    report = await run_e2e(FakeAdapter(artifacts=()), out_dir=tmp_path)
    assert report.status == "error"
    assert "no artifact" in (report.error or "")
    assert exit_code(report) == 1


async def test_run_e2e_artifact_filter_selects_the_requested_artifact(tmp_path: Path) -> None:
    artifacts = (
        SourceArtifactRef("a1", media_type="text/plain"),
        SourceArtifactRef("a2", media_type="text/plain"),
    )
    report = await run_e2e(FakeAdapter(artifacts=artifacts), artifact_id="a2", out_dir=tmp_path)
    assert report.artifact_id == "a2"
    assert report.status == "ok"


def test_static_adapter_registry_and_cli_main(tmp_path: Path) -> None:
    register_adapter("fake", FakeAdapter)
    assert get_adapter("fake") is FakeAdapter
    with pytest.raises(UnknownAdapterError):
        get_adapter("nope")
    assert main(["--adapter", "nope"]) == 1
    assert main(["--adapter", "fake", "--out", str(tmp_path)]) == 0
    assert (tmp_path / "fake-source.metrics.json").is_file()


def test_cli_main_returns_2_on_blocked_adapter(tmp_path: Path) -> None:
    blocker = SourceBlocker(code="demo.block/v1", stage="fetch", http_status=403)
    register_adapter("fake-blocked", lambda: FakeAdapter(blocker=blocker))
    assert main(["--adapter", "fake-blocked", "--out", str(tmp_path)]) == 2


def _imported_roots(path: Path) -> set[str]:
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    roots: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            roots.update(alias.name.split(".")[0] for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            roots.add(node.module.split(".")[0])
    return roots


def _usdi_python_files() -> tuple[Path, ...]:
    return tuple(path for path in USDI_DIR.rglob("*.py") if path.is_file())


def test_usdi_package_contains_no_fetch_code() -> None:
    """Network code is owned by the host; the engine package must not fetch."""

    offenders = {
        path.name: sorted(roots.intersection(FETCH_MODULE_ROOTS))
        for path in _usdi_python_files()
        for roots in [_imported_roots(path)]
        if roots.intersection(FETCH_MODULE_ROOTS)
    }
    assert offenders == {}, f"fetch machinery in swe/usdi: {offenders}"


def test_usdi_package_is_source_neutral() -> None:
    """No source names and no domain unit types anywhere in swe/usdi."""

    for path in _usdi_python_files():
        text = path.read_text(encoding="utf-8")
        lowered = text.lower()
        found = sorted(name for name in DOMAIN_NAMES if name in lowered)
        assert not found, f"{path.name}: domain name(s) {found}"
        tree = ast.parse(text, filename=str(path))
        for node in ast.walk(tree):
            if isinstance(node, (ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)):
                assert node.name not in {"TextUnit", "MediaUnit"}, (
                    f"{path.name}: domain type {node.name} defined in the engine"
                )


def test_discovery_query_and_injected_transport_are_source_neutral() -> None:
    with pytest.raises(SourceAdapterError):
        DiscoveryQuery(limit=0)
    miss = MappingByteTransport({})
    with pytest.raises(SourceBlockedError) as ctx:
        miss.get("https://example.invalid/item", stage="fetch")
    assert ctx.value.blocker.code == TRANSPORT_MISS_CODE
    raw = b"<xml/>"
    text = "derived"
    fetched = FetchedArtifact("a1", raw)
    normalized = NormalizedDocument("a1", text, content_sha256=fetched.content_sha256)
    assert content_addressed_id(text).startswith("sha256:")
    assert normalized.document_sha256 != fetched.content_sha256
    assert content_addressed_id(normalized.document) == f"sha256:{normalized.document_sha256}"


def test_engine_modules_do_not_import_track_sources() -> None:
    for path in _usdi_python_files():
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom) and node.module:
                assert not node.module.startswith("swe.usdi.sources"), path.name
            if isinstance(node, ast.Import):
                for alias in node.names:
                    assert not alias.name.startswith("swe.usdi.sources"), path.name


def test_distributed_package_has_no_concrete_sources() -> None:
    from importlib.resources import files

    usdi = files("swe.usdi")
    assert not (usdi / "sources").is_dir()
    with pytest.raises(ModuleNotFoundError):
        importlib.import_module("swe.usdi.sources")


def test_usdi_package_makes_no_paid_calls() -> None:
    offenders = {
        path.name: sorted(roots.intersection(PAID_API_ROOTS))
        for path in _usdi_python_files()
        for roots in [_imported_roots(path)]
        if roots.intersection(PAID_API_ROOTS)
    }
    assert offenders == {}, f"paid API clients imported in swe/usdi: {offenders}"
