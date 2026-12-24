"""SVT Play VTT adapter: deterministic offline tests.

Fixture VTT/JSON are byte-identical copies from the verified experiment
track's preserved artifacts (``worktrees/svt-play-vtt/.../out/``, branch
``exp-src/svt-play-vtt``); see ``tests/fixtures/svt/README.md``.  The tests
re-run the exact-provenance (§5) verification the track ran live on
2026-12-02: Rapport ``8DvvA9g`` (329 cues, all exact).  No network, no
skips, deterministic.  Fail-closed blockers are tested with an injected
offline transport.
"""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

import pytest

from swe.usdi.adapter import (
    SourceAdapter,
    SourceAdapterError,
    SourceBlockedError,
)
from swe.usdi.run_usdi_e2e import exit_code, get_adapter, run_e2e
from swe.usdi.source_subscription import SIGNAL_ETAG, SIGNAL_LAST_MODIFIED, SIGNAL_PROGRAM_VERSION_ID
from swe.usdi.span_projection import (
    SpanRef,
    TimeRange,
    sha256_text,
    verify_document,
    verify_unit_coverage,
)
from swe.usdi.sources.svt_play import (
    BLOCKER_FAMILY,
    PoliteClient,
    ResponseMeta,
    SvtPlayAdapter,
    TransportError,
    collect_episodes,
    extract_urql_data,
    line_unit_bounds,
    parse_webvtt,
    stable_transcript_sha256,
)

FIXTURES = Path(__file__).resolve().parent / "fixtures" / "svt"
RAPPORT_VTT_PATH = FIXTURES / "rapport_8DvvA9g.sv.vtt"
RAPPORT_API_PATH = FIXTURES / "api_rapport_8DvvA9g.json"

RAPPORT_VTT = RAPPORT_VTT_PATH.read_bytes()
RAPPORT_API = json.loads(RAPPORT_API_PATH.read_text(encoding="utf-8"))
RAPPORT_ARTIFACT_SHA256 = "7554f04b3782ce3a0bc42013f96a3d177bc1be700d3ba23593c558adee55ea81"
RAPPORT_TRANSCRIPT_SHA256 = "b857acbbea8548d0c416614609405fcd389b6217a4b997c539482a4c64ce5b90"
RAPPORT_FIRST_CUE_SHA256 = "df03ab1a6da1cce21ea27be9943551f2182e07c238fbc2c45bbcb7ad85a1b401"
RAPPORT_ETAG = '"1d226bb46639caeed6a23ce4fb1318c8:1796238284.580645"'
RAPPORT_LAST_MODIFIED = "Wed, 02 Dec 2026 19:04:44 GMT"


class FakeTransport:
    """Deterministic offline transport standing in for PoliteClient."""

    def __init__(
        self,
        *,
        vtt_bytes: bytes | None = None,
        api_json: dict | None = None,
        vtt_content_type: str = "text/vtt",
        vtt_fail: TransportError | None = None,
        api_fail: TransportError | None = None,
        robots_fail: dict[str, TransportError] | None = None,
    ) -> None:
        self.vtt_bytes = vtt_bytes if vtt_bytes is not None else RAPPORT_VTT
        self.api_json = api_json if api_json is not None else RAPPORT_API
        self.vtt_content_type = vtt_content_type
        self.vtt_fail = vtt_fail
        self.api_fail = api_fail
        self.robots_fail = robots_fail or {}
        self.requested: list[str] = []

    def robots_check(self, origin: str) -> dict:
        error = self.robots_fail.get(origin)
        if error is not None:
            raise error
        if origin == "https://www.svtplay.se":
            return {
                "origin": origin,
                "status": "ok",
                "allowed_for_ua": True,
                "content_signals": {"ai-train": "no", "search": "yes", "ai-input": "yes"},
            }
        return {"origin": origin, "status": "absent_allowed"}

    def get(self, url: str, *, accept: str | None = None,
            origin: str | None = None) -> tuple[bytes, ResponseMeta]:
        self.requested.append(url)
        if "api.svt.se/video/" in url:
            if self.api_fail is not None:
                raise self.api_fail
            body = json.dumps(self.api_json, ensure_ascii=False).encode("utf-8")
            return body, ResponseMeta(
                200, "application/json", url, hashlib.sha256(body).hexdigest(), len(body),
                etag=RAPPORT_ETAG, last_modified=RAPPORT_LAST_MODIFIED)
        if url.endswith(".vtt"):
            if self.vtt_fail is not None:
                raise self.vtt_fail
            body = self.vtt_bytes
            return body, ResponseMeta(
                200, self.vtt_content_type, url, hashlib.sha256(body).hexdigest(), len(body),
                etag=RAPPORT_ETAG, last_modified=RAPPORT_LAST_MODIFIED)
        raise TransportError("network_error", f"unexpected URL in fake transport: {url}")


def _adapter(**kwargs) -> SvtPlayAdapter:
    kwargs.setdefault("transport", FakeTransport())
    return SvtPlayAdapter(video_ids=("8DvvA9g",), **kwargs)


# --- protocol + registration -------------------------------------------------


def test_adapter_is_registered_and_satisfies_protocol() -> None:
    assert get_adapter("svt-play-vtt") is SvtPlayAdapter
    adapter = SvtPlayAdapter()
    assert isinstance(adapter, SourceAdapter)
    assert adapter.source_id == "svt-play-vtt"


def test_capabilities_cover_phases_and_trace_verified_extras() -> None:
    capabilities = SvtPlayAdapter().capabilities()
    assert {"discovery", "fetch", "normalize"} <= capabilities
    assert {
        "subtitle.discovery",
        "subtitle.fetch.anon",
        "video.metadata",
        "version.signals",
        "rights.geo_flag",
        "rights.window",
    } <= capabilities


# --- parsing: exact parity with the verified track ---------------------------


def test_parse_webvtt_rapport_fixture_exact_parity() -> None:
    doc = parse_webvtt(RAPPORT_VTT)
    # artifact sha256 == sha256(preserved bytes) (§5 rule 1, trace-verified)
    assert hashlib.sha256(doc.raw_bytes).hexdigest() == RAPPORT_ARTIFACT_SHA256
    # 329/329 cues, zero rejections, coverage full (trace contract values)
    assert len(doc.cues) == 329
    assert len(doc.rejected) == 0
    assert any(note.startswith("STYLE") for note in doc.notes)
    first = doc.cues[0]
    assert first.cue_number == 1
    assert (first.start_ms, first.end_ms) == (5480, 10280)
    assert first.start == "00:00:05.480"
    assert first.end == "00:00:10.280"
    assert first.settings == "align:left position:22% line:94%,end"
    assert first.identifier == "a22c1b26f28c46e4a1ebeb38f5d39250"
    assert (first.char_start, first.char_end) == (628, 686)
    assert first.cue_sha256 == RAPPORT_FIRST_CUE_SHA256
    assert first.text == "Oenighet om hur Nato ska svara\npå Rysslands provokationer."
    # re-slice: doc[char_start:char_end] == quote (§5 rule 2)
    assert doc.text[first.char_start:first.char_end] == first.text
    # fetch-time-independent transcript hash matches the track's contract value
    assert stable_transcript_sha256("8DvvA9g", "sv", doc.cues) == RAPPORT_TRANSCRIPT_SHA256
    # TextUnit geometry parity: cue line units + document line units == 2234
    total = sum(len(cue.line_unit_bounds) for cue in doc.cues) + len(line_unit_bounds(doc.text))
    assert total == 2234


# --- normalize + §5 verification --------------------------------------------


async def test_normalize_and_verify_5_rules_on_rapport_fixture() -> None:
    adapter = _adapter()
    await adapter.discover()
    fetched = await adapter.fetch("svt.8DvvA9g.sv")
    normalized = await adapter.normalize(fetched)
    assert normalized.content_sha256 == RAPPORT_ARTIFACT_SHA256
    # 329 cue spans + 1 document span
    assert len(normalized.spans) == 330
    first_span = normalized.spans[0]
    assert first_span.span.locator == "chars:628-686"
    assert first_span.time_range == TimeRange(5480, 10280)
    assert first_span.span.text_hash == RAPPORT_FIRST_CUE_SHA256
    # §5 rules 1-3 via the engine verifier against preserved bytes
    report = verify_document(
        document=normalized.document,
        spans=normalized.spans,
        artifact_bytes=fetched.content,
        artifact_sha256=normalized.content_sha256,
    )
    assert report.all_verified
    assert report.spans_verified == 330
    assert report.artifact_hash_matches_bytes is True
    assert report.verification_claim == "UNVERIFIED"
    # §5 rules 4-5: per-line units inside every cue span, union covers it
    for timed in normalized.spans[:-1]:
        cue_units = tuple(
            SpanRef(s, e, sha256_text(normalized.document[s:e]))
            for s, e in line_unit_bounds(timed.span.quote or "")
        )
        relative = tuple(
            SpanRef(
                timed.span.start + unit.start,
                timed.span.start + unit.end,
                unit.text_hash,
            )
            for unit in cue_units
        )
        coverage = verify_unit_coverage(timed.span, relative)
        assert coverage.units_inside_span
        assert coverage.cover_span_without_gap
        assert coverage.gaps == () and coverage.overlaps == ()
    # explicit unsupported declarations travel on the document
    assert any("redistribution" in item for item in normalized.unsupported)
    assert any("ai_training" in item for item in normalized.unsupported)


async def test_run_e2e_offline_happy_path_writes_metrics(tmp_path: Path) -> None:
    adapter = _adapter()
    report = await run_e2e(adapter, out_dir=tmp_path)
    assert report.status == "ok"
    assert report.spans_total == 330
    assert report.spans_verified == 330
    assert report.projected_envelopes == 330
    assert exit_code(report) == 0
    data = json.loads((tmp_path / "svt-play-vtt.metrics.json").read_text(encoding="utf-8"))
    assert data["format"] == "usdi.e2e_metrics/v1"
    assert data["artifact_id"] == "svt.8DvvA9g.sv"
    assert data["phases"]["discovery"]["artifacts"] == 1
    assert data["phases"]["normalize"]["spans"] == 330


async def test_e2e_requests_only_robots_api_and_vtt_never_video() -> None:
    transport = FakeTransport()
    adapter = SvtPlayAdapter(video_ids=("8DvvA9g",), transport=transport)
    await run_e2e(adapter)
    # robots checks go through robots_check; get() is called only for the
    # video API JSON and the WebVTT subtitle URL.
    assert len(transport.requested) == 2
    assert transport.requested[0] == "https://api.svt.se/video/8DvvA9g"
    assert transport.requested[1].endswith(".vtt")
    for url in transport.requested:
        assert "dash" not in url and "hls" not in url and ".m3u8" not in url
        assert "videoReferences" not in url


# --- discovery metadata: video.metadata / version.signals / rights ----------


async def test_discovery_metadata_carries_versions_signals_and_rights() -> None:
    adapter = _adapter()
    result = await adapter.discover()
    assert len(result.artifacts) == 1
    ref = result.artifacts[0]
    assert ref.artifact_id == "svt.8DvvA9g.sv"
    assert ref.media_type == "text/vtt"
    assert ref.source_url.endswith("text/text-auto.vtt")
    signals = {signal.kind: signal.value for signal in ref.signals}
    assert signals == {SIGNAL_PROGRAM_VERSION_ID: "1415170-288A"}
    metadata = ref.metadata
    assert metadata["program_title"] == "Rapport"
    assert metadata["episode_title"] == "Ikväll 19:30"
    assert metadata["content_duration_s"] == 1504
    assert metadata["rights"]["geo_blocked_sweden"] is False
    assert metadata["rights"]["valid_from"] == "2026-12-02T19:30:00+01:00"
    assert metadata["rights"]["valid_to"] == "2026-12-09T23:59:59+01:00"
    assert metadata["subtitle"]["language"] == "sv"
    assert metadata["subtitle"]["subtitle_type"] == "caption-sdh"
    # explicit unsupported declarations from the trace contract
    joined = " | ".join(result.unsupported)
    assert "video bytes are never fetched" in joined
    assert "ai-train=no" in joined


async def test_fetch_records_etag_last_modified_and_version_signals() -> None:
    adapter = _adapter()
    await adapter.discover()
    fetched = await adapter.fetch("svt.8DvvA9g.sv")
    assert fetched.content == RAPPORT_VTT
    assert fetched.media_type == "text/vtt"
    kinds = {signal.kind for signal in fetched.signals}
    assert {SIGNAL_ETAG, SIGNAL_LAST_MODIFIED, SIGNAL_PROGRAM_VERSION_ID} <= kinds
    by_kind = {signal.kind: signal.value for signal in fetched.signals}
    assert by_kind[SIGNAL_ETAG] == RAPPORT_ETAG
    assert by_kind[SIGNAL_LAST_MODIFIED] == RAPPORT_LAST_MODIFIED
    assert by_kind[SIGNAL_PROGRAM_VERSION_ID] == "1415170-288A"


# --- fail-closed typed blockers ---------------------------------------------


async def test_geo_403_becomes_typed_blocker_with_exit_2(tmp_path: Path) -> None:
    fail = TransportError("geo_403", "HTTP 403 for subtitle URL", http_status=403)
    adapter = _adapter(transport=FakeTransport(vtt_fail=fail))
    report = await run_e2e(adapter, out_dir=tmp_path)
    assert report.status == "blocked"
    assert report.blockers[0]["code"] == f"{BLOCKER_FAMILY}:geo_403"
    assert report.blockers[0]["http_status"] == 403
    assert report.blockers[0]["fabricated"] is False
    assert report.blockers[0]["attempts"][0]["attempt"] == 1
    assert exit_code(report) == 2
    data = json.loads((tmp_path / "svt-play-vtt.metrics.json").read_text(encoding="utf-8"))
    assert data["status"] == "blocked"


async def test_429_becomes_rate_limit_blocker(tmp_path: Path) -> None:
    fail = TransportError("http_429_rate_limited", "rate limited", http_status=429)
    adapter = _adapter(transport=FakeTransport(vtt_fail=fail))
    report = await run_e2e(adapter, out_dir=tmp_path)
    assert report.status == "blocked"
    assert report.blockers[0]["code"] == f"{BLOCKER_FAMILY}:http_429_rate_limited"
    assert report.blockers[0]["http_status"] == 429
    assert exit_code(report) == 2


async def test_robots_forbidden_fails_closed_in_discovery() -> None:
    fail = TransportError("robots_forbidden", "robots.txt 403", http_status=403)
    transport = FakeTransport(robots_fail={"https://www.svtplay.se": fail})
    adapter = SvtPlayAdapter(video_ids=("8DvvA9g",), transport=transport)
    with pytest.raises(SourceBlockedError) as excinfo:
        await adapter.discover()
    assert excinfo.value.blocker.code == f"{BLOCKER_FAMILY}:robots_forbidden"
    assert excinfo.value.blocker.stage == "discovery"


async def test_content_type_gate_blocks_non_vtt_bodies(tmp_path: Path) -> None:
    adapter = _adapter(transport=FakeTransport(vtt_content_type="text/html"))
    report = await run_e2e(adapter, out_dir=tmp_path)
    assert report.status == "blocked"
    assert report.blockers[0]["code"] == f"{BLOCKER_FAMILY}:content_type_not_vtt"
    assert report.blockers[0]["stage"] == "fetch"


async def test_non_webvtt_body_blocks_in_normalize() -> None:
    adapter = _adapter(transport=FakeTransport(vtt_bytes=b"definitely not webvtt"))
    report = await run_e2e(adapter)
    assert report.status == "blocked"
    assert report.blockers[0]["code"] == f"{BLOCKER_FAMILY}:not_webvtt"
    assert report.blockers[0]["stage"] == "normalize"
    assert exit_code(report) == 2


async def test_non_utf8_body_blocks_with_decode_error() -> None:
    adapter = _adapter(transport=FakeTransport(vtt_bytes=b"\xff\xfe\x00WEBVTT\n\n"))
    report = await run_e2e(adapter)
    assert report.status == "blocked"
    assert report.blockers[0]["code"] == f"{BLOCKER_FAMILY}:decode_error"
    assert exit_code(report) == 2


def test_cli_main_writes_blocker_artifact_and_exits_2_on_normalize_block(
    tmp_path: Path,
) -> None:
    from swe.usdi.sources.svt_play import main

    adapter = _adapter(transport=FakeTransport(vtt_bytes=b"definitely not webvtt"))
    assert main(["--out", str(tmp_path)], adapter=adapter) == 2
    blocker_path = tmp_path / "blocker_8DvvA9g.json"
    assert blocker_path.is_file()
    record = json.loads(blocker_path.read_text(encoding="utf-8"))
    assert record["format"] == "edg.svt_play_vtt.blocker/v1"
    assert record["status"] == "blocked"
    assert record["blocker"]["code"] == f"{BLOCKER_FAMILY}:not_webvtt"
    assert record["fabricated"] is False
    metrics = json.loads((tmp_path / "svt-play-vtt.metrics.json").read_text(encoding="utf-8"))
    assert metrics["status"] == "blocked"


async def test_zero_parseable_cues_blocks_instead_of_silent_drop() -> None:
    broken = (
        b"WEBVTT\n\n"
        b"cue1\n00:00:05.480 --> not-a-timestamp\nbroken text\n\n"
        b"cue2\n00:00:10.000 --> 00:00:09.000\nend before start\n\n"
    )
    adapter = _adapter(transport=FakeTransport(vtt_bytes=broken))
    report = await run_e2e(adapter)
    assert report.status == "blocked"
    assert report.blockers[0]["code"] == f"{BLOCKER_FAMILY}:no_parseable_cues"
    assert exit_code(report) == 2
    # the parser itself keeps the rejections explicit, never silent
    doc = parse_webvtt(broken)
    reasons = sorted(rejected.reason.split(":")[0] for rejected in doc.rejected)
    assert reasons == ["bad_timestamp", "end_not_after_start"]
    assert len(doc.cues) == 0


def test_explicit_rejections_never_silent_and_coverage_partial() -> None:
    mixed = (
        b"WEBVTT\n\n"
        b"good1\n00:00:01.000 --> 00:00:02.000\nhello\n\n"
        b"bad1\n00:00:03.000 --> 00:00:02.500\nend before start\n\n"
        b"bad2\n00:00:04.000 --> nope\nbroken\n\n"
        b"good2\n00:00:05.000 --> 00:00:06.000\nworld\n\n"
        b"bad3\n00:00:07.000 --> 00:00:08.000\n\n\n"
    )
    doc = parse_webvtt(mixed)
    assert [cue.cue_number for cue in doc.cues] == [1, 4]
    assert [cue.text for cue in doc.cues] == ["hello", "world"]
    rejected = {r.cue_number: r.reason.split(":")[0] for r in doc.rejected}
    assert rejected == {2: "end_not_after_start", 3: "bad_timestamp", 5: "empty_cue_text"}
    # first cue spans cover text exactly
    assert doc.text[doc.cues[0].char_start:doc.cues[0].char_end] == "hello"


async def test_no_subtitle_references_becomes_no_subtitles_blocker() -> None:
    api_without_subs = dict(RAPPORT_API)
    api_without_subs.pop("subtitleReferences")
    adapter = _adapter(transport=FakeTransport(api_json=api_without_subs))
    with pytest.raises(SourceBlockedError) as excinfo:
        await adapter.discover()
    assert excinfo.value.blocker.code == f"{BLOCKER_FAMILY}:no_subtitles"
    assert excinfo.value.blocker.stage == "discovery"


async def test_unknown_artifact_id_raises_adapter_error() -> None:
    adapter = _adapter()
    await adapter.discover()
    with pytest.raises(SourceAdapterError):
        await adapter.fetch("svt.NOPE.sv")


# --- program page: URQL_DATA extraction --------------------------------------


def test_extract_urql_data_and_collect_episodes() -> None:
    html = (
        "<html><script>window.foo = 1;\n"
        'URQL_DATA = {"episodes":[{"videoSvtId":"8DvvA9g",'
        '"urls":{"svtplay":"/video/ep55Mow/ikvall-19-30"},'
        '"restrictions":{"onlyAvailableInSweden":false}},'
        '{"videoSvtId":"Kz7vL6z"}],"programTitle":"Rapport"}\n</script></html>'
    )
    data = extract_urql_data(html)
    assert data is not None
    assert data["programTitle"] == "Rapport"
    episodes = collect_episodes(data)
    assert [episode["videoSvtId"] for episode in episodes] == ["8DvvA9g", "Kz7vL6z"]
    assert extract_urql_data("<html>no data</html>") is None


def test_collect_episodes_decodes_json_in_string_payloads() -> None:
    # Current live page shape: URQL_DATA values carry GraphQL payloads as
    # JSON strings; videoSvtId sits inside smartStart and the episode list.
    payload = {
        "-19082984402": {
            "hasNext": False,
            "data": json.dumps(
                {
                    "detailsPageByPath": {
                        "modules": [
                            {
                                "details": {
                                    "smartStart": {
                                        "label": "Senaste - Ikväll 23:00",
                                        "videoSvtId": "KwqqzNn",
                                    }
                                }
                            },
                            {
                                "defaultSelection": {
                                    "itemsAdult": {
                                        "item": [
                                            {"videoSvtId": "8DvvA9g"},
                                            {"videoSvtId": "8ZxxzAQ"},
                                        ]
                                    }
                                }
                            },
                        ]
                    }
                },
                ensure_ascii=False,
            ),
        }
    }
    episodes = collect_episodes(payload)
    assert [episode["videoSvtId"] for episode in episodes] == [
        "KwqqzNn", "8DvvA9g", "8ZxxzAQ",
    ]


# --- polite client safety gates (offline) ------------------------------------


def test_client_url_validation_fails_closed_offline() -> None:
    client = PoliteClient(max_calls=8)
    for url in ("ftp://example.com/x", "https://example.com:8443/x",
                "https://user:pass@example.com/x"):
        with pytest.raises(TransportError) as excinfo:
            client._validate_url(url)
        assert excinfo.value.code == "bad_url"
    client._validate_url("https://example.com/x")


def test_client_budget_exceeded_is_typed() -> None:
    client = PoliteClient(max_calls=0)
    with pytest.raises(TransportError) as excinfo:
        client._check_budget()
    assert excinfo.value.code == "budget_exceeded"


# --- blocker artifact --------------------------------------------------------


def test_write_blocker_artifact_records_typed_blocker(tmp_path: Path) -> None:
    adapter = SvtPlayAdapter(video_ids=("8DvvA9g",), transport=FakeTransport())
    adapter._last_attempt.update(stage="fetch", video_id="8DvvA9g",
                                 url="https://cdn.example/x.vtt")
    blocker = {
        "code": f"{BLOCKER_FAMILY}:geo_403",
        "stage": "fetch",
        "http_status": 403,
        "message": "geo blocked",
        "fabricated": False,
    }
    path = adapter.write_blocker_artifact(blocker, tmp_path)
    record = json.loads(path.read_text(encoding="utf-8"))
    assert record["format"] == "edg.svt_play_vtt.blocker/v1"
    assert record["status"] == "blocked"
    assert record["blocker"] == blocker
    assert record["login_used"] is False
    assert record["proxy_or_vpn_used"] is False
    assert record["fabricated"] is False
    assert record["video_id"] == "8DvvA9g"
