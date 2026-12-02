"""Offline deterministic tests for the YouTube captions USDI source adapter.

Fixtures and ground truths are ported with attribution from the verified
YouTube-captions discovery track
(``worktrees/youtube-captions/expansive_discovery/workstreams/
youtube_captions/``): the synthetic 3-cue climate fixture
(``normalize_fixture.py``, explicitly "fixture, not a YouTube capture") and
the trace's capability/blocker/cost rules (``CONTRACT.md``, ``yt_contract.py``,
``live_probe.py``).  The track's 25-contract invariant tests are not ported
verbatim; these are dense, deterministic tests for this adapter.

No network, no model, no clock inside any hash.  The vendor clients are never
imported by these tests: the adapter's network seams are monkeypatched.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

import swe.usdi.sources.youtube_captions as yc
from swe.usdi.adapter import (
    FetchedArtifact,
    NormalizedDocument,
    SourceAdapter,
    SourceAdapterError,
    SourceBlockedError,
)
from swe.usdi.run_usdi_e2e import exit_code as e2e_exit_code
from swe.usdi.run_usdi_e2e import run_e2e
from swe.usdi.source_contract import (
    SourceContract,
    load_contract_text,
)
from swe.usdi.span_projection import (
    verify_document,
    verify_unit_coverage,
)

# --- fixtures -----------------------------------------------------------------

#: The synthetic 3-cue climate fixture, ported verbatim from the trace's
#: ``normalize_fixture.FIXTURE_SNIPPETS``.  NOT a YouTube capture.
FIXTURE_SNIPPETS = [
    {"start": 0.0, "duration": 4.0, "text": "Burning fossil fuels causes climate change."},
    {"start": 4.0, "duration": 4.0, "text": "This increases global temperatures and threatens cities."},
    {"start": 9.0, "duration": 4.0, "text": "Governments should fund mitigation and adaptation."},
]
FIXTURE_TEXT = (
    "Burning fossil fuels causes climate change.\n"
    "This increases global temperatures and threatens cities.\n"
    "Governments should fund mitigation and adaptation."
)
#: Ground truths computed by the ported canonicalization itself (frozen here
#: to catch regressions): 151 chars, 3 cues, cue0 [0,43), cue1 [44,100),
#: cue2 [101,151).
FIXTURE_CHARS = 151
FIXTURE_TRANSCRIPT_SHA256 = "9ffa6a7a4fef87dff0597d0e2e389bf185a575f56ec750c9b273d6bea904b36f"
FIXTURE_TEXT_SHA256 = "07eeecb60f6f69f3b1ed44cd2b1bce359aa98139a1de891c771b4aa7047e5c9a"
FIXTURE_CUE_CHAR_RANGES = ((0, 43), (44, 100), (101, 151))
FIXTURE_CUE_MS_RANGES = ((0, 4000), (4000, 8000), (9000, 13000))


class FakeTrack:
    """Minimal stand-in for a youtube-transcript-api track row."""

    def __init__(self, code: str, generated: bool, snippets=None) -> None:
        self.language_code = code
        self.is_generated = generated
        self.is_translatable = True
        self._snippets = snippets if snippets is not None else list(FIXTURE_SNIPPETS)

    def fetch(self, preserve_formatting: bool = False):
        return [
            SimpleNamespace(start=item["start"], duration=item["duration"], text=item["text"])
            for item in self._snippets
        ]


class FakeSession:
    """Stand-in for _ObservingSession (no requests import, no network)."""

    def __init__(self) -> None:
        self.last_status: int | None = None
        self.request_count = 0


class OfflineAdapter(yc.YouTubeCaptionsAdapter):
    """Deterministic adapter: network seams replaced, vendor clients unused."""

    def __init__(self, *, video="ipVxxxqwBQw", languages=("en",), listing=None, fetch=None,
                 oembed=None, session=None) -> None:
        super().__init__(video=video, languages=languages)
        self._fake_listing = listing if listing is not None else [
            FakeTrack("en", False),
            FakeTrack("en", True),
            FakeTrack("sv", False),
        ]
        self._fake_fetch = fetch
        self._fake_oembed = oembed if oembed is not None else {
            "title": "Fixture title",
            "author": "Fixture author",
            "duration_ms": None,
            "license": "undetermined",
            "metadata_source": "oembed",
            "metadata_error": None,
        }
        self._fake_session = session if session is not None else FakeSession()
        self.list_calls = 0
        self.fetch_calls = 0
        self.oembed_calls = 0

    def _make_session(self):
        return self._fake_session

    def _client_list(self, video_id: str):
        self.list_calls += 1
        self._fake_session.request_count += 1
        if isinstance(self._fake_listing, Exception):
            raise self._fake_listing
        return list(self._fake_listing)

    def _client_fetch(self, track_object):
        self.fetch_calls += 1
        self._fake_session.request_count += 1
        if isinstance(self._fake_fetch, Exception):
            raise self._fake_fetch
        if self._fake_fetch is not None:
            return self._fake_fetch(track_object)
        return track_object.fetch()

    def _client_oembed(self, video_id: str):
        self.oembed_calls += 1
        self._oembed_requests += 1
        if isinstance(self._fake_oembed, Exception):
            raise self._fake_oembed
        return dict(self._fake_oembed)


def build_fixture_transcript() -> dict:
    return yc.build_transcript(
        video={
            "video_id": "fixture-3cue",
            "canonical_url": "",
            "requested": "synthetic_fixture",
            "title": "Synthetic climate fixture — fixture, not a YouTube capture",
            "author": "EDG USDI youtube-captions",
            "duration_ms": 20_000,
        },
        track={"language_code": "en", "is_generated": False, "is_translatable": True},
        snippets=FIXTURE_SNIPPETS,
        selection={
            "selection": "exact",
            "requested_languages": ["en"],
            "exact_language_match": True,
            "language_fallback": False,
        },
        library_version="synthetic-fixture",
        metadata_source="synthetic_fixture_not_youtube",
    )


class IpBlocked(Exception):
    """youtube-transcript-api raises IpBlocked on an HTTP 429 from YouTube."""


class RequestBlocked(Exception):
    """youtube-transcript-api raises RequestBlocked on an HTTP 403."""


async def _fetch_fixture_artifact(adapter: OfflineAdapter):
    discovery = await adapter.discover()
    return discovery, await adapter.fetch(discovery.artifacts[0].artifact_id)


# --- module hygiene -----------------------------------------------------------

def test_module_imports_without_vendor_clients() -> None:
    assert "youtube_transcript_api" not in sys.modules
    assert "requests" not in sys.modules


def test_adapter_identity_and_phase_capabilities() -> None:
    adapter = yc.YouTubeCaptionsAdapter()
    assert adapter.source_id == "youtube_captions"
    capabilities = adapter.capabilities()
    for phase in ("discovery", "fetch", "normalize"):
        assert phase in capabilities
    # asr_fallback is always unsupported: absent from the delivered set.
    assert "asr_fallback" not in capabilities
    assert "caption_listing" in capabilities
    assert "caption_fetch" in capabilities


def test_unsupported_declarations_are_explicit() -> None:
    joined = "\n".join(yc.UNSUPPORTED_DECLARATIONS)
    assert "asr_fallback" in joined
    assert "undetermined" in joined  # license via oEmbed is limited
    assert "IpBlocked" in joined or "429" in joined  # throttle sensitivity


def test_adapter_satisfies_the_protocol() -> None:
    assert isinstance(yc.YouTubeCaptionsAdapter(), SourceAdapter)


# --- canonicalization (ported from yt_core) ------------------------------------

@pytest.mark.parametrize(
    ("value", "video_id"),
    [
        ("ipVxxxqwBQw", "ipVxxxqwBQw"),
        ("https://www.youtube.com/watch?v=ipVxxxqwBQw", "ipVxxxqwBQw"),
        ("https://youtu.be/ipVxxxqwBQw?t=5", "ipVxxxqwBQw"),
        ("https://m.youtube.com/watch?v=ipVxxxqwBQw&list=PLx", "ipVxxxqwBQw"),
        ("https://www.youtube.com/shorts/ipVxxxqwBQw", "ipVxxxqwBQw"),
        ("https://www.youtube.com/embed/ipVxxxqwBQw", "ipVxxxqwBQw"),
        ("https://www.youtube.com/live/ipVxxxqwBQw", "ipVxxxqwBQw"),
    ],
)
def test_canonical_video_accepts_ids_and_url_forms(value: str, video_id: str) -> None:
    canonical = yc.canonical_video(value)
    assert canonical["video_id"] == video_id
    assert canonical["canonical_url"] == f"https://www.youtube.com/watch?v={video_id}"


@pytest.mark.parametrize(
    ("value", "code"),
    [
        ("", "empty_video"),
        ("https://example.com/watch?v=ipVxxxqwBQw", "not_youtube"),
        ("https://www.youtube.com/watch?v=short", "invalid_video_id"),
    ],
)
def test_canonical_video_refusals_are_typed(value: str, code: str) -> None:
    with pytest.raises(yc.TranscriptError) as caught:
        yc.canonical_video(value)
    assert caught.value.code == code


@pytest.mark.parametrize(
    ("code", "language", "region", "variant"),
    [
        ("en", "en", None, None),
        ("en-US", "en", "US", None),
        ("zh-Hans-CN", "zh", "CN", "Hans"),
        ("pt_BR", "pt", "BR", None),
    ],
)
def test_parse_language_splits_codes_without_guessing_region(code, language, region, variant) -> None:
    parsed = yc.parse_language(code)
    assert parsed.language == language
    assert parsed.region == region
    assert parsed.variant == variant


def test_parse_language_refuses_empty_and_garbage() -> None:
    with pytest.raises(yc.TranscriptError):
        yc.parse_language("")
    with pytest.raises(yc.TranscriptError):
        yc.parse_language("1x")


# --- track selection -----------------------------------------------------------

def test_select_track_prefers_manual_over_generated_for_the_same_language() -> None:
    tracks = [{"language_code": "en", "is_generated": True}, {"language_code": "en", "is_generated": False}]
    selected, selection = yc.select_track(tracks, ["en"])
    assert selected["is_generated"] is False
    assert selection["selection"] == "exact"
    assert selection["language_fallback"] is False


def test_select_track_exact_code_beats_same_language_fallback() -> None:
    tracks = [
        {"language_code": "en", "is_generated": False},
        {"language_code": "en-GB", "is_generated": False},
    ]
    selected, selection = yc.select_track(tracks, ["en-GB"])
    assert selected["language_code"] == "en-GB"
    assert selection["exact_language_match"] is True
    selected2, selection2 = yc.select_track(tracks, ["en"])
    assert selected2["language_code"] == "en"
    assert selection2["selection"] == "exact"


def test_select_track_records_a_language_fallback() -> None:
    tracks = [{"language_code": "en-US", "is_generated": False}]
    selected, selection = yc.select_track(tracks, ["en-GB"])
    assert selected["language_code"] == "en-US"
    assert selection["language_fallback"] is True
    assert selection["exact_language_match"] is False


def test_select_track_refusals() -> None:
    with pytest.raises(yc.TranscriptError) as no_tracks:
        yc.select_track([], ["en"])
    assert no_tracks.value.code == "no_tracks"
    with pytest.raises(yc.TranscriptError) as no_language:
        yc.select_track([{"language_code": "sv", "is_generated": False}], ["en"])
    assert no_language.value.code == "language_not_available"


def test_select_track_default_prefers_manual_english() -> None:
    tracks = [
        {"language_code": "sv", "is_generated": False},
        {"language_code": "en", "is_generated": True},
        {"language_code": "en", "is_generated": False},
    ]
    selected, selection = yc.select_track(tracks, None)
    assert selected["language_code"] == "en"
    assert selected["is_generated"] is False
    assert selection["selection"] == "default_manual_en"


# --- canonical transcript (ported from yt_core.build_transcript) ---------------

def test_build_transcript_fixture_is_full_and_exact() -> None:
    transcript = build_fixture_transcript()
    assert transcript["status"] == "full"
    assert transcript["cue_count"] == 3
    assert transcript["char_count"] == FIXTURE_CHARS
    assert transcript["text"] == FIXTURE_TEXT
    assert transcript["transcript_sha256"] == FIXTURE_TRANSCRIPT_SHA256
    assert transcript["text_sha256"] == FIXTURE_TEXT_SHA256
    for cue, (start, end) in zip(transcript["cues"], FIXTURE_CUE_CHAR_RANGES):
        assert (cue["char_start"], cue["char_end"]) == (start, end)
        assert transcript["text"][cue["char_start"] : cue["char_end"]] == cue["text"]
        assert cue["text_sha256"] == yc.sha256_text(cue["text"])
    for cue, (start_ms, end_ms) in zip(transcript["cues"], FIXTURE_CUE_MS_RANGES):
        assert (cue["start_ms"], cue["end_ms"]) == (start_ms, end_ms)
    assert transcript["checks"]["offset_slices_valid"] is True
    assert transcript["checks"]["char_count_matches"] is True


def test_transcript_sha256_is_fetch_time_independent() -> None:
    base = build_fixture_transcript()
    # Same cues, different video metadata/retrieval fields: same content hash.
    variant = yc.build_transcript(
        video={
            "video_id": "fixture-3cue",
            "canonical_url": "https://example.invalid/watch?v=fixture-3cue",
            "requested": "https://youtu.be/fixture-3cue",
            "title": "another title",
            "author": "another author",
            "duration_ms": 99_000,
        },
        track={"language_code": "en", "is_generated": False, "is_translatable": True},
        snippets=FIXTURE_SNIPPETS,
        selection={"selection": "exact", "requested_languages": ["en"]},
        library_version="other-version",
        metadata_source="oembed",
    )
    assert variant["transcript_sha256"] == base["transcript_sha256"]
    # A changed cue text changes the hash.
    changed = yc.build_transcript(
        video={"video_id": "fixture-3cue", "canonical_url": "", "requested": "x",
               "title": "", "author": "", "duration_ms": None},
        track={"language_code": "en", "is_generated": False, "is_translatable": True},
        snippets=[FIXTURE_SNIPPETS[0], FIXTURE_SNIPPETS[1],
                  {"start": 9.0, "duration": 4.0, "text": "A different third cue."}],
        selection={},
        library_version="x",
        metadata_source="x",
    )
    assert changed["transcript_sha256"] != base["transcript_sha256"]


def test_build_transcript_normalizes_cue_text_html_and_whitespace() -> None:
    transcript = yc.build_transcript(
        video={"video_id": "v", "canonical_url": "", "requested": "x",
               "title": "", "author": "", "duration_ms": None},
        track={"language_code": "en", "is_generated": False, "is_translatable": True},
        snippets=[
            {"start": 0.0, "duration": 1.0, "text": "a&nbsp;b  c\u200bd\ne"},
            {"start": 1.0, "duration": 1.0, "text": "  padded  "},
        ],
        selection={},
        library_version="x",
        metadata_source="x",
    )
    assert transcript["cues"][0]["text"] == "a b cd e"
    assert transcript["cues"][1]["text"] == "padded"
    assert transcript["text"] == "a b cd e\npadded"


def test_build_transcript_drops_invalid_cues_explicitly() -> None:
    transcript = yc.build_transcript(
        video={"video_id": "v", "canonical_url": "", "requested": "x",
               "title": "", "author": "", "duration_ms": None},
        track={"language_code": "en", "is_generated": False, "is_translatable": True},
        snippets=[
            {"start": 0.0, "duration": 1.0, "text": "valid cue"},
            {"start": 5.0, "duration": -1.0, "text": "bad duration"},
            {"start": 6.0, "duration": 1.0, "text": ""},
        ],
        selection={},
        library_version="x",
        metadata_source="x",
    )
    assert transcript["status"] == "partial"
    assert "invalid_cues_dropped" in transcript["reasons"]
    assert transcript["cue_count"] == 1
    assert len(transcript["invalid_cues"]) == 2
    assert {row["reason"] for row in transcript["invalid_cues"]} == {
        "non_positive_duration", "empty_text",
    }
    assert transcript["truncation"]["silent"] is False
    assert transcript["truncation"]["invalid_cues"] == 2


def test_build_transcript_caps_are_explicit_not_silent() -> None:
    transcript = yc.build_transcript(
        video={"video_id": "v", "canonical_url": "", "requested": "x",
               "title": "", "author": "", "duration_ms": None},
        track={"language_code": "en", "is_generated": False, "is_translatable": True},
        snippets=FIXTURE_SNIPPETS,
        selection={},
        library_version="x",
        metadata_source="x",
        max_cues=2,
    )
    assert transcript["status"] == "partial"
    assert "max_cues" in transcript["reasons"]
    assert transcript["cue_count"] == 2
    assert transcript["coverage"]["dropped_cues"] == 1
    assert transcript["truncation"]["applied"] is True


def test_build_transcript_reorders_out_of_order_snippets() -> None:
    transcript = yc.build_transcript(
        video={"video_id": "v", "canonical_url": "", "requested": "x",
               "title": "", "author": "", "duration_ms": None},
        track={"language_code": "en", "is_generated": False, "is_translatable": True},
        snippets=[
            {"start": 9.0, "duration": 4.0, "text": "third"},
            {"start": 0.0, "duration": 4.0, "text": "first"},
            {"start": 4.0, "duration": 4.0, "text": "second"},
        ],
        selection={},
        library_version="x",
        metadata_source="x",
    )
    assert [cue["text"] for cue in transcript["cues"]] == ["first", "second", "third"]
    assert transcript["checks"]["reordered_cues"] == 3
    assert transcript["checks"]["timestamps_monotonic"] is True
    assert transcript["status"] == "full"


def test_build_transcript_with_no_valid_cues_is_rejected() -> None:
    transcript = yc.build_transcript(
        video={"video_id": "v", "canonical_url": "", "requested": "x",
               "title": "", "author": "", "duration_ms": None},
        track={"language_code": "en", "is_generated": False, "is_translatable": True},
        snippets=[{"start": 0.0, "duration": 0.0, "text": "no duration"}],
        selection={},
        library_version="x",
        metadata_source="x",
    )
    assert transcript["status"] == "rejected"
    assert transcript["cues"] == []
    assert transcript["text"] == ""


def test_format_timestamp_round_trips() -> None:
    assert yc.format_timestamp(0) == "00:00:00.000"
    assert yc.format_timestamp(5480) == "00:00:05.480"
    assert yc.format_timestamp(3_661_234) == "01:01:01.234"


# --- discovery ----------------------------------------------------------------

async def test_discover_returns_track_listing_with_selected_track_first() -> None:
    adapter = OfflineAdapter()
    discovery = await adapter.discover()
    assert adapter.list_calls == 1  # one listing call, no retries
    assert len(discovery.artifacts) == 3
    first = discovery.artifacts[0]
    assert first.artifact_id == "track:ipVxxxqwBQw:en:manual"
    assert first.metadata["language_code"] == "en"
    assert first.metadata["is_generated"] is False
    assert first.metadata["listing_track_count"] == 3
    ids = [artifact.artifact_id for artifact in discovery.artifacts]
    assert ids[0] == "track:ipVxxxqwBQw:en:manual"  # manual beats generated
    assert discovery.truncated is False
    assert any("asr_fallback" in item for item in discovery.unsupported)
    assert adapter.observed["listing"]["status"] == "ok"


async def test_discover_blocked_becomes_a_typed_blocker_with_http_status() -> None:
    adapter = OfflineAdapter(session=FakeSession())
    adapter._fake_session.last_status = 429
    adapter._fake_listing = IpBlocked(
        "YouTube is receiving too many requests from this IP"
    )
    with pytest.raises(SourceBlockedError) as caught:
        await adapter.discover()
    blocker = caught.value.blocker
    assert blocker.code == "ip_blocked"
    assert blocker.stage == "listing"
    assert blocker.http_status == 429
    assert blocker.fabricated is False
    assert [attempt.attempt for attempt in blocker.attempts] == [1]
    assert adapter.list_calls == 1  # exactly one attempt, no retry loop


async def test_discover_invalid_video_is_a_typed_blocker_without_http_status() -> None:
    adapter = OfflineAdapter(video="not a video")
    with pytest.raises(SourceBlockedError) as caught:
        await adapter.discover()
    assert caught.value.blocker.code == "not_youtube"
    assert caught.value.blocker.stage == "canonicalize"
    assert caught.value.blocker.http_status is None
    assert adapter.list_calls == 0  # never touched the network


# --- fetch --------------------------------------------------------------------

async def test_fetch_builds_the_preserved_canonical_transcript() -> None:
    adapter = OfflineAdapter()
    discovery, fetched = await _fetch_fixture_artifact(adapter)
    assert adapter.fetch_calls == 1
    assert adapter.oembed_calls == 1
    assert fetched.media_type == "application/json; charset=utf-8"
    assert fetched.artifact_id == "track:ipVxxxqwBQw:en:manual"
    transcript = json.loads(fetched.content.decode("utf-8"))
    assert transcript["format"] == yc.FORMAT_TRANSCRIPT
    assert transcript["status"] == "full"
    assert transcript["cue_count"] == 3
    assert transcript["video"]["title"] == "Fixture title"
    assert transcript["video"]["author"] == "Fixture author"
    assert transcript["video"]["duration_ms"] is None
    # retrieval metadata never enters the content hash
    assert transcript["transcript_sha256"] == yc.sha256_json(
        {
            "video_id": "ipVxxxqwBQw",
            "language_code": "en",
            "is_generated": False,
            "cues": [
                {"start_ms": cue["start_ms"], "end_ms": cue["end_ms"], "text": cue["text"]}
                for cue in transcript["cues"]
            ],
        }
    )
    # version signal carries the content hash
    assert fetched.signals[0].kind == "content_sha256"
    assert fetched.signals[0].value == transcript["transcript_sha256"]


async def test_fetch_blocked_becomes_a_typed_blocker_and_stops() -> None:
    adapter = OfflineAdapter(session=FakeSession())
    adapter._fake_session.last_status = 429
    adapter._fake_fetch = IpBlocked("rate limited on caption fetch")
    await adapter.discover()
    with pytest.raises(SourceBlockedError) as caught:
        await adapter.fetch("track:ipVxxxqwBQw:en:manual")
    blocker = caught.value.blocker
    assert blocker.code == "ip_blocked"
    assert blocker.stage == "fetch"
    assert blocker.http_status == 429
    assert adapter.fetch_calls == 1  # one attempt, never a fetch loop
    assert adapter.oembed_calls == 0  # metadata only after a successful fetch


async def test_fetch_empty_track_is_a_typed_blocker() -> None:
    adapter = OfflineAdapter()
    adapter._fake_fetch = lambda track: []
    await adapter.discover()
    with pytest.raises(SourceBlockedError) as caught:
        await adapter.fetch("track:ipVxxxqwBQw:en:manual")
    assert caught.value.blocker.code == "empty_caption_track"


async def test_fetch_oembed_failure_never_fabricates_metadata() -> None:
    adapter = OfflineAdapter(oembed=TimeoutError("oembed timed out"))
    await adapter.discover()
    fetched = await adapter.fetch("track:ipVxxxqwBQw:en:manual")
    transcript = json.loads(fetched.content.decode("utf-8"))
    assert transcript["video"]["title"] == ""
    assert transcript["video"]["author"] == ""
    assert adapter.observed["fetch"]["metadata_source"] == "none"


# --- normalize ----------------------------------------------------------------

async def test_normalize_projects_cue_level_spans_and_passes_section_5() -> None:
    adapter = OfflineAdapter()
    discovery, fetched = await _fetch_fixture_artifact(adapter)
    normalized = await adapter.normalize(fetched)
    assert isinstance(normalized, NormalizedDocument)
    assert normalized.document == FIXTURE_TEXT
    assert normalized.content_sha256 == fetched.content_sha256
    # spans: 1 whole document + 3 cue MediaUnit spans + 3 tiling TextUnit spans
    assert len(normalized.spans) == 7
    whole, *rest = normalized.spans
    assert (whole.span.start, whole.span.end) == (0, FIXTURE_CHARS)
    assert whole.span.quote == FIXTURE_TEXT
    assert (whole.time_range.start_ms, whole.time_range.end_ms) == (0, 13000)
    media = rest[0::2]  # MediaUnit spans: cue windows, cue-pure text
    tiles = rest[1::2]  # TextUnit spans: tiling windows incl. separators
    assert [(span.span.start, span.span.end) for span in media] == list(FIXTURE_CUE_CHAR_RANGES)
    assert [(span.time_range.start_ms, span.time_range.end_ms) for span in media] == list(
        FIXTURE_CUE_MS_RANGES
    )
    for (start, end), span in zip(FIXTURE_CUE_CHAR_RANGES, media):
        assert span.span.quote == FIXTURE_TEXT[start:end]
        assert span.span.text_hash == yc.sha256_text(span.span.quote)
    # tiling units: [0,44) [44,101) [101,151) — union covers the span exactly
    assert [span.span.start for span in tiles] == [0, 44, 101]
    assert [span.span.end for span in tiles] == [44, 101, FIXTURE_CHARS]
    report = verify_document(
        document=normalized.document,
        spans=normalized.spans,
        artifact_bytes=fetched.content,
        artifact_sha256=normalized.content_sha256,
    )
    assert report.all_verified is True
    assert report.verification_claim == "UNVERIFIED"
    coverage = verify_unit_coverage(whole.span, tuple(span.span for span in tiles))
    assert coverage.units_inside_span is True
    assert coverage.cover_span_without_gap is True
    assert coverage.gaps == () and coverage.overlaps == ()
    assert adapter.observed["normalize"]["units_cover_span_without_gap"] is True


async def test_normalize_rejects_a_tampered_content_hash() -> None:
    adapter = OfflineAdapter()
    discovery, fetched = await _fetch_fixture_artifact(adapter)
    transcript = json.loads(fetched.content.decode("utf-8"))
    transcript["transcript_sha256"] = "0" * 64
    tampered = type(fetched)(
        fetched.artifact_id,
        yc._canonical_json(transcript).encode("utf-8"),
        media_type=fetched.media_type,
        retrieved_at=fetched.retrieved_at,
        signals=fetched.signals,
    )
    with pytest.raises(SourceAdapterError, match="transcript_sha256 mismatch"):
        await adapter.normalize(tampered)


async def test_normalize_rejects_offsets_that_do_not_slice_the_text() -> None:
    adapter = OfflineAdapter()
    discovery, fetched = await _fetch_fixture_artifact(adapter)
    transcript = json.loads(fetched.content.decode("utf-8"))
    transcript["cues"][0]["char_end"] += 3  # corrupt the window
    tampered = type(fetched)(
        fetched.artifact_id,
        yc._canonical_json(transcript).encode("utf-8"),
        media_type=fetched.media_type,
        retrieved_at=fetched.retrieved_at,
        signals=fetched.signals,
    )
    with pytest.raises(SourceAdapterError, match="do not slice"):
        await adapter.normalize(tampered)


async def test_normalize_rejects_an_empty_transcript() -> None:
    adapter = OfflineAdapter()
    fetched = FetchedArtifact(
        "track:x", yc._canonical_json({"text": "", "cues": []}).encode("utf-8")
    )
    with pytest.raises(SourceAdapterError, match="empty or rejected"):
        await adapter.normalize(fetched)


# --- e2e harness --------------------------------------------------------------

async def test_run_e2e_offline_happy_path(tmp_path: Path) -> None:
    metrics = await run_e2e(OfflineAdapter(), out_dir=tmp_path)
    assert metrics.status == "ok"
    assert metrics.spans_total == 7
    assert metrics.spans_verified == 7
    assert metrics.projected_envelopes == 7
    assert metrics.verification["artifact_hash_matches_bytes"] is True
    assert metrics.verification["verification_claim"] == "UNVERIFIED"
    assert e2e_exit_code(metrics) == 0
    data = json.loads((tmp_path / "youtube_captions.metrics.json").read_text(encoding="utf-8"))
    assert data["status"] == "ok"
    assert data["phases"]["discovery"]["artifacts"] == 3
    assert data["phases"]["fetch"]["bytes"] > 0


async def test_run_e2e_blocked_records_a_typed_blocker_and_exits_2(tmp_path: Path) -> None:
    adapter = OfflineAdapter(session=FakeSession())
    adapter._fake_session.last_status = 429
    adapter._fake_listing = IpBlocked("too many requests from this IP")
    metrics = await run_e2e(adapter, out_dir=tmp_path)
    assert metrics.status == "blocked"
    assert metrics.blockers[0]["code"] == "ip_blocked"
    assert metrics.blockers[0]["http_status"] == 429
    assert metrics.blockers[0]["fabricated"] is False
    assert e2e_exit_code(metrics) == 2
    assert adapter.list_calls == 1  # blocked means stop, never a retry storm


async def test_e2e_network_budget_is_at_most_five_requests() -> None:
    adapter = OfflineAdapter()
    await run_e2e(adapter)
    # listing + fetch through the session, oEmbed counted separately
    assert adapter.observed["network_requests"] == 3
    assert adapter.list_calls == 1
    assert adapter.fetch_calls == 1
    assert adapter.oembed_calls == 1
    assert adapter.observed["network_requests"] <= 5


# --- domain projection (Research-owned payload, written by the track CLI) ------

def test_media_units_match_the_section_5_schema() -> None:
    transcript = build_fixture_transcript()
    units = yc.build_media_units(transcript)
    assert [unit["unit_id"] for unit in units] == ["mu-0000", "mu-0001", "mu-0002"]
    for unit, (start, end), (start_ms, end_ms) in zip(
        units, FIXTURE_CUE_CHAR_RANGES, FIXTURE_CUE_MS_RANGES
    ):
        assert unit["kind"] == "subtitle_cue"
        assert unit["locator"] == f"chars:{start}-{end}"
        assert unit["char_start"] == start and unit["char_end"] == end
        assert unit["start_ms"] == start_ms and unit["end_ms"] == end_ms
        assert unit["cue_hash"] == yc.sha256_text(unit["text"])
        assert unit["language"] == "en"
        assert FIXTURE_TEXT[unit["char_start"] : unit["char_end"]] == unit["text"]


def test_text_units_tile_the_span_without_gap() -> None:
    transcript = build_fixture_transcript()
    media = yc.build_media_units(transcript)
    units = yc.build_text_units(transcript, media, "span:subject")
    assert [unit["start"] for unit in units] == [0, 44, 101]
    assert [unit["end"] for unit in units] == [44, 101, FIXTURE_CHARS]
    for unit, parent in zip(units, media):
        assert unit["parent_id"] == parent["unit_id"]
        assert unit["quote"] == FIXTURE_TEXT[unit["start"] : unit["end"]]
        assert unit["text_hash"] == yc.sha256_text(unit["quote"])
    # first tile includes the trailing newline separator
    assert units[0]["quote"].endswith("\n")
    assert FIXTURE_TEXT[media[0]["char_start"] : media[0]["char_end"]] == media[0]["text"]
    assert units[0]["quote"] != media[0]["text"]


def test_normalized_document_payload_keeps_verification_unverified() -> None:
    transcript = build_fixture_transcript()
    payload = yc.normalized_document_payload(
        transcript,
        artifact_id="artifact:fixture",
        artifact_sha256="ab" * 32,
        source_url="synthetic_fixture_not_youtube",
        fetched_at=None,
        license_value="undetermined (synthetic fixture)",
    )
    assert payload["format"] == "edg.youtube.normalized/v1"
    assert payload["verification"] == "UNVERIFIED"
    assert payload["provenance"]["verification"] == "UNVERIFIED"
    assert payload["coverage"]["char_ratio"] == 1.0
    assert payload["coverage"]["gap_chars"] == 0
    assert payload["coverage"]["media_unit_count"] == 3
    assert payload["coverage"]["text_unit_count"] == 3
    assert payload["artifact"]["sha256"] == "ab" * 32


# --- contract (schema v2) ------------------------------------------------------

def _contract_payload(**overrides) -> dict:
    transcript = build_fixture_transcript()
    observed = {
        "video_id": "ipVxxxqwBQw",
        "canonical_url": "https://www.youtube.com/watch?v=ipVxxxqwBQw",
        "requested": "ipVxxxqwBQw",
        "listing": {"status": "ok", "track_count": 48, "network_requests": 2},
        "fetch": {
            "status": "ok", "snippet_count": 3, "cue_count": 3, "coverage": "full",
            "metadata_source": "oembed", "network_requests": 3,
            "transcript_sha256": FIXTURE_TRANSCRIPT_SHA256,
        },
        "normalize": {
            "status": "ok", "characters": FIXTURE_CHARS, "cues": 3,
            "media_spans": 3, "text_spans": 3, "spans_total": 7, "spans_verified": 7,
            "units_cover_span_without_gap": True,
        },
        "blocker": None,
        "network_requests": 3,
    }
    observed.update(overrides)
    media = yc.build_media_units(transcript)
    text = yc.build_text_units(transcript, media, "span:x")
    return yc.build_contract(
        observed=observed,
        artifact_sha256="ab" * 32,
        transcript=transcript,
        media_units=media,
        text_units=text,
        exact_provenance={
            "artifact_hash_matches_bytes": True,
            "span_slice_matches_quote": True,
            "hash_matches_quote": True,
            "units_inside_span": True,
            "units_cover_span_without_gap": True,
        },
    )


def test_contract_validates_against_schema_v2() -> None:
    contract: SourceContract = load_contract_text(json.dumps(_contract_payload()))
    assert contract.contract_id == "youtube-captions-source"
    assert contract.format == "usdi.source_contract/v2"
    assert contract.status == "experiment_discovery_only"
    assert contract.trust.verification == "UNVERIFIED"
    assert contract.rights.rights_status == "not_reviewed_discovery_only"
    assert contract.rights.redistribution_allowed is None
    assert contract.rights.license == "undetermined"
    assert contract.rights.asr_opt_in.enabled is False
    assert contract.versions.fetch_time_independent is True


def test_contract_supported_capabilities_require_evidence() -> None:
    contract = load_contract_text(json.dumps(_contract_payload()))
    supported = contract.supported_capabilities
    assert "caption_listing" in supported
    assert "caption_fetch" in supported
    assert "cue_media_units" in supported
    assert "text_unit_projection" in supported
    for name in supported:
        assert contract.require_capability(name).is_supported
    with pytest.raises(Exception):
        contract.require_capability("asr_fallback")
    asr = contract.capability("asr_fallback")
    assert asr.status == "unsupported"
    assert "always false" in (asr.reason or "")


def test_contract_documents_the_data_api_v3_cost_line_without_execution() -> None:
    contract = load_contract_text(json.dumps(_contract_payload()))
    assert contract.cost.incurred_usd == 0.0
    labels = [row.label for row in contract.cost.reference_rows]
    assert any("captions.download" in label for label in labels)
    assert all(row.executed is False for row in contract.cost.reference_rows)
    assert all(row.amount_usd == 0.0 for row in contract.cost.reference_rows)
    assert "50 units" in (contract.cost.note or "")


def test_contract_subscribe_is_explicit_unsupported() -> None:
    contract = load_contract_text(json.dumps(_contract_payload()))
    assert contract.subscribe.supported is False
    assert contract.subscribe.unsupported_reason
    phase = contract.phase("subscribe")
    assert phase.status == "unsupported"
    assert phase.reason
    for name in ("discovery", "fetch", "normalize", "version"):
        assert contract.require_phase(name).status == "supported"


def test_contract_blocked_run_declares_blocked_capabilities_and_a_blocker() -> None:
    payload = _contract_payload(
        listing=None,
        fetch=None,
        normalize=None,
        blocker={
            "code": "ip_blocked",
            "stage": "listing",
            "fabricated": False,
            "message": "too many requests",
            "http_status": 429,
            "attempts": [{"attempt": 1, "code": "ip_blocked", "message": "too many requests"}],
        },
    )
    contract = load_contract_text(json.dumps(payload))
    assert contract.capability("caption_fetch").status == "blocked"
    assert contract.phase("discovery").status == "blocked"
    assert contract.phase("fetch").status == "blocked"
    assert len(contract.blockers) == 1
    assert contract.blockers[0].http_status == 429
    assert contract.blockers[0].fabricated is False
    # a blocked capability is never silently supported
    with pytest.raises(Exception):
        contract.require_capability("caption_fetch")


# --- CLI ----------------------------------------------------------------------

def test_run_cli_writes_contract_and_normalized_artifacts(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setattr(yc, "YouTubeCaptionsAdapter", lambda **kwargs: OfflineAdapter())
    code = yc.run_cli(["--out", str(tmp_path)])
    assert code == 0
    contract = load_contract_text((tmp_path / "contract.json").read_text(encoding="utf-8"))
    assert contract.require_capability("caption_fetch").is_supported
    normalized = json.loads((tmp_path / "normalized.json").read_text(encoding="utf-8"))
    assert normalized["format"] == "edg.youtube.normalized/v1"
    assert normalized["verification"] == "UNVERIFIED"
    metrics = json.loads((tmp_path / "youtube_captions.metrics.json").read_text(encoding="utf-8"))
    assert metrics["status"] == "ok"
    assert not (tmp_path / "youtube_captions.blocker.json").exists()


def test_run_cli_blocked_writes_a_typed_blocker_artifact_and_exits_2(
    tmp_path: Path, monkeypatch
) -> None:
    def blocked_adapter(**kwargs):
        adapter = OfflineAdapter(session=FakeSession())
        adapter._fake_session.last_status = 429
        adapter._fake_listing = IpBlocked("throttled")
        return adapter

    monkeypatch.setattr(yc, "YouTubeCaptionsAdapter", blocked_adapter)
    code = yc.run_cli(["--out", str(tmp_path)])
    assert code == 2
    blocker_artifact = json.loads(
        (tmp_path / "youtube_captions.blocker.json").read_text(encoding="utf-8")
    )
    assert blocker_artifact["status"] == "blocked"
    assert blocker_artifact["fabricated"] is False
    assert blocker_artifact["blocker"]["http_status"] == 429
    assert blocker_artifact["policy_tags"]["verification"] == "UNVERIFIED"
    contract = load_contract_text((tmp_path / "contract.json").read_text(encoding="utf-8"))
    assert contract.blockers[0].http_status == 429
    metrics = json.loads((tmp_path / "youtube_captions.metrics.json").read_text(encoding="utf-8"))
    assert metrics["status"] == "blocked"
    assert not (tmp_path / "normalized.json").exists()
