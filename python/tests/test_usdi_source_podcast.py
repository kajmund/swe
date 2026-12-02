"""Offline tests for the podcasts track adapter (swe.usdi.sources.rss_podcast).

Deterministic, no network, no skips.  Fixtures are byte-preserved from the
verified transcripts-track trace (worktree ``podcasts-transcripts``, commit
``a6f55e4``, ``expansive_discovery/workstreams/podcasts_transcripts/out/``);
see ``tests/fixtures/podcast/fixtures_manifest.json`` for the exact mapping
(the two feed fixtures are byte-identical prefixes: first 20 / 15 ``<item>``
elements plus the original ``</channel></rss>`` tail; the VTT and chapters
fixtures are byte-identical full copies).

Every live-path branch is exercised through the offline ``transport`` mapping
(``{url: (bytes, headers) | http_status | exception}``), so typed blockers,
robots gate and §5 verification all run without touching the network.
"""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from urllib.error import URLError

import pytest

from swe.usdi.adapter import (
    DiscoveryResult,
    FetchedArtifact,
    SourceAdapter,
    SourceBlockedError,
)
from swe.usdi.run_usdi_e2e import exit_code, get_adapter, run_e2e
from swe.usdi.source_contract import UnsupportedCapabilityError, load_contract_file
from swe.usdi.span_projection import TimeRange, verify_document
from swe.usdi.sources import rss_podcast as rp
from swe.usdi.sources.rss_podcast import (
    PodcastParseError,
    PodcastRssAdapter,
    build_timed_spans,
    canonical_feed_url,
    chapter_end_ms,
    chapters_to_spans,
    content_hash,
    episode_id,
    feed_id,
    normalize_cue_text,
    parse_chapters_json,
    parse_feed,
    parse_json_transcript,
    parse_srt,
    parse_timestamp_ms,
    parse_transcript_by_type,
    parse_vtt,
    spans_from_cue_rows,
)
from swe.usdi.sources import asr_probe

FIXTURES = Path(__file__).resolve().parent / "fixtures" / "podcast"
SOURCES = Path(__file__).resolve().parents[1] / "swe" / "usdi" / "sources"
CONTRACT_PATH = SOURCES / "rss_podcast" / "contract.json"

PODNEWS_FEED_URL = "https://podnews.net/rss"
PODNEWS_VTT_URL = "https://podnews.net/audio/podnews261202.mp3.vtt"
CHANGELOG_FEED_URL = "https://changelog.com/podcast/feed"
CHANGELOG_CHAPTERS_URL = "https://changelog.com/podcast/693/chapters"

PODNEWS_FEED_BYTES = (FIXTURES / "podnews_feed.xml").read_bytes()
CHANGELOG_FEED_BYTES = (FIXTURES / "changelog_feed.xml").read_bytes()
PODNEWS_VTT_BYTES = (FIXTURES / "podnews_transcript.vtt").read_bytes()
CHANGELOG_CHAPTERS_BYTES = (FIXTURES / "changelog_chapters.json").read_bytes()

PODNEWS_FIRST_GUID = "https://podnews.net/update/acast-acquires-libsyn"


def podnews_transport() -> dict[str, object]:
    return {
        PODNEWS_FEED_URL: (PODNEWS_FEED_BYTES, {"etag": '"b5a868247481a567b0d51a6af5a06a9a"'}),
        PODNEWS_VTT_URL: (PODNEWS_VTT_BYTES, {"content-type": "text/vtt"}),
    }


def adapter(url: str = PODNEWS_FEED_URL, **kwargs: object) -> PodcastRssAdapter:
    return PodcastRssAdapter(url, transport=podnews_transport(), polite_delay_s=0.0, **kwargs)


def podnews_feed_model() -> dict[str, object]:
    return parse_feed(PODNEWS_FEED_BYTES, PODNEWS_FEED_URL)


# ---------------------------------------------------------------------------
# registration / protocol
# ---------------------------------------------------------------------------


def test_adapter_is_registered_with_the_e2e_harness() -> None:
    assert get_adapter("rss_podcast") is PodcastRssAdapter


def test_adapter_satisfies_the_source_adapter_protocol() -> None:
    instance = adapter()
    assert isinstance(instance, SourceAdapter)
    assert instance.source_id == "rss_podcast"


def test_capabilities_include_phases_and_podcast_features() -> None:
    capabilities = adapter().capabilities()
    for phase in ("discovery", "fetch", "normalize"):
        assert phase in capabilities
    for feature in (
        "feed.discovery",
        "podcast.transcript",
        "podcast.chapters",
        "podcast.guid",
        "podcast.enclosure",
        "podcast.version",
    ):
        assert feature in capabilities
    # explicitly unsupported capabilities are never advertised
    assert "podcast.license" not in capabilities
    assert "asr_fallback" not in capabilities


# ---------------------------------------------------------------------------
# identity / hashing (ported vectors from the verified trace)
# ---------------------------------------------------------------------------


def test_feed_id_prefers_podcast_guid() -> None:
    feed = podnews_feed_model()
    assert feed["podcast_guid"] == "9b024349-ccf0-5f69-a609-6b82873eab3c"
    assert feed_id(PODNEWS_FEED_URL, feed["podcast_guid"]) == "feed:guid:9b024349-ccf0-5f69-a609-6b82873eab3c"


def test_feed_id_falls_back_to_url_digest() -> None:
    # trace contract.json: Changelog (no podcast:guid) -> feed:url:ffd674319c22b38a911990f26cfd7db7
    assert feed_id(CHANGELOG_FEED_URL) == "feed:url:ffd674319c22b38a911990f26cfd7db7"


def test_episode_id_requires_a_guid() -> None:
    with pytest.raises(PodcastParseError) as raised:
        episode_id("")
    assert raised.value.code == "missing_episode_guid"
    assert episode_id(PODNEWS_FIRST_GUID) == f"episode:guid:{PODNEWS_FIRST_GUID}"


def test_content_hash_is_fetch_time_independent() -> None:
    episode = {
        "guid": PODNEWS_FIRST_GUID,
        "title": "Acast acquires Libsyn",
        "enclosure_url": "https://op3.dev/example.mp3",
        "enclosure_type": "audio/mpeg",
        "enclosure_length": "4755896",
        "transcript_url": PODNEWS_VTT_URL,
        "transcript_type": "text/vtt",
        "chapters_url": None,
        "duration": 296,
        "published": "Wed, 02 Dec 2026 10:56:49 +0000",
    }
    same = dict(episode, fetched_at="2026-12-02T00:00:00Z", etag='"x"', updated="later")
    assert content_hash(episode) == content_hash(same)
    changed = dict(episode, transcript_url="https://podnews.net/audio/other.vtt")
    assert content_hash(episode) != content_hash(changed)


def test_canonical_feed_url_normalizes_identity() -> None:
    assert canonical_feed_url("HTTPS://Podnews.NET/rss#frag") == "https://podnews.net/rss"
    with pytest.raises(PodcastParseError) as raised:
        canonical_feed_url("ftp://not-http")
    assert raised.value.code == "invalid_feed_url"


# ---------------------------------------------------------------------------
# timestamps / cue text normalization
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("value", "expected_ms"),
    [
        ("00:00.660", 660),
        ("00:03:02.060", 182060),
        ("00:00:05,480", 5480),  # SRT comma form
        ("1:02:03.4", 3723400),
    ],
)
def test_parse_timestamp_ms(value: str, expected_ms: int) -> None:
    assert parse_timestamp_ms(value) == expected_ms


def test_parse_timestamp_ms_refuses_garbage() -> None:
    with pytest.raises(PodcastParseError) as raised:
        parse_timestamp_ms("not a time")
    assert raised.value.code == "invalid_time"


def test_normalize_cue_text_unescapes_and_collapses() -> None:
    assert normalize_cue_text("  Hej&nbsp;  v\u00e4rld\n\n igen ") == "Hej värld igen"


# ---------------------------------------------------------------------------
# transcript parsing (vendored webvtt / pysrt; JSON without a library)
# ---------------------------------------------------------------------------


def test_parse_vtt_fixture_returns_95_cues() -> None:
    cues = parse_vtt(PODNEWS_VTT_BYTES.decode("utf-8"))
    assert len(cues) == 95
    assert cues[0]["start"] == "0:00.660" or parse_timestamp_ms(cues[0]["start"]) == 660
    assert parse_timestamp_ms(cues[0]["start"]) == 660


def test_parse_vtt_refuses_garbage() -> None:
    with pytest.raises(PodcastParseError) as raised:
        parse_vtt("this is not webvtt")
    assert raised.value.code == "invalid_vtt"


def test_parse_srt_minimal() -> None:
    srt = (
        "1\n00:00:01,000 --> 00:00:03,500\nHej <i>världen</i>\n\n"
        "2\n00:00:04,000 --> 00:00:06,000\nAndra raden\n"
    )
    cues = parse_srt(srt)
    assert len(cues) == 2
    assert parse_timestamp_ms(cues[0]["start"]) == 1000
    assert cues[0]["raw_text"] == "Hej världen"


def test_parse_json_transcript_seconds_and_ms_and_segments_shapes() -> None:
    seconds = parse_json_transcript('[{"start": 1.5, "end": 3.25, "text": "a"}, {"start": 3.5, "end": 4.0, "text": "b"}]')
    assert parse_timestamp_ms(seconds[0]["start"]) == 1500
    millis = parse_json_transcript('[{"start_ms": 100, "end_ms": 200, "text": "x"}]')
    assert parse_timestamp_ms(millis[0]["start"]) == 100
    segments = parse_json_transcript('{"segments": [{"start": 0.0, "end": 2.0, "text": "s"}]}')
    assert len(segments) == 1
    with pytest.raises(PodcastParseError) as raised:
        parse_json_transcript('{"not": "a list"}')
    assert raised.value.code == "unsupported_json_transcript"


def test_parse_transcript_by_type_refuses_html() -> None:
    with pytest.raises(PodcastParseError) as raised:
        parse_transcript_by_type("<html></html>", "text/html")
    assert raised.value.code == "unsupported_transcript_type"


# ---------------------------------------------------------------------------
# cue -> joined document + spans
# ---------------------------------------------------------------------------


def test_build_timed_spans_podnews_4124_chars_95_spans() -> None:
    raw_cues = parse_vtt(PODNEWS_VTT_BYTES.decode("utf-8"))
    document, cue_rows, problems = build_timed_spans(raw_cues=raw_cues, media_type="text/vtt")
    assert len(document) == 4124  # trace: 95 cues / 4124 chars
    assert len(cue_rows) == 95
    assert problems == ()
    spans = spans_from_cue_rows(document, cue_rows)
    assert len(spans) == 95
    assert spans[0].span.start == 0 and spans[0].span.end == 64
    assert spans[0].time_range == TimeRange(660, 4970)  # trace: first cue 660 ms
    assert spans[-1].time_range.end_ms == 289520  # trace: last_cue_end_ms


def test_built_spans_verify_against_preserved_bytes_rule_1_to_3() -> None:
    raw_cues = parse_vtt(PODNEWS_VTT_BYTES.decode("utf-8"))
    document, cue_rows, _ = build_timed_spans(raw_cues=raw_cues, media_type="text/vtt")
    spans = spans_from_cue_rows(document, cue_rows)
    report = verify_document(
        document=document,
        spans=spans,
        artifact_bytes=PODNEWS_VTT_BYTES,
        artifact_sha256=hashlib.sha256(PODNEWS_VTT_BYTES).hexdigest(),
    )
    assert report.all_verified
    assert report.spans_verified == 95
    assert report.artifact_hash_matches_bytes is True


def test_build_timed_spans_records_invalid_cues_explicitly() -> None:
    raw_cues = [
        {"start": "bad", "end": "00:00:01.000", "raw_text": "x"},
        {"start": "00:00:02.000", "end": "00:00:01.000", "raw_text": "backwards"},
        {"start": "00:00:03.000", "end": "00:00:04.000", "raw_text": "   "},
        {"start": "00:00:05.000", "end": "00:00:06.000", "raw_text": "ok"},
    ]
    document, cue_rows, problems = build_timed_spans(raw_cues=raw_cues, media_type="text/vtt")
    assert document == "ok"
    assert len(cue_rows) == 1
    assert len(problems) == 3
    assert any("invalid_time" in problem for problem in problems)
    assert any("non_positive_duration" in problem for problem in problems)
    assert any("empty_text" in problem for problem in problems)


# ---------------------------------------------------------------------------
# chapters (Podcastindex 1.2 JSON shape)
# ---------------------------------------------------------------------------


def test_parse_chapters_json_fixture_39_chapters() -> None:
    chapters = parse_chapters_json(CHANGELOG_CHAPTERS_BYTES.decode("utf-8"))
    assert chapters["chapter_count"] == 39
    first = chapters["chapters"][0]
    assert first["start_ms"] == 0
    assert first["title"] == "Welcome to The Changelog"


def test_chapters_to_spans_document_and_time_ranges() -> None:
    chapters = parse_chapters_json(CHANGELOG_CHAPTERS_BYTES.decode("utf-8"))
    document, spans = chapters_to_spans(chapters)
    assert len(spans) == 39
    assert spans[0].time_range == TimeRange(0, 65000)
    assert spans[1].time_range == TimeRange(65000, 283000)
    assert document.count("\n") == 38
    report = verify_document(
        document=document,
        spans=spans,
        artifact_bytes=CHANGELOG_CHAPTERS_BYTES,
        artifact_sha256=hashlib.sha256(CHANGELOG_CHAPTERS_BYTES).hexdigest(),
    )
    assert report.all_verified
    assert spans[2].span.quote.startswith("00:04:43.000\tZach is back!")


def test_chapter_end_ms_prefers_end_time_then_next_start() -> None:
    assert chapter_end_ms({"endTime": 65}, 65000) == 65000
    assert chapter_end_ms({}, 65000) == 65000
    with pytest.raises(PodcastParseError) as raised:
        chapter_end_ms({}, None)
    assert raised.value.code == "chapters_missing_end"


def test_chapters_to_spans_refuses_trailing_missing_end() -> None:
    chapters = {"version": "1.2.0", "chapter_count": 2, "chapters": [
        {"start_ms": 0, "title": "a", "endTime": 5},
        {"start_ms": 10, "title": "b"},
    ]}
    with pytest.raises(PodcastParseError) as raised:
        chapters_to_spans(chapters)
    assert raised.value.code == "chapters_missing_end"


def test_parse_chapters_json_refuses_other_shapes() -> None:
    with pytest.raises(PodcastParseError) as raised:
        parse_chapters_json('[{"startTime": 0}]')
    assert raised.value.code == "unsupported_chapters_json"


# ---------------------------------------------------------------------------
# feed parsing (feedparser projection, ported from pt_fetch.py)
# ---------------------------------------------------------------------------


def test_parse_feed_podnews_projects_feed_and_episodes() -> None:
    feed = podnews_feed_model()
    assert feed["title"] == "Podnews Daily - podcast industry and podcasting news"
    assert feed["updated"] == "Wed, 02 Dec 2026 11:00:15 +0000"
    assert feed["rights"] == "2026 Podnews LLC"  # preserved verbatim
    assert feed["podcast_guid"] == "9b024349-ccf0-5f69-a609-6b82873eab3c"
    assert feed["episode_count"] == 20
    first = feed["episodes"][0]
    assert first["guid"] == PODNEWS_FIRST_GUID
    assert first["duration"] == 296
    assert first["enclosure_type"] == "audio/mpeg"
    assert first["transcript_url"] == PODNEWS_VTT_URL
    assert first["transcript_type"] == "text/vtt"
    assert first["podcast_license_tag"] is None  # no podcast:license tag
    assert first["license"] == "2026 Podnews LLC"  # verbatim rights fallback
    assert first["content_hash"]  # fetch-time independent hash present


def test_parse_feed_refuses_unparsable_bytes() -> None:
    with pytest.raises(PodcastParseError) as raised:
        parse_feed(b"definitely not a feed", "https://example.invalid/feed")
    assert raised.value.code == "feed_not_parseable"


def test_parse_feed_changelog_projects_chapters() -> None:
    feed = parse_feed(CHANGELOG_FEED_BYTES, CHANGELOG_FEED_URL)
    assert feed["rights"] == "All rights reserved"
    assert feed["updated"] is None
    assert all(episode.get("chapters_url") for episode in feed["episodes"])
    assert feed["episodes"][0]["chapters_url"] == CHANGELOG_CHAPTERS_URL


# ---------------------------------------------------------------------------
# discovery (offline transport)
# ---------------------------------------------------------------------------


async def test_discover_podnews_lists_transcript_artifacts_and_unsupported() -> None:
    instance = adapter()
    result = await instance.discover()
    assert isinstance(result, DiscoveryResult)
    assert len(result.artifacts) == 20
    first = result.artifacts[0]
    assert first.artifact_id == f"transcript:{PODNEWS_FIRST_GUID}"
    assert first.source_url == PODNEWS_VTT_URL
    assert first.media_type == "text/vtt"
    assert first.metadata["content_hash"]  # frozen, fetch-time independent
    assert any("podcast.license" in entry for entry in result.unsupported)
    assert any("2026 Podnews LLC" in entry for entry in result.unsupported)  # rights verbatim
    assert any("asr_fallback" in entry for entry in result.unsupported)
    model = instance._feed_model
    assert model is not None
    assert model["version_source"] == "feed_updated"
    assert model["observed_capabilities"]["podcast.guid"] is True
    assert model["observed_capabilities"]["podcast.transcript"] is True
    assert model["observed_capabilities"]["podcast.license"] is False


async def test_discover_changelog_lists_chapters_and_reports_feed_without_updated() -> None:
    transport = {
        CHANGELOG_FEED_URL: (CHANGELOG_FEED_BYTES, {}),
    }
    instance = PodcastRssAdapter(CHANGELOG_FEED_URL, transport=transport, polite_delay_s=0.0)
    result = await instance.discover()
    assert all(artifact.artifact_id.startswith("chapters:") for artifact in result.artifacts)
    assert len(result.artifacts) == 15
    assert result.artifacts[0].source_url == CHANGELOG_CHAPTERS_URL
    assert result.artifacts[0].media_type == "application/json+chapters"
    assert any("All rights reserved" in entry for entry in result.unsupported)
    assert any("content_hash_fallback" in entry for entry in result.unsupported)
    assert instance._feed_model is not None
    assert instance._feed_model["version_source"] == "content_hash_fallback"


async def test_discover_reports_missing_episode_guid() -> None:
    minimal_rss = (
        b'<?xml version="1.0"?><rss version="2.0"><channel><title>t</title>'
        b"<item><title>no guid</title></item></channel></rss>"
    )
    instance = PodcastRssAdapter(
        "https://example.invalid/feed",
        transport={"https://example.invalid/feed": (minimal_rss, {})},
        polite_delay_s=0.0,
    )
    result = await instance.discover()
    assert result.artifacts == ()
    assert any("missing guid" in entry for entry in result.unsupported)


async def test_discover_http_404_becomes_a_typed_blocker() -> None:
    instance = PodcastRssAdapter(
        PODNEWS_FEED_URL, transport={PODNEWS_FEED_URL: 404}, polite_delay_s=0.0
    )
    with pytest.raises(SourceBlockedError) as raised:
        await instance.discover()
    blocker = raised.value.blocker
    assert blocker.code == f"{rp.BLOCKER_FORMAT}:http_404"
    assert blocker.stage == "discovery"
    assert blocker.http_status == 404
    assert blocker.fabricated is False
    assert len(blocker.attempts) == 1  # one polite attempt, then stop


async def test_discover_network_error_becomes_a_typed_blocker() -> None:
    instance = PodcastRssAdapter(
        PODNEWS_FEED_URL,
        transport={PODNEWS_FEED_URL: URLError("connection refused")},
        polite_delay_s=0.0,
    )
    with pytest.raises(SourceBlockedError) as raised:
        await instance.discover()
    assert raised.value.blocker.code == f"{rp.BLOCKER_FORMAT}:network_error"


# ---------------------------------------------------------------------------
# fetch (offline transport, robots gate)
# ---------------------------------------------------------------------------


async def test_fetch_transcript_artifact_preserves_bytes_and_signals(tmp_path: Path) -> None:
    instance = adapter(artifact_dir=tmp_path)
    await instance.discover()
    fetched = await instance.fetch(f"transcript:{PODNEWS_FIRST_GUID}")
    assert fetched.content == PODNEWS_VTT_BYTES
    assert fetched.content_sha256 == hashlib.sha256(PODNEWS_VTT_BYTES).hexdigest()
    assert fetched.media_type == "text/vtt"
    assert [signal.kind for signal in fetched.signals] == ["feed_updated"]
    preserved = sorted((tmp_path / "raw").iterdir())
    assert [path.name for path in preserved] == [
        "feed_https_podnews_net_rss.xml",
        "https_podnews_net_audio_podnews261202_mp3_vtt",
    ]
    assert preserved[0].read_bytes() == PODNEWS_FEED_BYTES
    assert preserved[1].read_bytes() == PODNEWS_VTT_BYTES


async def test_fetch_requires_discovery_first() -> None:
    instance = adapter()
    with pytest.raises(SourceBlockedError) as raised:
        await instance.fetch(f"transcript:{PODNEWS_FIRST_GUID}")
    assert raised.value.blocker.code == f"{rp.BLOCKER_FORMAT}:discovery_required"


async def test_fetch_unknown_artifact_is_a_typed_blocker() -> None:
    instance = adapter()
    await instance.discover()
    with pytest.raises(SourceBlockedError) as raised:
        await instance.fetch("transcript:not-discovered")
    assert raised.value.blocker.code == f"{rp.BLOCKER_FORMAT}:unknown_artifact"


async def test_fetch_respects_robots_denial() -> None:
    transport = podnews_transport()
    transport["https://podnews.net/robots.txt"] = (b"User-agent: *\nDisallow: /\n", {})
    instance = PodcastRssAdapter(PODNEWS_FEED_URL, transport=transport, polite_delay_s=0.0)
    await instance.discover()
    with pytest.raises(SourceBlockedError) as raised:
        await instance.fetch(f"transcript:{PODNEWS_FIRST_GUID}")
    assert raised.value.blocker.code == f"{rp.BLOCKER_FORMAT}:robots_disallow"
    assert raised.value.blocker.fabricated is False


async def test_fetch_http_error_is_a_typed_blocker() -> None:
    transport = podnews_transport()
    transport[PODNEWS_VTT_URL] = 429
    instance = PodcastRssAdapter(PODNEWS_FEED_URL, transport=transport, polite_delay_s=0.0)
    await instance.discover()
    with pytest.raises(SourceBlockedError) as raised:
        await instance.fetch(f"transcript:{PODNEWS_FIRST_GUID}")
    assert raised.value.blocker.code == f"{rp.BLOCKER_FORMAT}:http_429"
    assert raised.value.blocker.http_status == 429


# ---------------------------------------------------------------------------
# normalize (typed blockers, §5 verification)
# ---------------------------------------------------------------------------


async def test_normalize_vtt_full_95_spans_all_exact() -> None:
    instance = adapter()
    await instance.discover()
    fetched = await instance.fetch(f"transcript:{PODNEWS_FIRST_GUID}")
    normalized = await instance.normalize(fetched)
    assert normalized.artifact_id == f"transcript:{PODNEWS_FIRST_GUID}"
    assert len(normalized.document) == 4124
    assert len(normalized.spans) == 95
    report = verify_document(
        document=normalized.document,
        spans=normalized.spans,
        artifact_bytes=fetched.content,
        artifact_sha256=normalized.content_sha256,
    )
    assert report.all_verified
    assert report.spans_verified == 95
    assert normalized.spans[0].time_range == TimeRange(660, 4970)
    # char offsets are whole-document offsets; separator newlines are structural
    assert normalized.document[normalized.spans[0].span.start : normalized.spans[0].span.end] == normalized.spans[0].span.quote


async def test_normalize_invalid_vtt_is_a_typed_blocker() -> None:
    instance = adapter()
    fetched = FetchedArtifact(
        "transcript:x", b"this is not webvtt", media_type="text/vtt", retrieved_at="2026-12-02T00:00:00Z"
    )
    with pytest.raises(SourceBlockedError) as raised:
        await instance.normalize(fetched)
    assert raised.value.blocker.code == f"{rp.BLOCKER_FORMAT}:invalid_vtt"
    assert raised.value.blocker.stage == "normalize"


async def test_normalize_undecodable_bytes_is_a_typed_blocker() -> None:
    instance = adapter()
    fetched = FetchedArtifact("transcript:x", b"\xff\xfe\x00\xff", media_type="text/vtt")
    with pytest.raises(SourceBlockedError) as raised:
        await instance.normalize(fetched)
    assert raised.value.blocker.code == f"{rp.BLOCKER_FORMAT}:undecodable_artifact"


async def test_normalize_unsupported_media_type_is_a_typed_blocker() -> None:
    instance = adapter()
    fetched = FetchedArtifact("transcript:x", b"<html></html>", media_type="text/html")
    with pytest.raises(SourceBlockedError) as raised:
        await instance.normalize(fetched)
    assert raised.value.blocker.code == f"{rp.BLOCKER_FORMAT}:unsupported_transcript_type"


async def test_normalize_no_valid_cues_is_a_typed_blocker() -> None:
    empty_vtt = b"WEBVTT\n\n00:00:00.000 --> 00:00:01.000\n\n"
    instance = adapter()
    fetched = FetchedArtifact("transcript:x", empty_vtt, media_type="text/vtt")
    with pytest.raises(SourceBlockedError) as raised:
        await instance.normalize(fetched)
    assert raised.value.blocker.code == f"{rp.BLOCKER_FORMAT}:no_valid_cues"


async def test_normalize_chapters_artifact_39_spans() -> None:
    transport = {
        CHANGELOG_FEED_URL: (CHANGELOG_FEED_BYTES, {}),
        CHANGELOG_CHAPTERS_URL: (CHANGELOG_CHAPTERS_BYTES, {}),
    }
    instance = PodcastRssAdapter(CHANGELOG_FEED_URL, transport=transport, polite_delay_s=0.0)
    await instance.discover()
    fetched = await instance.fetch("chapters:changelog.com/1/2840")
    normalized = await instance.normalize(fetched)
    assert len(normalized.spans) == 39
    report = verify_document(
        document=normalized.document,
        spans=normalized.spans,
        artifact_bytes=fetched.content,
        artifact_sha256=normalized.content_sha256,
    )
    assert report.all_verified
    assert normalized.spans[0].time_range == TimeRange(0, 65000)


# ---------------------------------------------------------------------------
# full offline e2e through the harness (discovery -> fetch -> normalize -> §5)
# ---------------------------------------------------------------------------


async def test_run_e2e_offline_pipeline_is_ok_and_writes_metrics(tmp_path: Path) -> None:
    instance = adapter()
    report = await run_e2e(instance, out_dir=tmp_path)
    assert report.status == "ok"
    assert report.spans_total == 95
    assert report.spans_verified == 95
    assert report.projected_envelopes == 95
    assert report.verification["artifact_hash_matches_bytes"] is True
    assert report.verification["verification_claim"] == "UNVERIFIED"
    assert exit_code(report) == 0
    metrics = json.loads((tmp_path / "rss_podcast.metrics.json").read_text(encoding="utf-8"))
    assert metrics["format"] == "usdi.e2e_metrics/v1"
    assert metrics["status"] == "ok"
    assert metrics["phases"]["fetch"]["content_sha256"] == hashlib.sha256(PODNEWS_VTT_BYTES).hexdigest()


async def test_run_e2e_blocked_by_robots_exits_2(tmp_path: Path) -> None:
    transport = podnews_transport()
    transport["https://podnews.net/robots.txt"] = (b"User-agent: *\nDisallow: /audio/\n", {})
    instance = PodcastRssAdapter(PODNEWS_FEED_URL, transport=transport, polite_delay_s=0.0)
    report = await run_e2e(instance, out_dir=tmp_path)
    assert report.status == "blocked"
    assert report.blockers[0]["code"] == f"{rp.BLOCKER_FORMAT}:robots_disallow"
    assert report.blockers[0]["fabricated"] is False
    assert exit_code(report) == 2


# ---------------------------------------------------------------------------
# contract.json (schema v2, asr_opt_in default false)
# ---------------------------------------------------------------------------


def test_contract_json_validates_against_schema_v2() -> None:
    contract = load_contract_file(CONTRACT_PATH)
    assert contract.format == "usdi.source_contract/v2"
    assert contract.contract_id == "rss-podcast-source"
    # capabilities fail closed through the typed loader
    assert contract.require_capability("podcast.transcript").is_supported
    assert contract.require_capability("podcast.chapters").is_supported
    with pytest.raises(UnsupportedCapabilityError):
        contract.require_capability("podcast.license")
    with pytest.raises(UnsupportedCapabilityError):
        contract.require_capability("asr_fallback")
    # versioning consts
    assert contract.versions.fetch_time_independent is True
    # rights: license null, verbatim rights rows, asr opt-in default false
    assert contract.rights.license is None
    assert contract.rights.asr_opt_in is not None
    assert contract.rights.asr_opt_in.enabled is False
    assert contract.rights.redistribution_allowed is False
    # cost: incurred zero, reference rows never executed
    assert contract.cost.incurred_usd == 0.0
    assert all(row.executed is False for row in contract.cost.reference_rows)
    # frozen trust labels
    assert contract.trust.trust == "untrusted_discovery"
    assert contract.trust.verification == "UNVERIFIED"
    assert contract.exact_provenance["verification_claim"] == "UNVERIFIED"


def test_contract_lists_observed_rights_verbatim() -> None:
    contract = load_contract_file(CONTRACT_PATH)
    joined = "\n".join(str(item) for item in contract.rights.restrictions)
    assert "2026 Podnews LLC" in joined
    assert "All rights reserved" in joined
    assert "Copyright Sveriges Radio 2026. All rights reserved." in joined


# ---------------------------------------------------------------------------
# ASR probe: blocked without a key, guarded even with one (no fabricated data)
# ---------------------------------------------------------------------------


def test_asr_probe_blocked_report_without_api_key(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    report = asr_probe.run_probe(tmp_path, execute=True)
    assert report["status"] == "blocked"
    assert report["executed"] is False
    assert report["fabricated"] is False
    assert report["blocker"]["code"].endswith(":no_openai_api_key")
    assert report["cost"]["list_price_usd"] == 0.0
    written = json.loads((tmp_path / "asr_probe.json").read_text(encoding="utf-8"))
    assert written["executed"] is False


def test_asr_probe_refuses_without_explicit_execute_flag(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("OPENAI_API_KEY", "test-key-not-used")
    report = asr_probe.run_probe(tmp_path, execute=False)
    assert report["status"] == "blocked"
    assert report["blocker"]["code"].endswith(":no_execute_flag")
    assert "test-key-not-used" not in json.dumps(report)  # the key never leaks


def test_asr_probe_hash_gate_blocks_paid_call_on_mismatch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("OPENAI_API_KEY", "test-key-not-used")

    def fake_get(url: str, **kwargs: object) -> tuple[bytes, dict[str, str]]:  # type: ignore[no-untyped-def]
        return b"not the manifest bytes", {}

    monkeypatch.setattr(asr_probe, "http_get", fake_get)
    report = asr_probe.run_probe(tmp_path, execute=True)
    assert report["status"] == "blocked"
    assert report["blocker"]["code"].endswith(":audio_hash_mismatch")
    assert report["executed"] is False
    assert not (tmp_path / "asr_raw").exists()  # no provider call happened
