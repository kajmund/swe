"""Podcast RSS 2.0 / Podcasting 2.0 source adapter (USDI podcasts track).

Implements the :class:`swe.usdi.adapter.SourceAdapter` seam for podcast feeds:
``discover`` parses a feed and lists timed transcript / JSON chapters artifacts,
``fetch`` retrieves one preserved artifact (polite client, robots gate, typed
blockers), ``normalize`` projects VTT/SRT/JSON cues or Podcastindex 1.2 JSON
chapters onto source-neutral spans with millisecond time ranges via
:mod:`swe.usdi.span_projection`, verifiable by the §5 re-slice rules.

This module is a port, with attribution, of the verified transcripts-track
model/fetch logic:

* ``expansive_discovery/workstreams/podcasts_transcripts/pt_core.py``
  (identity/hashing, cue parsing, transcript build, chapters, typed blocker)
* ``expansive_discovery/workstreams/podcasts_transcripts/pt_fetch.py``
  (polite urllib client, IPv4-first resolution, robots gate, feedparser
  projection)
* worktree ``podcasts-transcripts``, commit ``a6f55e4`` (trace artifacts under
  ``.../podcasts_transcripts/out/``).

Adaptations to the SWE seam (deliberate, documented):

* hashes are plain 64-hex (core ``_SHA256_RE``), not ``sha256:``-prefixed;
* cues project to :class:`~swe.usdi.span_projection.TimedSpan` (char window +
  ``TimeRange``) instead of the trace's span dicts;
* refusals raise :class:`~swe.usdi.adapter.SourceBlockedError` carrying a
  typed :class:`~swe.usdi.source_contract.SourceBlocker` (``fabricated`` is
  always false, one attempt, no retry loop) instead of writing blocker JSON.

Fail-closed, never fabricating:

* an episode without a guid is refused for identity (``episode:guid``);
* a feed without timed ``podcast:transcript`` tags yields no transcript
  artifact -- the gap is reported, never synthesized (``asr_fallback`` is
  unsupported; the opt-in ASR probe is a separate, guarded script
  :mod:`swe.usdi.sources.asr_probe`);
* ``podcast:license`` is absent on all probed feeds (0/4 in the trace); the
  feed-level rights/copyright line is preserved verbatim and reported,
  ``license`` is projected as null;
* an undecodable or unparsable artifact is a typed blocker, exit 2.

Vendored parsers (feedparser, webvtt-py, pysrt) live in ``_vendor`` next to
this file; a missing library is a typed blocker (``missing_<lib>``), never a
silent weaker parse.

Static registration: importing this module registers the adapter with the e2e
harness (``register_adapter``); run it via ``python -m swe.usdi.sources.rss_podcast
--feed URL --out DIR`` or drive :func:`swe.usdi.run_usdi_e2e.run_e2e` with an
instance directly.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import socket
import sys
import time
import unicodedata
from collections.abc import Mapping, Sequence
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit, urlunsplit
from urllib.request import Request, urlopen

from swe.usdi.adapter import (
    DiscoveryResult,
    FetchedArtifact,
    NormalizedDocument,
    SourceArtifactRef,
    SourceBlockedError,
)
from swe.usdi.run_usdi_e2e import register_adapter
from swe.usdi.source_contract import BlockAttempt, SourceBlocker
from swe.usdi.source_subscription import SIGNAL_ETAG, SIGNAL_FEED_UPDATED, VersionSignal
from swe.usdi.span_projection import (
    SpanRef,
    TimeRange,
    TimedSpan,
    ms_to_timestamp,
    sha256_text,
)

# ---------------------------------------------------------------------------
# formats and constants
# ---------------------------------------------------------------------------

#: Typed blocker origin (trace ``edg.podcast.blocker/v1``); the sub-code names
#: the observed condition (``http_404``, ``robots_disallow``, ...).
BLOCKER_FORMAT = "edg.podcast.blocker/v1"

CAPABILITY_FEED_DISCOVERY = "feed.discovery"
CAPABILITY_TRANSCRIPT = "podcast.transcript"
CAPABILITY_CHAPTERS = "podcast.chapters"
CAPABILITY_GUID = "podcast.guid"
CAPABILITY_ENCLOSURE = "podcast.enclosure"
CAPABILITY_VERSION = "podcast.version"
#: Explicitly unsupported (reported, never synthesized): the license tag is
#: absent on all probed feeds and ASR is an out-of-band opt-in probe.
CAPABILITY_LICENSE = "podcast.license"
CAPABILITY_ASR_FALLBACK = "asr_fallback"

#: Media types the adapter treats as *timed* transcripts.  ``text/html``
#: transcript pages are not timed artifacts and are reported, not fetched.
TIMED_TRANSCRIPT_TYPES = frozenset(
    {
        "text/vtt",
        "application/vtt",
        "text/webvtt",
        "application/x-subrip",
        "text/srt",
        "application/json",
        "application/transcript+json",
    }
)
CHAPTERS_MEDIA_TYPE = "application/json+chapters"

USER_AGENT = "edg-podcast-usdi/1.0 (public podcast RSS research; no login)"
TIMEOUT_S = 30.0
MAX_ATTEMPTS = 1  # be polite: no retry hammering
POLITE_DELAY_S = 1.0  # small pause between network calls

_VENDOR = Path(__file__).resolve().parent / "_vendor"
if str(_VENDOR) not in sys.path:
    sys.path.insert(0, str(_VENDOR))

#: Default feed URL set by the CLI driver (``python -m swe.usdi.sources.rss_podcast``)
#: so the statically registered adapter class can be constructed by the e2e
#: harness without arguments.  Programmatic use passes ``feed_url=`` directly.
DEFAULT_FEED_URL: str | None = None
DEFAULT_ARTIFACT_DIR: Path | None = None

# This host has no usable IPv6 route for some endpoints; urllib otherwise
# waits for the IPv6 connect timeout before falling back to IPv4.  The same
# IPv4-first resolution is documented in
# expansive_discovery/workstreams/asr_external/common.py:56-64 (trace).
_ORIG_GETADDRINFO = socket.getaddrinfo


def _ipv4_first(host: str, port: int, family: int = 0, type: int = 0, proto: int = 0, flags: int = 0) -> Any:  # type: ignore[misc]
    infos = _ORIG_GETADDRINFO(host, port, family, type, proto, flags)
    v4 = [row for row in infos if row[0] == socket.AF_INET]
    return v4 or infos


socket.getaddrinfo = _ipv4_first


class PodcastParseError(Exception):
    """A deterministic refusal with a stable machine-readable code."""

    def __init__(self, code: str, message: str, *, details: Mapping[str, Any] | None = None) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.details = dict(details or {})


def blocker(stage: str, sub_code: str, message: str, *, http_status: int | None = None) -> SourceBlockedError:
    """Build the typed blocker; ``fabricated`` is always false (const)."""

    return SourceBlockedError(
        SourceBlocker(
            code=f"{BLOCKER_FORMAT}:{sub_code}",
            stage=stage,
            message=message[:2000],
            http_status=http_status,
            # one polite attempt observed, then the caller stops (no retry loop)
            attempts=(BlockAttempt(attempt=MAX_ATTEMPTS, code=sub_code, message=message[:2000]),),
        )
    )


def now_utc() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


# ---------------------------------------------------------------------------
# hashing / identity (ported from pt_core.py, plain-hex adaptation)
# ---------------------------------------------------------------------------


def _canonical_json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sha256_json(value: Any) -> str:
    return sha256_text(_canonical_json(value))


def canonical_feed_url(raw: str) -> str:
    """Normalize a feed URL for stable identity (scheme, host lower, strip fragment)."""

    raw = str(raw or "").strip()
    if not raw:
        raise PodcastParseError("empty_feed_url", "feed URL is empty")
    parts = urlsplit(raw if "://" in raw else "https://" + raw)
    if parts.scheme not in {"http", "https"} or not parts.hostname:
        raise PodcastParseError("invalid_feed_url", f"not an http(s) URL: {raw!r}")
    host = (parts.hostname or "").lower()
    path = parts.path or "/"
    return urlunsplit((parts.scheme.lower(), host, path, parts.query, ""))


def feed_id(feed_url: str, podcast_guid: str | None = None) -> str:
    """Stable feed identity: podcast:guid when present, else URL digest."""

    if podcast_guid:
        return "feed:guid:" + podcast_guid
    return "feed:url:" + hashlib.sha256(canonical_feed_url(feed_url).encode("utf-8")).hexdigest()[:32]


def episode_id(guid: str) -> str:
    """Stable episode identity from the episode GUID (content-addressable)."""

    if not str(guid or "").strip():
        raise PodcastParseError("missing_episode_guid", "episode has no guid; identity would not be stable")
    return "episode:guid:" + str(guid).strip()


def content_hash(episode: Mapping[str, Any]) -> str:
    """Content hash of an episode, independent of fetch time.

    Only content fields participate; ``fetched_at`` and feed-level
    ``updated``/``etag`` are excluded by construction (trace contract).
    """

    fields = {
        "guid": episode.get("guid"),
        "title": episode.get("title"),
        "enclosure_url": episode.get("enclosure_url"),
        "enclosure_type": episode.get("enclosure_type"),
        "enclosure_length": episode.get("enclosure_length"),
        "transcript_url": episode.get("transcript_url"),
        "transcript_type": episode.get("transcript_type"),
        "chapters_url": episode.get("chapters_url"),
        "duration": episode.get("duration"),
        "published": episode.get("published"),
    }
    return sha256_json(fields)


# ---------------------------------------------------------------------------
# timestamp / text normalization (ported from pt_core.py)
# ---------------------------------------------------------------------------

_VTT_TIMESTAMP_RE = re.compile(
    r"^(?:(?P<hours>\d+):)?(?P<minutes>\d{1,2}):(?P<seconds>\d{1,2})[.,](?P<millis>\d{1,3})\s*$"
)
_SRT_TIMESTAMP_RE = re.compile(
    r"^(?P<hours>\d+):(?P<minutes>\d{2}):(?P<seconds>\d{2})[,.](?P<millis>\d{1,3})$"
)


def parse_timestamp_ms(value: str) -> int:
    """Parse a VTT/SRT timestamp (``MM:SS.mmm`` or ``HH:MM:SS.mmm``) to integer ms."""

    raw = str(value or "").strip()
    match = _VTT_TIMESTAMP_RE.fullmatch(raw) or _SRT_TIMESTAMP_RE.fullmatch(raw)
    if not match:
        raise PodcastParseError("invalid_time", f"not a VTT/SRT timestamp: {value!r}")
    hours = int(match.group("hours") or 0)
    minutes = int(match.group("minutes"))
    seconds = int(match.group("seconds"))
    millis = int((match.group("millis") or "0").ljust(3, "0")[:3])
    return ((hours * 60 + minutes) * 60 + seconds) * 1000 + millis


def normalize_cue_text(raw: str) -> str:
    """Normalize one cue; the normalized text is what char offsets index."""

    import html

    text = html.unescape(str(raw or ""))
    text = text.replace("\u00a0", " ").replace("\u200b", "")
    text = unicodedata.normalize("NFC", text)
    text = re.sub(r"\s+", " ", text).strip()
    return text


def format_timestamp(ms: int | None) -> str:
    return ms_to_timestamp(max(0, int(ms))) if ms is not None else ""


# ---------------------------------------------------------------------------
# transcript artifact parsing: VTT / SRT / JSON (ported, vendored libs)
# ---------------------------------------------------------------------------


def parse_vtt(text: str) -> list[dict[str, Any]]:
    """Parse WebVTT with the established ``webvtt-py`` library (vendored)."""

    try:
        import webvtt
    except ImportError as error:  # pragma: no cover - vendored dependency
        raise PodcastParseError("missing_webvtt", "webvtt-py is not installed in _vendor") from error
    try:
        parsed = webvtt.WebVTT.from_string(text)
    except Exception as error:  # noqa: BLE001 - typed refusal, never fabricate
        raise PodcastParseError(
            "invalid_vtt", f"webvtt-py refused the file: {type(error).__name__}: {str(error)[:200]}"
        ) from error
    cues: list[dict[str, Any]] = []
    for caption in parsed.captions:
        cues.append(
            {
                "start": str(caption.start or "0"),
                "end": str(caption.end or "0"),
                "raw_text": str(caption.text or ""),
            }
        )
    return cues


def parse_srt(text: str) -> list[dict[str, Any]]:
    """Parse SubRip with the established ``pysrt`` library (vendored)."""

    try:
        import pysrt
    except ImportError as error:  # pragma: no cover - vendored dependency
        raise PodcastParseError("missing_pysrt", "pysrt is not installed in _vendor") from error
    try:
        parsed = pysrt.from_string(text)
    except Exception as error:  # noqa: BLE001 - typed refusal, never fabricate
        raise PodcastParseError(
            "invalid_srt", f"pysrt refused the file: {type(error).__name__}: {str(error)[:200]}"
        ) from error
    cues: list[dict[str, Any]] = []
    for item in parsed:
        raw_text = re.sub(r"<[^>]+>", "", str(item.text or "")).strip()
        cues.append(
            {
                "start": format_timestamp(int(item.start.ordinal)),
                "end": format_timestamp(int(item.end.ordinal)),
                "raw_text": raw_text,
            }
        )
    return cues


def parse_json_transcript(text: str) -> list[dict[str, Any]]:
    """Parse JSON transcripts: cue lists with ``start``/``end`` (seconds, number)
    or ``start_ms``/``end_ms``, and the verbose-json ASR ``{"segments": [...]}``
    shape (reused reference shape, not re-run here).

    Seconds floats are converted to millisecond timestamps here (adaptation
    over the trace, which dropped bare-seconds cues as invalid): the emitted
    ``start``/``end`` strings are exact ``HH:MM:SS.mmm`` forms.
    """

    data = json.loads(text)
    if isinstance(data, dict) and isinstance(data.get("segments"), list):
        data = data["segments"]
    if not isinstance(data, list):
        raise PodcastParseError("unsupported_json_transcript", "transcript JSON is not a cue list")
    cues: list[dict[str, Any]] = []
    for row in data:
        if not isinstance(row, dict) or "text" not in row:
            continue
        if "start_ms" in row and "end_ms" in row:
            cues.append(
                {
                    "start": ms_to_timestamp(int(round(float(row["start_ms"])))),
                    "end": ms_to_timestamp(int(round(float(row["end_ms"])))),
                    "raw_text": str(row["text"]),
                }
            )
        elif "start" in row and "end" in row:
            cues.append(
                {
                    "start": ms_to_timestamp(int(round(float(row["start"]) * 1000.0))),
                    "end": ms_to_timestamp(int(round(float(row["end"]) * 1000.0))),
                    "raw_text": str(row["text"]),
                }
            )
    return cues


def parse_transcript_by_type(text: str, media_type: str) -> list[dict[str, Any]]:
    """Dispatch on the declared media type; unknown types are a typed refusal."""

    mime = (media_type or "").split(";")[0].strip().lower()
    if mime in {"text/vtt", "application/vtt", "text/webvtt"}:
        return parse_vtt(text)
    if mime in {"application/x-subrip", "text/srt"}:
        return parse_srt(text)
    if mime in {"application/json", "application/transcript+json"}:
        return parse_json_transcript(text)
    raise PodcastParseError("unsupported_transcript_type", f"no parser for media type {media_type!r}")


# ---------------------------------------------------------------------------
# cue -> joined text + spans (ported build_transcript core, timed spans)
# ---------------------------------------------------------------------------


def build_timed_spans(
    *,
    raw_cues: Sequence[Mapping[str, Any]],
    media_type: str,
) -> tuple[str, list[dict[str, Any]], tuple[str, ...]]:
    """Join valid cues into one document and project timed spans.

    Returns ``(document, cue_rows, problems)`` where each cue row carries
    ``char_start``/``char_end`` into the joined document and ``problems``
    lists every dropped cue explicitly (never silently).  The newline
    separator between cues belongs to the document, not to a cue span.
    """

    valid: list[dict[str, Any]] = []
    problems: list[str] = []
    for index, raw in enumerate(raw_cues):
        try:
            start_ms = parse_timestamp_ms(str(raw.get("start") or ""))
            end_ms = parse_timestamp_ms(str(raw.get("end") or ""))
        except PodcastParseError as error:
            problems.append(f"invalid_cue[{index}]: invalid_time: {error.message}")
            continue
        cue_text = normalize_cue_text(str(raw.get("raw_text") or ""))
        if not cue_text:
            problems.append(f"invalid_cue[{index}]: empty_text")
            continue
        if end_ms <= start_ms:
            problems.append(f"invalid_cue[{index}]: non_positive_duration")
            continue
        valid.append({"start_ms": start_ms, "end_ms": end_ms, "text": cue_text})
    valid.sort(key=lambda cue: cue["start_ms"])  # Python sort is stable

    parts: list[str] = []
    cursor = 0
    for cue in valid:
        if parts:
            cursor += 1  # newline separator belongs to the document
        cue["char_start"] = cursor
        cue["char_end"] = cursor + len(cue["text"])
        cursor = cue["char_end"]
        parts.append(cue["text"])
    document = "\n".join(parts)
    offset_ok = all(document[cue["char_start"] : cue["char_end"]] == cue["text"] for cue in valid)
    if not offset_ok:
        raise PodcastParseError("offset_check_failed", "cue character offsets do not slice the document")
    return document, valid, tuple(problems)


def spans_from_cue_rows(document: str, cue_rows: Sequence[Mapping[str, Any]]) -> tuple[TimedSpan, ...]:
    """One :class:`TimedSpan` per cue: char window + quote hash + time range."""

    spans: list[TimedSpan] = []
    for cue in cue_rows:
        start = int(cue["char_start"])
        end = int(cue["char_end"])
        quote = document[start:end]
        if quote != cue["text"]:
            raise PodcastParseError("offset_check_failed", "cue does not slice the document")
        spans.append(
            TimedSpan(
                SpanRef(start, end, sha256_text(quote), quote=quote),
                TimeRange(int(cue["start_ms"]), int(cue["end_ms"])),
            )
        )
    return tuple(spans)


# ---------------------------------------------------------------------------
# chapters (podcast:chapters, Podcastindex 1.2 JSON shape; ported)
# ---------------------------------------------------------------------------


def parse_chapters_json(text: str) -> dict[str, Any]:
    """Parse the Podcastindex 1.2 JSON chapters shape into chapter rows."""

    data = json.loads(text)
    if not isinstance(data, dict):
        raise PodcastParseError("unsupported_chapters_json", "chapters JSON is not Podcastindex-shaped")
    version = str(data.get("version", "1.2"))
    if isinstance(data, dict) and isinstance(data.get("chapters"), list):
        chapters: list[dict[str, Any]] = []
        for row in data["chapters"]:
            chapters.append(
                {
                    "start_ms": int(round(float(row.get("startTime", 0)) * 1000)),
                    "title": str(row.get("title") or ""),
                    "url": row.get("url"),
                    "endTime": row.get("endTime"),
                }
            )
        chapters.sort(key=lambda row: row["start_ms"])
        return {"version": version, "chapter_count": len(chapters), "chapters": chapters}
    raise PodcastParseError("unsupported_chapters_json", "chapters JSON is not Podcastindex-shaped")


def chapter_end_ms(row: Mapping[str, Any], next_start_ms: int | None) -> int:
    """Resolve a chapter's end: explicit ``endTime`` (seconds), else the next
    chapter's start.  A trailing chapter with neither is refused -- never
    approximated (fail-closed)."""

    end_time = row.get("endTime")
    if end_time is not None:
        return int(round(float(end_time) * 1000))
    if next_start_ms is not None:
        return next_start_ms
    raise PodcastParseError(
        "chapters_missing_end",
        f"chapter {row.get('title')!r} has no endTime and no successor; end cannot be derived",
    )


def chapters_to_spans(chapters: Mapping[str, Any]) -> tuple[str, tuple[TimedSpan, ...]]:
    """Project chapter rows onto a one-line-per-chapter document with timed spans."""

    rows = list(chapters.get("chapters") or [])
    if not rows:
        raise PodcastParseError("no_chapters", "chapters artifact has no chapter rows")
    lines: list[str] = []
    spans: list[TimedSpan] = []
    for index, row in enumerate(rows):
        next_start = int(rows[index + 1]["start_ms"]) if index + 1 < len(rows) else None
        end_ms = chapter_end_ms(row, next_start)
        lines.append(f"{format_timestamp(int(row['start_ms']))}\t{row['title']}")
        spans.append((int(row["start_ms"]), end_ms))
    document = "\n".join(lines)
    cursor = 0
    timed: list[TimedSpan] = []
    for (start_ms, end_ms), line in zip(spans, lines):
        start, end = cursor, cursor + len(line)
        timed.append(
            TimedSpan(
                SpanRef(start, end, sha256_text(line), quote=line),
                TimeRange(start_ms, end_ms),
            )
        )
        cursor = end + 1  # newline separator
    return document, tuple(timed)


# ---------------------------------------------------------------------------
# transport: live polite client + offline mapping (both behind one async get)
# ---------------------------------------------------------------------------


def http_get_live(url: str, *, timeout: float = TIMEOUT_S) -> tuple[bytes, dict[str, str]]:
    """One polite GET with a finite timeout; returns (bytes, lower-cased headers)."""

    request = Request(url, headers={"User-Agent": USER_AGENT, "Accept": "*/*"})
    with urlopen(request, timeout=timeout) as response:
        data = response.read()
        headers = {key.lower(): value for key, value in dict(response.headers).items()}
        return data, headers


class TransportMiss(Exception):
    """The offline transport has no entry for a URL (typed blocker upstream)."""

    def __init__(self, url: str) -> None:
        super().__init__(f"no transport entry for {url}")
        self.url = url


async def transport_get(
    url: str,
    transport: Mapping[str, Any] | None,
    *,
    polite_delay_s: float = POLITE_DELAY_S,
) -> tuple[bytes, dict[str, str]]:
    """One GET through the live client or the offline ``transport`` mapping.

    Offline values are ``(bytes, headers)`` tuples, an ``int`` HTTP status, or
    an exception instance to raise.  A missing entry is a typed transport miss.
    """

    if transport is not None:
        if url not in transport:
            raise TransportMiss(url)
        value = transport[url]
        if isinstance(value, BaseException):
            raise value
        if isinstance(value, int):
            raise HTTPError(url, value, f"HTTP {value} (offline transport)", None, None)  # type: ignore[arg-type]
        data, headers = value
        return bytes(data), {str(k).lower(): str(v) for k, v in dict(headers).items()}
    if polite_delay_s > 0:
        time.sleep(polite_delay_s)
    return http_get_live(url)


async def robots_allows(url: str, transport: Mapping[str, Any] | None) -> dict[str, Any]:
    """Check robots.txt for the artifact host (one request, same transport).

    ``{"allowed": bool, "status": "ok"|"no_robots"|"denied"|"error"}``.  A
    ``no_robots`` (404/410, or absent from an offline transport) is recorded
    honestly; the caller proceeds, since one polite fetch of a transcript URL
    advertised by the feed itself is the feed author's intent (trace policy).
    """

    from urllib.parse import urlparse

    parsed = urlparse(url)
    base = f"{parsed.scheme}://{parsed.netloc}"
    robots_url = f"{base}/robots.txt"
    network_call = transport is None
    try:
        data, _ = await transport_get(robots_url, transport, polite_delay_s=0.0)
        text = data.decode("utf-8", "replace")
        path = parsed.path or "/"
        allowed = True
        for line in text.splitlines():
            line = line.strip()
            if not line or line.startswith("#") or ":" not in line:
                continue
            field, _, value = line.partition(":")
            field, value = field.strip().lower(), value.strip()
            if field == "user-agent":
                if value == "*" or "edg-podcast" in value.lower():
                    allowed = True
            elif field == "disallow":
                if value and (path.startswith(value) or value == "/"):
                    allowed = False
            elif field == "allow" and value:
                if path.startswith(value):
                    allowed = True
        return {"allowed": allowed, "status": "ok", "robots_url": robots_url, "network_call": network_call}
    except HTTPError as error:
        if error.code in (404, 410):
            return {"allowed": True, "status": "no_robots", "robots_url": robots_url, "network_call": network_call}
        return {
            "allowed": False,
            "status": "error",
            "robots_url": robots_url,
            "detail": f"HTTP {error.code}",
            "network_call": network_call,
        }
    except TransportMiss:
        # an offline transport without a robots.txt entry simulates no robots.txt
        return {"allowed": True, "status": "no_robots", "robots_url": robots_url, "network_call": False}
    except (URLError, OSError) as error:
        return {
            "allowed": False,
            "status": "error",
            "robots_url": robots_url,
            "detail": str(error)[:200],
            "network_call": network_call,
        }


# ---------------------------------------------------------------------------
# feed parsing (ported from pt_fetch.py parse_feed_xml / parse_episode)
# ---------------------------------------------------------------------------

_HTML_TAG_RE = re.compile(r"<[^>]+>")


def _strip_html(value: str) -> str:
    return _HTML_TAG_RE.sub(" ", str(value or "")).strip()


def _namespace_values(entry: Mapping[str, Any], prefix: str, tag: str) -> list[Any]:
    """feedparser exposes namespace elements under several key spellings."""

    spellings = [f"{prefix}_{tag}", f"{prefix}{tag}", tag]
    for spelling in spellings:
        value = entry.get(spelling)
        if isinstance(value, list) and value:
            return value
        if value not in (None, "", []):
            return [value]
    return []


def _first(values: Sequence[Any]) -> Any:
    if not values:
        return None
    value = values[0]
    if isinstance(value, dict):
        for key in ("guid", "#text", "value", "url", "href"):
            if key in value and value[key] not in (None, ""):
                return value[key]
        return None
    return str(value)


def _pick_enclosure(entry: Mapping[str, Any]) -> dict[str, Any] | None:
    enclosures = entry.get("enclosures") or []
    if enclosures:
        best = sorted(
            enclosures, key=lambda e: (0 if str(e.get("type") or "").startswith("audio/") else 1,)
        )[0]
        return {
            "url": str(best.get("href") or best.get("url") or ""),
            "type": str(best.get("type") or ""),
            "length": best.get("length"),
        }
    return None


def _duration_seconds(entry: Mapping[str, Any]) -> int | None:
    raw = _first(_namespace_values(entry, "itunes", "duration"))
    if raw in (None, ""):
        raw = entry.get("itunes_duration")
    if raw in (None, ""):
        return None
    value = str(raw).strip()
    if ":" in value:
        parts = value.split(":")
        try:
            return int(parts[0]) * 3600 + int(parts[1]) * 60 + int(float(parts[2]))
        except (ValueError, IndexError):
            return None
    try:
        return int(round(float(value)))
    except ValueError:
        return None


def _attr_url(value: Any) -> str | None:
    if isinstance(value, dict):
        return str(value.get("url") or value.get("href") or "") or None
    return str(value) if value else None


def _attr_type(value: Any) -> str | None:
    if isinstance(value, dict):
        return str(value.get("type") or "") or None
    return None


def _attr_language(value: Any) -> str | None:
    if isinstance(value, dict):
        return str(value.get("language") or "") or None
    return None


def parse_feed(xml_bytes: bytes, feed_url: str) -> dict[str, Any]:
    """Parse RSS with feedparser and project feed-level fields + podcast:* tags."""

    try:
        import feedparser
    except ImportError as error:  # pragma: no cover - vendored dependency
        raise PodcastParseError("missing_feedparser", "feedparser is not installed in _vendor") from error
    parsed = feedparser.parse(xml_bytes)
    if parsed.bozo and not parsed.entries:
        raise PodcastParseError(
            "feed_not_parseable",
            f"feedparser: {getattr(parsed, 'bozo_exception', 'unknown error')}",
            details={"feed_url": feed_url},
        )
    feed = parsed.feed
    feed_rights = str(feed.get("rights") or feed.get("copyright") or "") or None
    feed_title = str(feed.get("title") or "")
    episodes = [
        parse_episode(entry, feed_rights=feed_rights, feed_title=feed_title) for entry in parsed.entries
    ]
    return {
        "feed_url": canonical_feed_url(feed_url),
        "title": feed_title,
        "language": str(feed.get("language") or ""),
        "updated": str(feed.get("updated") or "") or None,
        #: rights/copyright line preserved verbatim; license capability is
        #: unsupported (0/4 probed feeds carry podcast:license).
        "rights": feed_rights,
        "podcast_guid": _first(_namespace_values(feed, "podcast", "guid")),
        "podcast_license": _first(_namespace_values(feed, "podcast", "license")),
        "episode_count": len(parsed.entries),
        "bozo": bool(parsed.bozo),
        "episodes": episodes,
    }


def parse_episode(
    entry: Mapping[str, Any], *, feed_rights: str | None = None, feed_title: str | None = None
) -> dict[str, Any]:
    """Project one feedparser entry into the episode model (no network)."""

    guid = str(entry.get("guid") or entry.get("id") or "")
    enclosure = _pick_enclosure(entry)
    transcript = _namespace_values(entry, "podcast", "transcript")[:1]
    chapters = _namespace_values(entry, "podcast", "chapters")[:1]
    license_tag = _first(_namespace_values(entry, "podcast", "license"))
    episode = {
        "guid": guid,
        "title": str(entry.get("title") or ""),
        "description": _strip_html(str(entry.get("description") or entry.get("summary") or "")),
        "published": str(entry.get("published") or "") or None,
        "updated": str(entry.get("updated") or "") or None,
        "duration": _duration_seconds(entry),
        "author": str(entry.get("author") or ""),
        "enclosure_url": enclosure.get("url") if enclosure else None,
        "enclosure_type": enclosure.get("type") if enclosure else None,
        "enclosure_length": enclosure.get("length") if enclosure else None,
        "transcript_url": _attr_url(transcript[0]) if transcript else None,
        "transcript_type": _attr_type(transcript[0]) if transcript else None,
        "transcript_language": _attr_language(transcript[0]) if transcript else None,
        "chapters_url": _attr_url(chapters[0]) if chapters else None,
        "chapters_type": _attr_type(chapters[0]) if chapters else None,
        #: the podcast:license TAG itself (None when absent); the separate
        #: ``license`` field below carries the verbatim rights fallback only.
        "podcast_license_tag": license_tag,
        "license": license_tag or feed_rights,
        "program": str(entry.get("itunes_author") or entry.get("author") or feed_title or ""),
        "content_hash": None,
    }
    episode["content_hash"] = content_hash(episode) if guid else None
    return episode


# ---------------------------------------------------------------------------
# the adapter
# ---------------------------------------------------------------------------


class PodcastRssAdapter:
    """SourceAdapter for podcast RSS / Podcasting 2.0 feeds.

    Construct with ``feed_url=`` and an optional offline ``transport`` mapping
    (``{url: (bytes, headers) | int | exception}``) for deterministic tests;
    without a transport the adapter uses the polite live client.  The
    parameterless constructor (used by the static e2e registry) reads the
    module-level ``DEFAULT_FEED_URL``/``DEFAULT_ARTIFACT_DIR`` set by the CLI
    driver.
    """

    def __init__(
        self,
        feed_url: str | None = None,
        *,
        transport: Mapping[str, Any] | None = None,
        artifact_dir: str | Path | None = None,
        robots_check: bool = True,
        polite_delay_s: float = POLITE_DELAY_S,
    ) -> None:
        resolved = feed_url or DEFAULT_FEED_URL
        if not resolved:
            raise ValueError("feed_url is required (or set DEFAULT_FEED_URL)")
        self._feed_url = str(resolved)
        self._transport = transport
        self._artifact_dir = Path(artifact_dir) if artifact_dir is not None else (
            DEFAULT_ARTIFACT_DIR if DEFAULT_ARTIFACT_DIR is not None else None
        )
        self._robots_check = robots_check
        self._polite_delay_s = polite_delay_s
        self._discovery: DiscoveryResult | None = None
        self._feed_model: dict[str, Any] | None = None
        self._network_calls = 0

    @property
    def source_id(self) -> str:
        return "rss_podcast"

    def capabilities(self) -> frozenset[str]:
        """Adapter phases plus the podcast capabilities this adapter implements.

        Per-feed presence is reported by :meth:`discover` (observed flags in
        artifact metadata, explicit ``unsupported`` entries) -- a feed without
        a tag never yields a fabricated artifact (declared ∩ observed,
        fail-closed).
        """

        return frozenset(
            {
                "discovery",
                "fetch",
                "normalize",
                CAPABILITY_FEED_DISCOVERY,
                CAPABILITY_TRANSCRIPT,
                CAPABILITY_CHAPTERS,
                CAPABILITY_GUID,
                CAPABILITY_ENCLOSURE,
                CAPABILITY_VERSION,
            }
        )

    async def _get(self, url: str) -> tuple[bytes, dict[str, str]]:
        data, headers = await transport_get(url, self._transport, polite_delay_s=self._polite_delay_s)
        self._network_calls += 1
        return data, headers

    async def discover(self) -> DiscoveryResult:
        """Fetch + parse the feed; list transcript/chapters artifacts.

        Feed-level ``podcast:license`` (0/4 probed feeds) and ``asr_fallback``
        are reported as explicit unsupported entries; the feed rights line is
        preserved verbatim.  Episodes without a guid are refused for identity.
        """

        try:
            data, headers = await self._get(self._feed_url)
        except HTTPError as error:
            raise blocker("discovery", f"http_{error.code}", f"HTTP {error.code} fetching feed",
                          http_status=error.code) from error
        except (URLError, OSError) as error:
            raise blocker("discovery", "network_error",
                          f"{type(error).__name__}: {str(error)[:300]}") from error
        except TransportMiss as error:
            raise blocker("discovery", "transport_miss", str(error)) from error
        if self._artifact_dir is not None:
            # preserve the feed bytes too, so discovery is re-verifiable
            raw_dir = self._artifact_dir / "raw"
            raw_dir.mkdir(parents=True, exist_ok=True)
            safe = re.sub(r"[^a-z0-9_-]+", "_", self._feed_url, flags=re.I).strip("_")[:60]
            (raw_dir / f"feed_{safe}.xml").write_bytes(data)
        try:
            feed = parse_feed(data, self._feed_url)
        except PodcastParseError as error:
            raise blocker("discovery", error.code, error.message) from error

        etag = headers.get("etag")
        last_modified = headers.get("last-modified")
        feed_updated = feed.get("updated")
        signals: list[VersionSignal] = []
        if feed_updated:
            signals.append(VersionSignal(SIGNAL_FEED_UPDATED, str(feed_updated), observed_at=now_utc()))
        if etag:
            # transport conditional only; etag is never alone as a version
            signals.append(VersionSignal(SIGNAL_ETAG, str(etag), observed_at=now_utc()))

        artifacts: list[SourceArtifactRef] = []
        unsupported: list[str] = []
        observed = {
            CAPABILITY_GUID: False,
            CAPABILITY_TRANSCRIPT: False,
            CAPABILITY_CHAPTERS: False,
            CAPABILITY_ENCLOSURE: False,
            CAPABILITY_LICENSE: False,
        }
        html_transcript_episodes = 0
        no_guid_episodes = 0
        no_transcript_episodes = 0
        for index, episode in enumerate(feed["episodes"]):
            guid = episode.get("guid")
            if not guid:
                no_guid_episodes += 1
                unsupported.append(f"episode[{index}]: missing guid; identity refused (episode:guid)")
                continue
            observed[CAPABILITY_GUID] = True
            if episode.get("enclosure_url"):
                observed[CAPABILITY_ENCLOSURE] = True
            if episode.get("podcast_license_tag"):
                observed[CAPABILITY_LICENSE] = True
            transcript_type = (episode.get("transcript_type") or "").split(";")[0].strip().lower()
            if episode.get("transcript_url"):
                if transcript_type in TIMED_TRANSCRIPT_TYPES:
                    observed[CAPABILITY_TRANSCRIPT] = True
                    artifacts.append(
                        SourceArtifactRef(
                            artifact_id=f"transcript:{guid}",
                            source_url=str(episode["transcript_url"]),
                            media_type=transcript_type or None,
                            signals=tuple(signals),
                            metadata={
                                "kind": "transcript",
                                "episode_guid": guid,
                                "title": episode.get("title") or "",
                                "duration_s": episode.get("duration"),
                                "language": episode.get("transcript_language")
                                or feed.get("language")
                                or None,
                                "published": episode.get("published"),
                                "content_hash": episode.get("content_hash"),
                            },
                        )
                    )
                else:
                    html_transcript_episodes += 1
            else:
                no_transcript_episodes += 1
            if episode.get("chapters_url"):
                observed[CAPABILITY_CHAPTERS] = True
                artifacts.append(
                    SourceArtifactRef(
                        artifact_id=f"chapters:{guid}",
                        source_url=str(episode["chapters_url"]),
                        media_type=(episode.get("chapters_type") or CHAPTERS_MEDIA_TYPE),
                        signals=tuple(signals),
                        metadata={
                            "kind": "chapters",
                            "episode_guid": guid,
                            "title": episode.get("title") or "",
                            "published": episode.get("published"),
                            "content_hash": episode.get("content_hash"),
                        },
                    )
                )
        if html_transcript_episodes:
            unsupported.append(
                f"podcast.transcript: {html_transcript_episodes} episode(s) carry text/html only "
                "(not a timed artifact); not fetched"
            )
        if no_transcript_episodes:
            unsupported.append(
                f"podcast.transcript: {no_transcript_episodes} episode(s) carry no podcast:transcript tag; "
                "coverage gap documented, never synthesized"
            )
        if not observed[CAPABILITY_LICENSE]:
            rights_line = feed.get("rights") or "<none>"
            unsupported.append(
                f"podcast.license: 0/1 feeds carry podcast:license; feed-level rights preserved "
                f"verbatim: {rights_line!r}"
            )
        unsupported.append(
            "asr_fallback: unsupported (no synthesis, no paid fallback); ASR is a separate "
            "opt-in probe, see out/asr_probe.json"
        )
        if feed_updated:
            version_source = SIGNAL_FEED_UPDATED
        else:
            version_source = "content_hash_fallback"
            unsupported.append(
                "podcast.version: feed has no updated timestamp; version_source=content_hash_fallback "
                "(never fetched_at; etag never alone as a version)"
            )
        self._feed_model = {
            "feed": {k: v for k, v in feed.items() if k != "episodes"},
            "episode_count": len(feed["episodes"]),
            "observed_capabilities": observed,
            "version_source": version_source,
            "etag": etag,
            "last_modified": last_modified,
            "feed_sha256": sha256_bytes(data),
            "network_calls": self._network_calls,
        }
        self._discovery = DiscoveryResult(artifacts=tuple(artifacts), unsupported=tuple(unsupported))
        return self._discovery

    def _resolve(self, artifact_id: str) -> SourceArtifactRef:
        if self._discovery is None:
            raise blocker("fetch", "discovery_required", "discover() must run before fetch()")
        for artifact in self._discovery.artifacts:
            if artifact.artifact_id == artifact_id:
                return artifact
        raise blocker("fetch", "unknown_artifact", f"no discovered artifact {artifact_id!r}")

    async def fetch(self, artifact_id: str) -> FetchedArtifact:
        """Retrieve one preserved artifact; robots gate first, typed blockers after."""

        artifact = self._resolve(artifact_id)
        url = artifact.source_url
        if not url:
            raise blocker("fetch", "no_source_url", f"artifact {artifact_id!r} has no URL")
        if self._robots_check:
            robots = await robots_allows(url, self._transport)
            if robots.get("network_call"):
                self._network_calls += 1
            if robots["status"] == "denied" or (robots["status"] == "ok" and not robots["allowed"]):
                raise blocker(
                    "fetch",
                    "robots_disallow",
                    f"robots.txt disallows {url} ({robots.get('robots_url')})",
                )
        try:
            data, headers = await self._get(url)
        except HTTPError as error:
            raise blocker("fetch", f"http_{error.code}", f"HTTP {error.code} fetching artifact",
                          http_status=error.code) from error
        except (URLError, OSError) as error:
            raise blocker("fetch", "network_error",
                          f"{type(error).__name__}: {str(error)[:300]}") from error
        except TransportMiss as error:
            raise blocker("fetch", "transport_miss", str(error)) from error
        if self._artifact_dir is not None:
            raw_dir = self._artifact_dir / "raw"
            raw_dir.mkdir(parents=True, exist_ok=True)
            safe = re.sub(r"[^a-z0-9_-]+", "_", url, flags=re.I).strip("_")[:80]
            (raw_dir / safe).write_bytes(data)
        signals: list[VersionSignal] = []
        etag = headers.get("etag")
        if etag:
            signals.append(VersionSignal(SIGNAL_ETAG, str(etag), observed_at=now_utc()))
        for signal in artifact.signals:
            if signal.kind == SIGNAL_FEED_UPDATED:
                signals.append(signal)
        return FetchedArtifact(
            artifact_id=artifact_id,
            content=data,
            media_type=artifact.media_type,
            retrieved_at=now_utc(),
            signals=tuple(signals),
        )

    async def normalize(self, fetched: FetchedArtifact) -> NormalizedDocument:
        """Project VTT/SRT/JSON cues or JSON chapters onto timed spans (§5)."""

        kind = "chapters" if fetched.artifact_id.startswith("chapters:") else "transcript"
        if kind == "chapters":
            return self._normalize_chapters(fetched)
        return self._normalize_transcript(fetched)

    def _normalize_transcript(self, fetched: FetchedArtifact) -> NormalizedDocument:
        media_type = (fetched.media_type or "").split(";")[0].strip().lower()
        try:
            text = fetched.content.decode("utf-8")
        except UnicodeDecodeError as error:
            raise blocker("normalize", "undecodable_artifact",
                          f"artifact is not UTF-8: {error}") from error
        try:
            raw_cues = parse_transcript_by_type(text, media_type)
        except (PodcastParseError, json.JSONDecodeError) as error:
            if isinstance(error, PodcastParseError):
                raise blocker("normalize", error.code, error.message) from error
            raise blocker("normalize", "invalid_json_transcript", str(error)[:300]) from error
        try:
            document, cue_rows, problems = build_timed_spans(raw_cues=raw_cues, media_type=media_type)
            spans = spans_from_cue_rows(document, cue_rows)
        except PodcastParseError as error:
            raise blocker("normalize", error.code, error.message) from error
        if not spans:
            raise blocker(
                "normalize",
                "no_valid_cues",
                f"artifact parsed to 0 valid cues ({len(raw_cues)} raw); "
                "coverage gap documented, never synthesized",
            )
        return NormalizedDocument(
            artifact_id=fetched.artifact_id,
            document=document,
            content_sha256=sha256_bytes(fetched.content),
            spans=spans,
            unsupported=tuple(problems),
        )

    def _normalize_chapters(self, fetched: FetchedArtifact) -> NormalizedDocument:
        try:
            text = fetched.content.decode("utf-8")
        except UnicodeDecodeError as error:
            raise blocker("normalize", "undecodable_artifact",
                          f"artifact is not UTF-8: {error}") from error
        try:
            chapters = parse_chapters_json(text)
        except (PodcastParseError, json.JSONDecodeError) as error:
            if isinstance(error, PodcastParseError):
                raise blocker("normalize", error.code, error.message) from error
            raise blocker("normalize", "invalid_chapters_json", str(error)[:300]) from error
        try:
            document, spans = chapters_to_spans(chapters)
        except PodcastParseError as error:
            raise blocker("normalize", error.code, error.message) from error
        return NormalizedDocument(
            artifact_id=fetched.artifact_id,
            document=document,
            content_sha256=sha256_bytes(fetched.content),
            spans=spans,
        )


#: Static adapter registration for the e2e harness (no dynamic imports).
register_adapter("rss_podcast", PodcastRssAdapter)


def main(argv: Sequence[str] | None = None) -> int:
    """CLI driver: configure the feed, then run the registered e2e harness."""

    parser = argparse.ArgumentParser(prog="rss_podcast", description=__doc__)
    parser.add_argument("--feed", required=True, help="podcast RSS/Atom feed URL")
    parser.add_argument("--out", help="directory for <source_id>.metrics.json")
    parser.add_argument("--artifact", help="artifact id filter (default: first discovered)")
    parser.add_argument("--raw-dir", help="directory to preserve fetched bytes under <dir>/raw/")
    args = parser.parse_args(argv)
    global DEFAULT_FEED_URL, DEFAULT_ARTIFACT_DIR
    DEFAULT_FEED_URL = args.feed
    DEFAULT_ARTIFACT_DIR = Path(args.raw_dir) if args.raw_dir else None
    from swe.usdi.run_usdi_e2e import main as e2e_main

    forwarded = ["--adapter", "rss_podcast"]
    if args.artifact:
        forwarded += ["--artifact", args.artifact]
    if args.out:
        forwarded += ["--out", args.out]
    return e2e_main(forwarded)


if __name__ == "__main__":
    raise SystemExit(main())
