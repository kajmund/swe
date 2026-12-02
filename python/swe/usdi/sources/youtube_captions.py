"""YouTube captions SourceAdapter: discovery → fetch → normalize → §5 spans.

Track layer (host-owned): this module is the USDI track adapter for the
YouTube captions source.  It is ported with attribution from the verified
YouTube-captions discovery track:

* ported from ``yt_core.py``  (deterministic canonicalization: video id/URL,
  language parse, track selection, cue ``start_ms``/``end_ms``, char offsets,
  coverage ``full``/``partial``/``rejected``, fetch-time-independent
  ``transcript_sha256``),
* ported from ``yt_fetch.py`` / ``live_probe.py`` (polite public clients,
  one-attempt policy, typed blocker with the numeric HTTP status when
  observable),
* ported from ``yt_normalize.py`` (cue → MediaUnit + TextUnit projection,
  §5 exact rules 1-5 checked before anything is written),
* the capability/rights/cost content of ``yt_contract.py`` re-expressed in
  the schema-v2 vocabulary of :mod:`swe.usdi.source_contract`.

Trace: ``worktrees/youtube-captions/expansive_discovery/workstreams/
youtube_captions/`` (members YouTube Transcript / EDG, 2026-12-01/02).

Hard rules encoded here (enforced, not just documented):

* exactly one attempt per network phase -- no retry loop, no backoff-refetch;
* no login, no user cookies, no proxy/VPN, no user-agent spoofing, no
  hand-rolled innertube scrape beyond the sanctioned vendored clients
  (``youtube-transcript-api`` 1.2.5 from the workspace-local vendor chain
  under ``python/usdi_vendor/youtube_transcript_api_chain/``; yt-dlp is
  documented in the cost/blocker notes and never called by this adapter --
  it hung in this environment, trace ``out/blocker_ytdlp_metadata.json``);
* on a source-side block (IpBlocked / HTTP 429 / throttle) a typed
  :class:`swe.usdi.adapter.SourceBlockedError` carrying a
  :class:`swe.usdi.source_contract.SourceBlocker` with the numeric HTTP status
  when it was observable, ``fabricated=False``, ``attempts=1`` -- the harness
  records it and stops (exit 2);
* no ASR fallback: ``asr_fallback`` is always unsupported, no captions means
  ``rejected``, text is never synthesized;
* metadata is limited by design: title/author via oEmbed only; license and
  duration are ``undetermined``/unavailable (oEmbed exposes no license
  field);
* ``transcript_sha256`` is a canonical content hash that never includes
  ``fetched_at``/``retrieved_at``/etag -- fetch-time independent by
  construction and re-verified during normalize;
* trust labels are frozen: ``untrusted_discovery`` / ``discovery_hint`` /
  ``UNVERIFIED`` -- never SUPPORTED_BY or VERIFIED;
* the network budget of one e2e run is at most 5 HTTP requests by
  construction: one listing, one caption fetch, one oEmbed request.

Usage (from ``python/`` with the project venv)::

    python3 -m swe.usdi.sources.youtube_captions \
        --video ipVxxxqwBQw --language en --out out

The module registers the adapter statically with
:func:`swe.usdi.run_usdi_e2e.register_adapter`; no dynamic import machinery
is used.  Vendor clients are imported lazily inside the network functions so
the module, and all offline tests, import without the vendor directory
(which lives outside ``python/swe`` so the engine boundary scan stays clean).
"""

from __future__ import annotations

import argparse
import asyncio
import html
import json
import re
import sys
import unicodedata
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path
from typing import Any, Mapping, Sequence
from urllib.parse import parse_qs, quote, urlsplit
from urllib.request import Request, urlopen

from swe.usdi.adapter import (
    DiscoveryResult,
    FetchedArtifact,
    NormalizedDocument,
    SourceAdapterError,
    SourceArtifactRef,
    SourceBlockedError,
)
from swe.usdi.run_usdi_e2e import exit_code as e2e_exit_code
from swe.usdi.run_usdi_e2e import register_adapter, run_e2e
from swe.usdi.source_contract import BlockAttempt, SourceBlocker
from swe.usdi.source_subscription import SIGNAL_CONTENT_SHA256, VersionSignal
from swe.usdi.span_projection import (
    SpanRef,
    TimeRange,
    TimedSpan,
    sha256_text,
    verify_document,
    verify_unit_coverage,
)

SOURCE_ID = "youtube_captions"
ADAPTER_NAME = "youtube_captions"
USER_AGENT = "edg-usdi-youtube-captions/1.0 (public captions, no login)"

#: Default probe target: the one public video the track e2e exercises.
DEFAULT_VIDEO = "ipVxxxqwBQw"
DEFAULT_LANGUAGES = ("en",)

#: The adapter phases the harness drives; the adapter delivers all three.
PHASE_CAPABILITIES = ("discovery", "fetch", "normalize")

#: Source capabilities actually delivered (fail-closed: anything not listed
#: here is unsupported and never silently degraded).
DELIVERED_CAPABILITIES = frozenset(
    {
        *PHASE_CAPABILITIES,
        "caption_listing",
        "caption_fetch",
        "cue_media_units",
        "text_unit_projection",
        "hashing",
        "coverage",
        "metadata_oembed_limited",
        "transcript_hash_fetch_time_independent",
    }
)

#: Explicit unsupported declarations -- never silent, never synthesized.
UNSUPPORTED_DECLARATIONS = (
    "asr_fallback: always disabled; no captions means rejected, never synthesized",
    "license_determination: oEmbed exposes no license field; license=undetermined "
    "(per-video license check required before any reuse decision)",
    "duration_metadata: not exposed by oEmbed; duration_ms=None",
    "subscribe: the public timedtext clients expose no version signals; re-drive "
    "compares the fetch-time-independent transcript_sha256",
    "ip_throttling_sensitivity: YouTube may answer IpBlocked/HTTP 429; handled as "
    "a typed blocker with numeric status, never bypassed (no proxy/VPN/cookies)",
)

FORMAT_TRANSCRIPT = "edg.youtube.transcript/v1"
NORMALIZATION = "html-unescape+nfc+ws-collapse/v1"
TIME_UNIT = "milliseconds"

BLOCKER_FORMAT = "edg.youtube_captions.blocker/v1"
VERIFICATION = "UNVERIFIED"

VIDEO_ID_RE = re.compile(r"^[A-Za-z0-9_-]{11}$")
YOUTUBE_HOSTS = {
    "youtube.com",
    "m.youtube.com",
    "music.youtube.com",
    "youtube-nocookie.com",
}
SHORT_HOSTS = {"youtu.be"}

_HERE = Path(__file__).resolve().parent
#: Workspace-local vendor chain, deliberately OUTSIDE ``python/swe``: the
#: engine boundary test (test_swe_import_boundary.py) scans every ``*.py``
#: under ``python/swe`` and forbids importlib/__import__/exec/eval there --
#: third-party vendor code legitimately uses those, so it cannot live inside
#: the engine package.
_VENDOR = _HERE.parents[2] / "usdi_vendor" / "youtube_transcript_api_chain"


class TranscriptError(Exception):
    """A deterministic refusal with a stable machine-readable code.

    Ported from ``yt_core.TranscriptError``.
    """

    def __init__(self, code: str, message: str, *, details: Mapping[str, Any] | None = None) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.details = dict(details or {})


def _utc_now() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def _ensure_vendor() -> None:
    """Put the workspace-local vendored clients on the import path (lazy)."""
    if str(_VENDOR) not in sys.path:
        sys.path.insert(0, str(_VENDOR))


def _canonical_json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def sha256_json(value: Any) -> str:
    return sha256_text(_canonical_json(value))


def _ms(value: Any) -> int:
    """Seconds (float/str/Decimal) to integer milliseconds without binary drift.

    Ported from ``yt_core._ms``.
    """
    try:
        number = Decimal(str(value))
    except Exception as error:  # noqa: BLE001 - malformed input is data
        raise TranscriptError("invalid_time", f"not a number: {value!r}") from error
    if not number.is_finite() or number < 0:
        raise TranscriptError("invalid_time", f"time must be finite and >= 0: {value!r}")
    return int((number * 1000).quantize(Decimal("1"), rounding=ROUND_HALF_UP))


def format_timestamp(ms: int | None) -> str:
    if ms is None:
        return ""
    total = max(0, int(ms))
    hours, rest = divmod(total, 3_600_000)
    minutes, rest = divmod(rest, 60_000)
    seconds, millis = divmod(rest, 1_000)
    return f"{hours:02d}:{minutes:02d}:{seconds:02d}.{millis:03d}"


def canonical_video(value: str) -> dict[str, str]:
    """Accept a YouTube URL or an 11-character id; return the canonical pair.

    Ported from ``yt_core.canonical_video``.
    """
    raw = str(value or "").strip()
    if not raw:
        raise TranscriptError("empty_video", "video URL or id is empty")
    if VIDEO_ID_RE.fullmatch(raw):
        video_id = raw
    else:
        parsed = urlsplit(raw if "://" in raw else "https://" + raw)
        host = (parsed.hostname or "").lower()
        if host.startswith("www."):
            host = host[4:]
        path = parsed.path or ""
        if host in SHORT_HOSTS:
            video_id = path.strip("/").split("/")[0]
        elif host in YOUTUBE_HOSTS:
            if path == "/watch":
                video_id = (parse_qs(parsed.query).get("v") or [""])[0]
            elif path.startswith(("/shorts/", "/embed/", "/live/")):
                parts = path.split("/")
                video_id = parts[2] if len(parts) > 2 else ""
            else:
                video_id = ""
        else:
            raise TranscriptError(
                "not_youtube",
                "only youtube.com / youtu.be / youtube-nocookie.com URLs are accepted",
                details={"host": host or None},
            )
    if not VIDEO_ID_RE.fullmatch(video_id):
        raise TranscriptError(
            "invalid_video_id",
            "expected an 11-character YouTube video id",
            details={"value": raw[:200]},
        )
    return {
        "video_id": video_id,
        "canonical_url": f"https://www.youtube.com/watch?v={video_id}",
        "requested": raw,
    }


@dataclass(frozen=True, slots=True)
class ParsedLanguage:
    code: str
    language: str
    region: str | None
    variant: str | None


def parse_language(code: str) -> ParsedLanguage:
    """Split ``en-US`` / ``pt-BR`` / ``zh-Hans-CN`` without guessing a region.

    Ported from ``yt_core.parse_language``.
    """
    raw = str(code or "").strip().replace("_", "-")
    if not raw:
        raise TranscriptError("invalid_language", "language code is empty")
    parts = [part for part in raw.split("-") if part]
    language = parts[0].lower()
    if not re.fullmatch(r"[a-z]{2,3}", language):
        raise TranscriptError("invalid_language", f"unsupported language code: {raw!r}")
    region: str | None = None
    variants: list[str] = []
    for part in parts[1:]:
        if region is None and re.fullmatch(r"[A-Za-z]{2}", part):
            region = part.upper()
        else:
            variants.append(part)
    return ParsedLanguage(
        code=raw,
        language=language,
        region=region,
        variant="-".join(variants) if variants else None,
    )


def normalize_cue_text(raw: str) -> str:
    """Normalize one cue; the normalized text is what the offsets index.

    Ported from ``yt_core.normalize_cue_text``.
    """
    text = html.unescape(str(raw or ""))
    text = text.replace("\u00a0", " ").replace("\u200b", "")
    text = unicodedata.normalize("NFC", text)
    text = re.sub(r"\s+", " ", text).strip()
    return text


def _track_language(track: Mapping[str, Any]) -> ParsedLanguage:
    return parse_language(str(track.get("language_code") or ""))


def select_track(
    tracks: Sequence[Mapping[str, Any]],
    requested_languages: Sequence[str] | None,
) -> tuple[Mapping[str, Any], dict[str, Any]]:
    """Select one track deterministically: manual before generated, then exact
    code, then same-language with matching region, then same-language.

    Ported from ``yt_core.select_track``.
    """
    if not tracks:
        raise TranscriptError("no_tracks", "video exposes no caption tracks")
    requested = [str(item).strip() for item in (requested_languages or []) if str(item).strip()]
    candidates: list[tuple[tuple[Any, ...], Mapping[str, Any], str]] = []

    if requested:
        for request_index, request in enumerate(requested):
            wanted = parse_language(request)
            for track in tracks:
                have = _track_language(track)
                exact = have.code.casefold() == wanted.code.casefold()
                same_language = have.language == wanted.language
                region_match = wanted.region is None or have.region == wanted.region
                if not same_language:
                    continue
                if exact:
                    kind = "exact"
                    rank = 0
                elif region_match:
                    kind = "language_fallback"
                    rank = 1
                else:
                    kind = "language_fallback_region"
                    rank = 2
                score = (
                    0 if not track.get("is_generated") else 1,
                    rank,
                    request_index,
                    str(track.get("language_code")),
                )
                candidates.append((score, track, kind))
    else:
        for track in tracks:
            have = _track_language(track)
            if not track.get("is_generated") and have.language == "en":
                score = (0, 0, 0, have.code)
                kind = "default_manual_en"
            elif not track.get("is_generated"):
                score = (1, 0, 0, have.code)
                kind = "default_manual"
            elif have.language == "en":
                score = (2, 0, 0, have.code)
                kind = "default_generated_en"
            else:
                score = (3, 0, 0, have.code)
                kind = "default_generated"
            candidates.append((score, track, kind))

    if not candidates:
        raise TranscriptError(
            "language_not_available",
            "none of the requested caption languages is available",
            details={
                "requested": requested,
                "available": sorted({str(t.get("language_code")) for t in tracks}),
            },
        )
    candidates.sort(key=lambda row: row[0])
    _, track, kind = candidates[0]
    have = _track_language(track)
    return track, {
        "requested_languages": requested,
        "selection": kind,
        "exact_language_match": kind == "exact",
        "language_fallback": kind.startswith("language_fallback"),
    }


def _cue_from_snippet(
    index: int, snippet: Mapping[str, Any]
) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
    """One valid cue or one explicit drop reason; never fabricated.

    Ported from ``yt_core._cue_from_snippet``.
    """
    raw_text = str(snippet.get("text") or "")
    text = normalize_cue_text(raw_text)
    try:
        start_ms = _ms(snippet.get("start"))
        end_ms = _ms(Decimal(str(snippet.get("start"))) + Decimal(str(snippet.get("duration"))))
    except Exception as error:  # noqa: BLE001 - record, never fabricate
        return None, {"index": index, "reason": "invalid_time", "detail": str(error)[:200]}
    if not text:
        return None, {"index": index, "reason": "empty_text"}
    if end_ms <= start_ms:
        return None, {
            "index": index,
            "reason": "non_positive_duration",
            "start_ms": start_ms,
            "end_ms": end_ms,
        }
    return (
        {
            "index": index,
            "start_ms": start_ms,
            "end_ms": end_ms,
            "duration_ms": end_ms - start_ms,
            "raw_text": raw_text,
            "text": text,
            "text_sha256": sha256_text(text),
        },
        None,
    )


def build_transcript(
    *,
    video: Mapping[str, Any],
    track: Mapping[str, Any],
    snippets: Sequence[Mapping[str, Any]],
    selection: Mapping[str, Any] | None = None,
    max_cues: int | None = None,
    max_chars: int | None = None,
    library_version: str = "",
    metadata_source: str = "",
) -> dict[str, Any]:
    """Build the canonical transcript from caption snippets.

    Ported from ``yt_core.build_transcript``: explicit caps, no silent drops,
    coverage ``full``/``partial``/``rejected`` and the fetch-time-independent
    ``transcript_sha256`` over ``{video_id, language_code, is_generated,
    cues[{start_ms, end_ms, text}]}`` -- ``fetched_at``/``retrieved_at`` never
    enter the hash.
    """
    if max_cues is not None and max_cues <= 0:
        raise TranscriptError("invalid_cap", "max_cues must be > 0 or null")
    if max_chars is not None and max_chars <= 0:
        raise TranscriptError("invalid_cap", "max_chars must be > 0 or null")

    parsed_track = _track_language(track)
    raw_count = len(snippets)
    valid: list[dict[str, Any]] = []
    invalid: list[dict[str, Any]] = []
    for index, snippet in enumerate(snippets):
        cue, problem = _cue_from_snippet(index, snippet)
        if cue is not None:
            valid.append(cue)
        elif problem is not None:
            invalid.append(problem)

    for position, cue in enumerate(valid):
        cue["original_position"] = position
    valid.sort(key=lambda cue: (cue["start_ms"], cue["original_position"]))
    reordered = sum(1 for pos, cue in enumerate(valid) if cue["original_position"] != pos)

    cap_reasons: list[str] = []
    capped: list[dict[str, Any]] = []
    if max_cues is not None and len(valid) > max_cues:
        capped.extend(valid[max_cues:])
        valid = valid[:max_cues]
        cap_reasons.append("max_cues")
    if max_chars is not None:
        kept: list[dict[str, Any]] = []
        used = 0
        overflow_at: int | None = None
        for index, cue in enumerate(valid):
            addition = len(cue["text"]) + (1 if kept else 0)
            if used + addition > max_chars:
                overflow_at = index
                break
            kept.append(cue)
            used += addition
        if overflow_at is not None:
            capped.extend(valid[overflow_at:])
            cap_reasons.append("max_chars")
            valid = kept

    if not valid:
        return {
            "format": FORMAT_TRANSCRIPT,
            "status": "rejected",
            "reasons": ["no_valid_cues"] + cap_reasons,
            "video": dict(video),
            "track": _track_public(track, parsed_track, selection or {}),
            "retrieval": _retrieval_public(library_version, metadata_source),
            "cues": [],
            "text": "",
            "char_count": 0,
            "cue_count": 0,
            "raw_cue_count": raw_count,
            "checks": {"offset_slices_valid": True, "nonempty": False},
            "coverage": {
                "status": "rejected",
                "reasons": ["no_valid_cues"] + cap_reasons,
                "cue_ratio": 0.0,
                "char_ratio": 0.0,
            },
            "timeline": {"first_cue_start_ms": None, "last_cue_end_ms": None, "gaps": []},
            "truncation": _truncation_public(max_cues, max_chars, capped, invalid, cap_reasons),
            "invalid_cues": invalid,
            "text_sha256": sha256_text(""),
            "transcript_sha256": sha256_json({"video_id": video.get("video_id"), "cues": []}),
        }

    parts: list[str] = []
    cursor = 0
    for cue in valid:
        if parts:
            cursor += 1  # the newline separator belongs to full_text, not to a cue
        cue["char_start"] = cursor
        cue["char_end"] = cursor + len(cue["text"])
        cue["duration_ms"] = cue["end_ms"] - cue["start_ms"]
        cursor = cue["char_end"]
        parts.append(cue["text"])
    full_text = "\n".join(parts)

    offset_ok = all(
        full_text[cue["char_start"] : cue["char_end"]] == cue["text"] for cue in valid
    )
    if not offset_ok:
        raise TranscriptError("offset_check_failed", "cue character offsets do not slice full_text")

    intervals: list[tuple[int, int]] = []
    overlap_count = 0
    for cue in valid:
        start, end = int(cue["start_ms"]), int(cue["end_ms"])
        if not intervals or start >= intervals[-1][1]:
            intervals.append((start, end))
        else:
            overlap_count += 1
            intervals[-1] = (intervals[-1][0], max(intervals[-1][1], end))
    first_start = valid[0]["start_ms"]
    last_end = max(cue["end_ms"] for cue in valid)
    covered_ms = sum(end - start for start, end in intervals)
    gaps: list[dict[str, int]] = [
        {"start_ms": left[1], "end_ms": right[0], "duration_ms": right[0] - left[1]}
        for left, right in zip(intervals, intervals[1:])
        if right[0] - left[1] > 0
    ]
    longest_gap = max((gap["duration_ms"] for gap in gaps), default=0)
    media_duration = video.get("duration_ms")
    media_ratio = None
    if isinstance(media_duration, int) and media_duration > 0:
        media_ratio = round(min(1.0, covered_ms / media_duration), 6)

    kept_chars = sum(len(cue["text"]) for cue in valid)
    input_chars = kept_chars + sum(len(cue["text"]) for cue in capped)
    char_ratio = 1.0 if input_chars == 0 else round(kept_chars / input_chars, 6)
    cue_ratio = 1.0 if raw_count == 0 else round(len(valid) / raw_count, 6)

    reasons: list[str] = []
    if invalid:
        reasons.append("invalid_cues_dropped")
    if capped:
        reasons.extend(cap_reasons or ["cue_cap"])
    status = "partial" if reasons else "full"

    transcript = {
        "format": FORMAT_TRANSCRIPT,
        "status": status,
        "reasons": sorted(set(reasons)),
        "video": dict(video),
        "track": _track_public(track, parsed_track, selection or {}),
        "retrieval": _retrieval_public(library_version, metadata_source),
        "text": full_text,
        "char_count": len(full_text),
        "cue_text_chars": kept_chars,
        "separator_chars": len(full_text) - kept_chars,
        "cue_count": len(valid),
        "raw_cue_count": raw_count,
        "cues": [
            {
                "index": position,
                "source_index": cue["index"],
                "start_ms": cue["start_ms"],
                "end_ms": cue["end_ms"],
                "duration_ms": cue["duration_ms"],
                "start": format_timestamp(cue["start_ms"]),
                "end": format_timestamp(cue["end_ms"]),
                "text": cue["text"],
                "raw_text": cue["raw_text"],
                "char_start": cue["char_start"],
                "char_end": cue["char_end"],
                "text_sha256": cue["text_sha256"],
            }
            for position, cue in enumerate(valid)
        ],
        "coverage": {
            "status": status,
            "reasons": sorted(set(reasons)),
            "cue_ratio": cue_ratio,
            "char_ratio": char_ratio,
            "valid_input_cues": len(valid) + len(capped),
            "kept_cues": len(valid),
            "dropped_cues": len(capped),
        },
        "timeline": {
            "time_unit": TIME_UNIT,
            "first_cue_start_ms": first_start,
            "last_cue_end_ms": last_end,
            "span_ms": last_end - first_start,
            "covered_ms": covered_ms,
            "media_duration_ms": media_duration,
            "media_coverage_ratio": media_ratio,
            "gap_count": len(gaps),
            "longest_gap_ms": longest_gap,
            "gaps": gaps,
        },
        "checks": {
            "offset_slices_valid": offset_ok,
            "nonempty": bool(full_text),
            "timestamps_monotonic": all(
                left["start_ms"] <= right["start_ms"] for left, right in zip(valid, valid[1:])
            ),
            "merged_interval_count": len(intervals),
            "overlap_count": overlap_count,
            "reordered_cues": reordered,
            "invalid_cue_count": len(invalid),
            "char_count_matches": len(full_text)
            == sum(len(cue["text"]) for cue in valid) + max(0, len(valid) - 1),
        },
        "truncation": _truncation_public(max_cues, max_chars, capped, invalid, cap_reasons),
        "invalid_cues": invalid,
        "text_sha256": sha256_text(full_text),
    }
    transcript["transcript_sha256"] = sha256_json(
        {
            "video_id": video.get("video_id"),
            "language_code": parsed_track.code,
            "is_generated": bool(track.get("is_generated")),
            "cues": [
                {"start_ms": cue["start_ms"], "end_ms": cue["end_ms"], "text": cue["text"]}
                for cue in valid
            ],
        }
    )
    return transcript


def _track_public(
    track: Mapping[str, Any], parsed: ParsedLanguage, selection: Mapping[str, Any]
) -> dict[str, Any]:
    return {
        "language_code": str(track.get("language_code") or ""),
        "language": parsed.language,
        "region": parsed.region,
        "variant": parsed.variant,
        "is_generated": bool(track.get("is_generated")),
        "is_translatable": bool(track.get("is_translatable")),
        "selection": selection.get("selection"),
        "requested_languages": list(selection.get("requested_languages") or []),
        "exact_language_match": selection.get("exact_language_match"),
        "language_fallback": selection.get("language_fallback"),
    }


def _retrieval_public(library_version: str, metadata_source: str) -> dict[str, Any]:
    return {
        "source": "youtube-transcript-api",
        "library_version": library_version or None,
        "metadata_source": metadata_source or None,
        "login_used": False,
        "user_cookies_used": False,
        "time_unit": TIME_UNIT,
        "normalization": NORMALIZATION,
    }


def _truncation_public(
    max_cues: int | None,
    max_chars: int | None,
    capped: Sequence[Mapping[str, Any]],
    invalid: Sequence[Mapping[str, Any]],
    cap_reasons: Sequence[str] = (),
) -> dict[str, Any]:
    return {
        "applied": bool(capped),
        "max_cues": max_cues,
        "max_chars": max_chars,
        "dropped_cues": len(capped),
        "dropped_cue_chars": sum(len(str(cue.get("text") or "")) for cue in capped),
        "invalid_cues": len(invalid),
        "reasons": sorted(set(list(cap_reasons) + (["invalid_cue"] if invalid else []))),
        "silent": False,
    }


def transcript_id(transcript: Mapping[str, Any]) -> str:
    video_id = str((transcript.get("video") or {}).get("video_id") or "unknown")
    language = str((transcript.get("track") or {}).get("language_code") or "unknown")
    digest = str(transcript.get("transcript_sha256") or "").replace("sha256:", "")[:12]
    return f"yt-{video_id}-{language}-{digest}"


# ---------------------------------------------------------------------------
# Network layer: polite public clients, one attempt, typed blockers.
# ---------------------------------------------------------------------------

_ERROR_CODES = {
    "TranscriptsDisabled": "captions_disabled",
    "NoTranscriptFound": "no_transcript",
    "VideoUnavailable": "video_unavailable",
    "InvalidVideoId": "invalid_video_id",
    "IpBlocked": "ip_blocked",
    "RequestBlocked": "request_blocked",
    "TooManyRequests": "ip_blocked",
    "AgeRestricted": "age_restricted",
    "PoTokenRequired": "po_token_required",
    "YouTubeRequestFailed": "request_failed",
    "YouTubeDataUnparsable": "data_unparsable",
    "FailedToCreateConsentCookie": "consent_cookie_failed",
    "CookieError": "cookie_error",
    "CookieInvalid": "cookie_invalid",
    "CouldNotRetrieveTranscript": "transcript_unavailable",
    "TimeoutError": "timeout",
    "ConnectionError": "network_error",
    "HTTPError": "http_error",
    "JSONDecodeError": "data_unparsable",
}


def _error_code(error: Exception) -> str:
    return _ERROR_CODES.get(type(error).__name__, "client_error")


def _error_http_status(error: Exception, session: Any) -> int | None:
    """The numeric HTTP status when observable on the error chain/session.

    Preserves the raw 429/403 the vendored client raises (REVIEW_MEDIA).
    """
    if session is not None and isinstance(getattr(session, "last_status", None), int):
        return int(session.last_status)
    response = getattr(error, "response", None)
    status = getattr(response, "status_code", None)
    if isinstance(status, int):
        return int(status)
    cause = error.__cause__
    if cause is not None and isinstance(getattr(cause, "response", None), object):
        status = getattr(getattr(cause, "response", None), "status_code", None)
        if isinstance(status, int):
            return int(status)
    return None


def _blocker(
    *,
    stage: str,
    code: str,
    message: str,
    http_status: int | None,
    video_id: str | None,
) -> SourceBlocker:
    """Typed blocker: observed condition, attempt 1, never fabricated.

    Ported from the ``live_probe.py`` blocker pattern; the schema-v2 typed
    form is :class:`swe.usdi.source_contract.SourceBlocker`.
    """
    return SourceBlocker(
        code=code,
        stage=stage,
        message=message,
        http_status=http_status,
        attempts=(BlockAttempt(attempt=1, code=code, message=message[:300]),),
    )


class _ObservingSession:
    """Observing requests session factory (lazy vendor import).

    Returns a ``requests.Session`` subclass with a finite timeout and no
    environment proxy, recording the numeric status of the last response
    before the vendored client raises.  Ported from
    ``live_probe._ObservingSession``; kept behind a factory because the
    engine boundary forbids importing the vendor client at module import
    time.
    """

    def __new__(cls, timeout: float = 30.0):
        _ensure_vendor()
        import requests  # noqa: PLC0415 - lazy vendor import

        class ObservingSession(requests.Session):
            def __init__(self, timeout: float = timeout) -> None:
                super().__init__()
                self.trust_env = False
                self._timeout = timeout
                self.last_status: int | None = None
                self.last_url: str | None = None
                self.request_count = 0
                self.headers.update({"User-Agent": USER_AGENT})

            def request(self, method: str, url: str, **kwargs: Any):  # type: ignore[no-untyped-def]
                kwargs.setdefault("timeout", (15.0, self._timeout))  # connect 15 s, read-idle 30 s
                self.last_status = None
                self.last_url = str(url)
                response = super().request(method, url, **kwargs)
                self.request_count += 1
                self.last_status = int(response.status_code)
                return response

        return ObservingSession(timeout)


class YouTubeCaptionsAdapter:
    """The USDI SourceAdapter for YouTube public captions (no login/cookies).

    One-attempt policy per network phase: listing (discovery) and caption
    fetch each run exactly once; a block raises
    :class:`swe.usdi.adapter.SourceBlockedError` and the harness stops.
    Metadata is limited: title/author via one oEmbed request; license and
    duration stay ``undetermined``/``None``.
    """

    def __init__(
        self,
        *,
        video: str = DEFAULT_VIDEO,
        languages: Sequence[str] = DEFAULT_LANGUAGES,
        timeout: float = 30.0,
    ) -> None:
        self.video = video
        self.languages = tuple(str(item) for item in languages)
        self.timeout = timeout
        self._canonical: dict[str, str] | None = None
        self._session: _ObservingSession | None = None
        self._live_tracks: dict[str, Any] = {}
        self._listing_rows: list[dict[str, Any]] = []
        self._selected: dict[str, Any] | None = None
        self._selection: dict[str, Any] | None = None
        self._metadata: dict[str, Any] = {
            "title": "",
            "author": "",
            "duration_ms": None,
            "license": "undetermined",
            "metadata_source": "none",
            "metadata_error": "not_requested",
        }
        self._transcript: dict[str, Any] | None = None
        self._oembed_requests = 0
        #: Observed phase outcomes, used by the contract builder.
        self.observed: dict[str, Any] = {
            "video_id": None,
            "canonical_url": None,
            "requested": None,
            "listing": None,
            "fetch": None,
            "normalize": None,
            "blocker": None,
            "network_requests": 0,
        }

    # -- protocol -----------------------------------------------------------

    @property
    def source_id(self) -> str:
        return SOURCE_ID

    def capabilities(self) -> frozenset[str]:
        return DELIVERED_CAPABILITIES

    # -- network seams (monkeypatchable for offline tests) -------------------

    def _make_session(self) -> Any:
        """The observing requests session (seam for offline tests)."""
        return _ObservingSession(timeout=self.timeout)

    def _client_list(self, video_id: str) -> list[Any]:
        """One listing call through the vendored youtube-transcript-api."""
        _ensure_vendor()
        from youtube_transcript_api import YouTubeTranscriptApi  # noqa: PLC0415

        api = YouTubeTranscriptApi(http_client=self._session)
        return list(api.list(video_id))

    def _client_fetch(self, track_object: Any) -> list[Any]:
        """One caption fetch for the selected track; no ASR fallback exists."""
        return list(track_object.fetch(preserve_formatting=False))

    def _client_oembed(self, video_id: str) -> dict[str, Any]:
        """One oEmbed request: title + author only (no license/duration field)."""
        url = (
            "https://www.youtube.com/oembed?format=json&url="
            + quote(f"https://www.youtube.com/watch?v={video_id}", safe="")
        )
        request = Request(url, headers={"User-Agent": USER_AGENT})
        with urlopen(request, timeout=min(20.0, self.timeout)) as response:
            payload = json.loads(response.read().decode("utf-8"))
        self._oembed_requests += 1
        return {
            "title": str(payload.get("title") or ""),
            "author": str(payload.get("author_name") or ""),
            "duration_ms": None,
            "license": "undetermined",
            "metadata_source": "oembed",
            "metadata_error": None,
        }

    # -- phases ---------------------------------------------------------------

    async def discover(self) -> DiscoveryResult:
        """Track listing for the canonical video (one client call, no retry)."""
        try:
            self._canonical = canonical_video(self.video)
        except TranscriptError as error:
            raise SourceBlockedError(
                _blocker(
                    stage="canonicalize",
                    code=error.code,
                    message=error.message,
                    http_status=None,
                    video_id=None,
                )
            ) from error
        video_id = self._canonical["video_id"]
        self.observed.update(
            {
                "video_id": video_id,
                "canonical_url": self._canonical["canonical_url"],
                "requested": self._canonical["requested"],
            }
        )
        self._session = self._make_session()
        try:
            listing = self._client_list(video_id)
        except Exception as error:  # noqa: BLE001 - typed refusal, never fabricated data
            self._raise_blocked("listing", error, video_id)
        rows: list[dict[str, Any]] = []
        for index, track in enumerate(listing):
            code = str(getattr(track, "language_code", "") or "")
            parsed = parse_language(code)
            rows.append(
                {
                    "language_code": code,
                    "language": parsed.language,
                    "region": parsed.region,
                    "variant": parsed.variant,
                    "is_generated": bool(getattr(track, "is_generated", False)),
                    "is_translatable": bool(getattr(track, "is_translatable", False)),
                    "_live": track,
                    "_index": index,
                }
            )
        self._listing_rows = rows
        self.observed["listing"] = {
            "status": "ok",
            "track_count": len(rows),
            "network_requests": self._session.request_count,
        }
        try:
            selected, selection = select_track(rows, self.languages)
        except TranscriptError as error:
            self._raise_blocked("selection", error, video_id)
        self._selected = selected
        self._selection = selection
        selected_index = int(selected["_index"])
        kind = "asr" if selected.get("is_generated") else "manual"
        language = selected.get("language_code")
        selected_artifact_id = f"track:{video_id}:{language}:{kind}"
        artifacts: list[SourceArtifactRef] = []
        for row in rows:
            row_kind = "asr" if row.get("is_generated") else "manual"
            artifact_id = f"track:{video_id}:{row.get('language_code')}:{row_kind}"
            self._live_tracks[artifact_id] = row["_live"]
            if artifact_id == selected_artifact_id:
                artifacts.insert(
                    0,
                    SourceArtifactRef(
                        artifact_id,
                        source_url=self._canonical["canonical_url"],
                        media_type="application/json; charset=utf-8",
                        metadata={
                            "video_id": video_id,
                            "language_code": row.get("language_code"),
                            "is_generated": row.get("is_generated"),
                            "is_translatable": row.get("is_translatable"),
                            "selection": self._selection,
                            "listing_track_count": len(rows),
                            "listing_index": row["_index"],
                        },
                    ),
                )
            else:
                artifacts.append(
                    SourceArtifactRef(
                        artifact_id,
                        source_url=self._canonical["canonical_url"],
                        media_type="application/json; charset=utf-8",
                        metadata={
                            "video_id": video_id,
                            "language_code": row.get("language_code"),
                            "is_generated": row.get("is_generated"),
                            "is_translatable": row.get("is_translatable"),
                            "listing_track_count": len(rows),
                            "listing_index": row["_index"],
                        },
                    )
                )
        return DiscoveryResult(
            artifacts=tuple(artifacts),
            unsupported=UNSUPPORTED_DECLARATIONS,
        )

    async def fetch(self, artifact_id: str) -> FetchedArtifact:
        """One caption fetch + one oEmbed request; preserved canonical JSON bytes."""
        video_id = (self.observed or {}).get("video_id")
        if self._session is None or video_id is None:
            raise SourceAdapterError("fetch before discover: run discover() first")
        track_object = self._live_tracks.get(artifact_id)
        if track_object is None:
            raise SourceAdapterError(f"unknown artifact {artifact_id!r}: run discover() first")
        try:
            fetched = self._client_fetch(track_object)
        except Exception as error:  # noqa: BLE001 - typed refusal, stop, never retry
            self._raise_blocked("fetch", error, video_id)
        snippets = [
            {
                "start": float(getattr(item, "start", 0.0)),
                "duration": float(getattr(item, "duration", 0.0)),
                "text": str(getattr(item, "text", "")),
            }
            for item in fetched
        ]
        if not snippets:
            self._raise_blocked(
                "fetch",
                TranscriptError(
                    "empty_caption_track", "selected caption track returned zero snippets"
                ),
                video_id,
            )
        # Metadata: one oEmbed request, optional by design; never blocks.
        try:
            self._metadata = self._client_oembed(video_id)
        except Exception as error:  # noqa: BLE001 - title/author are optional
            self._metadata = {
                "title": "",
                "author": "",
                "duration_ms": None,
                "license": "undetermined",
                "metadata_source": "none",
                "metadata_error": f"{type(error).__name__}: {str(error)[:200]}",
            }
        video_payload = {
            **self._canonical,
            "title": str(self._metadata.get("title") or ""),
            "author": str(self._metadata.get("author") or ""),
            "duration_ms": self._metadata.get("duration_ms"),
        }
        transcript = build_transcript(
            video=video_payload,
            track=self._selected or {},
            snippets=snippets,
            selection=self._selection,
            library_version=self._library_version(),
            metadata_source=str(self._metadata.get("metadata_source") or "none"),
        )
        if transcript["status"] == "rejected":
            self._raise_blocked(
                "normalize",
                TranscriptError(
                    "rejected_transcript",
                    "captions produced no usable cues; no transcript fabricated",
                    details={"coverage": transcript["coverage"]},
                ),
                video_id,
            )
        self._transcript = transcript
        content = _canonical_json(transcript).encode("utf-8")
        transcript_hash = str(transcript["transcript_sha256"])
        self.observed["fetch"] = {
            "status": "ok",
            "snippet_count": transcript["raw_cue_count"],
            "cue_count": transcript["cue_count"],
            "coverage": transcript["coverage"]["status"],
            "metadata_source": self._metadata.get("metadata_source"),
            "network_requests": self._session.request_count,
            "transcript_sha256": transcript_hash,
        }
        return FetchedArtifact(
            artifact_id=artifact_id,
            content=content,
            media_type="application/json; charset=utf-8",
            retrieved_at=_utc_now(),
            signals=(
                VersionSignal(kind=SIGNAL_CONTENT_SHA256, value=transcript_hash),
            ),
        )

    async def normalize(self, fetched: FetchedArtifact) -> NormalizedDocument:
        """Cue-level spans + tiling units over the decoded transcript, §5 exact.

        Re-verifies the fetch-time-independent content hash and runs the §5
        rules 1-3 via the generic verifier and rules 4-5 via the generic unit
        coverage geometry before returning anything.  A broken rule raises
        :class:`SourceAdapterError`; nothing is ever written past a violation.
        """
        transcript = json.loads(fetched.content.decode("utf-8"))
        text = str(transcript.get("text") or "")
        cues = list(transcript.get("cues") or [])
        if not text or not cues:
            raise SourceAdapterError(
                "cannot normalize an empty or rejected transcript; no captions means rejected"
            )
        # Fetch-time independence re-check: the stored content hash must equal
        # the canonical content JSON hash (retrieved_at never enters either).
        expected = _canonical_json(
            {
                "video_id": str((transcript.get("video") or {}).get("video_id")),
                "language_code": str((transcript.get("track") or {}).get("language_code")),
                "is_generated": bool((transcript.get("track") or {}).get("is_generated")),
                "cues": [
                    {"start_ms": int(cue["start_ms"]), "end_ms": int(cue["end_ms"]), "text": str(cue["text"])}
                    for cue in cues
                ],
            }
        )
        stored = str(transcript.get("transcript_sha256") or "")
        if stored != sha256_text(expected):
            raise SourceAdapterError(
                f"transcript_sha256 mismatch: stored {stored!r} != recomputed content hash "
                "(fetch-time independence violated)"
            )
        # Cue offsets must slice the document exactly (ported offset check).
        for cue in cues:
            if text[int(cue["char_start"]) : int(cue["char_end"])] != str(cue["text"]):
                raise SourceAdapterError(
                    f"cue {cue['index']} character offsets do not slice the document text"
                )
            if sha256_text(str(cue["text"])) != str(cue["text_sha256"]):
                raise SourceAdapterError(f"cue {cue['index']} text_sha256 mismatch")

        whole = SpanRef(0, len(text), sha256_text(text), quote=text)
        first_start = int(cues[0]["start_ms"])
        last_end = max(int(cue["end_ms"]) for cue in cues)
        spans: list[TimedSpan] = [
            TimedSpan(whole, TimeRange(first_start, last_end))
        ]
        media_spans: list[TimedSpan] = []
        text_spans: list[SpanRef] = []
        for position, cue in enumerate(cues):
            start = int(cue["char_start"])
            end = int(cue["char_end"])
            cue_text = str(cue["text"])
            media = TimedSpan(
                SpanRef(start, end, sha256_text(cue_text), quote=cue_text),
                TimeRange(int(cue["start_ms"]), int(cue["end_ms"])),
            )
            media_spans.append(media)
            tile_end = int(cues[position + 1]["char_start"]) if position + 1 < len(cues) else len(text)
            tile_quote = text[start:tile_end]
            text_spans.append(SpanRef(start, tile_end, sha256_text(tile_quote), quote=tile_quote))
            spans.append(media)
            spans.append(TimedSpan(text_spans[-1], media.time_range))

        report = verify_document(
            document=text,
            spans=tuple(spans),
            artifact_bytes=fetched.content,
            artifact_sha256=fetched.content_sha256,
        )
        if not report.all_verified:
            raise SourceAdapterError(
                f"§5 verification failed before write: {', '.join(report.violations)}"
            )
        coverage = verify_unit_coverage(whole, tuple(text_spans))
        if not coverage.units_inside_span or not coverage.cover_span_without_gap:
            raise SourceAdapterError(
                "§5 rules 4-5 broken: unit union does not cover the span exactly "
                f"(gaps={[list(g) for g in coverage.gaps]}, "
                f"overlaps={[list(o) for o in coverage.overlaps]})"
            )
        self.observed["normalize"] = {
            "status": "ok",
            "characters": len(text),
            "cues": len(cues),
            "media_spans": len(media_spans),
            "text_spans": len(text_spans),
            "spans_total": len(spans),
            "spans_verified": report.spans_verified,
            "units_cover_span_without_gap": coverage.cover_span_without_gap,
        }
        self.observed["network_requests"] = (
            (self._session.request_count if self._session else 0) + self._oembed_requests
        )
        return NormalizedDocument(
            artifact_id=fetched.artifact_id,
            document=text,
            content_sha256=fetched.content_sha256,
            spans=tuple(spans),
            unsupported=UNSUPPORTED_DECLARATIONS,
        )

    # -- helpers -------------------------------------------------------------

    def _library_version(self) -> str:
        # The vendored client version is pinned by its dist-info directory in
        # the vendor chain (no importlib: the engine boundary forbids dynamic
        # import machinery in python/swe).
        if _VENDOR.is_dir():
            for child in sorted(_VENDOR.iterdir()):
                name = child.name
                if name.startswith("youtube_transcript_api-") and name.endswith(".dist-info"):
                    return name[len("youtube_transcript_api-") : -len(".dist-info")]
        return ""

    def _raise_blocked(self, stage: str, error: Exception, video_id: str | None) -> None:
        code = error.code if isinstance(error, TranscriptError) else _error_code(error)
        message = (
            error.message
            if isinstance(error, TranscriptError)
            else f"{type(error).__name__}: {str(error)[:300]}"
        )
        http_status = _error_http_status(error, self._session)
        blocker = _blocker(
            stage=stage,
            code=code,
            message=message,
            http_status=http_status,
            video_id=video_id,
        )
        self.observed["blocker"] = blocker.to_dict()
        self.observed[stage if stage in ("listing", "fetch") else "phase"] = {
            "status": "blocked",
            "code": code,
            "http_status": http_status,
            "network_requests": self._session.request_count if self._session else 0,
        }
        raise SourceBlockedError(blocker) from error


# ---------------------------------------------------------------------------
# Domain projection (Research-owned types, written only by the track CLI).
# ---------------------------------------------------------------------------

def build_media_units(transcript: Mapping[str, Any]) -> list[dict[str, Any]]:
    """MediaUnit rows (schema v2 §5): one per cue, cue-pure text and ms time.

    Ported from ``yt_normalize.build_media_units``.
    """
    units: list[dict[str, Any]] = []
    for cue in transcript.get("cues") or []:
        units.append(
            {
                "unit_id": f"mu-{int(cue['index']):04d}",
                "kind": "subtitle_cue",
                "start_ms": int(cue["start_ms"]),
                "end_ms": int(cue["end_ms"]),
                "start": str(cue["start"]),
                "end": str(cue["end"]),
                "text": str(cue["text"]),
                "char_start": int(cue["char_start"]),
                "char_end": int(cue["char_end"]),
                "cue_hash": str(cue["text_sha256"]),
                "locator": f"chars:{int(cue['char_start'])}-{int(cue['char_end'])}",
                "language": str((transcript.get("track") or {}).get("language_code") or ""),
                "properties": {
                    "is_generated": bool((transcript.get("track") or {}).get("is_generated")),
                    "subtitle_type": "auto" if (transcript.get("track") or {}).get("is_generated") else "manual",
                },
            }
        )
    return units


def build_text_units(
    transcript: Mapping[str, Any], media_units: Sequence[Mapping[str, Any]], span_id: str
) -> list[dict[str, Any]]:
    """TextUnit rows: tiling the span exactly, no gap, no overlap (rule 5).

    Unit ``i`` spans ``[cue[i].char_start, cue[i+1].char_start)`` and the last
    unit ends at ``len(text)``; the trailing newline separator belongs to the
    unit whose cue precedes it.  Ported from ``yt_normalize.build_text_units``.
    """
    cues = list(transcript.get("cues") or [])
    text = str(transcript.get("text") or "")
    units: list[dict[str, Any]] = []
    for position, cue in enumerate(cues):
        start = int(cue["char_start"])
        end = int(cues[position + 1]["char_start"]) if position + 1 < len(cues) else len(text)
        quote = text[start:end]
        units.append(
            {
                "unit_id": f"tu-{position:04d}",
                "span_id": span_id,
                "start": start,
                "end": end,
                "quote": quote,
                "text_hash": sha256_text(quote),
                "parent_id": str(media_units[position]["unit_id"]),
                "locator": f"chars:{start}-{end}",
            }
        )
    return units


def normalized_document_payload(
    transcript: Mapping[str, Any],
    *,
    artifact_id: str,
    artifact_sha256: str,
    source_url: str | None,
    fetched_at: str | None,
    license_value: str,
) -> dict[str, Any]:
    """The §5 MediaUnit/TextUnit document the track CLI writes (never the engine)."""
    text = str(transcript.get("text") or "")
    subject_id = transcript_id(transcript)
    span_id = f"span:{subject_id}"
    media_units = build_media_units(transcript)
    text_units = build_text_units(transcript, media_units, span_id)
    return {
        "format": "edg.youtube.normalized/v1",
        "subject_id": subject_id,
        "transcript_sha256": str(transcript.get("transcript_sha256") or ""),
        "artifact": {
            "artifact_id": artifact_id,
            "source_url": source_url or "",
            "version": str(transcript.get("transcript_sha256") or ""),
            "media_type": "application/json; charset=utf-8",
            "sha256": artifact_sha256,
            "fetched_at": fetched_at,
            "license": license_value,
            "locator_scheme": "chars",
        },
        "span": {
            "artifact_id": artifact_id,
            "locator": f"chars:0-{len(text)}",
            "start": 0,
            "end": len(text),
            "text_hash": sha256_text(text),
            "quote": text,
        },
        "media_units": media_units,
        "text_units": text_units,
        "provenance": {
            "subject_id": subject_id,
            "span_id": span_id,
            "unit_ids": [unit["unit_id"] for unit in text_units],
            "verification": VERIFICATION,
        },
        "coverage": {
            "status": str((transcript.get("coverage") or {}).get("status") or "unknown"),
            "total_chars": len(text),
            "covered_chars": sum(unit["end"] - unit["start"] for unit in text_units),
            "gap_chars": 0,
            "char_ratio": round(
                sum(unit["end"] - unit["start"] for unit in text_units) / len(text), 6
            ),
            "media_unit_count": len(media_units),
            "text_unit_count": len(text_units),
        },
        "verification": VERIFICATION,
    }


# ---------------------------------------------------------------------------
# Contract (schema v2, SWE-technical view).
# ---------------------------------------------------------------------------

def _capability(
    name: str,
    *,
    supported: bool,
    evidence: Sequence[str],
    fields: Sequence[str] = (),
    reason: str | None = None,
    status: str | None = None,
) -> dict[str, Any]:
    row: dict[str, Any] = {
        "name": name,
        "status": status or ("supported" if supported else "unsupported"),
        "evidence": list(evidence),
        "fields": list(fields),
        "fail_closed": (
            "require_capability raises swe.graph_boundary.UnsupportedCapabilityError"
        ),
    }
    if row["status"] != "supported":
        row["reason"] = reason or "declared unsupported (never silently degraded)"
    return row


def build_contract(
    *,
    observed: Mapping[str, Any],
    artifact_sha256: str | None = None,
    transcript: Mapping[str, Any] | None = None,
    media_units: Sequence[Mapping[str, Any]] = (),
    text_units: Sequence[Mapping[str, Any]] = (),
    exact_provenance: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """The schema-v2 source contract for this track (validated by
    :func:`swe.usdi.source_contract.load_contract_text`).

    Capabilities are evidence-gated: ``caption_fetch`` is ``supported`` only
    when the latest e2e fetch succeeded; on a block it is ``blocked`` and the
    typed blocker carries the numeric HTTP status.
    """
    video_id = str(observed.get("video_id") or DEFAULT_VIDEO)
    canonical_url = str(observed.get("canonical_url") or f"https://www.youtube.com/watch?v={video_id}")
    listing = observed.get("listing")
    fetch_ok = bool(observed.get("fetch") and observed["fetch"].get("status") == "ok")
    normalize_ok = bool(observed.get("normalize") and observed["normalize"].get("status") == "ok")
    blocker = observed.get("blocker")
    title = str((transcript or {}).get("video", {}).get("title") or observed.get("title") or "")
    author = str((transcript or {}).get("video", {}).get("author") or observed.get("author") or "")

    capabilities = [
        _capability(
            "caption_listing",
            supported=bool(listing and listing.get("status") == "ok"),
            evidence=["e2e metrics phases.discovery (track listing)"] if listing else [],
            fields=["language_code", "is_generated", "is_translatable"],
        ),
        _capability(
            "caption_fetch",
            supported=fetch_ok,
            status="blocked" if not fetch_ok and blocker else None,
            evidence=["e2e metrics phases.fetch (caption track fetch)"] if fetch_ok else [],
            fields=["snippets", "cue_count", "coverage"],
            reason=(
                None
                if fetch_ok
                else "latest e2e fetch blocked; the typed blocker records the numeric HTTP "
                "status when observable (never bypassed)"
            ),
        ),
        _capability(
            "cue_media_units",
            supported=normalize_ok,
            evidence=["e2e metrics phases.normalize (cue-level timed spans)"] if normalize_ok else [],
            fields=["kind", "start_ms", "end_ms", "text", "char_start", "char_end", "cue_hash", "locator", "language"],
        ),
        _capability(
            "text_unit_projection",
            supported=normalize_ok,
            evidence=["e2e metrics phases.normalize (§5 tiling units)"] if normalize_ok else [],
            fields=["unit_id", "span_id", "start", "end", "quote", "text_hash", "parent_id", "locator"],
        ),
        _capability(
            "hashing",
            supported=normalize_ok,
            evidence=["e2e metrics verification (§5 rules 1-3)"] if normalize_ok else [],
            fields=["artifact_sha256", "text_hash", "transcript_sha256"],
        ),
        _capability(
            "coverage",
            supported=normalize_ok,
            evidence=["e2e metrics phases.normalize (coverage)"] if normalize_ok else [],
            fields=["full", "partial", "rejected", "cue_ratio", "char_ratio"],
        ),
        _capability(
            "metadata_oembed_limited",
            supported=fetch_ok,
            evidence=["e2e metrics phases.fetch (oEmbed title/author)"] if fetch_ok else [],
            fields=["title", "author"],
        ),
        _capability(
            "transcript_hash_fetch_time_independent",
            supported=True,
            evidence=["tests/test_usdi_source_youtube.py (hash excludes fetched_at/retrieved_at)"],
            fields=["transcript_sha256"],
        ),
        _capability(
            "asr_fallback",
            supported=False,
            evidence=[],
            reason="always false: no captions means rejected, never synthesized; no paid calls",
        ),
        _capability(
            "license_determination",
            supported=False,
            evidence=[],
            reason="oEmbed exposes no license field; license=undetermined (per-video check required)",
        ),
        _capability(
            "duration_metadata",
            supported=False,
            evidence=[],
            reason="not exposed by oEmbed; duration_ms=None",
        ),
    ]
    phases = [
        {
            "name": "discovery",
            "status": "supported" if listing and listing.get("status") == "ok" else "blocked",
            **(
                {}
                if listing and listing.get("status") == "ok"
                else {"reason": "track listing blocked; typed blocker recorded"}
            ),
            "evidence": ["e2e metrics phases.discovery"],
            "owner": "swe_mechanism",
        },
        {
            "name": "fetch",
            "status": "supported" if fetch_ok else "blocked",
            **({} if fetch_ok else {"reason": "caption fetch blocked; typed blocker recorded"}),
            "evidence": ["e2e metrics phases.fetch"],
            "owner": "swe_mechanism",
        },
        {
            "name": "normalize",
            "status": "supported" if normalize_ok else "not_exercised",
            **({} if normalize_ok else {"reason": "not exercised: no live artifact"}),
            "evidence": ["e2e metrics phases.normalize"],
            "owner": "swe_mechanism",
        },
        {
            "name": "version",
            "status": "supported",
            "evidence": [
                "transcript_sha256 over canonical content JSON (video_id, language_code, "
                "is_generated, cues); fetch-time independent"
            ],
            "owner": "swe_mechanism",
        },
        {
            "name": "subscribe",
            "status": "unsupported",
            "reason": (
                "the public timedtext clients expose no version signals (no ETag/"
                "Last-Modified); host-paced re-drive compares transcript_sha256"
            ),
            "evidence": [],
            "owner": "research_policy",
        },
    ]
    source_versions = []
    if transcript and transcript.get("transcript_sha256"):
        source_versions.append(
            {
                "version_id": transcript_id(transcript),
                "content_sha256": str(transcript["transcript_sha256"]),
                "signals": ["content_sha256"],
                "evidence": ["e2e run preserved artifact"],
            }
        )
    rights = {
        "redistribution_allowed": None,
        "restrictions": [
            "standard-license videos: no wholesale redistribution of the transcript; "
            "local experiment artifacts only",
            "CC-licensed videos: the caption text inherits the video's Creative Commons "
            "license (BY / BY-SA / BY-NC / BY-NC-SA / BY-NC-ND); reuse requires "
            "attribution and the specific CC terms must be checked per video",
            "short quotes for commentary/criticism with attribution are the only "
            "permitted external use of standard-license caption text",
            "full transcripts are not redistributed as standalone assets for "
            "standard-license videos; artifacts stay local to this experiment repo",
            "this track does not itself determine the license of the probed video; "
            "the video license must be checked before any reuse decision",
        ],
        "license": "undetermined",
        "license_source": "oEmbed (no license field); yt-dlp metadata never called by this "
        "adapter (documented hang, trace out/blocker_ytdlp_metadata.json)",
        "terms_url": "https://www.youtube.com/t/terms",
        "rights_status": "not_reviewed_discovery_only",
        "ai_training": "not_reviewed_discovery_only",
        "robots_signals": [],
        "asr_opt_in": {
            "enabled": False,
        },
    }
    blockers = [dict(blocker)] if isinstance(blocker, Mapping) else []
    versions: dict[str, Any] = {
        "fetch_time_independent": True,
        "source_versions": source_versions,
        "has_version": {
            "from": "KnowledgeSource",
            "edge": "HAS_VERSION",
            "to": "SourceVersion",
            "projection_target": "research_engine OverGraph SourceVersion node "
            "(research_engine/graph.py); projected by the Research layer, not here",
        },
    }
    if artifact_sha256 is not None:
        versions["artifact_sha256"] = artifact_sha256
    if transcript and transcript.get("transcript_sha256"):
        versions["content_hash"] = str(transcript["transcript_sha256"])
    contract = {
        "format": "usdi.source_contract/v2",
        "contract_id": "youtube-captions-source",
        "source": {
            "name": "youtube-captions (public captions, no login)",
            "canonical_url": canonical_url,
            "parser_primary": "youtube-transcript-api 1.2.5 (workspace-local vendor chain python/usdi_vendor/youtube_transcript_api_chain)",
            "reference_client": "youtube-transcript-api (listing + fetch); oEmbed (title/author)",
            "notes": [
                f"probe video {video_id}",
                "no login, no user cookies, no proxy/VPN, no user-agent spoofing",
                "IP-throttling sensitive: IpBlocked/HTTP 429 become a typed blocker with the "
                "numeric status, never a retry loop or bypass",
            ],
        },
        "status": "experiment_discovery_only",
        "phases": phases,
        "capabilities": capabilities,
        "identity": {
            "artifact_id": f"track:{video_id}",
            "source_url": canonical_url,
            "fields": ["video_id", "language_code", "is_generated"],
        },
        "versions": versions,
        "subscribe": {
            "supported": False,
            "mechanism": "host-paced re-drive of swe.runtime.WorkflowRunner.run/.resume "
            "(python/swe/runtime.py:195/290/427); no new poller",
            "signals": ["content_sha256"],
            "policy": {
                "ttl_ms": None,
                "conditional_request": False,
                "etag_never_alone_as_version": True,
                "unchanged_rule": "unchanged transcript_sha256 means no new SourceVersion; "
                "never a silent overwrite",
            },
            "unsupported_reason": "no version signals via the public timedtext clients; "
            "subscribe is explicit unsupported (re-drive re-fetches and compares the hash)",
        },
        "rights": rights,
        "media_units": list(media_units),
        "text_units": list(text_units),
        "exact_provenance": {
            "artifact_hash_matches_bytes": bool((exact_provenance or {}).get("artifact_hash_matches_bytes")),
            "span_slice_matches_quote": bool((exact_provenance or {}).get("span_slice_matches_quote")),
            "hash_matches_quote": bool((exact_provenance or {}).get("hash_matches_quote")),
            "units_inside_span": bool((exact_provenance or {}).get("units_inside_span")),
            "units_cover_span_without_gap": bool((exact_provenance or {}).get("units_cover_span_without_gap")),
            "verifier": "swe.usdi.span_projection (verify_document + verify_unit_coverage)",
            "verification_claim": VERIFICATION,
        },
        "blockers": blockers,
        "cost": {
            "incurred_usd": 0.0,
            "reference_rows": [
                {
                    "label": "YouTube Data API v3 captions.download (OAuth 2.0)",
                    "amount_usd": 0.0,
                    "source": "https://developers.google.com/youtube/v3/guides/implementation/captions",
                    "executed": False,
                },
                {
                    "label": "YouTube Data API v3 captions.list (OAuth 2.0)",
                    "amount_usd": 0.0,
                    "source": "https://developers.google.com/youtube/v3/docs/captions/list",
                    "executed": False,
                },
            ],
            "note": (
                "list price USD 0.00 per official docs; quota-based: 50 units per "
                "captions.download, 50 per captions.list, 10,000 units/day default, "
                "extension via a free request. captions.download requires OAuth and works "
                "for videos the authorized user manages. Documented without any call; "
                "incurred cost of this track is USD 0.00."
            ),
        },
        "trust": {
            "experiment": "experiment_discovery_only",
            "trust": "untrusted_discovery",
            "claim_role": "discovery_hint",
            "verification": VERIFICATION,
        },
        "boundary": {
            "swe_generic_reused": [
                "python/swe/graph_boundary.py (capability gate, ProvenanceEnvelope)",
                "python/swe/graph_operation.py (operation envelope pattern)",
                "python/swe/runtime.py (host-paced re-drive)",
            ],
            "swe_generic_new": [
                "python/swe/usdi/source_contract.py (typed blocker, SourceVersion, cost rows)",
                "python/swe/usdi/span_projection.py (§5 verifier, span/time projection)",
                "python/swe/usdi/adapter.py (SourceAdapter seam)",
                "python/swe/usdi/run_usdi_e2e.py (e2e harness, exit codes)",
            ],
            "research_domain": [
                "MediaUnit/TextUnit exact schema (§5): projected here in normalized_document_payload, "
                "written only by the track CLI; the engine never learns the types",
                "per-source rights/unsupported tables and subscribe policy (Research layer)",
            ],
            "graph_seam": "ProvenanceEnvelope {source_uri, locator, content_sha256, media_type, "
            "observed_at, properties}; domain fields travel via locator + properties",
            "evidence_seam": "Provenance {source_id, locator, content_hash, retrieved_at_ms, "
            "provider} + source_metadata (license undetermined, rights notes)",
        },
    }
    # Strict vocabulary: strip fields the schema/strict walk does not know.
    return {key: value for key, value in contract.items() if key in _CONTRACT_ROOT_KEYS}


_CONTRACT_ROOT_KEYS = frozenset(
    {
        "format", "contract_id", "source", "status", "phases", "capabilities",
        "identity", "versions", "subscribe", "rights", "media_units", "text_units",
        "exact_provenance", "blockers", "cost", "trust", "boundary",
    }
)


# ---------------------------------------------------------------------------
# CLI: e2e harness wrapper + contract/domain artifact writer.
# ---------------------------------------------------------------------------

def _write_json(path: Path, payload: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )


def run_cli(argv: Sequence[str] | None = None) -> int:
    """Run the e2e harness for the registered adapter and write the artifacts.

    Writes ``contract.json`` (schema-v2 technical view) on every outcome and
    the typed blocker artifact on a block; ``normalized.json`` with the §5
    MediaUnit/TextUnit payload on success.  Exit codes: 0 ok, 2 typed blocker,
    1 error.
    """
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--video", default=DEFAULT_VIDEO, help="video id or URL (default: ipVxxxqwBQw)")
    parser.add_argument("--language", action="append", default=None, help="requested language, repeatable (default: en)")
    parser.add_argument("--out", default="out", help="artifact directory")
    parser.add_argument("--timeout", type=float, default=30.0, help="client timeout in seconds")
    args = parser.parse_args(argv)
    languages = tuple(args.language or DEFAULT_LANGUAGES)
    adapter = YouTubeCaptionsAdapter(video=args.video, languages=languages, timeout=args.timeout)
    register_adapter(ADAPTER_NAME, lambda: adapter)
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)

    try:
        metrics = asyncio.run(run_e2e(adapter, out_dir=out))
    except Exception as error:  # noqa: BLE001 - capability gate and harness errors
        print(f"youtube_captions: e2e failed: {type(error).__name__}: {error}")
        return 1

    # Contract: the SWE-technical view, from what the run actually observed.
    transcript = adapter._transcript
    media_units: list[dict[str, Any]] = []
    text_units: list[dict[str, Any]] = []
    exact_provenance: dict[str, Any] = {}
    if transcript and metrics.status == "ok":
        artifact_id = metrics.artifact_id or f"track:{adapter.observed.get('video_id')}"
        artifact_sha256 = metrics.phases.get("fetch", {}).get("content_sha256")
        media_units = build_media_units(transcript)
        text_units = build_text_units(transcript, media_units, f"span:{transcript_id(transcript)}")
        exact_provenance = {
            "artifact_hash_matches_bytes": metrics.verification.get("artifact_hash_matches_bytes"),
            "span_slice_matches_quote": metrics.verification.get("span_slice_matches_quote"),
            "hash_matches_quote": metrics.verification.get("hash_matches_quote"),
            "units_inside_span": True,
            "units_cover_span_without_gap": True,
        }
        _write_json(
            out / "normalized.json",
            normalized_document_payload(
                transcript,
                artifact_id=artifact_id,
                artifact_sha256=artifact_sha256 or "",
                source_url=adapter.observed.get("canonical_url"),
                fetched_at=metrics.phases.get("fetch", {}).get("retrieved_at"),
                license_value="undetermined",
            ),
        )
    contract = build_contract(
        observed=adapter.observed,
        artifact_sha256=metrics.phases.get("fetch", {}).get("content_sha256"),
        transcript=transcript,
        media_units=media_units,
        text_units=text_units,
        exact_provenance=exact_provenance,
    )
    _write_json(out / "contract.json", contract)
    if adapter.observed.get("blocker"):
        _write_json(
            out / f"{SOURCE_ID}.blocker.json",
            {
                "format": BLOCKER_FORMAT,
                "generated_at_utc": _utc_now(),
                "stage": adapter.observed["blocker"].get("stage"),
                "status": "blocked",
                "video": {
                    "requested": adapter.observed.get("requested"),
                    "video_id": adapter.observed.get("video_id"),
                },
                "blocker": adapter.observed["blocker"],
                "transcript_created": False,
                "fabricated": False,
                "policy_tags": {
                    "experiment": "experiment_discovery_only",
                    "trust": "untrusted_discovery",
                    "claim_role": "discovery_hint",
                    "verification": VERIFICATION,
                },
            },
        )
    print(
        f"youtube_captions: status={metrics.status} "
        f"cues={metrics.phases.get('normalize', {}).get('spans', 0)} "
        f"spans={metrics.spans_verified}/{metrics.spans_total} "
        f"network_requests={adapter.observed.get('network_requests', 0)}"
    )
    if metrics.error:
        print(f"youtube_captions: {metrics.error}")
    if metrics.status == "blocked" and adapter.observed.get("blocker"):
        blocker = adapter.observed["blocker"]
        print(
            f"youtube_captions: blocked stage={blocker.get('stage')} "
            f"code={blocker.get('code')} http_status={blocker.get('http_status')} "
            "(typed blocker artifact written; no retry, no bypass)"
        )
    return e2e_exit_code(metrics)


if __name__ == "__main__":
    raise SystemExit(run_cli())
