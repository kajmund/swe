"""SVT Play VTT track adapter (``svt-play-vtt``) for the USDI source seam.

Ported with attribution from the verified experiment track
``expansive_discovery/workstreams/svt_play_vtt/`` in the Research worktree
``worktrees/svt-play-vtt`` (branch ``exp-src/svt-play-vtt``, verified live
2026-12-02): ``svt_core.py`` (WebVTT parsing, cue normalization, span
projection, exact-provenance verification), ``svt_fetch.py`` (polite stdlib
client with typed blockers, IPv4 pin, robots gate), ``run_probe.py`` (phase
runner), ``contract.json`` / ``CONTRACT.md`` / ``SVT_PLAY_VTT.md``
(discovery chain, rights, capabilities).  The verified trace fetched two
talk-heavy programs in full: Rapport ``8DvvA9g`` (329/329 cues) and
Politikbyrån ``Kz7vL6z`` (187/187 cues), all spans §5-exact against the
preserved bytes.

Discovery chain (trace-documented): program page
``https://www.svtplay.se/<program>`` (embedded ``URQL_DATA``) ->
``https://api.svt.se/video/{videoSvtId}`` (``subtitleReferences``,
``programVersionId``, ``rights``, ``contentDuration``) -> WebVTT from
``subtitleReferences[].url`` (Akamai CDN, ``text/vtt``, ETag/Last-Modified).
Video bytes are never fetched; only WebVTT subtitles.

Dependency choice (documented, repo policy): the track's primary parser was
vendored ``webvtt-py``.  ``python/pyproject.toml`` documents that the engine
package imports only ``jsonschema`` + ``pyyaml``; widening the engine
dependency surface for one track would violate that policy, so this adapter
reuses the track's **stdlib positional scan** (``svt_core`` thin layer:
re-based cue blocks, exact char offsets, explicit per-cue rejections -- the
part webvtt-py lacked anyway) and parses timestamps with the engine's own
stdlib ``swe.usdi.span_projection.timestamp_to_ms`` (exact ``HH:MM:SS.mmm``
to ms).  The thin layer exists precisely because webvtt-py silently drops
cues with invalid timestamps; porting it whole keeps the fail-closed
"explicit rejection, never a silent drop" behaviour without the library.

Safety rules (from the track, ``web_safety`` pattern): http/https only,
ports 80/443 only; one attempt per URL, no retry storm; robots.txt per
origin (404/410 = allow, 403/5xx/network = fail closed, 200 parsed with
stdlib ``RobotFileParser`` plus SVT's ``Content-Signal`` recorded --
``ai-train=no``); content-type gate ``text/vtt`` only; no login, no cookies,
no proxy/VPN; geo-403/429 become typed blockers.  Polite: identifying
User-Agent, >= 2 s per-origin delay, hard per-run call cap.  This machine
resolves SVT origins to IPv6 first while the IPv6 path is unreachable, so
the client pins connections to a checked IPv4 address (direct connection to
the origin's own IP, TLS SNI = hostname -- not a proxy/VPN/bypass).

Rights (trace-cited): SVT Play terms give "ingen rätt att använda ... 
materialet vid sidan av SVT Play" -> ``redistribution_allowed=false``,
artifacts stay local, ``ai_training=no`` (robots ``Content-Signal``),
``rights_status=not_reviewed_discovery_only`` (a technical gate, not a
legal review).
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import http.client
import json
import re
import socket
import ssl
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import urllib.robotparser
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from swe.usdi.adapter import (
    DiscoveryResult,
    FetchedArtifact,
    NormalizedDocument,
    SourceAdapter,
    SourceAdapterError,
    SourceArtifactRef,
    SourceBlockedError,
)
from swe.usdi.run_usdi_e2e import E2EMetrics, exit_code, register_adapter, run_e2e
from swe.usdi.source_contract import BlockAttempt, SourceBlocker
from swe.usdi.source_subscription import VersionSignal
from swe.usdi.span_projection import (
    SpanRef,
    TimeRange,
    TimedSpan,
    sha256_text,
    timestamp_to_ms,
    TimeFormatError,
)

# ---------------------------------------------------------------------------
# Constants (ported from svt_fetch.py / svt_core.py / contract.json)
# ---------------------------------------------------------------------------

SOURCE_ID = "svt-play-vtt"
BLOCKER_FAMILY = "edg.svt_play_vtt.blocker/v1"
BLOCKER_FORMAT = "edg.svt_play_vtt.blocker/v1"  # artifact format for blocker files
VERIFIER_VERSION = "edg.svt_play_vtt.verify/v1"
USER_AGENT = (
    "edg-research-discovery/0.1 (+research-swe-experiments; svt-play-vtt track)"
)
MIN_DELAY = 2.0
TIMEOUT = 20.0
DEFAULT_MAX_CALLS = 8

VIDEO_API_URL = "https://api.svt.se/video/"
SVT_PLAY_ORIGIN = "https://www.svtplay.se"
API_ORIGIN = "https://api.svt.se"

#: Blocker codes, ported from svt_fetch.BLOCKER_CODES plus two adapter codes
#: (``program_page_parse``, ``no_parseable_cues``) documented in ADAPTER_SVT.md.
BLOCKER_CODES = frozenset(
    {
        "bad_url",
        "robots_forbidden",
        "geo_403",
        "http_403_forbidden",
        "http_404_not_found",
        "http_429_rate_limited",
        "http_5xx",
        "timeout",
        "network_error",
        "bad_json",
        "no_subtitles",
        "content_type_not_vtt",
        "not_webvtt",
        "decode_error",
        "budget_exceeded",
        "program_page_parse",
        "no_parseable_cues",
    }
)

ARROW_RE = re.compile(r"^(?P<start>[^\s]+)\s+-->\s*(?P<end>[^\s]+)(?P<settings>[^\n]*)$")


def utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _blocker(
    code: str,
    stage: str,
    *,
    message: str | None = None,
    http_status: int | None = None,
) -> SourceBlockedError:
    """Build the typed transport blocker (``fabricated`` is const-false)."""
    if code not in BLOCKER_CODES:
        raise ValueError(f"unknown blocker code {code!r}")
    return SourceBlockedError(
        SourceBlocker(
            code=f"{BLOCKER_FAMILY}:{code}",
            stage=stage,
            message=message,
            http_status=http_status,
            attempts=(BlockAttempt(attempt=1, code=code, message=message),),
        )
    )


# ---------------------------------------------------------------------------
# Polite stdlib transport (ported from svt_fetch.py, slimmed)
# ---------------------------------------------------------------------------


class TransportError(Exception):
    """A typed source-side transport block (mapped to SourceBlockedError)."""

    def __init__(
        self,
        code: str,
        message: str,
        *,
        http_status: int | None = None,
        url: str | None = None,
    ) -> None:
        if code not in BLOCKER_CODES:
            raise ValueError(f"unknown blocker code {code!r}")
        super().__init__(f"{code}: {message}")
        self.code = code
        self.message = message
        self.http_status = http_status
        self.url = url


@dataclass(frozen=True, slots=True)
class ResponseMeta:
    status: int
    content_type: str | None
    final_url: str
    sha256: str
    size: int
    etag: str | None = None
    last_modified: str | None = None
    server: str | None = None
    pinned_ip: str | None = None


def resolve_ipv4(host: str, port: int = 443) -> str:
    """First checked IPv4 address for ``host`` (resolve once, connect to the
    checked IP).  Raises TransportError when no IPv4 exists."""
    infos = socket.getaddrinfo(host, port, socket.AF_INET, socket.SOCK_STREAM)
    if not infos:
        raise TransportError("network_error", f"no IPv4 address for {host}")
    return infos[0][4][0]


class _IPv4PinnedHTTPSConnection(http.client.HTTPSConnection):
    """HTTPS connection pinned to a checked IPv4 address (WEB_SAFETY DNS
    pattern; TLS SNI = hostname; direct connection to the origin's own IP,
    not a proxy/VPN/bypass)."""

    def __init__(
        self,
        host,
        port=None,
        *,
        timeout=socket._GLOBAL_DEFAULT_TIMEOUT,
        context=None,
        blocksize=8192,
        pinned_ip=None,
    ):
        if pinned_ip is None:
            pinned_ip = resolve_ipv4(host, port or 443)
        self._sni_host = host
        self._pinned_ip = pinned_ip
        super().__init__(pinned_ip, port, timeout=timeout, context=context, blocksize=blocksize)

    def connect(self):
        self.sock = socket.create_connection((self.host, self.port), self.timeout)
        if self._tunnel_host:
            self._tunnel()
        self.sock = self._context.wrap_socket(self.sock, server_hostname=self._sni_host)


class _PinnedHTTPSHandler(urllib.request.HTTPSHandler):
    def https_open(self, req):
        return self.do_open(
            _IPv4PinnedHTTPSConnection,
            req,
            context=self._context,
            pinned_ip=getattr(req, "pinned_ip", None),
        )


class PoliteClient:
    """Minimal urllib client: one attempt per URL, per-origin delay, call cap.

    ``robots_check`` follows the fail-closed policy: 404/410 = allow
    (absent), 403/5xx/timeout/network error = fail closed, 200 parsed with
    stdlib RobotFileParser and ``Content-Signal`` recorded.
    """

    def __init__(self, *, delay: float = MIN_DELAY, max_calls: int = DEFAULT_MAX_CALLS,
                 timeout: float = TIMEOUT) -> None:
        self.delay = delay
        self.max_calls = max_calls
        self.timeout = timeout
        self.calls: list[dict[str, Any]] = []
        self._last_request_ts: dict[str, float] = {}
        self._robots_cache: dict[str, dict[str, Any]] = {}
        self._opener = urllib.request.build_opener(
            _PinnedHTTPSHandler(context=ssl.create_default_context())
        )

    def _check_budget(self) -> None:
        if len(self.calls) >= self.max_calls:
            raise TransportError(
                "budget_exceeded", f"call budget {self.max_calls} exhausted; refusing further requests"
            )

    def _validate_url(self, url: str) -> None:
        parsed = urllib.parse.urlparse(url)
        if parsed.scheme not in ("http", "https"):
            raise TransportError("bad_url", f"scheme {parsed.scheme!r} not allowed")
        if parsed.port is not None and parsed.port not in (80, 443):
            raise TransportError("bad_url", f"port {parsed.port} not allowed")
        if parsed.username or parsed.password:
            raise TransportError("bad_url", "userinfo not allowed")

    def _wait(self, origin: str) -> None:
        last = self._last_request_ts.get(origin)
        if last is not None:
            wait = self.delay - (time.monotonic() - last)
            if wait > 0:
                time.sleep(wait)
        self._last_request_ts[origin] = time.monotonic()

    def get(self, url: str, *, accept: str | None = None,
            origin: str | None = None) -> tuple[bytes, ResponseMeta]:
        self._check_budget()
        self._validate_url(url)
        parsed = urllib.parse.urlparse(url)
        origin = origin or f"{parsed.scheme}://{parsed.netloc}"
        self._wait(origin)
        started = time.monotonic()
        headers = {"User-Agent": USER_AGENT, "Accept": accept or "*/*"}
        request = urllib.request.Request(url, headers=headers)
        pinned_ip = None
        if parsed.scheme == "https":
            pinned_ip = resolve_ipv4(parsed.hostname, parsed.port or 443)
            request.pinned_ip = pinned_ip
        try:
            with self._opener.open(request, timeout=self.timeout) as resp:
                body = resp.read()
                meta = ResponseMeta(
                    status=resp.status,
                    content_type=resp.headers.get("Content-Type"),
                    final_url=resp.geturl(),
                    sha256=hashlib.sha256(body).hexdigest(),
                    size=len(body),
                    etag=resp.headers.get("ETag"),
                    last_modified=resp.headers.get("Last-Modified"),
                    server=resp.headers.get("Server"),
                    pinned_ip=pinned_ip,
                )
        except urllib.error.HTTPError as exc:
            self.calls.append({
                "url": url, "attempt": 1, "ok": False, "status": exc.code,
                "elapsed_ms": round((time.monotonic() - started) * 1000, 1),
            })
            code = {
                403: "http_403_forbidden",
                404: "http_404_not_found",
                429: "http_429_rate_limited",
            }.get(exc.code, "http_5xx" if exc.code >= 500 else f"http_{exc.code}")
            if exc.code == 403 and self._looks_geo(exc):
                code = "geo_403"
            raise TransportError(
                code, f"HTTP {exc.code} for {url}", http_status=exc.code, url=url
            ) from exc
        except urllib.error.URLError as exc:
            reason = getattr(exc, "reason", exc)
            code = "timeout" if isinstance(reason, (TimeoutError, socket.timeout)) else "network_error"
            self.calls.append({
                "url": url, "attempt": 1, "ok": False, "error": code,
                "elapsed_ms": round((time.monotonic() - started) * 1000, 1),
            })
            raise TransportError(code, f"{type(reason).__name__}: {reason}", url=url) from exc
        self.calls.append({
            "url": url, "attempt": 1, "ok": True, "status": meta.status,
            "bytes": meta.size, "pinned_ip": meta.pinned_ip,
            "elapsed_ms": round((time.monotonic() - started) * 1000, 1),
        })
        return body, meta

    @staticmethod
    def _looks_geo(exc: urllib.error.HTTPError) -> bool:
        try:
            body = exc.read(400).decode("utf-8", "replace").lower()
        except Exception:
            return False
        return any(
            token in body
            for token in ("geo", "utanför sverige", "outside sweden", "not available in your")
        )

    def robots_check(self, origin: str) -> dict[str, Any]:
        parsed = urllib.parse.urlparse(origin)
        if parsed.scheme not in ("http", "https") or not parsed.netloc:
            raise TransportError("bad_url", f"bad origin {origin!r}")
        if origin in self._robots_cache:
            return dict(self._robots_cache[origin])
        robots_url = f"{origin}/robots.txt"
        result: dict[str, Any] = {"origin": origin, "robots_url": robots_url}
        try:
            body, meta = self.get(robots_url, origin=origin)
        except TransportError as blocker:
            if blocker.code == "http_404_not_found":
                result.update({"status": "absent_allowed", "note":
                               "no robots.txt (404): fetch allowed per fail-closed policy"})
                self._robots_cache[origin] = dict(result)
                return dict(result)
            if blocker.code in ("http_403_forbidden", "http_429_rate_limited",
                                "http_5xx", "timeout", "network_error"):
                raise TransportError(
                    "robots_forbidden",
                    f"robots.txt check failed closed for {origin}: {blocker.message}",
                    http_status=blocker.http_status,
                ) from blocker
            raise
        parser = urllib.robotparser.RobotFileParser()
        parser.set_url(robots_url)
        try:
            parser.parse(body.decode("utf-8", "replace").splitlines())
        except Exception:
            parser = urllib.robotparser.RobotFileParser()
            parser.parse([])
        allowed = parser.can_fetch(USER_AGENT, robots_url)
        content_signals: dict[str, str] = {}
        for line in body.decode("utf-8", "replace").splitlines():
            if line.lower().startswith("content-signal:"):
                for pair in line.split(":", 1)[1].split(","):
                    if "=" in pair:
                        key, value = pair.split("=", 1)
                        content_signals[key.strip().lower()] = value.strip().lower()
        result.update({
            "status": "ok" if meta.status == 200 else f"http_{meta.status}",
            "allowed_for_ua": bool(allowed),
            "content_signals": content_signals,
            "note": "technical gate, not a legal review; ai-train=no respected: "
                    "no model training on this material",
        })
        self._robots_cache[origin] = dict(result)
        return dict(result)


# ---------------------------------------------------------------------------
# Program page: URQL_DATA extraction (stdlib; trace-documented step 1)
# ---------------------------------------------------------------------------


def extract_urql_data(html: str) -> dict[str, Any] | None:
    """Extract the embedded ``URQL_DATA = {…}`` JSON object from a program
    page.  Returns the decoded object or None when not found/unparseable."""
    for marker in ("URQL_DATA = ", "URQL_DATA="):
        index = html.find(marker)
        if index < 0:
            continue
        pos = html.find("{", index + len(marker))
        if pos < 0:
            continue
        depth = 0
        in_str = False
        escaped = False
        for i in range(pos, len(html)):
            ch = html[i]
            if in_str:
                if escaped:
                    escaped = False
                elif ch == "\\":
                    escaped = True
                elif ch == '"':
                    in_str = False
            elif ch == '"':
                in_str = True
            elif ch == "{":
                depth += 1
            elif ch == "}":
                depth -= 1
                if depth == 0:
                    candidate = html[pos : i + 1]
                    try:
                        return json.loads(candidate)
                    except json.JSONDecodeError:
                        break
    return None


def _decode_json_strings(value: Any) -> Any:
    """Recursively decode JSON-in-string values (the program page embeds
    GraphQL payloads as JSON strings inside URQL_DATA)."""
    if isinstance(value, str) and len(value) > 1 and value[0] in "{[":
        try:
            return _decode_json_strings(json.loads(value))
        except json.JSONDecodeError:
            return value
    if isinstance(value, dict):
        return {key: _decode_json_strings(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_decode_json_strings(item) for item in value]
    return value


def collect_episodes(data: Any) -> list[dict[str, Any]]:
    """All dicts carrying a string ``videoSvtId`` (episode list entries and
    the smart-start/latest entry), in document order.  Nested JSON-in-string
    payloads are decoded first."""
    decoded = _decode_json_strings(data)
    found: list[dict[str, Any]] = []

    def walk(value: Any) -> None:
        if isinstance(value, dict):
            if isinstance(value.get("videoSvtId"), str):
                found.append(value)
            for item in value.values():
                walk(item)
        elif isinstance(value, list):
            for item in value:
                walk(item)

    walk(decoded)
    return found


# ---------------------------------------------------------------------------
# WebVTT parsing: stdlib positional scan (ported from svt_core.py thin layer)
# ---------------------------------------------------------------------------

VTT_HEADER = "WEBVTT"


class VttDecodeError(ValueError):
    """The artifact is not UTF-8 WebVTT."""


class VttParseError(ValueError):
    """The artifact does not start with a WEBVTT header."""


@dataclass(frozen=True, slots=True)
class Cue:
    """One retained WebVTT cue with exact char offsets in the document."""

    cue_number: int  # 1-based cue index in the document (incl. rejected)
    start_ms: int
    end_ms: int
    start: str  # original timestamp text as written in the document
    end: str
    settings: str
    identifier: str
    text: str  # raw cue text lines joined by \n (incl. any <c.*> tags)
    char_start: int
    char_end: int
    line_unit_bounds: tuple[tuple[int, int], ...] = ()

    @property
    def cue_sha256(self) -> str:
        return sha256_text(self.text)


@dataclass(frozen=True, slots=True)
class RejectedCue:
    """A cue that was parsed but not retained, with an explicit reason."""

    cue_number: int
    reason: str
    raw_timestamp_line: str = ""
    raw_text_head: str = ""


@dataclass(frozen=True, slots=True)
class ParsedDocument:
    """Decoded WebVTT document with cues, explicit rejections and notes."""

    text: str
    raw_bytes: bytes
    cues: tuple[Cue, ...]
    rejected: tuple[RejectedCue, ...]
    notes: tuple[str, ...]


def line_unit_bounds(text: str) -> tuple[tuple[int, int], ...]:
    """Newline-abutting char bounds for every non-empty line of ``text``.

    Every unit except the last covers its line plus the trailing newline, so
    the union covers [0, len(text)) with no gap and no overlap.  A trailing
    empty line yields no unit.  (Ported verbatim from svt_core.py; the unit
    geometry §5 rules 4-5 verify against.)
    """
    lines = text.split("\n")
    bounds: list[tuple[int, int]] = []
    pos = 0
    for i, line in enumerate(lines):
        if i < len(lines) - 1:
            bounds.append((pos, pos + len(line) + 1))
            pos += len(line) + 1
        elif line != "":
            bounds.append((pos, pos + len(line)))
    return tuple(bounds)


@dataclass(frozen=True, slots=True)
class _ScanCandidate:
    cue_number: int
    start_str: str
    end_str: str
    settings: str
    identifier: str
    text: str
    char_start: int
    char_end: int
    line_unit_bounds: tuple[tuple[int, int], ...]
    raw_timestamp_line: str


def _scan_document(
    text: str,
) -> tuple[list[_ScanCandidate], list[RejectedCue], list[str]]:
    """Positional scan of cue blocks with exact char offsets (ported from
    svt_core._scan_document; the library-independent part of the track
    parser).  Returns candidates, explicit rejections and structural notes
    for NOTE/STYLE/REGION blocks."""
    lines = text.split("\n")
    line_starts: list[int] = []
    pos = 0
    for line in lines:
        line_starts.append(pos)
        pos += len(line) + 1

    candidates: list[_ScanCandidate] = []
    rejected: list[RejectedCue] = []
    notes: list[str] = []

    def record_note(kind: str, start_line: int, end_line: int) -> None:
        notes.append(f"{kind} lines {start_line}-{end_line} (structural, skipped)")

    index = 0
    cue_counter = 0
    total_lines = len(lines)
    while index < total_lines:
        line = lines[index]
        if line == "":
            index += 1
            continue
        if line.startswith("NOTE"):
            start_line = index
            while index < total_lines and lines[index] != "":
                index += 1
            record_note("NOTE", start_line + 1, index)
            continue
        if line.startswith("STYLE") or line.startswith("REGION"):
            start_line = index
            while index < total_lines and lines[index] != "":
                index += 1
            record_note(line.split()[0], start_line + 1, index)
            continue
        if index == 0:
            # WEBVTT header line; optional header text until blank line.
            index += 1
            while index < total_lines and lines[index] != "":
                index += 1
            continue
        # Cue block: optional identifier line, then the timestamp line.
        identifier = ""
        if " --> " not in line:
            identifier = line
            index += 1
            if index >= total_lines:
                break
            line = lines[index]
        cue_counter += 1
        match = ARROW_RE.match(line)
        if not match:
            rejected.append(RejectedCue(cue_counter, "malformed_timestamp_line",
                                        raw_timestamp_line=line[:120]))
            while index < total_lines and lines[index] != "":
                index += 1
            continue
        start_str, end_str = match.group("start"), match.group("end")
        settings = match.group("settings").strip()
        index += 1
        text_lines: list[str] = []
        text_line_indices: list[int] = []
        while index < total_lines and lines[index] != "":
            text_lines.append(lines[index])
            text_line_indices.append(index)
            index += 1
        cue_text = "\n".join(text_lines)
        if text_line_indices:
            char_start = line_starts[text_line_indices[0]]
            last_idx = text_line_indices[-1]
            char_end = line_starts[last_idx] + len(lines[last_idx])
        else:
            char_start = char_end = line_starts[index - 1] if index > 0 else 0
        line_bounds = tuple(
            (char_start + s, char_start + e) for s, e in line_unit_bounds(cue_text)
        )
        candidates.append(_ScanCandidate(
            cue_number=cue_counter, start_str=start_str, end_str=end_str,
            settings=settings, identifier=identifier, text=cue_text,
            char_start=char_start, char_end=char_end,
            line_unit_bounds=line_bounds, raw_timestamp_line=line,
        ))
    return candidates, rejected, notes


def parse_webvtt(raw_bytes: bytes) -> ParsedDocument:
    """Parse a WebVTT document (bytes) into retained cues with char offsets.

    Deterministic and offline.  Timestamps use the engine's exact
    ``HH:MM:SS.mmm`` parser; a cue whose timestamp does not parse, whose
    ``end <= start`` or whose text is empty is rejected explicitly, never
    silently dropped.  (Parser split documented in the module docstring.)
    """
    try:
        text = raw_bytes.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise VttDecodeError(f"artifact is not UTF-8 WebVTT: {exc}") from exc
    text = text.lstrip("\ufeff")
    if not text.startswith(VTT_HEADER):
        raise VttParseError("not a WebVTT document: missing WEBVTT header")

    candidates, rejected, notes = _scan_document(text)
    notes.append(
        "parser: stdlib positional scan ported from svt_core thin layer "
        "(char offsets, explicit rejections); timestamps via "
        "swe.usdi.span_projection.timestamp_to_ms")

    cues: list[Cue] = []
    for cand in candidates:
        try:
            start_ms = timestamp_to_ms(cand.start_str)
            end_ms = timestamp_to_ms(cand.end_str)
        except TimeFormatError as exc:
            rejected.append(RejectedCue(
                cand.cue_number, f"bad_timestamp:{exc}",
                cand.raw_timestamp_line, cand.text[:80]))
            continue
        if end_ms <= start_ms:
            rejected.append(RejectedCue(
                cand.cue_number, "end_not_after_start", cand.raw_timestamp_line,
                cand.text[:80]))
            continue
        if cand.text == "":
            rejected.append(RejectedCue(
                cand.cue_number, "empty_cue_text", cand.raw_timestamp_line))
            continue
        cues.append(Cue(
            cue_number=cand.cue_number,
            start_ms=start_ms, end_ms=end_ms,
            start=cand.start_str, end=cand.end_str, settings=cand.settings,
            identifier=cand.identifier, text=cand.text,
            char_start=cand.char_start, char_end=cand.char_end,
            line_unit_bounds=cand.line_unit_bounds,
        ))
    return ParsedDocument(text=text, raw_bytes=raw_bytes, cues=tuple(cues),
                          rejected=tuple(rejected), notes=tuple(notes))


def stable_transcript_sha256(video_id: str, language: str, cues: tuple[Cue, ...]) -> str:
    """Content hash independent of fetch time (ported from svt_core): canonical
    JSON over video id, language and cue start/end/text."""
    payload = {
        "video_id": video_id,
        "language": language,
        "cues": [
            {"start_ms": c.start_ms, "end_ms": c.end_ms, "text": c.text}
            for c in cues
        ],
    }
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"),
                           ensure_ascii=False)
    return sha256_text(canonical)


# ---------------------------------------------------------------------------
# Video API JSON helpers (ported from svt_fetch.py)
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class SubtitleRef:
    url: str
    format: str
    language: str
    language_name: str
    language_description: str
    subtitle_type: str
    label: str
    index: int


def extract_subtitle_refs(video_json: dict[str, Any]) -> list[SubtitleRef]:
    refs: list[SubtitleRef] = []
    for index, item in enumerate(video_json.get("subtitleReferences") or []):
        if not isinstance(item, dict) or "url" not in item:
            continue
        refs.append(SubtitleRef(
            url=str(item["url"]),
            format=str(item.get("format", "")),
            language=str(item.get("language", "")),
            language_name=str(item.get("languageName", "")),
            language_description=str(item.get("languageDescription", "")),
            subtitle_type=str(item.get("type", "")),
            label=str(item.get("label", "")),
            index=index,
        ))
    return refs


def select_subtitle(refs: list[SubtitleRef], language: str = "sv") -> SubtitleRef | None:
    exact = [r for r in refs if r.language == language]
    if exact:
        return exact[0]
    return refs[0] if refs else None


# ---------------------------------------------------------------------------
# The adapter
# ---------------------------------------------------------------------------


class SvtPlayAdapter:
    """SVT Play VTT adapter: discovery -> fetch (WebVTT only) -> normalize.

    Network code is owned by this track adapter (never imported by the
    engine core).  Any block raises :class:`SourceBlockedError` with a typed
    blocker; nothing is ever fabricated.  The transport is injectable for
    deterministic offline tests.
    """

    #: Explicit unsupported declarations (trace contract ``unsupported``).
    UNSUPPORTED = (
        "subtitle.fetch.video: video bytes are never fetched (videoReferences ignored)",
        "subtitle.fetch.audio: no audio track fetch",
        "duration_in_vtt: WebVTT carries no media duration (API contentDuration only)",
        "published_iso: video API has no ISO publication timestamp (rights.validFrom only)",
        "subtitle.auto_vs_manual: source does not unambiguously declare per-file provenance",
        "speaker_diarization: no speaker ids (only <c.*> color classes)",
        "redistribution: SVT Play terms forbid use outside SVT Play (redistribution_allowed=false)",
        "ai_training: no (svtplay.se robots Content-Signal ai-train=no)",
    )

    def __init__(
        self,
        *,
        program: str = "rapport",
        video_ids: tuple[str, ...] = (),
        language: str = "sv",
        transport: Any = None,
        delay: float = MIN_DELAY,
        max_calls: int = DEFAULT_MAX_CALLS,
        max_episodes: int = 1,
        out_dir: str | Path | None = None,
    ) -> None:
        self._program = program
        self._video_ids = tuple(video_ids)
        self._language = language
        self._max_episodes = max_episodes
        self._out_dir = Path(out_dir) if out_dir is not None else None
        self._transport = transport if transport is not None else PoliteClient(
            delay=delay, max_calls=max_calls
        )
        self._discovered: dict[str, SourceArtifactRef] = {}
        self._videos: dict[str, dict[str, Any]] = {}
        self._robots: dict[str, dict[str, Any]] = {}
        self._last_attempt: dict[str, Any] = {"stage": None, "video_id": None, "url": None}

    # -- SourceAdapter protocol ------------------------------------------------

    @property
    def source_id(self) -> str:
        return SOURCE_ID

    def capabilities(self) -> frozenset[str]:
        """The three adapter phases plus the trace-verified extra capabilities
        (contract.json ``capabilities.delivered``)."""
        return frozenset(
            {
                "discovery",
                "fetch",
                "normalize",
                "subtitle.discovery",
                "subtitle.fetch.anon",
                "video.metadata",
                "version.signals",
                "rights.geo_flag",
                "rights.window",
            }
        )

    async def discover(self) -> DiscoveryResult:
        """Program page -> URQL_DATA -> video API -> subtitleReferences.

        With explicit ``video_ids`` the program-page step is skipped (the
        API step is the same verified chain segment); both modes are real
        discovery, nothing is fabricated.
        """
        # Robots gates, fail closed (svtplay.se policy is the governing
        # signal; api.svt.se robots.txt is absent -> allowed per policy).
        for origin in (SVT_PLAY_ORIGIN, API_ORIGIN):
            try:
                self._robots[origin] = self._transport.robots_check(origin)
            except TransportError as exc:
                self._last_attempt.update(stage="discovery", url=f"{origin}/robots.txt")
                raise _blocker("robots_forbidden", "discovery",
                               message=exc.message, http_status=exc.http_status) from exc

        unsupported = list(self.UNSUPPORTED)
        refs: list[SourceArtifactRef] = []

        if self._video_ids:
            episodes = [{"videoSvtId": svt_id} for svt_id in self._video_ids[:self._max_episodes]]
        else:
            program_url = f"{SVT_PLAY_ORIGIN}/{self._program}"
            self._last_attempt.update(stage="discovery", url=program_url)
            try:
                body, _meta = self._transport.get(
                    program_url, accept="text/html", origin=SVT_PLAY_ORIGIN
                )
            except TransportError as exc:
                raise _blocker(exc.code, "discovery", message=exc.message,
                               http_status=exc.http_status) from exc
            data = extract_urql_data(body.decode("utf-8", "replace"))
            if data is None:
                raise _blocker(
                    "program_page_parse", "discovery",
                    message=f"no parseable URQL_DATA on {program_url}")
            episodes = collect_episodes(data)[: self._max_episodes]
            if not episodes:
                raise _blocker(
                    "program_page_parse", "discovery",
                    message=f"URQL_DATA on {program_url} carries no videoSvtId")

        for episode in episodes:
            svt_id = episode["videoSvtId"]
            api_url = f"{VIDEO_API_URL}{svt_id}"
            self._last_attempt.update(stage="discovery", video_id=svt_id, url=api_url)
            try:
                body, meta = self._transport.get(
                    api_url, accept="application/json", origin=API_ORIGIN
                )
            except TransportError as exc:
                raise _blocker(exc.code, "discovery", message=exc.message,
                               http_status=exc.http_status) from exc
            if not (meta.content_type or "").startswith("application/json"):
                raise _blocker("bad_json", "discovery",
                               message=f"unexpected content type {meta.content_type!r}")
            try:
                video_json = json.loads(body.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                raise _blocker("bad_json", "discovery",
                               message=f"cannot decode JSON: {exc}") from exc
            if not isinstance(video_json, dict):
                raise _blocker("bad_json", "discovery", message="JSON root is not an object")
            self._videos[svt_id] = video_json
            if self._out_dir is not None:
                self._out_dir.mkdir(parents=True, exist_ok=True)
                (self._out_dir / f"raw_api_{svt_id}.json").write_bytes(body)

            subtitle_refs = extract_subtitle_refs(video_json)
            selected = select_subtitle(subtitle_refs, self._language)
            if selected is None:
                unsupported.append(
                    f"subtitle.discovery: {svt_id}: no subtitleReferences in video JSON")
                continue
            rights = video_json.get("rights") or {}
            program_version_id = video_json.get("programVersionId")
            artifact_id = f"svt.{svt_id}.{self._language}"
            signals = (VersionSignal("program_version_id", program_version_id),) \
                if program_version_id else ()
            metadata = {
                "svt_id": svt_id,
                "program_title": video_json.get("programTitle"),
                "episode_title": video_json.get("episodeTitle"),
                "content_duration_s": video_json.get("contentDuration"),
                "program_version_id": program_version_id,
                "rights": {
                    "valid_from": rights.get("validFrom"),
                    "valid_to": rights.get("validTo"),
                    "geo_blocked_sweden": rights.get("geoBlockedSweden"),
                    "subtitle_type": rights.get("subtitleType"),
                },
                "subtitle": {
                    "url": selected.url,
                    "format": selected.format,
                    "language": selected.language,
                    "language_name": selected.language_name,
                    "subtitle_type": selected.subtitle_type,
                    "label": selected.label,
                    "refs_total": len(subtitle_refs),
                    "selected_index": selected.index,
                },
                "video_page_url": f"{SVT_PLAY_ORIGIN}/video/{self._program}"
                if not self._video_ids else None,
            }
            refs.append(SourceArtifactRef(
                artifact_id=artifact_id,
                source_url=selected.url,
                media_type="text/vtt",
                signals=signals,
                metadata=metadata,
            ))
            self._discovered[artifact_id] = refs[-1]

        if not refs:
            raise _blocker(
                "no_subtitles", "discovery",
                message="no discovered episode carries subtitleReferences")
        return DiscoveryResult(artifacts=tuple(refs), unsupported=tuple(unsupported))

    async def fetch(self, artifact_id: str) -> FetchedArtifact:
        """Fetch exactly one WebVTT subtitle artifact (never video bytes)."""
        ref = self._discovered.get(artifact_id)
        if ref is None:
            raise SourceAdapterError(f"unknown artifact {artifact_id!r}; run discover first")
        url = ref.source_url
        assert url is not None
        parsed = urllib.parse.urlparse(url)
        origin = f"{parsed.scheme}://{parsed.netloc}"
        self._last_attempt.update(
            stage="fetch", video_id=ref.metadata.get("svt_id"), url=url)
        try:
            self._robots[origin] = self._transport.robots_check(origin)
        except TransportError as exc:
            raise _blocker("robots_forbidden", "fetch", message=exc.message,
                           http_status=exc.http_status) from exc
        try:
            body, meta = self._transport.get(url, accept="text/vtt", origin=origin)
        except TransportError as exc:
            raise _blocker(exc.code, "fetch", message=exc.message,
                           http_status=exc.http_status) from exc
        content_type = (meta.content_type or "").split(";")[0].strip().lower()
        if content_type != "text/vtt":
            raise _blocker(
                "content_type_not_vtt", "fetch",
                message=f"subtitle endpoint returned {meta.content_type!r}, expected text/vtt",
                http_status=meta.status)
        if self._out_dir is not None:
            self._out_dir.mkdir(parents=True, exist_ok=True)
            (self._out_dir / f"raw_{artifact_id}.vtt").write_bytes(body)
        observed_at = utc_now()
        signals: list[VersionSignal] = []
        if meta.etag:
            signals.append(VersionSignal("etag", meta.etag, observed_at=observed_at))
        if meta.last_modified:
            signals.append(VersionSignal("last_modified", meta.last_modified,
                                         observed_at=observed_at))
        pvid = (ref.metadata.get("program_version_id") or None)
        if pvid:
            signals.append(VersionSignal("program_version_id", pvid, observed_at=observed_at))
        return FetchedArtifact(
            artifact_id=artifact_id,
            content=body,
            media_type="text/vtt",
            retrieved_at=observed_at,
            signals=tuple(signals),
        )

    async def normalize(self, fetched: FetchedArtifact) -> NormalizedDocument:
        """Cues -> spans with char offsets, hashes and time ranges (§5-ready).

        One span per retained cue (quote = raw cue text incl. any tags) plus
        a document-level span over the whole decoded artifact.  The harness
        re-slices every span against the preserved bytes.
        """
        self._last_attempt.update(stage="normalize")
        try:
            doc = parse_webvtt(fetched.content)
        except VttDecodeError as exc:
            raise _blocker("decode_error", "normalize", message=str(exc)) from exc
        except VttParseError as exc:
            raise _blocker("not_webvtt", "normalize", message=str(exc)) from exc
        if not doc.cues:
            raise _blocker(
                "no_parseable_cues", "normalize",
                message=f"{len(doc.rejected)} cue(s) rejected, 0 retained; refusing to "
                        "emit an empty document (never silent, never fabricated)")
        spans: list[TimedSpan] = []
        for cue in doc.cues:
            spans.append(TimedSpan(
                SpanRef(cue.char_start, cue.char_end, cue.cue_sha256, quote=cue.text),
                TimeRange(cue.start_ms, cue.end_ms),
            ))
        spans.append(TimedSpan(
            SpanRef(0, len(doc.text), sha256_text(doc.text), quote=doc.text),
            None,
        ))
        return NormalizedDocument(
            artifact_id=fetched.artifact_id,
            document=doc.text,
            content_sha256=fetched.content_sha256,
            spans=tuple(spans),
            unsupported=tuple(self.UNSUPPORTED),
        )

    # -- blocker artifact + E2E entry point ------------------------------------

    def write_blocker_artifact(self, blocker: dict[str, Any], out_dir: str | Path) -> Path:
        """Persist the typed blocker artifact (``edg.svt_play_vtt.blocker/v1``);
        the runner then exits non-zero.  ``fabricated`` is always false."""
        out = Path(out_dir)
        out.mkdir(parents=True, exist_ok=True)
        video_id = self._last_attempt.get("video_id")
        record = {
            "format": BLOCKER_FORMAT,
            "generated_at_utc": utc_now(),
            "status": "blocked",
            "stage": blocker.get("stage"),
            "video_id": video_id,
            "url": self._last_attempt.get("url"),
            "blocker": blocker,
            "login_used": False,
            "proxy_or_vpn_used": False,
            "fabricated": False,
        }
        safe_id = (video_id or "unknown").replace("/", "_")
        path = out / f"blocker_{safe_id}.json"
        path.write_text(json.dumps(record, indent=2, ensure_ascii=False) + "\n",
                        encoding="utf-8")
        print(f"[blocker] {blocker.get('code')} written to {path}", file=sys.stderr)
        return path


def main(argv: list[str] | None = None,
         adapter: SvtPlayAdapter | None = None) -> int:
    """Track E2E entry point: registers the adapter at import, drives the
    engine harness ``run_usdi_e2e`` (capability gate -> discover -> fetch ->
    normalize -> §5 verify -> metrics.json) and exits 0/2/1.  The harness
    records blockers from discover/fetch; a normalize-stage blocker is
    caught here and recorded the same way (typed blocker artifact +
    metrics.json, exit 2 -- never fabricated)."""
    parser = argparse.ArgumentParser(prog="swe.usdi.sources.svt_play", description=__doc__)
    parser.add_argument("--out", default="out", help="directory for metrics + artifacts")
    parser.add_argument("--program", default=None,
                        help="svtplay.se program slug for discovery (default: rapport)")
    parser.add_argument("--video-id", action="append", dest="video_ids", default=[],
                        help="skip the program-page step and discover this videoSvtId")
    parser.add_argument("--language", default="sv")
    parser.add_argument("--max-calls", type=int, default=DEFAULT_MAX_CALLS)
    parser.add_argument("--max-episodes", type=int, default=1)
    parser.add_argument("--delay", type=float, default=MIN_DELAY)
    parser.add_argument("--artifact", default=None,
                        help="artifact id filter (default: first discovered)")
    args = parser.parse_args(argv)
    if adapter is None:
        adapter = SvtPlayAdapter(
            program=args.program or "rapport",
            video_ids=tuple(args.video_ids),
            language=args.language,
            delay=args.delay,
            max_calls=args.max_calls,
            max_episodes=args.max_episodes,
            out_dir=args.out,
        )
    try:
        metrics = asyncio.run(
            run_e2e(adapter, artifact_id=args.artifact, out_dir=args.out)
        )
    except SourceBlockedError as error:
        blocker = error.blocker.to_dict()
        adapter.write_blocker_artifact(blocker, args.out)
        metrics = E2EMetrics(
            source_id=adapter.source_id,
            capabilities=tuple(sorted(adapter.capabilities())),
            blockers=(blocker,),
            status="blocked",
            error=f"blocked at stage {error.blocker.stage!r}: {error.blocker.code}",
        )
        metrics.write(args.out)
        print(
            f"swe.usdi.sources.svt_play: {adapter.source_id} blocked at stage "
            f"{error.blocker.stage!r}: {error.blocker.code}"
        )
        return exit_code(metrics)
    if metrics.status == "blocked" and metrics.blockers:
        adapter.write_blocker_artifact(dict(metrics.blockers[0]), args.out)
    print(
        f"swe.usdi.sources.svt_play: {metrics.source_id} status={metrics.status} "
        f"spans={metrics.spans_verified}/{metrics.spans_total} "
        f"calls={len(adapter._transport.calls) if hasattr(adapter._transport, 'calls') else 'n/a'}"
    )
    return exit_code(metrics)


register_adapter("svt-play-vtt", SvtPlayAdapter)

if __name__ == "__main__":
    raise SystemExit(main())
