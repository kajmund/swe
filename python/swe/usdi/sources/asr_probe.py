"""Opt-in ASR probe: ONE whisper-1 transcription of a short Swedish speech clip.

Owner-approved paid scope (spec v2 §9): the Swedish-podcast ASR experiment,
one call, total < $5.  This script is the podcasts track's opt-in probe only;
the adapter itself never calls it and never synthesizes a transcript.

Guardrails, all enforced here (fail-closed, never fabricating):

* the API key is read **only** from the ``OPENAI_API_KEY`` environment
  variable and is never printed, logged or written to an artifact;
* the call requires BOTH the key AND an explicit ``--execute`` flag;
* without either, the script writes a typed blocker report to
  ``out/asr_probe.json`` (``executed=false``, ``fabricated=false``) and exits 2
  -- no network call, no cost;
* with both, it makes exactly one provider call: the short Swedish clip
  ``sv-rodeby`` (147.758 s <= 4 min), reusing the verified asr_external
  pattern (``expansive_discovery/workstreams/asr_external/asr_external.py``,
  ASR_EXTERNAL.md §4): ``POST /v1/audio/transcriptions``, ``model=whisper-1``,
  ``response_format=verbose_json``, ``language=sv``, ``temperature=0``, with a
  locally built multipart body;
* the fetched audio must hash-match the frozen manifest (sha256 below) before
  any paid call; the raw provider response is preserved for audit;
* the outcome file records license (CC BY-SA 3.0), the audio sha256, segments,
  characters, list price (whisper-1 list $0.006/min) and ``actual_usd=null``
  (the API does not return an invoice amount; list price is the booking).

No other paid call is made by this track.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

ASR_FORMAT = "edg.podcast.asr_probe/v1"
MODEL = "whisper-1"
LIST_PRICE_USD_PER_MINUTE = 0.006
MAX_AUDIO_S = 4 * 60  # owner-approved scope: a short clip of at most 4 minutes

#: Frozen asset manifest row, ported from the verified asr_external trace
#: (fixtures/assets.json, ASR_EXTERNAL.md §3).
ASSET = {
    "asset_id": "sv-rodeby",
    "language": "sv",
    "title": "Rödeby (spoken encyclopedia article)",
    "source": "Swedish Wikipedia, 'Rödeby', revision 12447406 (2010-09-11), spoken article",
    "source_url": "https://sv.wikipedia.org/w/index.php?oldid=12447406",
    "download_url": "https://upload.wikimedia.org/wikipedia/commons/8/8d/Sv-R%C3%B6deby-article.ogg",
    "license": "CC BY-SA 3.0 (file); article text also CC BY-SA",
    "license_url": "https://creativecommons.org/licenses/by-sa/3.0",
    "bytes": 1724507,
    "sha256": "66531cd83cc42fa9c3467576b7fc788a457a64013646c8810e84f0b5d554c1b7",
    "duration_s": 147.758,
}

USER_AGENT = "edg-podcast-usdi-asr-probe/1.0 (owner-approved <$5 opt-in; one call)"
TIMEOUT_S = 120.0


def now_utc() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def list_price_usd(duration_s: float) -> float:
    return round(duration_s / 60.0 * LIST_PRICE_USD_PER_MINUTE, 7)


def blocked_report(code: str, message: str) -> dict[str, Any]:
    """Typed blocker report; never fabricated, never a network call."""

    return {
        "format": ASR_FORMAT,
        "generated_at_utc": now_utc(),
        "status": "blocked",
        "executed": False,
        "fabricated": False,
        "model": MODEL,
        "blocker": {"code": f"edg.podcast.asr_blocker/v1:{code}", "message": message},
        "asset": {key: ASSET[key] for key in ("asset_id", "language", "license", "duration_s")},
        "cost": {
            "list_price_usd": 0.0,
            "actual_usd": None,
            "note": "no provider call made; list price shown for the refused call",
        },
    }


def http_get(url: str, *, timeout: float = TIMEOUT_S) -> tuple[bytes, dict[str, str]]:
    request = Request(url, headers={"User-Agent": USER_AGENT})
    with urlopen(request, timeout=timeout) as response:
        data = response.read()
        headers = {key.lower(): value for key, value in dict(response.headers).items()}
        return data, headers


def _multipart(fields: list[tuple[str, str, str | None, str | None, bytes | None]]) -> tuple[bytes, str]:
    """Build a multipart/form-data body locally; no key is written anywhere."""

    boundary = "----edg-asr-" + uuid.uuid4().hex
    chunks: list[bytes] = []
    for name, content_type, value, filename, data in fields:
        chunks.append(f"--{boundary}\r\n".encode())
        disposition = f'Content-Disposition: form-data; name="{name}"'
        if filename:
            disposition += f'; filename="{filename}"'
        chunks.append(disposition.encode() + b"\r\n")
        if content_type:
            chunks.append(f"Content-Type: {content_type}\r\n".encode())
        chunks.append(b"\r\n")
        chunks.append(data if data is not None else str(value).encode())
        chunks.append(b"\r\n")
    chunks.append(f"--{boundary}--\r\n".encode())
    return b"".join(chunks), boundary


def transcribe(audio: bytes, api_key: str) -> dict[str, Any]:
    """Exactly one whisper-1 call (asr_external pattern); returns the JSON."""

    body, boundary = _multipart(
        [
            ("model", None, MODEL, None, None),
            ("language", None, ASSET["language"], None, None),
            ("temperature", None, "0", None, None),
            ("response_format", None, "verbose_json", None, None),
            ("file", "audio/ogg", None, "sv-rodeby.ogg", audio),
        ]
    )
    request = Request(
        "https://api.openai.com/v1/audio/transcriptions",
        data=body,
        headers={
            "Authorization": f"Bearer {api_key}",
            "User-Agent": USER_AGENT,
            "Content-Type": f"multipart/form-data; boundary={boundary}",
        },
    )
    started = time.monotonic()
    with urlopen(request, timeout=TIMEOUT_S) as response:
        payload = response.read()
    wall_ms = int(round((time.monotonic() - started) * 1000))
    data = json.loads(payload.decode("utf-8"))
    data["_wall_ms"] = wall_ms
    return data


def run_probe(out_dir: str | Path, *, execute: bool) -> dict[str, Any]:
    """Guard, then run the one approved call (or refuse with a typed blocker)."""

    out_path = Path(out_dir) / "asr_probe.json"
    out_path.parent.mkdir(parents=True, exist_ok=True)
    api_key = os.environ.get("OPENAI_API_KEY")
    if not api_key:
        report = blocked_report(
            "no_openai_api_key",
            "OPENAI_API_KEY is not present in the environment; the paid probe is refused. "
            "Set it and re-run with --execute to make the one owner-approved call.",
        )
        out_path.write_text(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        return report
    if not execute:
        report = blocked_report(
            "no_execute_flag",
            "OPENAI_API_KEY is present but the explicit --execute flag was not given; "
            "the paid call is refused (opt-in is never implicit).",
        )
        out_path.write_text(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        return report
    if ASSET["duration_s"] > MAX_AUDIO_S:
        report = blocked_report(
            "audio_too_long",
            f"asset duration {ASSET['duration_s']} s exceeds the approved {MAX_AUDIO_S} s scope",
        )
        out_path.write_text(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        return report
    try:
        audio, _headers = http_get(ASSET["download_url"])
    except HTTPError as error:
        report = blocked_report(
            f"http_{error.code}", f"fetching the probe audio failed with HTTP {error.code}"
        )
        out_path.write_text(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        return report
    except (URLError, OSError) as error:
        report = blocked_report("network_error", f"{type(error).__name__}: {str(error)[:200]}")
        out_path.write_text(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        return report
    audio_sha256 = hashlib.sha256(audio).hexdigest()
    if audio_sha256 != ASSET["sha256"] or len(audio) != ASSET["bytes"]:
        report = blocked_report(
            "audio_hash_mismatch",
            f"fetched audio hashes to {audio_sha256[:12]} (expected {ASSET['sha256'][:12]}); "
            "the paid call is refused rather than transcribing unverified bytes",
        )
        out_path.write_text(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        return report
    started = time.monotonic()
    result = transcribe(audio, api_key)
    wall_ms = int(round((time.monotonic() - started) * 1000))
    segments = result.get("segments") or []
    text = str(result.get("text") or "")
    report = {
        "format": ASR_FORMAT,
        "generated_at_utc": now_utc(),
        "status": "executed",
        "executed": True,
        "fabricated": False,
        "model": MODEL,
        "asset": {
            key: ASSET[key]
            for key in ("asset_id", "language", "title", "source", "source_url", "download_url",
                        "license", "license_url", "bytes", "sha256", "duration_s")
        },
        "audio_sha256_matches_manifest": audio_sha256 == ASSET["sha256"],
        "result": {
            "segments": len(segments),
            "characters": len(text),
            "wall_ms": wall_ms,
            "language": result.get("language"),
        },
        "cost": {
            "list_price_usd": list_price_usd(ASSET["duration_s"]),
            "actual_usd": None,
            "note": "list price at whisper-1 $0.006/min; the API returns no invoice amount, "
            "so actual billing is unverifiable from this environment and stays null",
        },
    }
    raw_dir = Path(out_dir) / "asr_raw"
    raw_dir.mkdir(parents=True, exist_ok=True)
    (raw_dir / "sv-rodeby.whisper-1.raw.json").write_text(
        json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    out_path.write_text(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return report


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="asr_probe", description=__doc__)
    parser.add_argument("--out", default="out", help="directory for out/asr_probe.json")
    parser.add_argument(
        "--execute",
        action="store_true",
        help="make the ONE owner-approved paid call (requires OPENAI_API_KEY in the environment)",
    )
    args = parser.parse_args(argv)
    report = run_probe(args.out, execute=args.execute)
    if report["executed"]:
        print(
            f"asr_probe: executed={report['executed']} segments={report['result']['segments']} "
            f"chars={report['result']['characters']} list_usd={report['cost']['list_price_usd']}"
        )
        return 0
    print(f"asr_probe: blocked: {report['blocker']['code']}: {report['blocker']['message']}")
    return 2


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
