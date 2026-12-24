"""Shared track plumbing: polite HTTP, call budget, typed blockers, hashing.

Ported with attribution from the verified USDI arXiv/medRxiv/Europe PMC track
(read-only source, branch ``exp-src/arxiv-pmc``):

    expansive_discovery/workstreams/arxiv_pmc/src/usdi_arxiv_pmc/
        http.py (Budget, fetch_polite, HttpResult)
        hashes.py (sha256_hex, content_id, locator mechanics)
        blockers.py (typed blockers, never fabricate)
        sources/__init__.py (save_artifact, derived_text_artifact)

Adaptation to the SWE seam: the trace's local ``BlockedError`` + JSON blocker
artifact becomes the engine's typed blocker transport
:class:`swe.usdi.adapter.SourceBlockedError` carrying
:class:`swe.usdi.source_contract.SourceBlocker` (code, stage, numeric
``http_status`` when observed, attempt records, ``fabricated=false`` by
construction).  Locator/hash mechanics are reused from
:mod:`swe.usdi.span_projection`; only the content-addressed id helper and the
polite fetch remain track-owned.

Politeness: arXiv asks ~1 request / 3 s (documented courtesy); medRxiv and
Europe PMC get 2 s.  429/Retry-After is honoured, retryable 5xx/network errors
back off linearly, non-retryable refusals raise a typed blocker -- never
fabricated data, never a silent bypass.  All three sources are free; no paid
API/model call exists anywhere in this package.
"""

from __future__ import annotations

import hashlib
import json
import time
import urllib.error
import urllib.request
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from swe.usdi.adapter import SourceBlockedError
from swe.usdi.source_contract import BlockAttempt, SourceBlocker

#: Blocker codes are typed and namespaced per track; the numeric http_status
#: is carried whenever it was observed (schema v2 blockers.http_status).
BLOCKER_CODE_PREFIX = "usdi.arxiv_pmc.blocker/v1"

USER_AGENT = (
    "usdi-arxiv-pmc-source-adapter/0.1 (research experiment; "
    "politeness delay respected; no commercial use)"
)

# ---------------------------------------------------------------------------
# Policy tags (hard rules of this track; identical to the trace's models.py)

DISCOVERY_TAGS: dict[str, Any] = {
    "experiment": "experiment_discovery_only",
    "trust": "untrusted_discovery",
    "claim_role": "discovery_hint",
    "verification": "UNVERIFIED",
}


def tagged(payload: dict[str, Any]) -> dict[str, Any]:
    """Annotate a JSON payload with the mandatory policy tags (copy)."""
    merged = dict(payload)
    merged.update(DISCOVERY_TAGS)
    return merged


def fetch_record_fields(record: Mapping[str, Any]) -> dict[str, Any]:
    """HTTP envelope when present; otherwise the injected/cache record as-is."""

    if "http" in record:
        return {"http": record["http"]}
    return dict(record)


def write_json(path: Path, payload: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(payload, ensure_ascii=False, indent=1) + "\n", encoding="utf-8"
    )


def write_jsonl(path: Path, records: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        "".join(json.dumps(record, ensure_ascii=False) + "\n" for record in records),
        encoding="utf-8",
    )


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


# ---------------------------------------------------------------------------
# Hashing and content-addressed ids (trace hashes.py)

def sha256_hex(data: bytes | str) -> str:
    if isinstance(data, str):
        data = data.encode("utf-8")
    return hashlib.sha256(data).hexdigest()


def content_id(prefix: str, *parts: str) -> str:
    """Stable content-addressed id: prefix + 12 hex chars of sha256(parts)."""
    digest = sha256_hex("\x1f".join(parts))
    return f"{prefix}-{digest[:12]}"


# ---------------------------------------------------------------------------
# Hard call budget (trace http.py)

class BudgetExceeded(Exception):
    pass


@dataclass
class Budget:
    """Hard cap on network calls for one source adapter (safety ceiling)."""

    max_calls: int
    used: int = 0
    source: str = "?"

    def take(self) -> None:
        if self.used >= self.max_calls:
            raise BudgetExceeded(f"budget {self.max_calls} calls exceeded")
        self.used += 1


@dataclass(frozen=True, slots=True)
class HttpResult:
    url: str
    final_url: str
    status: int
    headers: dict[str, str]
    body: bytes
    ok: bool
    wall_ms: float
    reason: str | None

    @property
    def bytes(self) -> int:
        return len(self.body)

    def public(self) -> dict[str, Any]:
        return {
            "url": self.url,
            "final_url": self.final_url,
            "status": self.status,
            "ok": self.ok,
            "reason": self.reason,
            "content_type": self.headers.get("Content-Type", ""),
            "bytes": self.bytes,
            "wall_ms": round(self.wall_ms, 3),
        }


def _blocker(
    kind: str,
    stage: str,
    *,
    url: str,
    detail: str,
    http_status: int | None = None,
    attempts: tuple[BlockAttempt, ...] = (),
) -> SourceBlocker:
    """Build the typed SWE blocker (fabricated is const false by the model)."""
    return SourceBlocker(
        code=f"{BLOCKER_CODE_PREFIX}/{kind}",
        stage=stage,
        http_status=http_status,
        message=f"{url}: {detail}",
        attempts=attempts,
    )


def fetch_polite(
    url: str,
    *,
    budget: Budget,
    stage: str,
    delay_s: float = 3.0,
    timeout_s: float = 30.0,
    retries: int = 2,
    headers: dict[str, str] | None = None,
) -> HttpResult:
    """Fetch *url* politely; typed blocker on refusal, never fabricated data.

    A delay is applied before the first call and grows between attempts
    (arXiv ~1 req/3 s courtesy).  Retryable conditions (429 with honoured
    Retry-After, 5xx, URLError/timeout) back off; a non-retryable HTTP
    status raises :class:`swe.usdi.adapter.SourceBlockedError` with the
    numeric ``http_status``.  Every attempt is recorded on the blocker.
    """
    time.sleep(delay_s)
    req_headers = {"User-Agent": USER_AGENT}
    req_headers.update(headers or {})
    last_err: Exception | None = None
    observed: list[BlockAttempt] = []
    for attempt in range(retries + 1):
        if attempt > 0:
            time.sleep(delay_s * (2**attempt))
        try:
            budget.take()
        except BudgetExceeded:
            raise SourceBlockedError(
                _blocker(
                    "budget_exceeded",
                    stage,
                    url=url,
                    detail=f"call budget {budget.max_calls} exhausted",
                    attempts=tuple(observed),
                )
            ) from None
        observed.append(BlockAttempt(attempt + 1))
        t0 = time.monotonic()
        try:
            with urllib.request.urlopen(
                urllib.request.Request(url, headers=req_headers), timeout=timeout_s
            ) as resp:
                body = resp.read()
                result = HttpResult(
                    url=url,
                    final_url=resp.geturl(),
                    status=resp.status,
                    headers={k: v for k, v in resp.headers.items()},
                    body=body,
                    ok=200 <= resp.status < 300,
                    wall_ms=(time.monotonic() - t0) * 1000.0,
                    reason=None,
                )
                if result.ok:
                    return result
                last_err = urllib.error.HTTPError(
                    url, resp.status, f"status {resp.status}", resp.headers, None
                )
        except urllib.error.HTTPError as exc:
            last_err = exc
            if exc.code in (429, 500, 502, 503, 504):
                if exc.code == 429 and exc.headers:
                    retry_after = exc.headers.get("Retry-After")
                    if retry_after:
                        try:
                            wait_s = float(retry_after)
                        except ValueError:
                            wait_s = 0.0
                        if wait_s > 0:
                            time.sleep(min(wait_s, 120.0))  # honour the source
                continue  # retryable
            raise SourceBlockedError(
                _blocker(
                    "http_status",
                    stage,
                    url=url,
                    detail=f"HTTP {exc.code} (not retryable)",
                    http_status=exc.code,
                    attempts=tuple(observed),
                )
            ) from None
        except (urllib.error.URLError, TimeoutError) as exc:
            last_err = exc
            continue  # retryable
    raise SourceBlockedError(
        _blocker(
            "network_timeout",
            stage,
            url=url,
            detail=f"failed after {retries + 1} attempts: {last_err!r}",
            attempts=tuple(observed),
        )
    )


# ---------------------------------------------------------------------------
# Preserved-artifact records (trace sources/__init__.py)

@dataclass(frozen=True, slots=True)
class RawArtifact:
    """A preserved byte artifact with its sha256 (rule 1 bookkeeping)."""

    artifact_id: str
    source_url: str
    local_path: str
    version: str
    media_type: str
    sha256: str
    fetched_at: str
    license: str
    locator_scheme: str = "chars:a-b"

    def public(self) -> dict[str, Any]:
        return tagged(
            {
                "artifact_id": self.artifact_id,
                "source_url": self.source_url,
                "local_path": self.local_path,
                "version": self.version,
                "media_type": self.media_type,
                "sha256": self.sha256,
                "fetched_at": self.fetched_at,
                "license": self.license,
                "locator_scheme": self.locator_scheme,
            }
        )


def save_artifact(
    out_dir: Path,
    name: str,
    body: bytes,
    *,
    artifact_id: str,
    source_url: str,
    version: str,
    media_type: str,
    license: str,
) -> tuple[Path, RawArtifact]:
    out_dir.mkdir(parents=True, exist_ok=True)
    path = out_dir / name
    path.write_bytes(body)
    artifact = RawArtifact(
        artifact_id=artifact_id,
        source_url=source_url,
        local_path=str(path),
        version=version,
        media_type=media_type,
        sha256=sha256_hex(body),
        fetched_at=utc_now(),
        license=license,
    )
    return path, artifact


def derived_text_artifact(parent: RawArtifact, text: str, text_path: Path) -> RawArtifact:
    """The derived text artifact whose bytes the spans actually slice.

    Units locate into the *derived text file*, not the raw PDF/XML, so the
    text file carries its own sha256 while the raw artifact keeps its own
    (both are preserved; ``fetched_at`` is metadata, never identity).
    """
    return RawArtifact(
        artifact_id=f"{parent.artifact_id}:text",
        source_url=parent.source_url,
        local_path=str(text_path),
        version=parent.version,
        media_type="text/plain",
        sha256=sha256_hex(text),
        fetched_at=utc_now(),
        license=parent.license,
        locator_scheme=parent.locator_scheme,
    )


# ---------------------------------------------------------------------------
# Shared adapter plumbing: out_dir, disk cache, budget, politeness

class TrackAdapterBase:
    """Common plumbing for the three track adapters.

    Owns the preserved-artifact directory, an optional disk cache (fresh
    artifacts are reused without a network call -- politeness-preserving and
    recorded honestly as cache hits), the hard call budget and the per-source
    politeness delay.  Subclasses implement the
    :class:`swe.usdi.adapter.SourceAdapter` protocol.
    """

    source_id: str = "?"

    def __init__(
        self,
        *,
        out_dir: str | Path = "out",
        budget_max_calls: int = 6,
        delay_s: float = 2.0,
        cache: bool = True,
        cache_ttl_s: float = 86400.0,
        transport: Any = None,
        offline: bool = False,
    ) -> None:
        self._out_dir = Path(out_dir)
        self._budget = Budget(max_calls=budget_max_calls, source=self.source_id)
        self._delay_s = delay_s
        self._cache_enabled = cache
        self._cache_ttl_s = cache_ttl_s
        self._transport = transport
        self._offline = offline

    @property
    def out_dir(self) -> Path:
        return self._out_dir

    @property
    def network_calls(self) -> int:
        """Network attempts consumed (including polite retries)."""
        return self._budget.used

    def _fetch_bytes(
        self,
        name: str,
        url: str,
        *,
        stage: str,
        headers: dict[str, str] | None = None,
        timeout_s: float = 60.0,
    ) -> tuple[bytes, dict[str, Any]]:
        """Return (body, record); a fresh cached artifact skips the network.

        The record says ``cache=true`` on a hit so metrics stay honest; a
        miss fetches politely and preserves the bytes under ``out_dir/name``.
        Offline mode reuses preserved bytes even when the TTL has expired.
        """
        path = self._out_dir / name
        if self._cache_enabled and path.is_file():
            fresh = time.time() - path.stat().st_mtime <= self._cache_ttl_s
            if fresh or self._offline:
                return path.read_bytes(), {"cache": True, "path": str(path), "url": url}
        if self._transport is not None:
            body, record = self._transport.get(
                url, stage=stage, headers=headers, timeout_s=timeout_s
            )
            body = bytes(body)
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(body)
            return body, dict(record)
        if self._offline:
            raise SourceBlockedError(
                _blocker(
                    "offline_cache_miss",
                    stage,
                    url=url,
                    detail="offline/cache-only: no preserved bytes and no injected transport",
                    attempts=(BlockAttempt(1),),
                )
            )
        resp = fetch_polite(
            url,
            budget=self._budget,
            stage=stage,
            delay_s=self._delay_s,
            timeout_s=timeout_s,
            headers=headers,
        )
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(resp.body)
        return resp.body, {"cache": False, "http": resp.public()}
