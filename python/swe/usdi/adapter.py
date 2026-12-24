"""SourceAdapter protocol: the seam the four track adapters implement.

A source adapter lives in the host/track layer and implements four methods
plus an id: :meth:`SourceAdapter.capabilities` advertises what the adapter
can actually do, :meth:`SourceAdapter.discover` finds source artifacts,
:meth:`SourceAdapter.fetch` retrieves preserved bytes, and
:meth:`SourceAdapter.normalize` produces source-neutral spans and time ranges
over the decoded document.  The engine side defines only the protocol and the
transport records here; the network code is owned by the tracks and never
imported by :mod:`swe.usdi`.

Blockers are typed and fail closed: when a source refuses an operation, the
adapter raises :class:`SourceBlockedError` carrying a
:class:`~swe.usdi.source_contract.SourceBlocker` (code, stage, optional
numeric http status, observed attempts, ``fabricated=false``).  There is no
retry loop here and no silent bypass; the caller records the blocker and
stops.  A missing capability raises the generic engine
:class:`swe.graph_boundary.UnsupportedCapabilityError`.
"""

from __future__ import annotations

import hashlib
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import Any, Protocol, runtime_checkable

from swe.graph_boundary import UnsupportedCapabilityError
from swe.usdi.source_contract import SourceBlocker, SourceContract
from swe.usdi.source_subscription import VersionSignal
from swe.usdi.span_projection import SpanRef, TimeRange, TimedSpan

#: The adapter phases the harness drives; a phase the source does not support
#: is declared explicitly unsupported, never silently skipped.
ADAPTER_PHASES = ("discovery", "fetch", "normalize")

_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")


def _freeze(value: Any) -> Any:
    if isinstance(value, Mapping):
        return MappingProxyType({key: _freeze(item) for key, item in value.items()})
    if isinstance(value, (list, tuple)):
        return tuple(_freeze(item) for item in value)
    return value


@dataclass(frozen=True, slots=True)
class SourceArtifactRef:
    """A discovered source artifact before any bytes are fetched."""

    artifact_id: str
    source_url: str | None = None
    media_type: str | None = None
    signals: tuple[VersionSignal, ...] = ()
    metadata: Mapping[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not isinstance(self.artifact_id, str) or not self.artifact_id.strip():
            raise SourceAdapterError("artifact_id must be a non-empty string")
        object.__setattr__(self, "signals", tuple(self.signals))
        object.__setattr__(self, "metadata", _freeze(self.metadata))


@dataclass(frozen=True, slots=True)
class DiscoveryResult:
    """What discovery found, including explicit unsupported explanations.

    ``metadata`` is a source-owned bag (page tokens, hit counts). The engine
    never interprets it. ``truncated`` is true when more artifacts exist than
    this page returned.
    """

    artifacts: tuple[SourceArtifactRef, ...] = ()
    unsupported: tuple[str, ...] = ()
    truncated: bool = False
    metadata: Mapping[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        object.__setattr__(self, "artifacts", tuple(self.artifacts))
        object.__setattr__(self, "unsupported", tuple(self.unsupported))
        object.__setattr__(self, "metadata", _freeze(self.metadata))


@dataclass(frozen=True, slots=True)
class DiscoveryQuery:
    """Source-neutral discovery request.

    ``text`` is a free-text search string the source interprets (the host
    need-search surface; calling ``discover()`` with no query is not a
    search).  ``artifact_id`` resolves an already-known artifact.  ``limit``
    caps how many artifacts discovery may return.  ``fields`` is an open bag
    of source-owned lookup keys; the engine never interprets them.
    """

    text: str | None = None
    artifact_id: str | None = None
    limit: int | None = None
    fields: Mapping[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if self.limit is not None and (
            isinstance(self.limit, bool) or not isinstance(self.limit, int) or self.limit < 1
        ):
            raise SourceAdapterError("limit must be a positive integer")
        object.__setattr__(self, "fields", _freeze(self.fields))


def content_addressed_id(data: bytes | str) -> str:
    """Host document version: ``sha256:<digest>`` of the bound entity.

    Distinct from a source's own version label (for example a single
    published record).  Bind the exact bytes that locators index.
    """

    if isinstance(data, str):
        data = data.encode("utf-8")
    return "sha256:" + hashlib.sha256(data).hexdigest()


@dataclass(frozen=True, slots=True)
class FetchedArtifact:
    """Preserved raw bytes plus the version signals observed at fetch time."""

    artifact_id: str
    content: bytes
    media_type: str | None = None
    retrieved_at: str | None = None
    signals: tuple[VersionSignal, ...] = ()

    def __post_init__(self) -> None:
        if not isinstance(self.artifact_id, str) or not self.artifact_id.strip():
            raise SourceAdapterError("artifact_id must be a non-empty string")
        if not isinstance(self.content, bytes):
            raise SourceAdapterError("content must be bytes")
        object.__setattr__(self, "signals", tuple(self.signals))

    @property
    def content_sha256(self) -> str:
        return hashlib.sha256(self.content).hexdigest()


@dataclass(frozen=True, slots=True)
class NormalizedDocument:
    """Source-neutral normalization output: text plus spans and time ranges.

    ``spans`` index into ``document`` by character offset; each span carries
    its exact quote and hash so the harness can re-slice and verify (§5).
    ``content_sha256`` is the hash of the preserved *raw* bytes (rule 1).
    Locators slice ``document`` (derived text); hosts that persist quotes
    must bind ``document`` (see :attr:`document_sha256`), not mix the two
    hashes.  Host document versions use :func:`content_addressed_id`.
    """

    artifact_id: str
    document: str
    content_sha256: str | None = None
    spans: tuple[TimedSpan, ...] = ()
    unsupported: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        if not isinstance(self.artifact_id, str) or not self.artifact_id.strip():
            raise SourceAdapterError("artifact_id must be a non-empty string")
        if not isinstance(self.document, str):
            raise SourceAdapterError("document must be a string")
        if self.content_sha256 is not None and not _SHA256_RE.fullmatch(self.content_sha256):
            raise SourceAdapterError("content_sha256 must be 64 lowercase hex characters")
        object.__setattr__(self, "spans", tuple(self.spans))
        object.__setattr__(self, "unsupported", tuple(self.unsupported))

    @property
    def document_sha256(self) -> str:
        """SHA-256 of the derived ``document`` string (UTF-8), not the raw bytes."""

        return hashlib.sha256(self.document.encode("utf-8")).hexdigest()

    def span_refs(self) -> tuple[SpanRef, ...]:
        return tuple(item.span for item in self.spans)

    def time_ranges(self) -> Mapping[str, TimeRange]:
        """Time ranges keyed by span locator (spans without one are absent)."""

        return MappingProxyType(
            {
                item.span.locator: item.time_range
                for item in self.spans
                if item.time_range is not None
            }
        )


class SourceAdapterError(Exception):
    """Base error for adapter transport records."""


class SourceBlockedError(Exception):
    """A source refused an operation; the typed blocker is the payload.

    The adapter records the observed condition and stops; callers must never
    retry around the blocker on their own.
    """

    def __init__(self, blocker: SourceBlocker) -> None:
        super().__init__(
            f"source blocked at stage {blocker.stage!r}: {blocker.code}"
            + (f" (http {blocker.http_status})" if blocker.http_status is not None else "")
        )
        self.blocker = blocker


TRANSPORT_MISS_CODE = "usdi.adapter.blocker/v1/transport_miss"


@runtime_checkable
class ByteTransport(Protocol):
    """Host-injected GET. The engine never opens a network socket."""

    def get(
        self,
        url: str,
        *,
        stage: str,
        headers: Mapping[str, str] | None = None,
        timeout_s: float = 60.0,
    ) -> tuple[bytes, Mapping[str, Any]]: ...


class MappingByteTransport:
    """Deterministic URL→bytes transport for offline hosts and tests.

    Keys match as an exact URL or as a substring.  A miss is a typed
    blocker, never a network fallback.
    """

    def __init__(self, responses: Mapping[str, bytes]) -> None:
        self._responses = dict(responses)
        self._calls: list[str] = []

    @property
    def calls(self) -> tuple[str, ...]:
        return tuple(self._calls)

    def get(
        self,
        url: str,
        *,
        stage: str,
        headers: Mapping[str, str] | None = None,
        timeout_s: float = 60.0,
    ) -> tuple[bytes, Mapping[str, Any]]:
        self._calls.append(url)
        body = self._responses.get(url)
        if body is None:
            for key, value in self._responses.items():
                if key and key in url:
                    body = value
                    break
        if body is None:
            raise SourceBlockedError(
                SourceBlocker(
                    code=TRANSPORT_MISS_CODE,
                    stage=stage,
                    message=f"no injected response for {url}",
                )
            )
        return bytes(body), MappingProxyType(
            {"cache": False, "transport": "injected", "url": url}
        )


@runtime_checkable
class SourceAdapter(Protocol):
    """The seam the four track adapters implement.

    Implementations live in the track layer; the engine only defines the
    protocol.  ``fetch`` and ``normalize`` are async because tracks do
    network I/O there; ``capabilities`` is synchronous metadata.
    ``discover`` may take a source-neutral :class:`DiscoveryQuery` so a
    host can drive free-text search without a second HTTP client.
    """

    @property
    def source_id(self) -> str: ...

    def capabilities(self) -> frozenset[str]: ...

    async def discover(self, query: DiscoveryQuery | None = None) -> DiscoveryResult: ...

    async def fetch(self, artifact_id: str) -> FetchedArtifact:
        """Retrieve preserved bytes; raise :class:`SourceBlockedError` on a blocker."""
        ...

    async def normalize(self, fetched: FetchedArtifact) -> NormalizedDocument: ...


def require_capability(adapter: SourceAdapter, capability: str) -> None:
    """Fail closed when the adapter does not advertise ``capability``."""

    if capability not in adapter.capabilities():
        raise UnsupportedCapabilityError(capability, adapter=adapter.source_id)


def supported_phases(contract: SourceContract) -> frozenset[str]:
    """The adapter phases a contract declares supported (subset of the model)."""

    return frozenset(
        phase.name
        for phase in contract.phases
        if phase.status == "supported" and phase.name in ADAPTER_PHASES
    )
