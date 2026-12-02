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
    """What discovery found, including explicit unsupported explanations."""

    artifacts: tuple[SourceArtifactRef, ...] = ()
    unsupported: tuple[str, ...] = ()
    truncated: bool = False

    def __post_init__(self) -> None:
        object.__setattr__(self, "artifacts", tuple(self.artifacts))
        object.__setattr__(self, "unsupported", tuple(self.unsupported))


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
    ``content_sha256`` is the hash of the preserved raw bytes (rule 1).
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


@runtime_checkable
class SourceAdapter(Protocol):
    """The seam the four track adapters implement.

    Implementations live in the track layer; the engine only defines the
    protocol.  ``fetch`` and ``normalize`` are async because tracks do
    network I/O there; ``capabilities`` is synchronous metadata.
    """

    @property
    def source_id(self) -> str: ...

    def capabilities(self) -> frozenset[str]: ...

    async def discover(self) -> DiscoveryResult: ...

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
