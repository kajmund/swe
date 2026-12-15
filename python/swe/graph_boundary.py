"""Generic graph boundary for research working graphs.

This module is a *boundary*, not a storage decision.  It defines arbitrary
nodes/edges with property records, declarative patterns, bounded deterministic
traversal and an opaque cursor, a capability descriptor, and an adapter
protocol.  The in-memory adapter is a reference implementation for tests and a
future GUI.  Overgraph/Traverse clients, persistence, and provenance databases
belong outside this module.

Properties are JSON-like values.  No Fact-only schema is required: a node has
arbitrary labels (``kinds``) and an arbitrary property mapping, and an edge has
a source, target, ``kind``, and arbitrary properties.  The optional
``FactEdge``/``FactSearch`` section is a projection over that generic graph and
is not part of the required adapter contract.

Capabilities fail closed.  A method whose capability is absent raises
:class:`UnsupportedCapabilityError`; the reference adapter never silently
degrades to a full scan, an unbounded result, or an in-process fallback.

Pattern semantics are deliberately uniform: a :class:`NodePattern` is an
*inclusion* filter, not a traversal gate.  Explicit anchors (``traverse``
start ids, ``paths`` source/target, ``subgraph`` seeds) are always traversed
even when they do not match.  ``traverse`` returns paths whose terminal node
matches; ``paths`` returns source..target paths whose internal nodes match
(anchors are exempt); ``subgraph`` includes discovered nodes that match and
returns every induced edge over that complete included set.  Traversal may
therefore pass through non-matching nodes to reach matching ones.
"""

from __future__ import annotations

import asyncio
import base64
import binascii
import hashlib
import json
import re
import secrets
from contextlib import asynccontextmanager
from collections import deque
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import Any, Generic, Literal, Protocol, TypeVar, runtime_checkable

MAX_LIMIT = 1_000
MAX_DEPTH = 32
MAX_DISCOVERED = 10_000
CURSOR_VERSION = 1
_CURSOR_MAX_LENGTH = 4_096
_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_CAPABILITY_FIELDS = (
    "query",
    "traverse",
    "paths",
    "subgraph",
    "mutate",
    "exclusive_mutation",
    "snapshot",
    "pagination",
    "provenance",
    "restore",
)
_FILTER_OPS = frozenset(
    {"eq", "ne", "in", "nin", "contains", "exists", "prefix", "suffix", "gt", "gte", "lt", "lte"}
)

T = TypeVar("T")


class GraphBoundaryError(Exception):
    """Base error for graph-boundary contracts."""


class UnsupportedCapabilityError(GraphBoundaryError):
    """The adapter does not provide a capability the caller requires."""

    def __init__(self, capability: str, *, adapter: str) -> None:
        super().__init__(f"adapter {adapter!r} does not support {capability!r}")
        self.capability = capability
        self.adapter = adapter


class GraphLimitError(GraphBoundaryError):
    """A caller-supplied bound is invalid or exceeds the contract maximum."""

    def __init__(self, field_name: str, value: object, maximum: int) -> None:
        super().__init__(f"{field_name}={value!r} is outside 1..{maximum}")
        self.field_name = field_name
        self.value = value
        self.maximum = maximum


class GraphCursorError(GraphBoundaryError):
    """A pagination cursor is malformed, stale, or for a different query."""


class GraphMutationConflictError(GraphBoundaryError):
    """The destination graph has a concurrent or lost exclusive mutation owner."""


class GraphNotFoundError(GraphBoundaryError):
    """A mutation refers to a node or edge that does not exist."""


class GraphProvenanceError(GraphBoundaryError):
    """A provenance envelope is malformed or required provenance is missing."""


@dataclass(frozen=True, slots=True)
class GraphCapabilities:
    """What an adapter can actually do.

    ``pagination`` is separate from ``query``/``traverse`` because an adapter
    may return one bounded page without offering a stable continuation.  A
    caller that supplies a cursor or exceeds a page still needs ``pagination``.
    """

    query: bool = False
    traverse: bool = False
    paths: bool = False
    subgraph: bool = False
    mutate: bool = False
    snapshot: bool = False
    pagination: bool = False
    provenance: bool = False
    restore: bool = False
    exclusive_mutation: bool = False

    def supports(self, capability: str) -> bool:
        if capability not in _CAPABILITY_FIELDS:
            raise GraphBoundaryError(f"unknown capability {capability!r}")
        return bool(getattr(self, capability))

    @classmethod
    def full(cls) -> GraphCapabilities:
        """Every capability in this contract."""

        return cls(**{name: True for name in _CAPABILITY_FIELDS})

    @classmethod
    def read_only(cls) -> GraphCapabilities:
        """Query and traversal without mutation or snapshots."""

        return cls(query=True, traverse=True, paths=True, subgraph=True, pagination=True)


def require_capability(adapter: GraphAdapter, capability: str) -> None:
    """Fail closed when ``adapter`` lacks ``capability``."""

    if not adapter.capabilities.supports(capability):
        raise UnsupportedCapabilityError(capability, adapter=adapter.name)


def _require_text(value: object, field_name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise GraphBoundaryError(f"{field_name} must be a non-empty string")
    return value


def _freeze_value(value: Any) -> Any:
    """Deep-freeze a JSON-like value so records cannot be changed in place."""

    if isinstance(value, Mapping):
        return MappingProxyType({key: _freeze_value(item) for key, item in value.items()})
    if isinstance(value, (list, tuple)):
        return tuple(_freeze_value(item) for item in value)
    if isinstance(value, (set, frozenset)):
        return frozenset(_freeze_value(item) for item in value)
    return value


def _freeze_mapping(value: Mapping[str, Any], field_name: str = "properties") -> Mapping[str, Any]:
    if not isinstance(value, Mapping):
        raise GraphBoundaryError(f"{field_name} must be a mapping")
    return MappingProxyType({key: _freeze_value(item) for key, item in value.items()})


def _normalize_names(value: Iterable[str], field_name: str) -> tuple[str, ...]:
    if isinstance(value, str):
        raise GraphBoundaryError(f"{field_name} must be an iterable of strings, not a string")
    names = sorted({_require_text(item, field_name) for item in value})
    return tuple(names)


@dataclass(frozen=True, slots=True)
class NodeRecord:
    """An arbitrary node: stable id, optional labels, arbitrary properties."""

    node_id: str
    kinds: tuple[str, ...] = ()
    properties: Mapping[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        object.__setattr__(self, "node_id", _require_text(self.node_id, "node_id"))
        object.__setattr__(self, "kinds", _normalize_names(self.kinds, "kinds"))
        object.__setattr__(self, "properties", _freeze_mapping(self.properties))


@dataclass(frozen=True, slots=True)
class EdgeRecord:
    """An arbitrary directed edge between two nodes."""

    edge_id: str
    source_id: str
    target_id: str
    kind: str
    properties: Mapping[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        object.__setattr__(self, "edge_id", _require_text(self.edge_id, "edge_id"))
        object.__setattr__(self, "source_id", _require_text(self.source_id, "source_id"))
        object.__setattr__(self, "target_id", _require_text(self.target_id, "target_id"))
        object.__setattr__(self, "kind", _require_text(self.kind, "kind"))
        object.__setattr__(self, "properties", _freeze_mapping(self.properties))


@dataclass(frozen=True, slots=True)
class PropertyFilter:
    """Declarative property predicate; no callables enter the boundary."""

    key: str
    op: str = "eq"
    value: Any = None

    def __post_init__(self) -> None:
        _require_text(self.key, "key")
        if not isinstance(self.op, str) or self.op not in _FILTER_OPS:
            raise GraphBoundaryError(f"unsupported property filter op {self.op!r}")

    def matches(self, properties: Mapping[str, Any]) -> bool:
        present = self.key in properties
        if self.op == "exists":
            return present == bool(self.value)
        if not present:
            return False
        actual = properties[self.key]
        if self.op == "eq":
            return actual == self.value
        if self.op == "ne":
            return actual != self.value
        if self.op == "in":
            try:
                return actual in self.value
            except TypeError:
                return False
        if self.op == "nin":
            try:
                return actual not in self.value
            except TypeError:
                return False
        if self.op == "contains":
            try:
                return self.value in actual
            except TypeError:
                return False
        if self.op == "prefix":
            return isinstance(actual, str) and isinstance(self.value, str) and actual.startswith(self.value)
        if self.op == "suffix":
            return isinstance(actual, str) and isinstance(self.value, str) and actual.endswith(self.value)
        try:
            if self.op == "gt":
                return actual > self.value
            if self.op == "gte":
                return actual >= self.value
            if self.op == "lt":
                return actual < self.value
            return actual <= self.value
        except TypeError:
            return False


@dataclass(frozen=True, slots=True)
class NodePattern:
    """Declarative node selector, always an inclusion filter.

    It never gates traversal: explicit ``traverse`` starts, ``paths``
    source/target anchors, and ``subgraph`` seeds are traversed even when they
    do not match.  ``traverse`` returns paths whose terminal node matches,
    ``paths`` requires matching *internal* nodes only, and ``subgraph``
    includes matching discovered nodes.

    ``ids`` restricts matches to those node ids (empty means any id).  It is a
    point-lookup filter for ``query_nodes`` and filters results elsewhere the
    same way as ``kinds``; an adapter that queries a backend must apply it.
    """

    kinds: frozenset[str] = frozenset()
    properties: tuple[PropertyFilter, ...] = ()
    ids: frozenset[str] = frozenset()

    def __post_init__(self) -> None:
        object.__setattr__(self, "kinds", frozenset(_normalize_names(self.kinds, "kinds")))
        object.__setattr__(self, "properties", tuple(self.properties))
        object.__setattr__(self, "ids", frozenset(_normalize_names(self.ids, "ids")))

    def matches(self, node: NodeRecord) -> bool:
        if self.ids and node.node_id not in self.ids:
            return False
        if self.kinds and not self.kinds.intersection(node.kinds):
            return False
        return all(item.matches(node.properties) for item in self.properties)


@dataclass(frozen=True, slots=True)
class EdgePattern:
    """Declarative edge selector, including optional endpoint constraints."""

    kinds: frozenset[str] = frozenset()
    source_id: str | None = None
    target_id: str | None = None
    properties: tuple[PropertyFilter, ...] = ()

    def __post_init__(self) -> None:
        object.__setattr__(self, "kinds", frozenset(_normalize_names(self.kinds, "kinds")))
        object.__setattr__(self, "properties", tuple(self.properties))
        if self.source_id is not None:
            _require_text(self.source_id, "source_id")
        if self.target_id is not None:
            _require_text(self.target_id, "target_id")

    def matches(self, edge: EdgeRecord) -> bool:
        if self.kinds and edge.kind not in self.kinds:
            return False
        if self.source_id is not None and edge.source_id != self.source_id:
            return False
        if self.target_id is not None and edge.target_id != self.target_id:
            return False
        return all(item.matches(edge.properties) for item in self.properties)


@dataclass(frozen=True, slots=True)
class Page(Generic[T]):
    """One deterministic page; ``next_cursor`` is opaque to callers."""

    items: tuple[T, ...]
    next_cursor: str | None = None


@dataclass(frozen=True, slots=True)
class GraphPath:
    """A simple node/edge path; ``edges[i]`` joins ``nodes[i]`` to ``nodes[i+1]``."""

    nodes: tuple[NodeRecord, ...]
    edges: tuple[EdgeRecord, ...]

    def __post_init__(self) -> None:
        if not self.nodes:
            raise GraphBoundaryError("a path requires at least one node")
        if len(self.edges) != len(self.nodes) - 1:
            raise GraphBoundaryError("a path requires exactly len(nodes) - 1 edges")

    @property
    def node_ids(self) -> tuple[str, ...]:
        return tuple(node.node_id for node in self.nodes)


@dataclass(frozen=True, slots=True)
class Subgraph:
    """A bounded subgraph page plus the cursor for its next node page.

    ``nodes`` is one page, but ``edges`` is not paginated: every page carries
    every edge induced by the complete selected node set (the discovered nodes
    that match ``NodePattern``).  Callers reconstruct the subgraph by unioning
    node pages and de-duplicating edges by ``edge_id``; a cross-page edge is
    therefore never silently lost.
    """

    graph_id: str
    nodes: tuple[NodeRecord, ...]
    edges: tuple[EdgeRecord, ...]
    next_cursor: str | None = None


@dataclass(frozen=True, slots=True)
class GraphSession:
    """Result of opening a graph."""

    graph_id: str
    version: int
    capabilities: GraphCapabilities


@dataclass(frozen=True, slots=True)
class GraphSnapshot:
    """Immutable point-in-time copy returned by a snapshot-capable adapter."""

    graph_id: str
    version: int
    nodes: tuple[NodeRecord, ...]
    edges: tuple[EdgeRecord, ...]

    @property
    def fingerprint(self) -> str:
        payload = {
            "graph_id": self.graph_id,
            "version": self.version,
            "nodes": [_node_dict(node) for node in self.nodes],
            "edges": [_edge_dict(edge) for edge in self.edges],
        }
        return hashlib.sha256(_canonical_json(payload)).hexdigest()


@dataclass(frozen=True, slots=True)
class GraphMutation:
    """One declarative mutation.  Node deletion cascades incident edges."""

    op: Literal["upsert_node", "delete_node", "upsert_edge", "delete_edge"]
    node: NodeRecord | None = None
    edge: EdgeRecord | None = None
    record_id: str | None = None

    def __post_init__(self) -> None:
        if self.op == "upsert_node":
            if self.node is None or self.edge is not None or self.record_id is not None:
                raise GraphBoundaryError("upsert_node requires exactly one node record")
        elif self.op == "upsert_edge":
            if self.edge is None or self.node is not None or self.record_id is not None:
                raise GraphBoundaryError("upsert_edge requires exactly one edge record")
        elif self.op in {"delete_node", "delete_edge"}:
            if self.record_id is None or self.node is not None or self.edge is not None:
                raise GraphBoundaryError(f"{self.op} requires exactly one record id")
            _require_text(self.record_id, "record_id")
        else:
            raise GraphBoundaryError(f"unsupported mutation op {self.op!r}")

    @classmethod
    def upsert_node(cls, node: NodeRecord) -> GraphMutation:
        return cls(op="upsert_node", node=node)

    @classmethod
    def delete_node(cls, node_id: str) -> GraphMutation:
        return cls(op="delete_node", record_id=node_id)

    @classmethod
    def upsert_edge(cls, edge: EdgeRecord) -> GraphMutation:
        return cls(op="upsert_edge", edge=edge)

    @classmethod
    def delete_edge(cls, edge_id: str) -> GraphMutation:
        return cls(op="delete_edge", record_id=edge_id)


@dataclass(frozen=True, slots=True)
class MutationResult:
    applied: int
    version: int


@dataclass(frozen=True, slots=True)
class ProvenanceEnvelope:
    """Exact source reference; validation only, no database is involved."""

    source_uri: str
    locator: str
    content_sha256: str | None = None
    media_type: str | None = None
    observed_at: str | None = None
    properties: Mapping[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        object.__setattr__(self, "properties", _freeze_mapping(self.properties))

    def validate(self) -> None:
        if not isinstance(self.source_uri, str) or not self.source_uri.strip():
            raise GraphProvenanceError("source_uri must be a non-empty string")
        if not isinstance(self.locator, str) or not self.locator.strip():
            raise GraphProvenanceError("locator must be a non-empty string")
        if self.content_sha256 is not None and not _SHA256_RE.fullmatch(self.content_sha256):
            raise GraphProvenanceError("content_sha256 must be 64 lowercase hex characters")
        if self.media_type is not None and not isinstance(self.media_type, str):
            raise GraphProvenanceError("media_type must be a string when present")
        if self.observed_at is not None and not isinstance(self.observed_at, str):
            raise GraphProvenanceError("observed_at must be a string when present")


class ProvenanceValidator(Protocol):
    """Host hook for stricter provenance policy; no storage is assumed."""

    def validate(self, envelope: ProvenanceEnvelope) -> None: ...


@dataclass(frozen=True, slots=True)
class ExecutionEvent:
    """A boundary event suitable for a future GUI event stream."""

    sequence: int
    kind: Literal["open", "query", "mutation", "snapshot"]
    operation: str
    graph_id: str | None
    ok: bool
    error: str | None = None
    metadata: Mapping[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        object.__setattr__(self, "metadata", _freeze_mapping(self.metadata, "metadata"))


class ExecutionEventSink(Protocol):
    """Receives one event per boundary operation."""

    def emit(self, event: ExecutionEvent) -> None: ...


class MemoryExecutionEventSink:
    """Reference sink for tests and GUI scaffolding."""

    def __init__(self) -> None:
        self.events: list[ExecutionEvent] = []

    def emit(self, event: ExecutionEvent) -> None:
        self.events.append(event)


@runtime_checkable
class GraphAdapter(Protocol):
    """Capability-aware backend contract.

    Implementations must enforce their own capabilities as well; the
    :class:`GraphBoundary` gate is defence in depth, not a substitute.
    """

    @property
    def name(self) -> str: ...

    @property
    def capabilities(self) -> GraphCapabilities: ...

    async def open(self, graph_id: str) -> GraphSession: ...

    async def query_nodes(
        self, pattern: NodePattern, *, limit: int = 100, cursor: str | None = None
    ) -> Page[NodeRecord]: ...

    async def query_edges(
        self, pattern: EdgePattern, *, limit: int = 100, cursor: str | None = None
    ) -> Page[EdgeRecord]: ...

    async def traverse(
        self,
        start_ids: Sequence[str],
        edge_pattern: EdgePattern,
        node_pattern: NodePattern,
        *,
        max_depth: int = 1,
        limit: int = 100,
        cursor: str | None = None,
    ) -> Page[GraphPath]: ...

    async def paths(
        self,
        source_id: str,
        target_id: str,
        edge_pattern: EdgePattern,
        node_pattern: NodePattern,
        *,
        max_depth: int = MAX_DEPTH,
        limit: int = 100,
        cursor: str | None = None,
    ) -> Page[GraphPath]: ...

    async def subgraph(
        self,
        seed_ids: Sequence[str],
        edge_pattern: EdgePattern,
        node_pattern: NodePattern,
        *,
        max_depth: int = 1,
        limit: int = 100,
        cursor: str | None = None,
    ) -> Subgraph: ...

    async def mutate(
        self, mutations: Sequence[GraphMutation], *, provenance: ProvenanceEnvelope | None = None
    ) -> MutationResult: ...

    async def snapshot(self) -> GraphSnapshot: ...


class GraphBoundary:
    """Capability gate and event-emitting facade over a :class:`GraphAdapter`.

    The boundary is deliberately state-light: it remembers the current session
    only so events can carry a graph id.  It performs no persistence and no
    backend selection.
    """

    def __init__(
        self,
        adapter: GraphAdapter,
        *,
        events: ExecutionEventSink | None = None,
        provenance_validator: ProvenanceValidator | None = None,
        require_provenance: bool = False,
        max_limit: int = MAX_LIMIT,
        max_depth: int = MAX_DEPTH,
    ) -> None:
        self._adapter = adapter
        self._events = events
        self._provenance_validator = provenance_validator
        self._require_provenance = require_provenance
        self._max_limit = _bound_limit(max_limit, "max_limit", MAX_LIMIT)
        self._max_depth = _bound_limit(max_depth, "max_depth", MAX_DEPTH)
        self._session: GraphSession | None = None
        self._sequence = 0

    @property
    def adapter(self) -> GraphAdapter:
        return self._adapter

    @property
    def capabilities(self) -> GraphCapabilities:
        return self._adapter.capabilities

    @property
    def graph_id(self) -> str | None:
        return self._session.graph_id if self._session else None

    @property
    def state_session_required(self) -> bool:
        """True when the adapter opts into the verifiable state-session contract."""

        return bool(getattr(self._adapter, "state_session_required", False))

    async def bootstrap_state_session(
        self, state_key: str, *, session_id: str | None = None
    ) -> StateSession:
        """Controlled host bootstrap for the open graph's backend session marker."""

        bootstrap = getattr(self._adapter, "bootstrap_state_session", None)
        if not callable(bootstrap):
            raise StateSessionError(
                "adapter has no state-session bootstrap capability",
                reason="state_session_capability_missing",
            )
        graph_id = self.graph_id
        if graph_id is None:
            raise StateSessionError(
                "state-session bootstrap requires an open graph",
                reason="state_session_graph_closed",
            )
        return await bootstrap(graph_id, state_key, session_id=session_id)

    async def resolve_state_session(self, state_key: str) -> StateSession:
        """Resolve the current backend session marker read-only; fail closed."""

        resolve = getattr(self._adapter, "resolve_state_session", None)
        if not callable(resolve):
            raise StateSessionError(
                "adapter has no state-session resolution capability",
                reason="state_session_capability_missing",
            )
        graph_id = self.graph_id
        if graph_id is None:
            raise StateSessionError(
                "state-session resolution requires an open graph",
                reason="state_session_graph_closed",
            )
        return await resolve(graph_id, state_key)

    async def acquire_mutation_lease(self) -> str:
        """Acquire the adapter's exclusive destination-mutation lease."""

        require_capability(self._adapter, "exclusive_mutation")
        acquire = getattr(self._adapter, "acquire_mutation_lease", None)
        if not callable(acquire):
            raise UnsupportedCapabilityError(
                "exclusive_mutation", adapter=self._adapter.name
            )
        return await acquire()

    async def release_mutation_lease(self, token: str) -> None:
        require_capability(self._adapter, "exclusive_mutation")
        release = getattr(self._adapter, "release_mutation_lease", None)
        if not callable(release):
            raise UnsupportedCapabilityError(
                "exclusive_mutation", adapter=self._adapter.name
            )
        await release(token)

    async def verify_mutation_lease(self, token: str) -> None:
        require_capability(self._adapter, "exclusive_mutation")
        verify = getattr(self._adapter, "verify_mutation_lease", None)
        if not callable(verify):
            raise UnsupportedCapabilityError(
                "exclusive_mutation", adapter=self._adapter.name
            )
        await verify(token)

    @asynccontextmanager
    async def exclusive_mutation(self):
        """Hold the verified backend mutation lease across a multi-step effect."""

        token = await self.acquire_mutation_lease()
        try:
            yield token
        finally:
            await self.release_mutation_lease(token)

    async def open_graph(self, graph_id: str) -> GraphSession:
        try:
            session = await self._adapter.open(graph_id)
        except Exception as exc:
            self._emit("open", "open_graph", False, f"{type(exc).__name__}: {exc}")
            raise
        self._session = session
        self._emit("open", "open_graph", True, metadata={"version": session.version})
        return session

    async def query_nodes(
        self,
        pattern: NodePattern | None = None,
        *,
        limit: int = 100,
        cursor: str | None = None,
    ) -> Page[NodeRecord]:
        pattern = pattern or NodePattern()
        self._check_limit(limit)
        return await self._call(
            "query",
            "query_nodes",
            "query",
            lambda: self._adapter.query_nodes(pattern, limit=limit, cursor=cursor),
            metadata={"limit": limit, "cursor": cursor is not None},
            result_metadata=lambda page: {"returned": len(page.items), "has_more": page.next_cursor is not None},
        )

    async def query_edges(
        self,
        pattern: EdgePattern | None = None,
        *,
        limit: int = 100,
        cursor: str | None = None,
    ) -> Page[EdgeRecord]:
        pattern = pattern or EdgePattern()
        self._check_limit(limit)
        return await self._call(
            "query",
            "query_edges",
            "query",
            lambda: self._adapter.query_edges(pattern, limit=limit, cursor=cursor),
            metadata={"limit": limit, "cursor": cursor is not None},
            result_metadata=lambda page: {"returned": len(page.items), "has_more": page.next_cursor is not None},
        )

    async def traverse(
        self,
        start_ids: Sequence[str],
        edge_pattern: EdgePattern | None = None,
        node_pattern: NodePattern | None = None,
        *,
        max_depth: int = 1,
        limit: int = 100,
        cursor: str | None = None,
    ) -> Page[GraphPath]:
        self._check_depth(max_depth)
        self._check_limit(limit)
        return await self._call(
            "query",
            "traverse",
            "traverse",
            lambda: self._adapter.traverse(
                start_ids,
                edge_pattern or EdgePattern(),
                node_pattern or NodePattern(),
                max_depth=max_depth,
                limit=limit,
                cursor=cursor,
            ),
            metadata={"limit": limit, "max_depth": max_depth, "cursor": cursor is not None},
            result_metadata=lambda page: {"returned": len(page.items), "has_more": page.next_cursor is not None},
        )

    async def paths(
        self,
        source_id: str,
        target_id: str,
        edge_pattern: EdgePattern | None = None,
        node_pattern: NodePattern | None = None,
        *,
        max_depth: int = MAX_DEPTH,
        limit: int = 100,
        cursor: str | None = None,
    ) -> Page[GraphPath]:
        self._check_depth(max_depth)
        self._check_limit(limit)
        return await self._call(
            "query",
            "paths",
            "paths",
            lambda: self._adapter.paths(
                source_id,
                target_id,
                edge_pattern or EdgePattern(),
                node_pattern or NodePattern(),
                max_depth=max_depth,
                limit=limit,
                cursor=cursor,
            ),
            metadata={"limit": limit, "max_depth": max_depth, "cursor": cursor is not None},
            result_metadata=lambda page: {"returned": len(page.items), "has_more": page.next_cursor is not None},
        )

    async def subgraph(
        self,
        seed_ids: Sequence[str],
        edge_pattern: EdgePattern | None = None,
        node_pattern: NodePattern | None = None,
        *,
        max_depth: int = 1,
        limit: int = 100,
        cursor: str | None = None,
    ) -> Subgraph:
        self._check_depth(max_depth)
        self._check_limit(limit)
        return await self._call(
            "query",
            "subgraph",
            "subgraph",
            lambda: self._adapter.subgraph(
                seed_ids,
                edge_pattern or EdgePattern(),
                node_pattern or NodePattern(),
                max_depth=max_depth,
                limit=limit,
                cursor=cursor,
            ),
            metadata={"limit": limit, "max_depth": max_depth, "cursor": cursor is not None},
            result_metadata=lambda result: {
                "returned": len(result.nodes),
                "edges": len(result.edges),
                "has_more": result.next_cursor is not None,
            },
        )

    async def mutate(
        self,
        *mutations: GraphMutation,
        provenance: ProvenanceEnvelope | None = None,
    ) -> MutationResult:
        def call() -> Any:
            # Supplying an envelope always exercises the provenance capability,
            # even when provenance is not mandatory for this boundary.
            if self._require_provenance or provenance is not None:
                require_capability(self._adapter, "provenance")
            if self._require_provenance and provenance is None:
                raise GraphProvenanceError("a provenance envelope is required for mutations")
            if provenance is not None:
                provenance.validate()
                if self._provenance_validator is not None:
                    self._provenance_validator.validate(provenance)
            return self._adapter.mutate(mutations, provenance=provenance)

        return await self._call(
            "mutation",
            "mutate",
            "mutate",
            call,
            metadata={"count": len(mutations), "provenance": provenance is not None},
            result_metadata=lambda result: {"applied": result.applied, "version": result.version},
        )

    async def snapshot(self) -> GraphSnapshot:
        return await self._call(
            "snapshot",
            "snapshot",
            "snapshot",
            self._adapter.snapshot,
            result_metadata=lambda result: {
                "nodes": len(result.nodes),
                "edges": len(result.edges),
                "version": result.version,
            },
        )

    async def restore(self, state: GraphSnapshot) -> GraphSnapshot:
        """Install ``state`` into the open graph.  Requires ``restore``.

        ``snapshot`` does not imply ``restore``.  The call fails closed before
        any write when the capability is absent.  There is no mutate fallback.
        """

        if not isinstance(state, GraphSnapshot):
            raise GraphBoundaryError("restore state must be a GraphSnapshot")

        def call() -> Any:
            restore = getattr(self._adapter, "restore", None)
            if not callable(restore):
                raise UnsupportedCapabilityError("restore", adapter=self._adapter.name)
            return restore(state)

        return await self._call(
            "mutation",
            "restore",
            "restore",
            call,
            metadata={"version": state.version, "nodes": len(state.nodes)},
            result_metadata=lambda result: {
                "nodes": len(result.nodes),
                "edges": len(result.edges),
                "version": result.version,
            },
        )

    def _check_limit(self, limit: int) -> None:
        _bound_limit(limit, "limit", self._max_limit)

    def _check_depth(self, depth: int) -> None:
        _bound_limit(depth, "max_depth", self._max_depth)

    async def _call(
        self,
        kind: Literal["open", "query", "mutation", "snapshot"],
        operation: str,
        capability: str,
        call: Callable[[], Any],
        *,
        metadata: Mapping[str, Any] | None = None,
        result_metadata: Callable[[Any], Mapping[str, Any]] | None = None,
    ) -> Any:
        payload = dict(metadata or {})
        try:
            require_capability(self._adapter, capability)
            result = await call()
        except Exception as exc:
            self._emit(kind, operation, False, f"{type(exc).__name__}: {exc}", payload)
            raise
        if result_metadata is not None:
            payload.update(result_metadata(result))
        self._emit(kind, operation, True, metadata=payload)
        return result

    def _emit(
        self,
        kind: Literal["open", "query", "mutation", "snapshot"],
        operation: str,
        ok: bool,
        error: str | None = None,
        metadata: Mapping[str, Any] | None = None,
    ) -> None:
        if self._events is None:
            return
        event = ExecutionEvent(
            sequence=self._sequence,
            kind=kind,
            operation=operation,
            graph_id=self.graph_id,
            ok=ok,
            error=error,
            metadata=dict(metadata or {}),
        )
        self._sequence += 1
        self._events.emit(event)


def _bound_limit(value: int, field_name: str, maximum: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise GraphLimitError(field_name, value, maximum)
    if value < 1 or value > maximum:
        raise GraphLimitError(field_name, value, maximum)
    return value


def _jsonable(value: Any) -> Any:
    if isinstance(value, Mapping):
        return {key: _jsonable(item) for key, item in value.items()}
    if isinstance(value, (tuple, list, set, frozenset)):
        return [_jsonable(item) for item in value]
    if isinstance(value, PropertyFilter):
        return {"key": value.key, "op": value.op, "value": _jsonable(value.value)}
    if isinstance(value, NodePattern):
        key = {"kinds": sorted(value.kinds), "properties": [_jsonable(item) for item in value.properties]}
        if value.ids:
            # Only present when used, so cursor signatures of id-free patterns are unchanged.
            key["ids"] = sorted(value.ids)
        return key
    if isinstance(value, EdgePattern):
        return {
            "kinds": sorted(value.kinds),
            "source_id": value.source_id,
            "target_id": value.target_id,
            "properties": [_jsonable(item) for item in value.properties],
        }
    if value is None or isinstance(value, (bool, int, float, str)):
        return value
    raise GraphBoundaryError(f"value of type {type(value).__name__} is not JSON-like")


def _canonical_json(value: Any) -> bytes:
    return json.dumps(_jsonable(value), sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode()


def _query_signature(operation: str, **parts: Any) -> str:
    return hashlib.sha256(_canonical_json({"operation": operation, **parts})).hexdigest()


def _encode_cursor(signature: str, after: Sequence[Any]) -> str:
    payload = {"v": CURSOR_VERSION, "q": signature, "a": _jsonable(list(after))}
    raw = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode()
    return base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=")


def _decode_cursor(cursor: str, signature: str) -> tuple[Any, ...]:
    if not isinstance(cursor, str) or not cursor or len(cursor) > _CURSOR_MAX_LENGTH:
        raise GraphCursorError("cursor is not a bounded opaque string")
    try:
        padded = cursor + "=" * (-len(cursor) % 4)
        raw = base64.b64decode(padded.encode("ascii"), altchars=b"-_", validate=True)
        payload = json.loads(raw)
    except (UnicodeEncodeError, binascii.Error, ValueError) as exc:
        raise GraphCursorError("cursor is malformed") from exc
    if not isinstance(payload, dict) or payload.get("v") != CURSOR_VERSION:
        raise GraphCursorError("cursor version is unsupported")
    if payload.get("q") != signature:
        raise GraphCursorError("cursor does not belong to this query")
    after = payload.get("a")
    if not isinstance(after, list):
        raise GraphCursorError("cursor payload is malformed")
    return _cursor_key(after)


def _cursor_key(value: Any) -> tuple[Any, ...]:
    """Restore the tuple shape used by deterministic keys."""

    def freeze(item: Any) -> Any:
        if isinstance(item, list):
            return tuple(freeze(child) for child in item)
        if isinstance(item, dict):
            return {key: freeze(child) for key, child in item.items()}
        return item

    return tuple(freeze(item) for item in value)


def _paginate(
    items: Sequence[T],
    *,
    limit: int,
    cursor: str | None,
    signature: str,
    key: Callable[[T], tuple[Any, ...]],
    adapter: GraphAdapter,
) -> Page[T]:
    _bound_limit(limit, "limit", MAX_LIMIT)
    if cursor is not None:
        require_capability(adapter, "pagination")
    after = _decode_cursor(cursor, signature) if cursor is not None else None
    start = 0
    if after is not None:
        for index, item in enumerate(items):
            if key(item) == after:
                start = index + 1
                break
        else:
            raise GraphCursorError("cursor item is no longer present; restart the query")
    end = start + limit
    if end < len(items) and not adapter.capabilities.pagination:
        raise UnsupportedCapabilityError("pagination", adapter=adapter.name)
    page = tuple(items[start:end])
    next_cursor = _encode_cursor(signature, key(page[-1])) if end < len(items) else None
    return Page(items=page, next_cursor=next_cursor)


def _node_dict(node: NodeRecord) -> dict[str, Any]:
    return {"id": node.node_id, "kinds": list(node.kinds), "properties": _jsonable(node.properties)}


def _edge_dict(edge: EdgeRecord) -> dict[str, Any]:
    return {
        "id": edge.edge_id,
        "source": edge.source_id,
        "target": edge.target_id,
        "kind": edge.kind,
        "properties": _jsonable(edge.properties),
    }


@dataclass(frozen=True, slots=True)
class FactEdge:
    """Optional Fact projection over an :class:`EdgeRecord`.

    This is a higher-layer convenience, not a required graph schema.  A
    generic edge remains the source of truth.
    """

    fact_id: str
    source_id: str
    target_id: str
    predicate: str
    confidence: float | None = None
    properties: Mapping[str, Any] = field(default_factory=dict)
    provenance: ProvenanceEnvelope | None = None

    def __post_init__(self) -> None:
        _require_text(self.fact_id, "fact_id")
        _require_text(self.source_id, "source_id")
        _require_text(self.target_id, "target_id")
        _require_text(self.predicate, "predicate")
        if self.confidence is not None and not 0.0 <= self.confidence <= 1.0:
            raise GraphBoundaryError("confidence must be within 0..1")
        object.__setattr__(self, "properties", _freeze_mapping(self.properties))
        if self.provenance is not None:
            self.provenance.validate()

    @classmethod
    def from_edge(
        cls,
        edge: EdgeRecord,
        *,
        predicate: str | None = None,
        confidence: float | None = None,
        provenance: ProvenanceEnvelope | None = None,
    ) -> FactEdge:
        properties = dict(edge.properties)
        fact_id = properties.pop("fact_id", edge.edge_id)
        return cls(
            fact_id=fact_id,
            source_id=edge.source_id,
            target_id=edge.target_id,
            predicate=predicate or edge.kind,
            confidence=confidence,
            properties=properties,
            provenance=provenance,
        )

    def to_edge(self) -> EdgeRecord:
        properties = dict(self.properties)
        properties.setdefault("fact_id", self.fact_id)
        if self.confidence is not None:
            properties.setdefault("confidence", self.confidence)
        return EdgeRecord(
            edge_id=self.fact_id,
            source_id=self.source_id,
            target_id=self.target_id,
            kind=self.predicate,
            properties=properties,
        )


@dataclass(frozen=True, slots=True)
class FactSearch:
    """Declarative FactEdge search used by the optional projection."""

    text: str = ""
    predicates: frozenset[str] = frozenset()
    min_confidence: float | None = None
    limit: int = 50

    def __post_init__(self) -> None:
        if not isinstance(self.text, str):
            raise GraphBoundaryError("text must be a string")
        object.__setattr__(self, "predicates", frozenset(_normalize_names(self.predicates, "predicates")))
        if self.min_confidence is not None and not 0.0 <= self.min_confidence <= 1.0:
            raise GraphBoundaryError("min_confidence must be within 0..1")
        _bound_limit(self.limit, "limit", MAX_LIMIT)

    def matches(self, fact: FactEdge) -> bool:
        if self.predicates and fact.predicate not in self.predicates:
            return False
        if self.min_confidence is not None:
            if fact.confidence is None or fact.confidence < self.min_confidence:
                return False
        terms = [term.casefold() for term in self.text.split() if term]
        if not terms:
            return True
        haystack = f"{fact.predicate} {_canonical_json(dict(fact.properties)).decode()}".casefold()
        return all(term in haystack for term in terms)


def search_facts(facts: Iterable[FactEdge], search: FactSearch) -> tuple[FactEdge, ...]:
    """Filter facts deterministically by id; this is a projection, not storage."""

    matching = sorted((fact for fact in facts if search.matches(fact)), key=lambda fact: fact.fact_id)
    return tuple(matching[: search.limit])


@dataclass
class _GraphState:
    nodes: dict[str, NodeRecord] = field(default_factory=dict)
    edges: dict[str, EdgeRecord] = field(default_factory=dict)
    version: int = 0


class InMemoryGraphAdapter:
    """Reference adapter.  It stores immutable records in process memory only."""

    def __init__(
        self,
        *,
        capabilities: GraphCapabilities | None = None,
        name: str = "memory",
    ) -> None:
        self._capabilities = capabilities or GraphCapabilities.full()
        self._name = name
        self._graphs: dict[str, _GraphState] = {}
        self._open_graph: str | None = None
        self.provenance_log: list[ProvenanceEnvelope] = []
        self._mutation_lease: tuple[str, Any] | None = None
        self._mutation_lease_depth = 0

    @property
    def name(self) -> str:
        return self._name

    @property
    def capabilities(self) -> GraphCapabilities:
        return self._capabilities

    @property
    def graph_id(self) -> str | None:
        return self._open_graph

    async def open(self, graph_id: str) -> GraphSession:
        _require_text(graph_id, "graph_id")
        state = self._graphs.setdefault(graph_id, _GraphState())
        self._open_graph = graph_id
        return GraphSession(graph_id=graph_id, version=state.version, capabilities=self._capabilities)

    async def query_nodes(
        self, pattern: NodePattern, *, limit: int = 100, cursor: str | None = None
    ) -> Page[NodeRecord]:
        require_capability(self, "query")
        state = self._state()
        items = sorted((node for node in state.nodes.values() if pattern.matches(node)), key=lambda node: node.node_id)
        signature = _query_signature("query_nodes", graph=self.graph_id or "", pattern=pattern)
        return _paginate(
            items,
            limit=limit,
            cursor=cursor,
            signature=signature,
            key=lambda node: (node.node_id,),
            adapter=self,
        )

    async def query_edges(
        self, pattern: EdgePattern, *, limit: int = 100, cursor: str | None = None
    ) -> Page[EdgeRecord]:
        require_capability(self, "query")
        state = self._state()
        items = sorted(
            (edge for edge in state.edges.values() if pattern.matches(edge)),
            key=_edge_key,
        )
        signature = _query_signature("query_edges", graph=self.graph_id or "", pattern=pattern)
        return _paginate(
            items,
            limit=limit,
            cursor=cursor,
            signature=signature,
            key=_edge_key,
            adapter=self,
        )

    async def traverse(
        self,
        start_ids: Sequence[str],
        edge_pattern: EdgePattern,
        node_pattern: NodePattern,
        *,
        max_depth: int = 1,
        limit: int = 100,
        cursor: str | None = None,
    ) -> Page[GraphPath]:
        require_capability(self, "traverse")
        state = self._state()
        _bound_limit(max_depth, "max_depth", MAX_DEPTH)
        paths = _collect_paths(
            state,
            start_ids=start_ids,
            target_id=None,
            edge_pattern=edge_pattern,
            node_pattern=node_pattern,
            max_depth=max_depth,
        )
        signature = _query_signature(
            "traverse",
            graph=self.graph_id or "",
            starts=sorted(set(start_ids)),
            edge=edge_pattern,
            node=node_pattern,
            max_depth=max_depth,
        )
        return _paginate(
            paths,
            limit=limit,
            cursor=cursor,
            signature=signature,
            key=lambda path: (path.node_ids, tuple(edge.edge_id for edge in path.edges)),
            adapter=self,
        )

    async def paths(
        self,
        source_id: str,
        target_id: str,
        edge_pattern: EdgePattern,
        node_pattern: NodePattern,
        *,
        max_depth: int = MAX_DEPTH,
        limit: int = 100,
        cursor: str | None = None,
    ) -> Page[GraphPath]:
        require_capability(self, "paths")
        state = self._state()
        _bound_limit(max_depth, "max_depth", MAX_DEPTH)
        paths = _collect_paths(
            state,
            start_ids=(source_id,),
            target_id=target_id,
            edge_pattern=edge_pattern,
            node_pattern=node_pattern,
            max_depth=max_depth,
        )
        signature = _query_signature(
            "paths",
            graph=self.graph_id or "",
            source=source_id,
            target=target_id,
            edge=edge_pattern,
            node=node_pattern,
            max_depth=max_depth,
        )
        return _paginate(
            paths,
            limit=limit,
            cursor=cursor,
            signature=signature,
            key=lambda path: (path.node_ids, tuple(edge.edge_id for edge in path.edges)),
            adapter=self,
        )

    async def subgraph(
        self,
        seed_ids: Sequence[str],
        edge_pattern: EdgePattern,
        node_pattern: NodePattern,
        *,
        max_depth: int = 1,
        limit: int = 100,
        cursor: str | None = None,
    ) -> Subgraph:
        require_capability(self, "subgraph")
        state = self._state()
        _bound_limit(max_depth, "max_depth", MAX_DEPTH)
        discovered = _discover_nodes(state, seed_ids, edge_pattern, max_depth)
        matching = sorted(
            (state.nodes[node_id] for node_id in discovered if node_pattern.matches(state.nodes[node_id])),
            key=lambda node: node.node_id,
        )
        signature = _query_signature(
            "subgraph",
            graph=self.graph_id or "",
            seeds=sorted(set(seed_ids)),
            edge=edge_pattern,
            node=node_pattern,
            max_depth=max_depth,
        )
        page = _paginate(
            matching,
            limit=limit,
            cursor=cursor,
            signature=signature,
            key=lambda node: (node.node_id,),
            adapter=self,
        )
        selected_ids = {node.node_id for node in matching}
        edges = tuple(
            sorted(
                (
                    edge
                    for edge in state.edges.values()
                    if edge.source_id in selected_ids
                    and edge.target_id in selected_ids
                    and edge_pattern.matches(edge)
                ),
                key=_edge_key,
            )
        )
        return Subgraph(
            graph_id=self._open_graph or "",
            nodes=page.items,
            edges=edges,
            next_cursor=page.next_cursor,
        )

    async def acquire_mutation_lease(self) -> str:
        require_capability(self, "exclusive_mutation")
        self._state()
        task = asyncio.current_task()
        if self._mutation_lease is not None:
            token, holder = self._mutation_lease
            if holder is task:
                self._mutation_lease_depth += 1
                return token
            raise GraphMutationConflictError(
                "graph has an active exclusive mutation lease"
            )
        token = "lease_" + secrets.token_hex(16)
        self._mutation_lease = (token, task)
        self._mutation_lease_depth = 1
        return token

    async def verify_mutation_lease(self, token: str) -> None:
        require_capability(self, "exclusive_mutation")
        task = asyncio.current_task()
        if (
            self._mutation_lease is None
            or self._mutation_lease[0] != token
            or self._mutation_lease[1] is not task
        ):
            raise GraphMutationConflictError(
                "exclusive mutation lease is not held by this operation"
            )

    async def release_mutation_lease(self, token: str) -> None:
        require_capability(self, "exclusive_mutation")
        task = asyncio.current_task()
        if (
            self._mutation_lease is None
            or self._mutation_lease[0] != token
            or self._mutation_lease[1] is not task
        ):
            raise GraphMutationConflictError(
                "exclusive mutation lease is not held by this operation"
            )
        self._mutation_lease_depth -= 1
        if self._mutation_lease_depth <= 0:
            self._mutation_lease = None
            self._mutation_lease_depth = 0

    async def mutate(
        self, mutations: Sequence[GraphMutation], *, provenance: ProvenanceEnvelope | None = None
    ) -> MutationResult:
        require_capability(self, "mutate")
        lease_token: str | None = None
        acquired = False
        if self.capabilities.supports("exclusive_mutation"):
            task = asyncio.current_task()
            if self._mutation_lease is not None:
                held_token, holder = self._mutation_lease
                if holder is task:
                    await self.verify_mutation_lease(held_token)
                    lease_token = held_token
                else:
                    raise GraphMutationConflictError(
                        "graph has an active exclusive mutation lease"
                    )
            else:
                lease_token = await self.acquire_mutation_lease()
                acquired = True
        try:
            return await self._mutate_locked(mutations, provenance=provenance)
        finally:
            if acquired and lease_token is not None:
                await self.release_mutation_lease(lease_token)

    async def _mutate_locked(
        self, mutations: Sequence[GraphMutation], *, provenance: ProvenanceEnvelope | None = None
    ) -> MutationResult:
        if provenance is not None:
            # The reference adapter must not accept or log provenance it does
            # not advertise; check before applying any mutation.
            require_capability(self, "provenance")
            provenance.validate()
        state = self._state()
        node_ids = set(state.nodes)
        edge_map = dict(state.edges)
        for mutation in mutations:
            if mutation.op == "upsert_node":
                node_ids.add(mutation.node.node_id)
            elif mutation.op == "delete_node":
                if mutation.record_id not in node_ids:
                    raise GraphNotFoundError(f"unknown node {mutation.record_id!r}")
                node_ids.remove(mutation.record_id)
                edge_map = {
                    edge_id: edge
                    for edge_id, edge in edge_map.items()
                    if edge.source_id != mutation.record_id and edge.target_id != mutation.record_id
                }
            elif mutation.op == "upsert_edge":
                edge = mutation.edge
                if edge.source_id not in node_ids or edge.target_id not in node_ids:
                    raise GraphNotFoundError(f"edge {edge.edge_id!r} has an unknown endpoint")
                edge_map[edge.edge_id] = edge
            elif mutation.record_id not in edge_map:
                raise GraphNotFoundError(f"unknown edge {mutation.record_id!r}")
            else:
                edge_map.pop(mutation.record_id)
        for mutation in mutations:
            if mutation.op == "upsert_node":
                state.nodes[mutation.node.node_id] = mutation.node
            elif mutation.op == "delete_node":
                state.nodes.pop(mutation.record_id)
                state.edges = {
                    edge_id: edge
                    for edge_id, edge in state.edges.items()
                    if edge.source_id != mutation.record_id and edge.target_id != mutation.record_id
                }
            elif mutation.op == "upsert_edge":
                state.edges[mutation.edge.edge_id] = mutation.edge
            else:
                state.edges.pop(mutation.record_id)
        if mutations:
            state.version += 1
        if provenance is not None:
            self.provenance_log.append(provenance)
        return MutationResult(applied=len(mutations), version=state.version)

    async def restore(self, state: GraphSnapshot) -> GraphSnapshot:
        """Replace the open graph in one assignment.  Raises before that write."""

        require_capability(self, "restore")
        if not isinstance(state, GraphSnapshot):
            raise GraphBoundaryError("restore state must be a GraphSnapshot")
        if isinstance(state.version, bool) or not isinstance(state.version, int) or state.version < 0:
            raise GraphBoundaryError("restore version must be a non-negative integer")
        holder = self._state()
        nodes: dict[str, NodeRecord] = {}
        for node in state.nodes:
            if node.node_id in nodes:
                raise GraphBoundaryError(f"restore repeats node {node.node_id!r}")
            nodes[node.node_id] = node
        edges: dict[str, EdgeRecord] = {}
        for edge in state.edges:
            if edge.edge_id in edges:
                raise GraphBoundaryError(f"restore repeats edge {edge.edge_id!r}")
            if edge.source_id not in nodes or edge.target_id not in nodes:
                raise GraphBoundaryError(f"restore edge {edge.edge_id!r} has an unknown endpoint")
            edges[edge.edge_id] = edge
        holder.nodes = nodes
        holder.edges = edges
        holder.version = state.version
        return GraphSnapshot(
            graph_id=self._open_graph or "",
            version=holder.version,
            nodes=tuple(sorted(holder.nodes.values(), key=lambda node: node.node_id)),
            edges=tuple(sorted(holder.edges.values(), key=_edge_key)),
        )

    def alias_graph(self, graph_id: str, staging_id: str) -> None:
        """Point ``graph_id`` at the staging graph.  Does not report staging as the caller."""

        _require_text(graph_id, "graph_id")
        _require_text(staging_id, "staging_id")
        if graph_id == staging_id:
            raise GraphBoundaryError("a graph cannot alias itself")
        if staging_id not in self._graphs or graph_id not in self._graphs:
            raise GraphBoundaryError("alias endpoint is not open")
        self._graphs[graph_id] = self._graphs[staging_id]
        self._open_graph = graph_id

    async def snapshot(self) -> GraphSnapshot:
        require_capability(self, "snapshot")
        state = self._state()
        return GraphSnapshot(
            graph_id=self._open_graph or "",
            version=state.version,
            nodes=tuple(sorted(state.nodes.values(), key=lambda node: node.node_id)),
            edges=tuple(sorted(state.edges.values(), key=_edge_key)),
        )

    def _state(self) -> _GraphState:
        if self._open_graph is None:
            raise GraphBoundaryError("no graph is open")
        return self._graphs[self._open_graph]


def _edge_key(edge: EdgeRecord) -> tuple[str, str, str, str]:
    return (edge.source_id, edge.target_id, edge.kind, edge.edge_id)


def _collect_paths(
    state: _GraphState,
    *,
    start_ids: Sequence[str],
    target_id: str | None,
    edge_pattern: EdgePattern,
    node_pattern: NodePattern,
    max_depth: int,
) -> list[GraphPath]:
    """Collect simple paths; ``node_pattern`` filters results, not traversal.

    Starts and the target are explicit anchors and are never used as traversal
    gates.  For ``traverse`` (``target_id is None``) a path is kept when its
    terminal node matches.  For ``paths`` it is kept when the target is
    reached and every *internal* node matches, leaving both anchors exempt.
    """

    queue: deque[GraphPath] = deque()
    found: list[GraphPath] = []
    for start_id in sorted(set(start_ids)):
        node = state.nodes.get(start_id)
        if node is not None:
            queue.append(GraphPath(nodes=(node,), edges=()))
    while queue:
        path = queue.popleft()
        terminal = path.nodes[-1]
        reached_target = target_id is not None and terminal.node_id == target_id
        if target_id is None:
            if node_pattern.matches(terminal):
                found.append(path)
        elif reached_target and all(node_pattern.matches(node) for node in path.nodes[1:-1]):
            found.append(path)
        if len(path.edges) >= max_depth or reached_target:
            continue
        for edge in sorted(state.edges.values(), key=_edge_key):
            if not edge_pattern.matches(edge) or edge.source_id != terminal.node_id:
                continue
            target = state.nodes.get(edge.target_id)
            if target is None:
                continue
            if target.node_id in path.node_ids:
                continue
            queue.append(GraphPath(nodes=(*path.nodes, target), edges=(*path.edges, edge)))
        if len(found) + len(queue) > MAX_DISCOVERED:
            raise GraphLimitError("paths", len(found) + len(queue), MAX_DISCOVERED)
    found.sort(key=lambda path: (len(path.nodes), path.node_ids, tuple(edge.edge_id for edge in path.edges)))
    return found


def _discover_nodes(
    state: _GraphState,
    seed_ids: Sequence[str],
    edge_pattern: EdgePattern,
    max_depth: int,
) -> set[str]:
    frontier = sorted({seed for seed in seed_ids if seed in state.nodes})
    discovered = set(frontier)
    for _ in range(max_depth):
        next_frontier: list[str] = []
        for node_id in frontier:
            for edge in sorted(state.edges.values(), key=_edge_key):
                if not edge_pattern.matches(edge) or edge.source_id != node_id:
                    continue
                if edge.target_id not in discovered:
                    discovered.add(edge.target_id)
                    next_frontier.append(edge.target_id)
        if not next_frontier:
            break
        frontier = sorted(set(next_frontier))
        if len(discovered) > MAX_DISCOVERED:
            raise GraphLimitError("subgraph", len(discovered), MAX_DISCOVERED)
    return discovered
