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
import math
import re
from contextlib import asynccontextmanager
from collections import deque
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from types import MappingProxyType
from typing import Any, Generic, Literal, Protocol, TypeVar, runtime_checkable

MAX_LIMIT = 1_000
MAX_DEPTH = 32
MAX_DISCOVERED = 10_000
#: Upper bound on total string payload accepted from a native fulltext search
#: readback before the operation fails closed.
MAX_FULLTEXT_READBACK_CHARS = 500_000
CURSOR_VERSION = 1
_CURSOR_MAX_LENGTH = 4_096
_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_CAPABILITY_FIELDS = (
    "query",
    "traverse",
    "paths",
    "subgraph",
    "mutate",
    "snapshot",
    "pagination",
    "provenance",
    "restore",
    "private_run_backend",
    "publish_records",
    "fulltext_index",
    "coherent_edge_snapshot",
)
_INDEX_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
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


class GraphFulltextReadbackError(GraphBoundaryError):
    """Native fulltext readback exceeded the bounded payload size."""


class GraphCursorError(GraphBoundaryError):
    """A pagination cursor is malformed, stale, or for a different query."""


class GraphMutationConflictError(GraphBoundaryError):
    """A private run backend already has a concurrent active SWE writer."""


class PrivateBackendGrantError(GraphBoundaryError):
    """A private run-backend grant is absent, revoked, stale or invalid."""


class GraphNotFoundError(GraphBoundaryError):
    """A mutation refers to a node or edge that does not exist."""


class GraphProvenanceError(GraphBoundaryError):
    """A provenance envelope is malformed or required provenance is missing."""


class GraphPublishConflictError(GraphBoundaryError):
    """An existing graph record differs from an exact publication record."""


class GraphPublishPartialError(GraphBoundaryError):
    """Publication failed after a possible or committed write; outcome is unknown."""

    def __init__(
        self, message: str, *, cause: str = "publish_mutation_failed"
    ) -> None:
        super().__init__(message)
        self.cause = cause


@dataclass(frozen=True, slots=True)
class GraphCapabilities:
    """What an adapter can actually do.

    ``pagination`` is separate from ``query``/``traverse`` because an adapter
    may return one bounded page without offering a stable continuation.  A
    caller that supplies a cursor or exceeds a page still needs ``pagination``.
    ``coherent_edge_snapshot`` means paginated ``query_edges`` pages share a
    snapshot token that is atomic with graph mutation (same transaction, or
    an enforced single-owner/guard).  Default is false; adapters must not
    advertise it without that contract.  Traverse 0.9.2 does not.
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
    private_run_backend: bool = False
    publish_records: bool = False
    fulltext_index: bool = False
    coherent_edge_snapshot: bool = False

    def supports(self, capability: str) -> bool:
        if capability not in _CAPABILITY_FIELDS:
            raise GraphBoundaryError(f"unknown capability {capability!r}")
        return bool(getattr(self, capability))

    @classmethod
    def full(cls) -> GraphCapabilities:
        """Every generic adapter capability in this contract.

        ``private_run_backend`` is host-lifecycle-bound and is never claimed by
        the generic full descriptor; only a grant-bound managed backend
        advertises it.  ``publish_records`` is implemented by the reference
        in-memory adapter and by host bindings that provide the atomic
        backend-transaction contract.  ``fulltext_index`` is a native backend
        index capability; the reference in-memory adapter does not implement a
        search engine and never claims it.  ``coherent_edge_snapshot`` is a
        verified adapter opt-in (the in-memory adapter sets it explicitly)
        and is never implied by this factory; Traverse 0.9.2 and a generic
        third-party ``read_only`` descriptor must not inherit it.
        """

        return cls(
            **{
                name: name
                not in {
                    "private_run_backend",
                    "fulltext_index",
                    "coherent_edge_snapshot",
                }
                for name in _CAPABILITY_FIELDS
            }
        )

    @classmethod
    def read_only(cls) -> GraphCapabilities:
        """Query and traversal without mutation or snapshots."""

        return cls(
            query=True,
            traverse=True,
            paths=True,
            subgraph=True,
            pagination=True,
        )


def _payload_chars(value: Any) -> int:
    if isinstance(value, str):
        return len(value)
    if isinstance(value, Mapping):
        return sum(len(str(key)) + _payload_chars(item) for key, item in value.items())
    if isinstance(value, (list, tuple, set, frozenset)):
        return sum(_payload_chars(item) for item in value)
    return 0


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


PUBLISH_RECORDS_SCHEMA = "swe.graph.publish_records.v1"


def _publish_raw(value: Any, field_name: str) -> Any:
    if value is None or isinstance(value, (bool, int, str)):
        return value
    if isinstance(value, float):
        if not math.isfinite(value):
            raise GraphBoundaryError(f"{field_name} must be finite JSON numbers")
        return value
    if isinstance(value, Mapping):
        copied: dict[str, Any] = {}
        for key, item in value.items():
            if not isinstance(key, str):
                raise GraphBoundaryError(f"{field_name} keys must be strings")
            copied[key] = _publish_raw(item, field_name)
        return copied
    if isinstance(value, (list, tuple)):
        return [_publish_raw(item, field_name) for item in value]
    raise GraphBoundaryError(
        f"{field_name} has unsupported type {type(value).__name__}"
    )


def _publish_canonical_bytes(value: Any, field_name: str) -> bytes:
    raw = _publish_raw(value, field_name)
    try:
        return json.dumps(
            raw,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        ).encode("utf-8")
    except (TypeError, ValueError, UnicodeEncodeError) as exc:
        raise GraphBoundaryError(
            f"{field_name} is not lossless JSON: {exc}"
        ) from exc


def publish_properties_equal(
    left: Mapping[str, Any], right: Mapping[str, Any]
) -> bool:
    """Exact JSON equality, preserving bool/int/float and signed-zero values.

    Keys and nested values are compared through lossless canonical JSON, not
    Python equality (where e.g. ``True == 1 == 1.0`` and ``-0.0 == 0.0``).
    Strings are compared exactly without Unicode or newline normalization.
    """

    if not isinstance(left, Mapping) or not isinstance(right, Mapping):
        return False
    return _publish_canonical_bytes(dict(left), "properties") == _publish_canonical_bytes(
        dict(right), "properties"
    )


@dataclass(frozen=True, slots=True)
class PublishNodeRecord:
    """One generic publication node: exact ``(label, key)`` identity."""

    label: str
    key: str
    properties: Mapping[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        object.__setattr__(self, "label", _require_text(self.label, "label"))
        object.__setattr__(self, "key", _require_text(self.key, "key"))
        if not isinstance(self.properties, Mapping):
            raise GraphBoundaryError("properties must be a mapping")
        _publish_canonical_bytes(dict(self.properties), "properties")
        object.__setattr__(self, "properties", _freeze_mapping(self.properties))

    def to_json(self) -> dict[str, Any]:
        return {
            "label": self.label,
            "key": self.key,
            "properties": _publish_raw(dict(self.properties), "properties"),
        }


@dataclass(frozen=True, slots=True)
class PublishEdgeRecord:
    """One generic publication edge: exact endpoint labels/keys and label."""

    from_label: str
    from_key: str
    to_label: str
    to_key: str
    label: str
    properties: Mapping[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        for field_name in ("from_label", "from_key", "to_label", "to_key", "label"):
            object.__setattr__(
                self, field_name, _require_text(getattr(self, field_name), field_name)
            )
        if not isinstance(self.properties, Mapping):
            raise GraphBoundaryError("properties must be a mapping")
        _publish_canonical_bytes(dict(self.properties), "properties")
        object.__setattr__(self, "properties", _freeze_mapping(self.properties))

    def to_json(self) -> dict[str, Any]:
        return {
            "from_label": self.from_label,
            "from_key": self.from_key,
            "to_label": self.to_label,
            "to_key": self.to_key,
            "label": self.label,
            "properties": _publish_raw(dict(self.properties), "properties"),
        }


def publish_records_digest(
    graph_id: str,
    nodes: Sequence[PublishNodeRecord],
    edges: Sequence[PublishEdgeRecord],
) -> str:
    """Lossless deterministic content digest of one publication record set.

    Identity is exact ``(label, key)`` for nodes and exact
    ``(from_label, from_key, to_label, to_key, label)`` for edges.  All
    property keys/values (including locators) and exact strings are preserved
    without NFC or CR/LF normalization.  The schema version names the generic
    publication projection, independent of any domain labels.
    """

    _require_text(graph_id, "graph_id")
    if isinstance(nodes, (str, bytes, Mapping)):
        raise GraphBoundaryError("nodes must be a sequence")
    if isinstance(edges, (str, bytes, Mapping)):
        raise GraphBoundaryError("edges must be a sequence")
    try:
        node_values = tuple(nodes)
        edge_values = tuple(edges)
    except TypeError as exc:
        raise GraphBoundaryError("nodes and edges must be sequences") from exc
    if not all(isinstance(node, PublishNodeRecord) for node in node_values):
        raise GraphBoundaryError("nodes must contain PublishNodeRecord values")
    if not all(isinstance(edge, PublishEdgeRecord) for edge in edge_values):
        raise GraphBoundaryError("edges must contain PublishEdgeRecord values")
    seen_nodes: set[tuple[str, str]] = set()
    seen_keys: set[str] = set()
    for node in node_values:
        identity = (node.label, node.key)
        if identity in seen_nodes or node.key in seen_keys:
            raise GraphBoundaryError("publication record set has duplicate nodes")
        seen_nodes.add(identity)
        seen_keys.add(node.key)
    seen_edges: set[tuple[str, str, str, str, str]] = set()
    for edge in edge_values:
        identity = (
            edge.from_label,
            edge.from_key,
            edge.to_label,
            edge.to_key,
            edge.label,
        )
        if identity in seen_edges:
            raise GraphBoundaryError("publication record set has duplicate edges")
        seen_edges.add(identity)
    node_rows = sorted(
        (_publish_raw(node.to_json(), "node") for node in node_values),
        key=lambda row: (row["label"], row["key"]),
    )
    edge_rows = sorted(
        (_publish_raw(edge.to_json(), "edge") for edge in edge_values),
        key=lambda row: (
            row["from_label"],
            row["from_key"],
            row["to_label"],
            row["to_key"],
            row["label"],
        ),
    )
    payload = {
        "schema": PUBLISH_RECORDS_SCHEMA,
        "graph_id": graph_id,
        "nodes": node_rows,
        "edges": edge_rows,
    }
    return hashlib.sha256(_publish_canonical_bytes(payload, "publish_records")).hexdigest()


@dataclass(frozen=True, slots=True)
class PublishRecordsRequest:
    """Exact record set offered to one backend publication transaction."""

    graph_id: str
    nodes: tuple[PublishNodeRecord, ...]
    edges: tuple[PublishEdgeRecord, ...]
    content_digest: str

    def __post_init__(self) -> None:
        object.__setattr__(self, "graph_id", _require_text(self.graph_id, "graph_id"))
        raw_nodes = self.nodes
        raw_edges = self.edges
        if isinstance(raw_nodes, (str, bytes, Mapping)) or not isinstance(
            raw_nodes, Sequence
        ):
            raise GraphBoundaryError("nodes must be a sequence")
        if isinstance(raw_edges, (str, bytes, Mapping)) or not isinstance(
            raw_edges, Sequence
        ):
            raise GraphBoundaryError("edges must be a sequence")
        nodes = tuple(raw_nodes)
        edges = tuple(raw_edges)
        if not nodes and not edges:
            raise GraphBoundaryError("publication must contain at least one record")
        node_ids: set[tuple[str, str]] = set()
        node_keys: set[str] = set()
        for node in nodes:
            if not isinstance(node, PublishNodeRecord):
                raise GraphBoundaryError("nodes must contain PublishNodeRecord values")
            identity = (node.label, node.key)
            if identity in node_ids:
                raise GraphBoundaryError(
                    f"duplicate publication node identity {node.label}:{node.key}"
                )
            if node.key in node_keys:
                raise GraphBoundaryError(
                    f"duplicate publication node key {node.key!r} across labels"
                )
            node_ids.add(identity)
            node_keys.add(node.key)
        edge_ids: set[tuple[str, str, str, str, str]] = set()
        for edge in edges:
            if not isinstance(edge, PublishEdgeRecord):
                raise GraphBoundaryError("edges must contain PublishEdgeRecord values")
            identity = (
                edge.from_label,
                edge.from_key,
                edge.to_label,
                edge.to_key,
                edge.label,
            )
            if identity in edge_ids:
                raise GraphBoundaryError("duplicate publication edge identity")
            if (edge.from_label, edge.from_key) not in node_ids or (
                edge.to_label,
                edge.to_key,
            ) not in node_ids:
                raise GraphBoundaryError(
                    "publication edge endpoints must be included in nodes"
                )
            edge_ids.add(identity)
        if not isinstance(self.content_digest, str) or not _SHA256_RE.fullmatch(
            self.content_digest
        ):
            raise GraphBoundaryError("content_digest must be 64 lowercase hex")
        expected_digest = publish_records_digest(self.graph_id, nodes, edges)
        if self.content_digest != expected_digest:
            raise GraphBoundaryError(
                "content_digest does not match the publication record set"
            )
        object.__setattr__(self, "nodes", nodes)
        object.__setattr__(self, "edges", edges)


@dataclass(frozen=True, slots=True)
class PublishRecordsReceipt:
    """Bounded backend receipt for one atomic compare-and-insert publication."""

    graph_id: str
    content_digest: str
    readback_digest: str
    inserted_node_count: int
    inserted_edge_count: int
    reused_node_count: int
    reused_edge_count: int

    def __post_init__(self) -> None:
        try:
            graph_id = _require_text(self.graph_id, "graph_id")
        except GraphBoundaryError as exc:
            raise GraphPublishPartialError(
                str(exc), cause="publish_readback_mismatch"
            ) from exc
        object.__setattr__(self, "graph_id", graph_id)
        for field_name in ("content_digest", "readback_digest"):
            value = getattr(self, field_name)
            if not isinstance(value, str) or not _SHA256_RE.fullmatch(value):
                raise GraphPublishPartialError(
                    f"{field_name} must be 64 lowercase hex",
                    cause="publish_readback_mismatch",
                )
        for field_name in (
            "inserted_node_count",
            "inserted_edge_count",
            "reused_node_count",
            "reused_edge_count",
        ):
            value = getattr(self, field_name)
            if isinstance(value, bool) or not isinstance(value, int) or value < 0:
                raise GraphPublishPartialError(
                    f"{field_name} must be a non-negative integer",
                    cause="publish_readback_mismatch",
                )


@dataclass(frozen=True, slots=True)
class FulltextIndexSpec:
    """Native fulltext index definition requested from a backend adapter."""

    index_name: str
    label: str
    property: str
    analyzer: str

    def __post_init__(self) -> None:
        for field_name in ("index_name", "label", "property", "analyzer"):
            value = getattr(self, field_name)
            if not isinstance(value, str) or not value.strip():
                raise GraphBoundaryError(f"{field_name} must be a non-empty string")
            if not _INDEX_IDENTIFIER_RE.fullmatch(value):
                raise GraphBoundaryError(
                    f"{field_name}={value!r} must match [A-Za-z_][A-Za-z0-9_]*"
                )


@dataclass(frozen=True, slots=True)
class FulltextIndexInfo:
    """Observed native fulltext index definition reported by a backend."""

    index_name: str
    label: str
    property: str
    index_type: str = "FULLTEXT"

    def __post_init__(self) -> None:
        for field_name in ("index_name", "label", "property"):
            value = getattr(self, field_name)
            if not isinstance(value, str) or not value.strip():
                raise GraphBoundaryError(f"{field_name} must be a non-empty string")
            if not _INDEX_IDENTIFIER_RE.fullmatch(value):
                raise GraphBoundaryError(
                    f"{field_name}={value!r} must match [A-Za-z_][A-Za-z0-9_]*"
                )
        if not isinstance(self.index_type, str) or not self.index_type.strip():
            raise GraphBoundaryError("index_type must be a non-empty string")


@dataclass(frozen=True, slots=True)
class FulltextHit:
    """One native fulltext hit: node identity, score and raw properties."""

    node_id: str
    graph_id: str
    score: float
    properties: Mapping[str, Any] = field(default_factory=dict)
    labels: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        if not isinstance(self.node_id, str) or not self.node_id.strip():
            raise GraphBoundaryError("fulltext hit node_id must be a non-empty string")
        if not isinstance(self.graph_id, str) or not self.graph_id.strip():
            raise GraphBoundaryError("fulltext hit graph_id must be a non-empty string")
        if (
            isinstance(self.score, bool)
            or not isinstance(self.score, (int, float))
            or not math.isfinite(self.score)
        ):
            raise GraphBoundaryError("fulltext hit score must be a finite number")
        object.__setattr__(self, "score", float(self.score))
        object.__setattr__(self, "properties", _freeze_mapping(self.properties))
        raw_labels = self.labels
        if isinstance(raw_labels, (str, bytes)):
            raise GraphBoundaryError("fulltext hit labels must be a sequence")
        labels = tuple(raw_labels)
        for label in labels:
            if not isinstance(label, str) or not label.strip():
                raise GraphBoundaryError(
                    "fulltext hit labels must be non-empty strings"
                )
        object.__setattr__(self, "labels", labels)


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
    """One deterministic page; ``next_cursor`` is opaque to callers.

    ``snapshot_version`` is an adapter-owned, non-secret state token.  Empty
    means the adapter did not supply one (legacy).  Callers that require a
    stable snapshot across pages must fail closed when it is missing or
    changes.  It is not a SWE cursor and is not interpreted by this module.
    """

    items: tuple[T, ...]
    next_cursor: str | None = None
    snapshot_version: str | None = None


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

    async def verify_private_backend(self) -> None:
        """Verify the bound managed private backend grant is active."""

        require_capability(self._adapter, "private_run_backend")
        verify = getattr(self._adapter, "verify_private_backend", None)
        if not callable(verify):
            raise UnsupportedCapabilityError(
                "private_run_backend", adapter=self._adapter.name
            )
        await verify()

    async def acquire_private_write(self) -> str:
        require_capability(self._adapter, "private_run_backend")
        acquire = getattr(self._adapter, "acquire_private_write", None)
        if not callable(acquire):
            raise UnsupportedCapabilityError(
                "private_run_backend", adapter=self._adapter.name
            )
        return await acquire()

    async def release_private_write(self, token: str) -> None:
        require_capability(self._adapter, "private_run_backend")
        release = getattr(self._adapter, "release_private_write", None)
        if not callable(release):
            raise UnsupportedCapabilityError(
                "private_run_backend", adapter=self._adapter.name
            )
        await release(token)

    @asynccontextmanager
    async def private_write_guard(self):
        """Hold the managed-private-backend owner write lock for a write."""

        token = await self.acquire_private_write()
        try:
            yield token
        finally:
            await self.release_private_write(token)

    @asynccontextmanager
    async def _private_write_guard_if_supported(self):
        if self._adapter.capabilities.supports("private_run_backend"):
            async with self.private_write_guard():
                yield
        else:
            yield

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

    async def publish_records(
        self, request: PublishRecordsRequest
    ) -> PublishRecordsReceipt:
        """Atomically compare-and-insert one exact record set.

        Requires the ``publish_records`` capability.  The adapter method must
        perform existing-record reads and missing-record inserts in one backend
        transaction, fail closed on any existing differing record, verify the
        readback, and return the bounded receipt.  There is no fallback to
        ``mutate`` or to separate snapshot+mutate calls.
        """

        if not isinstance(request, PublishRecordsRequest):
            raise GraphBoundaryError("request must be a PublishRecordsRequest")
        if self.graph_id is None:
            raise GraphBoundaryError("no graph is open")
        if request.graph_id != self.graph_id:
            raise GraphBoundaryError(
                f"publication graph {request.graph_id!r} is not the open graph "
                f"{self.graph_id!r}"
            )
        async with self._private_write_guard_if_supported():
            async def call() -> PublishRecordsReceipt:
                require_capability(self._adapter, "publish_records")
                method = getattr(self._adapter, "publish_records", None)
                if not callable(method):
                    raise UnsupportedCapabilityError(
                        "publish_records", adapter=self._adapter.name
                    )
                receipt = await method(request)
                if not isinstance(receipt, PublishRecordsReceipt):
                    raise GraphPublishPartialError(
                        "publish adapter returned an invalid receipt",
                        cause="publish_readback_mismatch",
                    )
                if (
                    receipt.graph_id != request.graph_id
                    or receipt.content_digest != request.content_digest
                    or receipt.readback_digest != request.content_digest
                ):
                    raise GraphPublishPartialError(
                        "publication readback or receipt differs from requested content",
                        cause="publish_readback_mismatch",
                    )
                if (
                    receipt.inserted_node_count + receipt.reused_node_count
                    != len(request.nodes)
                    or receipt.inserted_edge_count + receipt.reused_edge_count
                    != len(request.edges)
                ):
                    raise GraphPublishPartialError(
                        "publication receipt counts do not match the record set",
                        cause="publish_readback_mismatch",
                    )
                return receipt

            return await self._call(
                "mutation",
                "publish_records",
                "publish_records",
                call,
                metadata={
                    "graph_id": request.graph_id,
                    "nodes": len(request.nodes),
                    "edges": len(request.edges),
                },
                result_metadata=lambda receipt: {
                    "content_digest": receipt.content_digest,
                    "readback_digest": receipt.readback_digest,
                    "inserted_nodes": receipt.inserted_node_count,
                    "inserted_edges": receipt.inserted_edge_count,
                    "reused_nodes": receipt.reused_node_count,
                    "reused_edges": receipt.reused_edge_count,
                },
            )

    async def inspect_fulltext_index(
        self, index_name: str
    ) -> FulltextIndexInfo | None:
        """Read one native fulltext index definition, or ``None`` if absent."""

        if not isinstance(index_name, str) or not _INDEX_IDENTIFIER_RE.fullmatch(
            index_name
        ):
            raise GraphBoundaryError("index_name must be an identifier")
        if self.graph_id is None:
            raise GraphBoundaryError("no graph is open")

        async def call() -> FulltextIndexInfo | None:
            require_capability(self._adapter, "fulltext_index")
            method = getattr(self._adapter, "inspect_fulltext_index", None)
            if not callable(method):
                raise UnsupportedCapabilityError(
                    "fulltext_index", adapter=self._adapter.name
                )
            info = await method(index_name)
            if info is not None and not isinstance(info, FulltextIndexInfo):
                raise GraphBoundaryError(
                    "adapter returned an invalid fulltext index descriptor"
                )
            return info

        return await self._call(
            "query",
            "inspect_fulltext_index",
            "fulltext_index",
            call,
            metadata={"index_name": index_name},
            result_metadata=lambda info: {
                "present": info is not None,
                "index_type": info.index_type if info is not None else None,
            },
        )

    async def create_fulltext_index(
        self, spec: FulltextIndexSpec
    ) -> FulltextIndexInfo:
        """Create one native fulltext index and verify its bound definition."""

        if not isinstance(spec, FulltextIndexSpec):
            raise GraphBoundaryError("spec must be a FulltextIndexSpec")
        if self.graph_id is None:
            raise GraphBoundaryError("no graph is open")
        async with self._private_write_guard_if_supported():

            async def call() -> FulltextIndexInfo:
                require_capability(self._adapter, "fulltext_index")
                method = getattr(self._adapter, "create_fulltext_index", None)
                if not callable(method):
                    raise UnsupportedCapabilityError(
                        "fulltext_index", adapter=self._adapter.name
                    )
                info = await method(spec)
                if not isinstance(info, FulltextIndexInfo):
                    raise GraphBoundaryError(
                        "adapter returned an invalid fulltext index descriptor"
                    )
                if (
                    info.index_name != spec.index_name
                    or info.label != spec.label
                    or info.property != spec.property
                    or info.index_type != "FULLTEXT"
                ):
                    raise GraphBoundaryError(
                        "created fulltext index does not match the declared definition"
                    )
                return info

            return await self._call(
                "mutation",
                "create_fulltext_index",
                "fulltext_index",
                call,
                metadata={
                    "index_name": spec.index_name,
                    "label": spec.label,
                    "property": spec.property,
                    "analyzer": spec.analyzer,
                },
                result_metadata=lambda info: {"index_type": info.index_type},
            )

    async def drop_fulltext_index(self, index_name: str) -> None:
        """Drop one native fulltext index and verify it is gone."""

        if not isinstance(index_name, str) or not _INDEX_IDENTIFIER_RE.fullmatch(
            index_name
        ):
            raise GraphBoundaryError("index_name must be an identifier")
        if self.graph_id is None:
            raise GraphBoundaryError("no graph is open")
        async with self._private_write_guard_if_supported():

            async def call() -> None:
                require_capability(self._adapter, "fulltext_index")
                method = getattr(self._adapter, "drop_fulltext_index", None)
                if not callable(method):
                    raise UnsupportedCapabilityError(
                        "fulltext_index", adapter=self._adapter.name
                    )
                await method(index_name)
                inspect = getattr(self._adapter, "inspect_fulltext_index", None)
                if not callable(inspect):
                    raise UnsupportedCapabilityError(
                        "fulltext_index", adapter=self._adapter.name
                    )
                remaining = await inspect(index_name)
                if remaining is not None:
                    raise GraphBoundaryError(
                        "native fulltext index still exists after drop"
                    )

            return await self._call(
                "mutation",
                "drop_fulltext_index",
                "fulltext_index",
                call,
                metadata={"index_name": index_name},
            )

    async def search_fulltext_index(
        self,
        index_name: str,
        query: str,
        *,
        limit: int = 100,
    ) -> tuple[FulltextHit, ...]:
        """Run one bounded native fulltext query; no post-filter or ranking."""

        if not isinstance(index_name, str) or not _INDEX_IDENTIFIER_RE.fullmatch(
            index_name
        ):
            raise GraphBoundaryError("index_name must be an identifier")
        if not isinstance(query, str) or not query.strip():
            raise GraphBoundaryError("query must be a non-empty string")
        self._check_limit(limit)
        if self.graph_id is None:
            raise GraphBoundaryError("no graph is open")

        async def call() -> tuple[FulltextHit, ...]:
            require_capability(self._adapter, "fulltext_index")
            method = getattr(self._adapter, "search_fulltext_index", None)
            if not callable(method):
                raise UnsupportedCapabilityError(
                    "fulltext_index", adapter=self._adapter.name
                )
            hits = await method(index_name, query, limit=limit)
            if isinstance(hits, (str, bytes, Mapping)) or not isinstance(
                hits, Sequence
            ):
                raise GraphBoundaryError(
                    "adapter returned a non-sequence fulltext hit list"
                )
            result = tuple(hits)
            if len(result) > limit:
                raise GraphBoundaryError(
                    "adapter returned more fulltext hits than the requested limit"
                )
            for hit in result:
                if not isinstance(hit, FulltextHit):
                    raise GraphBoundaryError(
                        "adapter returned an invalid fulltext hit"
                    )
            if sum(_payload_chars(hit.properties) for hit in result) > MAX_FULLTEXT_READBACK_CHARS:
                raise GraphFulltextReadbackError(
                    "fulltext search readback exceeds the bounded payload size"
                )
            return result

        return await self._call(
            "query",
            "search_fulltext_index",
            "fulltext_index",
            call,
            metadata={"index_name": index_name, "limit": limit},
            result_metadata=lambda hits: {"returned": len(hits)},
        )

    async def mutate(
        self,
        *mutations: GraphMutation,
        provenance: ProvenanceEnvelope | None = None,
    ) -> MutationResult:
        async with self._private_write_guard_if_supported():
            def call() -> Any:
                # Supplying an envelope always exercises the provenance capability,
                # even when provenance is not mandatory for this boundary.
                if self._require_provenance or provenance is not None:
                    require_capability(self._adapter, "provenance")
                if self._require_provenance and provenance is None:
                    raise GraphProvenanceError(
                        "a provenance envelope is required for mutations"
                    )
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
                result_metadata=lambda result: {
                    "applied": result.applied,
                    "version": result.version,
                },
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

        async with self._private_write_guard_if_supported():
            def call() -> Any:
                restore = getattr(self._adapter, "restore", None)
                if not callable(restore):
                    raise UnsupportedCapabilityError(
                        "restore", adapter=self._adapter.name
                    )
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
    snapshot_version: str | None = None,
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
    return Page(items=page, next_cursor=next_cursor, snapshot_version=snapshot_version)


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
        if capabilities is None:
            # Verified in-process opt-in; ``GraphCapabilities.full()`` does
            # not imply ``coherent_edge_snapshot``.
            self._capabilities = replace(
                GraphCapabilities.full(), coherent_edge_snapshot=True
            )
        else:
            self._capabilities = capabilities
        self._name = name
        self._graphs: dict[str, _GraphState] = {}
        self._open_graph: str | None = None
        self._publish_lock = asyncio.Lock()
        self.provenance_log: list[ProvenanceEnvelope] = []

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
            snapshot_version=_state_snapshot_version(state),
        )

    async def query_edges(
        self, pattern: EdgePattern, *, limit: int = 100, cursor: str | None = None
    ) -> Page[EdgeRecord]:
        require_capability(self, "query")
        state = self._state()
        items = sorted(
            (edge for edge in state.edges.values() if pattern.matches(edge)),
            key=lambda edge: edge.edge_id,
        )
        signature = _query_signature("query_edges", graph=self.graph_id or "", pattern=pattern)
        return _paginate(
            items,
            limit=limit,
            cursor=cursor,
            signature=signature,
            key=lambda edge: (edge.edge_id,),
            adapter=self,
            snapshot_version=_state_snapshot_version(state),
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
            snapshot_version=_state_snapshot_version(state),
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
            snapshot_version=_state_snapshot_version(state),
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
            snapshot_version=_state_snapshot_version(state),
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

    async def mutate(
        self, mutations: Sequence[GraphMutation], *, provenance: ProvenanceEnvelope | None = None
    ) -> MutationResult:
        require_capability(self, "mutate")
        return await self._mutate_locked(mutations, provenance=provenance)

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

    async def publish_records(
        self, request: PublishRecordsRequest
    ) -> PublishRecordsReceipt:
        require_capability(self, "publish_records")
        if self._open_graph is None:
            raise GraphBoundaryError("no graph is open")
        if request.graph_id != self._open_graph:
            raise GraphPublishConflictError(
                "publication graph does not match the open graph"
            )
        async with self._publish_lock:
            state = self._state()
            missing_nodes: list[PublishNodeRecord] = []
            reused_nodes = 0
            for node in request.nodes:
                existing = state.nodes.get(node.key)
                if existing is None:
                    missing_nodes.append(node)
                    continue
                try:
                    same_properties = publish_properties_equal(
                        existing.properties, node.properties
                    )
                except GraphBoundaryError as exc:
                    raise GraphPublishConflictError(
                        f"existing node {node.label}:{node.key} has non-lossless JSON properties"
                    ) from exc
                if existing.kinds != (node.label,) or not same_properties:
                    raise GraphPublishConflictError(
                        f"existing node {node.label}:{node.key} differs"
                    )
                reused_nodes += 1
            missing_edges: list[tuple[PublishEdgeRecord, str]] = []
            reused_edges = 0
            for edge in request.edges:
                matching_edges = [
                    (edge_id, stored)
                    for edge_id, stored in state.edges.items()
                    if stored.source_id == edge.from_key
                    and stored.target_id == edge.to_key
                    and stored.kind == edge.label
                ]
                if len(matching_edges) > 1:
                    raise GraphPublishConflictError(
                        f"multiple existing edges match {edge.from_key}->{edge.to_key}:{edge.label}"
                    )
                if matching_edges:
                    _, existing_edge = matching_edges[0]
                    try:
                        same_properties = publish_properties_equal(
                            existing_edge.properties, edge.properties
                        )
                    except GraphBoundaryError as exc:
                        raise GraphPublishConflictError(
                            f"existing edge {edge.from_key}->{edge.to_key}:{edge.label} has non-lossless JSON properties"
                        ) from exc
                    if not same_properties:
                        raise GraphPublishConflictError(
                            f"existing edge {edge.from_key}->{edge.to_key}:{edge.label} differs"
                        )
                    reused_edges += 1
                    continue
                edge_id = "pubedge:" + hashlib.sha256(
                    json.dumps(
                        [
                            edge.from_label,
                            edge.from_key,
                            edge.to_label,
                            edge.to_key,
                            edge.label,
                        ],
                        ensure_ascii=False,
                        separators=(",", ":"),
                    ).encode("utf-8")
                ).hexdigest()
                if edge_id in state.edges:
                    raise GraphPublishConflictError(
                        f"existing edge id {edge_id!r} collides with publication edge"
                    )
                missing_edges.append((edge, edge_id))
            candidate_nodes = dict(state.nodes)
            candidate_edges = dict(state.edges)
            for node in missing_nodes:
                candidate_nodes[node.key] = NodeRecord(
                    node.key, (node.label,), node.to_json()["properties"]
                )
            for edge, edge_id in missing_edges:
                candidate_edges[edge_id] = EdgeRecord(
                    edge_id,
                    edge.from_key,
                    edge.to_key,
                    edge.label,
                    edge.to_json()["properties"],
                )
            # Reconstruct and verify the actual staged record set before commit.
            readback_nodes: list[PublishNodeRecord] = []
            for node in request.nodes:
                stored = candidate_nodes.get(node.key)
                if stored is None or len(stored.kinds) != 1:
                    raise GraphPublishPartialError(
                        "publication readback mismatch"
                    )
                try:
                    same_properties = publish_properties_equal(
                        stored.properties, node.properties
                    )
                except GraphBoundaryError as exc:
                    raise GraphPublishPartialError(
                        "publication readback mismatch"
                    ) from exc
                if stored.kinds[0] != node.label or not same_properties:
                    raise GraphPublishPartialError(
                        "publication readback mismatch"
                    )
                readback_nodes.append(
                    PublishNodeRecord(
                        stored.kinds[0], node.key, dict(stored.properties)
                    )
                )
            readback_edges: list[PublishEdgeRecord] = []
            for edge in request.edges:
                matching_edges = [
                    stored
                    for stored in candidate_edges.values()
                    if stored.source_id == edge.from_key
                    and stored.target_id == edge.to_key
                    and stored.kind == edge.label
                ]
                from_node = candidate_nodes.get(edge.from_key)
                to_node = candidate_nodes.get(edge.to_key)
                if (
                    len(matching_edges) != 1
                    or from_node is None
                    or to_node is None
                    or len(from_node.kinds) != 1
                    or len(to_node.kinds) != 1
                ):
                    raise GraphPublishPartialError(
                        "publication readback mismatch"
                    )
                stored_edge = matching_edges[0]
                from_label = from_node.kinds[0]
                to_label = to_node.kinds[0]
                try:
                    same_properties = publish_properties_equal(
                        stored_edge.properties, edge.properties
                    )
                except GraphBoundaryError as exc:
                    raise GraphPublishPartialError(
                        "publication readback mismatch"
                    ) from exc
                if (
                    from_label != edge.from_label
                    or to_label != edge.to_label
                    or not same_properties
                ):
                    raise GraphPublishPartialError(
                        "publication readback mismatch"
                    )
                readback_edges.append(
                    PublishEdgeRecord(
                        from_label,
                        edge.from_key,
                        to_label,
                        edge.to_key,
                        edge.label,
                        dict(stored_edge.properties),
                    )
                )
            readback = publish_records_digest(
                request.graph_id, readback_nodes, readback_edges
            )
            if readback != request.content_digest:
                raise GraphPublishPartialError("publication readback mismatch")
            state.nodes = candidate_nodes
            state.edges = candidate_edges
            if missing_nodes or missing_edges:
                state.version += 1
            return PublishRecordsReceipt(
                graph_id=request.graph_id,
                content_digest=request.content_digest,
                readback_digest=readback,
                inserted_node_count=len(missing_nodes),
                inserted_edge_count=len(missing_edges),
                reused_node_count=reused_nodes,
                reused_edge_count=reused_edges,
            )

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


def _state_snapshot_version(state: _GraphState) -> str:
    """Mutation counter plus identity fingerprint; not a full graph dump."""

    digest = hashlib.sha256()
    digest.update(str(state.version).encode("ascii"))
    for node_id in sorted(state.nodes):
        digest.update(b"\0n")
        digest.update(node_id.encode("utf-8"))
    for edge_id in sorted(state.edges):
        digest.update(b"\0e")
        digest.update(edge_id.encode("utf-8"))
    return f"{state.version}:{digest.hexdigest()}"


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
