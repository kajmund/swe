"""Save, load, and combine ``swe.graph-state/1`` artifacts.

The artifact is the source of truth.  Load replays it into a fresh working
graph (A2).  Vendor mutate-replay (A1) runs only when the caller selects it
and never as a fallback.  This module does not open OverGraph or Traverse and
does not construct an adapter from a URL, path, or credential.
"""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Protocol

from swe.graph_boundary import (
    EdgeRecord,
    GraphMutation,
    GraphSnapshot,
    NodeRecord,
)

FORMAT = "swe.graph-state/1"
BACKEND_A2 = "A2"
BACKEND_A1 = "A1"

FORBIDDEN_KEYS = frozenset(
    {
        "answer",
        "answer_key",
        "answer_keys",
        "answers",
        "arm_output",
        "arm_outputs",
        "arm_score",
        "arm_scores",
        "coverage",
        "gold",
        "label",
        "labels",
        "prior_answer_is_evidence",
        "relevance",
        "relevance_regex",
        "relevant",
        "score",
        "scores",
    }
)
SEALED_TOKENS = ("b8a10c7c", "0d2401e0", "de675e37")
_SEALED_RE = re.compile("|".join(SEALED_TOKENS))
_PROVENANCE_FIELDS = ("source_id", "document_version", "locator", "content_hash")
_ARTIFACT_FIELDS = frozenset(
    {"collection", "edges", "fingerprint", "format", "graph_id", "nodes", "version"}
)
_COLLECTION_FIELDS = frozenset(
    {
        "base_sha256",
        "candidate_ids",
        "conflicts",
        "exclusions",
        "lineage",
        "provenance",
        "source_policy_version",
    }
)
_POLICY_FIELDS = frozenset(
    {"current_document_version", "current_version_precedence", "declarative"}
)
_PAYLOAD_SKIP = frozenset({"parents", "provenance"})


class GraphStateRejected(Exception):
    """Closed rejection.  ``code`` is safe to journal; the payload is not."""

    def __init__(self, code: str) -> None:
        super().__init__(code)
        self.code = code


@dataclass(frozen=True, slots=True)
class ArtifactDraft:
    """One canonical artifact and the bytes whose sha256 is ``digest``."""

    artifact: dict[str, Any]
    digest: str
    raw: bytes
    snapshot: GraphSnapshot


@dataclass(frozen=True, slots=True)
class StateOperationValue:
    """JSON result of persist, restore, or merge.  Replay returns these bytes."""

    graph_id: str
    digest: str
    artifact: Mapping[str, Any]
    fingerprint: str
    version: int
    node_count: int
    edge_count: int
    relation_kinds: tuple[str, ...]
    provenance_map: Mapping[str, Any]
    conflicts: tuple[Mapping[str, Any], ...]
    exclusions: tuple[Mapping[str, Any], ...]
    backend: str | None = None

    @property
    def returned_nodes(self) -> int:
        return self.node_count

    @property
    def pages(self) -> int:
        return 1

    def to_json(self) -> dict[str, Any]:
        return {
            "graph_id": self.graph_id,
            "digest": self.digest,
            "artifact": plain(self.artifact),
            "fingerprint": self.fingerprint,
            "version": self.version,
            "node_count": self.node_count,
            "edge_count": self.edge_count,
            "relation_kinds": list(self.relation_kinds),
            "provenance_map": plain(self.provenance_map),
            "conflicts": [plain(item) for item in self.conflicts],
            "exclusions": [plain(item) for item in self.exclusions],
            "backend": self.backend,
        }

    @classmethod
    def from_json(cls, value: object) -> StateOperationValue:
        if not isinstance(value, Mapping):
            raise GraphStateRejected("format")
        artifact = value.get("artifact")
        if not isinstance(artifact, Mapping):
            raise GraphStateRejected("format")
        kinds = value.get("relation_kinds")
        conflicts = value.get("conflicts")
        exclusions = value.get("exclusions")
        provenance_map = value.get("provenance_map")
        if not isinstance(kinds, Sequence) or isinstance(kinds, str):
            raise GraphStateRejected("format")
        if not isinstance(conflicts, Sequence) or isinstance(conflicts, str):
            raise GraphStateRejected("format")
        if not isinstance(exclusions, Sequence) or isinstance(exclusions, str):
            raise GraphStateRejected("format")
        if not isinstance(provenance_map, Mapping):
            raise GraphStateRejected("format")
        version = value.get("version")
        if isinstance(version, bool) or not isinstance(version, int):
            raise GraphStateRejected("version")
        return cls(
            graph_id=str(value.get("graph_id") or ""),
            digest=str(value.get("digest") or ""),
            artifact=plain(artifact),
            fingerprint=str(value.get("fingerprint") or ""),
            version=version,
            node_count=int(value.get("node_count") or 0),
            edge_count=int(value.get("edge_count") or 0),
            relation_kinds=tuple(str(kind) for kind in kinds),
            provenance_map=plain(provenance_map),
            conflicts=tuple(plain(item) for item in conflicts if isinstance(item, Mapping)),
            exclusions=tuple(plain(item) for item in exclusions if isinstance(item, Mapping)),
            backend=value.get("backend") if isinstance(value.get("backend"), str) else None,
        )


@dataclass(frozen=True, slots=True)
class PreparedRestore:
    graph_id: str
    backend: str
    draft: ArtifactDraft


class ArtifactStore(Protocol):
    """Host-supplied durable immutable artifact store for graph state v2.

    ``put_if_absent`` must be atomic and immutable: the same digest and bytes
    are idempotent, while different bytes under an existing digest fail closed.
    ``get`` returns ``None`` only when the digest is absent. The store is
    injected by the host; SWE keeps no implicit in-memory fallback for v2.
    """

    async def put_if_absent(self, digest: str, payload: bytes) -> None: ...

    async def get(self, digest: str) -> bytes | None: ...


class ContentAddressedStateStore:
    """Byte store keyed by digest.  A second put of the same bytes does not overwrite."""

    def __init__(self) -> None:
        self.records: dict[str, bytes] = {}
        self.puts: list[str] = []
        self.gets: list[str] = []

    def put_if_absent(self, digest: str, payload: bytes) -> None:
        current = self.records.get(digest)
        if current is None:
            self.records[digest] = payload
            self.puts.append(digest)
            return
        if current != payload:
            raise GraphStateRejected("digest_mismatch")

    def get(self, digest: str) -> bytes | None:
        self.gets.append(digest)
        return self.records.get(digest)


def parse_state_inputs(name: str, value: object) -> dict[str, Any]:
    """Freeze operation inputs.  Digest and policy checks happen later, before any write."""

    if not isinstance(value, Mapping):
        raise GraphStateRejected("format")
    body = plain(value)
    graph_id = body.get("graph_id")
    if not isinstance(graph_id, str) or not graph_id.strip():
        raise GraphStateRejected("format")
    if name == "graph.state.persist":
        if set(body) != {"graph_id"}:
            raise GraphStateRejected("format")
    elif name == "graph.state.restore":
        if set(body) - {"artifact", "backend", "digest", "graph_id"}:
            raise GraphStateRejected("format")
        digest = body.get("digest")
        if not isinstance(digest, str) or not digest.strip():
            raise GraphStateRejected("format")
    elif name == "graph.collections.merge":
        if set(body) - {"bases", "graph_id", "need_id", "policy", "question_id"}:
            raise GraphStateRejected("format")
    else:
        raise GraphStateRejected("format")
    return body


def plain(value: Any) -> Any:
    if isinstance(value, Mapping):
        return {str(key): plain(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [plain(item) for item in value]
    return value


def canonical_bytes(value: object) -> bytes:
    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
    ).encode("ascii")


def sha256_hex(value: object) -> str:
    payload = value if isinstance(value, bytes) else canonical_bytes(value)
    return hashlib.sha256(payload).hexdigest()


def candidate_id(
    source_id: str,
    document_version: str,
    locator: str,
    content_hash: str,
) -> str:
    raw = f"{source_id}|{document_version}|{locator}|{content_hash}"
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def reject_forbidden(value: object) -> None:
    if _forbidden(value):
        raise GraphStateRejected("forbidden")


def persist_snapshot(snapshot: GraphSnapshot) -> ArtifactDraft:
    """Build one ``swe.graph-state/1`` artifact.  Does not write it."""

    nodes = [_node_dict(node) for node in snapshot.nodes]
    edges = [_edge_dict(edge) for edge in snapshot.edges]
    reject_forbidden({"nodes": nodes, "edges": edges})
    records = [_candidate_record(node) for node in nodes]
    records = [record for record in records if record is not None]
    policy_versions = sorted(
        {
            record["source_policy_version"]
            for record in records
            if record["source_policy_version"]
        }
    )
    source_policy_version = policy_versions[0] if len(policy_versions) == 1 else ""
    provenance = [_public_provenance(record) for record in records]
    provenance.sort(key=_provenance_sort)
    candidate_ids = sorted({item["candidate_id"] for item in provenance})
    base_sha256 = sha256_hex(
        {
            "candidate_ids": candidate_ids,
            "provenance": provenance,
            "source_policy_version": source_policy_version,
        }
    )
    artifact = {
        "format": FORMAT,
        "graph_id": snapshot.graph_id,
        "version": snapshot.version,
        "fingerprint": snapshot.fingerprint,
        "nodes": nodes,
        "edges": edges,
        "collection": {
            "base_sha256": base_sha256,
            "candidate_ids": candidate_ids,
            "provenance": provenance,
            "source_policy_version": source_policy_version,
        },
    }
    reject_forbidden(artifact)
    _check_base(artifact)
    return _draft(artifact, snapshot)


def prepare_restore(inputs: Mapping[str, Any], store: ContentAddressedStateStore) -> PreparedRestore:
    graph_id = _text(inputs.get("graph_id"), "format")
    digest = _text(inputs.get("digest"), "digest_mismatch")
    backend = inputs.get("backend", BACKEND_A2)
    if backend not in {BACKEND_A1, BACKEND_A2}:
        raise GraphStateRejected("backend")
    artifact = _load_artifact(inputs.get("artifact"), digest, store)
    if str(artifact.get("graph_id") or "") != graph_id:
        raise GraphStateRejected("format")
    return PreparedRestore(
        graph_id=graph_id,
        backend=str(backend),
        draft=_validated_draft(artifact, digest),
    )


def prepare_merge(
    inputs: Mapping[str, Any],
    store: ContentAddressedStateStore,
) -> ArtifactDraft:
    _text(inputs.get("graph_id"), "format")
    question_id = _text(inputs.get("question_id"), "policy")
    need_id = _text(inputs.get("need_id"), "policy")
    reject_forbidden({"question_id": question_id, "need_id": need_id})
    policy = _policy(inputs.get("policy"))
    bases = inputs.get("bases")
    if isinstance(bases, str) or not isinstance(bases, Sequence) or len(bases) < 2:
        raise GraphStateRejected("missing")
    loaded: list[tuple[str, dict[str, Any]]] = []
    for item in bases:
        if not isinstance(item, Mapping):
            raise GraphStateRejected("format")
        digest = _text(item.get("digest"), "digest_mismatch")
        artifact = _load_artifact(item.get("artifact"), digest, store)
        draft = _validated_draft(artifact, digest)
        loaded.append((draft.digest, plain(draft.artifact)))
    loaded.sort(key=lambda item: item[0])
    return _merge_loaded(loaded, question_id=question_id, need_id=need_id, policy=policy)


def mutations_for(snapshot: GraphSnapshot) -> tuple[GraphMutation, ...]:
    """One bulk upsert list: every node, then every edge.  A1's only write shape."""

    mutations = [GraphMutation.upsert_node(node) for node in snapshot.nodes]
    mutations.extend(GraphMutation.upsert_edge(edge) for edge in snapshot.edges)
    return tuple(mutations)


def value_from_draft(
    draft: ArtifactDraft,
    *,
    graph_id: str | None = None,
    backend: str | None = None,
    provenance_map: Mapping[str, Any] | None = None,
    conflicts: Sequence[Mapping[str, Any]] = (),
    exclusions: Sequence[Mapping[str, Any]] = (),
) -> StateOperationValue:
    artifact = plain(draft.artifact)
    collection = artifact["collection"]
    kinds = tuple(sorted({edge["kind"] for edge in artifact["edges"]}))
    parents = list(collection.get("lineage", {}).get("parents", ()))
    provenance = provenance_map
    if provenance is None:
        provenance = {
            "parents": parents,
            "base_sha256": collection.get("base_sha256"),
        }
    merged_conflicts = tuple(plain(item) for item in conflicts) or tuple(
        plain(item) for item in collection.get("conflicts", ())
    )
    merged_exclusions = tuple(plain(item) for item in exclusions) or tuple(
        plain(item) for item in collection.get("exclusions", ())
    )
    return StateOperationValue(
        graph_id=graph_id or str(artifact["graph_id"]),
        digest=draft.digest,
        artifact=artifact,
        fingerprint=str(artifact["fingerprint"]),
        version=int(artifact["version"]),
        node_count=len(artifact["nodes"]),
        edge_count=len(artifact["edges"]),
        relation_kinds=kinds,
        provenance_map=plain(provenance),
        conflicts=merged_conflicts,
        exclusions=merged_exclusions,
        backend=backend,
    )


def project_snapshot(snapshot: GraphSnapshot, *, graph_id: str) -> GraphSnapshot:
    """Same nodes, edges, and version under ``graph_id`` so a staging id is not the fingerprint."""

    return GraphSnapshot(
        graph_id=graph_id,
        version=snapshot.version,
        nodes=snapshot.nodes,
        edges=snapshot.edges,
    )


def same_projection(left: GraphSnapshot, right: GraphSnapshot) -> bool:
    return (
        left.fingerprint == right.fingerprint
        and left.version == right.version
        and len(left.nodes) == len(right.nodes)
        and len(left.edges) == len(right.edges)
        and tuple(sorted(edge.kind for edge in left.edges))
        == tuple(sorted(edge.kind for edge in right.edges))
    )


GRAPH_STATE_PROJECTION_VERSION = "swe.graph.projection.v1"


def graph_state_projection(snapshot: GraphSnapshot) -> dict[str, Any]:
    """Pure deterministic lossless content projection of a ``GraphSnapshot``.

    Projection schema version is :data:`GRAPH_STATE_PROJECTION_VERSION`.
    The projection contains the exact raw ``graph_id``, nodes sorted by node
    id with their exact kinds and properties, and edges sorted by
    ``(source_id, target_id, kind, edge_id)`` with their exact endpoints,
    kind and properties.  String values (including locators and any locator
    stored in properties) are preserved exactly: no NFC/CRLF normalization is
    applied.  Canonical JSON serialization sorts object keys and ASCII-escapes
    non-ASCII code points while preserving every code point.

    Adapter-local ``GraphSnapshot.version`` is deliberately excluded: it is
    not a portable graph revision across fresh public adapters/boundaries over
    the same backend.  The digest verifies graph content, not mutation history;
    session and journal identity remain separate SWE lifecycle/replay bindings.
    """

    if not isinstance(snapshot, GraphSnapshot):
        raise TypeError("snapshot must be a GraphSnapshot")
    nodes = sorted(snapshot.nodes, key=lambda node: node.node_id)
    edges = sorted(
        snapshot.edges,
        key=lambda edge: (edge.source_id, edge.target_id, edge.kind, edge.edge_id),
    )
    return {
        "projection": GRAPH_STATE_PROJECTION_VERSION,
        "graph_id": snapshot.graph_id,
        "nodes": [_node_dict(node) for node in nodes],
        "edges": [_edge_dict(edge) for edge in edges],
    }


def graph_state_projection_digest(snapshot: GraphSnapshot) -> str:
    """SHA-256 of :func:`graph_state_projection` canonical lossless bytes.

    The digest is a stable pure-content identity: unchanged graph content
    observed through another public adapter or boundary over the same backend
    produces the same digest regardless of adapter-local snapshot version.
    The digest changes for any graph-id, node id/kind/property (including
    locator strings), edge endpoint/kind/property or added/removed record
    change.  It verifies content, not mutation history.  Callers compare it
    with the digest of a live ``GraphSnapshot`` obtained through the public
    graph boundary API; the projection version must match before comparing.
    """

    return sha256_hex(graph_state_projection(snapshot))


def _draft(artifact: dict[str, Any], snapshot: GraphSnapshot) -> ArtifactDraft:
    raw = canonical_bytes(artifact)
    digest = sha256_hex(raw)
    if artifact["fingerprint"] != snapshot.fingerprint:
        raise GraphStateRejected("fingerprint_mismatch")
    if artifact["version"] != snapshot.version or artifact["graph_id"] != snapshot.graph_id:
        raise GraphStateRejected("version")
    return ArtifactDraft(artifact=artifact, digest=digest, raw=raw, snapshot=snapshot)


def _validated_draft(artifact: Mapping[str, Any], digest: str) -> ArtifactDraft:
    reject_forbidden(artifact)
    if set(artifact) != _ARTIFACT_FIELDS or artifact.get("format") != FORMAT:
        raise GraphStateRejected("format")
    version = artifact.get("version")
    if isinstance(version, bool) or not isinstance(version, int) or version < 0:
        raise GraphStateRejected("version")
    graph_id = artifact.get("graph_id")
    fingerprint = artifact.get("fingerprint")
    if not isinstance(graph_id, str) or not graph_id.strip():
        raise GraphStateRejected("format")
    if not isinstance(fingerprint, str) or len(fingerprint) != 64:
        raise GraphStateRejected("fingerprint_mismatch")
    nodes = artifact.get("nodes")
    edges = artifact.get("edges")
    collection = artifact.get("collection")
    if not isinstance(nodes, list) or not isinstance(edges, list) or not isinstance(collection, Mapping):
        raise GraphStateRejected("format")
    if set(collection) - _COLLECTION_FIELDS:
        raise GraphStateRejected("format")
    for required in ("base_sha256", "candidate_ids", "provenance", "source_policy_version"):
        if required not in collection:
            raise GraphStateRejected("format")
    snapshot = _snapshot_from_artifact(graph_id, version, nodes, edges)
    if snapshot.fingerprint != fingerprint:
        raise GraphStateRejected("fingerprint_mismatch")
    body = plain(artifact)
    raw = canonical_bytes(body)
    if sha256_hex(raw) != digest:
        raise GraphStateRejected("digest_mismatch")
    _check_base(body)
    return ArtifactDraft(artifact=body, digest=digest, raw=raw, snapshot=snapshot)


def _check_base(artifact: dict[str, Any]) -> None:
    collection = artifact["collection"]
    provenance = collection.get("provenance")
    candidate_ids = collection.get("candidate_ids")
    if not isinstance(provenance, list) or not isinstance(candidate_ids, list):
        raise GraphStateRejected("format")
    public = []
    for item in provenance:
        if not isinstance(item, Mapping):
            raise GraphStateRejected("format")
        public.append(
            {
                "candidate_id": item.get("candidate_id"),
                "content_hash": item.get("content_hash"),
                "document_version": item.get("document_version"),
                "locator": item.get("locator"),
                "source_id": item.get("source_id"),
            }
        )
    expected = sha256_hex(
        {
            "candidate_ids": list(candidate_ids),
            "provenance": public,
            "source_policy_version": collection.get("source_policy_version"),
        }
    )
    if collection.get("base_sha256") != expected:
        raise GraphStateRejected("fingerprint_mismatch")


def _load_artifact(artifact: object, digest: str, store: ContentAddressedStateStore) -> dict[str, Any]:
    if artifact is None:
        raw = store.get(digest)
        if raw is None:
            raise GraphStateRejected("missing")
        try:
            loaded = json.loads(raw.decode("ascii"))
        except (UnicodeError, json.JSONDecodeError) as exc:
            raise GraphStateRejected("format") from exc
        if not isinstance(loaded, dict):
            raise GraphStateRejected("format")
        return loaded
    if not isinstance(artifact, Mapping):
        raise GraphStateRejected("format")
    return plain(artifact)


def _snapshot_from_artifact(
    graph_id: str,
    version: int,
    nodes: Sequence[object],
    edges: Sequence[object],
) -> GraphSnapshot:
    parsed_nodes: list[NodeRecord] = []
    seen_nodes: set[str] = set()
    for item in nodes:
        if not isinstance(item, Mapping):
            raise GraphStateRejected("format")
        node_id = item.get("id")
        if not isinstance(node_id, str) or not node_id.strip() or node_id in seen_nodes:
            raise GraphStateRejected("format")
        seen_nodes.add(node_id)
        kinds = item.get("kinds") or ()
        properties = item.get("properties") or {}
        if not isinstance(properties, Mapping) or isinstance(kinds, str) or not isinstance(kinds, Sequence):
            raise GraphStateRejected("format")
        parsed_nodes.append(
            NodeRecord(node_id=node_id, kinds=tuple(str(kind) for kind in kinds), properties=plain(properties))
        )
    parsed_nodes.sort(key=lambda node: node.node_id)
    parsed_edges: list[EdgeRecord] = []
    seen_edges: set[str] = set()
    for item in edges:
        if not isinstance(item, Mapping):
            raise GraphStateRejected("format")
        edge_id = item.get("id")
        source = item.get("source")
        target = item.get("target")
        kind = item.get("kind")
        properties = item.get("properties") or {}
        if not all(isinstance(part, str) and part.strip() for part in (edge_id, source, target, kind)):
            raise GraphStateRejected("format")
        if edge_id in seen_edges or not isinstance(properties, Mapping):
            raise GraphStateRejected("format")
        seen_edges.add(str(edge_id))
        parsed_edges.append(
            EdgeRecord(
                edge_id=str(edge_id),
                source_id=str(source),
                target_id=str(target),
                kind=str(kind),
                properties=plain(properties),
            )
        )
    parsed_edges.sort(key=lambda edge: (edge.source_id, edge.target_id, edge.kind, edge.edge_id))
    return GraphSnapshot(
        graph_id=graph_id,
        version=version,
        nodes=tuple(parsed_nodes),
        edges=tuple(parsed_edges),
    )


def _merge_loaded(
    loaded: Sequence[tuple[str, dict[str, Any]]],
    *,
    question_id: str,
    need_id: str,
    policy: Mapping[str, Any],
) -> ArtifactDraft:
    grouped: dict[str, list[dict[str, Any]]] = {}
    parent_rows = []
    edge_rows: list[dict[str, Any]] = []
    structural: dict[str, dict[str, Any]] = {}
    discovery_gaps: list[dict[str, Any]] = []
    for digest, artifact in loaded:
        collection = artifact["collection"]
        parent_rows.append({"base_sha256": collection["base_sha256"], "digest": digest})
        node_candidates: dict[str, str] = {}
        for node in artifact["nodes"]:
            record = _candidate_record(node, parent_digest=digest)
            if record is None:
                if _trust_plane(node) == "discovery":
                    discovery_gaps.append(
                        {
                            "candidate_id": str(node.get("id") or ""),
                            "kind": "discovery_exclusion",
                            "parent_digests": [digest],
                            "trust_plane": "discovery",
                        }
                    )
                    continue
                current = structural.get(node["id"])
                if current is None:
                    structural[node["id"]] = node
                elif _payload(current) != _payload(node):
                    structural[node["id"]] = {"_conflict": True, "nodes": [current, node]}
                continue
            node_candidates[node["id"]] = record["candidate_id"]
            grouped.setdefault(record["candidate_id"], []).append(record)
        for edge in artifact["edges"]:
            source = node_candidates.get(edge["source"], edge["source"])
            target = node_candidates.get(edge["target"], edge["target"])
            edge_rows.append(
                {
                    "source": source,
                    "target": target,
                    "kind": edge["kind"],
                    "payload": _payload(edge),
                    "parent_digest": digest,
                    "edge_id": edge["id"],
                }
            )
    explicit_conflicts = _explicit_id_conflicts(grouped)
    admitted: dict[str, dict[str, Any]] = {}
    conflicts: list[dict[str, Any]] = []
    exclusions: list[dict[str, Any]] = list(discovery_gaps)
    for candidate, records in sorted(grouped.items()):
        decision = _decide_candidate(candidate, records)
        if decision["admitted"] is not None:
            admitted[candidate] = decision["admitted"]
        conflicts.extend(decision["conflicts"])
        exclusions.extend(decision["exclusions"])
    conflicts.extend(explicit_conflicts)
    for node_id, node in list(structural.items()):
        if node.get("_conflict"):
            conflicts.append(
                {
                    "bodies": node["nodes"],
                    "candidate_id": node_id,
                    "kind": "candidate_conflict",
                    "parent_digests": [],
                }
            )
        else:
            admitted[node_id] = {
                "candidate_id": node_id,
                "node": node,
                "parents": [],
                "structural": True,
            }
    admitted, version_conflicts = _apply_version_policy(admitted, policy)
    conflicts.extend(version_conflicts)
    nodes, edges, edge_conflicts = _merge_edges(admitted, edge_rows)
    conflicts.extend(edge_conflicts)
    conflicts.sort(key=lambda item: canonical_bytes(item))
    exclusions.sort(key=lambda item: canonical_bytes(item))
    parent_rows.sort(key=lambda item: item["digest"])
    provenance = []
    for candidate, record in sorted(admitted.items()):
        if record.get("structural"):
            continue
        node = record["node"]
        props = node["properties"]
        provenance.append(
            {
                "candidate_id": candidate,
                "content_hash": props["content_hash"],
                "document_version": props["document_version"],
                "locator": props["locator"],
                "parent_digests": sorted(set(record["parents"])),
                "source_id": props["source_id"],
            }
        )
    provenance.sort(key=_provenance_sort)
    candidate_ids = sorted(item["candidate_id"] for item in provenance)
    policies = sorted(
        {
            str(artifact["collection"].get("source_policy_version") or "")
            for _, artifact in loaded
            if artifact["collection"].get("source_policy_version")
        }
    )
    source_policy_version = policies[0] if len(policies) == 1 else ""
    base_sha256 = sha256_hex(
        {
            "candidate_ids": candidate_ids,
            "provenance": [
                {key: item[key] for key in _PROVENANCE_FIELDS + ("candidate_id",)}
                for item in provenance
            ],
            "source_policy_version": source_policy_version,
        }
    )
    lineage = {
        "need_id": need_id,
        "parents": parent_rows,
        "question_id": question_id,
    }
    reject_forbidden(lineage)
    graph_id = "g-" + sha256_hex(
        {
            "need_id": need_id,
            "parents": [row["digest"] for row in parent_rows],
            "question_id": question_id,
        }
    )[:32]
    snapshot = _snapshot_from_parts(graph_id, nodes, edges)
    artifact = {
        "format": FORMAT,
        "graph_id": graph_id,
        "version": 1,
        "fingerprint": snapshot.fingerprint,
        "nodes": nodes,
        "edges": edges,
        "collection": {
            "base_sha256": base_sha256,
            "candidate_ids": candidate_ids,
            "conflicts": conflicts,
            "exclusions": exclusions,
            "lineage": lineage,
            "provenance": provenance,
            "source_policy_version": source_policy_version,
        },
    }
    reject_forbidden(artifact)
    _check_base(artifact)
    return _draft(artifact, snapshot)


def _decide_candidate(candidate: str, records: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    parents = sorted({str(record["parent_digest"]) for record in records})
    planes: set[str] = set()
    missing_plane = False
    for record in records:
        plane = record.get("trust_plane")
        if not isinstance(plane, str) or not plane.strip():
            missing_plane = True
            continue
        planes.add(plane)
    # An omitted plane is not admission.
    if missing_plane:
        return {
            "admitted": None,
            "conflicts": [],
            "exclusions": [
                {
                    "candidate_id": candidate,
                    "kind": "missing_trust_plane",
                    "parent_digests": parents,
                }
            ],
        }
    if planes == {"discovery"}:
        return {
            "admitted": None,
            "conflicts": [],
            "exclusions": [
                {
                    "candidate_id": candidate,
                    "kind": "discovery_exclusion",
                    "parent_digests": parents,
                    "trust_plane": "discovery",
                }
            ],
        }
    if len(planes) > 1:
        return {
            "admitted": None,
            "conflicts": [
                {
                    "bodies": [_body(record) for record in records],
                    "candidate_id": candidate,
                    "kind": "trust_conflict",
                    "parent_digests": parents,
                    "trust_planes": sorted(planes),
                }
            ],
            "exclusions": [],
        }
    hashes = {str(record["content_hash"]) for record in records}
    payloads = {
        canonical_bytes(_content_properties(record["node"])) for record in records
    }
    if len(hashes) > 1 or len(payloads) > 1:
        return {
            "admitted": None,
            "conflicts": [
                {
                    "bodies": [_body(record) for record in records],
                    "candidate_id": candidate,
                    "kind": "candidate_conflict",
                    "parent_digests": parents,
                }
            ],
            "exclusions": [],
        }
    chosen = min(records, key=lambda record: str(record["parent_digest"]))
    return {
        "admitted": {
            "candidate_id": candidate,
            "node": _renamed_node(chosen["node"], candidate),
            "parents": parents,
            "structural": False,
        },
        "conflicts": [],
        "exclusions": [],
    }


def _apply_version_policy(
    admitted: dict[str, dict[str, Any]],
    policy: Mapping[str, Any],
) -> tuple[dict[str, dict[str, Any]], list[dict[str, Any]]]:
    groups: dict[tuple[str, str], list[str]] = {}
    for candidate, record in admitted.items():
        if record.get("structural"):
            continue
        props = record["node"]["properties"]
        groups.setdefault((props["source_id"], props["locator"]), []).append(candidate)
    conflicts: list[dict[str, Any]] = []
    kept = dict(admitted)
    precedence = bool(policy.get("current_version_precedence"))
    current = policy.get("current_document_version")
    for (source_id, locator), candidates in sorted(groups.items()):
        versions = {kept[item]["node"]["properties"]["document_version"] for item in candidates}
        if len(versions) < 2:
            continue
        if precedence and isinstance(current, str):
            winners = [
                item
                for item in candidates
                if kept[item]["node"]["properties"]["document_version"] == current
            ]
            if len(winners) != 1:
                _quarantine_locator(kept, candidates, conflicts, source_id, locator)
                continue
            winner = winners[0]
            for item in candidates:
                if item == winner:
                    continue
                loser = kept.pop(item)
                props = loser["node"]["properties"]
                conflicts.append(
                    {
                        "candidate_id": item,
                        "document_version": props["document_version"],
                        "kind": "source_version_superseded",
                        "locator": props["locator"],
                        "parent_digests": list(loser["parents"]),
                        "source_id": source_id,
                        "winner_candidate_id": winner,
                    }
                )
            continue
        _quarantine_locator(kept, candidates, conflicts, source_id, locator)
    return kept, conflicts


def _quarantine_locator(
    kept: dict[str, dict[str, Any]],
    candidates: Sequence[str],
    conflicts: list[dict[str, Any]],
    source_id: str,
    locator: str,
) -> None:
    bodies = []
    parents: list[str] = []
    for item in candidates:
        record = kept.pop(item)
        bodies.append(_body_from_node(record["node"], record["parents"]))
        parents.extend(record["parents"])
    conflicts.append(
        {
            "bodies": bodies,
            "kind": "source_version_conflict",
            "locator": locator,
            "parent_digests": sorted(set(parents)),
            "source_id": source_id,
        }
    )
    conflicts.append(
        {
            "kind": "cross_version_locator_reuse",
            "locator": locator,
            "parent_digests": sorted(set(parents)),
            "source_id": source_id,
        }
    )


def _merge_edges(
    admitted: Mapping[str, Mapping[str, Any]],
    edge_rows: Sequence[Mapping[str, Any]],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    nodes = []
    for candidate, record in sorted(admitted.items()):
        node = dict(record["node"])
        node["id"] = candidate
        nodes.append(node)
    nodes.sort(key=lambda node: node["id"])
    admitted_ids = {node["id"] for node in nodes}
    grouped: dict[tuple[str, str, str], list[Mapping[str, Any]]] = {}
    for row in edge_rows:
        if row["source"] not in admitted_ids or row["target"] not in admitted_ids:
            continue
        if row["kind"] == "citation":
            payload = dict(row["payload"])
            payload.pop("support", None)
            payload.pop("label", None)
            row = {**row, "payload": payload}
        grouped.setdefault((row["source"], row["target"], row["kind"]), []).append(row)
    edges = []
    conflicts = []
    for key in sorted(grouped):
        rows = grouped[key]
        payloads = {canonical_bytes(row["payload"]) for row in rows}
        parents = sorted({str(row["parent_digest"]) for row in rows})
        if len(payloads) > 1:
            conflicts.append(
                {
                    "bodies": [
                        {
                            "edge_id": row["edge_id"],
                            "parent_digest": row["parent_digest"],
                            "payload": plain(row["payload"]),
                        }
                        for row in rows
                    ],
                    "kind": "edge_conflict",
                    "parent_digests": parents,
                    "source": key[0],
                    "target": key[1],
                    "edge_kind": key[2],
                }
            )
            continue
        provenance = sorted(
            (
                {"edge_id": row["edge_id"], "parent_digest": row["parent_digest"]}
                for row in rows
            ),
            key=lambda item: (item["parent_digest"], item["edge_id"]),
        )
        properties = dict(rows[0]["payload"])
        properties.pop("support", None)
        properties["provenance"] = provenance
        relation_id = hashlib.sha256(
            f"{key[0]}|{key[1]}|{key[2]}".encode("utf-8")
        ).hexdigest()
        edges.append(
            {
                "id": relation_id,
                "source": key[0],
                "target": key[1],
                "kind": key[2],
                "properties": properties,
            }
        )
    edges.sort(key=lambda edge: (edge["source"], edge["target"], edge["kind"], edge["id"]))
    return nodes, edges, conflicts


def _snapshot_from_parts(
    graph_id: str,
    nodes: Sequence[Mapping[str, Any]],
    edges: Sequence[Mapping[str, Any]],
) -> GraphSnapshot:
    return _snapshot_from_artifact(graph_id, 1, nodes, edges)


def _policy(value: object) -> Mapping[str, Any]:
    if not isinstance(value, Mapping) or set(value) - _POLICY_FIELDS:
        raise GraphStateRejected("policy")
    if value.get("declarative") is not True:
        raise GraphStateRejected("policy")
    precedence = value.get("current_version_precedence", False)
    if not isinstance(precedence, bool):
        raise GraphStateRejected("policy")
    current = value.get("current_document_version")
    if precedence and (not isinstance(current, str) or not current.strip()):
        raise GraphStateRejected("policy")
    if current is not None and not isinstance(current, str):
        raise GraphStateRejected("policy")
    return value


def _candidate_record(node: Mapping[str, Any], *, parent_digest: str | None = None) -> dict[str, Any] | None:
    properties = node.get("properties")
    if not isinstance(properties, Mapping):
        return None
    if not all(isinstance(properties.get(field), str) and str(properties.get(field)).strip() for field in _PROVENANCE_FIELDS):
        return None
    source_id = str(properties["source_id"])
    document_version = str(properties["document_version"])
    locator = str(properties["locator"])
    content_hash = str(properties["content_hash"])
    explicit = properties.get("candidate_id")
    computed = candidate_id(source_id, document_version, locator, content_hash)
    explicit_id = explicit.strip() if isinstance(explicit, str) else ""
    # Design B: trust_plane is mandatory. Do not fill an omission with admitted.
    trust = _trust_plane(node) or None
    policy_version = properties.get("source_policy_version", "")
    if not isinstance(policy_version, str):
        policy_version = ""
    return {
        "candidate_id": computed,
        "content_hash": content_hash,
        "explicit_candidate_id": explicit_id,
        "document_version": document_version,
        "locator": locator,
        "node": plain(node),
        "parent_digest": parent_digest or "",
        "source_id": source_id,
        "source_policy_version": policy_version,
        "trust_plane": trust,
    }


def _public_provenance(record: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "candidate_id": record["candidate_id"],
        "content_hash": record["content_hash"],
        "document_version": record["document_version"],
        "locator": record["locator"],
        "source_id": record["source_id"],
    }


def _provenance_sort(item: Mapping[str, Any]) -> tuple[str, ...]:
    return tuple(str(item.get(field) or "") for field in ("candidate_id", *_PROVENANCE_FIELDS))


def _body(record: Mapping[str, Any]) -> dict[str, Any]:
    return _body_from_node(record["node"], [str(record["parent_digest"])])


def _body_from_node(node: Mapping[str, Any], parents: Sequence[str]) -> dict[str, Any]:
    properties = plain(node.get("properties") or {})
    return {
        "content_hash": properties.get("content_hash"),
        "document_version": properties.get("document_version"),
        "locator": properties.get("locator"),
        "node_id": node.get("id"),
        "parent_digests": sorted({digest for digest in parents if digest}),
        "properties": properties,
        "source_id": properties.get("source_id"),
    }


def _renamed_node(node: Mapping[str, Any], node_id: str) -> dict[str, Any]:
    renamed = plain(node)
    renamed["id"] = node_id
    properties = dict(renamed.get("properties") or {})
    properties.pop("label", None)
    properties.pop("support", None)
    properties["candidate_id"] = node_id
    renamed["properties"] = properties
    return renamed


def _payload(node_or_edge: Mapping[str, Any]) -> dict[str, Any]:
    properties = plain(node_or_edge.get("properties") or {})
    return {key: value for key, value in properties.items() if key not in _PAYLOAD_SKIP}


def _node_dict(node: NodeRecord) -> dict[str, Any]:
    return {"id": node.node_id, "kinds": list(node.kinds), "properties": plain(node.properties)}


def _edge_dict(edge: EdgeRecord) -> dict[str, Any]:
    return {
        "id": edge.edge_id,
        "kind": edge.kind,
        "properties": plain(edge.properties),
        "source": edge.source_id,
        "target": edge.target_id,
    }


def _text(value: object, code: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise GraphStateRejected(code)
    return value


def _trust_plane(node: Mapping[str, Any]) -> str:
    """Return the plane token, or empty when the plane is absent.

    Padded or capitalized discovery is still discovery. Any other omitted,
    blank, or non-string plane stays empty and is not rewritten to admitted.
    """

    properties = node.get("properties")
    if not isinstance(properties, Mapping):
        return ""
    trust = properties.get("trust_plane")
    if not isinstance(trust, str):
        return ""
    stripped = trust.strip()
    if not stripped:
        return ""
    if stripped.casefold() == "discovery":
        return "discovery"
    return stripped


def _content_properties(node: Mapping[str, Any]) -> dict[str, Any]:
    properties = plain(node.get("properties") or {})
    properties.pop("candidate_id", None)
    return properties


def _explicit_id_conflicts(
    grouped: dict[str, list[dict[str, Any]]],
) -> list[dict[str, Any]]:
    """Same forged id, different content hashes: quarantine, do not admit."""

    by_explicit: dict[str, list[dict[str, Any]]] = {}
    for records in grouped.values():
        for record in records:
            explicit = record.get("explicit_candidate_id")
            if (
                isinstance(explicit, str)
                and explicit
                and explicit != record["candidate_id"]
            ):
                by_explicit.setdefault(explicit, []).append(record)
    conflicts: list[dict[str, Any]] = []
    dropped: set[int] = set()
    for explicit, records in by_explicit.items():
        hashes = {str(record["content_hash"]) for record in records}
        if len(records) < 2 or len(hashes) < 2:
            continue
        parents = sorted(
            {
                str(record["parent_digest"])
                for record in records
                if record.get("parent_digest")
            }
        )
        conflicts.append(
            {
                "bodies": [_body(record) for record in records],
                "candidate_id": explicit,
                "kind": "candidate_conflict",
                "parent_digests": parents,
            }
        )
        dropped.update(id(record) for record in records)
    if dropped:
        for formula, records in list(grouped.items()):
            remain = [record for record in records if id(record) not in dropped]
            if remain:
                grouped[formula] = remain
            else:
                del grouped[formula]
    return conflicts


def _forbidden(value: object, *, key: str | None = None) -> bool:
    if key in FORBIDDEN_KEYS:
        return True
    if isinstance(value, str):
        if value == "G1" or value in SEALED_TOKENS:
            return True
        return _SEALED_RE.search(value) is not None
    if isinstance(value, Mapping):
        return any(_forbidden(item, key=str(name)) for name, item in value.items())
    if isinstance(value, (list, tuple)):
        return any(_forbidden(item) for item in value)
    return False
