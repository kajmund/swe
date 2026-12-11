"""Test-only host-supplied durable ``GraphAdapter`` backed by a JSON file.

This module is not imported by ``swe``.  It proves the public boundary's
host-supplied adapter path: the host composes its own durable adapter (here a
small file-backed stub) and injects it into ``GraphBoundary``; ``swe`` imports
neither OverGraph nor Traverse.

It also carries the 8-node/7-relation scratch operational fixture and a tiny
CLI driver so one phase can persist in one process and the next phase can read
the same file in a fresh process.
"""

from __future__ import annotations

import asyncio
import json
import sys
from pathlib import Path
from typing import Any

from swe.canonicalize import canonical_json_bytes
from swe.graph_boundary import (
    MAX_DEPTH,
    EdgePattern,
    EdgeRecord,
    GraphBoundary,
    GraphCapabilities,
    GraphMutation,
    GraphSession,
    GraphSnapshot,
    InMemoryGraphAdapter,
    NodePattern,
    NodeRecord,
    Page,
    ProvenanceEnvelope,
    Subgraph,
)
from swe.graph_operation import (
    GraphOperationRunner,
    MemoryOperationJournal,
    OperationEnvelope,
)
from swe.runtime_thaw import thaw_json

SCRATCH_PREFIX = "scratch-"
EXPECTED_SCRATCH_DIGEST = (
    "22546ff3d8536b7c0f83ec0693f3ebcf707347697e0e257122d4d7357cef04cc"
)


def _node(node_id: str, kinds: tuple[str, ...], **props: object) -> NodeRecord:
    properties: dict[str, object] = {"record_id": node_id, "scratch": True}
    properties.update(props)
    return NodeRecord(node_id=node_id, kinds=kinds, properties=properties)


def scratch_nodes() -> list[NodeRecord]:
    return [
        _node(
            SCRATCH_PREFIX + "h1",
            ("Hypothesis",),
            statement="The public operation layer persists an operational record.",
            status="open",
            priority="high",
            language="en",
        ),
        _node(
            SCRATCH_PREFIX + "h2",
            ("Hypothesis",),
            statement="The token-unit count of a restored record equals a file read.",
            status="open",
            priority="medium",
            language="en",
        ),
        _node(
            SCRATCH_PREFIX + "r1",
            ("Result",),
            hypothesis_id=SCRATCH_PREFIX + "h1",
            metric="quality",
            value=0.87,
            n=5,
            status="confirmed",
        ),
        _node(
            SCRATCH_PREFIX + "r2",
            ("Result",),
            hypothesis_id=SCRATCH_PREFIX + "h2",
            metric="token_equality",
            value=True,
            n=1,
            status="provisional",
        ),
        _node(
            SCRATCH_PREFIX + "d1",
            ("OperationalDecision",),
            decision="integrate only on measured quality, then speed, then cost",
            rationale="d-cost-priority",
            decided_at="2026-12-11T00:00:00Z",
        ),
        _node(
            SCRATCH_PREFIX + "d2",
            ("OperationalDecision",),
            decision="name missing operations instead of inventing an API",
            rationale="prereg item 3",
            decided_at="2026-12-11T00:00:00Z",
        ),
        _node(
            SCRATCH_PREFIX + "b1",
            ("Blocker",),
            blocker="no versioned persist/restore operation at f9eda4f",
            severity="high",
            status="open",
        ),
        _node(
            SCRATCH_PREFIX + "b2",
            ("Blocker",),
            blocker="in-memory adapter does not survive a process boundary",
            severity="medium",
            status="open",
        ),
    ]


def scratch_edges() -> list[EdgeRecord]:
    h1, h2 = SCRATCH_PREFIX + "h1", SCRATCH_PREFIX + "h2"
    r1, r2 = SCRATCH_PREFIX + "r1", SCRATCH_PREFIX + "r2"
    d1, d2 = SCRATCH_PREFIX + "d1", SCRATCH_PREFIX + "d2"
    b1, b2 = SCRATCH_PREFIX + "b1", SCRATCH_PREFIX + "b2"

    def edge(
        edge_id: str, source: str, target: str, kind: str, **props: object
    ) -> EdgeRecord:
        return EdgeRecord(
            edge_id=edge_id,
            source_id=source,
            target_id=target,
            kind=kind,
            properties={"scratch": True, **props},
        )

    return [
        edge(SCRATCH_PREFIX + "e1", r1, h1, "supports"),
        edge(SCRATCH_PREFIX + "e2", r2, h2, "supports"),
        edge(SCRATCH_PREFIX + "e3", d1, h1, "decides_on"),
        edge(SCRATCH_PREFIX + "e4", d2, h2, "decides_on"),
        edge(SCRATCH_PREFIX + "e5", b1, h1, "blocks"),
        edge(SCRATCH_PREFIX + "e6", b2, h2, "blocks"),
        edge(SCRATCH_PREFIX + "e7", h2, h1, "relates_to", weight=0.5),
    ]


def scratch_mutations() -> list[GraphMutation]:
    return [GraphMutation.upsert_node(node) for node in scratch_nodes()] + [
        GraphMutation.upsert_edge(edge) for edge in scratch_edges()
    ]


class DurableJsonGraphAdapter:
    """A host-composed durable adapter: full graph protocol over one JSON file.

    It is deliberately a stub, not a second operational store: it exports only
    what the host injected into the boundary and survives a process boundary so
    a fresh process can prove the durable path.
    """

    def __init__(self, path: str | Path) -> None:
        self._path = Path(path)
        self._inner = InMemoryGraphAdapter()
        self._capabilities = GraphCapabilities.full()
        self._graph_id: str | None = None

    @property
    def name(self) -> str:
        return "durable-json-stub"

    @property
    def capabilities(self) -> GraphCapabilities:
        return self._capabilities

    async def open(self, graph_id: str) -> GraphSession:
        self._inner = InMemoryGraphAdapter()
        session = await self._inner.open(graph_id)
        self._graph_id = graph_id
        payload = self._load()
        if payload:
            nodes = [
                NodeRecord(
                    node_id=item["id"],
                    kinds=tuple(item["kinds"]),
                    properties=item["properties"],
                )
                for item in payload.get("nodes", ())
            ]
            edges = [
                EdgeRecord(
                    edge_id=item["id"],
                    source_id=item["source"],
                    target_id=item["target"],
                    kind=item["kind"],
                    properties=item["properties"],
                )
                for item in payload.get("edges", ())
            ]
            mutations = [GraphMutation.upsert_node(node) for node in nodes] + [
                GraphMutation.upsert_edge(edge) for edge in edges
            ]
            if mutations:
                await self._inner.mutate(mutations)
        snapshot = await self._inner.snapshot()
        return GraphSession(
            graph_id=graph_id,
            version=max(session.version, snapshot.version),
            capabilities=self._capabilities,
        )

    async def query_nodes(
        self, pattern: NodePattern, *, limit: int = 100, cursor: str | None = None
    ) -> Page[NodeRecord]:
        return await self._inner.query_nodes(pattern, limit=limit, cursor=cursor)

    async def query_edges(
        self, pattern: EdgePattern, *, limit: int = 100, cursor: str | None = None
    ) -> Page[EdgeRecord]:
        return await self._inner.query_edges(pattern, limit=limit, cursor=cursor)

    async def traverse(
        self,
        start_ids: Any,
        edge_pattern: EdgePattern,
        node_pattern: NodePattern,
        *,
        max_depth: int = 1,
        limit: int = 100,
        cursor: str | None = None,
    ) -> Page[Any]:
        return await self._inner.traverse(
            start_ids,
            edge_pattern,
            node_pattern,
            max_depth=max_depth,
            limit=limit,
            cursor=cursor,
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
    ) -> Page[Any]:
        return await self._inner.paths(
            source_id,
            target_id,
            edge_pattern,
            node_pattern,
            max_depth=max_depth,
            limit=limit,
            cursor=cursor,
        )

    async def subgraph(
        self,
        seed_ids: Any,
        edge_pattern: EdgePattern,
        node_pattern: NodePattern,
        *,
        max_depth: int = 1,
        limit: int = 100,
        cursor: str | None = None,
    ) -> Subgraph:
        return await self._inner.subgraph(
            seed_ids,
            edge_pattern,
            node_pattern,
            max_depth=max_depth,
            limit=limit,
            cursor=cursor,
        )

    async def mutate(
        self,
        mutations: Any,
        *,
        provenance: ProvenanceEnvelope | None = None,
    ) -> Any:
        result = await self._inner.mutate(mutations, provenance=provenance)
        await self._dump()
        return result

    async def snapshot(self) -> GraphSnapshot:
        return await self._inner.snapshot()

    def _load(self) -> dict[str, Any] | None:
        if not self._path.exists():
            return None
        return json.loads(self._path.read_text(encoding="utf-8"))

    async def _dump(self) -> None:
        snapshot = await self._inner.snapshot()
        payload = {
            "graph_id": self._graph_id,
            "nodes": [
                {
                    "id": node.node_id,
                    "kinds": list(node.kinds),
                    "properties": dict(node.properties),
                }
                for node in snapshot.nodes
            ],
            "edges": [
                {
                    "id": edge.edge_id,
                    "source": edge.source_id,
                    "target": edge.target_id,
                    "kind": edge.kind,
                    "properties": dict(edge.properties),
                }
                for edge in snapshot.edges
            ],
        }
        self._path.parent.mkdir(parents=True, exist_ok=True)
        temporary = self._path.with_name(self._path.name + ".tmp")
        temporary.write_bytes(canonical_json_bytes(payload))
        temporary.replace(self._path)


async def _writer(db_path: Path) -> dict[str, Any]:
    source = GraphBoundary(InMemoryGraphAdapter())
    await source.open_graph("scratch-state")
    await source.mutate(*scratch_mutations())
    journal = MemoryOperationJournal()
    source_runner = GraphOperationRunner(
        source,
        journal=journal,
        authorized_scopes=frozenset({"scope"}),
    )
    persisted = await source_runner.execute(
        OperationEnvelope.graph_persist_state(
            {"graph_id": "scratch-state"},
            auth_scope="scope",
            run_id="durable-write",
            invocation_id="persist-source",
        )
    )

    durable = DurableJsonGraphAdapter(db_path)
    target = GraphBoundary(durable)
    await target.open_graph("scratch-state")
    restore_runner = GraphOperationRunner(
        target,
        journal=journal,
        authorized_scopes=frozenset({"scope"}),
    )
    restored = await restore_runner.execute(
        OperationEnvelope.graph_restore_state(
            {
                "graph_id": "scratch-state",
                "digest": persisted.value.digest,
                "backend": "durable-json-stub",
                "artifact": persisted.value.artifact,
            },
            auth_scope="scope",
            run_id="durable-write",
            invocation_id="restore-durable",
        )
    )
    return {
        "persist_digest": persisted.value.digest,
        "restore_digest": restored.value.digest,
        "applied": restored.value.applied,
        "node_count": restored.value.node_count,
        "edge_count": restored.value.edge_count,
    }


async def _reader(db_path: Path) -> dict[str, Any]:
    durable = DurableJsonGraphAdapter(db_path)
    boundary = GraphBoundary(durable)
    await boundary.open_graph("scratch-state")
    runner = GraphOperationRunner(
        boundary,
        journal=MemoryOperationJournal(),
        authorized_scopes=frozenset({"scope"}),
    )
    persisted = await runner.execute(
        OperationEnvelope.graph_persist_state(
            {"graph_id": "scratch-state"},
            auth_scope="scope",
            run_id="durable-read",
            invocation_id="persist-fresh-process",
        )
    )
    return {
        "digest": persisted.value.digest,
        "node_count": persisted.value.node_count,
        "edge_count": persisted.value.edge_count,
        "artifact": persisted.value.artifact,
    }


def main(argv: list[str]) -> int:
    if len(argv) != 4 or argv[1] not in {"write", "read"}:
        print("usage: swe_graph_state_stub.py {write|read} DB_PATH OUT_JSON", file=sys.stderr)
        return 2
    mode, db_path, out_path = argv[1], Path(argv[2]), Path(argv[3])
    outcome = asyncio.run(_writer(db_path) if mode == "write" else _reader(db_path))
    out_path.write_text(
        json.dumps(thaw_json(outcome), sort_keys=True), encoding="utf-8"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
