"""Test-only host-supplied durable artifact store and process-restart stub.

This module is not imported by ``swe``. It proves the v2 graph state reference
contract across process restart: deterministic lossless artifact bytes are
written to an immutable file-backed content-addressed store, and a fresh
process restores a real Traverse graph from only the reference and the durable
store. The stub
fsyncs file bytes and publishes atomically with a hard link; it does not fsync
the directory entry, so it demonstrates process-restart persistence and
concurrent atomic publish, not power-loss durability.
"""

from __future__ import annotations

import asyncio
import json
import os
import sys
import tempfile
from pathlib import Path
from typing import Any

from swe.graph_boundary import (
    EdgePattern,
    EdgeRecord,
    GraphBoundary,
    GraphMutation,
    NodePattern,
    NodeRecord,
)
from swe.graph_operation import (
    GraphOperationRunner,
    MemoryOperationJournal,
    OperationEnvelope,
    STATE_FORMAT,
    STATE_VERSION,
    GraphStateArtifactReference,
)
from swe.traverse_host import TraverseGraphAdapter, TraverseServer, find_traverse_server


class FileArtifactStore:
    """Atomic immutable content-addressed store backed by one directory."""

    def __init__(self, root: str | Path) -> None:
        self.root = Path(root)

    async def put_if_absent(self, digest: str, payload: bytes) -> None:
        if not isinstance(digest, str) or not digest:
            raise ValueError("digest must be a non-empty string")
        if not isinstance(payload, bytes):
            raise TypeError("artifact payload must be bytes")
        await asyncio.to_thread(self._put_sync, digest, payload)

    async def get(self, digest: str) -> bytes | None:
        return await asyncio.to_thread(self._get_sync, digest)

    def _put_sync(self, digest: str, payload: bytes) -> None:
        self.root.mkdir(parents=True, exist_ok=True)
        target = self.root / digest
        try:
            existing = target.read_bytes()
        except FileNotFoundError:
            existing = None
        if existing is not None:
            if existing != payload:
                raise ValueError("artifact digest conflict")
            return
        fd, temporary_name = tempfile.mkstemp(dir=self.root, prefix=".tmp-")
        temporary = Path(temporary_name)
        try:
            with os.fdopen(fd, "wb") as handle:
                handle.write(payload)
                handle.flush()
                os.fsync(handle.fileno())
            try:
                os.link(temporary, target)
            except FileExistsError:
                pass
        finally:
            try:
                temporary.unlink()
            except FileNotFoundError:
                pass
        final = target.read_bytes()
        if final != payload:
            raise ValueError("artifact digest conflict")

    def _get_sync(self, digest: str) -> bytes | None:
        target = self.root / digest
        try:
            return target.read_bytes()
        except FileNotFoundError:
            return None


def sample_nodes() -> list[NodeRecord]:
    return [
        NodeRecord("n1", ("Record",), {"label": "alpha", "count": 1}),
        NodeRecord("n2", ("Record",), {"label": "beta", "count": 2}),
    ]


def sample_edges() -> list[EdgeRecord]:
    return [EdgeRecord("e1", "n1", "n2", "LINKS", {"weight": 1})]


def sample_mutations() -> list[GraphMutation]:
    return [GraphMutation.upsert_node(node) for node in sample_nodes()] + [
        GraphMutation.upsert_edge(edge) for edge in sample_edges()
    ]


def _boundary_and_server() -> tuple[TraverseServer, GraphBoundary]:
    binary = find_traverse_server()
    if binary is None:
        raise RuntimeError("traverse-server 0.9.2 vendor binary is not installed")
    server = TraverseServer(binary=binary, memory_limit="256MB")
    server.start()
    return server, GraphBoundary(TraverseGraphAdapter(server.client))


def _snapshot_json(snapshot: Any) -> dict[str, Any]:
    return {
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


async def _write_phase(store_dir: Path, out_path: Path) -> None:
    server, boundary = _boundary_and_server()
    try:
        await boundary.open_graph("scratch-state")
        await boundary.mutate(*sample_mutations())
        store = FileArtifactStore(store_dir)
        runner = GraphOperationRunner(
            boundary,
            journal=MemoryOperationJournal(),
            authorized_scopes=frozenset({"scope"}),
            artifact_store=store,
        )
        persisted = await runner.execute(
            OperationEnvelope.graph_persist_state_v2(
                {"graph_id": "scratch-state"},
                auth_scope="scope",
                run_id="restart-write",
                invocation_id="persist-1",
            )
        )
        result = persisted.value
        out_path.write_text(
            json.dumps(
                {
                    "graph_id": result.graph_id,
                    "reference": result.reference.to_json(),
                    "node_count": result.node_count,
                    "edge_count": result.edge_count,
                    "state_version": result.state_version,
                },
                sort_keys=True,
            ),
            encoding="utf-8",
        )
    finally:
        server.stop()


async def _read_phase(store_dir: Path, reference_path: Path, out_path: Path) -> None:
    written = json.loads(reference_path.read_text(encoding="utf-8"))
    reference = GraphStateArtifactReference.from_json(written["reference"])
    server, boundary = _boundary_and_server()
    try:
        await boundary.open_graph(written["graph_id"])
        store = FileArtifactStore(store_dir)
        runner = GraphOperationRunner(
            boundary,
            journal=MemoryOperationJournal(),
            authorized_scopes=frozenset({"scope"}),
            artifact_store=store,
        )
        restored = await runner.execute(
            OperationEnvelope.graph_restore_state_v2(
                {"graph_id": written["graph_id"], "reference": reference.to_json()},
                auth_scope="scope",
                run_id="restart-read",
                invocation_id="restore-1",
            )
        )
        snapshot = await boundary.snapshot()
        result = restored.value
        out_path.write_text(
            json.dumps(
                {
                    "graph_id": result.graph_id,
                    "reference": result.reference.to_json(),
                    "applied": result.applied,
                    "node_count": result.node_count,
                    "edge_count": result.edge_count,
                    "backend": result.backend,
                    "snapshot": _snapshot_json(snapshot),
                },
                sort_keys=True,
            ),
            encoding="utf-8",
        )
    finally:
        server.stop()


def main(argv: list[str]) -> int:
    if len(argv) < 2 or argv[1] not in {"write", "read"}:
        print(
            "usage: swe_artifact_store_stub.py write STORE_DIR OUT_JSON | "
            "read STORE_DIR REFERENCE_JSON OUT_JSON",
            file=sys.stderr,
        )
        return 2
    if argv[1] == "write":
        if len(argv) != 4:
            return 2
        asyncio.run(_write_phase(Path(argv[2]), Path(argv[3])))
        return 0
    if len(argv) != 5:
        return 2
    asyncio.run(_read_phase(Path(argv[2]), Path(argv[3]), Path(argv[4])))
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
