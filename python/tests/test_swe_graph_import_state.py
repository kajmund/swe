"""Verified additive ``graph.import_state.v1`` contract over real Traverse.

Two exact source references from separate run workspaces are imported into a
new run-scoped destination without overwriting or deleting destination state.
Overlap is exact-lossless deduplicated; conflicts fail closed before mutation;
the preflight/mutate/readback window is protected by the backend-resident
exclusive mutation lease. No network or paid call is involved.
"""

from __future__ import annotations

import asyncio
import json
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest

from swe.budget import BudgetRequest, RuntimeBudget
from swe.graph_boundary import (
    EdgeRecord,
    GraphBoundary,
    GraphCapabilities,
    GraphMutation,
    GraphMutationConflictError,
    InMemoryGraphAdapter,
    NodeRecord,
)
from swe.graph_operation import (
    GraphOperationRunner,
    GraphStateArtifactReference,
    MemoryOperationJournal,
    OperationArtifactError,
    OperationBudget,
    OperationCapabilityError,
    OperationEnvelope,
    OperationImportConflictError,
    OperationImportMutationError,
    OperationInputError,
    OperationReplayError,
    STATE_FORMAT,
    STATE_VERSION,
)
from swe.state_session import StateSessionError
from swe.traverse_host import TraverseGraphAdapter, TraverseServer, find_traverse_server


@pytest.fixture()
def traverse_server() -> TraverseServer:
    binary = find_traverse_server()
    if binary is None:
        pytest.skip("traverse-server 0.9.2 vendor binary is not installed")
    with TraverseServer(binary=binary, memory_limit="256MB") as server:
        yield server


class _Ledger:
    def __init__(self) -> None:
        self.next_id = 0
        self.reserve_calls: list[dict[str, Any]] = []
        self.settle_calls: list[dict[str, Any]] = []
        self.release_calls: list[dict[str, Any]] = []

    def reserve(self, *, run_id: str, account: str, amount_milli: int, key: str) -> int:
        self.next_id += 1
        self.reserve_calls.append(
            {"id": self.next_id, "run_id": run_id, "account": account, "amount_milli": amount_milli, "key": key}
        )
        return self.next_id

    def settle(self, *, reservation_id: int, spent_milli: int, key: str) -> None:
        self.settle_calls.append({"id": reservation_id, "spent_milli": spent_milli, "key": key})

    def release(self, *, reservation_id: int, key: str) -> None:
        self.release_calls.append({"id": reservation_id, "key": key})

    def lookup(self, *, key: str) -> dict[str, Any] | None:
        return None

    def balance(self, *, account: str) -> dict[str, int]:
        del account
        return {"allocated_milli": 1000, "spent_milli": 0, "reserved_milli": 0}

    def events(self) -> list[dict[str, Any]]:
        return []


class _Policy:
    def reserve(self, request: BudgetRequest) -> int:
        del request
        return 10

    def settle(self, request: BudgetRequest, outcome: Any) -> int:
        del request, outcome
        return 10


def _budget() -> tuple[RuntimeBudget, _Ledger]:
    ledger = _Ledger()
    return RuntimeBudget(ledger, _Policy(), account="host"), ledger


class _Store:
    def __init__(self) -> None:
        self.data: dict[str, bytes] = {}
        self.gets: list[str] = []
        self.puts: list[str] = []

    async def put_if_absent(self, digest: str, payload: bytes) -> None:
        if digest in self.data and self.data[digest] != payload:
            raise ValueError("artifact digest conflict")
        self.data[digest] = payload
        self.puts.append(digest)

    async def get(self, digest: str) -> bytes | None:
        self.gets.append(digest)
        return self.data.get(digest)


def _runner(
    boundary: GraphBoundary,
    store: Any,
    *,
    journal: MemoryOperationJournal | None = None,
    budget: RuntimeBudget | None = None,
) -> GraphOperationRunner:
    runtime_budget = budget if budget is not None else _budget()[0]
    return GraphOperationRunner(
        boundary,
        journal=journal if journal is not None else MemoryOperationJournal(),
        authorized_scopes={"scope"},
        budget=runtime_budget,
        artifact_store=store,
    )


def _mutations(nodes: list[NodeRecord], edges: list[EdgeRecord]) -> list[GraphMutation]:
    return [GraphMutation.upsert_node(node) for node in nodes] + [
        GraphMutation.upsert_edge(edge) for edge in edges
    ]


async def _persist(
    server: TraverseServer,
    store: _Store,
    graph_id: str,
    nodes: list[NodeRecord],
    edges: list[EdgeRecord],
) -> GraphStateArtifactReference:
    boundary = GraphBoundary(TraverseGraphAdapter(server.client))
    await boundary.open_graph(graph_id)
    if nodes or edges:
        await boundary.mutate(*_mutations(nodes, edges))
    result = await _runner(boundary, store).execute(
        OperationEnvelope.graph_persist_state_v2(
            {"graph_id": graph_id},
            auth_scope="scope",
            run_id=f"persist-{graph_id}",
            invocation_id="persist-1",
            budget=OperationBudget(account="host"),
        )
    )
    return result.value.reference


def _import_envelope(
    graph_id: str,
    references: list[GraphStateArtifactReference] | list[dict[str, Any]],
    *,
    run_id: str = "dest-run",
    invocation_id: str = "import-1",
) -> OperationEnvelope:
    return OperationEnvelope.graph_import_state(
        {
            "graph_id": graph_id,
            "sources": [
                ref.to_json() if isinstance(ref, GraphStateArtifactReference) else ref
                for ref in references
            ],
        },
        auth_scope="scope",
        run_id=run_id,
        invocation_id=invocation_id,
        budget=OperationBudget(account="host"),
    )


def _snapshot_map(snapshot: Any) -> tuple[dict[str, dict[str, Any]], dict[str, dict[str, Any]]]:
    nodes = {
        node.node_id: {
            "kinds": list(node.kinds),
            "properties": dict(node.properties),
        }
        for node in snapshot.nodes
    }
    edges = {
        edge.edge_id: {
            "source": edge.source_id,
            "target": edge.target_id,
            "kind": edge.kind,
            "properties": dict(edge.properties),
        }
        for edge in snapshot.edges
    }
    return nodes, edges


async def _journal_events(journal: MemoryOperationJournal) -> list[dict[str, Any]]:
    events: list[dict[str, Any]] = []
    for key in journal.keys():
        events.extend(await journal.events(key))
    return events


@pytest.mark.asyncio
async def test_import_two_refs_into_nonempty_destination_is_additive_and_idempotent(
    traverse_server: TraverseServer,
) -> None:
    store = _Store()
    source_a = await _persist(
        traverse_server,
        store,
        "source-run-a",
        [
            NodeRecord("n_a", ("Record",), {"source": "a", "text": "alpha\r\n"}),
            NodeRecord("shared", ("Record",), {"v": "same"}),
        ],
        [EdgeRecord("e_a", "n_a", "shared", "LINKS", {"w": 1})],
    )
    source_b = await _persist(
        traverse_server,
        store,
        "source-run-b",
        [
            NodeRecord("n_b", ("Record",), {"source": "b", "text": "betá"}),
            NodeRecord("shared", ("Record",), {"v": "same"}),
        ],
        [EdgeRecord("e_b", "n_b", "shared", "LINKS", {"w": 2})],
    )

    dest_boundary = GraphBoundary(TraverseGraphAdapter(traverse_server.client))
    await dest_boundary.open_graph("dest-run")
    await dest_boundary.mutate(
        GraphMutation.upsert_node(NodeRecord("dest-only", ("Record",), {"keep": True})),
        GraphMutation.upsert_node(NodeRecord("dest-other", ("Record",), {"keep": "other"})),
        GraphMutation.upsert_node(NodeRecord("shared", ("Record",), {"v": "same"})),
        GraphMutation.upsert_edge(EdgeRecord("dest-edge", "dest-only", "dest-other", "KEEPS", {})),
    )
    before_nodes, before_edges = _snapshot_map(await dest_boundary.snapshot())

    journal = MemoryOperationJournal()
    budget, ledger = _budget()
    runner = _runner(dest_boundary, store, journal=journal, budget=budget)
    store.gets.clear()
    envelope = _import_envelope("dest-run", [source_a, source_b])
    result = await runner.execute(envelope)

    assert result.replayed is False
    value = result.value
    assert value.graph_id == "dest-run"
    assert value.node_count == 3
    assert value.edge_count == 2
    assert value.imported_node_count == 2
    assert value.imported_edge_count == 2
    assert value.existing_node_count == 1
    assert value.existing_edge_count == 0
    assert value.duplicate_node_count == 1
    assert value.duplicate_edge_count == 0
    assert value.applied == 4
    assert [summary.reference for summary in value.sources] == [source_a, source_b]
    assert [summary.node_count for summary in value.sources] == [2, 2]
    assert [summary.edge_count for summary in value.sources] == [1, 1]
    assert len({summary.membership_digest for summary in value.sources}) == 2
    assert all(
        len(summary.membership_digest) == 64
        and all(ch in "0123456789abcdef" for ch in summary.membership_digest)
        for summary in value.sources
    )
    assert store.gets == [source_a.artifact_sha256, source_b.artifact_sha256]
    assert len(ledger.reserve_calls) == 1 and len(ledger.settle_calls) == 1
    serialized = json.dumps(value.to_json(), sort_keys=True)
    assert "n_a" not in serialized and "e_a" not in serialized and "shared" not in serialized

    after_nodes, after_edges = _snapshot_map(await dest_boundary.snapshot())
    assert after_nodes["dest-only"] == before_nodes["dest-only"]
    assert after_nodes["dest-other"] == before_nodes["dest-other"]
    assert after_nodes["shared"] == before_nodes["shared"]
    assert after_edges["dest-edge"] == before_edges["dest-edge"]
    assert after_nodes["n_a"] == {"kinds": ["Record"], "properties": {"source": "a", "text": "alpha\r\n"}}
    assert after_nodes["n_b"] == {"kinds": ["Record"], "properties": {"source": "b", "text": "betá"}}
    assert after_edges["e_a"] == {"source": "n_a", "target": "shared", "kind": "LINKS", "properties": {"w": 1}}
    assert after_edges["e_b"] == {"source": "n_b", "target": "shared", "kind": "LINKS", "properties": {"w": 2}}

    # Same logical invocation replays the recorded result without artifact reads,
    # mutation, or a second budget reservation/settlement.
    gets_before = list(store.gets)
    replayed = await runner.execute(envelope)
    assert replayed.replayed is True
    assert replayed.value == value
    assert store.gets == gets_before
    assert len(ledger.reserve_calls) == 1 and len(ledger.settle_calls) == 1

    # A second new invocation is idempotent: nothing is written and destination
    # state stays exact.
    second = await runner.execute(_import_envelope("dest-run", [source_a, source_b], invocation_id="import-2"))
    assert second.replayed is False
    assert second.value.imported_node_count == 0
    assert second.value.imported_edge_count == 0
    assert second.value.existing_node_count == 3
    assert second.value.existing_edge_count == 2
    assert second.value.applied == 0
    assert _snapshot_map(await dest_boundary.snapshot()) == (after_nodes, after_edges)


@pytest.mark.asyncio
async def test_import_rejects_source_and_destination_conflicts_before_mutation(
    traverse_server: TraverseServer,
) -> None:
    store = _Store()
    left = await _persist(
        traverse_server,
        store,
        "source-left",
        [NodeRecord("conflict", ("Record",), {"v": "left"}), NodeRecord("left-only", ("Record",), {})],
        [],
    )
    right = await _persist(
        traverse_server,
        store,
        "source-right",
        [NodeRecord("conflict", ("Record",), {"v": "right"}), NodeRecord("right-only", ("Record",), {})],
        [],
    )

    dest_boundary = GraphBoundary(TraverseGraphAdapter(traverse_server.client))
    await dest_boundary.open_graph("dest-run")
    await dest_boundary.mutate(GraphMutation.upsert_node(NodeRecord("dest-existing", ("Record",), {"v": "keep"})))
    journal = MemoryOperationJournal()
    runner = _runner(dest_boundary, store, journal=journal)
    with pytest.raises(OperationImportConflictError) as caught:
        await runner.execute(_import_envelope("dest-run", [left, right]))
    assert "conflict" in str(caught.value)
    nodes, edges = _snapshot_map(await dest_boundary.snapshot())
    assert set(nodes) == {"dest-existing"} and edges == {}
    assert all(event.get("kind") != "result" for event in await _journal_events(journal))

    # Destination overlap with different content also fails closed before any
    # mutation; the existing destination record is never overwritten.
    dest_conflict = await _persist(
        traverse_server,
        store,
        "dest-conflict-source",
        [NodeRecord("dest-existing", ("Record",), {"v": "source"})],
        [],
    )
    with pytest.raises(OperationImportConflictError) as caught:
        await runner.execute(_import_envelope("dest-run", [dest_conflict], invocation_id="dest-conflict"))
    assert "dest-existing" in str(caught.value)
    nodes2, edges2 = _snapshot_map(await dest_boundary.snapshot())
    assert nodes2 == nodes and edges2 == edges

    # Lease was released after the failures: a normal SWE mutation can proceed.
    await dest_boundary.mutate(GraphMutation.upsert_node(NodeRecord("after-failure", ("Record",), {})))
    assert "after-failure" in _snapshot_map(await dest_boundary.snapshot())[0]


@pytest.mark.asyncio
async def test_import_edge_conflict_and_duplicate_references_fail_closed(
    traverse_server: TraverseServer,
) -> None:
    store = _Store()
    left = await _persist(
        traverse_server,
        store,
        "edge-left",
        [NodeRecord("a", ("Record",), {}), NodeRecord("b", ("Record",), {})],
        [EdgeRecord("e", "a", "b", "LINKS", {"x": 1})],
    )
    right = await _persist(
        traverse_server,
        store,
        "edge-right",
        [NodeRecord("a", ("Record",), {}), NodeRecord("b", ("Record",), {})],
        [EdgeRecord("e", "a", "b", "LINKS", {"x": 2})],
    )
    with pytest.raises(OperationInputError, match="duplicate"):
        _import_envelope("dest", [left, left])
    with pytest.raises(OperationInputError, match="at least one"):
        _import_envelope("dest", [])

    dest_boundary = GraphBoundary(TraverseGraphAdapter(traverse_server.client))
    await dest_boundary.open_graph("dest")
    journal = MemoryOperationJournal()
    with pytest.raises(OperationImportConflictError) as caught:
        await _runner(dest_boundary, store, journal=journal).execute(
            _import_envelope("dest", [left, right])
        )
    assert "'e'" in str(caught.value)
    assert (await dest_boundary.snapshot()).nodes == ()
    assert (await dest_boundary.snapshot()).edges == ()
    assert all(event.get("kind") != "result" for event in await _journal_events(journal))


@pytest.mark.asyncio
async def test_import_reference_validation_missing_tamper_mismatch_and_capability(
    traverse_server: TraverseServer,
) -> None:
    store = _Store()
    first = await _persist(
        traverse_server,
        store,
        "source-a",
        [NodeRecord("n_a", ("Record",), {"v": "a"})],
        [],
    )
    second = await _persist(
        traverse_server,
        store,
        "source-b",
        [NodeRecord("n_b", ("Record",), {"v": "b"})],
        [],
    )
    dest_boundary = GraphBoundary(TraverseGraphAdapter(traverse_server.client))
    await dest_boundary.open_graph("dest")
    runner = _runner(dest_boundary, store)

    original_bytes = store.data[second.artifact_sha256]
    del store.data[second.artifact_sha256]
    with pytest.raises(OperationArtifactError) as caught:
        await runner.execute(_import_envelope("dest", [first, second]))
    assert caught.value.cause == "artifact_missing"
    assert (await dest_boundary.snapshot()).nodes == ()

    store.data[second.artifact_sha256] = b"tampered"
    with pytest.raises(OperationArtifactError) as caught:
        await runner.execute(_import_envelope("dest", [first, second], invocation_id="tamper"))
    assert caught.value.cause == "artifact_tampered"
    assert (await dest_boundary.snapshot()).nodes == ()

    store.data[second.artifact_sha256] = original_bytes
    bad_reference = replace(second, digest="0" * 64)
    with pytest.raises(OperationArtifactError) as caught:
        await runner.execute(_import_envelope("dest", [first, bad_reference], invocation_id="mismatch"))
    assert caught.value.cause == "reference_mismatch"
    assert (await dest_boundary.snapshot()).nodes == ()

    # Missing host artifact store fails before started, artifact read or mutation.
    with pytest.raises(OperationArtifactError) as caught:
        await _runner(dest_boundary, None).execute(
            _import_envelope("dest", [first, second], invocation_id="no-store")
        )
    assert caught.value.cause == "artifact_store_absent"
    assert (await dest_boundary.snapshot()).nodes == ()

    # Adapter without the exclusive-mutation capability fails before dispatch,
    # artifact reads or mutation.
    memory = GraphBoundary(
        InMemoryGraphAdapter(
            capabilities=GraphCapabilities(query=True, mutate=True, snapshot=True, pagination=True)
        )
    )
    await memory.open_graph("dest")
    spy_store = _Store()
    with pytest.raises(OperationCapabilityError) as caught:
        await _runner(memory, spy_store).execute(_import_envelope("dest", [first, second]))
    assert caught.value.capability == "exclusive_mutation"
    assert spy_store.gets == []
    assert (await memory.snapshot()).nodes == ()


@pytest.mark.asyncio
async def test_import_holds_backend_exclusive_mutation_lease_across_preflight_mutate_readback(
    traverse_server: TraverseServer,
) -> None:
    store = _Store()
    left = await _persist(
        traverse_server,
        store,
        "lease-source",
        [NodeRecord("lease-node", ("Record",), {"v": 1})],
        [],
    )

    class PausingSnapshotAdapter(TraverseGraphAdapter):
        def __init__(self, client: Any) -> None:
            super().__init__(client)
            self.entered = asyncio.Event()
            self.release = asyncio.Event()
            self.paused = False

        async def snapshot(self) -> Any:
            snapshot = await super().snapshot()
            if not self.paused:
                self.paused = True
                self.entered.set()
                await self.release.wait()
            return snapshot

    adapter = PausingSnapshotAdapter(traverse_server.client)
    boundary = GraphBoundary(adapter)
    await boundary.open_graph("dest-lease")
    runner = _runner(boundary, store)

    task = asyncio.create_task(runner.execute(_import_envelope("dest-lease", [left])))
    await asyncio.wait_for(adapter.entered.wait(), timeout=5)

    other_adapter = TraverseGraphAdapter(traverse_server.client)
    other_boundary = GraphBoundary(other_adapter)
    await other_boundary.open_graph("dest-lease")
    with pytest.raises(GraphMutationConflictError):
        await other_boundary.mutate(
            GraphMutation.upsert_node(NodeRecord("rogue-swe-write", ("Record",), {}))
        )
    assert (await other_boundary.snapshot()).nodes == ()

    adapter.release.set()
    result = await asyncio.wait_for(task, timeout=5)
    assert result.value.imported_node_count == 1
    nodes, _ = _snapshot_map(await other_boundary.snapshot())
    assert set(nodes) == {"lease-node"}

    # The lease is released after import; a normal SWE mutation succeeds again.
    await other_boundary.mutate(GraphMutation.upsert_node(NodeRecord("after-lease", ("Record",), {})))
    assert "after-lease" in _snapshot_map(await other_boundary.snapshot())[0]


@pytest.mark.asyncio
async def test_import_session_change_fails_closed_pending_reconcile_and_idempotent_retry(
    traverse_server: TraverseServer,
) -> None:
    store = _Store()
    left = await _persist(
        traverse_server,
        store,
        "session-source",
        [NodeRecord("session-node", ("Record",), {"v": 1})],
        [],
    )
    run_id = "stateful-import-run"

    class RotatingSessionAdapter(TraverseGraphAdapter):
        def __init__(self, client: Any) -> None:
            super().__init__(client, require_state_session=True)
            self.rotate = False

        async def mutate(self, mutations: Any, *, provenance: Any = None) -> Any:
            result = await super().mutate(mutations, provenance=provenance)
            if self.rotate:
                self.rotate = False
                graph_id = self.graph_id
                assert graph_id is not None
                key = self._client._state_session_marker_key(graph_id, run_id)
                self._client._internal_state_session_query(
                    "MATCH (m:SweStateSession {key: $key}) "
                    "SET m.session_id = $session_id RETURN m.session_id AS session_id",
                    {"key": key, "session_id": "sess-rotated"},
                )
            return result

    adapter = RotatingSessionAdapter(traverse_server.client)
    boundary = GraphBoundary(adapter)
    await boundary.open_graph("stateful-dest")
    await boundary.bootstrap_state_session(run_id, session_id="sess-original")
    journal = MemoryOperationJournal()
    budget, ledger = _budget()
    runner = _runner(boundary, store, journal=journal, budget=budget)
    adapter.rotate = True

    with pytest.raises(StateSessionError) as caught:
        await runner.execute(_import_envelope("stateful-dest", [left], run_id=run_id))
    assert caught.value.reason == "state_session_changed"
    assert all(event.get("kind") != "result" for event in await _journal_events(journal))
    pending = budget.pending()
    assert len(pending) == 1
    assert pending[0].reserved_milli == 10
    assert ledger.release_calls == []
    nodes, _ = _snapshot_map(await boundary.snapshot())
    assert set(nodes) == {"session-node"}
    assert adapter._mutation_lease is None

    old_invocation = pending[0].request.invocation_id
    budget.reconcile_invocation(old_invocation, release=True)
    assert budget.pending() == ()
    assert len(ledger.release_calls) == 1

    retried = await runner.execute(_import_envelope("stateful-dest", [left], run_id=run_id))
    assert retried.replayed is False
    assert retried.value.imported_node_count == 0
    assert retried.value.existing_node_count == 1
    assert retried.value.applied == 0
    assert retried.state_session == "sess-rotated"


@pytest.mark.asyncio
async def test_import_partial_mutation_failure_is_pending_reconcilable_and_no_rollback_claim(
    traverse_server: TraverseServer, monkeypatch: pytest.MonkeyPatch
) -> None:
    store = _Store()
    left = await _persist(
        traverse_server,
        store,
        "partial-source",
        [NodeRecord("first-node", ("Record",), {"i": 1}), NodeRecord("second-node", ("Record",), {"i": 2})],
        [],
    )
    boundary = GraphBoundary(TraverseGraphAdapter(traverse_server.client))
    await boundary.open_graph("partial-dest")
    journal = MemoryOperationJournal()
    budget, ledger = _budget()
    runner = _runner(boundary, store, journal=journal, budget=budget)

    calls = {"n": 0}
    real_upsert = traverse_server.client.upsert_node

    def flaky_upsert(node: NodeRecord, *, graph_id: str) -> int:
        calls["n"] += 1
        if calls["n"] == 2:
            raise RuntimeError("injected partial mutation failure")
        return real_upsert(node, graph_id=graph_id)

    monkeypatch.setattr(traverse_server.client, "upsert_node", flaky_upsert)
    with pytest.raises(OperationImportMutationError) as caught:
        await runner.execute(_import_envelope("partial-dest", [left]))
    assert caught.value.cause in {"import_mutation_failed", "import_readback_mismatch"}
    assert calls["n"] == 2
    assert all(event.get("kind") != "result" for event in await _journal_events(journal))
    pending = budget.pending()
    assert len(pending) == 1
    assert ledger.release_calls == []
    assert ledger.settle_calls == []

    # No rollback is claimed: the first node remains visible and the operation
    # fails closed for host reconciliation.
    nodes, _ = _snapshot_map(await boundary.snapshot())
    assert "first-node" in nodes and "second-node" not in nodes
    pending_id = pending[0].request.invocation_id
    budget.reconcile_invocation(pending_id, release=True)
    assert len(ledger.release_calls) == 1

    # Same logical invocation after a started event never re-applies mutations.
    calls_before = calls["n"]
    with pytest.raises(OperationReplayError):
        await runner.execute(_import_envelope("partial-dest", [left]))
    assert calls["n"] == calls_before


@pytest.mark.asyncio
async def test_import_readback_detects_concurrent_rogue_change_and_fails_closed(
    traverse_server: TraverseServer,
) -> None:
    store = _Store()
    left = await _persist(
        traverse_server,
        store,
        "readback-source",
        [NodeRecord("readback-node", ("Record",), {})],
        [],
    )

    class RogueWriteAdapter(TraverseGraphAdapter):
        def __init__(self, client: Any) -> None:
            super().__init__(client)
            self.rogue = True

        async def mutate(self, mutations: Any, *, provenance: Any = None) -> Any:
            result = await super().mutate(mutations, provenance=provenance)
            if self.rogue:
                self.rogue = False
                graph_id = self.graph_id
                assert graph_id is not None
                # Simulates a non-SWE backend client writing directly and
                # bypassing the SWE mutation lease; readback must detect it.
                self._client.upsert_node(
                    NodeRecord("rogue-direct", ("Record",), {}), graph_id=graph_id
                )
            return result

    adapter = RogueWriteAdapter(traverse_server.client)
    boundary = GraphBoundary(adapter)
    await boundary.open_graph("readback-dest")
    journal = MemoryOperationJournal()
    budget, _ledger = _budget()
    with pytest.raises(OperationImportMutationError) as caught:
        await _runner(boundary, store, journal=journal, budget=budget).execute(
            _import_envelope("readback-dest", [left])
        )
    assert caught.value.cause == "import_readback_mismatch"
    assert all(event.get("kind") != "result" for event in await _journal_events(journal))
    assert len(budget.pending()) == 1
    nodes, _ = _snapshot_map(await boundary.snapshot())
    assert set(nodes) == {"readback-node", "rogue-direct"}
    assert adapter._mutation_lease is None


def test_import_envelope_uses_lossless_v2_identity() -> None:
    def envelope(graph_id: str, run_id: str) -> OperationEnvelope:
        reference = GraphStateArtifactReference(
            format=STATE_FORMAT,
            version=STATE_VERSION,
            graph_id=graph_id,
            digest="a" * 64,
            artifact_sha256="b" * 64,
            size_bytes=10,
        )
        return OperationEnvelope.graph_import_state(
            {"graph_id": "dest", "sources": [reference.to_json()]},
            auth_scope="scope",
            run_id=run_id,
            invocation_id="import-1",
        )

    nfd = envelope("run-é", "run-é")
    nfc = envelope("run-é", "run-é")
    crlf = envelope("run\r\n1", "run\r\n1")
    lf = envelope("run\n1", "run\n1")
    assert nfd.idempotency_key != nfc.idempotency_key
    assert nfd.input_digest != nfc.input_digest
    assert crlf.idempotency_key != lf.idempotency_key
    assert crlf.input_digest != lf.input_digest
    assert nfd.operation == "graph.import_state.v1"


def test_import_envelope_rejects_malformed_and_duplicate_sources() -> None:
    reference = GraphStateArtifactReference(
        format=STATE_FORMAT,
        version=STATE_VERSION,
        graph_id="source",
        digest="a" * 64,
        artifact_sha256="b" * 64,
        size_bytes=10,
    )
    with pytest.raises(OperationInputError):
        _import_envelope("dest", [reference, reference])
    with pytest.raises(OperationInputError):
        OperationEnvelope.graph_import_state(
            {"graph_id": "dest", "sources": [reference.to_json()], "policy": {}},
            auth_scope="scope",
            run_id="run",
            invocation_id="import",
        )


@pytest.mark.asyncio
async def test_import_fails_closed_on_foreign_lease_and_clear_invalidates_lease(
    traverse_server: TraverseServer,
) -> None:
    store = _Store()
    left = await _persist(
        traverse_server,
        store,
        "foreign-lease-source",
        [NodeRecord("foreign-node", ("Record",), {"v": 1})],
        [],
    )
    adapter = TraverseGraphAdapter(traverse_server.client)
    boundary = GraphBoundary(adapter)
    await boundary.open_graph("foreign-lease-dest")
    token = await adapter.acquire_mutation_lease()
    try:
        import_adapter = TraverseGraphAdapter(traverse_server.client)
        import_boundary = GraphBoundary(import_adapter)
        await import_boundary.open_graph("foreign-lease-dest")
        with pytest.raises(OperationImportConflictError) as caught:
            await _runner(import_boundary, store).execute(
                _import_envelope("foreign-lease-dest", [left])
            )
        assert "exclusive mutation lease" in str(caught.value)
        assert (await import_boundary.snapshot()).nodes == ()

        traverse_server.client.clear("foreign-lease-dest")
        with pytest.raises(GraphMutationConflictError):
            await adapter.release_mutation_lease(token)
        assert adapter._mutation_lease is None

        fresh_boundary = GraphBoundary(TraverseGraphAdapter(traverse_server.client))
        await fresh_boundary.open_graph("foreign-lease-dest")
        await fresh_boundary.mutate(
            GraphMutation.upsert_node(NodeRecord("after-clear", ("Record",), {}))
        )
        assert "after-clear" in _snapshot_map(await fresh_boundary.snapshot())[0]
    finally:
        # Ensure the temporary server cannot keep an unreleased test lease.
        traverse_server.client.clear("foreign-lease-dest")
