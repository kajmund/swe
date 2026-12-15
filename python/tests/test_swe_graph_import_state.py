"""Verified additive ``graph.import_state.v1`` over managed private backends.

Real Traverse servers are started through ``ManagedPrivateTraverseBackend``:
each run workspace has its own isolated local server instance, fresh random
endpoint/credentials and a revocable owner-process grant. No network or paid
call is involved.
"""

from __future__ import annotations

import asyncio
import copy
import json
import os
import pickle
from dataclasses import replace
from typing import Any

import pytest

from swe.budget import BudgetRequest, RuntimeBudget
from swe.graph_boundary import (
    EdgePattern,
    EdgeRecord,
    GraphBoundary,
    GraphCapabilities,
    GraphMutation,
    GraphMutationConflictError,
    GraphSnapshot,
    InMemoryGraphAdapter,
    NodePattern,
    NodeRecord,
    PrivateBackendGrantError,
)
from swe.graph_operation import (
    GraphOperationRunner,
    GraphStateArtifactReference,
    ImportStateResult,
    ImportStateV2Result,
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
from swe.graph_state import (
    GRAPH_STATE_PROJECTION_VERSION,
    graph_state_projection,
    graph_state_projection_digest,
    persist_snapshot,
)
from swe.private_backend import ManagedPrivateBackend, PrivateBackendGrant
from swe.state_session import StateSessionError
from swe.traverse_host import (
    ManagedPrivateTraverseBackend,
    TraverseGraphAdapter,
    TraverseHTTPError,
    TraverseServer,
    find_traverse_server,
)


@pytest.fixture()
def private_factory():
    binary = find_traverse_server()
    if binary is None:
        pytest.skip("traverse-server 0.9.2 vendor binary is not installed")
    backends: list[ManagedPrivateTraverseBackend] = []

    def make() -> ManagedPrivateTraverseBackend:
        backend = ManagedPrivateTraverseBackend.start(
            binary=binary, memory_limit="256MB"
        )
        backends.append(backend)
        return backend

    yield make
    for backend in backends:
        backend.close()


@pytest.fixture()
def shared_server() -> TraverseServer:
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
            {
                "id": self.next_id,
                "run_id": run_id,
                "account": account,
                "amount_milli": amount_milli,
                "key": key,
            }
        )
        return self.next_id

    def settle(self, *, reservation_id: int, spent_milli: int, key: str) -> None:
        self.settle_calls.append(
            {"id": reservation_id, "spent_milli": spent_milli, "key": key}
        )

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
    backend: ManagedPrivateTraverseBackend,
    store: _Store,
    graph_id: str,
    nodes: list[NodeRecord],
    edges: list[EdgeRecord],
) -> GraphStateArtifactReference:
    boundary = GraphBoundary(backend.adapter())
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


def _import_envelope_v2(
    graph_id: str,
    references: list[GraphStateArtifactReference] | list[dict[str, Any]],
    *,
    run_id: str = "dest-run",
    invocation_id: str = "import-v2-1",
) -> OperationEnvelope:
    return OperationEnvelope.graph_import_state_v2(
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


def _snapshot_map(
    snapshot: Any,
) -> tuple[dict[str, dict[str, Any]], dict[str, dict[str, Any]]]:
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
async def test_import_two_private_runs_into_nonempty_destination_is_additive_and_idempotent(
    private_factory: Any,
) -> None:
    store = _Store()
    source_a_backend = private_factory()
    source_b_backend = private_factory()
    dest_backend = private_factory()
    assert len(
        {
            source_a_backend.instance_id,
            source_b_backend.instance_id,
            dest_backend.instance_id,
        }
    ) == 3
    assert len(
        {
            source_a_backend.credential_fingerprint,
            source_b_backend.credential_fingerprint,
            dest_backend.credential_fingerprint,
        }
    ) == 3
    source_a = await _persist(
        source_a_backend,
        store,
        "source-run-a",
        [
            NodeRecord("n_a", ("Record",), {"source": "a", "text": "alpha\r\n"}),
            NodeRecord("shared", ("Record",), {"v": "same"}),
        ],
        [EdgeRecord("e_a", "n_a", "shared", "LINKS", {"w": 1})],
    )
    source_b = await _persist(
        source_b_backend,
        store,
        "source-run-b",
        [
            NodeRecord("n_b", ("Record",), {"source": "b", "text": "betá"}),
            NodeRecord("shared", ("Record",), {"v": "same"}),
        ],
        [EdgeRecord("e_b", "n_b", "shared", "LINKS", {"w": 2})],
    )
    source_a_backend.close()
    source_b_backend.close()

    dest_adapter = dest_backend.adapter()
    assert dest_adapter.capabilities.private_run_backend is True
    with pytest.raises(PrivateBackendGrantError):
        _ = dest_adapter.client
    dest_boundary = GraphBoundary(dest_adapter)
    await dest_boundary.open_graph("dest-run")
    await dest_boundary.mutate(
        GraphMutation.upsert_node(NodeRecord("dest-only", ("Record",), {"keep": True})),
        GraphMutation.upsert_node(NodeRecord("dest-other", ("Record",), {"keep": "other"})),
        GraphMutation.upsert_node(NodeRecord("shared", ("Record",), {"v": "same"})),
        GraphMutation.upsert_edge(
            EdgeRecord("dest-edge", "dest-only", "dest-other", "KEEPS", {})
        ),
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
    assert dest_backend.write_active is False

    after_nodes, after_edges = _snapshot_map(await dest_boundary.snapshot())
    assert after_nodes["dest-only"] == before_nodes["dest-only"]
    assert after_nodes["dest-other"] == before_nodes["dest-other"]
    assert after_nodes["shared"] == before_nodes["shared"]
    assert after_edges["dest-edge"] == before_edges["dest-edge"]
    assert after_nodes["n_a"] == {
        "kinds": ["Record"],
        "properties": {"source": "a", "text": "alpha\r\n"},
    }
    assert after_nodes["n_b"] == {
        "kinds": ["Record"],
        "properties": {"source": "b", "text": "betá"},
    }
    assert after_edges["e_a"] == {
        "source": "n_a",
        "target": "shared",
        "kind": "LINKS",
        "properties": {"w": 1},
    }
    assert after_edges["e_b"] == {
        "source": "n_b",
        "target": "shared",
        "kind": "LINKS",
        "properties": {"w": 2},
    }

    gets_before = list(store.gets)
    replayed = await runner.execute(envelope)
    assert replayed.replayed is True
    assert replayed.value == value
    assert store.gets == gets_before
    assert len(ledger.reserve_calls) == 1 and len(ledger.settle_calls) == 1

    second = await runner.execute(
        _import_envelope("dest-run", [source_a, source_b], invocation_id="import-2")
    )
    assert second.replayed is False
    assert second.value.imported_node_count == 0
    assert second.value.imported_edge_count == 0
    assert second.value.existing_node_count == 3
    assert second.value.existing_edge_count == 2
    assert second.value.applied == 0
    assert second.value.sources == value.sources
    assert _snapshot_map(await dest_boundary.snapshot()) == (after_nodes, after_edges)


@pytest.mark.asyncio
async def test_import_rejects_source_and_destination_conflicts_before_mutation(
    private_factory: Any,
) -> None:
    store = _Store()
    source_left = private_factory()
    source_right = private_factory()
    dest = private_factory()
    left = await _persist(
        source_left,
        store,
        "source-left",
        [
            NodeRecord("conflict", ("Record",), {"v": "left"}),
            NodeRecord("left-only", ("Record",), {}),
        ],
        [],
    )
    right = await _persist(
        source_right,
        store,
        "source-right",
        [
            NodeRecord("conflict", ("Record",), {"v": "right"}),
            NodeRecord("right-only", ("Record",), {}),
        ],
        [],
    )
    dest_boundary = GraphBoundary(dest.adapter())
    await dest_boundary.open_graph("dest-run")
    await dest_boundary.mutate(
        GraphMutation.upsert_node(NodeRecord("dest-existing", ("Record",), {"v": "keep"}))
    )
    journal = MemoryOperationJournal()
    runner = _runner(dest_boundary, store, journal=journal)
    with pytest.raises(OperationImportConflictError) as caught:
        await runner.execute(_import_envelope("dest-run", [left, right]))
    assert "conflict" in str(caught.value)
    nodes, edges = _snapshot_map(await dest_boundary.snapshot())
    assert set(nodes) == {"dest-existing"} and edges == {}
    assert all(event.get("kind") != "result" for event in await _journal_events(journal))
    assert dest.write_active is False

    dest_conflict = await _persist(
        private_factory(),
        store,
        "dest-conflict-source",
        [NodeRecord("dest-existing", ("Record",), {"v": "source"})],
        [],
    )
    with pytest.raises(OperationImportConflictError) as caught:
        await runner.execute(
            _import_envelope("dest-run", [dest_conflict], invocation_id="dest-conflict")
        )
    assert "dest-existing" in str(caught.value)
    nodes2, edges2 = _snapshot_map(await dest_boundary.snapshot())
    assert nodes2 == nodes and edges2 == edges
    assert dest.write_active is False
    await dest_boundary.mutate(
        GraphMutation.upsert_node(NodeRecord("after-failure", ("Record",), {}))
    )
    assert "after-failure" in _snapshot_map(await dest_boundary.snapshot())[0]


@pytest.mark.asyncio
async def test_import_edge_conflict_and_duplicate_references_fail_closed(
    private_factory: Any,
) -> None:
    store = _Store()
    left = await _persist(
        private_factory(),
        store,
        "edge-left",
        [NodeRecord("a", ("Record",), {}), NodeRecord("b", ("Record",), {})],
        [EdgeRecord("e", "a", "b", "LINKS", {"x": 1})],
    )
    right = await _persist(
        private_factory(),
        store,
        "edge-right",
        [NodeRecord("a", ("Record",), {}), NodeRecord("b", ("Record",), {})],
        [EdgeRecord("e", "a", "b", "LINKS", {"x": 2})],
    )
    with pytest.raises(OperationInputError, match="duplicate"):
        _import_envelope("dest", [left, left])
    with pytest.raises(OperationInputError, match="at least one"):
        _import_envelope("dest", [])

    dest_backend = private_factory()
    dest_boundary = GraphBoundary(dest_backend.adapter())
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
    assert dest_backend.write_active is False


@pytest.mark.asyncio
async def test_import_reference_validation_shared_and_descriptor_capability_fail_closed(
    private_factory: Any, shared_server: TraverseServer
) -> None:
    store = _Store()
    first = await _persist(
        private_factory(),
        store,
        "source-a",
        [NodeRecord("n_a", ("Record",), {"v": "a"})],
        [],
    )
    second = await _persist(
        private_factory(),
        store,
        "source-b",
        [NodeRecord("n_b", ("Record",), {"v": "b"})],
        [],
    )
    dest_backend = private_factory()
    dest_boundary = GraphBoundary(dest_backend.adapter())
    await dest_boundary.open_graph("dest")
    runner = _runner(dest_boundary, store)

    original_bytes = store.data[second.artifact_sha256]
    del store.data[second.artifact_sha256]
    with pytest.raises(OperationArtifactError) as caught:
        await runner.execute(_import_envelope("dest", [first, second]))
    assert caught.value.cause == "artifact_missing"
    assert (await dest_boundary.snapshot()).nodes == ()
    assert dest_backend.write_active is False

    store.data[second.artifact_sha256] = b"tampered"
    with pytest.raises(OperationArtifactError) as caught:
        await runner.execute(
            _import_envelope("dest", [first, second], invocation_id="tamper")
        )
    assert caught.value.cause == "artifact_tampered"
    assert (await dest_boundary.snapshot()).nodes == ()
    assert dest_backend.write_active is False

    store.data[second.artifact_sha256] = original_bytes
    bad_reference = replace(second, digest="0" * 64)
    with pytest.raises(OperationArtifactError) as caught:
        await runner.execute(
            _import_envelope("dest", [first, bad_reference], invocation_id="mismatch")
        )
    assert caught.value.cause == "reference_mismatch"
    assert (await dest_boundary.snapshot()).nodes == ()

    with pytest.raises(OperationArtifactError) as caught:
        await _runner(dest_boundary, None).execute(
            _import_envelope("dest", [first, second], invocation_id="no-store")
        )
    assert caught.value.cause == "artifact_store_absent"
    assert (await dest_boundary.snapshot()).nodes == ()

    # Shared (non-managed-private) backend is not importable. Capability check
    # fails before artifact reads or mutation.
    shared_adapter = TraverseGraphAdapter(shared_server.client)
    assert shared_adapter.capabilities.private_run_backend is False
    shared_boundary = GraphBoundary(shared_adapter)
    await shared_boundary.open_graph("dest-shared")
    spy_store = _Store()
    with pytest.raises(OperationCapabilityError) as caught:
        await _runner(shared_boundary, spy_store).execute(
            _import_envelope("dest-shared", [first, second])
        )
    assert caught.value.capability == "private_run_backend"
    assert spy_store.gets == []
    assert (await shared_boundary.snapshot()).nodes == ()

    # An explicit descriptor claiming the private capability without an issued
    # grant fails closed before budget reserve, artifact reads or mutation.
    fake_caps = replace(
        GraphCapabilities(query=True, mutate=True, snapshot=True, pagination=True),
        private_run_backend=True,
    )
    fake_adapter = TraverseGraphAdapter(shared_server.client, capabilities=fake_caps)
    assert fake_adapter.capabilities.private_run_backend is True
    fake_boundary = GraphBoundary(fake_adapter)
    budget, ledger = _budget()
    with pytest.raises(PrivateBackendGrantError):
        await fake_boundary.open_graph("dest-shared")
    assert spy_store.gets == []
    assert ledger.reserve_calls == []
    assert (await shared_boundary.snapshot()).nodes == ()


async def _assert_private_adapter_reads_fail_closed(
    adapter: TraverseGraphAdapter,
) -> None:
    with pytest.raises(PrivateBackendGrantError):
        _ = adapter.client
    with pytest.raises(PrivateBackendGrantError):
        await adapter.open("grant-graph")
    with pytest.raises(PrivateBackendGrantError):
        await adapter.query_nodes(NodePattern())
    with pytest.raises(PrivateBackendGrantError):
        await adapter.query_edges(EdgePattern())
    with pytest.raises(PrivateBackendGrantError):
        await adapter.snapshot()
    with pytest.raises(PrivateBackendGrantError):
        adapter.counts()
    with pytest.raises(PrivateBackendGrantError):
        adapter.node_counts()
    with pytest.raises(PrivateBackendGrantError):
        adapter.edge_counts()
    with pytest.raises(PrivateBackendGrantError):
        await adapter.resolve_state_session("grant-graph", "state")
    with pytest.raises(PrivateBackendGrantError):
        await adapter.bootstrap_state_session("grant-graph", "state")


@pytest.mark.asyncio
async def test_managed_private_grant_is_revocable_non_serializable_and_process_bound(
    private_factory: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    backend = private_factory()
    other_backend = private_factory()
    grant = backend.grant
    assert isinstance(grant, PrivateBackendGrant)
    assert isinstance(backend, ManagedPrivateBackend)
    assert grant is not None
    assert grant.instance_id == backend.instance_id
    assert grant.owner_pid == os.getpid() == backend.owner_pid
    backend.verify_grant(grant)
    with pytest.raises(PrivateBackendGrantError):
        backend.verify_grant(other_backend.grant)
    with pytest.raises(PrivateBackendGrantError):
        backend.verify_grant(object())
    with pytest.raises(TypeError):
        PrivateBackendGrant()  # type: ignore[call-arg]
    with pytest.raises(TypeError):
        PrivateBackendGrant(instance_id="fake", owner_pid=os.getpid())  # type: ignore[call-arg]
    with pytest.raises(TypeError):
        pickle.dumps(grant)
    with pytest.raises(TypeError):
        copy.copy(grant)
    with pytest.raises(TypeError):
        copy.deepcopy(grant)
    assert "api_key" not in repr(grant) and "tvs_" not in repr(grant)

    adapter = backend.adapter()
    boundary = GraphBoundary(adapter)
    await boundary.open_graph("grant-graph")
    await boundary.mutate(
        GraphMutation.upsert_node(NodeRecord("before-revoke", ("Record",), {}))
    )
    assert backend.write_active is False

    real_pid = os.getpid()
    monkeypatch.setattr(os, "getpid", lambda: real_pid + 1)
    with pytest.raises(PrivateBackendGrantError, match="owner process"):
        backend.verify_grant(grant)
    await _assert_private_adapter_reads_fail_closed(adapter)
    monkeypatch.setattr(os, "getpid", lambda: real_pid)
    backend.verify_grant(grant)

    backend.revoke()
    assert backend.active is False
    assert backend.write_active is False
    with pytest.raises(PrivateBackendGrantError):
        backend.verify_grant(grant)
    with pytest.raises(PrivateBackendGrantError):
        backend.adapter()
    await _assert_private_adapter_reads_fail_closed(adapter)
    with pytest.raises(PrivateBackendGrantError):
        await boundary.snapshot()
    with pytest.raises(PrivateBackendGrantError):
        await boundary.mutate(
            GraphMutation.upsert_node(NodeRecord("after-revoke", ("Record",), {}))
        )


@pytest.mark.asyncio
async def test_managed_private_restart_fresh_instance_and_stale_credentials_denied(
    private_factory: Any,
) -> None:
    backend = private_factory()
    old_adapter = backend.adapter()
    old_boundary = GraphBoundary(old_adapter)
    await old_boundary.open_graph("restart-graph")
    await old_boundary.mutate(
        GraphMutation.upsert_node(NodeRecord("old-node", ("Record",), {}))
    )
    old_grant = backend.grant
    old_instance = backend.instance_id
    old_fingerprint = backend.credential_fingerprint
    old_client = old_adapter._client
    assert old_boundary is not None

    backend.restart(reuse_ports=True)
    assert backend.active is True
    assert backend.write_active is False
    assert backend.instance_id != old_instance
    assert backend.credential_fingerprint
    assert backend.credential_fingerprint != old_fingerprint
    assert backend.grant is not old_grant
    with pytest.raises(PrivateBackendGrantError):
        backend.verify_grant(old_grant)
    await _assert_private_adapter_reads_fail_closed(old_adapter)
    with pytest.raises(PrivateBackendGrantError):
        await old_boundary.snapshot()
    with pytest.raises(PrivateBackendGrantError):
        await old_boundary.mutate(
            GraphMutation.upsert_node(NodeRecord("stale-write", ("Record",), {}))
        )
    # The old credential is rejected by the new server on the reused port.
    with pytest.raises(TraverseHTTPError) as caught:
        old_client.query("RETURN 1 AS n")
    assert caught.value.status == 401

    new_adapter = backend.adapter()
    new_boundary = GraphBoundary(new_adapter)
    await new_boundary.open_graph("restart-graph")
    nodes, _edges = _snapshot_map(await new_boundary.snapshot())
    assert nodes == {}
    await new_boundary.mutate(
        GraphMutation.upsert_node(NodeRecord("new-node", ("Record",), {}))
    )
    assert set(_snapshot_map(await new_boundary.snapshot())[0]) == {"new-node"}

    backend.close()
    with pytest.raises(PrivateBackendGrantError):
        await new_boundary.snapshot()


@pytest.mark.asyncio
async def test_import_serializes_all_owner_writes_across_preflight_mutate_readback(
    private_factory: Any,
) -> None:
    store = _Store()
    source = await _persist(
        private_factory(),
        store,
        "serialize-source",
        [NodeRecord("serialize-node", ("Record",), {"v": 1})],
        [],
    )
    dest = private_factory()

    class TwoPhasePausingAdapter(TraverseGraphAdapter):
        def __init__(self, client: Any) -> None:
            super().__init__(client)
            self.phase_entered = [asyncio.Event(), asyncio.Event()]
            self.phase_release = [asyncio.Event(), asyncio.Event()]
            self.calls = 0

        async def snapshot(self) -> Any:
            snapshot = await super().snapshot()
            index = self.calls
            self.calls += 1
            if index < 2:
                self.phase_entered[index].set()
                await self.phase_release[index].wait()
            return snapshot

    adapter = TwoPhasePausingAdapter(dest._client)
    assert adapter.capabilities.private_run_backend is True
    boundary = GraphBoundary(adapter)
    await boundary.open_graph("serialize-dest")
    runner = _runner(boundary, store)

    task = asyncio.create_task(runner.execute(_import_envelope("serialize-dest", [source])))
    await asyncio.wait_for(adapter.phase_entered[0].wait(), timeout=5)
    assert dest.write_active is True

    other_adapter = dest.adapter()
    other_boundary = GraphBoundary(other_adapter)
    await other_boundary.open_graph("serialize-dest")
    with pytest.raises(GraphMutationConflictError):
        await other_boundary.mutate(
            GraphMutation.upsert_node(NodeRecord("concurrent-swe", ("Record",), {}))
        )
    # A raw adapter constructed with an explicit descriptor lacking the private
    # flag is auto-bound to the managed client and still serialized.
    descriptor_caps = GraphCapabilities(
        query=True, mutate=True, snapshot=True, pagination=True
    )
    raw_adapter = TraverseGraphAdapter(dest._client, capabilities=descriptor_caps)
    assert raw_adapter.capabilities.private_run_backend is True
    raw_boundary = GraphBoundary(raw_adapter)
    await raw_boundary.open_graph("serialize-dest")
    with pytest.raises(GraphMutationConflictError):
        await raw_boundary.mutate(
            GraphMutation.upsert_node(NodeRecord("descriptor-bypass", ("Record",), {}))
        )
    # Restore write path also participates in the same owner serialization.
    with pytest.raises(GraphMutationConflictError):
        await other_boundary.restore(
            GraphSnapshot(graph_id="serialize-dest", version=0, nodes=(), edges=())
        )
    assert (await raw_boundary.snapshot()).nodes == ()

    # Release preflight; import mutates and pauses again at readback while
    # still holding owner write ownership over the whole window.
    adapter.phase_release[0].set()
    await asyncio.wait_for(adapter.phase_entered[1].wait(), timeout=5)
    assert dest.write_active is True
    with pytest.raises(GraphMutationConflictError):
        await other_boundary.mutate(
            GraphMutation.upsert_node(NodeRecord("during-readback", ("Record",), {}))
        )
    nodes_during_readback, _ = _snapshot_map(await raw_boundary.snapshot())
    assert set(nodes_during_readback) == {"serialize-node"}

    adapter.phase_release[1].set()
    result = await asyncio.wait_for(task, timeout=5)
    assert result.value.imported_node_count == 1
    assert dest.write_active is False
    assert set(_snapshot_map(await other_boundary.snapshot())[0]) == {"serialize-node"}
    await other_boundary.mutate(
        GraphMutation.upsert_node(NodeRecord("after-import", ("Record",), {}))
    )
    assert "after-import" in _snapshot_map(await other_boundary.snapshot())[0]


@pytest.mark.asyncio
async def test_import_conflict_with_active_owner_writer_and_cancel_releases_owner_write(
    private_factory: Any,
) -> None:
    store = _Store()
    source = await _persist(
        private_factory(),
        store,
        "owner-source",
        [NodeRecord("owner-node", ("Record",), {})],
        [],
    )
    dest = private_factory()
    adapter = dest.adapter()
    boundary = GraphBoundary(adapter)
    await boundary.open_graph("owner-dest")
    runner = _runner(boundary, store)

    acquired = asyncio.Event()
    release = asyncio.Event()

    async def hold_owner() -> None:
        token = await dest.acquire_private_write(dest.grant)
        acquired.set()
        try:
            await release.wait()
        finally:
            await dest.release_private_write(dest.grant, token)

    holder = asyncio.create_task(hold_owner())
    await asyncio.wait_for(acquired.wait(), timeout=5)
    try:
        with pytest.raises(OperationImportConflictError, match="active private-backend writer"):
            await runner.execute(_import_envelope("owner-dest", [source]))
        assert (await boundary.snapshot()).nodes == ()
    finally:
        release.set()
        await holder
    assert dest.write_active is False

    class PausingAdapter(TraverseGraphAdapter):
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

    pausing = PausingAdapter(dest._client)
    pausing_boundary = GraphBoundary(pausing)
    await pausing_boundary.open_graph("owner-dest")
    runner2 = _runner(pausing_boundary, store)
    task = asyncio.create_task(
        runner2.execute(_import_envelope("owner-dest", [source], invocation_id="cancel-import"))
    )
    await asyncio.wait_for(pausing.entered.wait(), timeout=5)
    assert dest.write_active is True
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert dest.write_active is False
    assert (await boundary.snapshot()).nodes == ()
    # Owner write guard was released on cancellation; a normal write succeeds.
    await boundary.mutate(GraphMutation.upsert_node(NodeRecord("after-cancel", ("Record",), {})))
    assert "after-cancel" in _snapshot_map(await boundary.snapshot())[0]


@pytest.mark.asyncio
async def test_import_grant_revocation_mid_import_fails_closed_and_releases_owner_write(
    private_factory: Any,
) -> None:
    store = _Store()
    source = await _persist(
        private_factory(),
        store,
        "revoke-source",
        [NodeRecord("revoke-node", ("Record",), {})],
        [],
    )
    dest = private_factory()

    class PausingAdapter(TraverseGraphAdapter):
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

    adapter = PausingAdapter(dest._client)
    boundary = GraphBoundary(adapter)
    await boundary.open_graph("revoke-dest")
    journal = MemoryOperationJournal()
    budget, _ledger = _budget()
    task = asyncio.create_task(
        _runner(boundary, store, journal=journal, budget=budget).execute(
            _import_envelope("revoke-dest", [source])
        )
    )
    await asyncio.wait_for(adapter.entered.wait(), timeout=5)
    assert dest.write_active is True
    dest.revoke()
    assert dest.active is False
    adapter.release.set()
    with pytest.raises(OperationImportMutationError) as caught:
        await asyncio.wait_for(task, timeout=5)
    assert caught.value.cause in {
        "import_mutation_failed",
        "import_readback_mismatch",
    }
    assert dest.write_active is False
    assert all(event.get("kind") != "result" for event in await _journal_events(journal))
    assert len(budget.pending()) == 1


@pytest.mark.asyncio
async def test_restore_and_alias_write_paths_acquire_private_owner_write(
    private_factory: Any,
) -> None:
    backend = private_factory()

    class PrivateMemoryAdapter(InMemoryGraphAdapter):
        def __init__(self) -> None:
            super().__init__(
                capabilities=replace(
                    GraphCapabilities.full(),
                    restore=True,
                    private_run_backend=True,
                )
            )
            self._backend = backend
            self._grant = backend.grant

        async def verify_private_backend(self) -> None:
            self._backend.verify_grant(self._grant)

        async def acquire_private_write(self) -> str:
            return await self._backend.acquire_private_write(self._grant)

        async def release_private_write(self, token: str) -> None:
            await self._backend.release_private_write(self._grant, token)

    adapter = PrivateMemoryAdapter()
    boundary = GraphBoundary(adapter)
    await boundary.open_graph("restore-dest")
    target_snapshot = GraphSnapshot(
        graph_id="restore-dest",
        version=1,
        nodes=(NodeRecord("restored", ("Record",), {"v": 1}),),
        edges=(),
    )
    draft = persist_snapshot(target_snapshot)

    acquired = asyncio.Event()
    release = asyncio.Event()

    async def hold_owner() -> None:
        token = await backend.acquire_private_write(backend.grant)
        acquired.set()
        try:
            await release.wait()
        finally:
            await backend.release_private_write(backend.grant, token)

    holder = asyncio.create_task(hold_owner())
    await asyncio.wait_for(acquired.wait(), timeout=5)
    try:
        with pytest.raises(GraphMutationConflictError):
            await boundary.restore(target_snapshot)
        assert (await boundary.snapshot()).nodes == ()
        runner = GraphOperationRunner(
            boundary,
            journal=MemoryOperationJournal(),
            authorized_scopes={"scope"},
            budget=_budget()[0],
            active_run_id="restore-run",
        )
        with pytest.raises(GraphMutationConflictError):
            await runner.execute(
                OperationEnvelope.state_restore(
                    {
                        "graph_id": "restore-dest",
                        "digest": draft.digest,
                        "artifact": draft.artifact,
                        "backend": "A1",
                    },
                    auth_scope="scope",
                    run_id="restore-run",
                    invocation_id="restore-a1-blocked",
                    budget=OperationBudget(account="host"),
                )
            )
        assert (await boundary.snapshot()).nodes == ()
    finally:
        release.set()
        await holder

    assert backend.write_active is False
    runner = GraphOperationRunner(
        boundary,
        journal=MemoryOperationJournal(),
        authorized_scopes={"scope"},
        budget=_budget()[0],
        active_run_id="restore-run",
    )
    restored = await runner.execute(
        OperationEnvelope.state_restore(
            {
                "graph_id": "restore-dest",
                "digest": draft.digest,
                "artifact": draft.artifact,
                "backend": "A1",
            },
            auth_scope="scope",
            run_id="restore-run",
            invocation_id="restore-a1-success",
            budget=OperationBudget(account="host"),
        )
    )
    assert restored.value.backend == "A1"
    assert set(_snapshot_map(await boundary.snapshot())[0]) == {"restored"}
    assert backend.write_active is False


@pytest.mark.asyncio
async def test_import_session_change_pending_reconcile_and_idempotent_retry(
    private_factory: Any,
) -> None:
    store = _Store()
    source = await _persist(
        private_factory(),
        store,
        "session-source",
        [NodeRecord("session-node", ("Record",), {"v": 1})],
        [],
    )
    dest = private_factory()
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

    adapter = RotatingSessionAdapter(dest._client)
    assert adapter.capabilities.private_run_backend is True
    boundary = GraphBoundary(adapter)
    await boundary.open_graph("stateful-dest")
    await boundary.bootstrap_state_session(run_id, session_id="sess-original")
    journal = MemoryOperationJournal()
    budget, ledger = _budget()
    runner = _runner(boundary, store, journal=journal, budget=budget)
    adapter.rotate = True

    with pytest.raises(StateSessionError) as caught:
        await runner.execute(_import_envelope("stateful-dest", [source], run_id=run_id))
    assert caught.value.reason == "state_session_changed"
    assert all(event.get("kind") != "result" for event in await _journal_events(journal))
    assert dest.write_active is False
    pending = budget.pending()
    assert len(pending) == 1
    assert pending[0].reserved_milli == 10
    assert ledger.release_calls == []
    nodes, _ = _snapshot_map(await boundary.snapshot())
    assert set(nodes) == {"session-node"}

    old_invocation = pending[0].request.invocation_id
    budget.reconcile_invocation(old_invocation, release=True)
    assert budget.pending() == ()
    assert len(ledger.release_calls) == 1

    retried = await runner.execute(_import_envelope("stateful-dest", [source], run_id=run_id))
    assert retried.replayed is False
    assert retried.value.imported_node_count == 0
    assert retried.value.existing_node_count == 1
    assert retried.value.applied == 0
    assert retried.state_session == "sess-rotated"
    assert dest.write_active is False


@pytest.mark.asyncio
async def test_import_partial_mutation_failure_pending_reconcilable_no_rollback(
    private_factory: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    store = _Store()
    source = await _persist(
        private_factory(),
        store,
        "partial-source",
        [
            NodeRecord("first-node", ("Record",), {"i": 1}),
            NodeRecord("second-node", ("Record",), {"i": 2}),
        ],
        [],
    )
    dest = private_factory()
    adapter = dest.adapter()
    boundary = GraphBoundary(adapter)
    await boundary.open_graph("partial-dest")
    journal = MemoryOperationJournal()
    budget, ledger = _budget()
    runner = _runner(boundary, store, journal=journal, budget=budget)

    calls = {"n": 0}
    real_upsert = dest._client.upsert_node

    def flaky_upsert(node: NodeRecord, *, graph_id: str) -> int:
        calls["n"] += 1
        if calls["n"] == 2:
            raise RuntimeError("injected partial mutation failure")
        return real_upsert(node, graph_id=graph_id)

    monkeypatch.setattr(dest._client, "upsert_node", flaky_upsert)
    with pytest.raises(OperationImportMutationError) as caught:
        await runner.execute(_import_envelope("partial-dest", [source]))
    assert caught.value.cause in {"import_mutation_failed", "import_readback_mismatch"}
    assert calls["n"] == 2
    assert all(event.get("kind") != "result" for event in await _journal_events(journal))
    assert dest.write_active is False
    pending = budget.pending()
    assert len(pending) == 1
    assert ledger.release_calls == []
    assert ledger.settle_calls == []

    nodes, _ = _snapshot_map(await boundary.snapshot())
    assert "first-node" in nodes and "second-node" not in nodes
    pending_id = pending[0].request.invocation_id
    budget.reconcile_invocation(pending_id, release=True)
    assert len(ledger.release_calls) == 1

    calls_before = calls["n"]
    with pytest.raises(OperationReplayError):
        await runner.execute(_import_envelope("partial-dest", [source]))
    assert calls["n"] == calls_before
    monkeypatch.setattr(dest._client, "upsert_node", real_upsert)
    await boundary.mutate(GraphMutation.upsert_node(NodeRecord("after-partial", ("Record",), {})))
    assert "after-partial" in _snapshot_map(await boundary.snapshot())[0]


@pytest.mark.asyncio
async def test_import_readback_detects_concurrent_rogue_change_and_fails_closed(
    private_factory: Any,
) -> None:
    store = _Store()
    source = await _persist(
        private_factory(),
        store,
        "readback-source",
        [NodeRecord("readback-node", ("Record",), {})],
        [],
    )
    dest = private_factory()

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
                self._client.upsert_node(
                    NodeRecord("rogue-direct", ("Record",), {}), graph_id=graph_id
                )
            return result

    adapter = RogueWriteAdapter(dest._client)
    boundary = GraphBoundary(adapter)
    await boundary.open_graph("readback-dest")
    journal = MemoryOperationJournal()
    budget, _ledger = _budget()
    with pytest.raises(OperationImportMutationError) as caught:
        await _runner(boundary, store, journal=journal, budget=budget).execute(
            _import_envelope("readback-dest", [source])
        )
    assert caught.value.cause == "import_readback_mismatch"
    assert all(event.get("kind") != "result" for event in await _journal_events(journal))
    assert dest.write_active is False
    assert len(budget.pending()) == 1
    nodes, _ = _snapshot_map(await boundary.snapshot())
    assert set(nodes) == {"readback-node", "rogue-direct"}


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


def test_projection_digest_is_deterministic_versioned_and_detects_every_tamper() -> None:
    nodes = (
        NodeRecord("n-b", ("Record",), {"title": "B", "locator": "chars:5-9"}),
        NodeRecord("n-a", ("TextUnit", "Record"), {"title": "A", "nested": {"x": [1, 2]}}),
    )
    edges = (
        EdgeRecord("e-b", "n-b", "n-a", "NEXT", {"weight": 2}),
        EdgeRecord("e-a", "n-a", "n-b", "MENTIONS", {"label": "x"}),
    )
    base = GraphSnapshot(graph_id="graph-a", version=3, nodes=nodes, edges=edges)
    projection = graph_state_projection(base)
    assert projection["projection"] == GRAPH_STATE_PROJECTION_VERSION
    assert GRAPH_STATE_PROJECTION_VERSION == "swe.graph.projection.v1"
    assert projection["graph_id"] == "graph-a"
    assert "version" not in projection
    assert [node["id"] for node in projection["nodes"]] == ["n-a", "n-b"]
    assert [edge["id"] for edge in projection["edges"]] == ["e-a", "e-b"]
    digest = graph_state_projection_digest(base)
    assert len(digest) == 64 and int(digest, 16) >= 0
    # Node/edge input order does not change the sorted deterministic digest.
    reordered = GraphSnapshot(
        graph_id="graph-a",
        version=3,
        nodes=tuple(reversed(nodes)),
        edges=tuple(reversed(edges)),
    )
    assert graph_state_projection_digest(reordered) == digest
    # Adapter-local snapshot version is deliberately not part of the portable
    # content projection: unchanged content under another adapter/revision has
    # the same digest.
    assert (
        graph_state_projection_digest(
            GraphSnapshot(graph_id="graph-a", version=0, nodes=nodes, edges=edges)
        )
        == digest
    )
    assert (
        graph_state_projection_digest(
            GraphSnapshot(graph_id="graph-a", version=99, nodes=nodes, edges=edges)
        )
        == digest
    )
    # Every lossless content field change changes the digest.
    tampered = [
        GraphSnapshot(
            graph_id="graph-b", version=3, nodes=nodes, edges=edges
        ),
        replace(
            base,
            nodes=(
                replace(nodes[0], kinds=("Other",)),
                nodes[1],
            ),
        ),
        replace(
            base,
            nodes=(
                replace(nodes[0], properties={"title": "B", "locator": "chars:5-10"}),
                nodes[1],
            ),
        ),
        replace(
            base,
            nodes=(
                nodes[0],
                replace(nodes[1], properties={"title": "A", "nested": {"x": [1, 3]}}),
            ),
        ),
        replace(
            base,
            edges=(replace(edges[0], kind="OTHER"), edges[1]),
        ),
        replace(
            base,
            edges=(
                replace(edges[0], source_id="n-a"),
                edges[1],
            ),
        ),
        replace(
            base,
            edges=(
                replace(edges[0], target_id="n-b"),
                edges[1],
            ),
        ),
        replace(
            base,
            edges=(
                replace(edges[0], properties={"weight": 3}),
                edges[1],
            ),
        ),
        replace(base, nodes=(*nodes, NodeRecord("n-extra", ("Record",), {}))),
        replace(base, edges=(*edges, EdgeRecord("e-extra", "n-a", "n-a", "SELF", {}))),
    ]
    for mutated in tampered:
        assert graph_state_projection_digest(mutated) != digest
    nfd = replace(
        base,
        nodes=(NodeRecord("n", ("Record",), {"locator": "cafe\u0301"}),),
        edges=(),
    )
    nfc = replace(
        base,
        nodes=(NodeRecord("n", ("Record",), {"locator": "caf\u00e9"}),),
        edges=(),
    )
    crlf = replace(
        base,
        nodes=(NodeRecord("n", ("Record",), {"locator": "a\r\nb"}),),
        edges=(),
    )
    lf = replace(
        base,
        nodes=(NodeRecord("n", ("Record",), {"locator": "a\nb"}),),
        edges=(),
    )
    assert graph_state_projection_digest(nfd) != graph_state_projection_digest(nfc)
    assert graph_state_projection_digest(crlf) != graph_state_projection_digest(lf)


@pytest.mark.asyncio
async def test_import_state_v2_real_traverse_projection_covers_destination_extras_and_replay(
    private_factory: Any,
) -> None:
    store = _Store()
    source_a = await _persist(
        private_factory(),
        store,
        "v2-source-a",
        [NodeRecord("n-a", ("TextUnit",), {"locator": "chars:0-4", "text": "a"})],
        [EdgeRecord("e-a", "n-a", "n-a", "NEXT", {"kind_prop": "a"})],
    )
    source_b = await _persist(
        private_factory(),
        store,
        "v2-source-b",
        [NodeRecord("n-b", ("TextUnit",), {"locator": "chars:4-8", "text": "b"})],
        [],
    )
    dest = private_factory()
    boundary = GraphBoundary(dest.adapter())
    await boundary.open_graph("v2-dest")
    await boundary.mutate(
        GraphMutation.upsert_node(
            NodeRecord("n-extra", ("Record",), {"locator": "chars:9-10"})
        )
    )
    journal = MemoryOperationJournal()
    budget, _ledger = _budget()
    runner = _runner(boundary, store, journal=journal, budget=budget)
    envelope = _import_envelope_v2("v2-dest", [source_a, source_b])
    result = await runner.execute(envelope)
    value = result.value
    assert isinstance(value, ImportStateV2Result)
    assert value.projection_version == GRAPH_STATE_PROJECTION_VERSION
    assert value.projection_digest == graph_state_projection_digest(
        await boundary.snapshot()
    )
    assert len(value.projection_digest) == 64
    assert value.node_count == 2
    assert value.edge_count == 1
    assert value.imported_node_count == 2
    assert value.imported_edge_count == 1
    assert value.existing_node_count == 0
    assert value.duplicate_node_count == 0
    snapshot = await boundary.snapshot()
    nodes, edges = _snapshot_map(snapshot)
    assert set(nodes) == {"n-a", "n-b", "n-extra"}
    assert set(edges) == {"e-a"}
    assert nodes["n-extra"]["properties"] == {"locator": "chars:9-10"}
    projection = graph_state_projection(snapshot)
    assert projection == {
        "projection": "swe.graph.projection.v1",
        "graph_id": "v2-dest",
        "nodes": projection["nodes"],
        "edges": projection["edges"],
    }
    assert "version" not in projection
    assert {node["id"] for node in projection["nodes"]} == {
        "n-a",
        "n-b",
        "n-extra",
    }
    # The unchanged real Traverse destination observed through a fresh public
    # adapter/boundary has a different adapter-local snapshot version but the
    # same portable content projection digest.
    fresh_boundary = GraphBoundary(dest.adapter())
    await fresh_boundary.open_graph("v2-dest")
    fresh_snapshot = await fresh_boundary.snapshot()
    assert fresh_snapshot.version != snapshot.version
    assert graph_state_projection(fresh_snapshot) == projection
    assert graph_state_projection_digest(fresh_snapshot) == value.projection_digest

    # Same exact envelope replays the verified receipt and digest without mutation.
    replayed = await runner.execute(envelope)
    assert replayed.replayed is True
    assert isinstance(replayed.value, ImportStateV2Result)
    assert replayed.value.projection_digest == value.projection_digest
    assert replayed.value.to_json() == value.to_json()
    assert graph_state_projection_digest(await boundary.snapshot()) == value.projection_digest
    # Changed exact-reference inputs under the same journal identity fail closed.
    changed = _import_envelope_v2("v2-dest", [source_b, source_a])
    with pytest.raises(OperationReplayError):
        await runner.execute(changed)

    # Tampering the real Traverse snapshot changes the public projection digest
    # for every node/edge/locator/property/kind mutation; it no longer equals
    # the verified import receipt.
    live = await boundary.snapshot()
    node_a = next(node for node in live.nodes if node.node_id == "n-a")
    edge_a = live.edges[0]
    for mutated in (
        replace(
            live,
            nodes=(
                replace(node_a, kinds=("Other",)),
                *(node for node in live.nodes if node.node_id != "n-a"),
            ),
        ),
        replace(
            live,
            nodes=(
                replace(node_a, properties={**dict(node_a.properties), "locator": "chars:0-5"}),
                *(node for node in live.nodes if node.node_id != "n-a"),
            ),
        ),
        replace(
            live,
            edges=(replace(edge_a, kind="BOGUS"),),
        ),
        replace(
            live,
            edges=(*live.edges, EdgeRecord("bogus", "n-a", "n-a", "SELF", {})),
        ),
    ):
        assert graph_state_projection_digest(mutated) != value.projection_digest
    # A real content mutation through the public boundary changes the digest
    # and is observed identically through another public adapter/boundary.
    await boundary.mutate(
        GraphMutation.upsert_node(
            NodeRecord("n-after", ("Record",), {"locator": "chars:11-12"})
        )
    )
    changed_boundary_snapshot = await boundary.snapshot()
    fresh_after = GraphBoundary(dest.adapter())
    await fresh_after.open_graph("v2-dest")
    fresh_after_snapshot = await fresh_after.snapshot()
    assert graph_state_projection_digest(
        changed_boundary_snapshot
    ) == graph_state_projection_digest(fresh_after_snapshot)
    assert graph_state_projection_digest(
        changed_boundary_snapshot
    ) != value.projection_digest


@pytest.mark.asyncio
async def test_import_state_v2_session_change_pending_no_result_and_retry_digest(
    private_factory: Any,
) -> None:
    store = _Store()
    source = await _persist(
        private_factory(),
        store,
        "v2-session-source",
        [NodeRecord("v2-session-node", ("Record",), {"v": 1})],
        [],
    )
    dest = private_factory()
    run_id = "v2-stateful-import-run"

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
                    {"key": key, "session_id": "sess-v2-rotated"},
                )
            return result

    adapter = RotatingSessionAdapter(dest._client)
    boundary = GraphBoundary(adapter)
    await boundary.open_graph("v2-stateful-dest")
    await boundary.bootstrap_state_session(run_id, session_id="sess-v2-original")
    journal = MemoryOperationJournal()
    budget, ledger = _budget()
    runner = _runner(boundary, store, journal=journal, budget=budget)
    adapter.rotate = True
    with pytest.raises(StateSessionError) as caught:
        await runner.execute(
            _import_envelope_v2(
                "v2-stateful-dest", [source], run_id=run_id
            )
        )
    assert caught.value.reason == "state_session_changed"
    assert all(event.get("kind") != "result" for event in await _journal_events(journal))
    assert dest.write_active is False
    pending = budget.pending()
    assert len(pending) == 1
    budget.reconcile_invocation(pending[0].request.invocation_id, release=True)
    assert len(ledger.release_calls) == 1
    retried = await runner.execute(
        _import_envelope_v2("v2-stateful-dest", [source], run_id=run_id)
    )
    assert isinstance(retried.value, ImportStateV2Result)
    assert retried.state_session == "sess-v2-rotated"
    assert retried.value.projection_version == GRAPH_STATE_PROJECTION_VERSION
    assert retried.value.projection_digest == graph_state_projection_digest(
        await boundary.snapshot()
    )
    assert dest.write_active is False


@pytest.mark.asyncio
async def test_import_state_v1_result_schema_remains_frozen_without_projection_fields(
    private_factory: Any,
) -> None:
    store = _Store()
    source = await _persist(
        private_factory(),
        store,
        "v1-source",
        [NodeRecord("v1-node", ("Record",), {"v": 1})],
        [],
    )
    dest = private_factory()
    boundary = GraphBoundary(dest.adapter())
    await boundary.open_graph("v1-dest")
    runner = _runner(boundary, store)
    result = await runner.execute(_import_envelope("v1-dest", [source]))
    assert type(result.value) is ImportStateResult
    assert "projection_version" not in result.value.to_json()
    assert "projection_digest" not in result.value.to_json()
    parsed = ImportStateResult.from_json(result.value.to_json())
    assert parsed == result.value
    v2_result = await runner.execute(
        _import_envelope_v2("v1-dest", [source], invocation_id="import-v2-1")
    )
    assert type(v2_result.value) is ImportStateV2Result
    assert v2_result.value.projection_version == GRAPH_STATE_PROJECTION_VERSION
    assert v2_result.value.node_count == result.value.node_count
    assert v2_result.value.projection_digest == graph_state_projection_digest(
        await boundary.snapshot()
    )


@pytest.mark.asyncio
async def test_import_state_v2_replay_rejects_malformed_projection_receipt(
    private_factory: Any,
) -> None:
    store = _Store()
    source = await _persist(
        private_factory(),
        store,
        "v2-replay-source",
        [NodeRecord("v2-replay-node", ("Record",), {"v": 1})],
        [],
    )
    dest = private_factory()
    boundary = GraphBoundary(dest.adapter())
    await boundary.open_graph("v2-replay-dest")
    journal = MemoryOperationJournal()
    runner = _runner(boundary, store, journal=journal, budget=_budget()[0])
    envelope = _import_envelope_v2("v2-replay-dest", [source])
    first = await runner.execute(envelope)
    assert isinstance(first.value, ImportStateV2Result)
    events = journal._events[envelope.idempotency_key]  # type: ignore[attr-defined]
    result_event = next(event for event in events if event["kind"] == "result")
    result_event["metadata"]["value"].pop("projection_digest")
    with pytest.raises(OperationReplayError):
        await runner.execute(envelope)
    assert ImportStateV2Result.from_json(first.value.to_json()) == first.value
    for bad in ("0" * 63, "Z" * 64):
        payload = first.value.to_json()
        payload["projection_digest"] = bad
        with pytest.raises(OperationInputError):
            ImportStateV2Result.from_json(payload)
    payload = first.value.to_json()
    payload["projection_version"] = "other.v1"
    with pytest.raises(OperationInputError):
        ImportStateV2Result.from_json(payload)
