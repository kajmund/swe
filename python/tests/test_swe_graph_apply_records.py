"""Generic append-only ``graph.apply_records.v1`` over managed private backends.

Real Traverse servers are started through ``ManagedPrivateTraverseBackend``:
each run workspace has its own isolated local server instance, fresh random
endpoint/credentials and a revocable owner-process grant. No network or paid
call is involved.
"""

from __future__ import annotations

import asyncio
import json
from dataclasses import replace
from typing import Any

import pytest

from swe.budget import BudgetRequest, RuntimeBudget
from swe.graph_boundary import (
    EdgeRecord,
    GraphBoundary,
    GraphMutation,
    NodeRecord,
)
from swe.graph_operation import (
    GraphOperationRunner,
    MemoryOperationJournal,
    OperationApplyConflictError,
    OperationBudget,
    OperationEnvelope,
)
from swe.graph_state import (
    GRAPH_STATE_PROJECTION_VERSION,
    graph_state_projection_digest,
)
from swe.traverse_host import (
    ManagedPrivateTraverseBackend,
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


def _runner(
    boundary: GraphBoundary,
    *,
    journal: MemoryOperationJournal | None = None,
    budget: RuntimeBudget | None = None,
) -> GraphOperationRunner:
    return GraphOperationRunner(
        boundary,
        journal=journal if journal is not None else MemoryOperationJournal(),
        authorized_scopes={"scope"},
        budget=budget if budget is not None else _budget()[0],
    )


def _node_json(node: NodeRecord) -> dict[str, Any]:
    return {
        "id": node.node_id,
        "kinds": list(node.kinds),
        "properties": dict(node.properties),
    }


def _edge_json(edge: EdgeRecord) -> dict[str, Any]:
    return {
        "id": edge.edge_id,
        "source": edge.source_id,
        "target": edge.target_id,
        "kind": edge.kind,
        "properties": dict(edge.properties),
    }


def _apply_envelope(
    graph_id: str,
    nodes: list[NodeRecord],
    edges: list[EdgeRecord],
    *,
    run_id: str = "apply-run",
    invocation_id: str = "apply-1",
) -> OperationEnvelope:
    return OperationEnvelope.graph_apply_records(
        {
            "graph_id": graph_id,
            "nodes": [_node_json(node) for node in nodes],
            "edges": [_edge_json(edge) for edge in edges],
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
async def test_apply_records_into_nonempty_private_graph_is_additive_and_idempotent(
    private_factory: Any,
) -> None:
    backend = private_factory()
    boundary = GraphBoundary(backend.adapter())
    await boundary.open_graph("apply-dest")
    existing = NodeRecord("existing", ("Record",), {"locator": "chars:0-7"})
    await boundary.mutate(GraphMutation.upsert_node(existing))

    journal = MemoryOperationJournal()
    budget, ledger = _budget()
    runner = _runner(boundary, journal=journal, budget=budget)
    nodes = [
        existing,
        NodeRecord("new-node", ("Record",), {"locator": "chars:8-12", "n": 1}),
    ]
    edges = [
        EdgeRecord(
            "new-edge", "new-node", "existing", "LINKS", {"weight": 2}
        )
    ]
    envelope = _apply_envelope("apply-dest", nodes, edges)
    result = await runner.execute(envelope)

    assert result.replayed is False
    value = result.value
    assert value.graph_id == "apply-dest"
    assert value.node_count == 2
    assert value.edge_count == 1
    assert value.inserted_node_count == 1
    assert value.inserted_edge_count == 1
    assert value.existing_node_count == 1
    assert value.existing_edge_count == 0
    assert value.applied == 2
    snapshot = await boundary.snapshot()
    assert value.projection_version == GRAPH_STATE_PROJECTION_VERSION
    assert value.projection_digest == graph_state_projection_digest(snapshot)
    serialized = json.dumps(value.to_json(), sort_keys=True)
    assert "new-node" not in serialized and "new-edge" not in serialized
    assert "locator" not in serialized
    journal_text = json.dumps(await journal.events(envelope.idempotency_key), sort_keys=True)
    assert "new-node" not in journal_text and "new-edge" not in journal_text
    assert "locator" not in journal_text
    assert backend.write_active is False
    assert len(ledger.reserve_calls) == 1 and len(ledger.settle_calls) == 1

    nodes_after, edges_after = _snapshot_map(snapshot)
    assert set(nodes_after) == {"existing", "new-node"}
    assert nodes_after["existing"] == {
        "kinds": ["Record"],
        "properties": {"locator": "chars:0-7"},
    }
    assert nodes_after["new-node"] == {
        "kinds": ["Record"],
        "properties": {"locator": "chars:8-12", "n": 1},
    }
    assert edges_after["new-edge"] == {
        "source": "new-node",
        "target": "existing",
        "kind": "LINKS",
        "properties": {"weight": 2},
    }

    replayed = await runner.execute(envelope)
    assert replayed.replayed is True
    assert replayed.value == value
    assert len(ledger.reserve_calls) == 1 and len(ledger.settle_calls) == 1

    second = await runner.execute(
        _apply_envelope("apply-dest", nodes, edges, invocation_id="apply-2")
    )
    assert second.replayed is False
    assert second.value.inserted_node_count == 0
    assert second.value.inserted_edge_count == 0
    assert second.value.existing_node_count == 2
    assert second.value.existing_edge_count == 1
    assert second.value.applied == 0
    assert _snapshot_map(await boundary.snapshot()) == (nodes_after, edges_after)


@pytest.mark.asyncio
async def test_apply_records_rejects_node_edge_and_endpoint_conflicts_before_mutation(
    private_factory: Any,
) -> None:
    backend = private_factory()
    boundary = GraphBoundary(backend.adapter())
    await boundary.open_graph("conflict-dest")
    await boundary.mutate(
        GraphMutation.upsert_node(NodeRecord("a", ("Record",), {"v": "old"})),
        GraphMutation.upsert_node(NodeRecord("b", ("Record",), {})),
        GraphMutation.upsert_edge(
            EdgeRecord("e", "a", "b", "LINKS", {"w": 1})
        ),
    )
    before = _snapshot_map(await boundary.snapshot())
    journal = MemoryOperationJournal()
    runner = _runner(boundary, journal=journal)

    node_conflict = _apply_envelope(
        "conflict-dest",
        [
            NodeRecord("a", ("Record",), {"v": "new"}),
            NodeRecord("new-node", ("Record",), {}),
        ],
        [],
        invocation_id="node-conflict",
    )
    with pytest.raises(OperationApplyConflictError, match="node 'a'"):
        await runner.execute(node_conflict)
    assert _snapshot_map(await boundary.snapshot()) == before
    assert all(event.get("kind") != "result" for event in await _journal_events(journal))
    assert backend.write_active is False

    edge_conflict = _apply_envelope(
        "conflict-dest",
        [],
        [EdgeRecord("e", "a", "b", "LINKS", {"w": 2})],
        invocation_id="edge-conflict",
    )
    with pytest.raises(OperationApplyConflictError, match="edge 'e'"):
        await runner.execute(edge_conflict)
    assert _snapshot_map(await boundary.snapshot()) == before
    assert backend.write_active is False

    dangling = _apply_envelope(
        "conflict-dest",
        [NodeRecord("new-node", ("Record",), {})],
        [EdgeRecord("dangling", "new-node", "missing", "LINKS", {})],
        invocation_id="dangling",
    )
    with pytest.raises(OperationApplyConflictError, match="endpoint outside"):
        await runner.execute(dangling)
    assert _snapshot_map(await boundary.snapshot()) == before
    assert backend.write_active is False
    assert all(event.get("kind") != "result" for event in await _journal_events(journal))


def test_apply_records_envelope_validates_inputs_and_uses_lossless_identity() -> None:
    from swe.graph_operation import ApplyRecordsResult, OperationInputError

    def envelope(
        graph_id: str = "dest",
        run_id: str = "run",
        *,
        nodes: list[dict[str, Any]] | None = None,
        edges: list[dict[str, Any]] | None = None,
    ) -> OperationEnvelope:
        return OperationEnvelope.graph_apply_records(
            {
                "graph_id": graph_id,
                "nodes": (
                    nodes
                    if nodes is not None
                    else [
                        {
                            "id": "n",
                            "kinds": ["Record"],
                            "properties": {"locator": "café"},
                        }
                    ]
                ),
                "edges": edges if edges is not None else [],
            },
            auth_scope="scope",
            run_id=run_id,
            invocation_id="apply-1",
        )

    with pytest.raises(OperationInputError):
        envelope(nodes=[], edges=[])
    with pytest.raises(OperationInputError):
        envelope(
            nodes=[
                {"id": "n", "kinds": ["Record"], "properties": {}},
                {"id": "n", "kinds": ["Record"], "properties": {}},
            ]
        )
    with pytest.raises(OperationInputError):
        envelope(
            nodes=[
                {"id": "n", "kinds": ["Record"], "properties": {}},
                {"id": "m", "kinds": ["Record"], "properties": {}},
            ],
            edges=[
                {
                    "id": "e",
                    "source": "n",
                    "target": "m",
                    "kind": "LINKS",
                    "properties": {},
                },
                {
                    "id": "e",
                    "source": "n",
                    "target": "m",
                    "kind": "LINKS",
                    "properties": {},
                },
            ],
        )
    with pytest.raises(OperationInputError):
        OperationEnvelope.graph_apply_records(
            {"graph_id": "dest", "nodes": [], "edges": [], "policy": {}},
            auth_scope="scope",
            run_id="run",
            invocation_id="apply-1",
        )
    with pytest.raises(OperationInputError):
        envelope(nodes=[{"id": "n", "kinds": ["Record"], "properties": {"x": object()}}])

    nfd = envelope("run-é", "run-é")
    nfc = envelope("run-é", "run-é")
    crlf = envelope("run\r\n1", "run\r\n1")
    lf = envelope("run\n1", "run\n1")
    assert nfd.operation == "graph.apply_records.v1"
    assert nfd.idempotency_key != nfc.idempotency_key
    assert nfd.input_digest != nfc.input_digest
    assert crlf.idempotency_key != lf.idempotency_key
    assert crlf.input_digest != lf.input_digest
    flag_true = envelope(
        nodes=[{"id": "n", "kinds": ["Record"], "properties": {"flag": True}}]
    )
    flag_one = envelope(
        nodes=[{"id": "n", "kinds": ["Record"], "properties": {"flag": 1}}]
    )
    flag_float = envelope(
        nodes=[{"id": "n", "kinds": ["Record"], "properties": {"flag": 1.0}}]
    )
    assert flag_true.input_digest != flag_one.input_digest
    assert flag_one.input_digest != flag_float.input_digest
    from swe.graph_operation import ApplyRecordsInputs

    typed_envelope = OperationEnvelope.graph_apply_records(
        ApplyRecordsInputs(
            graph_id="dest",
            nodes=(NodeRecord("n", ("Record",), {"flag": True}),),
            edges=(),
        ),
        auth_scope="scope",
        run_id="run",
        invocation_id="typed",
    )
    assert typed_envelope.parsed_inputs == ApplyRecordsInputs(
        graph_id="dest",
        nodes=(NodeRecord("n", ("Record",), {"flag": True}),),
        edges=(),
    )

    good = {
        "graph_id": "dest",
        "node_count": 1,
        "edge_count": 0,
        "inserted_node_count": 1,
        "inserted_edge_count": 0,
        "existing_node_count": 0,
        "existing_edge_count": 0,
        "applied": 1,
        "projection_version": "swe.graph.projection.v1",
        "projection_digest": "a" * 64,
    }
    parsed = ApplyRecordsResult.from_json(good)
    assert parsed.to_json() == good
    for field_name, bad in (
        ("projection_digest", "short"),
        ("projection_version", "other.v1"),
        ("applied", 2),
        ("node_count", 3),
        ("inserted_node_count", -1),
    ):
        payload = dict(good)
        payload[field_name] = bad
        with pytest.raises(OperationInputError):
            ApplyRecordsResult.from_json(payload)
    missing = dict(good)
    missing.pop("projection_digest")
    with pytest.raises(OperationInputError):
        ApplyRecordsResult.from_json(missing)


@pytest.mark.asyncio
async def test_apply_records_exact_type_conflict_and_changed_replay_fail_closed(
    private_factory: Any,
) -> None:
    from swe.graph_operation import OperationReplayError

    backend = private_factory()
    boundary = GraphBoundary(backend.adapter())
    await boundary.open_graph("types-dest")
    journal = MemoryOperationJournal()
    runner = _runner(boundary, journal=journal)
    first = _apply_envelope(
        "types-dest",
        [NodeRecord("flag-node", ("Record",), {"flag": True})],
        [],
        invocation_id="flag-true",
    )
    first_result = await runner.execute(first)
    assert first_result.value.inserted_node_count == 1
    before = _snapshot_map(await boundary.snapshot())

    one = _apply_envelope(
        "types-dest",
        [NodeRecord("flag-node", ("Record",), {"flag": 1})],
        [],
        invocation_id="flag-one",
    )
    with pytest.raises(OperationApplyConflictError, match="flag-node"):
        await runner.execute(one)
    assert _snapshot_map(await boundary.snapshot()) == before
    assert backend.write_active is False

    changed = _apply_envelope(
        "types-dest",
        [NodeRecord("other-node", ("Record",), {})],
        [],
        invocation_id="flag-true",
    )
    with pytest.raises(OperationReplayError):
        await runner.execute(changed)
    nodes_after, _ = _snapshot_map(await boundary.snapshot())
    assert set(nodes_after) == {"flag-node"}
    assert backend.write_active is False


@pytest.fixture()
def shared_server():
    binary = find_traverse_server()
    if binary is None:
        pytest.skip("traverse-server 0.9.2 vendor binary is not installed")
    with TraverseServer(binary=binary, memory_limit="256MB") as server:
        yield server


@pytest.mark.asyncio
async def test_apply_records_requires_active_managed_private_grant_before_mutation(
    private_factory: Any, shared_server: Any
) -> None:
    from swe.graph_boundary import GraphCapabilities, PrivateBackendGrantError
    from swe.graph_operation import OperationCapabilityError
    from swe.traverse_host import TraverseGraphAdapter

    shared_adapter = TraverseGraphAdapter(shared_server.client)
    assert shared_adapter.capabilities.private_run_backend is False
    shared_boundary = GraphBoundary(shared_adapter)
    await shared_boundary.open_graph("shared-apply-dest")
    budget, ledger = _budget()
    journal = MemoryOperationJournal()
    runner = _runner(shared_boundary, journal=journal, budget=budget)
    with pytest.raises(OperationCapabilityError) as caught:
        await runner.execute(
            _apply_envelope(
                "shared-apply-dest",
                [NodeRecord("n", ("Record",), {})],
                [],
            )
        )
    assert caught.value.capability == "private_run_backend"
    assert ledger.reserve_calls == []
    assert (await shared_boundary.snapshot()).nodes == ()
    assert all(event.get("kind") != "result" for event in await _journal_events(journal))

    fake_caps = replace(
        GraphCapabilities(query=True, mutate=True, snapshot=True, pagination=True),
        private_run_backend=True,
    )
    fake_adapter = TraverseGraphAdapter(
        shared_server.client, capabilities=fake_caps
    )
    assert fake_adapter.capabilities.private_run_backend is True
    fake_boundary = GraphBoundary(fake_adapter)
    with pytest.raises(PrivateBackendGrantError):
        await fake_boundary.open_graph("fake-apply-dest")

    private_backend = private_factory()
    private_boundary = GraphBoundary(private_backend.adapter())
    await private_boundary.open_graph("revoked-apply-dest")
    private_backend.revoke()
    revoked_budget, revoked_ledger = _budget()
    with pytest.raises(PrivateBackendGrantError):
        await _runner(
            private_boundary, budget=revoked_budget
        ).execute(
            _apply_envelope(
                "revoked-apply-dest",
                [NodeRecord("n", ("Record",), {})],
                [],
            )
        )
    assert revoked_ledger.reserve_calls == []


@pytest.mark.asyncio
async def test_apply_records_serializes_all_owner_writes_across_preflight_mutate_readback(
    private_factory: Any,
) -> None:
    from swe.graph_boundary import (
        GraphCapabilities,
        GraphMutationConflictError,
        GraphSnapshot,
    )
    from swe.traverse_host import TraverseGraphAdapter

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
    await boundary.open_graph("serialize-apply-dest")
    journal = MemoryOperationJournal()
    budget, _ledger = _budget()
    runner = _runner(boundary, journal=journal, budget=budget)

    task = asyncio.create_task(
        runner.execute(
            _apply_envelope(
                "serialize-apply-dest",
                [
                    NodeRecord("a", ("Record",), {}),
                    NodeRecord("b", ("Record",), {}),
                ],
                [EdgeRecord("e", "a", "b", "LINKS", {})],
            )
        )
    )
    await asyncio.wait_for(adapter.phase_entered[0].wait(), timeout=5)
    assert dest.write_active is True

    other_adapter = dest.adapter()
    other_boundary = GraphBoundary(other_adapter)
    await other_boundary.open_graph("serialize-apply-dest")
    with pytest.raises(GraphMutationConflictError):
        await other_boundary.mutate(
            GraphMutation.upsert_node(NodeRecord("concurrent-swe", ("Record",), {}))
        )
    raw_adapter = TraverseGraphAdapter(
        dest._client,
        capabilities=GraphCapabilities(
            query=True, mutate=True, snapshot=True, pagination=True
        ),
    )
    assert raw_adapter.capabilities.private_run_backend is True
    raw_boundary = GraphBoundary(raw_adapter)
    await raw_boundary.open_graph("serialize-apply-dest")
    with pytest.raises(GraphMutationConflictError):
        await raw_boundary.mutate(
            GraphMutation.upsert_node(NodeRecord("descriptor-bypass", ("Record",), {}))
        )
    with pytest.raises(GraphMutationConflictError):
        await other_boundary.restore(
            GraphSnapshot(graph_id="serialize-apply-dest", version=0, nodes=(), edges=())
        )
    assert (await raw_boundary.snapshot()).nodes == ()

    adapter.phase_release[0].set()
    await asyncio.wait_for(adapter.phase_entered[1].wait(), timeout=5)
    assert dest.write_active is True
    with pytest.raises(GraphMutationConflictError):
        await other_boundary.mutate(
            GraphMutation.upsert_node(NodeRecord("during-readback", ("Record",), {}))
        )
    nodes_during_readback, _ = _snapshot_map(await raw_boundary.snapshot())
    assert set(nodes_during_readback) == {"a", "b"}

    adapter.phase_release[1].set()
    result = await asyncio.wait_for(task, timeout=5)
    assert result.value.inserted_node_count == 2
    assert result.value.inserted_edge_count == 1
    assert dest.write_active is False
    await other_boundary.mutate(
        GraphMutation.upsert_node(NodeRecord("after-apply", ("Record",), {}))
    )
    assert "after-apply" in _snapshot_map(await other_boundary.snapshot())[0]


@pytest.mark.asyncio
async def test_apply_records_active_owner_writer_conflict_and_cancel_release(
    private_factory: Any,
) -> None:
    from swe.traverse_host import TraverseGraphAdapter

    dest = private_factory()
    adapter = dest.adapter()
    boundary = GraphBoundary(adapter)
    await boundary.open_graph("owner-apply-dest")
    journal = MemoryOperationJournal()
    runner = _runner(boundary, journal=journal)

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
        with pytest.raises(
            OperationApplyConflictError, match="active private-backend writer"
        ):
            await runner.execute(
                _apply_envelope(
                    "owner-apply-dest",
                    [NodeRecord("owner-node", ("Record",), {})],
                    [],
                )
            )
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
    await pausing_boundary.open_graph("owner-apply-dest")
    task = asyncio.create_task(
        _runner(pausing_boundary).execute(
            _apply_envelope(
                "owner-apply-dest",
                [NodeRecord("cancel-node", ("Record",), {})],
                [],
                invocation_id="cancel-apply",
            )
        )
    )
    await asyncio.wait_for(pausing.entered.wait(), timeout=5)
    assert dest.write_active is True
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert dest.write_active is False
    assert (await boundary.snapshot()).nodes == ()
    await boundary.mutate(
        GraphMutation.upsert_node(NodeRecord("after-cancel", ("Record",), {}))
    )
    assert "after-cancel" in _snapshot_map(await boundary.snapshot())[0]


@pytest.mark.asyncio
async def test_apply_records_partial_mutation_failure_pending_no_rollback_and_replay_refused(
    private_factory: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    from swe.graph_operation import (
        OperationApplyMutationError,
        OperationReplayError,
    )

    dest = private_factory()
    boundary = GraphBoundary(dest.adapter())
    await boundary.open_graph("partial-apply-dest")
    journal = MemoryOperationJournal()
    budget, ledger = _budget()
    runner = _runner(boundary, journal=journal, budget=budget)
    envelope = _apply_envelope(
        "partial-apply-dest",
        [
            NodeRecord("first-node", ("Record",), {"i": 1}),
            NodeRecord("second-node", ("Record",), {"i": 2}),
        ],
        [],
    )

    calls = {"n": 0}
    real_upsert = dest._client.upsert_node

    def flaky_upsert(node: NodeRecord, *, graph_id: str) -> int:
        calls["n"] += 1
        if calls["n"] == 2:
            raise RuntimeError("injected partial mutation failure")
        return real_upsert(node, graph_id=graph_id)

    monkeypatch.setattr(dest._client, "upsert_node", flaky_upsert)
    with pytest.raises(OperationApplyMutationError) as caught:
        await runner.execute(envelope)
    assert caught.value.cause in {"apply_mutation_failed", "apply_readback_mismatch"}
    assert calls["n"] == 2
    assert all(event.get("kind") != "result" for event in await _journal_events(journal))
    assert dest.write_active is False
    pending = budget.pending()
    assert len(pending) == 1
    assert ledger.release_calls == []
    assert ledger.settle_calls == []
    nodes, _ = _snapshot_map(await boundary.snapshot())
    assert "first-node" in nodes and "second-node" not in nodes
    budget.reconcile_invocation(pending[0].request.invocation_id, release=True)
    assert len(ledger.release_calls) == 1

    calls_before = calls["n"]
    with pytest.raises(OperationReplayError):
        await runner.execute(envelope)
    assert calls["n"] == calls_before
    monkeypatch.setattr(dest._client, "upsert_node", real_upsert)
    await boundary.mutate(
        GraphMutation.upsert_node(NodeRecord("after-partial", ("Record",), {}))
    )
    assert "after-partial" in _snapshot_map(await boundary.snapshot())[0]


@pytest.mark.asyncio
async def test_apply_records_rogue_readback_and_grant_revocation_fail_closed(
    private_factory: Any,
) -> None:
    from swe.graph_operation import OperationApplyMutationError
    from swe.traverse_host import TraverseGraphAdapter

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
    await boundary.open_graph("rogue-apply-dest")
    journal = MemoryOperationJournal()
    budget, _ledger = _budget()
    with pytest.raises(OperationApplyMutationError) as caught:
        await _runner(boundary, journal=journal, budget=budget).execute(
            _apply_envelope(
                "rogue-apply-dest",
                [NodeRecord("readback-node", ("Record",), {})],
                [],
            )
        )
    assert caught.value.cause == "apply_readback_mismatch"
    assert all(event.get("kind") != "result" for event in await _journal_events(journal))
    assert dest.write_active is False
    assert len(budget.pending()) == 1
    nodes, _ = _snapshot_map(await boundary.snapshot())
    assert set(nodes) == {"readback-node", "rogue-direct"}

    revoke_dest = private_factory()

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

    revoke_adapter = PausingAdapter(revoke_dest._client)
    revoke_boundary = GraphBoundary(revoke_adapter)
    await revoke_boundary.open_graph("revoke-apply-dest")
    revoke_journal = MemoryOperationJournal()
    revoke_budget, _revoke_ledger = _budget()
    task = asyncio.create_task(
        _runner(
            revoke_boundary, journal=revoke_journal, budget=revoke_budget
        ).execute(
            _apply_envelope(
                "revoke-apply-dest",
                [NodeRecord("revoke-node", ("Record",), {})],
                [],
            )
        )
    )
    await asyncio.wait_for(revoke_adapter.entered.wait(), timeout=5)
    assert revoke_dest.write_active is True
    revoke_dest.revoke()
    assert revoke_dest.active is False
    revoke_adapter.release.set()
    with pytest.raises(OperationApplyMutationError) as caught:
        await asyncio.wait_for(task, timeout=5)
    assert caught.value.cause in {
        "apply_mutation_failed",
        "apply_readback_mismatch",
    }
    assert revoke_dest.write_active is False
    assert all(
        event.get("kind") != "result"
        for event in await _journal_events(revoke_journal)
    )
    assert len(revoke_budget.pending()) == 1


@pytest.mark.asyncio
async def test_apply_records_session_change_pending_no_result_and_retry(
    private_factory: Any,
) -> None:
    from swe.state_session import StateSessionError
    from swe.traverse_host import TraverseGraphAdapter

    dest = private_factory()
    run_id = "stateful-apply-run"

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
                    {"key": key, "session_id": "sess-apply-rotated"},
                )
            return result

    adapter = RotatingSessionAdapter(dest._client)
    boundary = GraphBoundary(adapter)
    await boundary.open_graph("stateful-apply-dest")
    await boundary.bootstrap_state_session(run_id, session_id="sess-apply-original")
    journal = MemoryOperationJournal()
    budget, ledger = _budget()
    runner = _runner(boundary, journal=journal, budget=budget)
    adapter.rotate = True
    with pytest.raises(StateSessionError) as caught:
        await runner.execute(
            _apply_envelope(
                "stateful-apply-dest",
                [NodeRecord("session-node", ("Record",), {"v": 1})],
                [],
                run_id=run_id,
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
        _apply_envelope(
            "stateful-apply-dest",
            [NodeRecord("session-node", ("Record",), {"v": 1})],
            [],
            run_id=run_id,
        )
    )
    assert retried.replayed is False
    assert retried.value.inserted_node_count == 0
    assert retried.value.existing_node_count == 1
    assert retried.value.applied == 0
    assert retried.state_session == "sess-apply-rotated"
    assert retried.value.projection_digest == graph_state_projection_digest(
        await boundary.snapshot()
    )
    assert dest.write_active is False
