"""Execution-state generation scoping contract (swe.execution-state-scope.v1).

A historical operation-journal receipt is not proof of state on a new/lost
execution-state instance. Adapters that declare a non-empty
``GraphSession.state_generation`` make SWE scope operation journal and budget
identities to that generation; a new generation executes the real adapter
operation instead of replaying an old receipt. Empty generation keeps the
legacy unscoped replay contract.
"""

from __future__ import annotations

import hashlib

import pytest
from swe.budget import BudgetOutcome, BudgetRequest, RuntimeBudget
from swe.graph_boundary import (
    GraphBoundary,
    GraphMutation,
    InMemoryGraphAdapter,
    NodeRecord,
)
from swe.graph_operation import (
    GraphOperationRunner,
    MemoryOperationJournal,
    OperationBudget,
    OperationEnvelope,
    PersistStateInputs,
    RestoreStateV2Inputs,
    RunStoreOperationJournal,
)
from swe.run_store import MemoryRunStore
from swe.state_scope import STATE_SCOPE_VERSION, scoped_identity
from swe.textunit import TextUnitRecord, TextUnitStore
from swe.traverse_host import TraverseGraphAdapter

RAW = "Hello world."
SHA = hashlib.sha256(RAW.encode()).hexdigest()


class _ArtifactStore:
    def __init__(self) -> None:
        self.data: dict[str, bytes] = {}

    async def put_if_absent(self, digest: str, payload: bytes) -> None:
        current = self.data.get(digest)
        if current is not None and current != payload:
            raise ValueError("digest conflict")
        self.data.setdefault(digest, payload)

    async def get(self, digest: str) -> bytes | None:
        return self.data.get(digest)


class _Ledger:
    def __init__(self) -> None:
        self.reserved: list[dict[str, object]] = []
        self.settled: list[dict[str, object]] = []
        self.released: list[str] = []
        self._state: dict[str, dict[str, object]] = {}
        self._next = 0

    def reserve(self, *, run_id: str, account: str, amount_milli: int, key: str) -> int:
        self.reserved.append(
            {
                "run_id": run_id,
                "account": account,
                "amount_milli": amount_milli,
                "key": key,
            }
        )
        self._next += 1
        self._state[key] = {
            "reservation_id": self._next,
            "status": "open",
            "amount_milli": amount_milli,
            "account": account,
        }
        return self._next

    def settle(self, *, reservation_id: int, spent_milli: int, key: str) -> None:
        self.settled.append(
            {"reservation_id": reservation_id, "spent_milli": spent_milli, "key": key}
        )
        self._state[key] = {
            "reservation_id": reservation_id,
            "status": "settled",
            "spent_milli": spent_milli,
            "amount_milli": spent_milli,
            "account": "host",
        }

    def release(self, *, reservation_id: int, key: str) -> None:
        del reservation_id
        self.released.append(key)

    def lookup(self, *, key: str) -> dict[str, object] | None:
        return self._state.get(key)

    def balance(self, *, account: str) -> dict[str, int]:
        del account
        return {"allocated_milli": 1000, "spent_milli": 0, "reserved_milli": 0}

    def events(self) -> list[dict[str, object]]:
        return []


class _Policy:
    def __init__(self) -> None:
        self.reserved: list[BudgetRequest] = []

    def reserve(self, request: BudgetRequest) -> int:
        self.reserved.append(request)
        return 10

    def settle(self, request: BudgetRequest, outcome: BudgetOutcome) -> int:
        del request
        return 10 if outcome.ok else 0


def _budget() -> tuple[RuntimeBudget, _Policy]:
    policy = _Policy()
    return RuntimeBudget(_Ledger(), policy, account="host"), policy


def _unit() -> TextUnitRecord:
    return TextUnitRecord(
        unit_id="tu_probe",
        source_uri="https://example.test/doc",
        document_version="v1",
        content_sha256=SHA,
        raw_locator=f"chars:0-{len(RAW)}",
        raw_text_sha256=SHA,
        quote=RAW,
        normalization_version="whitespace-collapse-v1",
        normalized_locator=f"chars:0-{len(RAW)}",
        coverage_sha256=SHA,
        parser_version="p1",
        structure={"index": 0, "whole": True, "path": []},
    )


@pytest.mark.asyncio
async def test_graph_state_v2_replay_and_budget_are_scoped_to_state_generation() -> (
    None
):
    journal = MemoryOperationJournal()
    artifact_store = _ArtifactStore()
    budget, policy = _budget()

    first_boundary = GraphBoundary(InMemoryGraphAdapter(state_generation="gen-a"))
    await first_boundary.open_graph("g")
    await first_boundary.mutate(
        GraphMutation.upsert_node(NodeRecord("n1", ("Record",), {"x": 1}))
    )
    first_runner = GraphOperationRunner(
        first_boundary,
        journal=journal,
        authorized_scopes={"scope"},
        budget=budget,
        artifact_store=artifact_store,
        active_run_id="run",
    )
    persisted = await first_runner.run(
        OperationEnvelope.graph_persist_state_v2(
            PersistStateInputs(graph_id="g"),
            auth_scope="scope",
            run_id="run",
            invocation_id="persist-1",
            budget=OperationBudget(account="host"),
        )
    )
    reference = persisted.value.reference
    restore_env = OperationEnvelope.graph_restore_state_v2(
        RestoreStateV2Inputs(graph_id="g", reference=reference),
        auth_scope="scope",
        run_id="run",
        invocation_id="restore-1",
        budget=OperationBudget(account="host"),
    )
    first_restore = await first_runner.run(restore_env)
    assert first_restore.replayed is False
    version = (await first_boundary.snapshot()).version
    same_generation_replay = await first_runner.run(restore_env)
    assert same_generation_replay.replayed is True
    assert (await first_boundary.snapshot()).version == version

    second_boundary = GraphBoundary(InMemoryGraphAdapter(state_generation="gen-b"))
    await second_boundary.open_graph("g")
    second_runner = GraphOperationRunner(
        second_boundary,
        journal=journal,
        authorized_scopes={"scope"},
        budget=budget,
        artifact_store=artifact_store,
        active_run_id="run",
    )
    fresh_restore = await second_runner.run(restore_env)
    assert fresh_restore.replayed is False
    assert fresh_restore.idempotency_key != first_restore.idempotency_key
    assert first_restore.state_generation == "gen-a"
    assert fresh_restore.state_generation == "gen-b"
    assert [node.node_id for node in (await second_boundary.snapshot()).nodes] == ["n1"]

    assert await journal.read(restore_env.idempotency_key) == []
    key_a = scoped_identity(
        restore_env.idempotency_key,
        purpose="graph_operation_journal",
        state_generation="gen-a",
    )
    key_b = scoped_identity(
        restore_env.idempotency_key,
        purpose="graph_operation_journal",
        state_generation="gen-b",
    )
    assert key_a != key_b
    assert await journal.read(key_a)
    assert await journal.read(key_b)
    restore_budget_a = scoped_identity(
        "restore-1",
        purpose="graph_operation_budget",
        state_generation="gen-a",
    )
    restore_budget_b = scoped_identity(
        "restore-1",
        purpose="graph_operation_budget",
        state_generation="gen-b",
    )
    assert restore_budget_a in [request.invocation_id for request in policy.reserved]
    assert restore_budget_b in [request.invocation_id for request in policy.reserved]
    assert restore_budget_a != restore_budget_b
    assert STATE_SCOPE_VERSION == "swe.execution-state-scope.v1"


@pytest.mark.asyncio
async def test_textunit_replay_journal_and_budget_are_scoped_to_state_generation() -> (
    None
):
    run_store = MemoryRunStore()
    budget, policy = _budget()
    unit = _unit()

    first_boundary = GraphBoundary(InMemoryGraphAdapter(state_generation="gen-a"))
    await first_boundary.open_graph("g")
    first = TextUnitStore(
        boundary=first_boundary,
        graph_id="g",
        run_store=run_store,
        runtime_budget=budget,
    )
    first_materialize = await first.materialize(
        [unit],
        document_length=len(RAW),
        source_bytes=RAW.encode(),
        run_id="run",
        invocation_id="mat-1",
    )
    assert first_materialize.replayed is False
    assert [node.node_id for node in (await first_boundary.snapshot()).nodes] == [
        "tu_probe"
    ]
    same_replay = await first.materialize(
        [unit],
        document_length=len(RAW),
        source_bytes=RAW.encode(),
        run_id="run",
        invocation_id="mat-1",
    )
    assert same_replay.replayed is True

    second_boundary = GraphBoundary(InMemoryGraphAdapter(state_generation="gen-b"))
    await second_boundary.open_graph("g")
    second = TextUnitStore(
        boundary=second_boundary,
        graph_id="g",
        run_store=run_store,
        runtime_budget=budget,
    )
    fresh_materialize = await second.materialize(
        [unit],
        document_length=len(RAW),
        source_bytes=RAW.encode(),
        run_id="run",
        invocation_id="mat-1",
    )
    assert fresh_materialize.replayed is False
    assert [node.node_id for node in (await second_boundary.snapshot()).nodes] == [
        "tu_probe"
    ]
    fresh_query = await second.query(["tu_probe"], run_id="run", invocation_id="q-1")
    assert fresh_query.replayed is False and fresh_query[0].unit_id == "tu_probe"
    fresh_assess = await second.assess(["tu_probe"], run_id="run", invocation_id="a-1")
    assert fresh_assess.replayed is False and fresh_assess[0].unit_id == "tu_probe"

    journal = RunStoreOperationJournal(run_store, "textunit")
    key_a = scoped_identity(
        "run:mat-1", purpose="textunit_journal", state_generation="gen-a"
    )
    key_b = scoped_identity(
        "run:mat-1", purpose="textunit_journal", state_generation="gen-b"
    )
    assert key_a != key_b
    assert await journal.read(key_a)
    assert await journal.read(key_b)
    budget_a = TextUnitStore.budget_invocation_id(
        "textunit.materialize.v1", "run", "mat-1", state_generation="gen-a"
    )
    budget_b = TextUnitStore.budget_invocation_id(
        "textunit.materialize.v1", "run", "mat-1", state_generation="gen-b"
    )
    assert budget_a != budget_b
    reserved_ids = [request.invocation_id for request in policy.reserved]
    assert budget_a in reserved_ids
    assert budget_b in reserved_ids


def test_traverse_adapter_instances_declare_distinct_state_generations() -> None:
    first = TraverseGraphAdapter(object())  # type: ignore[arg-type]
    second = TraverseGraphAdapter(object())  # type: ignore[arg-type]
    assert first.state_generation
    assert second.state_generation
    assert first.state_generation != second.state_generation
    explicit = TraverseGraphAdapter(
        object(),
        state_generation="stable-instance",  # type: ignore[arg-type]
    )
    assert explicit.state_generation == "stable-instance"
