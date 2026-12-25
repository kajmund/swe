"""Verifiable backend session markers, stateful-node rehydration and crash probes.

Real pinned Traverse 0.9.2 is used for the operational tests; tests skip only
when the vendor binary is absent.  No network or paid provider is involved.
"""

from __future__ import annotations

import asyncio
import base64
import concurrent.futures
import hashlib
import json
import os
import subprocess
import sys
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import pytest
from swe.budget import (
    BudgetError,
    BudgetOutcome,
    BudgetRequest,
    BudgetStateError,
    ReservationState,
    RuntimeBudget,
)
from swe.graph_boundary import GraphBoundary, GraphMutation, NodeRecord
from swe.graph_operation import (
    GraphOperationRunner,
    MemoryOperationJournal,
    OperationBudget,
    OperationEnvelope,
    PersistStateInputs,
)
from swe.invocation_handle import current_invocation
from swe.run_store import InvocationRecord, MemoryRunStore, RunRecord, WorkflowResources
from swe.runtime import WorkflowRunner
from swe.state_session import (
    STATE_SESSION_CONTRACT_VERSION,
    StatefulNodePolicy,
    StateSessionError,
    ensure_no_pending_state_holds,
    scoped_identity,
)
from swe.textunit import TextUnitRecord, TextUnitStore
from swe.traverse_host import TraverseGraphAdapter, TraverseServer, find_traverse_server

RAW = "unit payload"
SHA = hashlib.sha256(RAW.encode()).hexdigest()


@pytest.fixture()
def traverse_server() -> TraverseServer:
    binary = find_traverse_server()
    if binary is None:
        pytest.skip("traverse-server 0.9.2 vendor binary is not installed")
    with TraverseServer(binary=binary, memory_limit="256MB") as server:
        yield server


class _RecordingPolicy:
    def __init__(self, *, fail_settle: bool = False) -> None:
        self.fail_settle = fail_settle
        self.reserved: list[BudgetRequest] = []
        self.settled: list[tuple[BudgetRequest, bool]] = []

    def reserve(self, request: BudgetRequest) -> int:
        self.reserved.append(request)
        return 10

    def settle(self, request: BudgetRequest, outcome: BudgetOutcome) -> int:
        self.settled.append((request, bool(outcome.ok)))
        if self.fail_settle and outcome.ok:
            raise RuntimeError("settlement failed")
        return 10 if outcome.ok else 3


class _Ledger:
    def __init__(self) -> None:
        self._state: dict[str, dict[str, Any]] = {}
        self._next = 0

    def reserve(self, *, run_id: str, account: str, amount_milli: int, key: str) -> int:
        self._next += 1
        self._state[key] = {
            "account": account,
            "status": "open",
            "amount_milli": amount_milli,
            "reservation_id": self._next,
        }
        del run_id
        return self._next

    def settle(self, *, reservation_id: int, spent_milli: int, key: str) -> None:
        record = self._state.get(key)
        if record is not None:
            record.update(status="settled", spent_milli=spent_milli)
        del reservation_id

    def release(self, *, reservation_id: int, key: str) -> None:
        record = self._state.get(key)
        if record is not None:
            record.update(status="released")
        del reservation_id

    def lookup(self, *, key: str) -> dict[str, Any] | None:
        record = self._state.get(key)
        return None if record is None else dict(record)

    def balance(self, *, account: str) -> dict[str, int]:
        del account
        return {"allocated_milli": 1000, "spent_milli": 0, "reserved_milli": 0}

    def events(self) -> list[dict[str, Any]]:
        return []


def _budget(*, fail_settle: bool = False) -> tuple[RuntimeBudget, _RecordingPolicy]:
    policy = _RecordingPolicy(fail_settle=fail_settle)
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


class _DiskRunStore:
    """Minimal durable RunStore for process-restart crash probes."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self.data: dict[str, Any] = {
            "runs": {},
            "events": {},
            "invocations": {},
            "journals": {},
        }
        if path.exists():
            self.data = json.loads(path.read_text(encoding="utf-8"))

    def _save(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.path.write_text(json.dumps(self.data, sort_keys=True), encoding="utf-8")

    async def record(
        self,
        run: RunRecord,
        *,
        events: Any = (),
        invocation: InvocationRecord | None = None,
    ) -> None:
        self.data["runs"][run.run_id] = {
            "run_id": run.run_id,
            "definition_sha256": run.definition_sha256,
            "status": run.status,
            "input": dict(run.input),
            "output": run.output,
            "error": run.error,
            "started_at_ms": run.started_at_ms,
            "updated_at_ms": run.updated_at_ms,
            "finished_at_ms": run.finished_at_ms,
            "last_seq": run.last_seq,
        }
        self.data["events"].setdefault(run.run_id, []).extend(dict(e) for e in events)
        if invocation is not None:
            self.data["invocations"].setdefault(run.run_id, {})[
                invocation.invocation_id
            ] = {
                "invocation_id": invocation.invocation_id,
                "node_id": invocation.node_id,
                "ok": invocation.ok,
                "value": invocation.value,
                "error": invocation.error,
                "state_session": invocation.state_session,
            }
        self._save()

    async def record_delta(
        self,
        *,
        run_id: str,
        definition_sha256: str,
        status: str,
        input: Mapping[str, Any],
        output_delta: Mapping[str, Any],
        error: Mapping[str, Any] | None,
        started_at_ms: int,
        updated_at_ms: int,
        finished_at_ms: int | None,
        last_seq: int,
        events: Any = (),
        invocation: InvocationRecord | None = None,
    ) -> None:
        previous = self.data["runs"].get(run_id)
        previous_output = previous.get("output") if previous else None
        merged = dict(previous_output) if isinstance(previous_output, dict) else {}
        merged.update(dict(output_delta))
        await self.record(
            RunRecord(
                run_id=run_id,
                definition_sha256=definition_sha256,
                status=status,
                input=input,
                output=merged,
                error=error,
                started_at_ms=started_at_ms,
                updated_at_ms=updated_at_ms,
                finished_at_ms=finished_at_ms,
                last_seq=last_seq,
            ),
            events=events,
            invocation=invocation,
        )

    async def load_run(self, run_id: str) -> RunRecord | None:
        raw = self.data["runs"].get(run_id)
        return None if raw is None else RunRecord(**raw)

    async def replay_results(self, run_id: str) -> dict[str, InvocationRecord]:
        return {
            key: InvocationRecord(**value)
            for key, value in self.data["invocations"].get(run_id, {}).items()
        }

    async def events(self, run_id: str) -> list[dict[str, Any]]:
        return [dict(event) for event in self.data["events"].get(run_id, [])]

    async def save_journal(self, run_id: str, events: Any) -> None:
        self.data["journals"][run_id] = [dict(e) for e in events]
        self._save()

    async def load_journal(self, run_id: str) -> list[dict[str, Any]]:
        return [dict(e) for e in self.data["journals"].get(run_id, [])]


def _compile_fixture():
    from swe.definition import compile_definition

    return compile_definition(
        {
            "version": "1.0",
            "name": "stateful_crash",
            "entrypoint": "materialize",
            "limits": {"max_steps": 16, "max_depth": 2, "timeout_seconds": 30},
            "nodes": {
                "materialize": {
                    "type": "task",
                    "handler": "demo.materialize",
                    "input": {"unit_id": "$.unit_id", "run_id": "$.run_id"},
                    "next": "decide",
                },
                "decide": {
                    "type": "decision",
                    "evaluator": "provider",
                    "provider": "demo.provider",
                    "prompt_key": "demo.prompt",
                    "input": {"topic": "$.unit_id"},
                    "choices": ["yes", "no"],
                    "routes": {"yes": "persist", "no": "persist"},
                },
                "persist": {
                    "type": "task",
                    "handler": "demo.persist",
                    "input": {"unit_id": "$.unit_id", "materialized": "$.materialize.result"},
                    "next": "done",
                },
                "done": {"type": "end", "status": "completed"},
            },
        },
        providers=frozenset({"demo.provider"}),
        prompt_keys=frozenset({"demo.prompt"}),
    )


@pytest.mark.asyncio
async def test_traverse_state_session_marker_restart_clear_reconnect_and_filtering(
    traverse_server: TraverseServer,
) -> None:
    first = TraverseGraphAdapter(traverse_server.client, require_state_session=True)
    boundary = GraphBoundary(first)
    await boundary.open_graph("workspace")
    with pytest.raises(StateSessionError, match="absent"):
        await boundary.resolve_state_session("run-1")
    bootstrapped = await boundary.bootstrap_state_session("run-1")
    assert bootstrapped.session_id
    assert (await boundary.resolve_state_session("run-1")).session_id == bootstrapped.session_id
    assert (
        await GraphBoundary(
            TraverseGraphAdapter(traverse_server.client, require_state_session=True)
        ).open_graph("workspace")
        is not None
    )
    fresh = TraverseGraphAdapter(traverse_server.client, require_state_session=True)
    fresh_boundary = GraphBoundary(fresh)
    await fresh_boundary.open_graph("workspace")
    assert (await fresh_boundary.resolve_state_session("run-1")).session_id == bootstrapped.session_id

    health = traverse_server.client.health()
    assert all("__swe_state_sessions__" != entry["name"] for entry in health["databases"])
    with pytest.raises(Exception, match="reserved"):
        traverse_server.client.query("RETURN 1", database="__swe_state_sessions__")

    traverse_server.client.clear("workspace")
    with pytest.raises(StateSessionError, match="absent"):
        await boundary.resolve_state_session("run-1")
    with pytest.raises(StateSessionError, match="absent"):
        await fresh_boundary.resolve_state_session("run-1")
    rotated = await boundary.bootstrap_state_session("run-1")
    assert rotated.session_id != bootstrapped.session_id
    assert (await fresh_boundary.resolve_state_session("run-1")).session_id == rotated.session_id

    # Restart the vendor server on the same port and API key: the old adapter
    # must fail closed until controlled host bootstrap creates a new marker.
    binary = find_traverse_server()
    assert binary is not None
    port = traverse_server.http_port
    bolt = traverse_server.bolt_port
    grpc = traverse_server.grpc_port
    key = traverse_server.api_key
    traverse_server.__exit__(None, None, None)
    restarted = TraverseServer(
        binary=binary,
        http_port=port,
        bolt_port=bolt,
        grpc_port=grpc,
        api_key=key,
        memory_limit="256MB",
    )
    restarted.start()
    try:
        with pytest.raises(StateSessionError, match="absent"):
            await boundary.resolve_state_session("run-1")
        new_session = await boundary.bootstrap_state_session("run-1")
        assert new_session.session_id not in {rotated.session_id, bootstrapped.session_id}
        assert (await boundary.resolve_state_session("run-1")).session_id == new_session.session_id
    finally:
        restarted.stop()


@pytest.mark.asyncio
async def test_textunit_session_reconnect_clear_and_pending_hold(
    traverse_server: TraverseServer,
) -> None:
    boundary_a = GraphBoundary(
        TraverseGraphAdapter(traverse_server.client, require_state_session=True)
    )
    await boundary_a.open_graph("workspace")
    with pytest.raises(StateSessionError, match="absent"):
        await TextUnitStore(boundary=boundary_a, graph_id="workspace").materialize(
            [_unit()],
            document_length=len(RAW),
            source_bytes=RAW.encode(),
            run_id="run-1",
            invocation_id="mat-1",
        )
    marker_a = await boundary_a.bootstrap_state_session("run-1")
    run_store = MemoryRunStore()
    budget_a, policy_a = _budget()
    store_a = TextUnitStore(
        boundary=boundary_a,
        graph_id="workspace",
        run_store=run_store,
        runtime_budget=budget_a,
    )
    first = await store_a.materialize(
        [_unit()],
        document_length=len(RAW),
        source_bytes=RAW.encode(),
        run_id="run-1",
        invocation_id="mat-1",
    )
    assert first.replayed is False
    first_budget_id = policy_a.reserved[0].invocation_id

    # Fresh adapter connected to the same backend state shares the marker and
    # replays without a duplicate budget reservation or mutation.
    boundary_b = GraphBoundary(
        TraverseGraphAdapter(traverse_server.client, require_state_session=True)
    )
    await boundary_b.open_graph("workspace")
    store_b = TextUnitStore(
        boundary=boundary_b,
        graph_id="workspace",
        run_store=run_store,
        runtime_budget=budget_a,
    )
    reconnect = await store_b.materialize(
        [_unit()],
        document_length=len(RAW),
        source_bytes=RAW.encode(),
        run_id="run-1",
        invocation_id="mat-1",
    )
    assert reconnect.replayed is True
    assert len(policy_a.reserved) == 1

    # Clear invalidates the marker: no false historical replay; controlled
    # bootstrap rotates to a new session and a real operation runs again.
    traverse_server.client.clear("workspace")
    with pytest.raises(StateSessionError, match="absent"):
        await store_a.query(["tu_probe"], run_id="run-1", invocation_id="q-1")
    traverse_server.client.clear("workspace")
    marker_b = await boundary_a.bootstrap_state_session("run-1")
    assert marker_b.session_id != marker_a.session_id
    fresh = await store_b.materialize(
        [_unit()],
        document_length=len(RAW),
        source_bytes=RAW.encode(),
        run_id="run-1",
        invocation_id="mat-1",
    )
    assert fresh.replayed is False
    assert [node.node_id for node in (await boundary_b.snapshot()).nodes] == ["tu_probe"]
    assert policy_a.reserved[-1].invocation_id == scoped_identity(
        TextUnitStore.budget_invocation_id("textunit.materialize.v1", "run-1", "mat-1"),
        purpose="textunit_budget",
        session_id=marker_b.session_id,
    )
    assert policy_a.reserved[-1].invocation_id != first_budget_id

    # A pending old-session hold blocks a new session until host reconcile.
    budget_pending, policy_pending = _budget(fail_settle=True)
    old_marker = await boundary_a.bootstrap_state_session("run-pending")
    pending_store = TextUnitStore(
        boundary=boundary_a,
        graph_id="workspace",
        run_store=run_store,
        runtime_budget=budget_pending,
    )
    with pytest.raises(BudgetStateError, match="settlement failed"):
        await pending_store.materialize(
            [_unit()],
            document_length=len(RAW),
            source_bytes=RAW.encode(),
            run_id="run-pending",
            invocation_id="mat-pending",
        )
    old_hold = budget_pending.pending()[0]
    old_id = old_hold.request.invocation_id
    traverse_server.client.clear("workspace")
    new_marker = await boundary_a.bootstrap_state_session("run-pending")
    assert new_marker.session_id != old_marker.session_id
    with pytest.raises(StateSessionError, match="unresolved budget hold"):
        await pending_store.materialize(
            [_unit()],
            document_length=len(RAW),
            source_bytes=RAW.encode(),
            run_id="run-pending",
            invocation_id="mat-pending",
        )
    assert len(policy_pending.reserved) == 1
    budget_pending.reconcile_invocation(old_id, release=True)
    policy_pending.fail_settle = False
    new_budget_id = scoped_identity(
        TextUnitStore.budget_invocation_id(
            "textunit.materialize.v1", "run-pending", "mat-pending"
        ),
        purpose="textunit_budget",
        session_id=new_marker.session_id,
    )
    assert new_budget_id != old_id
    retry = await pending_store.materialize(
        [_unit()],
        document_length=len(RAW),
        source_bytes=RAW.encode(),
        run_id="run-pending",
        invocation_id="mat-pending",
    )
    assert retry.replayed is False
    assert policy_pending.reserved[-1].invocation_id == new_budget_id
    assert [node.node_id for node in (await boundary_a.snapshot()).nodes] == ["tu_probe"]


@pytest.mark.asyncio
async def test_textunit_session_change_during_effect_is_pending_not_success(
    traverse_server: TraverseServer,
) -> None:
    adapter = TraverseGraphAdapter(traverse_server.client, require_state_session=True)
    real_boundary = GraphBoundary(adapter)
    await real_boundary.open_graph("workspace")
    await adapter.bootstrap_state_session("workspace", "run-tu-change")

    class _ClearAfterMutate:
        def __getattr__(self, name: str) -> Any:
            return getattr(real_boundary, name)

        async def mutate(self, *mutations: Any) -> Any:
            result = await real_boundary.mutate(*mutations)
            traverse_server.client.clear("workspace")
            return result

    run_store = MemoryRunStore()
    budget, policy = _budget()
    store = TextUnitStore(
        boundary=_ClearAfterMutate(),  # type: ignore[arg-type]
        graph_id="workspace",
        run_store=run_store,
        runtime_budget=budget,
    )
    with pytest.raises(StateSessionError, match="changed during operation"):
        await store.materialize(
            [_unit()],
            document_length=len(RAW),
            source_bytes=RAW.encode(),
            run_id="run-tu-change",
            invocation_id="mat-change",
        )
    assert budget.pending()
    assert policy.reserved
    assert "textunit:graph_operation" not in run_store.journals or not run_store.journals[
        "textunit:graph_operation"
    ]


@pytest.mark.asyncio
async def test_session_change_during_effect_is_pending_not_success(
    traverse_server: TraverseServer,
) -> None:
    adapter = TraverseGraphAdapter(traverse_server.client, require_state_session=True)
    boundary = GraphBoundary(adapter)
    await boundary.open_graph("workspace")
    session = await boundary.bootstrap_state_session("run-change")
    await boundary.mutate(GraphMutation.upsert_node(NodeRecord("n1", ("Record",), {"x": 1})))

    class _ClearingStore:
        async def put_if_absent(self, digest: str, payload: bytes) -> None:
            del digest, payload
            traverse_server.client.clear("workspace")

        async def get(self, digest: str) -> bytes | None:
            del digest
            return None

    journal = MemoryOperationJournal()
    budget, policy = _budget()
    runner = GraphOperationRunner(
        boundary,
        journal=journal,
        authorized_scopes={"scope"},
        budget=budget,
        artifact_store=_ClearingStore(),
        active_run_id="run-change",
    )
    envelope = OperationEnvelope.graph_persist_state_v2(
        PersistStateInputs(graph_id="workspace"),
        auth_scope="scope",
        run_id="run-change",
        invocation_id="persist-1",
        budget=OperationBudget(account="host"),
    )
    with pytest.raises(StateSessionError, match="changed during operation"):
        await runner.run(envelope)
    assert budget.pending()
    events = await journal.read(
        scoped_identity(
            envelope.idempotency_key,
            purpose="graph_operation_journal",
            session_id=session.session_id,
        )
    )
    assert events
    assert not any(event.get("kind") == "result" for event in events)
    assert policy.reserved[0].invocation_id == scoped_identity(
        envelope.invocation_id,
        purpose="graph_operation_budget",
        session_id=session.session_id,
    )


@pytest.mark.asyncio
async def test_workflow_resume_rehydrates_stateful_materialize_before_persist(
    tmp_path: Path,
) -> None:
    binary = find_traverse_server()
    if binary is None:
        pytest.skip("traverse-server 0.9.2 vendor binary is not installed")
    first_server = TraverseServer(binary=binary, memory_limit="256MB")
    first_server.start()
    adapter = TraverseGraphAdapter(first_server.client, require_state_session=True)
    boundary = GraphBoundary(adapter)
    await boundary.open_graph("workspace")
    marker1 = await adapter.bootstrap_state_session("workspace", "crash-run")

    provider_calls = 0
    materialize_calls = 0
    rehydrate_calls = 0
    persist_entered = asyncio.Event()
    release_persist = asyncio.Event()
    crash_enabled = {"value": True}

    async def session_provider(run_id: str) -> str:
        session = await adapter.resolve_state_session("workspace", run_id)
        return session.session_id

    async def materialize(payload: Mapping[str, Any]) -> dict[str, Any]:
        nonlocal materialize_calls
        materialize_calls += 1
        session = await adapter.resolve_state_session("workspace", payload["run_id"])
        store = TextUnitStore(
            boundary=boundary,
            graph_id="workspace",
            run_store=MemoryRunStore(),
            runtime_budget=_budget()[0],
        )
        await store.materialize(
            [_unit()],
            document_length=len(RAW),
            source_bytes=RAW.encode(),
            run_id=payload["run_id"],
            invocation_id="materialize-1",
        )
        return {"unit_ids": ["tu_probe"], "session": session.session_id}

    async def rehydrate(payload: Mapping[str, Any]) -> dict[str, Any]:
        nonlocal rehydrate_calls
        rehydrate_calls += 1
        session = await adapter.resolve_state_session("workspace", payload["run_id"])
        store = TextUnitStore(
            boundary=boundary,
            graph_id="workspace",
            run_store=MemoryRunStore(),
            runtime_budget=_budget()[0],
        )
        await store.materialize(
            [_unit()],
            document_length=len(RAW),
            source_bytes=RAW.encode(),
            run_id=payload["run_id"],
            invocation_id="materialize-1",
        )
        return {"unit_ids": ["tu_probe"], "session": session.session_id}

    async def provider(request: Mapping[str, Any]) -> str:
        nonlocal provider_calls
        assert current_invocation() is not None
        provider_calls += 1
        del request
        return "yes"

    async def persist(payload: Mapping[str, Any]) -> dict[str, Any]:
        if crash_enabled["value"]:
            persist_entered.set()
            await release_persist.wait()
        snapshot = await boundary.snapshot()
        units = sorted(
            node.node_id for node in snapshot.nodes if "TextUnit" in node.kinds
        )
        return {"persisted_units": units, "materialized": payload["materialized"]}

    compiled = _compile_fixture()
    store_path = tmp_path / "run-store.json"
    store = _DiskRunStore(store_path)
    policy = StatefulNodePolicy(
        rehydrate=rehydrate,
        stable_result=lambda value: {"unit_ids": value["unit_ids"]},
    )
    resources = WorkflowResources(
        providers={"demo.provider": provider},
        prompts={"demo.prompt": "decide {topic}"},
        prompt_keys=frozenset({"demo.prompt"}),
        state_session=session_provider,
        stateful_nodes={"materialize": policy},
    )
    runner = WorkflowRunner(
        compiled,
        {"demo.materialize": materialize, "demo.persist": persist},
        resources=resources,
        run_store=store,
    )
    task = asyncio.create_task(
        runner.run({"unit_id": "tu_probe", "run_id": "crash-run"}, run_id="crash-run")
    )
    try:
        await asyncio.wait_for(persist_entered.wait(), timeout=5)
        assert provider_calls == 1
        assert [n.node_id for n in (await boundary.snapshot()).nodes] == ["tu_probe"]
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        release_persist.set()
    finally:
        release_persist.set()
        if not task.done():
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
    stored = await store.load_run("crash-run")
    assert stored is not None and stored.status == "running"
    assert materialize_calls == 1
    first_records = await store.replay_results("crash-run")
    materialize_record = next(
        record for record in first_records.values() if record.node_id == "materialize"
    )
    assert materialize_record.state_session == marker1.session_id

    # Simulate process/backend restart: stop vendor server, start a fresh
    # server on the same port/key; old marker is absent until host bootstrap.
    port = first_server.http_port
    bolt = first_server.bolt_port
    grpc = first_server.grpc_port
    key = first_server.api_key
    first_server.stop()
    second_server = TraverseServer(
        binary=binary,
        http_port=port,
        bolt_port=bolt,
        grpc_port=grpc,
        api_key=key,
        memory_limit="256MB",
    )
    second_server.start()
    try:
        # Existing adapter/client sees the restarted server; marker is absent.
        with pytest.raises(StateSessionError, match="absent"):
            await adapter.resolve_state_session("workspace", "crash-run")
        marker2 = await adapter.bootstrap_state_session("workspace", "crash-run")
        assert marker2.session_id != marker1.session_id

        # Re-point the host workspace at the restarted backend state.
        adapter2 = TraverseGraphAdapter(second_server.client, require_state_session=True)
        boundary2 = GraphBoundary(adapter2)
        await boundary2.open_graph("workspace")
        await adapter2.bootstrap_state_session(
            "workspace", "crash-run", session_id=marker2.session_id
        )

        async def session_provider2(run_id: str) -> str:
            session = await adapter2.resolve_state_session("workspace", run_id)
            return session.session_id

        async def rehydrate2(payload: Mapping[str, Any]) -> dict[str, Any]:
            nonlocal rehydrate_calls
            rehydrate_calls += 1
            session = await adapter2.resolve_state_session("workspace", payload["run_id"])
            store2 = TextUnitStore(
                boundary=boundary2,
                graph_id="workspace",
                run_store=MemoryRunStore(),
                runtime_budget=_budget()[0],
            )
            await store2.materialize(
                [_unit()],
                document_length=len(RAW),
                source_bytes=RAW.encode(),
                run_id=payload["run_id"],
                invocation_id="materialize-1",
            )
            return {"unit_ids": ["tu_probe"], "session": session.session_id}

        async def persist2(payload: Mapping[str, Any]) -> dict[str, Any]:
            snapshot = await boundary2.snapshot()
            units = sorted(
                node.node_id for node in snapshot.nodes if "TextUnit" in node.kinds
            )
            return {"persisted_units": units, "materialized": payload["materialized"]}

        policy2 = StatefulNodePolicy(
            rehydrate=rehydrate2,
            stable_result=lambda value: {"unit_ids": value["unit_ids"]},
        )
        resources2 = WorkflowResources(
            providers={"demo.provider": provider},
            prompts={"demo.prompt": "decide {topic}"},
            prompt_keys=frozenset({"demo.prompt"}),
            state_session=session_provider2,
            stateful_nodes={"materialize": policy2},
        )
        resumed = await WorkflowRunner(
            compiled,
            {"demo.materialize": materialize, "demo.persist": persist2},
            resources=resources2,
            run_store=_DiskRunStore(store_path),
        ).resume("crash-run")
        assert resumed.status == "completed", resumed.error
        assert resumed.output["persist"]["result"]["persisted_units"] == ["tu_probe"]
        assert provider_calls == 1
        assert materialize_calls == 1
        assert rehydrate_calls == 1
        assert [n.node_id for n in (await boundary2.snapshot()).nodes] == ["tu_probe"]
        final_records = await _DiskRunStore(store_path).replay_results("crash-run")
        updated = next(
            record for record in final_records.values() if record.node_id == "materialize"
        )
        assert updated.state_session == marker2.session_id
        assert updated.value["unit_ids"] == ["tu_probe"]
    finally:
        second_server.stop()


@pytest.mark.asyncio
async def test_workflow_legacy_stateful_record_without_session_fails_closed(
    traverse_server: TraverseServer,
) -> None:
    adapter = TraverseGraphAdapter(traverse_server.client, require_state_session=True)
    boundary = GraphBoundary(adapter)
    await boundary.open_graph("workspace")
    marker = await adapter.bootstrap_state_session("workspace", "legacy-run")
    compiled = _compile_fixture()
    store = MemoryRunStore()
    # Persist a running run with a completed stateful invocation but no
    # state_session binding (legacy record).
    await store.record(
        RunRecord(
            run_id="legacy-run",
            definition_sha256=compiled.sha256,
            status="running",
            input={"unit_id": "tu_probe", "run_id": "legacy-run"},
            output=None,
            error=None,
            started_at_ms=0,
            updated_at_ms=0,
            finished_at_ms=None,
            last_seq=0,
        ),
        invocation=InvocationRecord(
            "inv-1", "materialize", True, {"unit_ids": ["tu_probe"]}, None
        ),
    )
    provider_calls = 0

    async def provider(request: Mapping[str, Any]) -> str:
        nonlocal provider_calls
        provider_calls += 1
        del request
        return "yes"

    resources = WorkflowResources(
        providers={"demo.provider": provider},
        prompts={"demo.prompt": "decide {topic}"},
        prompt_keys=frozenset({"demo.prompt"}),
        state_session=lambda run_id: adapter.resolve_state_session("workspace", run_id),
        stateful_nodes={
            "materialize": StatefulNodePolicy(rehydrate=lambda payload: asyncio.sleep(0))
        },
    )
    runner = WorkflowRunner(
        compiled,
        {
            "demo.materialize": lambda payload: asyncio.sleep(0),
            "demo.persist": lambda payload: asyncio.sleep(0),
        },
        resources=resources,
        run_store=store,
    )
    result = await runner.resume("legacy-run")
    assert result.status == "failed"
    assert result.error is not None and result.error["kind"] == "state_session"
    assert provider_calls == 0
    assert STATE_SESSION_CONTRACT_VERSION == "swe.execution-session.v1"
    assert marker.session_id


@pytest.mark.asyncio
async def test_stateful_rehydrate_result_mismatch_fails_closed() -> None:
    import time

    from swe.definition import compile_definition
    from swe.runtime import require_native
    from swe.runtime_thaw import thaw_json

    compiled = compile_definition(
        {
            "version": "1.0",
            "name": "mismatch_flow",
            "entrypoint": "work",
            "limits": {"max_steps": 8, "max_depth": 1, "timeout_seconds": 30},
            "nodes": {
                "work": {
                    "type": "task",
                    "handler": "demo.work",
                    "input": {"value": "$.value"},
                    "next": "hold",
                },
                "hold": {
                    "type": "task",
                    "handler": "demo.hold",
                    "input": {"value": "$.value"},
                    "next": "done",
                },
                "done": {"type": "end", "status": "completed"},
            },
        },
        handlers=frozenset({"demo.work", "demo.hold"}),
    )
    native = require_native()
    probe = native.Machine()
    now_ms = int(time.time() * 1000)
    started = probe.start(
        thaw_json(compiled.document),
        compiled.sha256,
        "mismatch-run",
        {"value": 1},
        now_ms,
    )
    invocation_id = started["effects"][0]["invocation_id"]
    store = MemoryRunStore()
    await store.record(
        RunRecord(
            run_id="mismatch-run",
            definition_sha256=compiled.sha256,
            status="running",
            input={"value": 1},
            output=None,
            error=None,
            started_at_ms=now_ms,
            updated_at_ms=now_ms,
            finished_at_ms=None,
            last_seq=0,
        ),
        invocation=InvocationRecord(
            invocation_id,
            "work",
            True,
            {"value": 1},
            None,
            "session-old",
        ),
    )
    calls = {"hold": 0, "work": 0, "rehydrate": 0}

    async def work(payload: Mapping[str, Any]) -> dict[str, Any]:
        calls["work"] += 1
        return dict(payload)

    async def hold(payload: Mapping[str, Any]) -> dict[str, Any]:
        calls["hold"] += 1
        return dict(payload)

    async def rehydrate(payload: Mapping[str, Any]) -> dict[str, Any]:
        calls["rehydrate"] += 1
        del payload
        return {"value": 999}

    resources = WorkflowResources(
        state_session=lambda run_id: "session-new",
        stateful_nodes={
            "work": StatefulNodePolicy(rehydrate=rehydrate),
        },
    )
    result = await WorkflowRunner(
        compiled,
        {"demo.work": work, "demo.hold": hold},
        resources=resources,
        run_store=store,
    ).resume("mismatch-run")
    assert result.status == "failed"
    assert result.error is not None
    assert "state rehydration result does not match" in result.error["message"]
    assert result.error["path"] == "nodes.work"
    assert calls == {"hold": 0, "work": 0, "rehydrate": 1}


@pytest.mark.asyncio
async def test_failed_stateful_record_retains_failure_under_changed_session() -> None:
    import time

    from swe.definition import compile_definition
    from swe.runtime import require_native
    from swe.runtime_thaw import thaw_json

    compiled = compile_definition(
        {
            "version": "1.0",
            "name": "failed_stateful",
            "entrypoint": "work",
            "limits": {"max_steps": 8, "max_depth": 1, "timeout_seconds": 30},
            "nodes": {
                "work": {
                    "type": "task",
                    "handler": "demo.work",
                    "input": {"value": "$.value"},
                    "next": "done",
                },
                "done": {"type": "end", "status": "completed"},
            },
        },
        handlers=frozenset({"demo.work"}),
    )
    native = require_native()
    now_ms = int(time.time() * 1000)
    started = native.Machine().start(
        thaw_json(compiled.document), compiled.sha256, "failed-stateful-run", {"value": 1}, now_ms
    )
    invocation_id = started["effects"][0]["invocation_id"]
    store = MemoryRunStore()
    await store.record(
        RunRecord(
            run_id="failed-stateful-run",
            definition_sha256=compiled.sha256,
            status="running",
            input={"value": 1},
            output=None,
            error=None,
            started_at_ms=now_ms,
            updated_at_ms=now_ms,
            finished_at_ms=None,
            last_seq=0,
        ),
        invocation=InvocationRecord(
            invocation_id,
            "work",
            False,
            None,
            {"kind": "handler", "message": "boom", "path": "nodes.work"},
            "session-old",
        ),
    )
    calls = {"handler": 0, "rehydrate": 0}

    async def work(payload: Mapping[str, Any]) -> None:
        calls["handler"] += 1
        del payload

    async def rehydrate(payload: Mapping[str, Any]) -> None:
        calls["rehydrate"] += 1
        del payload

    result = await WorkflowRunner(
        compiled,
        {"demo.work": work},
        resources=WorkflowResources(
            state_session=lambda run_id: "session-new",
            stateful_nodes={"work": StatefulNodePolicy(rehydrate=rehydrate)},
        ),
        run_store=store,
    ).resume("failed-stateful-run")
    assert result.status == "failed"
    assert result.error is not None and "boom" in result.error["message"]
    assert calls == {"handler": 0, "rehydrate": 0}


@pytest.mark.asyncio
async def test_parallel_bootstrap_converges_atomically_on_real_traverse(
    traverse_server: TraverseServer,
) -> None:
    client = traverse_server.client

    def explicit(index: int) -> tuple[int, Any]:
        try:
            session = client.bootstrap_state_session(
                "workspace", "explicit-key", session_id=f"sess-{index}"
            )
            return index, session.session_id
        except Exception as exc:  # noqa: BLE001 - conflict expected for losers
            return index, exc

    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        explicit_results = list(pool.map(explicit, range(8)))
    winners = [value for _, value in explicit_results if isinstance(value, str)]
    conflicts = [value for _, value in explicit_results if not isinstance(value, str)]
    assert len(winners) == 1
    assert len(conflicts) == 7
    assert all("different session_id" in str(exc) for exc in conflicts)
    resolved = client.resolve_state_session("workspace", "explicit-key")
    assert resolved.session_id == winners[0]

    def implicit(_index: int) -> str:
        return client.bootstrap_state_session("workspace", "implicit-key").session_id

    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        implicit_tokens = list(pool.map(implicit, range(8)))
    assert len(set(implicit_tokens)) == 1
    assert (
        client.resolve_state_session("workspace", "implicit-key").session_id
        == implicit_tokens[0]
    )


@pytest.mark.asyncio
async def test_same_session_concurrent_active_hold_allowed_and_prior_session_blocked(
    traverse_server: TraverseServer,
) -> None:
    adapter = TraverseGraphAdapter(traverse_server.client, require_state_session=True)
    boundary = GraphBoundary(adapter)
    await boundary.open_graph("workspace")
    await adapter.bootstrap_state_session("workspace", "run-concurrent")
    await boundary.mutate(GraphMutation.upsert_node(NodeRecord("n1", ("Record",), {"x": 1})))

    entered = asyncio.Event()
    release = asyncio.Event()
    puts = 0

    class _BlockingStore:
        async def put_if_absent(self, digest: str, payload: bytes) -> None:
            nonlocal puts
            puts += 1
            if puts == 1:
                entered.set()
                await release.wait()
            del digest, payload

        async def get(self, digest: str) -> bytes | None:
            del digest
            return None

    budget, policy = _budget()
    journal = MemoryOperationJournal()
    runner = GraphOperationRunner(
        boundary,
        journal=journal,
        authorized_scopes={"scope"},
        budget=budget,
        artifact_store=_BlockingStore(),
        active_run_id="run-concurrent",
    )

    def envelope(invocation_id: str) -> OperationEnvelope:
        return OperationEnvelope.graph_persist_state_v2(
            PersistStateInputs(graph_id="workspace"),
            auth_scope="scope",
            run_id="run-concurrent",
            invocation_id=invocation_id,
            budget=OperationBudget(account="host"),
        )

    first_task = asyncio.create_task(runner.run(envelope("persist-1")))
    await asyncio.wait_for(entered.wait(), timeout=5)
    # A concurrent invocation in the same session must not be blocked by the
    # first invocation's active RESERVED hold.
    second = await asyncio.wait_for(runner.run(envelope("persist-2")), timeout=5)
    assert second.replayed is False
    assert len(policy.reserved) == 2
    release.set()
    first = await first_task
    assert first.replayed is False

    # A prior-session unresolved hold for the same logical delivery is blocked
    # until the host reconciles it, while an unrelated delivery remains free.
    old_marker = await adapter.bootstrap_state_session("workspace", "run-concurrent")
    status = {"old": True}

    class _PendingPolicy:
        def __init__(self) -> None:
            self.reserved: list[BudgetRequest] = []

        def reserve(self, request: BudgetRequest) -> int:
            self.reserved.append(request)
            return 10

        def settle(self, request: BudgetRequest, outcome: BudgetOutcome) -> int:
            del request
            if status["old"] and outcome.ok:
                raise RuntimeError("settlement failed")
            return 10 if outcome.ok else 0

    pending_policy = _PendingPolicy()
    pending_budget = RuntimeBudget(_Ledger(), pending_policy, account="host")
    pending_runner = GraphOperationRunner(
        boundary,
        journal=journal,
        authorized_scopes={"scope"},
        budget=pending_budget,
        artifact_store=_ArtifactStoreForTest(),
        active_run_id="run-concurrent",
    )
    with pytest.raises(BudgetStateError, match="settlement failed"):
        await pending_runner.run(envelope("persist-hold"))
    old_hold = pending_budget.pending()[0]
    old_id = old_hold.request.invocation_id
    assert old_hold.request.logical_invocation_id == "persist-hold"
    assert old_hold.request.state_session == old_marker.session_id

    traverse_server.client.clear("workspace")
    new_marker = await adapter.bootstrap_state_session("workspace", "run-concurrent")
    assert new_marker.session_id != old_marker.session_id
    status["old"] = False
    with pytest.raises(StateSessionError, match="prior session"):
        await pending_runner.run(envelope("persist-hold"))
    # Unrelated delivery in the new session is not blocked by the old hold.
    unrelated = await pending_runner.run(envelope("persist-other"))
    assert unrelated.replayed is False
    pending_budget.reconcile_invocation(old_id, release=True)
    retried = await pending_runner.run(envelope("persist-hold"))
    assert retried.replayed is False


class _ArtifactStoreForTest:
    def __init__(self) -> None:
        self.data: dict[str, bytes] = {}

    async def put_if_absent(self, digest: str, payload: bytes) -> None:
        existing = self.data.get(digest)
        if existing is not None and existing != payload:
            raise ValueError("digest conflict")
        self.data.setdefault(digest, payload)

    async def get(self, digest: str) -> bytes | None:
        return self.data.get(digest)


class _EventLedger:
    """Minimal ledger event log for restore/reconcile tests."""

    def __init__(self, events: list[dict[str, Any]] | None = None) -> None:
        self._events: list[dict[str, Any]] = list(events or [])
        self._state: dict[str, dict[str, Any]] = {}
        self._meta: dict[int, tuple[str, str]] = {}
        self._next = 0

    def reserve(self, *, run_id: str, account: str, amount_milli: int, key: str) -> int:
        self._next += 1
        self._meta[self._next] = (run_id, account)
        self._events.append(
            {
                "kind": "reserve",
                "run_id": run_id,
                "account": account,
                "amount_milli": amount_milli,
                "key": key,
                "reservation_id": self._next,
            }
        )
        self._state[key] = {
            "account": account,
            "status": "open",
            "amount_milli": amount_milli,
            "reservation_id": self._next,
        }
        return self._next

    def settle(self, *, reservation_id: int, spent_milli: int, key: str) -> None:
        run_id, account = self._meta.get(reservation_id, ("", "host"))
        self._events.append(
            {
                "kind": "spend",
                "run_id": run_id,
                "account": account,
                "amount_milli": spent_milli,
                "key": key,
                "reservation_id": reservation_id,
            }
        )
        self._state[key] = {
            "account": account,
            "status": "settled",
            "spent_milli": spent_milli,
            "reservation_id": reservation_id,
        }

    def release(self, *, reservation_id: int, key: str) -> None:
        run_id, account = self._meta.get(reservation_id, ("", "host"))
        self._events.append(
            {
                "kind": "release",
                "run_id": run_id,
                "account": account,
                "key": key,
                "reservation_id": reservation_id,
            }
        )
        self._state[key] = {
            "account": account,
            "status": "released",
            "reservation_id": reservation_id,
        }

    def lookup(self, *, key: str) -> dict[str, Any] | None:
        record = self._state.get(key)
        return None if record is None else dict(record)

    def balance(self, *, account: str) -> dict[str, int]:
        del account
        return {"allocated_milli": 10_000, "spent_milli": 0, "reserved_milli": 0}

    def events(self) -> list[dict[str, Any]]:
        return [dict(event) for event in self._events]


@pytest.mark.asyncio
async def test_restored_prior_session_pending_hold_keeps_metadata_and_reconcile() -> None:
    ledger = _EventLedger()
    policy = _RecordingPolicy()
    budget = RuntimeBudget(ledger, policy, account="host")
    old_id = scoped_identity(
        "logical-budget-id",
        purpose="graph_operation_budget",
        session_id="session-old",
    )
    request = BudgetRequest(
        run_id="r",
        invocation_id=old_id,
        node_id="graph.persist_state.v2",
        kind="graph_operation",
        name="graph.persist_state.v2",
        input={},
        logical_invocation_id="logical-budget-id",
        state_session="session-old",
    )
    reservation = budget.reserve(request)
    assert reservation is not None
    budget.mark_pending(reservation)

    restored_ledger = _EventLedger(ledger.events())
    restored = RuntimeBudget(restored_ledger, _RecordingPolicy(), account="host")
    assert restored.restore(run_id="r") == 1
    (pending,) = restored.pending()
    assert pending.request.invocation_id == old_id
    assert pending.request.logical_invocation_id == "logical-budget-id"
    assert pending.request.state_session == "session-old"
    with pytest.raises(StateSessionError, match="prior session"):
        ensure_no_pending_state_holds(
            restored,
            run_id="r",
            logical_invocation_id="logical-budget-id",
            state_session="session-new",
            invocation_id="new-effective-id",
        )
    restored.reconcile_invocation(old_id, release=True)
    assert restored.pending() == ()


@pytest.mark.asyncio
async def test_legacy_unresolved_stateful_hold_from_pre_v48_key_fails_closed() -> None:
    old_eff = scoped_identity(
        "logical-budget-id",
        purpose="graph_operation_budget",
        session_id="session-old",
    )
    events = [
        {
            "kind": "reserve",
            "run_id": "r",
            "account": "host",
            "amount_milli": 10,
            "key": f"r:{old_eff}:reserve",
            "reservation_id": 1,
        }
    ]
    restored = RuntimeBudget(_EventLedger(events), _RecordingPolicy(), account="host")
    assert restored.restore(run_id="r") == 1
    (pending,) = restored.pending()
    assert pending.request.invocation_id == old_eff
    assert pending.request.logical_invocation_id == old_eff
    assert pending.request.state_session == ""
    for logical in ("logical-budget-id", "unrelated-logical"):
        with pytest.raises(StateSessionError, match="legacy/unknown"):
            ensure_no_pending_state_holds(
                restored,
                run_id="r",
                logical_invocation_id=logical,
                state_session="session-new",
                invocation_id="new-effective-id",
            )
    restored.reconcile_invocation(old_eff, release=True)
    assert restored.pending() == ()
    ensure_no_pending_state_holds(
        restored,
        run_id="r",
        logical_invocation_id="logical-budget-id",
        state_session="session-new",
        invocation_id="new-effective-id",
    )


def test_stateful_and_legacy_budget_keys_are_disjoint_for_adversarial_ids() -> None:
    ledger = _EventLedger()
    policy = _RecordingPolicy()
    budget = RuntimeBudget(ledger, policy, account="host")
    stateful = BudgetRequest(
        run_id="a:b",
        invocation_id="eff-\u0301-\r\n",
        node_id="n",
        kind="k",
        name="nm",
        logical_invocation_id="logical:\u00e9-sfs1",
        state_session="session-sfs1.\u00e9:\r\n",
    )
    old_segment = "sfs1.WyJlZmYtaWQiLCJsb2dpY2FsLWlkIiwic2Vzc2lvbiJd"
    legacy = BudgetRequest(
        run_id="a",
        invocation_id=f"b:swe-session-v1-{old_segment}",
        node_id="n",
        kind="k",
        name="nm",
    )
    legacy_prefix = BudgetRequest(
        run_id="swe-session-v1-abc",
        invocation_id="inv:\u00e9",
        node_id="n",
        kind="k",
        name="nm",
    )
    exact_old_sfs1_legacy = BudgetRequest(
        run_id="r",
        invocation_id=old_segment,
        node_id="n",
        kind="k",
        name="nm",
    )
    first = budget.reserve(stateful)
    second = budget.reserve(legacy)
    third = budget.reserve(legacy_prefix)
    fourth = budget.reserve(exact_old_sfs1_legacy)
    assert first is not None and second is not None and third is not None
    assert fourth is not None
    assert len(
        {
            first.reservation_id,
            second.reservation_id,
            third.reservation_id,
            fourth.reservation_id,
        }
    ) == 4
    keys = [
        event["key"]
        for event in ledger.events()
        if event.get("kind") == "reserve"
    ]
    assert len(set(keys)) == 4
    assert ":" not in keys[0]
    assert keys[0].startswith("swe-session-v1-")

    restored = RuntimeBudget(
        _EventLedger(ledger.events()), _RecordingPolicy(), account="host"
    )
    assert restored.restore(run_id="a:b") == 1
    (pending,) = restored.pending()
    assert pending.request.invocation_id == stateful.invocation_id
    assert pending.request.logical_invocation_id == stateful.logical_invocation_id
    assert pending.request.state_session == stateful.state_session

    restored_legacy_prefix = RuntimeBudget(
        _EventLedger(ledger.events()), _RecordingPolicy(), account="host"
    )
    assert restored_legacy_prefix.restore(run_id="swe-session-v1-abc") == 1
    (legacy_pending,) = restored_legacy_prefix.pending()
    assert legacy_pending.request.state_session == ""
    assert legacy_pending.request.invocation_id == "inv:\u00e9"


def test_malformed_or_mismatched_typed_budget_key_fails_closed() -> None:
    malformed = _EventLedger(
        [
            {
                "kind": "reserve",
                "run_id": "r",
                "account": "host",
                "amount_milli": 10,
                "key": "swe-session-v1-!!!not-base64!!!",
                "reservation_id": 1,
            }
        ]
    )
    with pytest.raises(BudgetStateError, match="malformed stateful budget key"):
        RuntimeBudget(malformed, _RecordingPolicy(), account="host").restore(run_id="r")

    wrong_run_ledger = _EventLedger()
    request = BudgetRequest(
        run_id="r",
        invocation_id="eff",
        node_id="n",
        kind="k",
        name="nm",
        logical_invocation_id="logical",
        state_session="session",
    )
    RuntimeBudget(
        wrong_run_ledger, _RecordingPolicy(), account="host"
    ).reserve(request)
    events = wrong_run_ledger.events()
    events[0]["run_id"] = "other-run"
    with pytest.raises(
        BudgetStateError, match="stateful budget key does not match reserve event"
    ):
        RuntimeBudget(
            _EventLedger(events), _RecordingPolicy(), account="host"
        ).restore(run_id="other-run")


_PROCESS_RESTORE_SCRIPT = r"""
import json
import sys

from swe.budget import RuntimeBudget
from swe.state_session import StateSessionError, ensure_no_pending_state_holds


class Ledger:
    def __init__(self, events):
        self._events = events
        self.released = []

    def reserve(self, *, run_id, account, amount_milli, key):
        raise AssertionError("not used")

    def settle(self, *, reservation_id, spent_milli, key):
        raise AssertionError("not used")

    def release(self, *, reservation_id, key):
        self.released.append([reservation_id, key])

    def lookup(self, *, key):
        return None

    def balance(self, *, account):
        return {}

    def events(self):
        return list(self._events)


class Policy:
    def reserve(self, request):
        return 10

    def settle(self, request, outcome):
        return 10


data = json.load(sys.stdin)
ledger = Ledger(data["events"])
budget = RuntimeBudget(ledger, Policy(), account="host")
restored = budget.restore(run_id=data["run_id"])
pending = [
    [
        reservation.request.invocation_id,
        reservation.request.logical_invocation_id,
        reservation.request.state_session,
    ]
    for reservation in budget.pending()
]
locally_owned = [reservation.locally_owned for reservation in budget.pending()]
reasons = []
for logical in data["guard_logicals"]:
    try:
        ensure_no_pending_state_holds(
            budget,
            run_id=data["run_id"],
            logical_invocation_id=logical,
            state_session=data["new_session"],
            invocation_id="new-effective-id",
        )
        reasons.append("")
    except StateSessionError as exc:
        reasons.append(exc.reason)
after_guard = ""
try:
    if data["reconcile_invocation"]:
        budget.reconcile_invocation(data["reconcile_invocation"], release=True)
    ensure_no_pending_state_holds(
        budget,
        run_id=data["run_id"],
        logical_invocation_id=data["guard_logicals"][0],
        state_session=data["new_session"],
        invocation_id="new-effective-id",
    )
except StateSessionError as exc:
    after_guard = exc.reason
print(
    json.dumps(
        {
            "restored": restored,
            "pending": pending,
            "locally_owned": locally_owned,
            "reasons": reasons,
            "remaining_pending": len(budget.pending()),
            "released": ledger.released,
            "after_guard": after_guard,
        }
    )
)
"""


def _run_process_restore(payload: dict[str, Any]) -> dict[str, Any]:
    python_root = Path(__file__).resolve().parents[1]
    env = {**os.environ, "PYTHONPATH": str(python_root)}
    completed = subprocess.run(
        [sys.executable, "-c", _PROCESS_RESTORE_SCRIPT],
        input=json.dumps(payload),
        text=True,
        capture_output=True,
        check=True,
        env=env,
    )
    return json.loads(completed.stdout)


def test_process_restart_legacy_unclassified_hold_blocks_until_exact_reconcile() -> None:
    old_eff = scoped_identity(
        "logical-budget-id",
        purpose="graph_operation_budget",
        session_id="session-old",
    )
    events = [
        {
            "kind": "reserve",
            "run_id": "r",
            "account": "host",
            "amount_milli": 10,
            "key": f"r:{old_eff}:reserve",
            "reservation_id": 1,
        }
    ]
    result = _run_process_restore(
        {
            "events": events,
            "run_id": "r",
            "guard_logicals": ["logical-budget-id", "unrelated-logical"],
            "new_session": "session-new",
            "reconcile_invocation": old_eff,
        }
    )
    assert result["restored"] == 1
    assert result["pending"] == [[old_eff, old_eff, ""]]
    assert result["locally_owned"] == [False]
    assert result["reasons"] == ["state_session_pending_hold", "state_session_pending_hold"]
    assert result["remaining_pending"] == 0
    assert result["released"] == [[1, f"r:{old_eff}:release"]]
    assert result["after_guard"] == ""


def test_process_restart_preserves_typed_stateful_metadata_and_exact_reconcile() -> None:
    ledger = _EventLedger()
    request = BudgetRequest(
        run_id="a:b",
        invocation_id="eff-\u00e9-\r\n",
        node_id="n",
        kind="k",
        name="nm",
        logical_invocation_id="logical:\u00e9-sfs1",
        state_session="session-sfs1.\u00e9:\r\n",
    )
    RuntimeBudget(ledger, _RecordingPolicy(), account="host").reserve(request)
    result = _run_process_restore(
        {
            "events": ledger.events(),
            "run_id": "a:b",
            "guard_logicals": [request.logical_invocation_id, "unrelated-logical"],
            "new_session": "session-new",
            "reconcile_invocation": request.invocation_id,
        }
    )
    assert result["restored"] == 1
    assert result["pending"] == [
        [
            request.invocation_id,
            request.logical_invocation_id,
            request.state_session,
        ]
    ]
    assert result["locally_owned"] == [False]
    assert result["reasons"] == ["state_session_pending_hold", ""]
    assert result["remaining_pending"] == 0
    assert len(result["released"]) == 1
    assert result["released"][0][0] == 1
    assert result["released"][0][1].startswith("swe-session-v1-")
    assert ":" not in result["released"][0][1]
    assert result["after_guard"] == ""


class _CountingEventLedger(_EventLedger):
    def __init__(self, events: list[dict[str, Any]] | None = None) -> None:
        super().__init__(events)
        self.calls: list[str] = []

    def lookup(self, *, key: str) -> dict[str, Any] | None:
        self.calls.append("lookup")
        return super().lookup(key=key)

    def reserve(self, *, run_id: str, account: str, amount_milli: int, key: str) -> int:
        self.calls.append("reserve")
        return super().reserve(
            run_id=run_id,
            account=account,
            amount_milli=amount_milli,
            key=key,
        )

    def settle(self, *, reservation_id: int, spent_milli: int, key: str) -> None:
        self.calls.append("settle")
        super().settle(
            reservation_id=reservation_id,
            spent_milli=spent_milli,
            key=key,
        )

    def release(self, *, reservation_id: int, key: str) -> None:
        self.calls.append("release")
        super().release(reservation_id=reservation_id, key=key)


def test_live_local_untyped_reserved_allowed_but_restored_and_pending_blocked() -> None:
    ledger = _EventLedger()
    budget = RuntimeBudget(ledger, _RecordingPolicy(), account="host")
    parent = budget.reserve(
        BudgetRequest(
            run_id="r",
            invocation_id="parent-handler",
            node_id="work",
            kind="handler",
            name="demo.handler",
        )
    )
    assert parent is not None
    assert parent.state is ReservationState.RESERVED
    assert parent.locally_owned is True
    ensure_no_pending_state_holds(
        budget,
        run_id="r",
        logical_invocation_id="graph-logical",
        state_session="session",
        invocation_id="graph-effective",
    )

    budget.mark_pending(parent)
    with pytest.raises(StateSessionError, match="legacy/unknown"):
        ensure_no_pending_state_holds(
            budget,
            run_id="r",
            logical_invocation_id="graph-logical",
            state_session="session",
            invocation_id="graph-effective",
        )

    restored = RuntimeBudget(
        _EventLedger(
            [
                {
                    "kind": "reserve",
                    "run_id": "r",
                    "account": "host",
                    "amount_milli": 10,
                    "key": "r:parent-handler:reserve",
                    "reservation_id": 1,
                }
            ]
        ),
        _RecordingPolicy(),
        account="host",
    )
    assert restored.restore(run_id="r") == 1
    (restored_hold,) = restored.unresolved()
    assert restored_hold.state is ReservationState.PENDING
    assert restored_hold.locally_owned is False
    with pytest.raises(StateSessionError, match="legacy/unknown"):
        ensure_no_pending_state_holds(
            restored,
            run_id="r",
            logical_invocation_id="graph-logical",
            state_session="session",
            invocation_id="graph-effective",
        )

    prior = RuntimeBudget(_EventLedger(), _RecordingPolicy(), account="host")
    prior_hold = prior.reserve(
        BudgetRequest(
            run_id="r2",
            invocation_id="old-effective",
            node_id="graph",
            kind="graph_operation",
            name="graph.state.persist",
            logical_invocation_id="shared-logical",
            state_session="session-old",
        )
    )
    assert prior_hold is not None
    assert prior_hold.state is ReservationState.RESERVED
    assert prior_hold.locally_owned is True
    with pytest.raises(StateSessionError, match="prior session"):
        ensure_no_pending_state_holds(
            prior,
            run_id="r2",
            logical_invocation_id="shared-logical",
            state_session="session-new",
            invocation_id="new-effective",
        )


def _typed_reserve_event(
    *,
    run_id: str = "r",
    invocation_id: str = "inv:a",
    logical_invocation_id: str = "logical:a",
    state_session: str = "sess:a",
) -> dict[str, Any]:
    ledger = _EventLedger()
    request = BudgetRequest(
        run_id=run_id,
        invocation_id=invocation_id,
        node_id="n",
        kind="k",
        name="nm",
        logical_invocation_id=logical_invocation_id,
        state_session=state_session,
    )
    RuntimeBudget(ledger, _RecordingPolicy(), account="host").reserve(request)
    return ledger.events()[0]


@pytest.mark.parametrize(
    "mutate",
    [
        lambda key: key + "!",
        lambda key: key + ".",
        lambda key: key + " ",
        lambda key: key + "=",
        lambda key: key + ":extra",
        lambda key: key[:-1] + ("B" if key[-1] != "B" else "C"),
        lambda key: "swe-session-v1-",
    ],
)
def test_malformed_typed_budget_key_fails_closed_including_trailing_and_padding(
    mutate: Any,
) -> None:
    event = _typed_reserve_event()
    good = RuntimeBudget(
        _EventLedger([event]), _RecordingPolicy(), account="host"
    )
    assert good.restore(run_id="r") == 1
    bad_event = dict(event)
    bad_event["key"] = mutate(str(event["key"]))
    with pytest.raises(BudgetStateError, match="malformed stateful budget key"):
        RuntimeBudget(
            _EventLedger([bad_event]), _RecordingPolicy(), account="host"
        ).restore(run_id="r")


def test_legitimate_legacy_prefix_lookalike_is_not_typed_metadata() -> None:
    ledger = _EventLedger()
    request = BudgetRequest(
        run_id="swe-session-v1-lookalike",
        invocation_id="inv:a",
        node_id="n",
        kind="k",
        name="nm",
    )
    RuntimeBudget(ledger, _RecordingPolicy(), account="host").reserve(request)
    (event,) = ledger.events()
    assert event["key"] == "swe-session-v1-lookalike:inv:a:reserve"
    restored = RuntimeBudget(
        _EventLedger([event]), _RecordingPolicy(), account="host"
    )
    assert restored.restore(run_id="swe-session-v1-lookalike") == 1
    (pending,) = restored.pending()
    assert pending.request.invocation_id == "inv:a"
    assert pending.request.state_session == ""


_ASTRAL_EMOJI = chr(0x1F600)
_SURROGATE_PAIR = chr(0xD83D) + chr(0xDE00)
_LONE_SURROGATE = chr(0xD800)


@pytest.mark.parametrize(
    "field",
    ["run_id", "invocation_id", "logical_invocation_id", "state_session"],
)
@pytest.mark.parametrize("bad_text", [_SURROGATE_PAIR, _LONE_SURROGATE])
def test_stateful_identity_rejects_surrogates_before_ledger_io(
    field: str, bad_text: str
) -> None:
    ledger = _CountingEventLedger()
    policy = _RecordingPolicy()
    budget = RuntimeBudget(ledger, policy, account="host")
    fields: dict[str, Any] = {
        "run_id": "r",
        "invocation_id": "inv",
        "node_id": "n",
        "kind": "k",
        "name": "nm",
        "logical_invocation_id": "logical",
        "state_session": "session",
    }
    fields[field] = bad_text
    with pytest.raises(BudgetError, match="Unicode scalar"):
        budget.reserve(BudgetRequest(**fields))
    assert ledger.calls == []
    assert ledger.events() == []
    assert policy.reserved == []


def test_stateful_identity_valid_unicode_scalars_round_trip_injectively() -> None:
    values = [
        "plain",
        "\U0001f600",
        "é",
        "é",
        "line\r\nend",
        "swe-session-v1-é",
    ]
    keys: list[str] = []
    for index, value in enumerate(values):
        event = _typed_reserve_event(
            run_id="r",
            invocation_id=f"{value}-{index}",
            logical_invocation_id=f"logical:{value}",
            state_session=f"session:{value}",
        )
        key = str(event["key"])
        keys.append(key)
        assert ":" not in key
        restored = RuntimeBudget(
            _EventLedger([event]), _RecordingPolicy(), account="host"
        )
        assert restored.restore(run_id="r") == 1
        (pending,) = restored.pending()
        assert pending.request.invocation_id == f"{value}-{index}"
        assert pending.request.logical_invocation_id == f"logical:{value}"
        assert pending.request.state_session == f"session:{value}"
    assert len(set(keys)) == len(keys)

    surrogate_payload = json.dumps(
        ["r", _LONE_SURROGATE, "logical", "session", "reserve"],
        ensure_ascii=True,
        separators=(",", ":"),
    ).encode("ascii")
    surrogate_key = "swe-session-v1-" + base64.urlsafe_b64encode(
        surrogate_payload
    ).decode("ascii").rstrip("=")
    with pytest.raises(BudgetStateError, match="malformed stateful budget key"):
        RuntimeBudget(
            _EventLedger(
                [
                    {
                        "kind": "reserve",
                        "run_id": "r",
                        "account": "host",
                        "amount_milli": 10,
                        "key": surrogate_key,
                        "reservation_id": 1,
                    }
                ]
            ),
            _RecordingPolicy(),
            account="host",
        ).restore(run_id="r")


@pytest.mark.asyncio
async def test_workflow_live_provider_and_handler_holds_allow_stateful_graph_operation(
    traverse_server: TraverseServer,
) -> None:
    from swe.definition import compile_definition

    compiled = compile_definition(
        {
            "version": "1.0",
            "name": "live_holds",
            "entrypoint": "split",
            "limits": {"max_steps": 32, "max_depth": 4, "timeout_seconds": 30},
            "nodes": {
                "split": {
                    "type": "fork",
                    "branches": {"provider": "decide", "graph": "run_graph"},
                    "join": "joined",
                },
                "decide": {
                    "type": "decision",
                    "evaluator": "provider",
                    "provider": "demo.provider",
                    "prompt_key": "demo.prompt",
                    "input": {"topic": "$.topic"},
                    "choices": ["yes", "no"],
                    "routes": {"yes": "provider_done", "no": "provider_done"},
                },
                "provider_done": {
                    "type": "task",
                    "handler": "demo.finish",
                },
                "run_graph": {
                    "type": "task",
                    "handler": "demo.graph",
                },
                "joined": {"type": "join", "mode": "all", "next": "done"},
                "done": {"type": "end", "status": "completed"},
            },
        },
        handlers=frozenset({"demo.graph", "demo.finish"}),
        providers=frozenset({"demo.provider"}),
        prompt_keys=frozenset({"demo.prompt"}),
    )
    adapter = TraverseGraphAdapter(traverse_server.client, require_state_session=True)
    boundary = GraphBoundary(adapter)
    await boundary.open_graph("workspace")
    marker = await adapter.bootstrap_state_session("workspace", "mixed-run")
    await boundary.mutate(
        GraphMutation.upsert_node(NodeRecord("n1", ("Record",), {"x": 1}))
    )
    budget, policy = _budget()
    graph_runner = GraphOperationRunner(
        boundary,
        journal=MemoryOperationJournal(),
        authorized_scopes={"scope"},
        budget=budget,
        artifact_store=_ArtifactStoreForTest(),
        active_run_id="mixed-run",
    )
    provider_entered = asyncio.Event()
    release_provider = asyncio.Event()
    observed: dict[str, Any] = {"provider_calls": 0}

    async def provider(request: Mapping[str, Any]) -> str:
        del request
        observed["provider_calls"] += 1
        provider_entered.set()
        await release_provider.wait()
        return "yes"

    async def run_graph(payload: Mapping[str, Any]) -> dict[str, Any]:
        del payload
        await asyncio.wait_for(provider_entered.wait(), timeout=5)
        observed["unresolved_before"] = sorted(
            (
                reservation.request.kind,
                reservation.request.state_session,
                reservation.state.value,
                reservation.locally_owned,
            )
            for reservation in budget.unresolved()
        )
        envelope = OperationEnvelope.graph_persist_state_v2(
            PersistStateInputs(graph_id="workspace"),
            auth_scope="scope",
            run_id="mixed-run",
            invocation_id="persist-live",
            budget=OperationBudget(account="host"),
        )
        try:
            result = await graph_runner.run(envelope)
            observed["replayed"] = result.replayed
        finally:
            release_provider.set()
        return {"ok": True}

    async def finish(payload: Mapping[str, Any]) -> dict[str, Any]:
        del payload
        return {"ok": True}

    result = await WorkflowRunner(
        compiled,
        {"demo.graph": run_graph, "demo.finish": finish},
        resources=WorkflowResources(
            providers={"demo.provider": provider},
            prompts={"demo.prompt": "decide {topic}"},
            prompt_keys=frozenset({"demo.prompt"}),
            state_session=lambda run_id: _resolved_session(adapter, run_id),
            budget=budget,
        ),
    ).run({"topic": "x"}, run_id="mixed-run")
    assert result.status == "completed", result.error
    assert observed["provider_calls"] == 1
    assert observed["replayed"] is False
    kinds = {entry[0] for entry in observed["unresolved_before"]}
    assert {"handler", "provider"} <= kinds
    assert all(
        entry[1] == "" and entry[2] == "reserved" and entry[3] is True
        for entry in observed["unresolved_before"]
    )
    assert budget.unresolved() == ()
    assert any(
        request.kind == "graph_operation"
        and request.state_session == marker.session_id
        for request in policy.reserved
    )


async def _resolved_session(adapter: TraverseGraphAdapter, run_id: str) -> str:
    session = await adapter.resolve_state_session("workspace", run_id)
    return session.session_id


def test_noncanonical_typed_json_payload_fails_closed() -> None:
    payload = b'["r", "inv:a", "logical:a", "sess:a", "reserve"]'
    key = "swe-session-v1-" + base64.urlsafe_b64encode(payload).decode(
        "ascii"
    ).rstrip("=")
    with pytest.raises(BudgetStateError, match="malformed stateful budget key"):
        RuntimeBudget(
            _EventLedger(
                [
                    {
                        "kind": "reserve",
                        "run_id": "r",
                        "account": "host",
                        "amount_milli": 10,
                        "key": key,
                        "reservation_id": 1,
                    }
                ]
            ),
            _RecordingPolicy(),
            account="host",
        ).restore(run_id="r")
