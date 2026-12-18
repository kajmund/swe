"""TextUnitStore over Traverse: optional properties and host budget/journal.

The real-server tests are gated on the pinned Traverse 0.9.2 vendor binary
(``TRAVERSE_SERVER`` or SWE's documented search paths) and make no network or
paid call; the server is local in-memory loopback HTTP. The budget tests use
the public ``swe.budget.RuntimeBudget`` contract with a test ledger/policy so
they do not require the optional native budget wheel.
"""

from __future__ import annotations

import asyncio
import hashlib
import uuid
from typing import Any

import pytest

from swe.budget import (
    BudgetExceeded,
    BudgetOutcome,
    BudgetRequest,
    BudgetStateError,
    RuntimeBudget,
)
from swe.graph_boundary import GraphBoundary, GraphMutation, InMemoryGraphAdapter, NodeRecord
from swe.graph_operation import (
    GraphOperationRunner,
    MapCandidatesInputs,
    OperationBudget,
    OperationEnvelope,
    RunStoreOperationJournal,
)
from swe.run_store import MemoryRunStore
from swe.state_session import StateSessionError
from swe.textunit import (
    TextUnitNotFoundError,
    TextUnitOperationTrace,
    TextUnitRecord,
    TextUnitReplayError,
    TextUnitStore,
    textunit_pipeline_check,
)
from swe.traverse_host import TraverseGraphAdapter, TraverseServer, find_traverse_server

RAW = "Hello world."
SHA = hashlib.sha256(RAW.encode()).hexdigest()


def _graph_id() -> str:
    return "probe-" + uuid.uuid4().hex[:12]


def _record(*, quote: str | None = None) -> TextUnitRecord:
    return TextUnitRecord(
        unit_id="tu_probe",
        source_uri="https://example.test/doc",
        document_version="v1",
        content_sha256=SHA,
        raw_locator=f"chars:0-{len(RAW)}",
        raw_text_sha256=SHA,
        quote=quote,
        normalization_version="whitespace-collapse-v1",
        normalized_locator=f"chars:0-{len(RAW)}",
        coverage_sha256=SHA,
        parser_version="p1",
        structure={"index": 0, "whole": True, "path": []},
    )


class _RecordingLedger:
    def __init__(
        self, *, deny: bool = False, settle_error: Exception | None = None
    ) -> None:
        self.deny = deny
        self.settle_error = settle_error
        self.next_id = 0
        self.reserved: list[dict[str, Any]] = []
        self.settled: list[dict[str, Any]] = []
        self.released: list[dict[str, Any]] = []

    def reserve(
        self, *, run_id: str, account: str, amount_milli: int, key: str
    ) -> int:
        if self.deny:
            raise RuntimeError("insufficient funds")
        self.next_id += 1
        self.reserved.append(
            {
                "kind": "reserve",
                "id": self.next_id,
                "run_id": run_id,
                "account": account,
                "amount_milli": amount_milli,
                "key": key,
            }
        )
        return self.next_id

    def settle(self, *, reservation_id: int, spent_milli: int, key: str) -> None:
        if self.settle_error is not None:
            raise self.settle_error
        self.settled.append(
            {
                "kind": "spend",
                "id": reservation_id,
                "spent_milli": spent_milli,
                "key": key,
            }
        )

    def release(self, *, reservation_id: int, key: str) -> None:
        self.released.append({"kind": "release", "id": reservation_id, "key": key})

    def lookup(self, *, key: str) -> dict[str, Any] | None:
        return None

    def balance(self, *, account: str) -> dict[str, int]:
        return {"allocated_milli": 1_000, "spent_milli": 0, "reserved_milli": 0}

    def events(self) -> list[dict[str, Any]]:
        return [*self.reserved, *self.settled, *self.released]


class _Policy:
    def __init__(
        self,
        *,
        amount: int = 10,
        failure_amount: int = 0,
        settle_error: Exception | None = None,
    ) -> None:
        self.amount = amount
        self.failure_amount = failure_amount
        self.settle_error = settle_error
        self.reserved: list[BudgetRequest] = []
        self.settled: list[tuple[BudgetRequest, bool]] = []

    def reserve(self, request: BudgetRequest) -> int:
        self.reserved.append(request)
        return self.amount

    def settle(self, request: BudgetRequest, outcome: BudgetOutcome) -> int:
        self.settled.append((request, bool(outcome.ok)))
        if self.settle_error is not None:
            raise self.settle_error
        return self.amount if outcome.ok else self.failure_amount


def _host_budget(
    *,
    deny: bool = False,
    amount: int = 10,
    failure_amount: int = 0,
    ledger_settle_error: Exception | None = None,
    policy_settle_error: Exception | None = None,
) -> tuple[RuntimeBudget, _RecordingLedger, _Policy]:
    ledger = _RecordingLedger(deny=deny, settle_error=ledger_settle_error)
    policy = _Policy(
        amount=amount,
        failure_amount=failure_amount,
        settle_error=policy_settle_error,
    )
    budget = RuntimeBudget(ledger, policy, account="host-textunit")
    return budget, ledger, policy


class _CountingBoundary(GraphBoundary):
    def __init__(self, adapter: Any) -> None:
        super().__init__(adapter)
        self.query_calls = 0
        self.traverse_calls = 0

    async def query_nodes(self, *args: Any, **kwargs: Any) -> Any:
        self.query_calls += 1
        return await super().query_nodes(*args, **kwargs)

    async def traverse(self, *args: Any, **kwargs: Any) -> Any:
        self.traverse_calls += 1
        return await super().traverse(*args, **kwargs)


class _FailingJournalRunStore(MemoryRunStore):
    async def save_journal(self, run_id: str, events: Any) -> None:
        raise RuntimeError("journal append failed")


class _CommitThenRaiseRunStore(MemoryRunStore):
    """Persist the journal, then fail once on the next save_journal call."""

    def __init__(self) -> None:
        super().__init__()
        self.armed = False
        self.error_factory: Any = None

    async def save_journal(self, run_id: str, events: Any) -> None:
        await super().save_journal(run_id, events)
        if self.armed:
            self.armed = False
            raise self.error_factory()


@pytest.fixture(scope="module")
def traverse_server() -> TraverseServer:
    binary = find_traverse_server()
    if binary is None:
        pytest.skip("traverse-server 0.9.2 vendor binary is not installed")
    with TraverseServer(binary=binary, memory_limit="256MB") as server:
        yield server


def test_textunit_record_properties_omit_absent_optional_quote() -> None:
    absent = _record(quote=None).properties()
    assert "quote" not in absent
    present = _record(quote=RAW).properties()
    assert present["quote"] == RAW


def test_textunit_without_quote_materializes_on_real_traverse(
    traverse_server: TraverseServer,
) -> None:
    async def run() -> None:
        graph_id = _graph_id()
        boundary = GraphBoundary(TraverseGraphAdapter(traverse_server.client))
        await boundary.open_graph(graph_id)
        store = TextUnitStore(boundary=boundary, graph_id=graph_id)
        materialized = await store.materialize(
            [_record(quote=None)],
            document_length=len(RAW),
            source_bytes=RAW.encode(),
            run_id="quote-none-run",
            invocation_id="materialize-1",
        )
        assert [unit.unit_id for unit in materialized.units] == ["tu_probe"]
        queried = await store.query(
            ["tu_probe"], run_id="quote-none-run", invocation_id="query-1"
        )
        assert [unit.quote for unit in queried] == [None]
        assessed = await store.assess(
            ["tu_probe"], run_id="quote-none-run", invocation_id="assess-1"
        )
        assert [task.quote for task in assessed] == [None]

    asyncio.run(run())


def test_textunit_store_uses_host_runtime_budget_and_journal_on_real_traverse(
    traverse_server: TraverseServer,
) -> None:
    async def run() -> None:
        graph_id = _graph_id()
        boundary = GraphBoundary(TraverseGraphAdapter(traverse_server.client))
        await boundary.open_graph(graph_id)
        host_store = MemoryRunStore()
        host_budget, ledger, policy = _host_budget(amount=10)
        store = TextUnitStore(
            boundary=boundary,
            graph_id=graph_id,
            run_store=host_store,
            runtime_budget=host_budget,
        )
        await store.materialize(
            [_record(quote=RAW)],
            document_length=len(RAW),
            source_bytes=RAW.encode(),
            run_id="host-run",
            invocation_id="materialize-1",
        )
        await store.query(
            ["tu_probe"], run_id="host-run", invocation_id="query-1"
        )
        await store.assess(
            ["tu_probe"], run_id="host-run", invocation_id="assess-1"
        )
        assert [request.name for request in policy.reserved] == [
            "textunit.materialize.v1",
            "textunit.query.v1",
            "textunit.assess.v1",
        ]
        assert len(ledger.reserved) == 3
        assert len(ledger.settled) == 3
        assert all(row["spent_milli"] == 10 for row in ledger.settled)
        assert any("graph_operation" in key for key in host_store.journals)
        assert [request.invocation_id for request in policy.reserved] == [
            TextUnitStore.budget_invocation_id(
                "textunit.materialize.v1", "host-run", "materialize-1"
            ),
            TextUnitStore.budget_invocation_id("textunit.query.v1", "host-run", "query-1"),
            TextUnitStore.budget_invocation_id("textunit.assess.v1", "host-run", "assess-1"),
        ]
        mapped = await store.map_units(
            ["tu_probe"], run_id="host-run", invocation_id="map-1"
        )
        assert mapped.value.mapping["tu_probe"] == ("tu_probe",)
        assert policy.reserved[-1].name == "graph.map_candidates.v1"
        assert policy.reserved[-1].invocation_id == TextUnitStore.budget_invocation_id(
            "graph.map_candidates.v1", "host-run", "map-1"
        )
        mapped_again = await store.map_units(
            ["tu_probe"], run_id="host-run", invocation_id="map-1"
        )
        assert mapped_again.replayed is True
        assert len(ledger.reserved) == 4
        assert len(ledger.settled) == 4

    asyncio.run(run())


def test_host_budget_denial_blocks_textunit_before_mutation_or_journal(
    traverse_server: TraverseServer,
) -> None:
    async def run() -> None:
        graph_id = _graph_id()
        boundary = GraphBoundary(TraverseGraphAdapter(traverse_server.client))
        await boundary.open_graph(graph_id)
        host_store = MemoryRunStore()
        host_budget, ledger, policy = _host_budget(deny=True)
        store = TextUnitStore(
            boundary=boundary,
            graph_id=graph_id,
            run_store=host_store,
            runtime_budget=host_budget,
        )
        with pytest.raises(BudgetExceeded):
            await store.materialize(
                [_record(quote=RAW)],
                document_length=len(RAW),
                source_bytes=RAW.encode(),
                run_id="denied-run",
                invocation_id="materialize-1",
            )
        assert policy.reserved
        assert ledger.settled == []
        assert store.journal == ()
        assert dict(host_store.journals) == {}
        snapshot = await boundary.snapshot()
        assert snapshot.nodes == ()
        assert store._units == {}

    asyncio.run(run())


def test_host_budget_replay_does_not_reserve_settle_or_mutate_again(
    traverse_server: TraverseServer,
) -> None:
    async def run() -> None:
        graph_id = _graph_id()
        boundary = GraphBoundary(TraverseGraphAdapter(traverse_server.client))
        await boundary.open_graph(graph_id)
        host_store = MemoryRunStore()
        host_budget, ledger, policy = _host_budget(amount=10)
        store = TextUnitStore(
            boundary=boundary,
            graph_id=graph_id,
            run_store=host_store,
            runtime_budget=host_budget,
        )
        first = await store.materialize(
            [_record(quote=RAW)],
            document_length=len(RAW),
            source_bytes=RAW.encode(),
            run_id="replay-run",
            invocation_id="materialize-1",
        )
        assert first.replayed is False
        queried = await store.query(
            ["tu_probe"], run_id="replay-run", invocation_id="query-1"
        )
        assert queried[0].unit_id == "tu_probe"
        assessed = await store.assess(
            ["tu_probe"], run_id="replay-run", invocation_id="assess-1"
        )
        assert assessed[0].unit_id == "tu_probe"
        version = (await boundary.snapshot()).version
        reserved_before = len(ledger.reserved)
        settled_before = len(ledger.settled)
        journal_before = list(host_store.journals["textunit:graph_operation"])

        second = await store.materialize(
            [_record(quote=RAW)],
            document_length=len(RAW),
            source_bytes=RAW.encode(),
            run_id="replay-run",
            invocation_id="materialize-1",
        )
        assert second.replayed is True
        assert [unit.unit_id for unit in second.units] == ["tu_probe"]
        assert len(ledger.reserved) == reserved_before
        assert len(ledger.settled) == settled_before
        assert (await boundary.snapshot()).version == version
        assert list(host_store.journals["textunit:graph_operation"]) == journal_before
        replayed_query = await store.query(
            ["tu_probe"], run_id="replay-run", invocation_id="query-1"
        )
        replayed_assess = await store.assess(
            ["tu_probe"], run_id="replay-run", invocation_id="assess-1"
        )
        assert replayed_query.replayed is True and replayed_query[0].unit_id == "tu_probe"
        assert replayed_assess.replayed is True and replayed_assess[0].unit_id == "tu_probe"
        assert len(ledger.reserved) == reserved_before
        assert len(ledger.settled) == settled_before
        assert (await boundary.snapshot()).version == version
        assert list(host_store.journals["textunit:graph_operation"]) == journal_before

        # A fresh store over the same host journal, budget, and open graph
        # replays by reading the graph without reserve/settle/mutate.
        replay_store = TextUnitStore(
            boundary=boundary,
            graph_id=graph_id,
            run_store=host_store,
            runtime_budget=host_budget,
        )
        replayed = await replay_store.materialize(
            [_record(quote=RAW)],
            document_length=len(RAW),
            source_bytes=RAW.encode(),
            run_id="replay-run",
            invocation_id="materialize-1",
        )
        assert replayed.replayed is True
        assert len(ledger.reserved) == reserved_before
        assert len(ledger.settled) == settled_before
        assert (await boundary.snapshot()).version == version
        assert list(host_store.journals["textunit:graph_operation"]) == journal_before

    asyncio.run(run())


def _legacy_properties(record: TextUnitRecord) -> dict[str, Any]:
    return {
        "unit_id": record.unit_id,
        "source_uri": record.source_uri,
        "document_version": record.document_version,
        "content_sha256": record.content_sha256,
        "raw_locator": record.raw_locator,
        "raw_text_sha256": record.raw_text_sha256,
        "quote": record.quote,
        "normalization_version": record.normalization_version,
        "normalized_locator": record.normalized_locator,
        "coverage_sha256": record.coverage_sha256,
        "parser_version": record.parser_version,
        "structure": dict(record.structure),
        "relations": [dict(item) for item in record.relations],
    }


def test_legacy_quote_none_journal_replays_without_digest_drift() -> None:
    async def run() -> None:
        record = _record(quote=None)
        legacy_result = {
            "document_version": record.document_version,
            "document_length": len(RAW),
            "decoded_length": len(RAW),
            "units": [_legacy_properties(record)],
        }
        trace = TextUnitOperationTrace(
            op="textunit.materialize.v1",
            run_id="legacy-run",
            invocation_id="materialize-1",
            result=legacy_result,
            units_materialized=True,
            ledgers=("textunit:graph_operation",),
        )
        host_store = MemoryRunStore()
        journal = RunStoreOperationJournal(host_store, "textunit")
        await journal.append(
            "legacy-run:materialize-1",
            {
                "op": "textunit.materialize.v1",
                "run_id": "legacy-run",
                "invocation_id": "materialize-1",
                # Literal digest produced by the old properties() form with quote: null.
                "input_digest": "d9d0874ceacabc288b97905c1c2c70a2a49581c59c2716ac0d18d7fae94db16e",
                "result": legacy_result,
                "trace": trace.to_dict(),
            },
        )
        boundary = GraphBoundary(InMemoryGraphAdapter())
        await boundary.open_graph("legacy")
        store = TextUnitStore(
            boundary=boundary,
            graph_id="legacy",
            run_store=host_store,
        )
        with pytest.raises(TextUnitReplayError, match="missing TextUnit"):
            await store.materialize(
                [record],
                document_length=len(RAW),
                source_bytes=RAW.encode(),
                run_id="legacy-run",
                invocation_id="materialize-1",
            )
        assert (await boundary.snapshot()).version == 0

        await boundary.mutate(
            GraphMutation.upsert_node(NodeRecord("tu_probe", ("TextUnit",), record.properties()))
        )
        replayed = await store.materialize(
            [record],
            document_length=len(RAW),
            source_bytes=RAW.encode(),
            run_id="legacy-run",
            invocation_id="materialize-1",
        )
        assert replayed.replayed is True
        assert [unit.unit_id for unit in replayed.units] == ["tu_probe"]
        assert replayed.units[0].quote is None
        assert (await boundary.snapshot()).version == 1

    asyncio.run(run())


@pytest.mark.parametrize("failure", ["policy", "ledger"])
def test_failed_settlement_keeps_pending_and_replay_does_not_release(
    traverse_server: TraverseServer, failure: str
) -> None:
    async def run() -> None:
        graph_id = _graph_id()
        boundary = GraphBoundary(TraverseGraphAdapter(traverse_server.client))
        await boundary.open_graph(graph_id)
        host_store = MemoryRunStore()
        if failure == "policy":
            host_budget, ledger, policy = _host_budget(
                amount=10, policy_settle_error=RuntimeError("settle failed")
            )
        else:
            host_budget, ledger, policy = _host_budget(
                amount=10, ledger_settle_error=RuntimeError("ledger settle boom")
            )
        store = TextUnitStore(
            boundary=boundary,
            graph_id=graph_id,
            run_store=host_store,
            runtime_budget=host_budget,
        )
        with pytest.raises(BudgetStateError):
            await store.materialize(
                [_record(quote=RAW)],
                document_length=len(RAW),
                source_bytes=RAW.encode(),
                run_id="failed-settle-run",
                invocation_id="materialize-1",
            )
        assert len(ledger.reserved) == 1
        assert ledger.settled == []
        assert ledger.released == []
        assert [event["kind"] for event in ledger.events()] == ["reserve"]
        assert len(host_budget.pending()) == 1
        assert len(host_budget.unresolved()) == 1
        assert policy.settled and policy.settled[-1][1] is True
        snapshot = await boundary.snapshot()
        assert [node.node_id for node in snapshot.nodes] == ["tu_probe"]
        events = list(host_store.journals["textunit:graph_operation"])
        assert len(events) == 1

        # Replay returns the persisted result but never releases or re-settles
        # the still-pending hold.
        replayed = await store.materialize(
            [_record(quote=RAW)],
            document_length=len(RAW),
            source_bytes=RAW.encode(),
            run_id="failed-settle-run",
            invocation_id="materialize-1",
        )
        assert replayed.replayed is True
        assert len(ledger.reserved) == 1
        assert ledger.settled == []
        assert ledger.released == []
        assert len(host_budget.pending()) == 1
        assert len(host_budget.unresolved()) == 1
        assert list(host_store.journals["textunit:graph_operation"]) == events
        assert (await boundary.snapshot()).version == snapshot.version
        invocation_id = TextUnitStore.budget_invocation_id(
            "textunit.materialize.v1", "failed-settle-run", "materialize-1"
        )
        assert host_budget.reservation_for(invocation_id) in host_budget.pending()
        host_budget.reconcile_invocation(invocation_id, release=True)
        assert host_budget.pending() == ()
        assert len(ledger.released) == 1
        assert len(ledger.settled) == 0

    asyncio.run(run())


def test_post_mutation_journal_failure_never_releases_reservation(
    traverse_server: TraverseServer,
) -> None:
    async def run() -> None:
        graph_id = _graph_id()
        boundary = GraphBoundary(TraverseGraphAdapter(traverse_server.client))
        await boundary.open_graph(graph_id)
        host_store = _FailingJournalRunStore()
        host_budget, ledger, policy = _host_budget(amount=10)
        store = TextUnitStore(
            boundary=boundary,
            graph_id=graph_id,
            run_store=host_store,
            runtime_budget=host_budget,
        )
        with pytest.raises(RuntimeError, match="journal append failed"):
            await store.materialize(
                [_record(quote=RAW)],
                document_length=len(RAW),
                source_bytes=RAW.encode(),
                run_id="post-mutation-run",
                invocation_id="materialize-1",
            )
        assert [node.node_id for node in (await boundary.snapshot()).nodes] == ["tu_probe"]
        assert ledger.released == []
        assert len(ledger.settled) == 1
        assert ledger.settled[0]["spent_milli"] == 0
        assert policy.settled and policy.settled[-1][1] is False
        assert host_budget.pending() == ()

    asyncio.run(run())


def test_budget_denial_precedes_graph_io_for_query_assess_and_map(
    traverse_server: TraverseServer,
) -> None:
    async def run() -> None:
        graph_id = _graph_id()
        boundary = _CountingBoundary(TraverseGraphAdapter(traverse_server.client))
        await boundary.open_graph(graph_id)
        # Seed one unit into the graph, then use a fresh store with an empty
        # local cache so query/assess would otherwise reach the boundary.
        seed = TextUnitStore(boundary=boundary, graph_id=graph_id)
        await seed.materialize(
            [_record(quote=RAW)],
            document_length=len(RAW),
            source_bytes=RAW.encode(),
            run_id="seed-run",
            invocation_id="seed-materialize",
        )
        for operation in ("query", "assess"):
            host_store = MemoryRunStore()
            host_budget, ledger, policy = _host_budget(deny=True)
            store = TextUnitStore(
                boundary=boundary,
                graph_id=graph_id,
                run_store=host_store,
                runtime_budget=host_budget,
            )
            before = boundary.query_calls
            with pytest.raises(BudgetExceeded):
                if operation == "query":
                    await store.query(
                        ["tu_probe"], run_id="deny-run", invocation_id="op-1"
                    )
                else:
                    await store.assess(
                        ["tu_probe"], run_id="deny-run", invocation_id="op-1"
                    )
            assert boundary.query_calls == before
            assert policy.reserved
            assert ledger.events() == []
            assert dict(host_store.journals) == {}
            assert store.journal == ()
            assert host_budget.pending() == ()

        host_store = MemoryRunStore()
        host_budget, ledger, policy = _host_budget(deny=True)
        store = TextUnitStore(
            boundary=boundary,
            graph_id=graph_id,
            run_store=host_store,
            runtime_budget=host_budget,
        )
        before = boundary.query_calls
        with pytest.raises(BudgetExceeded):
            await store.map_units(
                ["tu_probe"], run_id="deny-run", invocation_id="map-1"
            )
        assert boundary.query_calls == before
        assert ledger.events() == []
        assert host_budget.pending() == ()

    asyncio.run(run())


def test_budget_denial_precedes_traverse_io() -> None:
    async def run() -> None:
        graph_id = _graph_id()
        boundary = _CountingBoundary(InMemoryGraphAdapter())
        await boundary.open_graph(graph_id)
        seed = TextUnitStore(boundary=boundary, graph_id=graph_id)
        await seed.materialize(
            [_record(quote=RAW)],
            document_length=len(RAW),
            source_bytes=RAW.encode(),
            run_id="seed-run",
            invocation_id="seed-materialize",
        )
        host_store = MemoryRunStore()
        host_budget, ledger, policy = _host_budget(deny=True)
        store = TextUnitStore(
            boundary=boundary,
            graph_id=graph_id,
            run_store=host_store,
            runtime_budget=host_budget,
        )
        before = boundary.traverse_calls
        with pytest.raises(BudgetExceeded):
            await store.traverse(
                ["tu_probe"], run_id="deny-run", invocation_id="traverse-1"
            )
        assert boundary.traverse_calls == before
        assert policy.reserved
        assert ledger.events() == []
        assert host_budget.pending() == ()

    asyncio.run(run())


def test_assess_missing_unit_without_graph_io_releases_without_journal() -> None:
    async def run() -> None:
        boundary = _CountingBoundary(InMemoryGraphAdapter())
        host_store = MemoryRunStore()
        host_budget, ledger, policy = _host_budget(amount=10, failure_amount=5)
        store = TextUnitStore(
            boundary=boundary,
            graph_id="not-opened",
            run_store=host_store,
            runtime_budget=host_budget,
        )
        with pytest.raises(TextUnitNotFoundError):
            await store.assess(
                ["missing"], run_id="missing-run", invocation_id="assess-1"
            )
        assert boundary.query_calls == 0
        assert policy.reserved
        assert policy.settled == []
        assert len(ledger.reserved) == 1
        assert len(ledger.released) == 1
        assert ledger.settled == []
        assert host_budget.pending() == ()
        assert store.journal == ()
        assert dict(host_store.journals) == {}

    asyncio.run(run())


def test_assess_missing_unit_after_graph_io_uses_failure_settlement(
    traverse_server: TraverseServer,
) -> None:
    async def run() -> None:
        graph_id = _graph_id()
        boundary = _CountingBoundary(TraverseGraphAdapter(traverse_server.client))
        await boundary.open_graph(graph_id)
        host_store = MemoryRunStore()
        host_budget, ledger, policy = _host_budget(amount=10, failure_amount=5)
        store = TextUnitStore(
            boundary=boundary,
            graph_id=graph_id,
            run_store=host_store,
            runtime_budget=host_budget,
        )
        with pytest.raises(TextUnitNotFoundError):
            await store.assess(
                ["missing"], run_id="missing-run", invocation_id="assess-1"
            )
        assert boundary.query_calls == 1
        assert policy.reserved
        assert len(policy.settled) == 1 and policy.settled[0][1] is False
        assert len(ledger.reserved) == 1
        assert len(ledger.settled) == 1
        assert ledger.settled[0]["spent_milli"] == 5
        assert ledger.released == []
        assert host_budget.pending() == ()
        assert store.journal == ()
        assert dict(host_store.journals) == {}

    asyncio.run(run())


def test_legacy_map_units_journal_replays_without_new_budget_reservation() -> None:
    async def run() -> None:
        graph_id = _graph_id()
        boundary = GraphBoundary(InMemoryGraphAdapter())
        await boundary.open_graph(graph_id)
        seed = TextUnitStore(
            boundary=boundary, graph_id=graph_id, run_store=MemoryRunStore()
        )
        await seed.materialize(
            [_record(quote=RAW)],
            document_length=len(RAW),
            source_bytes=RAW.encode(),
            run_id="seed-run",
            invocation_id="seed-materialize",
        )
        run_id = "legacy-map-run"
        host_store = MemoryRunStore()
        budget1, ledger1, policy1 = _host_budget(amount=10)
        runner = GraphOperationRunner(
            boundary,
            journal=RunStoreOperationJournal(host_store, run_id),
            authorized_scopes={"textunit"},
            budget=budget1,
        )
        old_envelope = OperationEnvelope.map_candidates(
            MapCandidatesInputs(
                graph_id=graph_id,
                candidate_ids=("tu_probe",),
                candidate_field="unit_id",
                kinds=("TextUnit",),
                limit=100,
            ),
            auth_scope="textunit",
            run_id=run_id,
            invocation_id="map-1",
            budget=OperationBudget(account=budget1.account),
        )
        old = await runner.run(old_envelope)
        assert old.replayed is False
        journal_key = f"{run_id}:graph_operation"
        journal_before = list(host_store.journals[journal_key])
        assert len(ledger1.reserved) == 1 and len(ledger1.settled) == 1

        budget2, ledger2, policy2 = _host_budget(deny=True)
        store = TextUnitStore(
            boundary=boundary,
            graph_id=graph_id,
            run_store=host_store,
            runtime_budget=budget2,
        )
        replayed = await store.map_units(
            ["tu_probe"], run_id=run_id, invocation_id="map-1"
        )
        assert replayed.replayed is True
        assert replayed.idempotency_key == old.idempotency_key
        assert replayed.value.mapping["tu_probe"] == ("tu_probe",)
        assert list(host_store.journals[journal_key]) == journal_before
        assert ledger2.events() == []
        assert policy2.reserved == []

    asyncio.run(run())


def test_envelope_budget_invocation_id_is_separate_from_idempotency_key() -> None:
    async def run() -> None:
        graph_id = _graph_id()
        boundary = GraphBoundary(InMemoryGraphAdapter())
        await boundary.open_graph(graph_id)
        seed = TextUnitStore(
            boundary=boundary, graph_id=graph_id, run_store=MemoryRunStore()
        )
        await seed.materialize(
            [_record(quote=RAW)],
            document_length=len(RAW),
            source_bytes=RAW.encode(),
            run_id="seed-run",
            invocation_id="seed-materialize",
        )
        inputs = MapCandidatesInputs(
            graph_id=graph_id,
            candidate_ids=("tu_probe",),
            candidate_field="unit_id",
            kinds=("TextUnit",),
            limit=100,
        )
        base = OperationEnvelope.map_candidates(
            inputs,
            auth_scope="textunit",
            run_id="sep-run",
            invocation_id="raw-inv",
            budget=OperationBudget(account="host-textunit"),
        )
        separated = OperationEnvelope.map_candidates(
            inputs,
            auth_scope="textunit",
            run_id="sep-run",
            invocation_id="raw-inv",
            budget=OperationBudget(account="host-textunit"),
            budget_invocation_id="budget-inv",
        )
        assert separated.idempotency_key == base.idempotency_key
        host_store = MemoryRunStore()
        host_budget, ledger, policy = _host_budget(amount=10)
        runner = GraphOperationRunner(
            boundary,
            journal=RunStoreOperationJournal(host_store, "sep-run"),
            authorized_scopes={"textunit"},
            budget=host_budget,
        )
        result = await runner.run(separated)
        assert result.replayed is False
        assert [request.invocation_id for request in policy.reserved] == [
            "budget-inv"
        ]
        assert len(ledger.reserved) == 1

    asyncio.run(run())


def test_runtime_budget_restore_reconciles_pending_textunit_hold_after_crash(
    traverse_server: TraverseServer,
) -> None:
    pytest.importorskip("swe_budget")
    from swe.budget import NativeBudgetLedger

    async def run() -> None:
        graph_id = _graph_id()
        boundary = GraphBoundary(TraverseGraphAdapter(traverse_server.client))
        await boundary.open_graph(graph_id)
        run_id = "crash-run"
        ledger = NativeBudgetLedger()
        ledger.allocate(
            run_id=run_id,
            account="host-textunit",
            amount_milli=1_000,
            key="crash-run:alloc",
        )
        budget = RuntimeBudget(
            ledger,
            _Policy(amount=10, settle_error=RuntimeError("settle failed")),
            account="host-textunit",
        )
        store = TextUnitStore(
            boundary=boundary,
            graph_id=graph_id,
            run_store=MemoryRunStore(),
            runtime_budget=budget,
        )
        with pytest.raises(BudgetStateError):
            await store.materialize(
                [_record(quote=RAW)],
                document_length=len(RAW),
                source_bytes=RAW.encode(),
                run_id=run_id,
                invocation_id="materialize-1",
            )
        invocation_id = TextUnitStore.budget_invocation_id(
            "textunit.materialize.v1", run_id, "materialize-1"
        )
        assert [item.request.invocation_id for item in budget.pending()] == [invocation_id]

        # Simulate a fresh process restoring the host ledger event log.
        replayed_ledger = NativeBudgetLedger.replay(ledger.events())
        restored_budget = RuntimeBudget(
            replayed_ledger, _Policy(amount=10), account="host-textunit"
        )
        assert restored_budget.restore(run_id=run_id) == 1
        assert [item.request.invocation_id for item in restored_budget.pending()] == [
            invocation_id
        ]
        restored_budget.reconcile_invocation(invocation_id, release=True)
        assert restored_budget.pending() == ()
        assert restored_budget.unresolved() == ()

    asyncio.run(run())


async def _seed_commit_error_scenario(
    operation: str, error_factory: Any
) -> tuple[TextUnitStore, Any, _RecordingLedger, _Policy, RuntimeBudget]:
    graph_id = _graph_id()
    boundary = _CountingBoundary(InMemoryGraphAdapter())
    await boundary.open_graph(graph_id)
    host_store = _CommitThenRaiseRunStore()
    host_budget, ledger, policy = _host_budget(amount=10, failure_amount=5)
    store = TextUnitStore(
        boundary=boundary,
        graph_id=graph_id,
        run_store=host_store,
        runtime_budget=host_budget,
    )
    await store.materialize(
        [_record(quote=RAW)],
        document_length=len(RAW),
        source_bytes=RAW.encode(),
        run_id="seed-run",
        invocation_id="seed-materialize",
    )
    host_store.armed = True
    host_store.error_factory = error_factory
    return store, host_store, ledger, policy, host_budget


async def _invoke_textunit_operation(store: TextUnitStore, operation: str) -> Any:
    if operation == "materialize_empty":
        return await store.materialize(
            [],
            document_length=0,
            run_id="commit-error-run",
            invocation_id="op-1",
        )
    if operation == "query":
        return await store.query(
            ["tu_probe"], run_id="commit-error-run", invocation_id="op-1"
        )
    if operation == "traverse":
        return await store.traverse(
            ["tu_probe"], run_id="commit-error-run", invocation_id="op-1"
        )
    if operation == "assess_local":
        return await store.assess(
            ["tu_probe"], run_id="commit-error-run", invocation_id="op-1"
        )
    raise AssertionError(operation)


_OPERATION_NAMES = {
    "materialize_empty": "textunit.materialize.v1",
    "query": "textunit.query.v1",
    "traverse": "textunit.traverse.v1",
    "assess_local": "textunit.assess.v1",
}


@pytest.mark.parametrize(
    "operation", ["materialize_empty", "query", "traverse", "assess_local"]
)
def test_journal_commit_then_error_never_releases_reservation(operation: str) -> None:
    async def run() -> None:
        store, host_store, ledger, policy, host_budget = (
            await _seed_commit_error_scenario(
                operation, lambda: RuntimeError("journal wrote then failed")
            )
        )
        reserved_before = len(ledger.reserved)
        settled_before = len(ledger.settled)
        with pytest.raises(RuntimeError, match="journal wrote then failed"):
            await _invoke_textunit_operation(store, operation)
        journal_key = "textunit:graph_operation"
        op_events = [
            event
            for event in host_store.journals.get(journal_key, [])
            if event.get("run_id") == "commit-error-run"
        ]
        assert len(op_events) == 1
        assert len(ledger.reserved) == reserved_before + 1
        assert len(ledger.settled) == settled_before + 1
        assert ledger.settled[-1]["spent_milli"] == 5
        assert ledger.released == []
        assert policy.settled[-1][1] is False
        assert host_budget.pending() == ()
        journal_before = list(host_store.journals[journal_key])

        replayed = await _invoke_textunit_operation(store, operation)
        assert replayed.replayed is True
        assert len(ledger.reserved) == reserved_before + 1
        assert len(ledger.settled) == settled_before + 1
        assert ledger.released == []
        assert host_budget.pending() == ()
        assert list(host_store.journals[journal_key]) == journal_before

    asyncio.run(run())


@pytest.mark.parametrize(
    "operation", ["materialize_empty", "query", "traverse", "assess_local"]
)
def test_journal_commit_then_cancel_keeps_hold_pending_and_replay_does_not_release(
    operation: str,
) -> None:
    async def run() -> None:
        store, host_store, ledger, policy, host_budget = (
            await _seed_commit_error_scenario(
                operation,
                lambda: asyncio.CancelledError("journal wrote then cancelled"),
            )
        )
        reserved_before = len(ledger.reserved)
        settled_before = len(ledger.settled)
        with pytest.raises(asyncio.CancelledError, match="journal wrote then cancelled"):
            await _invoke_textunit_operation(store, operation)
        journal_key = "textunit:graph_operation"
        op_events = [
            event
            for event in host_store.journals.get(journal_key, [])
            if event.get("run_id") == "commit-error-run"
        ]
        assert len(op_events) == 1
        expected_id = TextUnitStore.budget_invocation_id(
            _OPERATION_NAMES[operation], "commit-error-run", "op-1"
        )
        assert [item.request.invocation_id for item in host_budget.pending()] == [
            expected_id
        ]
        assert len(ledger.reserved) == reserved_before + 1
        assert len(ledger.settled) == settled_before
        assert ledger.released == []
        journal_before = list(host_store.journals[journal_key])

        replayed = await _invoke_textunit_operation(store, operation)
        assert replayed.replayed is True
        assert len(ledger.reserved) == reserved_before + 1
        assert len(ledger.settled) == settled_before
        assert ledger.released == []
        assert [item.request.invocation_id for item in host_budget.pending()] == [
            expected_id
        ]
        assert list(host_store.journals[journal_key]) == journal_before

    asyncio.run(run())


def test_graph_backed_live_units_are_materialized_on_fresh_store_same_run_and_restart(
    traverse_server: TraverseServer,
) -> None:
    async def run() -> None:
        graph_id = _graph_id()
        boundary = GraphBoundary(TraverseGraphAdapter(traverse_server.client))
        await boundary.open_graph(graph_id)
        seed = TextUnitStore(boundary=boundary, graph_id=graph_id, run_store=MemoryRunStore())
        await seed.materialize(
            [_record(quote=RAW)],
            document_length=len(RAW),
            source_bytes=RAW.encode(),
            run_id="seed-run",
            invocation_id="seed-materialize",
        )
        # A fresh store has an empty process-local cache: the units exist only
        # in the verified live Traverse graph, as after restart.
        fresh = TextUnitStore(boundary=boundary, graph_id=graph_id, run_store=MemoryRunStore())
        queried = await fresh.query(
            ["tu_probe"], run_id="restart-run", invocation_id="query-1"
        )
        assert [unit.unit_id for unit in queried] == ["tu_probe"]
        assert queried.trace.units_materialized is True
        assert textunit_pipeline_check(queried.trace) == []
        assessed = await fresh.assess(
            ["tu_probe"], run_id="restart-run", invocation_id="assess-1"
        )
        assert [task.unit_id for task in assessed] == ["tu_probe"]
        assert assessed.trace.units_materialized is True
        assert textunit_pipeline_check(assessed.trace) == []

    asyncio.run(run())


def test_graph_backed_imported_live_units_pass_trace_without_memory_cache(
    traverse_server: TraverseServer,
) -> None:
    async def run() -> None:
        source_id = _graph_id()
        source_boundary = GraphBoundary(TraverseGraphAdapter(traverse_server.client))
        await source_boundary.open_graph(source_id)
        seed = TextUnitStore(
            boundary=source_boundary, graph_id=source_id, run_store=MemoryRunStore()
        )
        await seed.materialize(
            [_record(quote=RAW)],
            document_length=len(RAW),
            source_bytes=RAW.encode(),
            run_id="source-run",
            invocation_id="source-materialize",
        )
        snapshot = await source_boundary.snapshot()
        destination_id = _graph_id()
        destination = GraphBoundary(TraverseGraphAdapter(traverse_server.client))
        await destination.open_graph(destination_id)
        await destination.mutate(
            *[GraphMutation.upsert_node(node) for node in snapshot.nodes],
            *[GraphMutation.upsert_edge(edge) for edge in snapshot.edges],
        )
        imported = TextUnitStore(
            boundary=destination, graph_id=destination_id, run_store=MemoryRunStore()
        )
        queried = await imported.query(
            ["tu_probe"], run_id="imported-run", invocation_id="query-1"
        )
        assert [unit.unit_id for unit in queried] == ["tu_probe"]
        assert queried.trace.units_materialized is True
        assert textunit_pipeline_check(queried.trace) == []
        assessed = await imported.assess(
            ["tu_probe"], run_id="imported-run", invocation_id="assess-1"
        )
        assert [task.unit_id for task in assessed] == ["tu_probe"]
        assert assessed.trace.units_materialized is True
        assert textunit_pipeline_check(assessed.trace) == []

    asyncio.run(run())


def test_graph_backed_trace_still_fails_closed_for_empty_wrong_and_session_mismatch(
    traverse_server: TraverseServer,
) -> None:
    async def run() -> None:
        empty_id = _graph_id()
        empty_boundary = GraphBoundary(TraverseGraphAdapter(traverse_server.client))
        await empty_boundary.open_graph(empty_id)
        empty_store = TextUnitStore(
            boundary=empty_boundary, graph_id=empty_id, run_store=MemoryRunStore()
        )
        missing = await empty_store.query(
            ["tu_probe"], run_id="empty-run", invocation_id="query-1"
        )
        assert list(missing) == []
        assert missing.trace.units_materialized is False
        assert "no materialized TextUnit before assessment" in textunit_pipeline_check(
            missing.trace
        )
        with pytest.raises(TextUnitNotFoundError):
            await empty_store.assess(
                ["tu_probe"], run_id="empty-run", invocation_id="assess-1"
            )

        graph_id = _graph_id()
        adapter = TraverseGraphAdapter(
            traverse_server.client, require_state_session=True
        )
        boundary = GraphBoundary(adapter)
        await boundary.open_graph(graph_id)
        await boundary.bootstrap_state_session("session-run")
        seed = TextUnitStore(boundary=boundary, graph_id=graph_id, run_store=MemoryRunStore())
        await seed.materialize(
            [_record(quote=RAW)],
            document_length=len(RAW),
            source_bytes=RAW.encode(),
            run_id="session-run",
            invocation_id="seed-materialize",
        )
        fresh = TextUnitStore(boundary=boundary, graph_id=graph_id, run_store=MemoryRunStore())
        wrong = await fresh.query(
            ["not-the-unit"], run_id="session-run", invocation_id="wrong-id"
        )
        assert list(wrong) == []
        assert wrong.trace.units_materialized is False
        assert "no materialized TextUnit before assessment" in textunit_pipeline_check(
            wrong.trace
        )
        # A different run id has no session marker and must fail before the
        # live graph is treated as materialized.
        with pytest.raises(StateSessionError):
            await fresh.query(
                ["tu_probe"], run_id="missing-session-run", invocation_id="query-session"
            )
        # The verified matching session remains usable after restart.
        restarted = TextUnitStore(
            boundary=boundary, graph_id=graph_id, run_store=MemoryRunStore()
        )
        verified = await restarted.query(
            ["tu_probe"], run_id="session-run", invocation_id="verified-query"
        )
        assert verified.trace.units_materialized is True
        assert textunit_pipeline_check(verified.trace) == []

    asyncio.run(run())
