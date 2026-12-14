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

from swe.budget import BudgetExceeded, BudgetOutcome, BudgetRequest, RuntimeBudget
from swe.graph_boundary import GraphBoundary
from swe.run_store import MemoryRunStore
from swe.textunit import TextUnitRecord, TextUnitStore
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
    def __init__(self, *, deny: bool = False) -> None:
        self.deny = deny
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
                "id": self.next_id,
                "run_id": run_id,
                "account": account,
                "amount_milli": amount_milli,
                "key": key,
            }
        )
        return self.next_id

    def settle(self, *, reservation_id: int, spent_milli: int, key: str) -> None:
        self.settled.append(
            {
                "id": reservation_id,
                "spent_milli": spent_milli,
                "key": key,
            }
        )

    def release(self, *, reservation_id: int, key: str) -> None:
        self.released.append({"id": reservation_id, "key": key})

    def lookup(self, *, key: str) -> dict[str, Any] | None:
        return None

    def balance(self, *, account: str) -> dict[str, int]:
        return {"allocated_milli": 1_000, "spent_milli": 0, "reserved_milli": 0}

    def events(self) -> list[dict[str, Any]]:
        return [*self.reserved, *self.settled, *self.released]


class _Policy:
    def __init__(self, *, amount: int = 10) -> None:
        self.amount = amount
        self.reserved: list[BudgetRequest] = []
        self.settled: list[tuple[BudgetRequest, bool]] = []

    def reserve(self, request: BudgetRequest) -> int:
        self.reserved.append(request)
        return self.amount

    def settle(self, request: BudgetRequest, outcome: BudgetOutcome) -> int:
        self.settled.append((request, bool(outcome.ok)))
        return self.amount if outcome.ok else 0


def _host_budget(
    *, deny: bool = False, amount: int = 10
) -> tuple[RuntimeBudget, _RecordingLedger, _Policy]:
    ledger = _RecordingLedger(deny=deny)
    policy = _Policy(amount=amount)
    budget = RuntimeBudget(ledger, policy, account="host-textunit")
    return budget, ledger, policy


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
        mapped = await store.map_units(
            ["tu_probe"], run_id="host-run", invocation_id="map-1"
        )
        assert mapped.value.mapping["tu_probe"] == ("tu_probe",)
        assert policy.reserved[-1].name == "graph.map_candidates.v1"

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

        # A fresh store over the same host journal and budget replays without
        # touching the graph or the budget.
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
