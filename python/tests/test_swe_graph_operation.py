"""Graph operation envelope, journal, replay, budget, and event order.

The graph backend is the merged in-memory reference adapter.  These tests use
only the public ``GraphBoundary`` and ``RuntimeBudget`` contracts, so they run
without ``swe_native`` or ``swe_budget``.
"""

from __future__ import annotations

import ast
import asyncio
from collections.abc import Mapping, Sequence
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest
from swe.budget import (
    BudgetExceeded,
    BudgetOutcome,
    BudgetRequest,
    RuntimeBudget,
)
from swe.graph_boundary import (
    MAX_LIMIT,
    GraphBoundary,
    GraphCapabilities,
    GraphMutation,
    InMemoryGraphAdapter,
    NodeRecord,
)
from swe.graph_operation import (
    EVENT_ADAPTER_COMPLETED,
    EVENT_AUTHORIZED,
    EVENT_AUTHORIZATION_DENIED,
    EVENT_BUDGET_RESERVED,
    EVENT_BUDGET_SETTLED,
    EVENT_CANCELLED,
    EVENT_CAPABILITY_MISMATCH,
    EVENT_COMPLETED,
    EVENT_GRAPH_MISMATCH,
    EVENT_RESULT,
    EVENT_STARTED,
    GRAPH_OPERATION_JOURNAL_NAMESPACE,
    MIN_STEM_LENGTH,
    MIN_TOKEN_LENGTH,
    OPERATION_ID,
    SIMILAR_OPERATION_ID,
    SIMILAR_OPERATION_NAME,
    SIMILAR_V2_OPERATION_ID,
    SIMILAR_V2_OPERATION_NAME,
    SIMILAR_V2_OPERATION_VERSION,
    SIMILAR_VECTORS_OPERATION_ID,
    SIMILAR_VECTORS_OPERATION_NAME,
    SIMILAR_VECTORS_OPERATION_VERSION,
    GraphOperationRunner,
    MapCandidatesInputs,
    MemoryOperationEventSink,
    MemoryOperationJournal,
    OperationAuthorizationError,
    OperationBudget,
    OperationBudgetRefused,
    OperationCancelled,
    OperationCapabilityError,
    OperationEnvelope,
    OperationGraphMismatchError,
    OperationInputError,
    OperationJournalError,
    OperationReplayError,
    OperationUnsupportedError,
    RunStoreOperationJournal,
    SimilarTextInputs,
    SimilarTextResult,
    SimilarTextV2Inputs,
    SimilarTextV2Match,
    SimilarTextV2Result,
    SimilarVectorMatch,
    SimilarVectorsInputs,
    SimilarVectorsResult,
    _stem_sv,
    _tokens_v2,
    execute_operation,
)
from swe.run_store import MemoryRunStore
from swe.runtime_thaw import thaw_json


class RecordingLedger:
    """Small ``BudgetLedger`` protocol implementation with call ordering."""

    def __init__(self, allocated_milli: int = 1_000) -> None:
        self.allocated_milli = allocated_milli
        self.calls: list[tuple[str, int]] = []
        self.spent_milli = 0
        self.reserved_milli = 0
        self._next_id = 1
        self._holds: dict[int, dict[str, Any]] = {}
        self._settled_keys: set[str] = set()

    def reserve(
        self, *, run_id: str, account: str, amount_milli: int, key: str
    ) -> int:
        available = (
            self.allocated_milli - self.spent_milli - self.reserved_milli
        )
        if amount_milli > available:
            raise ValueError("insufficient budget")
        self.calls.append(("reserve", amount_milli))
        reservation_id = self._next_id
        self._next_id += 1
        self._holds[reservation_id] = {
            "amount": amount_milli,
            "spent": 0,
            "status": "open",
        }
        self.reserved_milli += amount_milli
        return reservation_id

    def settle(
        self, *, reservation_id: int, spent_milli: int, key: str
    ) -> None:
        if key in self._settled_keys:
            raise ValueError("duplicate settlement")
        self._settled_keys.add(key)
        self.calls.append(("settle", spent_milli))
        hold = self._holds[reservation_id]
        hold["status"] = "settled"
        hold["spent"] = spent_milli
        self.reserved_milli -= hold["amount"]
        self.spent_milli += spent_milli

    def release(self, *, reservation_id: int, key: str) -> None:
        self.calls.append(("release", 0))
        hold = self._holds[reservation_id]
        hold["status"] = "released"
        self.reserved_milli -= hold["amount"]

    def lookup(self, *, key: str) -> Mapping[str, Any] | None:
        return None

    def balance(self, *, account: str) -> Mapping[str, int]:
        return {
            "allocated": self.allocated_milli,
            "incoming": 0,
            "outgoing": 0,
            "spent": self.spent_milli,
            "reserved": self.reserved_milli,
            "available": (
                self.allocated_milli - self.spent_milli - self.reserved_milli
            ),
        }

    def events(self) -> Sequence[Mapping[str, Any]]:
        return ()


class FixedPolicy:
    def __init__(self, *, reserve_milli: int, settle_milli: int) -> None:
        self.reserve_milli = reserve_milli
        self.settle_milli = settle_milli

    def reserve(self, request: BudgetRequest) -> int:
        return self.reserve_milli

    def settle(self, request: BudgetRequest, outcome: BudgetOutcome) -> int:
        return self.settle_milli


class BlockingJournal(MemoryOperationJournal):
    """Journal that suspends inside one event append until released."""

    def __init__(
        self,
        *,
        block_kind: str,
        entered: asyncio.Event,
        release: asyncio.Event,
    ) -> None:
        super().__init__()
        self._block_kind = block_kind
        self._entered = entered
        self._release = release

    async def append(self, key: str, event: Mapping[str, Any]) -> None:
        if event.get("kind") == self._block_kind:
            self._entered.set()
            await self._release.wait()
        await super().append(key, event)


class FailingSink:
    """Observability sink whose failure must not change execution state."""

    def __init__(self) -> None:
        self.events: list[Any] = []

    def emit(self, event: Any) -> None:
        self.events.append(event)
        raise RuntimeError("gui sink down")


class BrokenReadJournal:
    async def read(self, key: str) -> list[dict[str, Any]]:
        return [1]  # type: ignore[list-item]

    async def append(self, key: str, event: Mapping[str, Any]) -> None:
        raise AssertionError("append must not run")


class FailingAppendJournal:
    async def read(self, key: str) -> list[dict[str, Any]]:
        return []

    async def append(self, key: str, event: Mapping[str, Any]) -> None:
        raise RuntimeError("journal append down")


class RecordingAdapter(InMemoryGraphAdapter):
    """Reference adapter that records query calls and a pre-query hook."""

    def __init__(
        self,
        *,
        capabilities: GraphCapabilities | None = None,
        before_query: Any = None,
        wait_event: asyncio.Event | None = None,
        entered: asyncio.Event | None = None,
    ) -> None:
        super().__init__(capabilities=capabilities)
        self.calls: list[str] = []
        self._before_query = before_query
        self._wait_event = wait_event
        self._entered = entered

    async def query_nodes(
        self, pattern: Any, *, limit: int = 100, cursor: str | None = None
    ) -> Any:
        self.calls.append("adapter")
        if self._before_query is not None:
            await self._before_query()
        if self._entered is not None:
            self._entered.set()
        if self._wait_event is not None:
            await self._wait_event.wait()
        return await super().query_nodes(pattern, limit=limit, cursor=cursor)


def _node(node_id: str, candidate_id: str, *kinds: str) -> NodeRecord:
    return NodeRecord(
        node_id=node_id,
        kinds=kinds or ("Candidate",),
        properties={"candidate_id": candidate_id},
    )


async def _seeded(
    *,
    capabilities: GraphCapabilities | None = None,
    before_query: Any = None,
    wait_event: asyncio.Event | None = None,
    entered: asyncio.Event | None = None,
) -> tuple[GraphBoundary, RecordingAdapter]:
    adapter = RecordingAdapter(
        capabilities=capabilities,
        before_query=before_query,
        wait_event=wait_event,
        entered=entered,
    )
    boundary = GraphBoundary(adapter)
    await boundary.open_graph("research")
    await boundary.mutate(
        GraphMutation.upsert_node(_node("n1", "c1")),
        GraphMutation.upsert_node(_node("n2", "c1")),
        GraphMutation.upsert_node(_node("n3", "c2")),
        GraphMutation.upsert_node(_node("n4", "c3")),
        GraphMutation.upsert_node(_node("other", "c9", "Other")),
    )
    return boundary, adapter


_DEFAULT_BUDGET = OperationBudget(account="a")


def _envelope(
    *,
    candidate_ids: Sequence[str] = ("c1", "c2", "missing"),
    auth_scope: str = "tenant-a",
    budget: OperationBudget | None = _DEFAULT_BUDGET,
    run_id: str = "run-1",
    invocation_id: str = "inv-1",
    limit: int = 100,
    graph_id: str = "research",
) -> OperationEnvelope:
    return OperationEnvelope.map_candidates(
        MapCandidatesInputs(
            graph_id=graph_id,
            candidate_ids=tuple(candidate_ids),
            kinds=("Candidate",),
            limit=limit,
        ),
        auth_scope=auth_scope,
        run_id=run_id,
        invocation_id=invocation_id,
        budget=budget,
    )


def _similar_envelope(
    *,
    query: str = "alpha beta",
    field: str = "claim",
    kinds: Sequence[str] = (),
    limit: int = 10,
    min_score: float = 0.0,
    label_field: str | None = None,
    auth_scope: str = "tenant-a",
    budget: OperationBudget | None = None,
    run_id: str = "run-similar",
    invocation_id: str = "inv-similar",
    graph_id: str = "research",
) -> OperationEnvelope:
    return OperationEnvelope.similar_text(
        SimilarTextInputs(
            graph_id=graph_id,
            query=query,
            field=field,
            kinds=tuple(kinds),
            limit=limit,
            min_score=min_score,
            label_field=label_field,
        ),
        auth_scope=auth_scope,
        run_id=run_id,
        invocation_id=invocation_id,
        budget=budget,
    )


def _similar_v2_envelope(
    *,
    query: str = "alpha beta",
    field: str = "claim",
    kinds: Sequence[str] = (),
    limit: int = 10,
    min_score: float = 0.0,
    label_field: str | None = None,
    stem: str = "none",
    auth_scope: str = "tenant-a",
    budget: OperationBudget | None = None,
    run_id: str = "run-similar-v2",
    invocation_id: str = "inv-similar-v2",
    graph_id: str = "research",
) -> OperationEnvelope:
    return OperationEnvelope.similar_text_v2(
        SimilarTextV2Inputs(
            graph_id=graph_id,
            query=query,
            field=field,
            kinds=tuple(kinds),
            limit=limit,
            min_score=min_score,
            label_field=label_field,
            stem=stem,
        ),
        auth_scope=auth_scope,
        run_id=run_id,
        invocation_id=invocation_id,
        budget=budget,
    )


def _similar_vectors_envelope(
    *,
    query_vector: Sequence[float] = (1.0, 0.0),
    vector_field: str = "embedding",
    kinds: Sequence[str] = (),
    limit: int = 10,
    min_score: float = -1.0,
    label_field: str | None = None,
    auth_scope: str = "tenant-a",
    budget: OperationBudget | None = None,
    run_id: str = "run-vectors",
    invocation_id: str = "inv-vectors",
    graph_id: str = "research",
) -> OperationEnvelope:
    return OperationEnvelope.similar_vectors(
        SimilarVectorsInputs(
            graph_id=graph_id,
            query_vector=tuple(query_vector),
            vector_field=vector_field,
            kinds=tuple(kinds),
            limit=limit,
            min_score=min_score,
            label_field=label_field,
        ),
        auth_scope=auth_scope,
        run_id=run_id,
        invocation_id=invocation_id,
        budget=budget,
    )


def _budget(
    *, allocated: int = 1_000, reserve: int = 10, settle: int = 7
) -> tuple[RuntimeBudget, RecordingLedger]:
    ledger = RecordingLedger(allocated_milli=allocated)
    return (
        RuntimeBudget(ledger, FixedPolicy(reserve_milli=reserve, settle_milli=settle), account="a"),
        ledger,
    )


async def test_success_records_exact_result_events_and_settlement_order() -> None:
    journal = MemoryOperationJournal()
    sink = MemoryOperationEventSink()
    envelope = _envelope()
    marker: dict[str, bool] = {}

    async def before_query() -> None:
        recorded = await journal.read(envelope.idempotency_key)
        kinds = [event["kind"] for event in recorded]
        marker["started_before_effect"] = EVENT_STARTED in kinds
        marker["no_result_yet"] = EVENT_RESULT not in kinds

    boundary, adapter = await _seeded(before_query=before_query)
    budget, ledger = _budget()
    runner = GraphOperationRunner(
        boundary,
        journal=journal,
        authorized_scopes={"tenant-a"},
        budget=budget,
        events=sink,
    )

    result = await runner.run(envelope)

    assert marker == {"started_before_effect": True, "no_result_yet": True}
    assert result.ok is True
    assert result.replayed is False
    assert result.operation == OPERATION_ID
    assert result.graph_id == "research"
    assert result.mapping == {"c1": ("n1", "n2"), "c2": ("n3",)}
    assert result.value.unmatched == ("missing",)
    assert result.value.returned_nodes == 3
    assert result.budget_spent_milli == 7
    assert adapter.calls == ["adapter"]
    assert ledger.calls == [("reserve", 10), ("settle", 7)]
    assert [event.sequence for event in result.events] == list(
        range(len(result.events))
    )
    assert [event.kind for event in result.events] == [
        EVENT_AUTHORIZED,
        EVENT_BUDGET_RESERVED,
        EVENT_STARTED,
        EVENT_ADAPTER_COMPLETED,
        EVENT_RESULT,
        EVENT_BUDGET_SETTLED,
        EVENT_COMPLETED,
    ]
    assert sink.events == list(result.events)
    result_marker = next(
        event for event in result.events if event.kind == EVENT_RESULT
    )
    assert thaw_json(result_marker.metadata["value"]) == result.value.to_json()
    assert result_marker.metadata["input_digest"] == envelope.input_digest


async def test_denied_scope_is_typed_and_never_calls_the_adapter() -> None:
    journal = MemoryOperationJournal()
    sink = MemoryOperationEventSink()
    boundary, adapter = await _seeded()
    budget, ledger = _budget()
    runner = GraphOperationRunner(
        boundary,
        journal=journal,
        authorized_scopes={"tenant-b"},
        budget=budget,
        events=sink,
    )

    with pytest.raises(OperationAuthorizationError) as caught:
        await runner.run(_envelope(auth_scope="tenant-a"))

    assert caught.value.kind == "authorization"
    assert adapter.calls == []
    assert ledger.calls == []
    assert [event.kind for event in sink.events] == [EVENT_AUTHORIZATION_DENIED]
    assert sink.events[0].ok is False


async def test_exhausted_budget_refuses_before_the_adapter() -> None:
    journal = MemoryOperationJournal()
    sink = MemoryOperationEventSink()
    boundary, adapter = await _seeded()
    budget, ledger = _budget(allocated=0, reserve=10)
    runner = GraphOperationRunner(
        boundary,
        journal=journal,
        authorized_scopes={"tenant-a"},
        budget=budget,
        events=sink,
    )

    with pytest.raises(BudgetExceeded):
        await runner.run(_envelope())

    assert adapter.calls == []
    assert ledger.calls == []
    assert [event.kind for event in sink.events] == [
        EVENT_AUTHORIZED,
        "budget_refused",
    ]
    assert sink.events[-1].ok is False


async def test_envelope_budget_ceiling_releases_and_refuses() -> None:
    journal = MemoryOperationJournal()
    boundary, adapter = await _seeded()
    budget, ledger = _budget(reserve=50)
    runner = GraphOperationRunner(
        boundary,
        journal=journal,
        authorized_scopes={"tenant-a"},
        budget=budget,
    )

    with pytest.raises(OperationBudgetRefused):
        await runner.run(_envelope(budget=OperationBudget(account="a", limit_milli=10)))

    assert adapter.calls == []
    assert ledger.calls == [("reserve", 50), ("release", 0)]


async def test_replay_returns_recorded_result_without_duplicate_effect() -> None:
    journal = MemoryOperationJournal()
    sink = MemoryOperationEventSink()
    boundary, adapter = await _seeded()
    budget, ledger = _budget()
    runner = GraphOperationRunner(
        boundary,
        journal=journal,
        authorized_scopes={"tenant-a"},
        budget=budget,
        events=sink,
    )
    envelope = _envelope()

    first = await runner.run(envelope)
    calls_after_first = list(ledger.calls)
    sink_after_first = list(sink.events)

    second = await runner.run(envelope)

    assert second.replayed is True
    assert second.value == first.value
    assert second.events == first.events
    assert second.budget_spent_milli == first.budget_spent_milli == 7
    assert adapter.calls == ["adapter"]
    assert ledger.calls == calls_after_first
    assert sink.events == sink_after_first


async def test_capability_mismatch_is_typed_and_has_no_fallback() -> None:
    journal = MemoryOperationJournal()
    sink = MemoryOperationEventSink()
    boundary, adapter = await _seeded(
        capabilities=replace(GraphCapabilities.full(), query=False)
    )
    runner = GraphOperationRunner(
        boundary,
        journal=journal,
        authorized_scopes={"tenant-a"},
        events=sink,
    )

    with pytest.raises(OperationCapabilityError) as caught:
        await runner.run(_envelope(budget=None))

    assert caught.value.capability == "query"
    assert caught.value.adapter == "memory"
    assert adapter.calls == []
    assert [event.kind for event in sink.events] == [EVENT_CAPABILITY_MISMATCH]


async def test_cancellation_before_effect_is_typed_and_skips_budget() -> None:
    journal = MemoryOperationJournal()
    sink = MemoryOperationEventSink()
    boundary, adapter = await _seeded()
    budget, ledger = _budget()
    runner = GraphOperationRunner(
        boundary,
        journal=journal,
        authorized_scopes={"tenant-a"},
        budget=budget,
        events=sink,
    )
    cancel = asyncio.Event()
    cancel.set()

    with pytest.raises(OperationCancelled) as caught:
        await runner.run(_envelope(), cancel=cancel)

    assert caught.value.kind == "cancelled"
    assert adapter.calls == []
    assert ledger.calls == []
    assert [event.kind for event in sink.events] == [EVENT_CANCELLED]


async def test_cancellation_after_start_marks_budget_pending_and_blocks_replay() -> None:
    journal = MemoryOperationJournal()
    boundary_entered = asyncio.Event()
    block = asyncio.Event()
    boundary, adapter = await _seeded(
        wait_event=block, entered=boundary_entered
    )
    budget, ledger = _budget()
    runner = GraphOperationRunner(
        boundary,
        journal=journal,
        authorized_scopes={"tenant-a"},
        budget=budget,
    )
    envelope = _envelope()

    task = asyncio.create_task(runner.run(envelope))
    await boundary_entered.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert adapter.calls == ["adapter"]
    assert ledger.calls == [("reserve", 10)]
    assert [item.state.value for item in budget.pending()] == ["pending"]
    kinds = [event["kind"] for event in await journal.read(envelope.idempotency_key)]
    assert EVENT_STARTED in kinds
    assert EVENT_CANCELLED in kinds
    assert EVENT_RESULT not in kinds

    with pytest.raises(OperationReplayError, match="refusing to re-run"):
        await runner.run(envelope)
    assert adapter.calls == ["adapter"]


async def test_pagination_maps_every_candidate_and_reports_pages() -> None:
    journal = MemoryOperationJournal()
    adapter = RecordingAdapter()
    boundary = GraphBoundary(adapter)
    await boundary.open_graph("research")
    await boundary.mutate(
        *[
            GraphMutation.upsert_node(_node(f"n{index:02d}", f"c{index:02d}"))
            for index in range(6)
        ]
    )
    runner = GraphOperationRunner(
        boundary,
        journal=journal,
        authorized_scopes={"tenant-a"},
        max_pages=10,
    )

    result = await runner.run(
        _envelope(
            candidate_ids=[f"c{index:02d}" for index in range(6)],
            limit=2,
            budget=None,
        )
    )

    assert result.value.pages == 3
    assert result.value.unmatched == ()
    assert result.value.returned_nodes == 6
    assert result.mapping == {
        f"c{index:02d}": (f"n{index:02d}",) for index in range(6)
    }


async def test_run_store_journal_is_namespaced_and_does_not_poison_runtime_journal() -> None:
    try:
        import swe_native
    except ImportError:  # pragma: no cover - optional native extension
        swe_native = None

    store = MemoryRunStore()
    runtime_event: dict[str, Any] | None = None
    if swe_native is not None:
        key = swe_native.delivery_key("run-1", "inv-runtime", "act")
        runtime_event = {
            "kind": "AttemptStarted",
            "attempt_id": swe_native.attempt_id(key, 1),
            "delivery_key": key,
            "invocation_id": "inv-runtime",
            "action": "act",
            "delivery": "pure",
            "started_at_ms": 1,
        }
        await store.save_journal("run-1", [runtime_event])

    journal = RunStoreOperationJournal(store, "run-1")
    assert journal.journal_run_id == f"run-1:{GRAPH_OPERATION_JOURNAL_NAMESPACE}"
    boundary, adapter = await _seeded()
    budget, _ = _budget()
    runner = GraphOperationRunner(
        boundary,
        journal=journal,
        authorized_scopes={"tenant-a"},
        budget=budget,
    )
    envelope = _envelope()

    first = await runner.run(envelope)
    second = await runner.run(envelope)

    assert second.replayed is True
    assert second.events == first.events
    assert adapter.calls == ["adapter"]
    stored = await store.load_journal(journal.journal_run_id)
    assert stored
    assert all(event["idempotency_key"] == envelope.idempotency_key for event in stored)
    # The runtime's own journal key is untouched and still valid journal v1.
    if runtime_event is not None:
        assert await store.load_journal("run-1") == [runtime_event]
        assert swe_native is not None
        assert swe_native.Journal.load(await store.load_journal("run-1")).events()
    else:
        assert await store.load_journal("run-1") == []


async def test_budget_account_mismatch_and_single_budget_are_refused() -> None:
    journal = MemoryOperationJournal()
    boundary, adapter = await _seeded()
    budget, ledger = _budget()
    runner = GraphOperationRunner(
        boundary,
        journal=journal,
        authorized_scopes={"tenant-a"},
        budget=budget,
    )

    with pytest.raises(OperationAuthorizationError):
        await runner.run(_envelope(budget=OperationBudget(account="b")))
    assert adapter.calls == []
    assert ledger.calls == []

    envelope_only = GraphOperationRunner(
        boundary,
        journal=journal,
        authorized_scopes={"tenant-a"},
    )
    with pytest.raises(OperationBudgetRefused):
        await envelope_only.run(_envelope(run_id="run-2", invocation_id="inv-2"))

    with pytest.raises(OperationBudgetRefused):
        await runner.run(
            _envelope(
                budget=None,
                run_id="run-3",
                invocation_id="inv-3",
            )
        )
    assert adapter.calls == []


async def test_different_inputs_under_same_key_refuse_replay() -> None:
    journal = MemoryOperationJournal()
    boundary, adapter = await _seeded()
    budget, _ = _budget()
    runner = GraphOperationRunner(
        boundary,
        journal=journal,
        authorized_scopes={"tenant-a"},
        budget=budget,
    )

    first = await runner.run(_envelope(candidate_ids=("c1",)))
    assert first.mapping == {"c1": ("n1", "n2")}
    with pytest.raises(OperationReplayError, match="different inputs"):
        await runner.run(_envelope(candidate_ids=("c2",)))
    assert adapter.calls == ["adapter"]


async def test_journal_failures_are_typed() -> None:
    boundary, adapter = await _seeded()
    budget, _ = _budget()

    bad_read = GraphOperationRunner(
        boundary,
        journal=BrokenReadJournal(),
        authorized_scopes={"tenant-a"},
        budget=budget,
    )
    with pytest.raises(OperationJournalError, match="non-mapping"):
        await bad_read.run(_envelope())

    bad_append = GraphOperationRunner(
        boundary,
        journal=FailingAppendJournal(),
        authorized_scopes={"tenant-a"},
        budget=budget,
    )
    with pytest.raises(OperationJournalError, match="append"):
        await bad_append.run(_envelope())
    assert adapter.calls == []


async def test_cancellation_at_journal_await_never_leaves_reserved_hold() -> None:
    # Cancellation while the started marker is being appended: the journal may
    # already hold ``started``, so the hold must stay pending, never invisible.
    entered = asyncio.Event()
    release = asyncio.Event()
    journal = BlockingJournal(
        block_kind=EVENT_STARTED, entered=entered, release=release
    )
    boundary, adapter = await _seeded()
    budget, ledger = _budget()
    runner = GraphOperationRunner(
        boundary,
        journal=journal,
        authorized_scopes={"tenant-a"},
        budget=budget,
    )
    task = asyncio.create_task(runner.run(_envelope()))
    await entered.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert adapter.calls == []
    assert ledger.calls == [("reserve", 10)]
    assert [item.state.value for item in budget.pending()] == ["pending"]
    assert all(
        item.state.value != "reserved" for item in budget.unresolved()
    )

    # Cancellation before the started marker: only the unused hold is released.
    entered = asyncio.Event()
    release = asyncio.Event()
    journal = BlockingJournal(
        block_kind=EVENT_BUDGET_RESERVED, entered=entered, release=release
    )
    boundary, adapter = await _seeded()
    budget, ledger = _budget()
    runner = GraphOperationRunner(
        boundary,
        journal=journal,
        authorized_scopes={"tenant-a"},
        budget=budget,
    )
    task = asyncio.create_task(runner.run(_envelope()))
    await entered.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert adapter.calls == []
    assert ledger.calls == [("reserve", 10), ("release", 0)]
    assert budget.pending() == ()
    assert budget.unresolved() == ()


async def test_pagination_capability_is_preflighted_before_started() -> None:
    boundary, adapter = await _seeded(
        capabilities=replace(GraphCapabilities.full(), pagination=False)
    )
    journal = MemoryOperationJournal()
    runner = GraphOperationRunner(
        boundary,
        journal=journal,
        authorized_scopes={"tenant-a"},
    )

    with pytest.raises(OperationCapabilityError) as caught:
        await runner.run(_envelope(budget=None))

    assert caught.value.capability == "pagination"
    assert adapter.calls == []
    kinds = [
        event["kind"] for event in await journal.read(_envelope().idempotency_key)
    ]
    assert EVENT_STARTED not in kinds


async def test_graph_id_mismatch_is_typed_and_never_queries() -> None:
    boundary, adapter = await _seeded()
    journal = MemoryOperationJournal()
    sink = MemoryOperationEventSink()
    budget, ledger = _budget()
    runner = GraphOperationRunner(
        boundary,
        journal=journal,
        authorized_scopes={"tenant-a"},
        budget=budget,
        events=sink,
    )

    with pytest.raises(OperationGraphMismatchError):
        await runner.run(_envelope(graph_id="other"))

    assert adapter.calls == []
    assert ledger.calls == []
    assert [event.kind for event in sink.events] == [EVENT_GRAPH_MISMATCH]


async def test_sink_failure_is_observability_only() -> None:
    journal = MemoryOperationJournal()
    sink = FailingSink()
    boundary, adapter = await _seeded()
    budget, ledger = _budget()
    runner = GraphOperationRunner(
        boundary,
        journal=journal,
        authorized_scopes={"tenant-a"},
        budget=budget,
        events=sink,
    )
    envelope = _envelope()

    result = await runner.run(envelope)

    assert result.ok is True
    assert adapter.calls == ["adapter"]
    assert ledger.calls == [("reserve", 10), ("settle", 7)]
    assert runner.sink_errors
    assert all(isinstance(error, RuntimeError) for error in runner.sink_errors)
    replay = await runner.run(envelope)
    assert replay.replayed is True
    assert replay.value == result.value


async def test_one_shot_helper_and_envelope_json_are_observable() -> None:
    journal = MemoryOperationJournal()
    boundary, _ = await _seeded()
    budget, _ = _budget()
    envelope = _envelope()

    document = envelope.to_json()
    assert document["operation"] == OPERATION_ID
    assert document["inputs"]["candidate_ids"] == ["c1", "c2", "missing"]
    assert document["budget"] == {"account": "a", "limit_milli": None}
    assert document["idempotency_key"] == envelope.idempotency_key

    result = await execute_operation(
        envelope,
        boundary,
        journal=journal,
        authorized_scopes={"tenant-a"},
        budget=budget,
    )
    assert result.mapping == {"c1": ("n1", "n2"), "c2": ("n3",)}


def test_input_and_operation_versions_fail_closed() -> None:
    with pytest.raises(OperationUnsupportedError, match="only graph.map_candidates.v1"):
        OperationEnvelope(
            inputs={"graph_id": "g", "candidate_ids": []},
            auth_scope="tenant-a",
            run_id="r",
            invocation_id="i",
            name="graph.other",
        )
    for bad_version in (True, 1.0, 2, "1"):
        with pytest.raises(OperationUnsupportedError, match="only"):
            OperationEnvelope(
                inputs={"graph_id": "g", "candidate_ids": []},
                auth_scope="tenant-a",
                run_id="r",
                invocation_id="i",
                version=bad_version,  # type: ignore[arg-type]
            )
    with pytest.raises(Exception, match="unknown fields"):
        MapCandidatesInputs.from_json(
            {"graph_id": "g", "candidate_ids": [], "surprise": True}
        )


def test_module_does_not_import_a_graph_backend() -> None:
    source = Path(__file__).parents[1] / "swe" / "graph_operation.py"
    tree = ast.parse(source.read_text(encoding="utf-8"))
    roots = {
        alias.name.split(".")[0]
        for node in ast.walk(tree)
        if isinstance(node, ast.Import)
        for alias in node.names
    }
    roots.update(
        node.module.split(".")[0]
        for node in ast.walk(tree)
        if isinstance(node, ast.ImportFrom) and node.module
    )
    assert not roots.intersection({"overgraph", "traverse"})


async def test_similar_text_ranks_the_nearer_claim_first() -> None:
    adapter = RecordingAdapter()
    boundary = GraphBoundary(adapter)
    await boundary.open_graph("research")
    await boundary.mutate(
        GraphMutation.upsert_node(
            NodeRecord(
                node_id="exp-near-node",
                kinds=("Experiment",),
                properties={
                    "claim": "cats sit on the warm mat",
                    "experiment_id": "exp-near",
                },
            )
        ),
        GraphMutation.upsert_node(
            NodeRecord(
                node_id="exp-far-node",
                kinds=("Experiment",),
                properties={
                    "claim": "quarks drift past a glacier",
                    "experiment_id": "exp-far",
                },
            )
        ),
        GraphMutation.upsert_node(
            NodeRecord(
                node_id="exp-missing-node",
                kinds=("Experiment",),
                properties={"experiment_id": "exp-missing"},
            )
        ),
    )
    runner = GraphOperationRunner(
        boundary,
        journal=MemoryOperationJournal(),
        authorized_scopes={"tenant-a"},
    )

    result = await runner.run(
        _similar_envelope(
            query="cats sit on the warm mat",
            field="claim",
            label_field="experiment_id",
            limit=2,
        )
    )

    assert result.operation == SIMILAR_OPERATION_ID
    value = result.value
    assert isinstance(value, SimilarTextResult)
    assert value.matches[0].node_id == "exp-near-node"
    assert value.matches[0].score == 1.0
    assert value.matches[0].label == "exp-near"
    assert value.matches[1].node_id == "exp-far-node"
    assert value.matches[1].score == 0.0
    assert value.matches[1].label == "exp-far"
    assert value.skipped == 1
    assert value.considered == 3
    assert value.returned == 2
    assert value.pages == 2


async def test_similar_text_is_deterministic_and_replays_without_querying() -> None:
    adapter = RecordingAdapter()
    boundary = GraphBoundary(adapter)
    await boundary.open_graph("research")
    await boundary.mutate(
        GraphMutation.upsert_node(
            NodeRecord(
                node_id="n-a",
                kinds=("Claim",),
                properties={"claim": "alpha beta"},
            )
        ),
        GraphMutation.upsert_node(
            NodeRecord(
                node_id="n-b",
                kinds=("Claim",),
                properties={"claim": "beta gamma"},
            )
        ),
    )
    journal = MemoryOperationJournal()
    runner = GraphOperationRunner(
        boundary, journal=journal, authorized_scopes={"tenant-a"}
    )
    envelope = _similar_envelope(query="alpha beta")

    first = await runner.run(envelope)
    calls_after_first = list(adapter.calls)
    second = await runner.run(envelope)

    assert second.replayed is True
    assert second.value == first.value
    assert second.events == first.events
    assert adapter.calls == calls_after_first
    assert adapter.calls == ["adapter"]


async def test_similar_text_skips_missing_and_non_string_fields() -> None:
    boundary = GraphBoundary(RecordingAdapter())
    await boundary.open_graph("research")
    await boundary.mutate(
        GraphMutation.upsert_node(
            NodeRecord(
                node_id="has-claim",
                kinds=("Claim",),
                properties={"claim": "alpha beta"},
            )
        ),
        GraphMutation.upsert_node(
            NodeRecord(
                node_id="no-claim",
                kinds=("Claim",),
                properties={"experiment_id": "exp-none"},
            )
        ),
        GraphMutation.upsert_node(
            NodeRecord(
                node_id="int-claim",
                kinds=("Claim",),
                properties={"claim": 7},
            )
        ),
    )
    runner = GraphOperationRunner(
        boundary,
        journal=MemoryOperationJournal(),
        authorized_scopes={"tenant-a"},
    )

    result = await runner.run(_similar_envelope(query="alpha beta"))

    value = result.value
    assert isinstance(value, SimilarTextResult)
    assert [match.node_id for match in value.matches] == ["has-claim"]
    assert value.considered == 3
    assert value.skipped == 2
    assert value.returned == 1


async def test_similar_text_orders_by_score_then_id_and_applies_min_score_and_limit() -> None:
    boundary = GraphBoundary(RecordingAdapter())
    await boundary.open_graph("research")
    await boundary.mutate(
        GraphMutation.upsert_node(
            NodeRecord(
                node_id="n-a",
                kinds=("Claim",),
                properties={"claim": "alpha beta"},
            )
        ),
        GraphMutation.upsert_node(
            NodeRecord(
                node_id="n-b",
                kinds=("Claim",),
                properties={"claim": "alpha beta"},
            )
        ),
        GraphMutation.upsert_node(
            NodeRecord(
                node_id="n-c",
                kinds=("Claim",),
                properties={"claim": "gamma"},
            )
        ),
        GraphMutation.upsert_node(
            NodeRecord(
                node_id="n-z",
                kinds=("Claim",),
                properties={"claim": "delta"},
            )
        ),
    )
    journal = MemoryOperationJournal()
    runner = GraphOperationRunner(
        boundary, journal=journal, authorized_scopes={"tenant-a"}
    )

    ranked = await runner.run(
        _similar_envelope(
            query="alpha beta gamma",
            min_score=0.3,
            invocation_id="inv-ranked",
        )
    )
    truncated = await runner.run(
        _similar_envelope(
            query="alpha beta gamma",
            min_score=0.0,
            limit=2,
            invocation_id="inv-truncated",
        )
    )

    ranked_value = ranked.value
    assert isinstance(ranked_value, SimilarTextResult)
    # n-z scores 0.0 and is dropped by min_score.  n-a and n-b tie at 2/3 and
    # sort by node id before n-c at 1/3.
    assert [match.node_id for match in ranked_value.matches] == [
        "n-a",
        "n-b",
        "n-c",
    ]
    assert ranked_value.matches[0].score == pytest.approx(2 / 3)
    assert ranked_value.matches[2].score == pytest.approx(1 / 3)
    assert ranked_value.returned == 3

    truncated_value = truncated.value
    assert isinstance(truncated_value, SimilarTextResult)
    assert [match.node_id for match in truncated_value.matches] == ["n-a", "n-b"]
    assert truncated_value.returned == 2
    assert truncated_value.considered == 4


@pytest.mark.parametrize("capability", ["query", "pagination"])
async def test_similar_text_capability_refusal_is_typed_before_started(
    capability: str,
) -> None:
    boundary, adapter = await _seeded(
        capabilities=replace(GraphCapabilities.full(), **{capability: False})
    )
    journal = MemoryOperationJournal()
    runner = GraphOperationRunner(
        boundary, journal=journal, authorized_scopes={"tenant-a"}
    )
    envelope = _similar_envelope()

    with pytest.raises(OperationCapabilityError) as caught:
        await runner.run(envelope)

    assert caught.value.capability == capability
    assert adapter.calls == []
    kinds = [event["kind"] for event in await journal.read(envelope.idempotency_key)]
    assert EVENT_STARTED not in kinds


async def test_similar_text_bad_inputs_fail_closed_before_the_adapter() -> None:
    _, adapter = await _seeded()

    with pytest.raises(OperationInputError, match="non-empty"):
        SimilarTextInputs(graph_id="research", query="")
    with pytest.raises(OperationInputError, match="at least one token"):
        SimilarTextInputs(graph_id="research", query="!!!")
    with pytest.raises(OperationInputError, match="unknown fields"):
        SimilarTextInputs.from_json(
            {"graph_id": "research", "query": "alpha", "surprise": True}
        )
    with pytest.raises(OperationInputError, match="missing fields"):
        SimilarTextInputs.from_json({"graph_id": "research"})
    for bad_score in (-0.1, 1.1, True):
        with pytest.raises(OperationInputError, match="0..1"):
            SimilarTextInputs(
                graph_id="research", query="alpha", min_score=bad_score
            )
    for bad_limit in (0, MAX_LIMIT + 1):
        with pytest.raises(OperationInputError, match="limit"):
            SimilarTextInputs(
                graph_id="research", query="alpha", limit=bad_limit
            )
    with pytest.raises(OperationUnsupportedError):
        OperationEnvelope(
            inputs={"graph_id": "research", "query": "alpha"},
            auth_scope="tenant-a",
            run_id="run-bad",
            invocation_id="inv-bad",
            name=SIMILAR_OPERATION_NAME,
            version=2,
        )

    assert adapter.calls == []


def test_similar_text_v2_tokenizes_unicode_words_without_ascii_fragments() -> None:
    tokens = _tokens_v2("fågeln sitter på den varma mattan")

    assert {"fågeln", "på", "varma"} <= tokens
    assert tokens == {
        "fågeln",
        "sitter",
        "på",
        "den",
        "varma",
        "mattan",
    }
    assert "geln" not in tokens
    assert "p" not in tokens


@pytest.mark.parametrize(
    ("token", "stem"),
    [
        ("fågeln", "fågel"),
        ("varma", "varm"),
        ("mattan", "matta"),
        ("fågarna", "fåg"),
        ("kvarkar", "kvarkar"),
        ("glaciär", "glaciär"),
        ("hus", "hus"),
    ],
)
def test_similar_text_v2_swedish_stem_table(token: str, stem: str) -> None:
    assert _stem_sv(token) == stem


def test_similar_text_v2_stem_length_boundaries() -> None:
    assert MIN_TOKEN_LENGTH == 4
    assert MIN_STEM_LENGTH == 3
    # "hus" is shorter than the eligibility floor and is never stemmed.
    assert len("hus") < MIN_TOKEN_LENGTH
    assert _stem_sv("hus") == "hus"
    # "glas" is eligible; removing "s" leaves a 3-character stem and is kept.
    assert _stem_sv("glas") == "gla"
    # The full-token suffix "ande" leaves an empty stem; the guard keeps the
    # original token and there is no fallback to a shorter suffix.
    assert _stem_sv("ande") == "ande"


def test_similar_text_v2_json_round_trips_and_exact_field_sets() -> None:
    assert SIMILAR_V2_OPERATION_VERSION == 2
    assert SIMILAR_V2_OPERATION_NAME == SIMILAR_V2_OPERATION_ID

    inputs = SimilarTextV2Inputs(
        graph_id="research",
        query="fågeln",
        stem="sv",
        label_field="experiment_id",
    )
    assert set(inputs.to_json()) == {
        "graph_id",
        "query",
        "field",
        "kinds",
        "limit",
        "min_score",
        "label_field",
        "stem",
    }
    assert SimilarTextV2Inputs.from_json(inputs.to_json()) == inputs

    result = SimilarTextV2Result(
        graph_id="research",
        query="fågeln",
        field="claim",
        stem="sv",
        matches=(SimilarTextV2Match(node_id="n1", score=1.0, label="x"),),
        considered=1,
        skipped=0,
        returned=1,
        pages=1,
        min_score=0.0,
        label_field="experiment_id",
    )
    assert set(result.to_json()) == {
        "graph_id",
        "query",
        "field",
        "stem",
        "matches",
        "considered",
        "skipped",
        "returned",
        "pages",
        "min_score",
        "label_field",
    }
    assert SimilarTextV2Result.from_json(result.to_json()) == result


async def test_similar_text_v2_swedish_paraphrase_ranks_the_near_claim_first() -> None:
    adapter = RecordingAdapter()
    boundary = GraphBoundary(adapter)
    await boundary.open_graph("research")
    await boundary.mutate(
        GraphMutation.upsert_node(
            NodeRecord(
                node_id="sv-near-node",
                kinds=("Experiment",),
                properties={
                    "claim": "fågeln sitter på den varma mattan",
                    "experiment_id": "sv-near",
                },
            )
        ),
        GraphMutation.upsert_node(
            NodeRecord(
                node_id="sv-far-node",
                kinds=("Experiment",),
                properties={
                    "claim": "kvarkar driver förbi en glaciär",
                    "experiment_id": "sv-far",
                },
            )
        ),
    )
    runner = GraphOperationRunner(
        boundary,
        journal=MemoryOperationJournal(),
        authorized_scopes={"tenant-a"},
    )

    result = await runner.run(
        _similar_v2_envelope(
            query="en fågel vilar på en varm matta",
            field="claim",
            label_field="experiment_id",
            stem="sv",
            limit=2,
        )
    )

    assert result.operation == SIMILAR_V2_OPERATION_ID
    value = result.value
    assert isinstance(value, SimilarTextV2Result)
    assert value.stem == "sv"
    assert all(
        isinstance(match, SimilarTextV2Match) for match in value.matches
    )
    assert [match.node_id for match in value.matches] == [
        "sv-near-node",
        "sv-far-node",
    ]
    assert value.matches[0].label == "sv-near"
    assert value.matches[0].score == pytest.approx(3 / 9)
    assert value.matches[1].score == pytest.approx(1 / 10)
    assert value.matches[0].score > value.matches[1].score
    assert value.returned == 2


async def test_similar_text_v2_english_stem_none_matches_v1_token_set_answer() -> None:
    adapter = RecordingAdapter()
    boundary = GraphBoundary(adapter)
    await boundary.open_graph("research")
    await boundary.mutate(
        GraphMutation.upsert_node(
            NodeRecord(
                node_id="en-near-node",
                kinds=("Experiment",),
                properties={"claim": "cats sit on the warm mat"},
            )
        ),
        GraphMutation.upsert_node(
            NodeRecord(
                node_id="en-far-node",
                kinds=("Experiment",),
                properties={"claim": "quarks drift past a glacier"},
            )
        ),
    )
    runner = GraphOperationRunner(
        boundary,
        journal=MemoryOperationJournal(),
        authorized_scopes={"tenant-a"},
    )

    v1 = await runner.run(
        _similar_envelope(
            query="cats sit on the warm mat",
            invocation_id="inv-english-v1",
        )
    )
    v2 = await runner.run(
        _similar_v2_envelope(
            query="cats sit on the warm mat",
            stem="none",
            invocation_id="inv-english-v2",
        )
    )

    v1_value = v1.value
    v2_value = v2.value
    assert isinstance(v1_value, SimilarTextResult)
    assert isinstance(v2_value, SimilarTextV2Result)
    assert v2_value.stem == "none"
    assert [match.node_id for match in v2_value.matches] == [
        match.node_id for match in v1_value.matches
    ]
    assert [match.score for match in v2_value.matches] == [
        match.score for match in v1_value.matches
    ]
    assert v2_value.matches[0].node_id == "en-near-node"
    assert v2_value.matches[0].score == 1.0

    synonym = await runner.run(
        _similar_v2_envelope(
            query="kittens repose atop a heated rug",
            stem="none",
            invocation_id="inv-english-synonym",
        )
    )
    synonym_value = synonym.value
    assert isinstance(synonym_value, SimilarTextV2Result)
    near = next(
        match
        for match in synonym_value.matches
        if match.node_id == "en-near-node"
    )
    # Token-set answer, not a semantic one: no token overlaps.
    assert near.score == 0.0


async def test_similar_text_v2_is_deterministic_and_replays_without_querying() -> None:
    adapter = RecordingAdapter()
    boundary = GraphBoundary(adapter)
    await boundary.open_graph("research")
    await boundary.mutate(
        GraphMutation.upsert_node(
            NodeRecord(
                node_id="n-a",
                kinds=("Claim",),
                properties={"claim": "fågeln sitter på den varma mattan"},
            )
        ),
        GraphMutation.upsert_node(
            NodeRecord(
                node_id="n-b",
                kinds=("Claim",),
                properties={"claim": "kvarkar driver förbi en glaciär"},
            )
        ),
    )
    journal = MemoryOperationJournal()
    runner = GraphOperationRunner(
        boundary, journal=journal, authorized_scopes={"tenant-a"}
    )
    envelope = _similar_v2_envelope(
        query="en fågel vilar på en varm matta", stem="sv"
    )

    first = await runner.run(envelope)
    calls_after_first = list(adapter.calls)
    second = await runner.run(envelope)

    assert second.replayed is True
    assert second.value == first.value
    assert second.events == first.events
    assert adapter.calls == calls_after_first
    assert adapter.calls == ["adapter"]


@pytest.mark.parametrize("capability", ["query", "pagination"])
async def test_similar_text_v2_capability_refusal_is_typed_before_started(
    capability: str,
) -> None:
    boundary, adapter = await _seeded(
        capabilities=replace(GraphCapabilities.full(), **{capability: False})
    )
    journal = MemoryOperationJournal()
    runner = GraphOperationRunner(
        boundary, journal=journal, authorized_scopes={"tenant-a"}
    )
    envelope = _similar_v2_envelope()

    with pytest.raises(OperationCapabilityError) as caught:
        await runner.run(envelope)

    assert caught.value.capability == capability
    assert adapter.calls == []
    kinds = [
        event["kind"]
        for event in await journal.read(envelope.idempotency_key)
    ]
    assert EVENT_STARTED not in kinds


async def test_similar_text_v2_bad_inputs_fail_closed_before_the_adapter() -> None:
    _, adapter = await _seeded()

    with pytest.raises(OperationInputError, match="non-empty"):
        SimilarTextV2Inputs(graph_id="research", query="")
    with pytest.raises(OperationInputError, match="at least one token"):
        SimilarTextV2Inputs(graph_id="research", query="!!!")
    with pytest.raises(OperationInputError, match="unknown fields"):
        SimilarTextV2Inputs.from_json(
            {"graph_id": "research", "query": "alpha", "surprise": True}
        )
    with pytest.raises(OperationInputError, match="missing fields"):
        SimilarTextV2Inputs.from_json({"graph_id": "research"})
    for bad_stem in ("en", "SV", "", None, True):
        with pytest.raises(OperationInputError, match="stem"):
            SimilarTextV2Inputs(
                graph_id="research", query="alpha", stem=bad_stem
            )
    for bad_score in (-0.1, 1.1, True):
        with pytest.raises(OperationInputError, match="0..1"):
            SimilarTextV2Inputs(
                graph_id="research", query="alpha", min_score=bad_score
            )
    for bad_limit in (0, MAX_LIMIT + 1):
        with pytest.raises(OperationInputError, match="limit"):
            SimilarTextV2Inputs(
                graph_id="research", query="alpha", limit=bad_limit
            )
    with pytest.raises(OperationUnsupportedError):
        OperationEnvelope(
            inputs={"graph_id": "research", "query": "alpha"},
            auth_scope="tenant-a",
            run_id="run-bad",
            invocation_id="inv-bad",
            name=SIMILAR_V2_OPERATION_NAME,
            version=3,
        )

    assert adapter.calls == []


def _vector_node(
    node_id: str, vector: Sequence[float], *kinds: str, label: str | None = None
) -> NodeRecord:
    properties: dict[str, Any] = {"embedding": list(vector)}
    if label is not None:
        properties["experiment_id"] = label
    return NodeRecord(
        node_id=node_id,
        kinds=kinds or ("Vector",),
        properties=properties,
    )


async def test_similar_vectors_cosine_positive_negative_orthogonal_and_zero_skip() -> None:
    adapter = RecordingAdapter()
    boundary = GraphBoundary(adapter)
    await boundary.open_graph("research")
    await boundary.mutate(
        GraphMutation.upsert_node(_vector_node("pos", (1.0, 0.0), label="e-pos")),
        GraphMutation.upsert_node(_vector_node("neg", (-1.0, 0.0))),
        GraphMutation.upsert_node(_vector_node("orth", (0.0, 2.0))),
        GraphMutation.upsert_node(_vector_node("zero", (0.0, 0.0))),
        GraphMutation.upsert_node(_vector_node("wrong-dim", (1.0, 0.0, 0.0))),
        GraphMutation.upsert_node(
            _vector_node("nan", (float("nan"), 0.0))
        ),
        GraphMutation.upsert_node(
            _vector_node("inf", (float("inf"), 0.0))
        ),
    )
    runner = GraphOperationRunner(
        boundary,
        journal=MemoryOperationJournal(),
        authorized_scopes={"tenant-a"},
    )

    result = await runner.run(
        _similar_vectors_envelope(
            query_vector=(1.0, 0.0), label_field="experiment_id"
        )
    )

    assert result.operation == SIMILAR_VECTORS_OPERATION_ID
    value = result.value
    assert isinstance(value, SimilarVectorsResult)
    assert isinstance(value.matches[0], SimilarVectorMatch)
    assert value.dimension == 2
    assert [match.node_id for match in value.matches] == ["pos", "orth", "neg"]
    assert value.matches[0].score == pytest.approx(1.0)
    assert value.matches[1].score == pytest.approx(0.0)
    assert value.matches[2].score == pytest.approx(-1.0)
    assert value.matches[0].label == "e-pos"
    assert value.matches[1].label is None
    assert value.considered == 7
    assert value.skipped == 4
    assert value.returned == 3
    assert value.pages == 1
    assert value.min_score == -1.0


async def test_similar_vectors_orders_by_score_then_id_and_applies_min_score_and_limit() -> None:
    boundary = GraphBoundary(RecordingAdapter())
    await boundary.open_graph("research")
    await boundary.mutate(
        GraphMutation.upsert_node(_vector_node("b", (1.0, 0.0))),
        GraphMutation.upsert_node(_vector_node("a", (1.0, 0.0))),
        GraphMutation.upsert_node(_vector_node("c", (0.6, 0.8))),
        GraphMutation.upsert_node(_vector_node("d", (-1.0, 0.0))),
    )
    runner = GraphOperationRunner(
        boundary,
        journal=MemoryOperationJournal(),
        authorized_scopes={"tenant-a"},
    )

    ranked = await runner.run(
        _similar_vectors_envelope(
            query_vector=(1.0, 0.0),
            min_score=0.0,
            invocation_id="inv-vectors-ranked",
        )
    )
    truncated = await runner.run(
        _similar_vectors_envelope(
            query_vector=(1.0, 0.0),
            min_score=0.0,
            limit=2,
            invocation_id="inv-vectors-truncated",
        )
    )

    ranked_value = ranked.value
    assert isinstance(ranked_value, SimilarVectorsResult)
    # a and b tie at 1.0 and sort by node id before c at 0.6. d at -1.0 is
    # dropped by min_score.
    assert [match.node_id for match in ranked_value.matches] == ["a", "b", "c"]
    assert ranked_value.matches[0].score == pytest.approx(1.0)
    assert ranked_value.matches[2].score == pytest.approx(0.6)
    assert ranked_value.returned == 3
    assert ranked_value.skipped == 0

    truncated_value = truncated.value
    assert isinstance(truncated_value, SimilarVectorsResult)
    assert [match.node_id for match in truncated_value.matches] == ["a", "b"]
    assert truncated_value.returned == 2
    assert truncated_value.considered == 4


async def test_similar_vectors_is_deterministic_and_replays_without_querying() -> None:
    adapter = RecordingAdapter()
    boundary = GraphBoundary(adapter)
    await boundary.open_graph("research")
    await boundary.mutate(
        GraphMutation.upsert_node(_vector_node("n-a", (1.0, 0.0))),
        GraphMutation.upsert_node(_vector_node("n-b", (0.0, 1.0))),
    )
    journal = MemoryOperationJournal()
    runner = GraphOperationRunner(
        boundary, journal=journal, authorized_scopes={"tenant-a"}
    )
    envelope = _similar_vectors_envelope(query_vector=(1.0, 0.0))

    first = await runner.run(envelope)
    calls_after_first = list(adapter.calls)
    second = await runner.run(envelope)

    assert second.replayed is True
    assert second.value == first.value
    assert second.events == first.events
    assert adapter.calls == calls_after_first
    assert adapter.calls == ["adapter"]


@pytest.mark.parametrize("capability", ["query", "pagination"])
async def test_similar_vectors_capability_refusal_is_typed_before_started(
    capability: str,
) -> None:
    boundary, adapter = await _seeded(
        capabilities=replace(GraphCapabilities.full(), **{capability: False})
    )
    journal = MemoryOperationJournal()
    runner = GraphOperationRunner(
        boundary, journal=journal, authorized_scopes={"tenant-a"}
    )
    envelope = _similar_vectors_envelope()

    with pytest.raises(OperationCapabilityError) as caught:
        await runner.run(envelope)

    assert caught.value.capability == capability
    assert adapter.calls == []
    kinds = [event["kind"] for event in await journal.read(envelope.idempotency_key)]
    assert EVENT_STARTED not in kinds


async def test_similar_vectors_bad_inputs_fail_closed_before_the_adapter() -> None:
    _, adapter = await _seeded()

    with pytest.raises(OperationInputError, match="must not be empty"):
        SimilarVectorsInputs(graph_id="research", query_vector=())
    with pytest.raises(OperationInputError, match="list or tuple"):
        SimilarVectorsInputs(graph_id="research", query_vector="abc")  # type: ignore[arg-type]
    with pytest.raises(OperationInputError, match="only numbers"):
        SimilarVectorsInputs(graph_id="research", query_vector=(True, 0.0))  # type: ignore[arg-type]
    for bad_value in (float("nan"), float("inf"), float("-inf")):
        with pytest.raises(OperationInputError, match="finite"):
            SimilarVectorsInputs(
                graph_id="research", query_vector=(bad_value, 0.0)
            )
    with pytest.raises(OperationInputError, match="non-empty"):
        SimilarVectorsInputs(
            graph_id="research", query_vector=(1.0,), vector_field=""
        )
    with pytest.raises(OperationInputError, match="unknown fields"):
        SimilarVectorsInputs.from_json(
            {
                "graph_id": "research",
                "query_vector": [1.0],
                "surprise": True,
            }
        )
    with pytest.raises(OperationInputError, match="missing fields"):
        SimilarVectorsInputs.from_json({"graph_id": "research"})
    for bad_score in (-1.1, 1.1, True, float("nan"), float("inf")):
        with pytest.raises(OperationInputError):
            SimilarVectorsInputs(
                graph_id="research",
                query_vector=(1.0,),
                min_score=bad_score,  # type: ignore[arg-type]
            )
    for bad_limit in (0, MAX_LIMIT + 1):
        with pytest.raises(OperationInputError, match="limit"):
            SimilarVectorsInputs(
                graph_id="research", query_vector=(1.0,), limit=bad_limit
            )
    with pytest.raises(OperationUnsupportedError):
        OperationEnvelope(
            inputs={"graph_id": "research", "query_vector": [1.0]},
            auth_scope="tenant-a",
            run_id="run-bad",
            invocation_id="inv-bad",
            name=SIMILAR_VECTORS_OPERATION_NAME,
            version=2,
        )

    assert adapter.calls == []


def test_similar_vectors_json_round_trips_and_exact_field_sets() -> None:
    assert SIMILAR_VECTORS_OPERATION_NAME == "graph.similar_vectors"
    assert SIMILAR_VECTORS_OPERATION_VERSION == 1
    assert SIMILAR_VECTORS_OPERATION_ID == "graph.similar_vectors.v1"

    inputs = SimilarVectorsInputs(
        graph_id="research",
        query_vector=(0.5, -0.25, 1.0),
        vector_field="embedding",
        label_field="experiment_id",
    )
    assert set(inputs.to_json()) == {
        "graph_id",
        "query_vector",
        "vector_field",
        "kinds",
        "limit",
        "min_score",
        "label_field",
    }
    assert SimilarVectorsInputs.from_json(inputs.to_json()) == inputs

    result = SimilarVectorsResult(
        graph_id="research",
        vector_field="embedding",
        dimension=3,
        matches=(
            SimilarVectorMatch(node_id="n1", score=-0.5, label="x"),
        ),
        considered=2,
        skipped=1,
        returned=1,
        pages=1,
        min_score=-1.0,
        label_field="experiment_id",
    )
    assert set(result.to_json()) == {
        "graph_id",
        "vector_field",
        "dimension",
        "matches",
        "considered",
        "skipped",
        "returned",
        "pages",
        "min_score",
        "label_field",
    }
    assert SimilarVectorsResult.from_json(result.to_json()) == result


def test_module_does_not_import_a_model_backend() -> None:
    source = Path(__file__).parents[1] / "swe" / "graph_operation.py"
    tree = ast.parse(source.read_text(encoding="utf-8"))
    roots = {
        alias.name.split(".")[0]
        for node in ast.walk(tree)
        if isinstance(node, ast.Import)
        for alias in node.names
    }
    roots.update(
        node.module.split(".")[0]
        for node in ast.walk(tree)
        if isinstance(node, ast.ImportFrom) and node.module
    )
    assert not roots.intersection(
        {"torch", "transformers", "sentence_transformers", "numpy"}
    )


async def test_v1_and_v2_regression_after_registering_vectors() -> None:
    boundary = GraphBoundary(RecordingAdapter())
    await boundary.open_graph("research")
    await boundary.mutate(
        GraphMutation.upsert_node(
            NodeRecord(
                node_id="n-a",
                kinds=("Claim",),
                properties={"claim": "alpha beta"},
            )
        ),
        GraphMutation.upsert_node(
            NodeRecord(
                node_id="n-b",
                kinds=("Claim",),
                properties={"claim": "beta gamma"},
            )
        ),
    )
    runner = GraphOperationRunner(
        boundary,
        journal=MemoryOperationJournal(),
        authorized_scopes={"tenant-a"},
    )

    v1 = await runner.run(
        _similar_envelope(query="alpha beta", invocation_id="inv-reg-v1")
    )
    v2 = await runner.run(
        _similar_v2_envelope(query="alpha beta", invocation_id="inv-reg-v2")
    )

    v1_value = v1.value
    v2_value = v2.value
    assert v1.operation == SIMILAR_OPERATION_ID
    assert v2.operation == SIMILAR_V2_OPERATION_ID
    assert isinstance(v1_value, SimilarTextResult)
    assert isinstance(v2_value, SimilarTextV2Result)
    assert [match.node_id for match in v1_value.matches] == ["n-a", "n-b"]
    assert [match.node_id for match in v2_value.matches] == ["n-a", "n-b"]
    assert v1_value.matches[0].score == pytest.approx(1.0)
    assert v2_value.matches[0].score == pytest.approx(1.0)
    assert v1_value.matches[1].score == pytest.approx(1 / 3)
    assert v2_value.matches[1].score == pytest.approx(1 / 3)
