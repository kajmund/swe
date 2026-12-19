"""``graph.read_edges.v1``: paginated incident-edge read.

These tests use the public ``GraphBoundary`` contract and the in-memory
reference adapter, plus fake adapters for fail-closed page/cursor cases.
They cover JSON exact field sets, out/in filtering, page order, completeness,
cursor wrapping, mutation between pages, the authorization/journal/replay
envelope (auth before journal-type gate before capability before
state-session), the
``coherent_edge_snapshot`` capability gate (Traverse 0.9.2 fail-closed),
receipt-only sinks, RAM-only caller ``OperationResult.value``/``events``, and
the ephemeral-journal gate that keeps edge payloads out of durable
``RunStore`` persistence.
"""

from __future__ import annotations

import ast
import base64
import json
import sqlite3
import uuid
from collections.abc import Sequence
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest

from swe.budget import BudgetError, BudgetOutcome, BudgetRequest, RuntimeBudget
from swe.graph_boundary import (
    MAX_LIMIT,
    EdgeRecord,
    GraphBoundary,
    GraphBoundaryError,
    GraphCapabilities,
    GraphMutation,
    InMemoryGraphAdapter,
    NodeRecord,
)
from swe.graph_operation import (
    EVENT_ADAPTER_COMPLETED,
    EVENT_AUTHORIZATION_DENIED,
    EVENT_AUTHORIZED,
    EVENT_BUDGET_FREE,
    EVENT_BUDGET_REFUSED,
    EVENT_BUDGET_RESERVED,
    EVENT_BUDGET_SETTLED,
    EVENT_CAPABILITY_MISMATCH,
    EVENT_COMPLETED,
    EVENT_GRAPH_MISMATCH,
    EVENT_RESULT,
    EVENT_STARTED,
    READ_EDGES_OPERATION_ID,
    READ_EDGES_OPERATION_NAME,
    READ_EDGES_OPERATION_VERSION,
    SUPPORTED_OPERATION_IDS,
    GraphOperationRunner,
    GraphReadEdgesInputs,
    GraphReadEdgesResult,
    MemoryOperationEventSink,
    MemoryOperationJournal,
    OperationAdapterError,
    OperationAuthorizationError,
    OperationBudget,
    OperationBudgetRefused,
    OperationCapabilityError,
    OperationCursorError,
    OperationEnvelope,
    OperationEvent,
    OperationGraphMismatchError,
    OperationInputError,
    OperationJournalError,
    OperationReplayError,
    RunStoreOperationJournal,
)
from swe.traverse_host import (
    TraverseGraphAdapter,
    TraverseServer,
    find_traverse_server,
)
from swe.run_store import MemoryRunStore
from tests.test_swe_graph_operation import FixedPolicy, RecordingLedger, _budget

_SENTINEL_PROPERTY = "SENTINEL_EDGE_PROPERTY_fjournal_9f3c"

SERVER_BINARY = find_traverse_server()
requires_server = pytest.mark.skipif(
    SERVER_BINARY is None,
    reason="traverse-server 0.9.2 vendor binary is not installed",
)


class CountingAdapter(InMemoryGraphAdapter):
    def __init__(self, *, capabilities: GraphCapabilities | None = None) -> None:
        super().__init__(capabilities=capabilities)
        self.calls: list[str] = []
        self.edge_cursors: list[str | None] = []

    async def query_nodes(self, pattern: Any, **kwargs: Any) -> Any:
        self.calls.append("query_nodes")
        return await super().query_nodes(pattern, **kwargs)

    async def query_edges(self, pattern: Any, **kwargs: Any) -> Any:
        self.calls.append("query_edges")
        self.edge_cursors.append(kwargs.get("cursor"))
        return await super().query_edges(pattern, **kwargs)

    async def mutate(self, *args: Any, **kwargs: Any) -> Any:
        self.calls.append("mutate")
        return await super().mutate(*args, **kwargs)


def _edge(edge_id: str, source: str, target: str, kind: str = "cites") -> EdgeRecord:
    return EdgeRecord(
        edge_id=edge_id,
        source_id=source,
        target_id=target,
        kind=kind,
        properties={"weight": 1},
    )


async def _graph(
    *, capabilities: GraphCapabilities | None = None
) -> tuple[GraphBoundary, CountingAdapter]:
    adapter = CountingAdapter()
    boundary = GraphBoundary(adapter)
    await boundary.open_graph("research")
    await boundary.mutate(
        *(
            GraphMutation.upsert_node(
                NodeRecord(node_id=node_id, kinds=("Doc",), properties={"title": node_id})
            )
            for node_id in ("a", "b", "c", "d", "e", "x", "lonely")
        ),
        GraphMutation.upsert_edge(_edge("e-ab", "a", "b")),
        GraphMutation.upsert_edge(_edge("e-ac", "a", "c")),
        GraphMutation.upsert_edge(_edge("e-ad", "a", "d")),
        GraphMutation.upsert_edge(_edge("e-ae", "a", "e", "refs")),
        GraphMutation.upsert_edge(_edge("e-aa", "a", "a")),
        GraphMutation.upsert_edge(_edge("e-xa", "x", "a")),
        GraphMutation.upsert_edge(_edge("e-bc", "b", "c")),
    )
    if capabilities is not None:
        adapter._capabilities = capabilities  # type: ignore[attr-defined]
    adapter.calls.clear()
    adapter.edge_cursors.clear()
    return boundary, adapter


def _read_edges(
    node_id: str = "a",
    *,
    direction: str = "out",
    edge_kinds: Sequence[str] = (),
    limit: int = 100,
    cursor: str | None = None,
    auth_scope: str = "tenant-a",
    run_id: str = "run-read-edges",
    invocation_id: str = "inv-read-edges",
    graph_id: str = "research",
    budget: OperationBudget | None = None,
) -> OperationEnvelope:
    return OperationEnvelope.graph_read_edges(
        GraphReadEdgesInputs(
            graph_id=graph_id,
            node_id=node_id,
            direction=direction,
            edge_kinds=tuple(edge_kinds),
            limit=limit,
            cursor=cursor,
        ),
        auth_scope=auth_scope,
        run_id=run_id,
        invocation_id=invocation_id,
        budget=budget,
    )


def _runner(
    boundary: GraphBoundary, **kwargs: Any
) -> tuple[GraphOperationRunner, MemoryOperationJournal]:
    journal = MemoryOperationJournal()
    return (
        GraphOperationRunner(
            boundary, journal=journal, authorized_scopes={"tenant-a"}, **kwargs
        ),
        journal,
    )


def _value(result: Any) -> GraphReadEdgesResult:
    assert isinstance(result.value, GraphReadEdgesResult)
    return result.value


def _rewrite_cursor(cursor: str, **fields: object) -> str:
    padded = cursor + "=" * (-len(cursor) % 4)
    payload = json.loads(
        base64.b64decode(padded.encode("ascii"), altchars=b"-_", validate=True)
    )
    payload.update(fields)
    raw = json.dumps(
        payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True
    ).encode("ascii")
    return base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=")


async def _collect(
    runner: GraphOperationRunner,
    *,
    node_id: str = "a",
    direction: str = "out",
    edge_kinds: Sequence[str] = (),
    limit: int = 2,
) -> tuple[list[str], str, int]:
    ids: list[str] = []
    cursor: str | None = None
    snapshot = ""
    pages = 0
    for index in range(20):
        value = _value(
            await runner.run(
                _read_edges(
                    node_id,
                    direction=direction,
                    edge_kinds=edge_kinds,
                    limit=limit,
                    cursor=cursor,
                    invocation_id=f"page-{index}",
                )
            )
        )
        ids.extend(edge.edge_id for edge in value.edges)
        pages += 1
        if not snapshot:
            snapshot = value.snapshot_version
        else:
            assert value.snapshot_version == snapshot
        if value.complete:
            assert value.next_cursor is None
            return ids, snapshot, pages
        assert value.next_cursor
        cursor = value.next_cursor
    raise AssertionError("pagination did not complete")


def test_graph_read_edges_is_registered_with_a_stable_id() -> None:
    assert READ_EDGES_OPERATION_ID == "graph.read_edges.v1"
    assert READ_EDGES_OPERATION_ID in SUPPORTED_OPERATION_IDS
    envelope = _read_edges()
    assert envelope.name == READ_EDGES_OPERATION_NAME
    assert envelope.version == READ_EDGES_OPERATION_VERSION
    assert envelope.operation == READ_EDGES_OPERATION_ID
    with pytest.raises(Exception, match="implemented"):
        OperationEnvelope(
            inputs={"graph_id": "research", "node_id": "a"},
            name=READ_EDGES_OPERATION_NAME,
            version=2,
            auth_scope="tenant-a",
            run_id="r",
            invocation_id="i",
        )


def test_inputs_and_result_json_use_exact_field_sets() -> None:
    parsed = GraphReadEdgesInputs.from_json(
        {"graph_id": "research", "node_id": "a", "edge_kinds": ["refs", "cites"]}
    )
    assert parsed.to_json() == {
        "graph_id": "research",
        "node_id": "a",
        "direction": "out",
        "edge_kinds": ["cites", "refs"],
        "limit": 100,
        "cursor": None,
    }
    assert GraphReadEdgesInputs.from_json(parsed.to_json()) == parsed
    assert set(parsed.to_json()) == {
        "graph_id",
        "node_id",
        "direction",
        "edge_kinds",
        "limit",
        "cursor",
    }

    payload = {
        "graph_id": "research",
        "node_id": "a",
        "direction": "out",
        "edge_kinds": ["cites"],
        "edges": [
            {
                "id": "e-ab",
                "source": "a",
                "target": "b",
                "kind": "cites",
                "properties": {"weight": 1},
            }
        ],
        "next_cursor": None,
        "complete": True,
        "snapshot_version": "1:dead",
        "pages": 1,
    }
    loaded = GraphReadEdgesResult.from_json(payload)
    assert loaded.to_json() == payload
    assert set(loaded.to_json()) == {
        "graph_id",
        "node_id",
        "direction",
        "edge_kinds",
        "edges",
        "next_cursor",
        "complete",
        "snapshot_version",
        "pages",
    }


def test_inputs_fail_closed() -> None:
    with pytest.raises(OperationInputError, match="missing fields"):
        GraphReadEdgesInputs.from_json({"graph_id": "research"})
    with pytest.raises(OperationInputError, match="unknown fields"):
        GraphReadEdgesInputs.from_json(
            {"graph_id": "research", "node_id": "a", "cypher": "MATCH ()"}
        )
    with pytest.raises(OperationInputError, match="both"):
        GraphReadEdgesInputs(graph_id="research", node_id="a", direction="both")
    with pytest.raises(OperationInputError, match="direction"):
        GraphReadEdgesInputs(graph_id="research", node_id="a", direction="sideways")
    with pytest.raises(OperationInputError, match="node_id"):
        GraphReadEdgesInputs(graph_id="research", node_id="")
    with pytest.raises(OperationInputError, match="limit"):
        GraphReadEdgesInputs(graph_id="research", node_id="a", limit=0)
    with pytest.raises(OperationInputError, match="limit"):
        GraphReadEdgesInputs(graph_id="research", node_id="a", limit=MAX_LIMIT + 1)
    with pytest.raises(OperationInputError, match="cursor"):
        GraphReadEdgesInputs(graph_id="research", node_id="a", cursor="")


def test_result_contract_rejects_inconsistent_records() -> None:
    base = {
        "graph_id": "research",
        "node_id": "a",
        "direction": "out",
        "edge_kinds": [],
        "edges": [
            {"id": "e1", "source": "a", "target": "b", "kind": "k", "properties": {}},
            {"id": "e2", "source": "a", "target": "c", "kind": "k", "properties": {}},
        ],
        "next_cursor": None,
        "complete": True,
        "snapshot_version": "1",
        "pages": 1,
    }
    assert GraphReadEdgesResult.from_json(base).to_json() == base
    bad_variants = [
        {**base, "complete": False},
        {**base, "next_cursor": "x", "complete": True},
        {**base, "edges": list(reversed(base["edges"]))},
        {**base, "edges": [base["edges"][0], base["edges"][0]]},
        {**base, "edges": [{**base["edges"][0], "source": "z"}]},
        {**base, "direction": "in"},
        {**base, "edge_kinds": ["other"]},
        {**base, "snapshot_version": ""},
        {**base, "surprise": 1},
        {k: v for k, v in base.items() if k != "pages"},
    ]
    for variant in bad_variants:
        with pytest.raises(OperationInputError):
            GraphReadEdgesResult.from_json(variant)


async def test_out_and_in_happy_paths_filter_kinds() -> None:
    boundary, adapter = await _graph()
    runner, _ = _runner(boundary)

    outgoing = _value(await runner.run(_read_edges("a", invocation_id="out")))
    incoming = _value(
        await runner.run(_read_edges("a", direction="in", invocation_id="in"))
    )
    refs = _value(
        await runner.run(
            _read_edges("a", edge_kinds=("refs",), invocation_id="refs")
        )
    )
    lonely = _value(await runner.run(_read_edges("lonely", invocation_id="empty")))

    assert [edge.edge_id for edge in outgoing.edges] == [
        "e-aa",
        "e-ab",
        "e-ac",
        "e-ad",
        "e-ae",
    ]
    assert outgoing.edges[1].to_json() == {
        "id": "e-ab",
        "source": "a",
        "target": "b",
        "kind": "cites",
        "properties": {"weight": 1},
    }
    assert outgoing.complete is True
    assert outgoing.next_cursor is None
    assert outgoing.snapshot_version
    assert outgoing.pages == 1
    assert [edge.edge_id for edge in incoming.edges] == ["e-aa", "e-xa"]
    assert all(edge.target_id == "a" for edge in incoming.edges)
    assert [edge.edge_id for edge in refs.edges] == ["e-ae"]
    assert lonely.edges == ()
    assert lonely.complete is True
    assert "mutate" not in adapter.calls
    assert adapter.calls == ["query_edges", "query_edges", "query_edges", "query_edges"]


async def test_limit_pages_in_stable_edge_id_order_until_complete() -> None:
    boundary, adapter = await _graph()
    runner, _ = _runner(boundary)

    ids, snapshot, pages = await _collect(runner, node_id="a", limit=2)
    assert ids == ["e-aa", "e-ab", "e-ac", "e-ad", "e-ae"]
    assert pages == 3
    assert snapshot
    first = _value(await runner.run(_read_edges("a", limit=2, invocation_id="wrap")))
    assert first.next_cursor
    assert first.complete is False
    assert adapter.edge_cursors[-1] is None
    second = _value(
        await runner.run(
            _read_edges(
                "a", limit=2, cursor=first.next_cursor, invocation_id="wrap-2"
            )
        )
    )
    assert adapter.edge_cursors[-1] is not None
    assert adapter.edge_cursors[-1] != first.next_cursor
    assert [edge.edge_id for edge in first.edges] == ["e-aa", "e-ab"]
    assert [edge.edge_id for edge in second.edges] == ["e-ac", "e-ad"]
    assert second.snapshot_version == first.snapshot_version


async def test_cursor_replay_and_mismatch_fail_closed() -> None:
    boundary, _ = await _graph()
    runner, _ = _runner(boundary)
    first = _value(await runner.run(_read_edges("a", limit=2, invocation_id="c1")))
    replay = _value(
        await runner.run(
            _read_edges("a", limit=2, cursor=first.next_cursor, invocation_id="c2")
        )
    )
    again = _value(
        await runner.run(
            _read_edges("a", limit=2, cursor=first.next_cursor, invocation_id="c3")
        )
    )
    assert again.edges == replay.edges

    with pytest.raises(OperationCursorError, match="malformed"):
        await runner.run(
            _read_edges("a", cursor="not-base64!", invocation_id="bad")
        )
    with pytest.raises(OperationCursorError, match="does not belong"):
        await runner.run(
            _read_edges(
                "b", cursor=first.next_cursor, invocation_id="other-node"
            )
        )
    with pytest.raises(OperationCursorError, match="does not belong"):
        await runner.run(
            _read_edges(
                "a",
                direction="in",
                cursor=first.next_cursor,
                invocation_id="other-dir",
            )
        )
    with pytest.raises(OperationCursorError, match="does not belong"):
        await runner.run(
            _read_edges(
                "a",
                edge_kinds=("refs",),
                cursor=first.next_cursor,
                invocation_id="other-kinds",
            )
        )
    tampered = ("A" if first.next_cursor[0] != "A" else "B") + first.next_cursor[1:]
    with pytest.raises(OperationCursorError):
        await runner.run(_read_edges("a", cursor=tampered, invocation_id="tamper"))

    bool_version = _rewrite_cursor(first.next_cursor, v=True)
    with pytest.raises(OperationCursorError, match="version"):
        await runner.run(_read_edges("a", cursor=bool_version, invocation_id="bool-v"))
    missing_s = _rewrite_cursor(first.next_cursor, s="")
    with pytest.raises(OperationCursorError, match="snapshot_version"):
        await runner.run(_read_edges("a", cursor=missing_s, invocation_id="empty-s"))
    extra_field = _rewrite_cursor(first.next_cursor, x="nope")
    with pytest.raises(OperationCursorError, match="malformed"):
        await runner.run(_read_edges("a", cursor=extra_field, invocation_id="extra"))


async def test_mutation_between_pages_fails_closed() -> None:
    boundary, _ = await _graph()
    runner, _ = _runner(boundary)
    first = _value(await runner.run(_read_edges("a", limit=2, invocation_id="m1")))
    await boundary.mutate(GraphMutation.upsert_edge(_edge("e-az", "a", "x")))
    with pytest.raises(OperationCursorError, match="snapshot_version"):
        await runner.run(
            _read_edges(
                "a", limit=2, cursor=first.next_cursor, invocation_id="m2"
            )
        )


async def test_duplicate_decreasing_empty_oversized_and_missing_snapshot_fail_closed() -> None:
    class Broken(CountingAdapter):
        def __init__(self, mode: str) -> None:
            super().__init__()
            self.mode = mode

        async def query_edges(self, pattern: Any, **kwargs: Any) -> Any:
            page = await super().query_edges(pattern, **kwargs)
            if self.mode == "duplicate":
                return replace(page, items=(*page.items, page.items[0]))
            if self.mode == "decreasing":
                return replace(page, items=tuple(reversed(page.items)))
            if self.mode == "empty-next":
                return replace(page, items=(), next_cursor="still-more")
            if self.mode == "oversized":
                extra = _edge("e-zz", "a", "b")
                return replace(page, items=(*page.items, extra))
            if self.mode == "no-snapshot":
                return replace(page, snapshot_version=None)
            if self.mode == "wrong-end":
                return replace(page, items=(*page.items, _edge("e-xa-copy", "x", "a")))
            if self.mode == "wrong-kind":
                return replace(
                    page, items=(*page.items, _edge("e-af", "a", "b", "other"))
                )
            if self.mode == "adapter-error":
                raise GraphBoundaryError("backend unavailable")
            if self.mode == "no-progress":
                cursor = kwargs.get("cursor")
                if cursor is not None:
                    return replace(page, next_cursor=cursor)
            if self.mode == "empty-cursor":
                return replace(page, next_cursor="")
            if self.mode == "non-str-cursor":
                return replace(page, next_cursor=123)  # type: ignore[arg-type]
            return page

    async def run_mode(mode: str, *, limit: int = 100) -> None:
        adapter = Broken(mode)
        boundary = GraphBoundary(adapter)
        await boundary.open_graph("research")
        await boundary.mutate(
            GraphMutation.upsert_node(NodeRecord(node_id="a")),
            GraphMutation.upsert_node(NodeRecord(node_id="b")),
            GraphMutation.upsert_node(NodeRecord(node_id="x")),
            GraphMutation.upsert_edge(_edge("e-ab", "a", "b")),
            GraphMutation.upsert_edge(_edge("e-ac", "a", "b")),
            GraphMutation.upsert_edge(_edge("e-ad", "a", "b")),
        )
        runner, _ = _runner(boundary)
        await runner.run(
            _read_edges(
                "a",
                limit=limit,
                invocation_id=mode,
                edge_kinds=("cites",) if mode == "wrong-kind" else (),
            )
        )

    with pytest.raises(OperationAdapterError, match="duplicate"):
        await run_mode("duplicate")
    with pytest.raises(OperationAdapterError, match="strictly increasing"):
        await run_mode("decreasing")
    with pytest.raises(OperationAdapterError, match="empty page"):
        await run_mode("empty-next")
    with pytest.raises(OperationAdapterError, match="more edges"):
        await run_mode("oversized", limit=2)
    with pytest.raises(OperationCursorError, match="snapshot_version"):
        await run_mode("no-snapshot")
    with pytest.raises(OperationAdapterError, match="outgoing"):
        await run_mode("wrong-end")
    with pytest.raises(OperationAdapterError, match="kind"):
        await run_mode("wrong-kind")
    with pytest.raises(OperationAdapterError, match="unavailable"):
        await run_mode("adapter-error")
    with pytest.raises(OperationAdapterError, match="non-empty string"):
        await run_mode("empty-cursor")
    with pytest.raises(OperationAdapterError, match="non-empty string"):
        await run_mode("non-str-cursor")

    adapter = Broken("no-progress")
    boundary = GraphBoundary(adapter)
    await boundary.open_graph("research")
    await boundary.mutate(
        GraphMutation.upsert_node(NodeRecord(node_id="a")),
        GraphMutation.upsert_node(NodeRecord(node_id="b")),
        GraphMutation.upsert_edge(_edge("e-ab", "a", "b")),
        GraphMutation.upsert_edge(_edge("e-ac", "a", "b")),
        GraphMutation.upsert_edge(_edge("e-ad", "a", "b")),
        GraphMutation.upsert_edge(_edge("e-ae", "a", "b")),
    )
    runner, _ = _runner(boundary)
    first = _value(await runner.run(_read_edges("a", limit=1, invocation_id="np1")))
    with pytest.raises(OperationCursorError, match="did not advance"):
        await runner.run(
            _read_edges("a", limit=1, cursor=first.next_cursor, invocation_id="np2")
        )


async def test_adapter_cursor_cycle_fails_closed_before_wrap() -> None:
    class Cycling(CountingAdapter):
        def __init__(self) -> None:
            super().__init__()
            self._tokens = ["tok-a", "tok-b", "tok-a"]
            self._index = 0

        async def query_edges(self, pattern: Any, **kwargs: Any) -> Any:
            page = await super().query_edges(pattern, limit=100, cursor=None)
            token = self._tokens[self._index]
            start = self._index
            self._index += 1
            return replace(
                page,
                items=page.items[start : start + 1],
                next_cursor=token,
            )

    adapter = Cycling()
    boundary = GraphBoundary(adapter)
    await boundary.open_graph("research")
    await boundary.mutate(
        GraphMutation.upsert_node(NodeRecord(node_id="a")),
        GraphMutation.upsert_node(NodeRecord(node_id="b")),
        GraphMutation.upsert_edge(_edge("e-ab", "a", "b")),
        GraphMutation.upsert_edge(_edge("e-ac", "a", "b")),
        GraphMutation.upsert_edge(_edge("e-ad", "a", "b")),
        GraphMutation.upsert_edge(_edge("e-ae", "a", "b")),
    )
    runner, _ = _runner(boundary)
    first = _value(await runner.run(_read_edges("a", limit=1, invocation_id="cy1")))
    second = _value(
        await runner.run(
            _read_edges("a", limit=1, cursor=first.next_cursor, invocation_id="cy2")
        )
    )
    with pytest.raises(OperationCursorError, match="did not advance"):
        await runner.run(
            _read_edges("a", limit=1, cursor=second.next_cursor, invocation_id="cy3")
        )


async def test_authorization_journal_replay_and_budget() -> None:
    boundary, adapter = await _graph()
    budget, ledger = _budget()
    runner, journal = _runner(boundary, budget=budget)
    envelope = _read_edges("a", budget=OperationBudget(account="a"))

    result = await runner.run(envelope)
    kinds = [event["kind"] for event in await journal.read(envelope.idempotency_key)]
    assert kinds == [
        EVENT_AUTHORIZED,
        EVENT_BUDGET_RESERVED,
        EVENT_STARTED,
        EVENT_ADAPTER_COMPLETED,
        EVENT_RESULT,
        EVENT_BUDGET_SETTLED,
        EVENT_COMPLETED,
    ]
    assert result.budget_spent_milli == 7
    assert [call for call, _ in ledger.calls] == ["reserve", "settle"]
    GraphReadEdgesResult.from_json(result.value.to_json())
    recorded = await journal.read(envelope.idempotency_key)
    result_event = next(event for event in recorded if event["kind"] == EVENT_RESULT)
    assert "weight" in json.dumps(result_event)

    await boundary.mutate(GraphMutation.delete_edge("e-ab"))
    adapter.calls.clear()
    replayed = await runner.run(envelope)
    assert replayed.replayed is True
    assert replayed.value == result.value
    assert adapter.calls == []

    free_budget, _ = _budget(reserve=0, settle=0)
    free_runner, free_journal = _runner(boundary, budget=free_budget)
    free_envelope = _read_edges(
        "lonely",
        invocation_id="free",
        budget=OperationBudget(account="a"),
    )
    await free_runner.run(free_envelope)
    free_kinds = [
        event["kind"] for event in await free_journal.read(free_envelope.idempotency_key)
    ]
    assert EVENT_BUDGET_FREE in free_kinds
    assert EVENT_BUDGET_RESERVED not in free_kinds


async def test_started_without_result_fails_closed() -> None:
    boundary, _ = await _graph()
    runner, journal = _runner(boundary)
    envelope = _read_edges("a", invocation_id="partial")
    await journal.append(
        envelope.idempotency_key,
        OperationEvent(
            sequence=0,
            kind=EVENT_STARTED,
            operation=envelope.operation,
            run_id=envelope.run_id,
            invocation_id=envelope.invocation_id,
            auth_scope=envelope.auth_scope,
            metadata={"input_digest": envelope.input_digest},
        ).to_json(),
    )
    with pytest.raises(OperationReplayError, match="started but has no recorded result"):
        await runner.run(envelope)


async def test_unauthorized_and_inactive_run_and_graph_mismatch_precede_adapter() -> None:
    boundary, adapter = await _graph()
    runner, journal = _runner(boundary)
    with pytest.raises(OperationAuthorizationError):
        await runner.run(_read_edges(auth_scope="tenant-b"))
    kinds = [
        event["kind"]
        for event in await journal.read(_read_edges(auth_scope="tenant-b").idempotency_key)
    ]
    assert kinds == [EVENT_AUTHORIZATION_DENIED]
    assert adapter.calls == []

    active, _ = _runner(boundary, active_run_id="run-live")
    with pytest.raises(OperationAuthorizationError, match="not the active run"):
        await active.run(_read_edges(run_id="run-other"))
    _value(await active.run(_read_edges(run_id="run-live", invocation_id="ok")))
    adapter.calls.clear()

    mismatch, mismatch_journal = _runner(boundary)
    envelope = _read_edges(graph_id="other")
    with pytest.raises(OperationGraphMismatchError):
        await mismatch.run(envelope)
    kinds = [event["kind"] for event in await mismatch_journal.read(envelope.idempotency_key)]
    assert kinds == [EVENT_GRAPH_MISMATCH]
    assert adapter.calls == []


async def test_budget_required_on_both_sides() -> None:
    boundary, adapter = await _graph()
    budget, _ = _budget(allocated=5, reserve=10)
    runner, journal = _runner(boundary, budget=budget)
    adapter.calls.clear()
    with pytest.raises(OperationBudgetRefused):
        await runner.run(_read_edges(invocation_id="no-envelope-budget"))
    envelope = _read_edges(budget=OperationBudget(account="a"))
    with pytest.raises(BudgetError):
        await runner.run(envelope)
    kinds = [event["kind"] for event in await journal.read(envelope.idempotency_key)]
    assert EVENT_BUDGET_REFUSED in kinds
    assert EVENT_STARTED not in kinds
    assert adapter.calls == []


@pytest.mark.parametrize(
    "capability", ["query", "pagination", "coherent_edge_snapshot"]
)
async def test_missing_capability_fails_closed_before_started(capability: str) -> None:
    opted_in = replace(GraphCapabilities.full(), coherent_edge_snapshot=True)
    boundary, adapter = await _graph(
        capabilities=replace(opted_in, **{capability: False})
    )
    runner, journal = _runner(boundary)
    envelope = _read_edges()
    with pytest.raises(OperationCapabilityError) as caught:
        await runner.run(envelope)
    assert caught.value.capability == capability
    kinds = [event["kind"] for event in await journal.read(envelope.idempotency_key)]
    assert kinds == [EVENT_CAPABILITY_MISMATCH]
    assert adapter.calls == []


async def test_runs_on_query_pagination_and_coherent_edge_snapshot() -> None:
    boundary, adapter = await _graph(
        capabilities=GraphCapabilities(
            query=True,
            mutate=True,
            snapshot=True,
            pagination=True,
            coherent_edge_snapshot=True,
        )
    )
    runner, _ = _runner(boundary)
    value = _value(await runner.run(_read_edges("a", direction="in")))
    assert [edge.edge_id for edge in value.edges] == ["e-aa", "e-xa"]
    assert set(adapter.calls) == {"query_edges"}


def test_graph_read_edges_imports_no_graph_backend() -> None:
    source = Path(__file__).resolve().parents[1] / "swe" / "graph_operation.py"
    tree = ast.parse(source.read_text(encoding="utf-8"))
    imported: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            imported.add(node.module)
    assert not any(
        name.split(".")[0].lower() in {"overgraph", "traverse", "research_engine"}
        for name in imported
    )


class _SpyRunStore:
    """Counts load/save so durable ``graph.read_edges.v1`` paths prove zero I/O."""

    def __init__(self, inner: Any) -> None:
        self.inner = inner
        self.loads = 0
        self.saves = 0

    async def load_journal(self, run_id: str) -> list[dict[str, Any]]:
        self.loads += 1
        return await self.inner.load_journal(run_id)

    async def save_journal(self, run_id: str, events: Any) -> None:
        self.saves += 1
        await self.inner.save_journal(run_id, events)


class _SqliteRunStore:
    """Durable RunStore journal on a real SQLite file; not a knowledge store."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self._db = sqlite3.connect(path)
        self._db.execute(
            "CREATE TABLE journals (run_id TEXT PRIMARY KEY, events TEXT NOT NULL)"
        )
        self._db.commit()

    async def save_journal(self, run_id: str, events: Any) -> None:
        self._db.execute(
            "INSERT OR REPLACE INTO journals(run_id, events) VALUES (?, ?)",
            (run_id, json.dumps(events)),
        )
        self._db.commit()

    async def load_journal(self, run_id: str) -> list[dict[str, Any]]:
        row = self._db.execute(
            "SELECT events FROM journals WHERE run_id = ?", (run_id,)
        ).fetchone()
        return [] if row is None else json.loads(row[0])


class _CapturePolicy(FixedPolicy):
    def __init__(self) -> None:
        super().__init__(reserve_milli=10, settle_milli=7)
        self.outcomes: list[BudgetOutcome] = []

    def settle(self, request: BudgetRequest, outcome: BudgetOutcome) -> int:
        self.outcomes.append(outcome)
        return super().settle(request, outcome)


def _sqlite_blob_contains_sentinel(path: Path) -> bool:
    marker = _SENTINEL_PROPERTY.encode("utf-8")
    if marker in path.read_bytes():
        return True
    with sqlite3.connect(path) as db:
        rows = db.execute(
            "SELECT name FROM sqlite_master WHERE type='table'"
        ).fetchall()
        for (table,) in rows:
            quoted = table.replace('"', '""')
            for row in db.execute(f'SELECT * FROM "{quoted}"'):
                if marker in repr(row).encode("utf-8"):
                    return True
    return False


async def test_memory_journal_keeps_edge_payload_in_ram_budget_is_receipt_only() -> None:
    boundary, adapter = await _graph()
    await boundary.mutate(
        GraphMutation.upsert_edge(
            EdgeRecord(
                edge_id="e-sentinel",
                source_id="a",
                target_id="b",
                kind="cites",
                properties={"note": _SENTINEL_PROPERTY},
            )
        )
    )
    adapter.calls.clear()
    policy = _CapturePolicy()
    ledger = RecordingLedger()
    budget = RuntimeBudget(ledger, policy, account="a")
    sink = MemoryOperationEventSink()
    runner, journal = _runner(boundary, budget=budget, events=sink)
    envelope = _read_edges("a", budget=OperationBudget(account="a"))
    outcome = await runner.run(envelope)
    result = _value(outcome)
    assert any(
        edge.properties.get("note") == _SENTINEL_PROPERTY for edge in result.edges
    )
    recorded = json.dumps(await journal.read(envelope.idempotency_key))
    assert _SENTINEL_PROPERTY in recorded
    caller_events = json.dumps([event.to_json() for event in outcome.events])
    assert _SENTINEL_PROPERTY in caller_events
    assert policy.outcomes
    settled = json.dumps(policy.outcomes[0].value)
    assert _SENTINEL_PROPERTY not in settled
    assert "edge_count" in settled
    assert _SENTINEL_PROPERTY not in json.dumps([event.to_json() for event in sink.events])
    result_sink = next(event for event in sink.events if event.kind == EVENT_RESULT)
    assert "edges" not in result_sink.metadata["value"]
    assert adapter.calls == ["query_edges"]


async def test_run_store_journal_fails_closed_before_adapter_and_writes_no_payload() -> None:
    boundary, adapter = await _graph()
    await boundary.mutate(
        GraphMutation.upsert_edge(
            EdgeRecord(
                edge_id="e-sentinel",
                source_id="a",
                target_id="b",
                kind="cites",
                properties={"note": _SENTINEL_PROPERTY},
            )
        )
    )
    adapter.calls.clear()
    store = MemoryRunStore()
    spy = _SpyRunStore(store)
    journal = RunStoreOperationJournal(spy, "run-read-edges")
    runner = GraphOperationRunner(
        boundary, journal=journal, authorized_scopes={"tenant-a"}
    )
    envelope = _read_edges()
    with pytest.raises(OperationJournalError, match="MemoryOperationJournal"):
        await runner.run(envelope)
    assert adapter.calls == []
    assert spy.loads == 0
    assert spy.saves == 0
    assert store.journals == {}
    dumped = json.dumps(store.journals)
    assert _SENTINEL_PROPERTY not in dumped


async def test_sqlite_run_store_journal_never_persists_sentinel_edge_property(
    tmp_path: Path,
) -> None:
    boundary, adapter = await _graph()
    await boundary.mutate(
        GraphMutation.upsert_edge(
            EdgeRecord(
                edge_id="e-sentinel",
                source_id="a",
                target_id="b",
                kind="cites",
                properties={"note": _SENTINEL_PROPERTY},
            )
        )
    )
    adapter.calls.clear()
    db_path = tmp_path / "read-edges-journal.sqlite"
    store = _SqliteRunStore(db_path)
    spy = _SpyRunStore(store)
    journal = RunStoreOperationJournal(spy, "run-read-edges")
    runner = GraphOperationRunner(
        boundary, journal=journal, authorized_scopes={"tenant-a"}
    )
    with pytest.raises(OperationJournalError, match="MemoryOperationJournal"):
        await runner.run(_read_edges())
    assert adapter.calls == []
    assert spy.loads == 0
    assert spy.saves == 0
    assert await store.load_journal(journal.journal_run_id) == []
    assert db_path.exists()
    assert _sqlite_blob_contains_sentinel(db_path) is False


class _DurableHostSink:
    """JSONL + SQLite host sink; not a knowledge store."""

    def __init__(self, jsonl: Path, sqlite_path: Path) -> None:
        self.jsonl = jsonl
        self.sqlite_path = sqlite_path
        self._db = sqlite3.connect(sqlite_path)
        self._db.execute(
            "CREATE TABLE events (seq INTEGER, payload TEXT NOT NULL)"
        )
        self._db.commit()

    def emit(self, event: Any) -> None:
        payload = json.dumps(event.to_json())
        with self.jsonl.open("a", encoding="utf-8") as handle:
            handle.write(payload + "\n")
        self._db.execute(
            "INSERT INTO events(seq, payload) VALUES (?, ?)",
            (event.sequence, payload),
        )
        self._db.commit()


async def test_durable_host_sink_never_persists_sentinel_edge_property(
    tmp_path: Path,
) -> None:
    boundary, adapter = await _graph()
    await boundary.mutate(
        GraphMutation.upsert_edge(
            EdgeRecord(
                edge_id="e-sentinel",
                source_id="a",
                target_id="b",
                kind="cites",
                properties={"note": _SENTINEL_PROPERTY},
            )
        )
    )
    adapter.calls.clear()
    jsonl = tmp_path / "read-edges-sink.jsonl"
    sqlite_path = tmp_path / "read-edges-sink.sqlite"
    sink = _DurableHostSink(jsonl, sqlite_path)
    runner, journal = _runner(boundary, events=sink)
    envelope = _read_edges("a")
    result = _value(await runner.run(envelope))
    assert any(
        edge.properties.get("note") == _SENTINEL_PROPERTY for edge in result.edges
    )
    assert _SENTINEL_PROPERTY in json.dumps(await journal.read(envelope.idempotency_key))
    assert jsonl.exists()
    assert _SENTINEL_PROPERTY not in jsonl.read_text(encoding="utf-8")
    assert _sqlite_blob_contains_sentinel(sqlite_path) is False
    stored = [
        json.loads(line) for line in jsonl.read_text(encoding="utf-8").splitlines()
    ]
    result_event = next(event for event in stored if event["kind"] == EVENT_RESULT)
    assert "edges" not in result_event["metadata"]["value"]
    assert "edge_count" in result_event["metadata"]["value"]


class _ReadCountingJournal(MemoryOperationJournal):
    """Counts journal reads so auth preflight can prove it does not scan first."""

    def __init__(self) -> None:
        super().__init__()
        self.reads = 0
        self.appends = 0

    async def read(self, key: str) -> list[dict[str, Any]]:
        self.reads += 1
        return await super().read(key)

    async def append(self, key: str, event: Any) -> None:
        self.appends += 1
        await super().append(key, event)


class _SessionGatedAdapter(CountingAdapter):
    def __init__(self) -> None:
        super().__init__(
            capabilities=GraphCapabilities(
                query=True,
                mutate=True,
                snapshot=True,
                pagination=True,
            )
        )
        self.resolve_calls = 0

    @property
    def state_session_required(self) -> bool:
        return True

    async def resolve_state_session(self, graph_id: str, state_key: str) -> Any:
        del graph_id, state_key
        self.resolve_calls += 1
        raise AssertionError("resolve_state_session must not run")


def _auth_denial_case(
    denial: str,
) -> tuple[dict[str, Any], dict[str, Any], type[BaseException], str, list[str], int]:
    if denial == "active_run_id":
        return (
            {"active_run_id": "run-live"},
            {"run_id": "run-other"},
            OperationAuthorizationError,
            "not the active run",
            [],
            0,
        )
    if denial == "auth_scope":
        return (
            {},
            {"auth_scope": "tenant-b"},
            OperationAuthorizationError,
            "not authorized",
            [EVENT_AUTHORIZATION_DENIED],
            1,
        )
    if denial == "graph_id":
        return (
            {},
            {"graph_id": "other"},
            OperationGraphMismatchError,
            "not the open boundary",
            [EVENT_GRAPH_MISMATCH],
            1,
        )
    raise AssertionError(f"unknown denial {denial!r}")


async def test_capability_preflight_precedes_state_session_resolution() -> None:
    adapter = _SessionGatedAdapter()
    boundary = GraphBoundary(adapter)
    await boundary.open_graph("research")
    await boundary.mutate(
        GraphMutation.upsert_node(NodeRecord(node_id="a", kinds=("Doc",))),
        GraphMutation.upsert_node(NodeRecord(node_id="b", kinds=("Doc",))),
        GraphMutation.upsert_edge(_edge("e1", "a", "b")),
    )
    adapter.calls.clear()
    runner, journal = _runner(boundary)
    envelope = _read_edges("a")
    with pytest.raises(OperationCapabilityError) as caught:
        await runner.run(envelope)
    assert caught.value.capability == "coherent_edge_snapshot"
    assert adapter.resolve_calls == 0
    assert adapter.calls == []
    kinds = [event["kind"] for event in await journal.read(envelope.idempotency_key)]
    assert kinds == [EVENT_CAPABILITY_MISMATCH]
    assert EVENT_STARTED not in kinds


async def _session_gated_boundary() -> tuple[GraphBoundary, _SessionGatedAdapter]:
    adapter = _SessionGatedAdapter()
    boundary = GraphBoundary(adapter)
    await boundary.open_graph("research")
    await boundary.mutate(
        GraphMutation.upsert_node(NodeRecord(node_id="a", kinds=("Doc",))),
        GraphMutation.upsert_node(NodeRecord(node_id="b", kinds=("Doc",))),
        GraphMutation.upsert_edge(_edge("e1", "a", "b")),
    )
    adapter.calls.clear()
    return boundary, adapter


@pytest.mark.parametrize("denial", ["active_run_id", "auth_scope", "graph_id"])
async def test_authorization_precedes_capability_on_session_gated_adapter(
    denial: str,
) -> None:
    boundary, adapter = await _session_gated_boundary()
    runner_kwargs, envelope_kwargs, error_type, match, expected_kinds, expected_reads = (
        _auth_denial_case(denial)
    )
    journal = _ReadCountingJournal()
    runner = GraphOperationRunner(
        boundary,
        journal=journal,
        authorized_scopes={"tenant-a"},
        **runner_kwargs,
    )
    envelope = _read_edges("a", **envelope_kwargs)
    with pytest.raises(error_type, match=match):
        await runner.run(envelope)
    reads_after_run = journal.reads
    kinds = [event["kind"] for event in await journal.read(envelope.idempotency_key)]
    assert reads_after_run == expected_reads
    assert kinds == expected_kinds
    assert EVENT_CAPABILITY_MISMATCH not in kinds
    assert EVENT_STARTED not in kinds
    assert adapter.resolve_calls == 0
    assert adapter.calls == []


@pytest.mark.parametrize("journal_kind", ["memory", "memory_run_store", "sqlite"])
@pytest.mark.parametrize(
    "case", ["active_run_id", "auth_scope", "graph_id", "authorized"]
)
async def test_read_edges_journal_io_precedence_matrix(
    journal_kind: str, case: str, tmp_path: Path
) -> None:
    boundary, adapter = await _session_gated_boundary()
    await boundary.mutate(
        GraphMutation.upsert_edge(
            EdgeRecord(
                edge_id="e-sentinel",
                source_id="a",
                target_id="b",
                kind="cites",
                properties={"note": _SENTINEL_PROPERTY},
            )
        )
    )
    adapter.calls.clear()

    spy_store: _SpyRunStore | None = None
    sqlite_path: Path | None = None
    memory_journal: _ReadCountingJournal | None = None
    if journal_kind == "memory":
        memory_journal = _ReadCountingJournal()
        journal: Any = memory_journal
    elif journal_kind == "memory_run_store":
        spy_store = _SpyRunStore(MemoryRunStore())
        journal = RunStoreOperationJournal(spy_store, "run-read-edges")
    else:
        sqlite_path = tmp_path / "read-edges-durable.sqlite"
        spy_store = _SpyRunStore(_SqliteRunStore(sqlite_path))
        journal = RunStoreOperationJournal(spy_store, "run-read-edges")

    runner_kwargs: dict[str, Any] = {}
    envelope_kwargs: dict[str, Any] = {}
    if case == "active_run_id":
        runner_kwargs["active_run_id"] = "run-live"
        envelope_kwargs["run_id"] = "run-other"
        error_type: type[BaseException] = OperationAuthorizationError
        match = "not the active run"
    elif case == "auth_scope":
        envelope_kwargs["auth_scope"] = "tenant-b"
        error_type = OperationAuthorizationError
        match = "not authorized"
    elif case == "graph_id":
        envelope_kwargs["graph_id"] = "other"
        error_type = OperationGraphMismatchError
        match = "not the open boundary"
    elif journal_kind == "memory":
        error_type = OperationCapabilityError
        match = "coherent_edge_snapshot"
    else:
        error_type = OperationJournalError
        match = "MemoryOperationJournal"

    runner = GraphOperationRunner(
        boundary,
        journal=journal,
        authorized_scopes={"tenant-a"},
        **runner_kwargs,
    )
    envelope = _read_edges("a", **envelope_kwargs)
    with pytest.raises(error_type, match=match):
        await runner.run(envelope)

    assert adapter.calls == []
    assert adapter.resolve_calls == 0

    if journal_kind == "memory":
        assert memory_journal is not None
        reads_after_run = memory_journal.reads
        kinds = [
            event["kind"]
            for event in await memory_journal.read(envelope.idempotency_key)
        ]
        if case == "active_run_id":
            assert reads_after_run == 0
            assert memory_journal.appends == 0
            assert kinds == []
        elif case == "auth_scope":
            assert reads_after_run == 1
            assert memory_journal.appends == 1
            assert kinds == [EVENT_AUTHORIZATION_DENIED]
        elif case == "graph_id":
            assert reads_after_run == 1
            assert memory_journal.appends == 1
            assert kinds == [EVENT_GRAPH_MISMATCH]
        else:
            assert reads_after_run == 1
            assert memory_journal.appends == 1
            assert kinds == [EVENT_CAPABILITY_MISMATCH]
        assert EVENT_STARTED not in kinds
        if case != "authorized":
            assert EVENT_CAPABILITY_MISMATCH not in kinds
        dumped = json.dumps(list(memory_journal._events.values()))
        assert _SENTINEL_PROPERTY not in dumped
        return

    assert spy_store is not None
    assert spy_store.loads == 0
    assert spy_store.saves == 0
    if journal_kind == "memory_run_store":
        assert dict(spy_store.inner.journals) == {}
        assert _SENTINEL_PROPERTY not in json.dumps(spy_store.inner.journals)
    else:
        assert sqlite_path is not None
        assert await spy_store.inner.load_journal(journal.journal_run_id) == []
        assert _sqlite_blob_contains_sentinel(sqlite_path) is False


def test_coherent_edge_snapshot_is_explicit_adapter_opt_in() -> None:
    assert GraphCapabilities().coherent_edge_snapshot is False
    assert GraphCapabilities.full().coherent_edge_snapshot is False
    assert GraphCapabilities.read_only().coherent_edge_snapshot is False
    assert InMemoryGraphAdapter().capabilities.coherent_edge_snapshot is True
    assert (
        InMemoryGraphAdapter(capabilities=GraphCapabilities.full())
        .capabilities.coherent_edge_snapshot
        is False
    )
    assert (
        InMemoryGraphAdapter(capabilities=GraphCapabilities.read_only())
        .capabilities.coherent_edge_snapshot
        is False
    )


class _CountingSessionTraverse(TraverseGraphAdapter):
    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.resolve_calls = 0

    async def resolve_state_session(self, graph_id: str, state_key: str) -> Any:
        self.resolve_calls += 1
        return await super().resolve_state_session(graph_id, state_key)


@requires_server
@pytest.mark.parametrize("bootstrap_marker", [False, True])
async def test_traverse_capability_preflight_precedes_state_session(
    read_edges_traverse_server: TraverseServer,
    bootstrap_marker: bool,
) -> None:
    graph_id = f"read-edges-session-{uuid.uuid4().hex}"
    adapter = _CountingSessionTraverse(
        read_edges_traverse_server.client,
        require_state_session=True,
        capabilities=GraphCapabilities.full(),
    )
    assert adapter.capabilities.coherent_edge_snapshot is False
    boundary = GraphBoundary(adapter)
    await boundary.open_graph(graph_id)
    await boundary.mutate(
        GraphMutation.upsert_node(NodeRecord(node_id="a", kinds=("Doc",))),
        GraphMutation.upsert_node(NodeRecord(node_id="b", kinds=("Doc",))),
        GraphMutation.upsert_edge(_edge("e1", "a", "b")),
    )
    envelope = _read_edges("a", graph_id=graph_id)
    if bootstrap_marker:
        await boundary.bootstrap_state_session(envelope.run_id)
    runner, journal = _runner(boundary)
    with pytest.raises(OperationCapabilityError) as caught:
        await runner.run(envelope)
    assert caught.value.capability == "coherent_edge_snapshot"
    assert adapter.resolve_calls == 0
    kinds = [event["kind"] for event in await journal.read(envelope.idempotency_key)]
    assert kinds == [EVENT_CAPABILITY_MISMATCH]
    assert EVENT_STARTED not in kinds


@requires_server
@pytest.mark.parametrize("bootstrap_marker", [False, True])
@pytest.mark.parametrize("denial", ["active_run_id", "auth_scope", "graph_id"])
async def test_authorization_precedes_capability_on_traverse(
    read_edges_traverse_server: TraverseServer,
    bootstrap_marker: bool,
    denial: str,
) -> None:
    graph_id = f"read-edges-auth-{uuid.uuid4().hex}"
    adapter = _CountingSessionTraverse(
        read_edges_traverse_server.client,
        require_state_session=True,
        capabilities=GraphCapabilities.full(),
    )
    assert adapter.capabilities.coherent_edge_snapshot is False
    boundary = GraphBoundary(adapter)
    await boundary.open_graph(graph_id)
    await boundary.mutate(
        GraphMutation.upsert_node(NodeRecord(node_id="a", kinds=("Doc",))),
        GraphMutation.upsert_node(NodeRecord(node_id="b", kinds=("Doc",))),
        GraphMutation.upsert_edge(_edge("e1", "a", "b")),
    )
    runner_kwargs, envelope_kwargs, error_type, match, expected_kinds, expected_reads = (
        _auth_denial_case(denial)
    )
    envelope = _read_edges("a", **{"graph_id": graph_id, **envelope_kwargs})
    if bootstrap_marker:
        await boundary.bootstrap_state_session(envelope.run_id)
    journal = _ReadCountingJournal()
    runner = GraphOperationRunner(
        boundary,
        journal=journal,
        authorized_scopes={"tenant-a"},
        **runner_kwargs,
    )
    with pytest.raises(error_type, match=match):
        await runner.run(envelope)
    reads_after_run = journal.reads
    kinds = [event["kind"] for event in await journal.read(envelope.idempotency_key)]
    assert reads_after_run == expected_reads
    assert kinds == expected_kinds
    assert EVENT_CAPABILITY_MISMATCH not in kinds
    assert EVENT_STARTED not in kinds
    assert adapter.resolve_calls == 0


@requires_server
async def test_traverse_adapter_does_not_advertise_coherent_edge_snapshot(
    read_edges_traverse_server: TraverseServer,
) -> None:
    graph_id = f"read-edges-traverse-{uuid.uuid4().hex}"
    adapter = TraverseGraphAdapter(
        read_edges_traverse_server.client,
        capabilities=GraphCapabilities.full(),
    )
    assert adapter.capabilities.coherent_edge_snapshot is False
    boundary = GraphBoundary(adapter)
    await boundary.open_graph(graph_id)
    await boundary.mutate(
        GraphMutation.upsert_node(NodeRecord(node_id="a", kinds=("Doc",))),
        GraphMutation.upsert_node(NodeRecord(node_id="b", kinds=("Doc",))),
        GraphMutation.upsert_edge(_edge("e1", "a", "b")),
    )
    runner, journal = _runner(boundary)
    envelope = _read_edges("a", graph_id=graph_id)
    with pytest.raises(OperationCapabilityError) as caught:
        await runner.run(envelope)
    assert caught.value.capability == "coherent_edge_snapshot"
    kinds = [event["kind"] for event in await journal.read(envelope.idempotency_key)]
    assert kinds == [EVENT_CAPABILITY_MISMATCH]
    assert EVENT_STARTED not in kinds


@pytest.fixture(scope="module")
def read_edges_traverse_server() -> TraverseServer:
    if SERVER_BINARY is None:
        pytest.skip("traverse-server 0.9.2 vendor binary is not installed")
    with TraverseServer(binary=SERVER_BINARY, readiness_timeout=20.0) as running:
        yield running
