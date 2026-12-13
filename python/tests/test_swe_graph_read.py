"""``graph.read.v1``: the generic, authorized, journaled graph read.

These tests use only the public ``GraphBoundary`` contract and the merged
in-memory reference adapter.  They cover point reads, bounded expansion in each
direction, deterministic truncation, the authorization/capability/budget gates
before any adapter call, exact replay, and that the operation never mutates.
"""

from __future__ import annotations

import ast
from collections.abc import Sequence
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest

from swe.budget import BudgetError
from swe.graph_boundary import (
    MAX_LIMIT,
    EdgeRecord,
    GraphBoundary,
    GraphCapabilities,
    GraphMutation,
    InMemoryGraphAdapter,
    NodeRecord,
)
from swe.graph_operation import (
    EVENT_ADAPTER_COMPLETED,
    EVENT_AUTHORIZATION_DENIED,
    EVENT_AUTHORIZED,
    EVENT_BUDGET_REFUSED,
    EVENT_BUDGET_RESERVED,
    EVENT_BUDGET_SETTLED,
    EVENT_CAPABILITY_MISMATCH,
    EVENT_COMPLETED,
    EVENT_GRAPH_MISMATCH,
    EVENT_RESULT,
    EVENT_STARTED,
    MAX_READ_DEPTH,
    MAX_READ_STARTS,
    READ_OPERATION_ID,
    READ_OPERATION_NAME,
    READ_OPERATION_VERSION,
    SUPPORTED_OPERATION_IDS,
    GraphOperationRunner,
    GraphReadInputs,
    GraphReadResult,
    MemoryOperationJournal,
    OperationAdapterError,
    OperationAuthorizationError,
    OperationBudget,
    OperationBudgetRefused,
    OperationCapabilityError,
    OperationEnvelope,
    OperationGraphMismatchError,
    OperationInputError,
    OperationReplayError,
)
from swe.runtime_thaw import thaw_json
from tests.test_swe_graph_operation import _budget


class CountingAdapter(InMemoryGraphAdapter):
    """Reference adapter that records every read and mutation call."""

    def __init__(self, *, capabilities: GraphCapabilities | None = None) -> None:
        super().__init__(capabilities=capabilities)
        self.calls: list[str] = []

    async def query_nodes(self, pattern: Any, **kwargs: Any) -> Any:
        self.calls.append("query_nodes")
        return await super().query_nodes(pattern, **kwargs)

    async def query_edges(self, pattern: Any, **kwargs: Any) -> Any:
        self.calls.append("query_edges")
        return await super().query_edges(pattern, **kwargs)

    async def subgraph(self, *args: Any, **kwargs: Any) -> Any:
        self.calls.append("subgraph")
        return await super().subgraph(*args, **kwargs)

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
    """``a -> b -> c -> d``, ``x -> a`` (in-edge), ``b -> e`` of kind ``refs``,
    and a self-loop on ``a``."""

    # Seed with every capability, then install the capabilities under test.
    adapter = CountingAdapter()
    boundary = GraphBoundary(adapter)
    await boundary.open_graph("research")
    await boundary.mutate(
        *(
            GraphMutation.upsert_node(
                NodeRecord(node_id=node_id, kinds=("Doc",), properties={"title": node_id.upper()})
            )
            for node_id in ("a", "b", "c", "d", "e", "x")
        ),
        GraphMutation.upsert_edge(_edge("e-ab", "a", "b")),
        GraphMutation.upsert_edge(_edge("e-bc", "b", "c")),
        GraphMutation.upsert_edge(_edge("e-cd", "c", "d")),
        GraphMutation.upsert_edge(_edge("e-xa", "x", "a")),
        GraphMutation.upsert_edge(_edge("e-be", "b", "e", "refs")),
        GraphMutation.upsert_edge(_edge("e-aa", "a", "a")),
    )
    if capabilities is not None:
        adapter._capabilities = capabilities  # type: ignore[attr-defined]
    adapter.calls.clear()
    return boundary, adapter


def _read(
    start_ids: Sequence[str] = ("a",),
    *,
    max_depth: int = 0,
    direction: str = "out",
    edge_kinds: Sequence[str] = (),
    limit: int = 100,
    edge_limit: int = MAX_LIMIT,
    auth_scope: str = "tenant-a",
    run_id: str = "run-read",
    invocation_id: str = "inv-read",
    graph_id: str = "research",
    budget: OperationBudget | None = None,
) -> OperationEnvelope:
    return OperationEnvelope.graph_read(
        GraphReadInputs(
            graph_id=graph_id,
            start_ids=tuple(start_ids),
            max_depth=max_depth,
            direction=direction,
            edge_kinds=tuple(edge_kinds),
            limit=limit,
            edge_limit=edge_limit,
        ),
        auth_scope=auth_scope,
        run_id=run_id,
        invocation_id=invocation_id,
        budget=budget,
    )


def _runner(boundary: GraphBoundary, **kwargs: Any) -> tuple[GraphOperationRunner, MemoryOperationJournal]:
    journal = MemoryOperationJournal()
    return (
        GraphOperationRunner(
            boundary, journal=journal, authorized_scopes={"tenant-a"}, **kwargs
        ),
        journal,
    )


def _value(result: Any) -> GraphReadResult:
    assert isinstance(result.value, GraphReadResult)
    return result.value


def test_graph_read_is_registered_with_a_stable_id() -> None:
    assert READ_OPERATION_ID == "graph.read.v1"
    assert READ_OPERATION_ID in SUPPORTED_OPERATION_IDS
    envelope = _read()
    assert envelope.name == READ_OPERATION_NAME
    assert envelope.version == READ_OPERATION_VERSION
    assert envelope.operation == READ_OPERATION_ID
    with pytest.raises(Exception, match="implemented"):
        OperationEnvelope(
            inputs={"graph_id": "research", "start_ids": ["a"]},
            name=READ_OPERATION_NAME,
            version=2,
            auth_scope="tenant-a",
            run_id="r",
            invocation_id="i",
        )


async def test_point_read_returns_nodes_and_reports_missing_ids() -> None:
    boundary, adapter = await _graph()
    runner, _ = _runner(boundary)

    value = _value(await runner.run(_read(("b", "a", "ghost"))))

    assert [(node.node_id, node.depth) for node in value.nodes] == [("a", 0), ("b", 0)]
    assert value.nodes[0].kinds == ("Doc",)
    assert thaw_json(value.nodes[0].properties) == {"title": "A"}
    assert value.edges == ()
    assert value.missing == ("ghost",)
    assert value.truncated is False
    assert adapter.calls == ["query_nodes"]


async def test_out_expansion_is_breadth_first_and_depth_bounded() -> None:
    boundary, _ = await _graph()
    runner, _ = _runner(boundary)

    value = _value(await runner.run(_read(("a",), max_depth=2)))

    assert [(node.node_id, node.depth) for node in value.nodes] == [
        ("a", 0),
        ("b", 1),
        ("c", 2),
        ("e", 2),
    ]
    assert [edge.edge_id for edge in value.edges] == ["e-aa", "e-ab", "e-bc", "e-be"]
    assert value.edges[1].to_json() == {
        "id": "e-ab",
        "source": "a",
        "target": "b",
        "kind": "cites",
        "properties": {"weight": 1},
    }


async def test_in_and_both_directions_use_endpoint_bound_edge_queries() -> None:
    boundary, _ = await _graph()
    runner, _ = _runner(boundary)

    incoming = _value(
        await runner.run(_read(("a",), max_depth=1, direction="in", invocation_id="in"))
    )
    both = _value(
        await runner.run(_read(("b",), max_depth=1, direction="both", invocation_id="both"))
    )

    assert [node.node_id for node in incoming.nodes] == ["a", "x"]
    assert [edge.edge_id for edge in incoming.edges] == ["e-aa", "e-xa"]
    assert [node.node_id for node in both.nodes] == ["b", "a", "c", "e"]
    assert [edge.edge_id for edge in both.edges] == ["e-ab", "e-bc", "e-be"]


async def test_edge_kind_filter_restricts_expansion() -> None:
    boundary, _ = await _graph()
    runner, _ = _runner(boundary)

    value = _value(await runner.run(_read(("b",), max_depth=3, edge_kinds=("refs",))))

    assert [node.node_id for node in value.nodes] == ["b", "e"]
    assert [edge.edge_id for edge in value.edges] == ["e-be"]


async def test_limits_truncate_deterministically_and_say_so() -> None:
    boundary, _ = await _graph()
    runner, _ = _runner(boundary)

    nodes_capped = _value(
        await runner.run(_read(("a",), max_depth=3, limit=3, invocation_id="n"))
    )
    edges_capped = _value(
        await runner.run(_read(("a",), max_depth=3, edge_limit=2, invocation_id="e"))
    )
    starts_capped = _value(
        await runner.run(_read(("a", "b", "c"), limit=2, invocation_id="s"))
    )

    assert [node.node_id for node in nodes_capped.nodes] == ["a", "b", "c"]
    assert nodes_capped.truncated is True
    assert all(
        {edge.source_id, edge.target_id} <= {"a", "b", "c"} for edge in nodes_capped.edges
    )
    assert [edge.edge_id for edge in edges_capped.edges] == ["e-aa", "e-ab"]
    assert edges_capped.truncated is True
    assert [node.node_id for node in starts_capped.nodes] == ["a", "b"]
    assert starts_capped.truncated is True
    assert starts_capped.missing == ()


async def test_success_journals_ordered_events_and_never_mutates() -> None:
    boundary, adapter = await _graph()
    budget, ledger = _budget()
    runner, journal = _runner(boundary, budget=budget)
    envelope = _read(("a",), max_depth=1, budget=OperationBudget(account="a"))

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
    assert "mutate" not in adapter.calls
    assert "subgraph" not in adapter.calls


async def test_replay_returns_the_recorded_result_without_adapter_calls() -> None:
    boundary, adapter = await _graph()
    runner, _ = _runner(boundary)
    envelope = _read(("a",), max_depth=2, direction="both")

    first = await runner.run(envelope)
    calls = list(adapter.calls)
    await boundary.mutate(GraphMutation.delete_edge("e-ab"))
    adapter.calls.clear()
    second = await runner.run(envelope)

    assert second.replayed is True
    assert second.value == first.value
    assert GraphReadResult.from_json(first.value.to_json()) == first.value
    assert adapter.calls == []
    assert calls


async def test_different_inputs_under_the_same_key_refuse_replay() -> None:
    boundary, _ = await _graph()
    runner, _ = _runner(boundary)
    await runner.run(_read(("a",)))

    with pytest.raises(OperationReplayError):
        await runner.run(_read(("b",)))


async def test_unauthorized_scope_is_refused_before_any_adapter_call() -> None:
    boundary, adapter = await _graph()
    runner, journal = _runner(boundary)
    envelope = _read(auth_scope="tenant-b")

    with pytest.raises(OperationAuthorizationError):
        await runner.run(envelope)

    kinds = [event["kind"] for event in await journal.read(envelope.idempotency_key)]
    assert kinds == [EVENT_AUTHORIZATION_DENIED]
    assert adapter.calls == []


async def test_inactive_run_is_refused_when_the_runner_has_an_active_run() -> None:
    boundary, adapter = await _graph()
    runner, _ = _runner(boundary, active_run_id="run-live")

    with pytest.raises(OperationAuthorizationError, match="not the active run"):
        await runner.run(_read(run_id="run-other"))
    assert adapter.calls == []

    value = _value(await runner.run(_read(run_id="run-live")))
    assert [node.node_id for node in value.nodes] == ["a"]


async def test_graph_mismatch_is_refused_before_any_adapter_call() -> None:
    boundary, adapter = await _graph()
    runner, journal = _runner(boundary)
    envelope = _read(graph_id="other")

    with pytest.raises(OperationGraphMismatchError):
        await runner.run(envelope)

    kinds = [event["kind"] for event in await journal.read(envelope.idempotency_key)]
    assert kinds == [EVENT_GRAPH_MISMATCH]
    assert adapter.calls == []


@pytest.mark.parametrize("capability", ["query", "pagination"])
async def test_missing_capability_fails_closed_before_started(capability: str) -> None:
    boundary, adapter = await _graph(
        capabilities=replace(GraphCapabilities.full(), **{capability: False})
    )
    runner, journal = _runner(boundary)
    envelope = _read()

    with pytest.raises(OperationCapabilityError) as caught:
        await runner.run(envelope)

    assert caught.value.capability == capability
    kinds = [event["kind"] for event in await journal.read(envelope.idempotency_key)]
    assert kinds == [EVENT_CAPABILITY_MISMATCH]
    assert adapter.calls == []


async def test_runs_on_an_adapter_without_traverse_paths_or_subgraph() -> None:
    """The Traverse host adapter advertises only query/mutate/pagination/snapshot."""

    boundary, adapter = await _graph(
        capabilities=GraphCapabilities(
            query=True, mutate=True, snapshot=True, pagination=True
        )
    )
    runner, _ = _runner(boundary)

    value = _value(await runner.run(_read(("b",), max_depth=1, direction="both")))

    assert [node.node_id for node in value.nodes] == ["b", "a", "c", "e"]
    assert set(adapter.calls) == {"query_nodes", "query_edges"}


async def test_an_adapter_that_ignores_the_id_filter_cannot_widen_the_result() -> None:
    class IgnoresIds(CountingAdapter):
        async def query_nodes(self, pattern: Any, **kwargs: Any) -> Any:
            return await super().query_nodes(replace(pattern, ids=frozenset()), **kwargs)

    adapter = IgnoresIds()
    boundary = GraphBoundary(adapter)
    await boundary.open_graph("research")
    await boundary.mutate(
        GraphMutation.upsert_node(NodeRecord(node_id="a")),
        GraphMutation.upsert_node(NodeRecord(node_id="b")),
    )
    runner, _ = _runner(boundary)

    value = _value(await runner.run(_read(("a",))))

    assert [node.node_id for node in value.nodes] == ["a"]


async def test_budget_is_required_on_both_sides_and_refusal_precedes_adapter() -> None:
    boundary, adapter = await _graph()
    budget, _ = _budget(allocated=5, reserve=10)
    runner, journal = _runner(boundary, budget=budget)

    with pytest.raises(OperationBudgetRefused):
        await runner.run(_read(invocation_id="no-envelope-budget"))
    envelope = _read(budget=OperationBudget(account="a"))
    with pytest.raises(BudgetError):
        await runner.run(envelope)

    kinds = [event["kind"] for event in await journal.read(envelope.idempotency_key)]
    assert EVENT_BUDGET_REFUSED in kinds
    assert EVENT_STARTED not in kinds
    assert adapter.calls == []


async def test_edge_to_an_unknown_node_fails_closed() -> None:
    class DanglingAdapter(CountingAdapter):
        async def query_edges(self, pattern: Any, **kwargs: Any) -> Any:
            page = await super().query_edges(pattern, **kwargs)
            dangling = _edge("e-zz", "a", "nowhere")
            return replace(page, items=(*page.items, dangling))

    adapter = DanglingAdapter()
    boundary = GraphBoundary(adapter)
    await boundary.open_graph("research")
    await boundary.mutate(GraphMutation.upsert_node(NodeRecord(node_id="a")))
    runner, journal = _runner(boundary)
    envelope = _read(("a",), max_depth=1)

    with pytest.raises(OperationAdapterError, match="unknown nodes"):
        await runner.run(envelope)

    kinds = [event["kind"] for event in await journal.read(envelope.idempotency_key)]
    assert EVENT_RESULT not in kinds


def test_inputs_fail_closed() -> None:
    with pytest.raises(OperationInputError, match="at least one"):
        GraphReadInputs(graph_id="research", start_ids=())
    with pytest.raises(OperationInputError, match="at most"):
        GraphReadInputs(
            graph_id="research",
            start_ids=tuple(f"n{i}" for i in range(MAX_READ_STARTS + 1)),
        )
    with pytest.raises(OperationInputError, match="sequence of strings"):
        GraphReadInputs(graph_id="research", start_ids="a")  # type: ignore[arg-type]
    for depth in (-1, MAX_READ_DEPTH + 1, True):
        with pytest.raises(OperationInputError):
            GraphReadInputs(graph_id="research", start_ids=("a",), max_depth=depth)  # type: ignore[arg-type]
    with pytest.raises(OperationInputError, match="direction"):
        GraphReadInputs(graph_id="research", start_ids=("a",), direction="sideways")
    for field_name in ("limit", "edge_limit"):
        for bad in (0, MAX_LIMIT + 1):
            with pytest.raises(OperationInputError, match=field_name):
                GraphReadInputs(graph_id="research", start_ids=("a",), **{field_name: bad})
    with pytest.raises(OperationInputError, match="unknown fields"):
        GraphReadInputs.from_json(
            {"graph_id": "research", "start_ids": ["a"], "cypher": "MATCH (n)"}
        )
    with pytest.raises(OperationInputError, match="missing fields"):
        GraphReadInputs.from_json({"graph_id": "research"})
    parsed = GraphReadInputs.from_json({"graph_id": "research", "start_ids": ["b", "a", "a"]})
    assert parsed.start_ids == ("a", "b")
    assert parsed.to_json() == {
        "graph_id": "research",
        "start_ids": ["a", "b"],
        "max_depth": 0,
        "direction": "out",
        "edge_kinds": [],
        "limit": 100,
        "edge_limit": MAX_LIMIT,
    }


def test_result_contract_rejects_inconsistent_records() -> None:
    base = {
        "graph_id": "research",
        "start_ids": ["a"],
        "max_depth": 1,
        "direction": "out",
        "edge_kinds": [],
        "nodes": [
            {"id": "a", "kinds": [], "properties": {}, "depth": 0},
            {"id": "b", "kinds": [], "properties": {}, "depth": 1},
        ],
        "edges": [{"id": "e", "source": "a", "target": "b", "kind": "k", "properties": {}}],
        "missing": [],
        "truncated": False,
        "pages": 2,
    }
    assert GraphReadResult.from_json(base).to_json() == base

    bad_variants = [
        {**base, "edges": [{**base["edges"][0], "target": "z"}]},
        {**base, "nodes": list(reversed(base["nodes"]))},
        {**base, "nodes": [{**base["nodes"][0], "depth": 1}, base["nodes"][1]]},
        {**base, "nodes": [base["nodes"][0], {**base["nodes"][1], "depth": 2}]},
        {**base, "missing": ["a"]},
        {**base, "nodes": [], "edges": []},
        {**base, "surprise": 1},
        {**base, "truncated": "no"},
    ]
    for variant in bad_variants:
        with pytest.raises(OperationInputError):
            GraphReadResult.from_json(variant)


def test_graph_read_imports_no_graph_backend() -> None:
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
