"""Generic graph boundary: records, patterns, cursors, capabilities, events."""

from __future__ import annotations

import ast
from dataclasses import replace
from pathlib import Path

import pytest

from swe.graph_boundary import (
    MAX_DEPTH,
    MAX_LIMIT,
    EdgePattern,
    EdgeRecord,
    ExecutionEvent,
    FactEdge,
    FactSearch,
    GraphAdapter,
    GraphBoundary,
    GraphBoundaryError,
    GraphCapabilities,
    GraphCursorError,
    GraphLimitError,
    GraphMutation,
    GraphNotFoundError,
    GraphProvenanceError,
    InMemoryGraphAdapter,
    MemoryExecutionEventSink,
    NodePattern,
    NodeRecord,
    PropertyFilter,
    ProvenanceEnvelope,
    UnsupportedCapabilityError,
    search_facts,
)


def _node(node_id: str, *kinds: str, **properties: object) -> NodeRecord:
    return NodeRecord(node_id=node_id, kinds=kinds, properties=properties)


def _edge(
    edge_id: str, source: str, target: str, kind: str = "RELATED", **properties: object
) -> EdgeRecord:
    return EdgeRecord(
        edge_id=edge_id,
        source_id=source,
        target_id=target,
        kind=kind,
        properties=properties,
    )


async def _seeded_boundary(
    *,
    capabilities: GraphCapabilities | None = None,
    events: MemoryExecutionEventSink | None = None,
    require_provenance: bool = False,
) -> tuple[GraphBoundary, InMemoryGraphAdapter]:
    adapter = InMemoryGraphAdapter(capabilities=capabilities)
    boundary = GraphBoundary(adapter, events=events, require_provenance=require_provenance)
    await boundary.open_graph("research")
    await boundary.mutate(
        GraphMutation.upsert_node(_node("doc", "Document", title="Contract", year=2024)),
        GraphMutation.upsert_node(_node("unit1", "TextUnit", text="Acme in Oslo", position=1)),
        GraphMutation.upsert_node(_node("unit2", "TextUnit", text="Beta in Oslo", position=2)),
        GraphMutation.upsert_node(_node("place", "Place", name="Oslo")),
        GraphMutation.upsert_edge(_edge("contains1", "doc", "unit1", "CONTAINS")),
        GraphMutation.upsert_edge(_edge("contains2", "doc", "unit2", "CONTAINS")),
        GraphMutation.upsert_edge(_edge("mentions1", "unit1", "place", "MENTIONS", span="Oslo")),
        GraphMutation.upsert_edge(_edge("mentions2", "unit2", "place", "MENTIONS", span="Oslo")),
    )
    return boundary, adapter


def test_node_and_edge_records_are_generic_and_immutable() -> None:
    source = {"nested": {"values": [1, 2]}, "arbitrary": True}
    node = NodeRecord(
        "n1",
        ("Thing", "Document"),
        source,
    )
    edge = EdgeRecord("e1", "n1", "n2", "ANY_KIND", {"weight": 0.5})

    assert node.node_id == "n1"
    assert node.kinds == ("Document", "Thing")
    assert node.properties["nested"] == {"values": (1, 2)}
    assert edge.kind == "ANY_KIND"
    assert edge.properties["weight"] == 0.5
    with pytest.raises(TypeError):
        node.properties["new"] = 1  # type: ignore[index]
    with pytest.raises(TypeError):
        node.properties["nested"]["new"] = 1  # type: ignore[index]
    with pytest.raises(TypeError):
        node.properties["nested"]["values"][0] = 3  # type: ignore[index]

    # Mutating the caller's nested containers cannot change the stored record.
    source["nested"]["values"].append(3)
    assert node.properties["nested"] == {"values": (1, 2)}


def test_declarative_filters_match_properties() -> None:
    node = _node("n1", "Document", year=2024, title="Alpha contract", tags=["a", "b"])

    assert NodePattern(kinds=frozenset({"Document"})).matches(node)
    assert NodePattern(properties=(PropertyFilter("year", "gte", 2024),)).matches(node)
    assert NodePattern(properties=(PropertyFilter("title", "prefix", "Alpha"),)).matches(node)
    assert NodePattern(properties=(PropertyFilter("tags", "contains", "b"),)).matches(node)
    assert NodePattern(properties=(PropertyFilter("missing", "exists", False),)).matches(node)
    assert not NodePattern(properties=(PropertyFilter("year", "lt", 2024),)).matches(node)
    assert not NodePattern(properties=(PropertyFilter("missing", "ne", 1),)).matches(node)
    assert not NodePattern(kinds=frozenset({"Place"})).matches(node)

    with pytest.raises(GraphBoundaryError, match="unsupported property filter"):
        PropertyFilter("year", "regex", ".*")


async def test_query_nodes_filters_orders_and_paginates_opaque_cursor() -> None:
    adapter = InMemoryGraphAdapter()
    boundary = GraphBoundary(adapter)
    await boundary.open_graph("g")
    await boundary.mutate(
        *[GraphMutation.upsert_node(_node(f"d{index}", "Document", year=2024)) for index in range(3)]
    )
    await boundary.mutate(GraphMutation.upsert_node(_node("other", "Place", year=2023)))

    pattern = NodePattern(
        kinds=frozenset({"Document"}),
        properties=(PropertyFilter("year", "eq", 2024),),
    )
    first = await boundary.query_nodes(pattern, limit=2)
    assert [node.node_id for node in first.items] == ["d0", "d1"]
    assert first.next_cursor is not None
    assert not first.next_cursor.startswith("{")
    assert len(first.next_cursor) < 4_096

    second = await boundary.query_nodes(pattern, limit=2, cursor=first.next_cursor)
    assert [node.node_id for node in second.items] == ["d2"]
    assert second.next_cursor is None
    assert first.snapshot_version and first.snapshot_version == second.snapshot_version

    # Replaying the same continuation is deterministic.
    replay = await boundary.query_nodes(pattern, limit=2, cursor=first.next_cursor)
    assert replay == second


async def test_cursor_is_rejected_for_another_query_or_when_tampered() -> None:
    boundary, _ = await _seeded_boundary()
    page = await boundary.query_nodes(NodePattern(), limit=1)
    assert page.next_cursor is not None

    with pytest.raises(GraphCursorError, match="does not belong"):
        await boundary.query_edges(EdgePattern(), limit=1, cursor=page.next_cursor)

    tampered = ("A" if page.next_cursor[0] != "A" else "B") + page.next_cursor[1:]
    with pytest.raises(GraphCursorError):
        await boundary.query_nodes(NodePattern(), limit=1, cursor=tampered)

    with pytest.raises(GraphCursorError, match="malformed"):
        await boundary.query_nodes(NodePattern(), limit=1, cursor="not-base64!")


async def test_query_edges_filters_and_orders_by_edge_id() -> None:
    boundary, adapter = await _seeded_boundary()
    page = await boundary.query_edges(EdgePattern(kinds=frozenset({"MENTIONS"})), limit=10)
    assert [(edge.source_id, edge.target_id) for edge in page.items] == [
        ("unit1", "place"),
        ("unit2", "place"),
    ]
    assert page.next_cursor is None
    assert page.snapshot_version

    outgoing = await boundary.query_edges(EdgePattern(source_id="doc"), limit=10)
    assert [edge.edge_id for edge in outgoing.items] == ["contains1", "contains2"]

    await boundary.mutate(
        GraphMutation.upsert_edge(_edge("e-z", "doc", "place", "MENTIONS")),
        GraphMutation.upsert_edge(_edge("e-a", "doc", "unit1", "MENTIONS")),
    )
    mixed = await boundary.query_edges(EdgePattern(source_id="doc"), limit=10)
    assert [edge.edge_id for edge in mixed.items] == [
        "contains1",
        "contains2",
        "e-a",
        "e-z",
    ]
    later = await boundary.query_edges(EdgePattern(source_id="doc"), limit=10)
    assert later.snapshot_version != page.snapshot_version
    assert later.snapshot_version == mixed.snapshot_version
    del adapter


async def test_traversal_is_deterministic_bounded_and_paged() -> None:
    boundary, _ = await _seeded_boundary()
    edge_pattern = EdgePattern(kinds=frozenset({"CONTAINS", "MENTIONS"}))
    paths = await boundary.traverse(("doc",), edge_pattern, max_depth=2, limit=100)
    assert [path.node_ids for path in paths.items] == [
        ("doc",),
        ("doc", "unit1"),
        ("doc", "unit2"),
        ("doc", "unit1", "place"),
        ("doc", "unit2", "place"),
    ]

    first = await boundary.traverse(("doc",), edge_pattern, max_depth=2, limit=2)
    assert [path.node_ids for path in first.items] == [("doc",), ("doc", "unit1")]
    second = await boundary.traverse(
        ("doc",), edge_pattern, max_depth=2, limit=2, cursor=first.next_cursor
    )
    assert [path.node_ids for path in second.items] == [
        ("doc", "unit2"),
        ("doc", "unit1", "place"),
    ]

    with pytest.raises(GraphLimitError):
        await boundary.traverse(("doc",), max_depth=MAX_DEPTH + 1)


async def test_paths_returns_only_target_paths_without_prefixes() -> None:
    boundary, _ = await _seeded_boundary()
    edge_pattern = EdgePattern(kinds=frozenset({"CONTAINS", "MENTIONS"}))
    paths = await boundary.paths("doc", "place", edge_pattern, max_depth=3, limit=10)
    assert [path.node_ids for path in paths.items] == [
        ("doc", "unit1", "place"),
        ("doc", "unit2", "place"),
    ]

    missing = await boundary.paths("place", "doc", edge_pattern, max_depth=3, limit=10)
    assert missing.items == ()


async def test_node_pattern_filters_results_not_explicit_anchors() -> None:
    boundary, _ = await _seeded_boundary()
    edge_pattern = EdgePattern(kinds=frozenset({"CONTAINS", "MENTIONS"}))

    # A non-matching Document seed is still traversed, and non-matching
    # TextUnit intermediates do not prune the search to Place nodes.
    traversed = await boundary.traverse(
        ("doc",), edge_pattern, NodePattern(kinds=frozenset({"Place"})), max_depth=3, limit=10
    )
    assert [path.node_ids for path in traversed.items] == [
        ("doc", "unit1", "place"),
        ("doc", "unit2", "place"),
    ]

    # Source and target anchors are exempt; only internal nodes must match.
    through_units = await boundary.paths(
        "doc",
        "place",
        edge_pattern,
        NodePattern(kinds=frozenset({"TextUnit"})),
        max_depth=3,
        limit=10,
    )
    assert [path.node_ids for path in through_units.items] == [
        ("doc", "unit1", "place"),
        ("doc", "unit2", "place"),
    ]
    assert (
        await boundary.paths(
            "doc",
            "place",
            edge_pattern,
            NodePattern(kinds=frozenset({"Document"})),
            max_depth=3,
            limit=10,
        )
    ).items == ()

    # A non-matching seed is traversed but is not included in the subgraph.
    included = await boundary.subgraph(
        ("doc",), edge_pattern, NodePattern(kinds=frozenset({"Place"})), max_depth=3, limit=10
    )
    assert [node.node_id for node in included.nodes] == ["place"]
    assert included.edges == ()


async def test_subgraph_pages_nodes_and_returns_induced_edges() -> None:
    boundary, _ = await _seeded_boundary()
    edge_pattern = EdgePattern(kinds=frozenset({"CONTAINS", "MENTIONS"}))
    first = await boundary.subgraph(("doc",), edge_pattern, max_depth=2, limit=3)
    assert [node.node_id for node in first.nodes] == ["doc", "place", "unit1"]
    assert [edge.edge_id for edge in first.edges] == [
        "contains1",
        "contains2",
        "mentions1",
        "mentions2",
    ]
    assert first.next_cursor is not None

    second = await boundary.subgraph(
        ("doc",), edge_pattern, max_depth=2, limit=3, cursor=first.next_cursor
    )
    assert [node.node_id for node in second.nodes] == ["unit2"]
    # Edges are returned for the complete selected subgraph on every page.
    assert [edge.edge_id for edge in second.edges] == [
        "contains1",
        "contains2",
        "mentions1",
        "mentions2",
    ]
    assert second.next_cursor is None


async def test_paginated_subgraph_never_drops_cross_page_edges() -> None:
    boundary, _ = await _seeded_boundary()
    edge_pattern = EdgePattern(kinds=frozenset({"CONTAINS", "MENTIONS"}))
    first = await boundary.subgraph(("doc",), edge_pattern, max_depth=3, limit=2)
    second = await boundary.subgraph(
        ("doc",), edge_pattern, max_depth=3, limit=2, cursor=first.next_cursor
    )

    assert [node.node_id for node in first.nodes] == ["doc", "place"]
    assert [node.node_id for node in second.nodes] == ["unit1", "unit2"]
    expected = {"contains1", "contains2", "mentions1", "mentions2"}
    assert {edge.edge_id for edge in first.edges} == expected
    assert {edge.edge_id for edge in second.edges} == expected
    # Unioning both pages reconstructs the induced subgraph without loss.
    assert {edge.edge_id for edge in first.edges + second.edges} == expected


async def test_capability_gate_fails_closed_in_boundary_and_adapter() -> None:
    capabilities = GraphCapabilities(query=True, pagination=True)
    adapter = InMemoryGraphAdapter(capabilities=capabilities)
    boundary = GraphBoundary(adapter)
    await boundary.open_graph("g")

    with pytest.raises(UnsupportedCapabilityError) as boundary_error:
        await boundary.traverse(("n1",))
    assert boundary_error.value.capability == "traverse"
    assert boundary_error.value.adapter == "memory"

    with pytest.raises(UnsupportedCapabilityError):
        await adapter.mutate(())
    with pytest.raises(UnsupportedCapabilityError):
        await boundary.snapshot()


async def test_missing_pagination_fails_closed_instead_of_truncating() -> None:
    adapter = InMemoryGraphAdapter(capabilities=GraphCapabilities(query=True, mutate=True))
    boundary = GraphBoundary(adapter)
    await boundary.open_graph("g")
    await adapter.mutate(
        (
            GraphMutation.upsert_node(_node("a")),
            GraphMutation.upsert_node(_node("b")),
            GraphMutation.upsert_node(_node("c")),
        )
    )

    page = await boundary.query_nodes(limit=3)
    assert [node.node_id for node in page.items] == ["a", "b", "c"]
    assert page.next_cursor is None

    with pytest.raises(UnsupportedCapabilityError) as error:
        await boundary.query_nodes(limit=2)
    assert error.value.capability == "pagination"

    with pytest.raises(UnsupportedCapabilityError):
        await boundary.query_nodes(limit=3, cursor="anything")


async def test_mutation_snapshot_and_delete_cascade() -> None:
    boundary, _ = await _seeded_boundary()
    before = await boundary.snapshot()
    assert before.version == 1
    assert len(before.nodes) == 4
    assert len(before.edges) == 4
    assert before.fingerprint == (await boundary.snapshot()).fingerprint

    result = await boundary.mutate(GraphMutation.delete_node("doc"))
    assert result.applied == 1
    assert result.version == 2
    after = await boundary.snapshot()
    assert [edge.edge_id for edge in after.edges] == ["mentions1", "mentions2"]

    with pytest.raises(GraphNotFoundError):
        await boundary.mutate(GraphMutation.delete_node("doc"))
    with pytest.raises(GraphNotFoundError):
        await boundary.mutate(GraphMutation.upsert_edge(_edge("dangling", "missing", "place")))
    with pytest.raises(GraphNotFoundError):
        await boundary.mutate(GraphMutation.delete_edge("missing"))

    await boundary.mutate(
        GraphMutation.upsert_node(_node("tmp")),
        GraphMutation.upsert_edge(_edge("tmp-edge", "unit1", "tmp")),
        GraphMutation.delete_node("tmp"),
    )
    assert "tmp" not in {node.node_id for node in (await boundary.snapshot()).nodes}


async def test_provenance_envelope_validation_and_required_hook() -> None:
    envelope = ProvenanceEnvelope(
        source_uri="s3://corpus/contracts/1.pdf",
        locator="page=2;char=10-40",
        content_sha256="a" * 64,
        media_type="application/pdf",
    )
    envelope.validate()

    with pytest.raises(GraphProvenanceError, match="content_sha256"):
        ProvenanceEnvelope("s3://corpus/1.pdf", "page=1", content_sha256="ABC").validate()
    with pytest.raises(GraphProvenanceError, match="source_uri"):
        ProvenanceEnvelope("", "page=1").validate()
    with pytest.raises(GraphProvenanceError, match="locator"):
        ProvenanceEnvelope("s3://corpus/1.pdf", "").validate()

    seen: list[ProvenanceEnvelope] = []

    class Validator:
        def validate(self, candidate: ProvenanceEnvelope) -> None:
            seen.append(candidate)

    adapter = InMemoryGraphAdapter()
    boundary = GraphBoundary(adapter, provenance_validator=Validator(), require_provenance=True)
    await boundary.open_graph("g")
    with pytest.raises(GraphProvenanceError, match="required"):
        await boundary.mutate(GraphMutation.upsert_node(_node("a")))
    await boundary.mutate(GraphMutation.upsert_node(_node("a")), provenance=envelope)
    assert seen == [envelope]
    assert adapter.provenance_log == [envelope]

    no_provenance = GraphBoundary(
        InMemoryGraphAdapter(capabilities=replace(GraphCapabilities.full(), provenance=False)),
        require_provenance=True,
    )
    await no_provenance.open_graph("g")
    with pytest.raises(UnsupportedCapabilityError, match="provenance"):
        await no_provenance.mutate(GraphMutation.upsert_node(_node("a")), provenance=envelope)

    # Supplying an envelope fails closed even when provenance is optional, and
    # the reference adapter neither accepts nor logs unsupported provenance.
    optional_adapter = InMemoryGraphAdapter(
        capabilities=replace(GraphCapabilities.full(), provenance=False)
    )
    optional = GraphBoundary(optional_adapter)  # require_provenance defaults to False
    await optional.open_graph("g")
    with pytest.raises(UnsupportedCapabilityError, match="provenance"):
        await optional.mutate(GraphMutation.upsert_node(_node("a")), provenance=envelope)
    assert optional_adapter.provenance_log == []
    with pytest.raises(UnsupportedCapabilityError, match="provenance"):
        await optional_adapter.mutate(
            (GraphMutation.upsert_node(_node("a")),), provenance=envelope
        )
    assert optional_adapter.provenance_log == []
    assert (await optional.snapshot()).nodes == ()


async def test_fact_projection_is_optional_and_search_is_deterministic() -> None:
    boundary, _ = await _seeded_boundary()
    generic = await boundary.query_edges(EdgePattern(kinds=frozenset({"MENTIONS"})), limit=10)
    facts = [FactEdge.from_edge(edge, confidence=0.8) for edge in generic.items]

    assert generic.items[0].kind == "MENTIONS"  # the generic graph remains the source
    assert facts[0].predicate == "MENTIONS"
    assert facts[0].to_edge().kind == "MENTIONS"

    search = FactSearch(text="Oslo", min_confidence=0.5, limit=1)
    assert [fact.fact_id for fact in search_facts(facts, search)] == ["mentions1"]
    assert search_facts(facts, FactSearch(predicates=frozenset({"OTHER"}))) == ()


async def test_events_cover_open_query_mutation_snapshot_and_failures() -> None:
    sink = MemoryExecutionEventSink()
    boundary, _ = await _seeded_boundary(events=sink)
    await boundary.query_nodes(limit=2)
    await boundary.mutate(GraphMutation.upsert_node(_node("new")))
    await boundary.snapshot()
    with pytest.raises(GraphCursorError):
        await boundary.query_nodes(limit=1, cursor="bad!")

    assert [event.sequence for event in sink.events] == list(range(len(sink.events)))
    assert [event.kind for event in sink.events] == [
        "open",
        "mutation",
        "query",
        "mutation",
        "snapshot",
        "query",
    ]
    failed = sink.events[-1]
    assert failed.ok is False
    assert failed.error is not None and "GraphCursorError" in failed.error
    assert all(isinstance(event, ExecutionEvent) for event in sink.events)


@pytest.mark.parametrize("limit", [0, -1, True, MAX_LIMIT + 1])
async def test_limits_are_bounded(limit: object) -> None:
    boundary, _ = await _seeded_boundary()
    with pytest.raises(GraphLimitError):
        await boundary.query_nodes(limit=limit)  # type: ignore[arg-type]
    with pytest.raises(GraphLimitError):
        FactSearch(limit=limit)  # type: ignore[arg-type]


async def test_reference_adapter_satisfies_protocol() -> None:
    adapter = InMemoryGraphAdapter()
    assert isinstance(adapter, GraphAdapter)
    session = await adapter.open("g")
    assert session.capabilities == replace(
        GraphCapabilities.full(), coherent_edge_snapshot=True
    )
    assert session.version == 0


def test_core_does_not_import_a_graph_backend() -> None:
    source = Path(__file__).parents[1] / "swe" / "graph_boundary.py"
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


async def test_node_pattern_ids_is_a_point_lookup_filter() -> None:
    adapter = InMemoryGraphAdapter()
    boundary = GraphBoundary(adapter)
    await boundary.open_graph("g")
    await boundary.mutate(
        *[GraphMutation.upsert_node(_node(f"d{index}", "Document")) for index in range(4)]
    )

    page = await boundary.query_nodes(
        NodePattern(ids=frozenset({"d3", "d1", "ghost"})), limit=1
    )
    assert [node.node_id for node in page.items] == ["d1"]
    assert page.next_cursor is not None
    rest = await boundary.query_nodes(
        NodePattern(ids=frozenset({"d3", "d1", "ghost"})), limit=1, cursor=page.next_cursor
    )
    assert [node.node_id for node in rest.items] == ["d3"]
    assert rest.next_cursor is None

    # A cursor is bound to its id set.
    with pytest.raises(GraphCursorError):
        await boundary.query_nodes(
            NodePattern(ids=frozenset({"d1", "d2"})), limit=1, cursor=page.next_cursor
        )
    # ``ids`` combines with the other filters; empty means any id.
    assert NodePattern(ids=frozenset({"d1"}), kinds=frozenset({"Place"})).matches(
        _node("d1", "Document")
    ) is False
    assert NodePattern().matches(_node("anything")) is True
    with pytest.raises(GraphBoundaryError):
        NodePattern(ids="d1")  # type: ignore[arg-type]
    with pytest.raises(GraphBoundaryError):
        NodePattern(ids=frozenset({""}))
