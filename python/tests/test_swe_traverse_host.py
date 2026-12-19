"""Traverse 0.9.2 host lifecycle and generic graph mapping.

The vendor binary is optional.  Tests that need it skip when it is absent;
the startup-cleanup test uses a tiny local stand-in and always runs.  All
traffic is loopback HTTP against the ephemeral in-memory server, so there are
no paid calls.
"""

from __future__ import annotations

import os
import shlex
import socket
import uuid
from pathlib import Path
from typing import Any

import pytest

from swe.graph_boundary import (
    EdgePattern,
    EdgeRecord,
    GraphAdapter,
    GraphBoundary,
    GraphCapabilities,
    GraphCursorError,
    GraphMutation,
    GraphNotFoundError,
    NodePattern,
    NodeRecord,
    PropertyFilter,
    UnsupportedCapabilityError,
)
from swe.traverse_host import (
    SERVER_VERSION,
    TraverseAdapterError,
    TraverseBinaryNotFound,
    TraverseClient,
    TraverseGraphAdapter,
    TraverseHTTPError,
    TraverseQueryError,
    TraverseServer,
    TraverseStartupError,
    find_traverse_server,
)

SERVER_BINARY = find_traverse_server()
requires_server = pytest.mark.skipif(
    SERVER_BINARY is None,
    reason="traverse-server 0.9.2 vendor binary is not installed",
)


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _pid_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def _port_open(port: int) -> bool:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.settimeout(0.2)
        return sock.connect_ex(("127.0.0.1", port)) == 0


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


@pytest.fixture(scope="module")
def server() -> TraverseServer:
    if SERVER_BINARY is None:
        pytest.skip("traverse-server 0.9.2 vendor binary is not installed")
    with TraverseServer(binary=SERVER_BINARY, readiness_timeout=20.0) as running:
        yield running


async def _seeded_boundary(
    server: TraverseServer, graph_id: str
) -> tuple[GraphBoundary, TraverseGraphAdapter]:
    adapter = TraverseGraphAdapter(server.client)
    boundary = GraphBoundary(adapter)
    await boundary.open_graph(graph_id)
    await boundary.mutate(
        GraphMutation.upsert_node(
            _node("doc", "Document", title="Alpha", year=2024, tags=["a", "b"])
        ),
        GraphMutation.upsert_node(
            _node("unit1", "TextUnit", text="Acme in Oslo", position=1)
        ),
        GraphMutation.upsert_node(
            _node("unit2", "TextUnit", text="Beta in Oslo", position=2)
        ),
        GraphMutation.upsert_node(_node("place", "Place", name="Oslo")),
        GraphMutation.upsert_edge(_edge("contains1", "doc", "unit1", "CONTAINS")),
        GraphMutation.upsert_edge(_edge("contains2", "doc", "unit2", "CONTAINS")),
        GraphMutation.upsert_edge(
            _edge("mentions1", "unit1", "place", "MENTIONS", span="Oslo")
        ),
        GraphMutation.upsert_edge(
            _edge("mentions2", "unit2", "place", "MENTIONS", span="Oslo")
        ),
    )
    return boundary, adapter


@requires_server
def test_real_server_lifecycle_and_clean_stop() -> None:
    server = TraverseServer(binary=SERVER_BINARY, readiness_timeout=20.0)
    assert server.process is None
    server.start()
    process = server.process
    assert process is not None
    pid = process.pid
    try:
        assert server.http_port != server.bolt_port
        assert server.http_port != server.grpc_port
        assert server.bolt_port != server.grpc_port
        assert _port_open(server.http_port)
        health = server.health()
        assert health["status"] == "ok"
        assert health["version"] == SERVER_VERSION
        assert health["databases"][0]["name"] == "traverse"
        assert server.client.query("RETURN 1 AS n")["rows"] == [[1]]
        arguments = list(server.process.args)
        assert "--data" not in arguments
        assert arguments[arguments.index("--api-key") + 1] == server.api_key
    finally:
        server.stop()
    assert server.process is None
    assert not _pid_alive(pid)
    assert not _port_open(server.http_port)
    server.stop()  # idempotent


@requires_server
def test_context_manager_reaps_child_on_exception() -> None:
    pid = 0
    with pytest.raises(RuntimeError, match="boom"):
        with TraverseServer(binary=SERVER_BINARY, readiness_timeout=20.0) as server:
            assert server.process is not None
            pid = server.process.pid
            assert _port_open(server.http_port)
            raise RuntimeError("boom")
    assert pid
    assert not _pid_alive(pid)
    assert not _port_open(server.http_port)


@pytest.mark.skipif(os.name != "posix", reason="POSIX shell stand-in")
def test_unready_server_is_reaped_and_startup_is_typed(tmp_path: Path) -> None:
    script = tmp_path / "fake-traverse-server"
    pid_file = Path(f"{script}.pid")
    script.write_text(
        "#!/bin/sh\n"
        "echo boot\n"
        f"echo $$ > {shlex.quote(str(pid_file))}\n"
        "exec sleep 60\n",
        encoding="utf-8",
    )
    script.chmod(0o755)

    server = TraverseServer(
        binary=script,
        readiness_timeout=1.0,
        stop_timeout=2.0,
    )
    with pytest.raises(TraverseStartupError, match="did not become ready") as error:
        server.start()
    assert "boot" in str(error.value)
    assert server.process is None
    assert pid_file.exists()
    pid = int(pid_file.read_text(encoding="utf-8").strip())
    assert not _pid_alive(pid)
    server.stop()


def test_missing_binary_is_a_typed_error(tmp_path: Path) -> None:
    server = TraverseServer(binary=tmp_path / "missing-traverse-server")
    with pytest.raises(TraverseBinaryNotFound):
        server.start()
    assert server.process is None


@requires_server
def test_explicit_port_and_api_key_are_honored() -> None:
    port = _free_port()
    key = "tvs_" + "a" * 32
    with TraverseServer(binary=SERVER_BINARY, http_port=port, api_key=key) as server:
        assert server.http_port == port
        assert server.api_key == key
        assert _port_open(port)
        arguments = list(server.process.args)
        assert arguments[arguments.index("--api-key") + 1] == key
        assert "--data" not in arguments


def test_http_and_query_errors_are_typed(server: TraverseServer) -> None:
    with pytest.raises(TraverseQueryError):
        server.client.query("THIS IS NOT CYPHER")
    dead = TraverseClient(
        f"http://127.0.0.1:{_free_port()}",
        "tvs_" + "b" * 32,
        timeout=0.5,
    )
    with pytest.raises(TraverseHTTPError):
        dead.health()


def test_malformed_result_row_is_typed(
    server: TraverseServer, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        server.client,
        "query",
        lambda *args, **kwargs: {"columns": ["n"], "rows": ["bad-row"]},
    )
    with pytest.raises(TraverseQueryError):
        server.client.rows("RETURN 1 AS n")


async def test_adapter_maps_query_edges_cursors_snapshot_and_counts(
    server: TraverseServer,
) -> None:
    graph_id = f"mapping-{uuid.uuid4().hex}"
    boundary, adapter = await _seeded_boundary(server, graph_id)
    assert isinstance(adapter, GraphAdapter)
    assert adapter.capabilities == GraphCapabilities(
        query=True,
        mutate=True,
        snapshot=True,
        pagination=True,
        fulltext_index=True,
    )

    nodes = await boundary.query_nodes(
        NodePattern(
            kinds=frozenset({"Document"}),
            properties=(PropertyFilter("year", "gte", 2024),),
        ),
        limit=10,
    )
    assert [node.node_id for node in nodes.items] == ["doc"]
    assert nodes.items[0].kinds == ("Document",)
    assert dict(nodes.items[0].properties) == {
        "tags": ("a", "b"),
        "title": "Alpha",
        "year": 2024,
    }
    assert all("__swe_id" not in node.properties for node in nodes.items)

    edges = await boundary.query_edges(
        EdgePattern(kinds=frozenset({"CONTAINS"}), source_id="doc"), limit=10
    )
    assert [edge.edge_id for edge in edges.items] == ["contains1", "contains2"]
    assert edges.items[0].properties == {}

    first_nodes = await boundary.query_nodes(
        NodePattern(kinds=frozenset({"TextUnit"})), limit=1
    )
    assert [node.node_id for node in first_nodes.items] == ["unit1"]
    assert first_nodes.next_cursor is not None
    second_nodes = await boundary.query_nodes(
        NodePattern(kinds=frozenset({"TextUnit"})),
        limit=1,
        cursor=first_nodes.next_cursor,
    )
    assert [node.node_id for node in second_nodes.items] == ["unit2"]
    assert second_nodes.next_cursor is None

    first_edges = await boundary.query_edges(EdgePattern(), limit=2)
    second_edges = await boundary.query_edges(
        EdgePattern(), limit=2, cursor=first_edges.next_cursor
    )
    assert [edge.edge_id for edge in first_edges.items] == ["contains1", "contains2"]
    assert [edge.edge_id for edge in second_edges.items] == ["mentions1", "mentions2"]
    assert second_edges.next_cursor is None

    assert adapter.counts() == {"nodes": 4, "edges": 4}
    assert adapter.node_counts() == {"Document": 1, "Place": 1, "TextUnit": 2}
    assert adapter.edge_counts() == {"CONTAINS": 2, "MENTIONS": 2}
    assert server.client.count_nodes(label="TextUnit", graph_id=graph_id) == 2
    assert server.client.count_edges(kind="MENTIONS", graph_id=graph_id) == 2

    snapshot = await boundary.snapshot()
    assert snapshot.graph_id == graph_id
    assert snapshot.version == 1
    assert [node.node_id for node in snapshot.nodes] == [
        "doc",
        "place",
        "unit1",
        "unit2",
    ]
    assert [edge.edge_id for edge in snapshot.edges] == [
        "contains1",
        "contains2",
        "mentions1",
        "mentions2",
    ]


async def test_property_filters_map_to_cypher(server: TraverseServer) -> None:
    graph_id = f"filters-{uuid.uuid4().hex}"
    boundary, _ = await _seeded_boundary(server, graph_id)

    async def ids(pattern: NodePattern) -> list[str]:
        page = await boundary.query_nodes(pattern, limit=10)
        return [node.node_id for node in page.items]

    assert await ids(NodePattern(properties=(PropertyFilter("title", "prefix", "Al"),))) == [
        "doc"
    ]
    assert await ids(NodePattern(properties=(PropertyFilter("title", "suffix", "ha"),))) == [
        "doc"
    ]
    assert await ids(NodePattern(properties=(PropertyFilter("title", "contains", "ph"),))) == [
        "doc"
    ]
    assert await ids(NodePattern(properties=(PropertyFilter("tags", "contains", "b"),))) == [
        "doc"
    ]
    assert await ids(NodePattern(properties=(PropertyFilter("year", "in", [2024, 2025]),))) == [
        "doc"
    ]
    assert await ids(NodePattern(properties=(PropertyFilter("year", "nin", [2025]),))) == [
        "doc"
    ]
    assert await ids(NodePattern(properties=(PropertyFilter("tags", "exists", True),))) == [
        "doc"
    ]
    assert await ids(
        NodePattern(properties=(PropertyFilter("missing", "exists", False),))
    ) == ["doc", "place", "unit1", "unit2"]

    assert await ids(NodePattern(ids=frozenset({"unit2", "doc", "ghost"}))) == [
        "doc",
        "unit2",
    ]


async def test_node_pattern_ids_compile_to_an_id_predicate() -> None:
    """Server-free check that ``NodePattern.ids`` reaches the Cypher query."""

    class RecordingClient:
        def __init__(self) -> None:
            self.calls: list[tuple[str, dict[str, Any]]] = []

        def rows(self, cypher: str, parameters: Any = None, **_: Any) -> list[dict[str, Any]]:
            self.calls.append((cypher, dict(parameters or {})))
            return [{"id": "doc", "kinds": [], "properties": {}}]

    client = RecordingClient()
    adapter = TraverseGraphAdapter(
        client,  # type: ignore[arg-type]
        capabilities=GraphCapabilities.full(),
    )
    assert adapter.capabilities.coherent_edge_snapshot is False
    await adapter.open("g")
    page = await adapter.query_nodes(NodePattern(ids=frozenset({"doc", "b"})))

    cypher, parameters = client.calls[-1]
    assert "n.__swe_id IN $ids" in cypher.replace("`", "")
    assert parameters["ids"] == ["b", "doc"]
    assert [node.node_id for node in page.items] == ["doc"]


async def test_capabilities_fail_closed_and_graphs_are_isolated(
    server: TraverseServer,
) -> None:
    graph_id = f"caps-{uuid.uuid4().hex}"
    boundary, adapter = await _seeded_boundary(server, graph_id)

    with pytest.raises(UnsupportedCapabilityError) as traverse_error:
        await boundary.traverse(("doc",))
    assert traverse_error.value.capability == "traverse"
    with pytest.raises(UnsupportedCapabilityError):
        await boundary.paths("doc", "place")
    with pytest.raises(UnsupportedCapabilityError):
        await boundary.subgraph(("doc",))
    with pytest.raises(UnsupportedCapabilityError):
        await adapter.traverse(("doc",), EdgePattern(), NodePattern())

    await boundary.open_graph(f"other-{uuid.uuid4().hex}")
    assert (await boundary.query_nodes(limit=10)).items == ()
    assert adapter.counts() == {"nodes": 0, "edges": 0}


async def test_cursors_are_opaque_bound_and_tamper_evident(
    server: TraverseServer,
) -> None:
    graph_id = f"cursors-{uuid.uuid4().hex}"
    boundary, _ = await _seeded_boundary(server, graph_id)
    page = await boundary.query_nodes(NodePattern(), limit=1)
    assert page.next_cursor is not None
    assert not page.next_cursor.startswith("{")
    assert len(page.next_cursor) < 4_096

    with pytest.raises(GraphCursorError, match="does not belong"):
        await boundary.query_edges(
            EdgePattern(), limit=1, cursor=page.next_cursor
        )
    tampered = ("A" if page.next_cursor[0] != "A" else "B") + page.next_cursor[1:]
    with pytest.raises(GraphCursorError):
        await boundary.query_nodes(NodePattern(), limit=1, cursor=tampered)
    with pytest.raises(GraphCursorError, match="malformed"):
        await boundary.query_nodes(NodePattern(), limit=1, cursor="not-base64!")


async def test_versions_are_per_graph(server: TraverseServer) -> None:
    first_id = f"version-a-{uuid.uuid4().hex}"
    second_id = f"version-b-{uuid.uuid4().hex}"
    adapter = TraverseGraphAdapter(server.client)
    boundary = GraphBoundary(adapter)

    first = await boundary.open_graph(first_id)
    assert first.version == 0
    result = await boundary.mutate(GraphMutation.upsert_node(_node("a1", "Thing")))
    assert result.version == 1

    second = await boundary.open_graph(second_id)
    assert second.version == 0
    assert (await boundary.snapshot()).version == 0
    await boundary.mutate(GraphMutation.upsert_node(_node("b1", "Thing")))
    assert adapter.version == 1

    reopened = await boundary.open_graph(first_id)
    assert reopened.version == 1
    snapshot = await boundary.snapshot()
    assert snapshot.version == 1
    assert [node.node_id for node in snapshot.nodes] == ["a1"]


async def test_failed_mutation_batch_does_not_partially_apply(
    server: TraverseServer,
) -> None:
    graph_id = f"atomic-{uuid.uuid4().hex}"
    adapter = TraverseGraphAdapter(server.client)
    boundary = GraphBoundary(adapter)
    await boundary.open_graph(graph_id)

    with pytest.raises(TraverseAdapterError):
        await boundary.mutate(
            GraphMutation.upsert_node(_node("good", "Thing")),
            GraphMutation.upsert_node(_node("bad", "bad-label")),
        )

    assert adapter.counts() == {"nodes": 0, "edges": 0}
    assert adapter.version == 0
    assert (await boundary.query_nodes(limit=10)).items == ()


async def test_mutations_validate_and_delete_node_cascades(
    server: TraverseServer,
) -> None:
    graph_id = f"mutations-{uuid.uuid4().hex}"
    boundary, adapter = await _seeded_boundary(server, graph_id)

    result = await boundary.mutate(GraphMutation.delete_node("unit1"))
    assert result.applied == 1
    assert result.version == 2
    assert adapter.counts() == {"nodes": 3, "edges": 2}
    remaining = await boundary.query_edges(EdgePattern(), limit=10)
    assert [edge.edge_id for edge in remaining.items] == ["contains2", "mentions2"]

    with pytest.raises(GraphNotFoundError):
        await boundary.mutate(GraphMutation.delete_node("unit1"))
    with pytest.raises(GraphNotFoundError):
        await boundary.mutate(
            GraphMutation.upsert_edge(_edge("dangling", "missing", "place"))
        )

    labels = await boundary.query_nodes(
        NodePattern(properties=(PropertyFilter("name", "eq", "Oslo"),)), limit=10
    )
    assert [node.node_id for node in labels.items] == ["place"]


def test_record_mapping_rejects_reserved_and_invalid_names(
    server: TraverseServer,
) -> None:
    adapter = TraverseGraphAdapter(server.client)
    with pytest.raises(TraverseAdapterError):
        adapter.client.upsert_node(_node("x", "bad-label"), graph_id="g")
    with pytest.raises(TraverseAdapterError):
        adapter.client.upsert_node(
            _node("x", "Thing", __swe_id="collision"), graph_id="g"
        )
