"""Versioned persist/restore/merge over the public graph boundary.

Content is compared field by field and by the canonical content digest, not by
"no error".  The read-only ``graph.map_candidates.v1`` keeps its exact shape and
is pinned by a regression test.  The host-supplied durable adapter path is
proven with a file-backed stub read back from a fresh process.
"""

from __future__ import annotations

import ast
import json
import os
import subprocess
import sys
from pathlib import Path
from typing import Any, Sequence

import pytest

from swe.canonicalize import canonicalize, sha256_hex
from swe.graph_boundary import (
    EdgePattern,
    EdgeRecord,
    GraphBoundary,
    GraphCapabilities,
    GraphMutation,
    InMemoryGraphAdapter,
    NodePattern,
    NodeRecord,
)
from swe.runtime_thaw import thaw_json
from swe.graph_operation import (
    EVENT_ADAPTER_COMPLETED,
    EVENT_ADAPTER_FAILED,
    EVENT_CAPABILITY_MISMATCH,
    EVENT_RESULT,
    EVENT_STARTED,
    OPERATION_ID,
    STATE_FORMAT,
    STATE_VERSION,
    GraphOperationRunner,
    MemoryOperationJournal,
    OperationAdapterError,
    OperationAuthorizationError,
    OperationCapabilityError,
    OperationEnvelope,
    OperationInputError,
)
from swe_graph_state_stub import (
    EXPECTED_SCRATCH_DIGEST,
    scratch_edges,
    scratch_mutations,
    scratch_nodes,
)

_SCOPE = frozenset({"scope"})


def _content_object(
    nodes: Sequence[NodeRecord], edges: Sequence[EdgeRecord]
) -> dict[str, Any]:
    """Independent canonical content oracle (the same rule the digest names)."""

    return {
        "nodes": sorted(
            (
                {
                    "id": node.node_id,
                    "kinds": list(node.kinds),
                    "properties": canonicalize(dict(node.properties)),
                }
                for node in nodes
            ),
            key=lambda item: item["id"],
        ),
        "edges": sorted(
            (
                {
                    "id": edge.edge_id,
                    "source": edge.source_id,
                    "target": edge.target_id,
                    "kind": edge.kind,
                    "properties": canonicalize(dict(edge.properties)),
                }
                for edge in edges
            ),
            key=lambda item: item["id"],
        ),
    }


def _content_digest(
    nodes: Sequence[NodeRecord], edges: Sequence[EdgeRecord]
) -> str:
    return sha256_hex(_content_object(nodes, edges))


def _node_mismatches(
    expected: Sequence[NodeRecord], actual: Sequence[NodeRecord]
) -> list[dict[str, str]]:
    left = {node.node_id: node for node in expected}
    right = {node.node_id: node for node in actual}
    problems: list[dict[str, str]] = []
    for node_id in sorted(set(left) | set(right)):
        if node_id not in left or node_id not in right:
            problems.append({"id": node_id, "issue": "missing on one side"})
        elif _content_object([left[node_id]], [])["nodes"] != _content_object(
            [right[node_id]], []
        )["nodes"]:
            problems.append({"id": node_id, "issue": "field mismatch"})
    return problems


def _edge_mismatches(
    expected: Sequence[EdgeRecord], actual: Sequence[EdgeRecord]
) -> list[dict[str, str]]:
    left = {edge.edge_id: edge for edge in expected}
    right = {edge.edge_id: edge for edge in actual}
    problems: list[dict[str, str]] = []
    for edge_id in sorted(set(left) | set(right)):
        if edge_id not in left or edge_id not in right:
            problems.append({"id": edge_id, "issue": "missing on one side"})
        elif _content_object([], [left[edge_id]])["edges"] != _content_object(
            [], [right[edge_id]]
        )["edges"]:
            problems.append({"id": edge_id, "issue": "field mismatch"})
    return problems


def _runner(
    boundary: GraphBoundary, journal: MemoryOperationJournal | None = None
) -> GraphOperationRunner:
    return GraphOperationRunner(
        boundary,
        journal=journal or MemoryOperationJournal(),
        authorized_scopes=_SCOPE,
    )


async def _boundary_with(
    graph_id: str,
    nodes: Sequence[NodeRecord],
    edges: Sequence[EdgeRecord],
) -> GraphBoundary:
    boundary = GraphBoundary(InMemoryGraphAdapter())
    await boundary.open_graph(graph_id)
    mutations = [GraphMutation.upsert_node(node) for node in nodes] + [
        GraphMutation.upsert_edge(edge) for edge in edges
    ]
    if mutations:
        await boundary.mutate(*mutations)
    return boundary


async def _persist(
    boundary: GraphBoundary, graph_id: str, invocation_id: str
) -> Any:
    return await _runner(boundary).execute(
        OperationEnvelope.graph_persist_state(
            {"graph_id": graph_id},
            auth_scope="scope",
            run_id=graph_id,
            invocation_id=invocation_id,
        )
    )


def _restore_envelope(
    graph_id: str,
    value: Any,
    invocation_id: str,
    *,
    digest: str | None = None,
    artifact: Any = None,
) -> OperationEnvelope:
    return OperationEnvelope.graph_restore_state(
        {
            "graph_id": graph_id,
            "digest": digest or value.digest,
            "backend": "A2",
            "artifact": value.artifact if artifact is None else artifact,
        },
        auth_scope="scope",
        run_id=graph_id,
        invocation_id=invocation_id,
    )


async def test_persist_restore_roundtrip_is_content_level() -> None:
    source = await _boundary_with(
        "scratch-state", scratch_nodes(), scratch_edges()
    )
    persisted = await _persist(source, "scratch-state", "persist-1")

    artifact = persisted.value.artifact
    assert artifact["format"] == STATE_FORMAT
    assert artifact["version"] == STATE_VERSION
    assert artifact["graph_id"] == "scratch-state"
    assert persisted.value.state_version == STATE_VERSION
    assert persisted.value.node_count == 8
    assert persisted.value.edge_count == 7
    assert persisted.value.digest == EXPECTED_SCRATCH_DIGEST
    assert persisted.value.digest == _content_digest(
        scratch_nodes(), scratch_edges()
    )

    target = GraphBoundary(InMemoryGraphAdapter())
    await target.open_graph("scratch-state")
    journal = MemoryOperationJournal()
    restored = await _runner(target, journal).execute(
        _restore_envelope("scratch-state", persisted.value, "restore-1")
    )

    assert restored.value.digest == persisted.value.digest
    assert restored.value.node_count == 8
    assert restored.value.edge_count == 7
    assert restored.value.applied == 15
    assert restored.value.backend == "A2"

    restored_nodes = (
        await target.query_nodes(NodePattern(), limit=100)
    ).items
    restored_edges = (
        await target.query_edges(EdgePattern(), limit=100)
    ).items
    assert _node_mismatches(scratch_nodes(), restored_nodes) == []
    assert _edge_mismatches(scratch_edges(), restored_edges) == []
    assert _content_digest(restored_nodes, restored_edges) == EXPECTED_SCRATCH_DIGEST
    assert _content_digest(restored_nodes, restored_edges) == persisted.value.digest
    assert (
        _content_object(restored_nodes, restored_edges)
        == _content_object(scratch_nodes(), scratch_edges())
    )


async def test_restore_rejects_a_mismatched_or_tampered_artifact() -> None:
    source = await _boundary_with(
        "scratch-state", scratch_nodes(), scratch_edges()
    )
    persisted = await _persist(source, "scratch-state", "persist-1")
    value = persisted.value

    target = GraphBoundary(InMemoryGraphAdapter())
    await target.open_graph("scratch-state")
    with pytest.raises(OperationInputError, match="does not match the requested"):
        await _runner(target).execute(
            _restore_envelope(
                "scratch-state", value, "restore-bad-digest", digest="0" * 64
            )
        )

    tampered = thaw_json(value.artifact)
    tampered["nodes"][0]["properties"]["scratch"] = False
    with pytest.raises(OperationInputError, match="canonical digest"):
        await _runner(target).execute(
            _restore_envelope(
                "scratch-state", value, "restore-tampered", artifact=tampered
            )
        )

    with pytest.raises(OperationInputError, match="unknown fields"):
        await _runner(target).execute(
            _restore_envelope(
                "scratch-state",
                value,
                "restore-unknown",
                artifact={**value.artifact, "surprise": True},
            )
        )


async def test_active_run_id_binds_the_runner() -> None:
    """The skill constructs the runner with ``active_run_id=…``."""

    source = await _boundary_with(
        "scratch-state", scratch_nodes(), scratch_edges()
    )
    runner = GraphOperationRunner(
        source,
        journal=MemoryOperationJournal(),
        authorized_scopes=_SCOPE,
        active_run_id="run-a",
    )
    ok = await runner.execute(
        OperationEnvelope.graph_persist_state(
            {"graph_id": "scratch-state"},
            auth_scope="scope",
            run_id="run-a",
            invocation_id="persist-active",
        )
    )
    assert ok.value.digest == EXPECTED_SCRATCH_DIGEST

    with pytest.raises(OperationAuthorizationError, match="not the active run"):
        await runner.execute(
            OperationEnvelope.graph_persist_state(
                {"graph_id": "scratch-state"},
                auth_scope="scope",
                run_id="run-b",
                invocation_id="persist-other",
            )
        )


async def test_persist_artifact_is_json_serializable_for_the_skill_path() -> None:
    """The skill serializes ``result.value.artifact`` directly; keep it plain."""

    source = await _boundary_with(
        "scratch-state", scratch_nodes(), scratch_edges()
    )
    persisted = await _persist(source, "scratch-state", "persist-json")

    document = json.loads(
        json.dumps(
            {"digest": persisted.value.digest, "artifact": persisted.value.artifact},
            sort_keys=True,
        )
    )
    assert document["digest"] == EXPECTED_SCRATCH_DIGEST

    target = GraphBoundary(InMemoryGraphAdapter())
    await target.open_graph("scratch-state")
    restored = await _runner(target).execute(
        OperationEnvelope.graph_restore_state(
            {
                "graph_id": "scratch-state",
                "digest": document["digest"],
                "backend": "A2",
                "artifact": document["artifact"],
            },
            auth_scope="scope",
            run_id="skill-shaped",
            invocation_id="restore-json",
        )
    )
    assert restored.value.digest == persisted.value.digest


async def test_state_operators_fail_closed_with_a_named_adapter_cause() -> None:
    source = await _boundary_with("scratch-state", scratch_nodes(), scratch_edges())
    persisted = await _persist(source, "scratch-state", "persist-1")

    absent = GraphBoundary(InMemoryGraphAdapter())
    await absent.open_graph("scratch-state")
    absent._adapter = None  # type: ignore[assignment]  # negative control
    with pytest.raises(OperationAdapterError) as absent_error:
        await _runner(absent).execute(
            _restore_envelope("scratch-state", persisted.value, "restore-absent")
        )
    assert absent_error.value.cause == "adapter_absent"
    assert absent_error.value.kind == "adapter"

    class _NamelessInvalid:
        name = "invalid"

    invalid = GraphBoundary(InMemoryGraphAdapter())
    await invalid.open_graph("scratch-state")
    invalid._adapter = _NamelessInvalid()  # type: ignore[assignment]
    with pytest.raises(OperationAdapterError) as invalid_error:
        await _runner(invalid).execute(
            _restore_envelope("scratch-state", persisted.value, "restore-invalid")
        )
    assert invalid_error.value.cause == "adapter_invalid"

    # An adapter that advertises mutation but no longer exposes mutate() is
    # invalid, not a capability gap.
    no_mutate = GraphBoundary(InMemoryGraphAdapter())
    await no_mutate.open_graph("scratch-state")
    no_mutate._adapter.mutate = None  # type: ignore[method-assign,union-attr]
    with pytest.raises(OperationAdapterError) as method_error:
        await _runner(no_mutate).execute(
            _restore_envelope("scratch-state", persisted.value, "restore-no-method")
        )
    assert method_error.value.cause == "adapter_invalid"

    # A valid adapter that honestly lacks the capability gets the typed
    # capability error, never a silent fallback.
    read_only = GraphBoundary(
        InMemoryGraphAdapter(capabilities=GraphCapabilities.read_only())
    )
    await read_only.open_graph("scratch-state")
    journal = MemoryOperationJournal()
    with pytest.raises(OperationCapabilityError) as capability_error:
        await _runner(read_only, journal).execute(
            _restore_envelope("scratch-state", persisted.value, "restore-capability")
        )
    assert capability_error.value.capability == "mutate"
    envelope = _restore_envelope(
        "scratch-state", persisted.value, "restore-capability"
    )
    events = await journal.read(envelope.idempotency_key)
    assert any(event["kind"] == EVENT_CAPABILITY_MISMATCH for event in events)


async def test_state_operations_are_journaled_and_replay_without_effect() -> None:
    class _CountingAdapter(InMemoryGraphAdapter):
        def __init__(self) -> None:
            super().__init__()
            self.queries = 0

        async def query_nodes(
            self, pattern: Any, *, limit: int = 100, cursor: str | None = None
        ) -> Any:
            self.queries += 1
            return await super().query_nodes(pattern, limit=limit, cursor=cursor)

    adapter = _CountingAdapter()
    boundary = GraphBoundary(adapter)
    await boundary.open_graph("scratch-state")
    await boundary.mutate(*scratch_mutations())

    journal = MemoryOperationJournal()
    runner = _runner(boundary, journal)
    envelope = OperationEnvelope.graph_persist_state(
        {"graph_id": "scratch-state"},
        auth_scope="scope",
        run_id="journal-check",
        invocation_id="persist-journal",
    )
    first = await runner.execute(envelope)
    queries_after_first = adapter.queries
    second = await runner.execute(envelope)

    assert second.replayed is True
    assert adapter.queries == queries_after_first
    assert second.value.digest == first.value.digest
    kinds = [event.kind for event in first.events]
    assert kinds == [
        "authorized",
        EVENT_STARTED,
        EVENT_ADAPTER_COMPLETED,
        EVENT_RESULT,
        "completed",
    ]
    assert all(event.operation == "graph.persist_state.v1" for event in first.events)
    recorded = await journal.read(envelope.idempotency_key)
    assert [event["kind"] for event in recorded] == kinds


async def test_merge_collections_is_deterministic_and_idempotent() -> None:
    nodes = {node.node_id: node for node in scratch_nodes()}
    edges = {edge.edge_id: edge for edge in scratch_edges()}
    h1, h2, r1, r2 = (
        nodes["scratch-h1"],
        nodes["scratch-h2"],
        nodes["scratch-r1"],
        nodes["scratch-r2"],
    )
    e1, e2 = edges["scratch-e1"], edges["scratch-e2"]

    left = await _persist(
        await _boundary_with("left", [h1, r1], [e1]), "left", "persist-left"
    )
    right = await _persist(
        await _boundary_with("right", [h2, r2], [e2]), "right", "persist-right"
    )
    bases = [
        {"digest": left.value.digest, "artifact": left.value.artifact},
        {"digest": right.value.digest, "artifact": right.value.artifact},
    ]

    def merge_envelope(
        ordered: list[dict[str, Any]],
        invocation_id: str,
        *,
        precedence: bool = False,
    ) -> OperationEnvelope:
        return OperationEnvelope.graph_merge_collections(
            {
                "graph_id": "merged",
                "question_id": "q-merge",
                "need_id": "n-merge",
                "policy": {
                    "declarative": True,
                    "current_version_precedence": precedence,
                },
                "bases": ordered,
            },
            auth_scope="scope",
            run_id="merged",
            invocation_id=invocation_id,
        )

    merged_boundary = GraphBoundary(InMemoryGraphAdapter())
    await merged_boundary.open_graph("merged")
    runner = _runner(merged_boundary)
    first = await runner.execute(merge_envelope(bases, "merge-1"))
    first_nodes = (
        await merged_boundary.query_nodes(NodePattern(), limit=100)
    ).items
    first_edges = (
        await merged_boundary.query_edges(EdgePattern(), limit=100)
    ).items
    assert first.value.node_count == 4
    assert first.value.edge_count == 2
    assert first.value.merged_from == (left.value.digest, right.value.digest)
    assert _content_digest(first_nodes, first_edges) == first.value.digest

    # Idempotent: the same merge again (new invocation) does not change content.
    second = await runner.execute(merge_envelope(bases, "merge-2"))
    second_nodes = (
        await merged_boundary.query_nodes(NodePattern(), limit=100)
    ).items
    second_edges = (
        await merged_boundary.query_edges(EdgePattern(), limit=100)
    ).items
    assert second.value.digest == first.value.digest
    assert _content_object(second_nodes, second_edges) == _content_object(
        first_nodes, first_edges
    )

    # Deterministic: reversed basis order gives the same digest.
    reversed_boundary = GraphBoundary(InMemoryGraphAdapter())
    await reversed_boundary.open_graph("merged")
    reversed_result = await _runner(reversed_boundary).execute(
        merge_envelope(list(reversed(bases)), "merge-reversed")
    )
    assert reversed_result.value.digest == first.value.digest


async def test_merge_conflict_rule_is_declared_and_order_independent() -> None:
    def conflict_node(label: str) -> NodeRecord:
        return NodeRecord(
            node_id="shared",
            kinds=("Hypothesis",),
            properties={"label": label},
        )

    left = await _persist(
        await _boundary_with("left", [conflict_node("left")], []),
        "left",
        "persist-conflict-left",
    )
    right = await _persist(
        await _boundary_with("right", [conflict_node("right")], []),
        "right",
        "persist-conflict-right",
    )
    bases = {
        "left": {"digest": left.value.digest, "artifact": left.value.artifact},
        "right": {"digest": right.value.digest, "artifact": right.value.artifact},
    }

    def envelope(
        order: tuple[str, str], invocation_id: str, *, precedence: bool
    ) -> OperationEnvelope:
        return OperationEnvelope.graph_merge_collections(
            {
                "graph_id": "merged",
                "policy": {"current_version_precedence": precedence},
                "bases": [bases[name] for name in order],
            },
            auth_scope="scope",
            run_id="conflict",
            invocation_id=invocation_id,
        )

    async def merge(order: tuple[str, str], invocation_id: str, *, precedence: bool) -> str:
        boundary = GraphBoundary(InMemoryGraphAdapter())
        await boundary.open_graph("merged")
        result = await _runner(boundary).execute(
            envelope(order, invocation_id, precedence=precedence)
        )
        return result.value.digest

    left_digest = _content_digest([conflict_node("left")], [])
    right_digest = _content_digest([conflict_node("right")], [])

    # Default policy: the smallest base digest wins, independent of order.
    forward = await merge(("left", "right"), "conflict-forward", precedence=False)
    backward = await merge(("right", "left"), "conflict-backward", precedence=False)
    assert forward == backward
    winner = min(left.value.digest, right.value.digest)
    expected = left_digest if winner == left.value.digest else right_digest
    assert forward == expected

    # Declared precedence: the last basis in the given order wins.
    assert (
        await merge(("left", "right"), "conflict-precedence-1", precedence=True)
        == right_digest
    )
    assert (
        await merge(("right", "left"), "conflict-precedence-2", precedence=True)
        == left_digest
    )


async def test_map_candidates_v1_shape_is_pinned() -> None:
    def candidate(node_id: str, candidate_id: str) -> NodeRecord:
        return NodeRecord(
            node_id=node_id,
            kinds=("Candidate",),
            properties={"candidate_id": candidate_id},
        )

    boundary = await _boundary_with(
        "research",
        [candidate("n1", "c1"), candidate("n2", "c1"), candidate("n3", "c2")],
        [],
    )
    runner = _runner(boundary)
    envelope = OperationEnvelope.map_candidates(
        {
            "graph_id": "research",
            "candidate_ids": ["c1", "c2", "missing"],
        },
        auth_scope="scope",
        run_id="map-run",
        invocation_id="map-1",
    )
    assert OPERATION_ID == "graph.map_candidates.v1"
    assert envelope.operation == OPERATION_ID
    assert envelope.parsed_inputs.limit == 100

    result = await runner.execute(envelope)
    assert result.value.to_json() == {
        "graph_id": "research",
        "candidate_ids": ["c1", "c2", "missing"],
        "matches": [
            {"candidate_id": "c1", "node_ids": ["n1", "n2"]},
            {"candidate_id": "c2", "node_ids": ["n3"]},
        ],
        "unmatched": ["missing"],
        "returned_nodes": 3,
        "pages": 1,
    }
    assert result.mapping == {"c1": ("n1", "n2"), "c2": ("n3",)}
    assert [event.kind for event in result.events] == [
        "authorized",
        EVENT_STARTED,
        EVENT_ADAPTER_COMPLETED,
        EVENT_RESULT,
        "completed",
    ]
    assert result.events[2].metadata == {"returned_nodes": 3, "pages": 1}


def test_durable_stub_survives_a_fresh_process(tmp_path: Path) -> None:
    stub = Path(__file__).with_name("swe_graph_state_stub.py")
    engine_dir = Path(__file__).resolve().parents[1]
    database = tmp_path / "graph-state.json"
    write_out = tmp_path / "write.json"
    read_out = tmp_path / "read.json"

    environment = dict(os.environ)
    environment["PYTHONPATH"] = os.pathsep.join(
        [str(engine_dir), environment.get("PYTHONPATH", "")]
    ).rstrip(os.pathsep)
    environment["PYTHONDONTWRITEBYTECODE"] = "1"

    def run_phase(mode: str, out: Path) -> None:
        completed = subprocess.run(
            [sys.executable, str(stub), mode, str(database), str(out)],
            capture_output=True,
            text=True,
            env=environment,
            check=False,
        )
        assert completed.returncode == 0, completed.stderr
        assert out.exists()

    run_phase("write", write_out)
    run_phase("read", read_out)

    written = json.loads(write_out.read_text(encoding="utf-8"))
    read = json.loads(read_out.read_text(encoding="utf-8"))

    assert written["persist_digest"] == EXPECTED_SCRATCH_DIGEST
    assert written["restore_digest"] == EXPECTED_SCRATCH_DIGEST
    assert written["applied"] == 15
    assert written["node_count"] == 8 and written["edge_count"] == 7

    assert read["digest"] == EXPECTED_SCRATCH_DIGEST
    assert read["node_count"] == 8 and read["edge_count"] == 7
    assert read["artifact"]["digest"] == EXPECTED_SCRATCH_DIGEST
    assert len(read["artifact"]["nodes"]) == 8
    assert len(read["artifact"]["edges"]) == 7
    assert database.exists()


def test_skill_path_imports_no_graph_backend() -> None:
    engine_dir = Path(__file__).resolve().parents[1] / "swe"
    offenders: list[str] = []
    for module in sorted(engine_dir.rglob("*.py")):
        tree = ast.parse(module.read_text(encoding="utf-8"))
        imported: set[str] = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                imported.update(alias.name.split(".")[0] for alias in node.names)
            elif isinstance(node, ast.ImportFrom) and node.module:
                imported.add(node.module.split(".")[0])
        if imported & {"overgraph", "traverse"}:
            offenders.append(module.name)
    assert offenders == []
