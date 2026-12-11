"""F2 compatibility: the landed ``graph.state.*`` constructor names keep meaning.

Owner decision F2: after the capability family was integrated onto main, the
landed public constructors must not silently build the capability family.

At ``5b959d12`` / ``46ec527`` these names built the landed family:

``OperationEnvelope.persist_state``    -> ``graph.state.persist.v1``
``OperationEnvelope.restore_state``    -> ``graph.state.restore.v1``
``OperationEnvelope.merge_collections``-> ``graph.collections.merge.v1``

They remain aliases of the landed family.  The capability family keeps its own
operation ids and takes operation-qualified constructors:
``graph_persist_state`` / ``graph_restore_state`` / ``graph_merge_collections``.

These tests pin the old names and the old operation ids, execute the old names
through the landed runner, and prove the capability constructors stay distinct.
They also pin the F1 follow-up: a pre-start adapter rejection is retryable with
the same invocation id because no effect happened.
"""

from __future__ import annotations

import pytest

from swe.graph_boundary import (
    GraphBoundary,
    GraphMutation,
    InMemoryGraphAdapter,
    NodeRecord,
)
from swe.graph_operation import (
    MERGE_COLLECTIONS_OPERATION_ID,
    MERGE_OPERATION_ID,
    PERSIST_OPERATION_ID,
    PERSIST_STATE_OPERATION_ID,
    RESTORE_OPERATION_ID,
    RESTORE_STATE_OPERATION_ID,
    GraphOperationRunner,
    MemoryOperationJournal,
    OperationAdapterError,
    OperationEnvelope,
    StateOperationInputs,
)

SCOPE = "scope"
RUN = "run-compat"
GRAPH = "g-compat"

#: The exact landed names as they were at ``5b959d12`` / ``46ec527``.
OLD_OPERATION_IDS = {
    "persist_state": PERSIST_OPERATION_ID,
    "restore_state": RESTORE_OPERATION_ID,
    "merge_collections": MERGE_OPERATION_ID,
}
OLD_OPERATION_IDS_EXPECTED = {
    "persist_state": "graph.state.persist.v1",
    "restore_state": "graph.state.restore.v1",
    "merge_collections": "graph.collections.merge.v1",
}

#: The capability family's distinct ids.
CAPABILITY_OPERATION_IDS = {
    "graph_persist_state": PERSIST_STATE_OPERATION_ID,
    "graph_restore_state": RESTORE_STATE_OPERATION_ID,
    "graph_merge_collections": MERGE_COLLECTIONS_OPERATION_ID,
}


def _structural_node(node_id: str = "n1") -> NodeRecord:
    """A node the landed content-addressed family accepts (no forbidden keys)."""

    return NodeRecord(
        node_id=node_id,
        kinds=("passage",),
        properties={
            "source_id": "source",
            "document_version": "v1",
            "locator": f"loc-{node_id}",
            "content_hash": f"hash-{node_id}",
            "source_policy_version": "policy-1",
            "trust_plane": "admitted",
        },
    )


def _old_envelopes() -> dict[str, OperationEnvelope]:
    return {
        "persist_state": OperationEnvelope.persist_state(
            {"graph_id": GRAPH},
            auth_scope=SCOPE,
            run_id=RUN,
            invocation_id="persist-old",
        ),
        "restore_state": OperationEnvelope.restore_state(
            {
                "graph_id": GRAPH,
                "digest": "a" * 64,
                "backend": "A2",
                "artifact": {"format": "swe.graph-state/1"},
            },
            auth_scope=SCOPE,
            run_id=RUN,
            invocation_id="restore-old",
        ),
        "merge_collections": OperationEnvelope.merge_collections(
            {
                "graph_id": GRAPH,
                "question_id": "q-1",
                "need_id": "n-1",
                "policy": {
                    "declarative": True,
                    "current_version_precedence": False,
                },
                "bases": [
                    {"digest": "b" * 64, "artifact": {}},
                    {"digest": "c" * 64, "artifact": {}},
                ],
            },
            auth_scope=SCOPE,
            run_id=RUN,
            invocation_id="merge-old",
        ),
    }


def _preferred_envelopes() -> dict[str, OperationEnvelope]:
    return {
        "persist_state": OperationEnvelope.state_persist(
            {"graph_id": GRAPH},
            auth_scope=SCOPE,
            run_id=RUN,
            invocation_id="persist-old",
        ),
        "restore_state": OperationEnvelope.state_restore(
            {
                "graph_id": GRAPH,
                "digest": "a" * 64,
                "backend": "A2",
                "artifact": {"format": "swe.graph-state/1"},
            },
            auth_scope=SCOPE,
            run_id=RUN,
            invocation_id="restore-old",
        ),
        "merge_collections": OperationEnvelope.state_merge(
            {
                "graph_id": GRAPH,
                "question_id": "q-1",
                "need_id": "n-1",
                "policy": {
                    "declarative": True,
                    "current_version_precedence": False,
                },
                "bases": [
                    {"digest": "b" * 64, "artifact": {}},
                    {"digest": "c" * 64, "artifact": {}},
                ],
            },
            auth_scope=SCOPE,
            run_id=RUN,
            invocation_id="merge-old",
        ),
    }


def test_old_constructor_names_pin_the_landed_operation_ids() -> None:
    old = _old_envelopes()
    for name, envelope in old.items():
        assert envelope.operation == OLD_OPERATION_IDS[name]
        assert envelope.operation == OLD_OPERATION_IDS_EXPECTED[name]
        assert envelope.version == 1
        assert isinstance(envelope.parsed_inputs, StateOperationInputs)

    assert old["persist_state"].name == "graph.state.persist"
    assert old["restore_state"].name == "graph.state.restore"
    assert old["merge_collections"].name == "graph.collections.merge"


def test_old_names_are_byte_identical_aliases_of_the_preferred_landed_names() -> None:
    old = _old_envelopes()
    preferred = _preferred_envelopes()
    for name in old:
        # Same operation, same frozen inputs, same idempotency key.
        assert old[name].to_json() == preferred[name].to_json()


def test_old_names_never_build_the_capability_family() -> None:
    old = _old_envelopes()
    for name, envelope in old.items():
        assert envelope.operation not in CAPABILITY_OPERATION_IDS.values()
        # The old name and the capability constructor resolve to different
        # operation ids even though their input JSON shapes overlap.
        assert envelope.name != {
            "persist_state": "graph.persist_state",
            "restore_state": "graph.restore_state",
            "merge_collections": "graph.merge_collections",
        }[name]


def test_capability_constructors_are_operation_qualified_and_distinct() -> None:
    persist = OperationEnvelope.graph_persist_state(
        {"graph_id": GRAPH},
        auth_scope=SCOPE,
        run_id=RUN,
        invocation_id="cap-persist",
    )
    restore = OperationEnvelope.graph_restore_state(
        {
            "graph_id": GRAPH,
            "digest": "a" * 64,
            "artifact": {"format": "swe.graph.state", "version": 1},
        },
        auth_scope=SCOPE,
        run_id=RUN,
        invocation_id="cap-restore",
    )
    merge = OperationEnvelope.graph_merge_collections(
        {
            "graph_id": GRAPH,
            "question_id": "q-1",
            "need_id": "n-1",
            "bases": [
                {"digest": "b" * 64, "artifact": {}},
                {"digest": "c" * 64, "artifact": {}},
            ],
        },
        auth_scope=SCOPE,
        run_id=RUN,
        invocation_id="cap-merge",
    )
    assert persist.operation == PERSIST_STATE_OPERATION_ID
    assert restore.operation == RESTORE_STATE_OPERATION_ID
    assert merge.operation == MERGE_COLLECTIONS_OPERATION_ID
    for envelope in (persist, restore, merge):
        assert envelope.operation not in OLD_OPERATION_IDS.values()


def _runner(boundary: GraphBoundary) -> GraphOperationRunner:
    return GraphOperationRunner(
        boundary,
        journal=MemoryOperationJournal(),
        authorized_scopes=frozenset({SCOPE}),
        active_run_id=RUN,
    )


async def test_old_name_execution_uses_the_landed_content_addressed_family() -> None:
    boundary = GraphBoundary(InMemoryGraphAdapter())
    await boundary.open_graph(GRAPH)
    await boundary.mutate(GraphMutation.upsert_node(_structural_node()))
    runner = _runner(boundary)

    persisted = await runner.execute(
        OperationEnvelope.persist_state(
            {"graph_id": GRAPH},
            auth_scope=SCOPE,
            run_id=RUN,
            invocation_id="persist-exec",
        )
    )
    assert persisted.operation == PERSIST_OPERATION_ID
    assert persisted.value.artifact["format"] == "swe.graph-state/1"
    assert persisted.value.fingerprint
    assert persisted.value.version >= 1
    assert persisted.value.node_count == 1

    target = GraphBoundary(InMemoryGraphAdapter())
    await target.open_graph(GRAPH)
    restored = await _runner(target).execute(
        OperationEnvelope.restore_state(
            {
                "graph_id": GRAPH,
                "digest": persisted.value.digest,
                "backend": "A2",
                "artifact": persisted.value.artifact,
            },
            auth_scope=SCOPE,
            run_id=RUN,
            invocation_id="restore-exec",
        )
    )
    assert restored.operation == RESTORE_OPERATION_ID
    assert restored.value.digest == persisted.value.digest
    page = await target.query_nodes()
    assert [node.node_id for node in page.items] == ["n1"]


async def test_old_merge_name_executes_the_landed_merge() -> None:
    async def persist(graph_id: str, node_id: str, invocation: str):
        boundary = GraphBoundary(InMemoryGraphAdapter())
        await boundary.open_graph(graph_id)
        await boundary.mutate(
            GraphMutation.upsert_node(_structural_node(node_id))
        )
        return await _runner(boundary).execute(
            OperationEnvelope.persist_state(
                {"graph_id": graph_id},
                auth_scope=SCOPE,
                run_id=RUN,
                invocation_id=invocation,
            )
        )

    left = await persist("left", "n-left", "persist-left")
    right = await persist("right", "n-right", "persist-right")

    boundary = GraphBoundary(InMemoryGraphAdapter())
    await boundary.open_graph(GRAPH)
    runner = _runner(boundary)

    def merge(invocation: str, bases: list[dict]) -> OperationEnvelope:
        return OperationEnvelope.merge_collections(
            {
                "graph_id": GRAPH,
                "question_id": "q-1",
                "need_id": "n-1",
                "policy": {
                    "declarative": True,
                    "current_version_precedence": False,
                },
                "bases": bases,
            },
            auth_scope=SCOPE,
            run_id=RUN,
            invocation_id=invocation,
        )

    bases = [
        {"digest": left.value.digest, "artifact": left.value.artifact},
        {"digest": right.value.digest, "artifact": right.value.artifact},
    ]
    first = await runner.execute(merge("merge-exec-1", bases))
    second = await runner.execute(merge("merge-exec-2", bases))
    reversed_result = await _runner(boundary).execute(
        merge("merge-exec-3", list(reversed(bases)))
    )

    assert first.operation == MERGE_OPERATION_ID
    assert first.value.artifact["format"] == "swe.graph-state/1"
    assert first.value.node_count == 2
    # Landed merge is deterministic and independent of basis order.
    assert first.value.digest == second.value.digest == reversed_result.value.digest


async def test_prestart_adapter_rejection_is_retryable_under_the_same_key() -> None:
    """F1 follow-up: a fail-closed preflight does not consume the key.

    No adapter effect happened before ``started``, so retrying the exact same
    envelope (same invocation id and idempotency key) must run, not raise the
    ``journal has post-start events`` replay error.
    """

    boundary = GraphBoundary(InMemoryGraphAdapter())
    await boundary.open_graph(GRAPH)
    await boundary.mutate(GraphMutation.upsert_node(_structural_node()))
    journal = MemoryOperationJournal()
    runner = GraphOperationRunner(
        boundary,
        journal=journal,
        authorized_scopes=frozenset({SCOPE}),
    )
    envelope = OperationEnvelope.graph_persist_state(
        {"graph_id": GRAPH},
        auth_scope=SCOPE,
        run_id=RUN,
        invocation_id="persist-retry",
    )

    boundary._adapter = None  # type: ignore[assignment]  # negative control
    with pytest.raises(OperationAdapterError) as first:
        await runner.execute(envelope)
    assert first.value.cause == "adapter_absent"

    # Repair the boundary and retry the identical envelope/key.
    repaired = InMemoryGraphAdapter()
    boundary._adapter = repaired  # type: ignore[assignment]
    await boundary.open_graph(GRAPH)
    await boundary.mutate(GraphMutation.upsert_node(_structural_node()))
    second = await runner.execute(envelope)

    assert second.replayed is False
    assert second.operation == PERSIST_STATE_OPERATION_ID
    assert second.value.node_count == 1
