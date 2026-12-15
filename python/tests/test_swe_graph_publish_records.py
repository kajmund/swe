"""Generic ``graph.publish_records.v1`` tests, including real OverGraph."""

from __future__ import annotations

import asyncio
import json
import threading
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest
from overgraph import OverGraph, OverGraphError

from swe.budget import BudgetRequest, RuntimeBudget
from swe.graph_boundary import (
    GraphBoundary,
    GraphBoundaryError,
    GraphCapabilities,
    GraphPublishConflictError,
    GraphPublishPartialError,
    GraphSession,
    InMemoryGraphAdapter,
    PublishEdgeRecord,
    PublishNodeRecord,
    PublishRecordsReceipt,
    PublishRecordsRequest,
    publish_records_digest,
)
from swe.graph_operation import (
    GraphOperationRunner,
    MemoryOperationJournal,
    OperationBudget,
    OperationCapabilityError,
    OperationEnvelope,
    OperationInputError,
    OperationPublishConflictError,
    OperationPublishMutationError,
    OperationReplayError,
    PublishRecordsInputs,
    PublishRecordsResult,
)


class _Ledger:
    def __init__(self) -> None:
        self.next_id = 0
        self.reserve_calls: list[dict[str, Any]] = []
        self.settle_calls: list[dict[str, Any]] = []
        self.release_calls: list[dict[str, Any]] = []

    def reserve(self, *, run_id: str, account: str, amount_milli: int, key: str) -> int:
        self.next_id += 1
        self.reserve_calls.append(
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
        self.settle_calls.append(
            {"id": reservation_id, "spent_milli": spent_milli, "key": key}
        )

    def release(self, *, reservation_id: int, key: str) -> None:
        self.release_calls.append({"id": reservation_id, "key": key})

    def lookup(self, *, key: str) -> dict[str, Any] | None:
        return None

    def balance(self, *, account: str) -> dict[str, int]:
        del account
        return {"allocated_milli": 1000, "spent_milli": 0, "reserved_milli": 0}

    def events(self) -> list[dict[str, Any]]:
        return []


class _Policy:
    def reserve(self, request: BudgetRequest) -> int:
        del request
        return 10

    def settle(self, request: BudgetRequest, outcome: Any) -> int:
        del request, outcome
        return 10


def _budget() -> tuple[RuntimeBudget, _Ledger]:
    ledger = _Ledger()
    return RuntimeBudget(ledger, _Policy(), account="host"), ledger


def _envelope(
    graph_id: str,
    nodes: list[dict[str, Any]],
    edges: list[dict[str, Any]] | None = None,
    *,
    run_id: str = "publish-run",
    invocation_id: str = "publish-1",
) -> OperationEnvelope:
    return OperationEnvelope.graph_publish_records(
        {"graph_id": graph_id, "nodes": nodes, "edges": edges or []},
        auth_scope="scope",
        run_id=run_id,
        invocation_id=invocation_id,
        budget=OperationBudget(account="host"),
    )


class _OverGraphPublishAdapter:
    """Test-only neutral OverGraph binding using one real WriteTxn."""

    def __init__(
        self,
        path: str,
        *,
        graph_id: str = "overgraph",
        barrier: threading.Barrier | None = None,
        fail_after_commit: bool = False,
        tamper_readback: bool = False,
        shared_db: OverGraph | None = None,
    ) -> None:
        self._path = path
        self._graph_id = graph_id
        self._capabilities = GraphCapabilities(publish_records=True)
        self._db: OverGraph | None = shared_db
        self._owns_db = shared_db is None
        self._barrier = barrier
        self._fail_after_commit = fail_after_commit
        self._tamper_readback = tamper_readback

    @property
    def name(self) -> str:
        return "overgraph"

    @property
    def capabilities(self) -> GraphCapabilities:
        return self._capabilities

    async def open(self, graph_id: str) -> GraphSession:
        if graph_id != self._graph_id:
            raise GraphBoundaryError("wrong graph id")
        if self._db is None:
            self._db = OverGraph.open(self._path, create_if_missing=True)
        return GraphSession(
            graph_id=graph_id, version=0, capabilities=self._capabilities
        )

    def close(self) -> None:
        if self._db is not None and self._owns_db:
            self._db.close()
        self._db = None

    async def publish_records(
        self, request: PublishRecordsRequest
    ) -> PublishRecordsReceipt:
        return await asyncio.to_thread(self._publish_sync, request)

    @staticmethod
    def _node_ref(record: PublishNodeRecord) -> dict[str, Any]:
        return {"labels": [record.label], "key": record.key}

    def _publish_sync(self, request: PublishRecordsRequest) -> PublishRecordsReceipt:
        if request.graph_id != self._graph_id:
            raise GraphPublishConflictError("publication graph does not match adapter")
        if self._db is None:
            raise GraphPublishPartialError("OverGraph adapter is not open")
        tx = self._db.begin_write_txn()
        committed = False
        try:
            missing_node_ids: set[tuple[str, str]] = set()
            inserted_nodes = 0
            reused_nodes = 0
            for node in request.nodes:
                view = tx.get_node_by_key(node.label, node.key)
                if view is None:
                    missing_node_ids.add((node.label, node.key))
                    inserted_nodes += 1
                else:
                    labels = sorted(str(label) for label in view.get("labels") or ())
                    props = dict(view.get("props") or {})
                    if labels != [node.label] or props != node.to_json()["properties"]:
                        raise GraphPublishConflictError(
                            f"existing node {node.label}:{node.key} differs"
                        )
                    reused_nodes += 1
            inserted_edges = 0
            reused_edges = 0
            missing_edges: list[PublishEdgeRecord] = []
            for edge in request.edges:
                if (
                    (edge.from_label, edge.from_key) in missing_node_ids
                    or (edge.to_label, edge.to_key) in missing_node_ids
                ):
                    missing_edges.append(edge)
                    inserted_edges += 1
                    continue
                view = tx.get_edge_by_triple(
                    {"labels": [edge.from_label], "key": edge.from_key},
                    {"labels": [edge.to_label], "key": edge.to_key},
                    edge.label,
                )
                if view is None:
                    missing_edges.append(edge)
                    inserted_edges += 1
                elif dict(view.get("props") or {}) != edge.to_json()["properties"]:
                    raise GraphPublishConflictError(
                        f"existing edge {edge.from_key}->{edge.to_key}:{edge.label} differs"
                    )
                else:
                    reused_edges += 1
            if self._barrier is not None:
                self._barrier.wait(timeout=5)
            for node in request.nodes:
                if (node.label, node.key) in missing_node_ids:
                    tx.upsert_node(
                        [node.label], node.key, props=node.to_json()["properties"]
                    )
            for edge in missing_edges:
                tx.upsert_edge(
                    {"labels": [edge.from_label], "key": edge.from_key},
                    {"labels": [edge.to_label], "key": edge.to_key},
                    edge.label,
                    props=edge.to_json()["properties"],
                )
            # Readback inside the same transaction before commit.
            for node in request.nodes:
                view = tx.get_node_by_key(node.label, node.key)
                if (
                    view is None
                    or sorted(str(label) for label in view.get("labels") or ())
                    != [node.label]
                    or dict(view.get("props") or {}) != node.to_json()["properties"]
                ):
                    raise GraphPublishPartialError("in-transaction node readback mismatch")
            for edge in request.edges:
                view = tx.get_edge_by_triple(
                    {"labels": [edge.from_label], "key": edge.from_key},
                    {"labels": [edge.to_label], "key": edge.to_key},
                    edge.label,
                )
                if view is None or dict(view.get("props") or {}) != edge.to_json()[
                    "properties"
                ]:
                    raise GraphPublishPartialError("in-transaction edge readback mismatch")
            readback = publish_records_digest(
                request.graph_id, request.nodes, request.edges
            )
            if self._tamper_readback:
                raise GraphPublishPartialError("injected readback mismatch")
            try:
                tx.commit()
                committed = True
            except OverGraphError as exc:
                if "transaction conflict" in str(exc).lower():
                    raise GraphPublishConflictError(str(exc)) from exc
                raise GraphPublishPartialError(str(exc)) from exc
            if self._fail_after_commit:
                raise GraphPublishPartialError("injected post-commit failure")
            # Post-commit readback through the public OverGraph connector.
            for node in request.nodes:
                view = self._db.get_node_by_key(node.label, node.key)
                if (
                    view is None
                    or sorted(view.labels) != [node.label]
                    or dict(view.props) != node.to_json()["properties"]
                ):
                    raise GraphPublishPartialError("post-commit node readback mismatch")
            for edge in request.edges:
                from_node = self._db.get_node_by_key(edge.from_label, edge.from_key)
                to_node = self._db.get_node_by_key(edge.to_label, edge.to_key)
                if from_node is None or to_node is None:
                    raise GraphPublishPartialError("post-commit endpoint missing")
                view = self._db.get_edge_by_triple(
                    from_node.id, to_node.id, edge.label
                )
                if view is None or dict(view.props) != edge.to_json()["properties"]:
                    raise GraphPublishPartialError("post-commit edge readback mismatch")
            return PublishRecordsReceipt(
                graph_id=request.graph_id,
                content_digest=request.content_digest,
                readback_digest=readback,
                inserted_node_count=inserted_nodes,
                inserted_edge_count=inserted_edges,
                reused_node_count=reused_nodes,
                reused_edge_count=reused_edges,
            )
        except (GraphPublishConflictError, GraphPublishPartialError):
            if not committed:
                try:
                    tx.rollback()
                except Exception:
                    pass
            raise
        except Exception as exc:  # noqa: BLE001 - failure after possible write
            if not committed:
                try:
                    tx.rollback()
                except Exception:
                    pass
            raise GraphPublishPartialError(str(exc)) from exc


@pytest.mark.asyncio
async def test_publish_records_inmemory_is_idempotent_conflict_safe_and_bounded() -> None:
    adapter = InMemoryGraphAdapter()
    boundary = GraphBoundary(adapter)
    await boundary.open_graph("g")
    journal = MemoryOperationJournal()
    budget, _ledger = _budget()
    runner = GraphOperationRunner(
        boundary,
        journal=journal,
        authorized_scopes={"scope"},
        budget=budget,
    )
    nodes = [
        {
            "label": "Thing",
            "key": "n1",
            "properties": {"text": "PAYLOAD_SENTINEL", "locator": "chars:0-4"},
        },
        {"label": "Thing", "key": "n2", "properties": {"v": 2}},
    ]
    edges = [
        {
            "from_label": "Thing",
            "from_key": "n1",
            "to_label": "Thing",
            "to_key": "n2",
            "label": "LINKS",
            "properties": {"weight": 1},
        }
    ]
    envelope = _envelope("g", nodes, edges)
    result = await runner.execute(envelope)
    value = result.value
    assert isinstance(value, PublishRecordsResult)
    expected_digest = publish_records_digest(
        "g",
        tuple(
            PublishNodeRecord(item["label"], item["key"], item["properties"])
            for item in nodes
        ),
        tuple(
            PublishEdgeRecord(**{k: item[k] for k in ("from_label", "from_key", "to_label", "to_key", "label", "properties")})
            for item in edges
        ),
    )
    assert value.content_digest == expected_digest
    assert value.readback_digest == expected_digest
    assert value.node_count == 2 and value.edge_count == 1
    assert value.inserted_node_count == 2 and value.inserted_edge_count == 1
    assert value.reused_node_count == 0 and value.reused_edge_count == 0
    events = await journal.read(envelope.idempotency_key)
    result_event = next(event for event in events if event["kind"] == "result")
    result_encoded = json.dumps(result_event["metadata"]["value"], sort_keys=True)
    assert "PAYLOAD_SENTINEL" not in result_encoded
    assert "chars:0-4" not in result_encoded
    journal_encoded = json.dumps(events, sort_keys=True, default=str)
    assert "PAYLOAD_SENTINEL" not in journal_encoded
    assert "chars:0-4" not in journal_encoded

    # New invocation over the same exact records reuses without rewriting.
    reused = await runner.execute(
        _envelope("g", nodes, edges, invocation_id="publish-2")
    )
    assert reused.replayed is False
    assert isinstance(reused.value, PublishRecordsResult)
    assert reused.value.inserted_node_count == 0
    assert reused.value.inserted_edge_count == 0
    assert reused.value.reused_node_count == 2
    assert reused.value.reused_edge_count == 1
    assert reused.value.content_digest == expected_digest

    # Same envelope replays the receipt without adapter dispatch.
    replayed = await runner.execute(envelope)
    assert replayed.replayed is True
    assert replayed.value == value

    # Different records under the same journal identity fail closed.
    changed = _envelope(
        "g",
        [{"label": "Thing", "key": "n1", "properties": {"v": 99}}],
        [],
    )
    with pytest.raises(OperationReplayError):
        await runner.execute(changed)

    # Existing different content on a target identity is a conflict before mutation.
    conflict_nodes = [
        nodes[0],
        {"label": "Thing", "key": "n2", "properties": {"v": 999}},
        {"label": "Thing", "key": "n3", "properties": {"v": 3}},
    ]
    conflict_journal = MemoryOperationJournal()
    conflict_runner = GraphOperationRunner(
        boundary,
        journal=conflict_journal,
        authorized_scopes={"scope"},
        budget=_budget()[0],
    )
    with pytest.raises(OperationPublishConflictError):
        await conflict_runner.execute(
            _envelope("g", conflict_nodes, [], invocation_id="conflict-1")
        )
    conflict_events = [
        event
        for key in conflict_journal.keys()
        for event in await conflict_journal.read(key)
    ]
    assert all(event.get("kind") != "result" for event in conflict_events)
    # The conflicting existing node stays untouched and no n3 was inserted.
    state = adapter._graphs["g"]  # type: ignore[attr-defined]
    assert state.nodes["n2"].properties["v"] == 2
    assert "n3" not in state.nodes


@pytest.mark.asyncio
async def test_publish_records_validation_and_capability_fail_closed() -> None:
    adapter = InMemoryGraphAdapter(
        capabilities=replace(GraphCapabilities.full(), publish_records=False)
    )
    boundary = GraphBoundary(adapter)
    await boundary.open_graph("g")
    journal = MemoryOperationJournal()
    runner = GraphOperationRunner(
        boundary,
        journal=journal,
        authorized_scopes={"scope"},
        budget=_budget()[0],
    )
    with pytest.raises(OperationCapabilityError) as caught:
        await runner.execute(
            _envelope(
                "g",
                [{"label": "Thing", "key": "a", "properties": {}}],
            )
        )
    assert caught.value.capability == "publish_records"
    capability_events = [
        event
        for key in journal.keys()
        for event in await journal.read(key)
    ]
    assert all(
        event.get("kind") not in {"started", "result"}
        for event in capability_events
    )

    capable = GraphBoundary(InMemoryGraphAdapter())
    await capable.open_graph("g")
    valid_runner = GraphOperationRunner(
        capable,
        journal=MemoryOperationJournal(),
        authorized_scopes={"scope"},
        budget=_budget()[0],
    )
    with pytest.raises(OperationInputError):
        await valid_runner.execute(
            _envelope(
                "g",
                [
                    {"label": "Thing", "key": "a", "properties": {}},
                    {"label": "Thing", "key": "a", "properties": {}},
                ],
            )
        )
    with pytest.raises(OperationInputError):
        await valid_runner.execute(
            _envelope(
                "g",
                [{"label": "Thing", "key": "a", "properties": {}}],
                [
                    {
                        "from_label": "Thing",
                        "from_key": "a",
                        "to_label": "Thing",
                        "to_key": "missing",
                        "label": "LINKS",
                        "properties": {},
                    }
                ],
            )
        )
    with pytest.raises(OperationInputError):
        await valid_runner.execute(
            _envelope(
                "g",
                [
                    {"label": "Thing", "key": "same", "properties": {}},
                    {"label": "Other", "key": "same", "properties": {}},
                ],
            )
        )
    with pytest.raises(OperationInputError):
        await valid_runner.execute(
            _envelope(
                "g",
                [{"label": "Thing", "key": "a", "properties": {}, "extra": 1}],
            )
        )
    with pytest.raises(OperationInputError):
        await valid_runner.execute(_envelope("g", [], []))


@pytest.mark.asyncio
async def test_publish_records_partial_failure_has_no_result_and_leaves_pending_budget(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class PartialAdapter(InMemoryGraphAdapter):
        async def publish_records(
            self, request: PublishRecordsRequest
        ) -> PublishRecordsReceipt:
            raise GraphPublishPartialError("injected partial failure")

    boundary = GraphBoundary(PartialAdapter())
    await boundary.open_graph("g")
    journal = MemoryOperationJournal()
    budget, ledger = _budget()
    runner = GraphOperationRunner(
        boundary,
        journal=journal,
        authorized_scopes={"scope"},
        budget=budget,
    )
    envelope = _envelope(
        "g", [{"label": "Thing", "key": "a", "properties": {"v": 1}}]
    )
    with pytest.raises(OperationPublishMutationError) as caught:
        await runner.execute(envelope)
    assert caught.value.cause == "publish_mutation_failed"
    events = await journal.read(envelope.idempotency_key)
    assert events and all(event.get("kind") != "result" for event in events)
    pending = budget.pending()
    assert len(pending) == 1
    assert ledger.release_calls == []
    budget.reconcile_invocation(pending[0].request.invocation_id, release=True)
    with pytest.raises(OperationReplayError):
        await runner.execute(envelope)


@pytest.mark.asyncio
async def test_publish_records_tampered_backend_receipt_fails_closed() -> None:
    class BadReceiptAdapter(InMemoryGraphAdapter):
        async def publish_records(
            self, request: PublishRecordsRequest
        ) -> PublishRecordsReceipt:
            receipt = await super().publish_records(request)
            return replace(receipt, readback_digest="0" * 64)

    boundary = GraphBoundary(BadReceiptAdapter())
    await boundary.open_graph("g")
    journal = MemoryOperationJournal()
    budget, _ledger = _budget()
    runner = GraphOperationRunner(
        boundary,
        journal=journal,
        authorized_scopes={"scope"},
        budget=budget,
    )
    envelope = _envelope(
        "g", [{"label": "Thing", "key": "a", "properties": {"v": 1}}]
    )
    with pytest.raises(OperationPublishMutationError) as caught:
        await runner.execute(envelope)
    assert caught.value.cause == "publish_readback_mismatch"
    assert all(
        event.get("kind") != "result"
        for event in await journal.read(envelope.idempotency_key)
    )
    assert len(budget.pending()) == 1


@pytest.mark.asyncio
async def test_publish_records_real_overgraph_transactional_and_conflict(
    tmp_path: Path,
) -> None:
    path = str(tmp_path / "publish.og")
    adapter = _OverGraphPublishAdapter(path)
    boundary = GraphBoundary(adapter)
    await boundary.open_graph("overgraph")
    journal = MemoryOperationJournal()
    runner = GraphOperationRunner(
        boundary,
        journal=journal,
        authorized_scopes={"scope"},
        budget=_budget()[0],
    )
    nodes = [
        {
            "label": "Thing",
            "key": "n1",
            "properties": {"locator": "chars:0-4", "title": "café"},
        },
        {"label": "Thing", "key": "n2", "properties": {"v": 2}},
    ]
    edges = [
        {
            "from_label": "Thing",
            "from_key": "n1",
            "to_label": "Thing",
            "to_key": "n2",
            "label": "LINKS",
            "properties": {"locator": "chars:5-8"},
        }
    ]
    envelope = _envelope("overgraph", nodes, edges)
    result = await runner.execute(envelope)
    value = result.value
    assert isinstance(value, PublishRecordsResult)
    assert value.inserted_node_count == 2
    assert value.inserted_edge_count == 1
    assert value.readback_digest == value.content_digest
    db = adapter._db
    assert db is not None
    n1 = db.get_node_by_key("Thing", "n1")
    n2 = db.get_node_by_key("Thing", "n2")
    assert n1 is not None and n2 is not None
    assert dict(n1.props) == nodes[0]["properties"]
    assert dict(n2.props) == nodes[1]["properties"]
    edge = db.get_edge_by_triple(n1.id, n2.id, "LINKS")
    assert edge is not None and dict(edge.props) == edges[0]["properties"]

    # Replay and new invocation reuse without rewriting.
    reused = await runner.execute(
        _envelope("overgraph", nodes, edges, invocation_id="publish-2")
    )
    assert isinstance(reused.value, PublishRecordsResult)
    assert reused.value.inserted_node_count == 0
    assert reused.value.reused_node_count == 2
    assert reused.value.reused_edge_count == 1
    assert reused.value.content_digest == value.content_digest
    assert (await runner.execute(envelope)).replayed is True

    # Conflict in one node aborts the whole batch before any write.
    conflict_nodes = [
        nodes[0],
        {"label": "Thing", "key": "n2", "properties": {"v": 999}},
        {"label": "Thing", "key": "n3", "properties": {"v": 3}},
    ]
    with pytest.raises(OperationPublishConflictError):
        await runner.execute(
            _envelope(
                "overgraph", conflict_nodes, [], invocation_id="conflict-1"
            )
        )
    db = adapter._db
    assert db is not None
    assert db.get_node_by_key("Thing", "n3") is None
    assert dict(db.get_node_by_key("Thing", "n2").props) == {"v": 2}

    # Edge property conflict also fails closed without overwrite.
    with pytest.raises(OperationPublishConflictError):
        await runner.execute(
            _envelope(
                "overgraph",
                nodes,
                [
                    {
                        **edges[0],
                        "properties": {"locator": "chars:different"},
                    }
                ],
                invocation_id="conflict-edge",
            )
        )
    adapter.close()


@pytest.mark.asyncio
async def test_publish_records_real_overgraph_concurrent_compare_insert_no_toctou(
    tmp_path: Path,
) -> None:
    path = str(tmp_path / "race.og")
    barrier = threading.Barrier(2)
    shared_db = OverGraph.open(path, create_if_missing=True)
    first = _OverGraphPublishAdapter(path, barrier=barrier, shared_db=shared_db)
    second = _OverGraphPublishAdapter(path, barrier=barrier, shared_db=shared_db)
    boundary_a = GraphBoundary(first)
    boundary_b = GraphBoundary(second)
    await boundary_a.open_graph("overgraph")
    await boundary_b.open_graph("overgraph")
    runner_a = GraphOperationRunner(
        boundary_a,
        journal=MemoryOperationJournal(),
        authorized_scopes={"scope"},
        budget=_budget()[0],
    )
    runner_b = GraphOperationRunner(
        boundary_b,
        journal=MemoryOperationJournal(),
        authorized_scopes={"scope"},
        budget=_budget()[0],
    )
    env_a = _envelope(
        "overgraph",
        [{"label": "Thing", "key": "race", "properties": {"who": "a"}}],
        [],
        run_id="run-a",
        invocation_id="publish-a",
    )
    env_b = _envelope(
        "overgraph",
        [{"label": "Thing", "key": "race", "properties": {"who": "b"}}],
        [],
        run_id="run-b",
        invocation_id="publish-b",
    )
    outcomes = await asyncio.gather(
        runner_a.execute(env_a),
        runner_b.execute(env_b),
        return_exceptions=True,
    )
    successes = [item for item in outcomes if not isinstance(item, BaseException)]
    conflicts = [
        item
        for item in outcomes
        if isinstance(item, OperationPublishConflictError)
    ]
    assert len(successes) == 1
    assert len(conflicts) == 1
    assert isinstance(successes[0].value, PublishRecordsResult)
    node = shared_db.get_node_by_key("Thing", "race")
    assert node is not None
    assert dict(node.props) in ({"who": "a"}, {"who": "b"})
    listed = shared_db.get_nodes_by_labels(["Thing"])
    assert [
        (item.id, item.key, sorted(item.labels)) for item in listed
    ] == [(node.id, node.key, sorted(node.labels))]
    first.close()
    second.close()
    shared_db.close()


@pytest.mark.asyncio
async def test_publish_records_real_overgraph_partial_and_readback_failure(
    tmp_path: Path,
) -> None:
    path = str(tmp_path / "partial.og")
    failing = _OverGraphPublishAdapter(path, fail_after_commit=True)
    boundary = GraphBoundary(failing)
    await boundary.open_graph("overgraph")
    journal = MemoryOperationJournal()
    budget, _ledger = _budget()
    runner = GraphOperationRunner(
        boundary,
        journal=journal,
        authorized_scopes={"scope"},
        budget=budget,
    )
    envelope = _envelope(
        "overgraph",
        [{"label": "Thing", "key": "p1", "properties": {"v": 1}}],
    )
    with pytest.raises(OperationPublishMutationError) as caught:
        await runner.execute(envelope)
    assert caught.value.cause == "publish_mutation_failed"
    assert all(
        event.get("kind") != "result"
        for event in await journal.read(envelope.idempotency_key)
    )
    assert len(budget.pending()) == 1
    # The committed record is visible (no rollback claim) but no success receipt.
    db = failing._db
    assert db is not None
    assert db.get_node_by_key("Thing", "p1") is not None
    failing.close()

    tampering = _OverGraphPublishAdapter(
        str(tmp_path / "tamper.og"), tamper_readback=True
    )
    boundary2 = GraphBoundary(tampering)
    await boundary2.open_graph("overgraph")
    journal2 = MemoryOperationJournal()
    runner2 = GraphOperationRunner(
        boundary2,
        journal=journal2,
        authorized_scopes={"scope"},
        budget=_budget()[0],
    )
    env2 = _envelope(
        "overgraph",
        [{"label": "Thing", "key": "p2", "properties": {"v": 2}}],
    )
    with pytest.raises(OperationPublishMutationError) as caught2:
        await runner2.execute(env2)
    assert caught2.value.cause == "publish_mutation_failed"
    db = tampering._db
    assert db is not None
    assert db.get_node_by_key("Thing", "p2") is None
    tampering.close()


def test_publish_records_inputs_roundtrip_and_lossless_digest() -> None:
    inputs = PublishRecordsInputs(
        graph_id="g",
        nodes=(
            PublishNodeRecord("Thing", "n", {"text": "café"}),
        ),
        edges=(),
    )
    payload = inputs.to_json()
    parsed = PublishRecordsInputs.from_json(payload)
    assert parsed == inputs
    assert publish_records_digest("g", inputs.nodes, inputs.edges) != publish_records_digest(
        "g",
        (PublishNodeRecord("Thing", "n", {"text": "café"}),),
        (),
    )
    assert publish_records_digest(
        "g",
        (PublishNodeRecord("Thing", "n", {"text": "a\r\nb"}),),
        (),
    ) != publish_records_digest(
        "g",
        (PublishNodeRecord("Thing", "n", {"text": "a\nb"}),),
        (),
    )
    def envelope(text: str) -> OperationEnvelope:
        return OperationEnvelope.graph_publish_records(
            PublishRecordsInputs(
                graph_id="g",
                nodes=(PublishNodeRecord("Thing", "n", {"text": text}),),
                edges=(),
            ),
            auth_scope="scope",
            run_id="run",
            invocation_id="publish-1",
        )

    assert envelope("cafe\u0301").input_digest != envelope("caf\u00e9").input_digest
    assert envelope("a\r\nb").input_digest != envelope("a\nb").input_digest
    result = PublishRecordsResult(
        graph_id="g",
        content_digest="a" * 64,
        readback_digest="a" * 64,
        node_count=1,
        edge_count=0,
        inserted_node_count=1,
        inserted_edge_count=0,
        reused_node_count=0,
        reused_edge_count=0,
    )
    assert PublishRecordsResult.from_json(result.to_json()) == result
    with pytest.raises(OperationInputError):
        PublishRecordsResult.from_json(
            {**result.to_json(), "readback_digest": "b" * 64}
        )
