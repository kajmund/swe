"""Focused offline tests for save, load, and combine.

Oracles are digests, snapshot versions, fingerprints, counts, typed errors,
and provenance ids.  No live Traverse, no network, no gold file.
"""

from __future__ import annotations

import ast
import hashlib
import json
from pathlib import Path
from typing import Any

import pytest
from swe.budget import BudgetOutcome, BudgetRequest, RuntimeBudget
from swe.graph_boundary import (
    EdgeRecord,
    GraphBoundary,
    GraphCapabilities,
    GraphMutation,
    GraphSnapshot,
    InMemoryGraphAdapter,
    NodeRecord,
)
from swe.graph_operation import (
    EVENT_RESULT,
    EVENT_STARTED,
    GRAPH_OPERATION_JOURNAL_NAMESPACE,
    MERGE_OPERATION_ID,
    PERSIST_OPERATION_ID,
    RESTORE_OPERATION_ID,
    GraphOperationRunner,
    MemoryOperationJournal,
    OperationAuthorizationError,
    OperationBudget,
    OperationCapabilityError,
    OperationForbiddenError,
    OperationInputError,
    OperationReplayError,
    RunStoreOperationJournal,
)
from swe.run_store import MemoryRunStore

SCOPE = "tenant-a"
RUN = "run-slc"
VENDOR = GraphCapabilities(query=True, mutate=True, pagination=True, snapshot=True)
SEALED = ("b8a10c7c", "0d2401e0", "de675e37")
FORBIDDEN_KEYS = frozenset(
    {
        "answer",
        "answer_key",
        "answer_keys",
        "answers",
        "arm_output",
        "arm_outputs",
        "arm_score",
        "arm_scores",
        "coverage",
        "gold",
        "label",
        "labels",
        "prior_answer_is_evidence",
        "relevance",
        "relevance_regex",
        "relevant",
        "score",
        "scores",
    }
)


def canonical(value: object) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode("ascii")


def digest_of(value: object) -> str:
    payload = value if isinstance(value, bytes) else canonical(value)
    return hashlib.sha256(payload).hexdigest()


def pipe_candidate(source: str, version: str, locator: str, content: str) -> str:
    return hashlib.sha256(f"{source}|{version}|{locator}|{content}".encode()).hexdigest()


def reject_facit(value: object, *, key: str | None = None) -> None:
    if key in FORBIDDEN_KEYS or key == "g1":
        raise ValueError("FORBIDDEN")
    if isinstance(value, str) and (value in SEALED or value == "G1" or any(token in value and not _hex64(value) for token in SEALED)):
        raise ValueError("FORBIDDEN")
    if isinstance(value, dict):
        for name, item in value.items():
            reject_facit(item, key=str(name))
    elif isinstance(value, (list, tuple)):
        for item in value:
            reject_facit(item)


def _hex64(value: str) -> bool:
    return len(value) == 64 and all(char in "0123456789abcdef" for char in value)


def structural_node(
    node_id: str,
    source: str,
    version: str,
    locator: str,
    content: str,
    **extra: object,
) -> NodeRecord:
    properties: dict[str, object] = {
        "source_id": source,
        "document_version": version,
        "locator": locator,
        "content_hash": content,
        "source_policy_version": extra.pop("source_policy_version", "policy-1"),
    }
    # Fixtures that mean "admitted" say so. Production must not invent the plane.
    if "trust_plane" not in extra:
        properties["trust_plane"] = "admitted"
    properties.update(extra)
    reject_facit(properties)
    return NodeRecord(node_id=node_id, kinds=("passage",), properties=properties)


def structural_edge(
    edge_id: str,
    source: str,
    target: str,
    kind: str = "relation",
    **properties: object,
) -> EdgeRecord:
    reject_facit(properties)
    return EdgeRecord(
        edge_id=edge_id,
        source_id=source,
        target_id=target,
        kind=kind,
        properties=properties,
    )


class CountingAdapter(InMemoryGraphAdapter):
    def __init__(self, journal: RunStoreOperationJournal, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self.journal = journal
        self.key = ""
        self.armed = False
        self.calls: list[str] = []
        self.mutated_graphs: list[str] = []

    async def _guard(self, name: str) -> None:
        self.calls.append(name)
        if not self.armed:
            return
        events = await self.journal.read(self.key)
        if not any(event.get("kind") == EVENT_STARTED for event in events):
            raise RuntimeError(f"{name} entered with no journal mark")

    async def open(self, graph_id: str):  # type: ignore[no-untyped-def]
        await self._guard("open")
        return await super().open(graph_id)

    async def snapshot(self):  # type: ignore[no-untyped-def]
        await self._guard("snapshot")
        return await super().snapshot()

    async def mutate(self, mutations, *, provenance=None):  # type: ignore[no-untyped-def]
        await self._guard("mutate")
        self.mutated_graphs.append(self._open_graph or "")
        return await super().mutate(mutations, provenance=provenance)

    async def restore(self, state):  # type: ignore[no-untyped-def]
        await self._guard("restore")
        return await super().restore(state)

    async def query_nodes(self, pattern, *, limit=100, cursor=None):  # type: ignore[no-untyped-def]
        await self._guard("query")
        return await super().query_nodes(pattern, limit=limit, cursor=cursor)

    async def query_edges(self, pattern, *, limit=100, cursor=None):  # type: ignore[no-untyped-def]
        await self._guard("query")
        return await super().query_edges(pattern, limit=limit, cursor=cursor)


class FailingProjection(CountingAdapter):
    async def restore(self, state):  # type: ignore[no-untyped-def]
        await self._guard("restore")
        raise RuntimeError("projection failed before commit")


class _Ledger:
    def __init__(self) -> None:
        self.calls: list[tuple[str, int]] = []
        self.spent_milli = 0
        self._holds: dict[int, int] = {}
        self._next = 1

    def reserve(self, *, run_id: str, account: str, amount_milli: int, key: str) -> int:
        hold = self._next
        self._next += 1
        self._holds[hold] = amount_milli
        self.calls.append(("reserve", amount_milli))
        return hold

    def settle(self, *, reservation_id: int, spent_milli: int, key: str) -> None:
        self.calls.append(("settle", spent_milli))
        self.spent_milli += spent_milli
        self._holds.pop(reservation_id, None)

    def release(self, *, reservation_id: int, key: str) -> None:
        self.calls.append(("release", 0))
        self._holds.pop(reservation_id, None)

    def lookup(self, *, key: str):  # type: ignore[no-untyped-def]
        return None

    def balance(self, *, account: str):  # type: ignore[no-untyped-def]
        reserved = sum(self._holds.values())
        return {
            "allocated": 10_000,
            "incoming": 0,
            "outgoing": 0,
            "spent": self.spent_milli,
            "reserved": reserved,
            "available": 10_000 - self.spent_milli - reserved,
        }

    def events(self):  # type: ignore[no-untyped-def]
        return ()


class _Policy:
    def reserve(self, request: BudgetRequest) -> int:
        return 10

    def settle(self, request: BudgetRequest, outcome: BudgetOutcome) -> int:
        return 4 if outcome.ok else 0


def make_journal(run_id: str = RUN) -> tuple[MemoryRunStore, RunStoreOperationJournal]:
    store = MemoryRunStore()
    return store, RunStoreOperationJournal(store, run_id)


def runner_for(
    boundary: GraphBoundary,
    journal: RunStoreOperationJournal,
    *,
    run_id: str = RUN,
    scopes: set[str] | None = None,
    budget: RuntimeBudget | None = None,
    active: str | None = RUN,
) -> GraphOperationRunner:
    return GraphOperationRunner(
        boundary,
        journal=journal,
        authorized_scopes=scopes or {SCOPE},
        budget=budget,
        active_run_id=active,
    )


def peek(adapter: InMemoryGraphAdapter, graph_id: str) -> GraphSnapshot | None:
    state = adapter._graphs.get(graph_id)
    if state is None:
        return None
    return GraphSnapshot(
        graph_id=graph_id,
        version=state.version,
        nodes=tuple(sorted(state.nodes.values(), key=lambda node: node.node_id)),
        edges=tuple(
            sorted(state.edges.values(), key=lambda edge: (edge.source_id, edge.target_id, edge.kind, edge.edge_id))
        ),
    )


def arm(adapter: CountingAdapter, key: str) -> None:
    adapter.key = key
    adapter.calls.clear()
    adapter.mutated_graphs.clear()
    adapter.armed = True


async def open_boundary(
    graph_id: str,
    nodes: list[NodeRecord],
    edges: list[EdgeRecord],
    *,
    journal: RunStoreOperationJournal,
    capabilities: GraphCapabilities | None = None,
    adapter: CountingAdapter | None = None,
) -> tuple[CountingAdapter, GraphBoundary]:
    adapter = adapter or CountingAdapter(journal, capabilities=capabilities)
    boundary = GraphBoundary(adapter)
    await boundary.open_graph(graph_id)
    mutations = [GraphMutation.upsert_node(node) for node in nodes]
    mutations.extend(GraphMutation.upsert_edge(edge) for edge in edges)
    if mutations:
        await boundary.mutate(*mutations)
    return adapter, boundary


def policy(*, precedence: bool = False, current: str | None = None) -> dict[str, object]:
    body: dict[str, object] = {"declarative": True, "current_version_precedence": precedence}
    if current is not None:
        body["current_document_version"] = current
    return body


def base_sha(artifact: dict[str, Any]) -> str:
    collection = artifact["collection"]
    public = [
        {
            "candidate_id": item["candidate_id"],
            "content_hash": item["content_hash"],
            "document_version": item["document_version"],
            "locator": item["locator"],
            "source_id": item["source_id"],
        }
        for item in collection["provenance"]
    ]
    return digest_of(
        {
            "candidate_ids": list(collection["candidate_ids"]),
            "provenance": public,
            "source_policy_version": collection["source_policy_version"],
        }
    )


def assert_unchanged(before: GraphSnapshot | None, adapter: InMemoryGraphAdapter, graph_id: str) -> None:
    after = peek(adapter, graph_id)
    if before is None:
        assert after is None
        return
    assert after is not None
    assert after.fingerprint == before.fingerprint
    assert after.version == before.version
    assert [node.node_id for node in after.nodes] == [node.node_id for node in before.nodes]
    assert [edge.edge_id for edge in after.edges] == [edge.edge_id for edge in before.edges]


def journal_text(store: MemoryRunStore, run_id: str = RUN) -> str:
    key = f"{run_id}:{GRAPH_OPERATION_JOURNAL_NAMESPACE}"
    return json.dumps(store.journals.get(key, []))


async def test_slc_v1_persist_matches_snapshot_and_collection() -> None:
    store, journal = make_journal()
    nodes = [
        structural_node("b", "src", "v1", "loc-b", "hash-b"),
        structural_node("a", "src", "v1", "loc-a", "hash-a"),
    ]
    edges = [structural_edge("e2", "b", "a", "relation"), structural_edge("e1", "a", "b", "cites")]
    adapter, boundary = await open_boundary("g", nodes, edges, journal=journal)
    snap = peek(adapter, "g")
    assert snap is not None
    runner = runner_for(boundary, journal)
    envelope = runner_envelope = _persist(runner, "g", "inv-v1")
    arm(adapter, envelope.idempotency_key)
    result = await runner.run(envelope)
    artifact = dict(result.value.artifact)
    assert artifact["format"] == "swe.graph-state/1"
    assert artifact["version"] == snap.version
    assert artifact["fingerprint"] == snap.fingerprint
    assert result.value.digest == digest_of(canonical(artifact))
    assert [node["id"] for node in artifact["nodes"]] == ["a", "b"]
    assert [(edge["source"], edge["target"], edge["kind"], edge["id"]) for edge in artifact["edges"]] == [
        ("a", "b", "cites", "e1"),
        ("b", "a", "relation", "e2"),
    ]
    assert artifact["collection"]["candidate_ids"] == sorted(
        [pipe_candidate("src", "v1", "loc-a", "hash-a"), pipe_candidate("src", "v1", "loc-b", "hash-b")]
    )
    assert artifact["collection"]["base_sha256"] == base_sha(artifact)
    assert artifact["collection"]["source_policy_version"] == "policy-1"
    assert {item["locator"] for item in artifact["collection"]["provenance"]} == {"loc-a", "loc-b"}
    stored = runner.state_store.records[result.value.digest]
    assert stored == canonical(artifact)
    assert runner_envelope.invocation_id == result.invocation_id
    assert store.journals[f"{RUN}:{GRAPH_OPERATION_JOURNAL_NAMESPACE}"]


def _persist(runner: GraphOperationRunner, graph_id: str, invocation: str, *, budget: OperationBudget | None = None):  # type: ignore[no-untyped-def]
    return __import__("swe.graph_operation", fromlist=["OperationEnvelope"]).OperationEnvelope.persist_state(
        {"graph_id": graph_id},
        auth_scope=SCOPE,
        run_id=RUN,
        invocation_id=invocation,
        budget=budget,
    )


def _restore(artifact: dict[str, Any], digest: str, graph_id: str, invocation: str, *, backend: str = "A2", budget=None):  # type: ignore[no-untyped-def]
    from swe.graph_operation import OperationEnvelope

    body: dict[str, Any] = {"graph_id": graph_id, "digest": digest, "artifact": artifact, "backend": backend}
    return OperationEnvelope.restore_state(
        body, auth_scope=SCOPE, run_id=RUN, invocation_id=invocation, budget=budget
    )


def _merge(bases: list[dict[str, Any]], invocation: str, *, question: str = "q-1", need: str = "n-1", merge_policy=None, budget=None):  # type: ignore[no-untyped-def]
    from swe.graph_operation import OperationEnvelope

    return OperationEnvelope.merge_collections(
        {
            "graph_id": "scratch",
            "question_id": question,
            "need_id": need,
            "policy": policy() if merge_policy is None else merge_policy,
            "bases": bases,
        },
        auth_scope=SCOPE,
        run_id=RUN,
        invocation_id=invocation,
        budget=budget,
    )


async def _persist_pair(graph_id: str = "g") -> tuple[Any, Any, Any, Any]:
    store, journal = make_journal()
    nodes = [structural_node("n1", "src", "v1", "loc", "hash-1")]
    edges = [structural_edge("e1", "n1", "n1", "relation")]
    adapter, boundary = await open_boundary(graph_id, nodes, edges, journal=journal)
    runner = runner_for(boundary, journal)
    envelope = _persist(runner, graph_id, "inv-seed")
    arm(adapter, envelope.idempotency_key)
    result = await runner.run(envelope)
    return store, journal, runner, result


async def test_slc_v2_second_persist_keeps_the_same_bytes() -> None:
    _store, journal, runner, first = await _persist_pair()
    adapter = runner.boundary.adapter
    assert isinstance(adapter, CountingAdapter)
    before = peek(adapter, "g")
    raw = runner.state_store.records[first.value.digest]
    envelope = _persist(runner, "g", "inv-again")
    arm(adapter, envelope.idempotency_key)
    second = await runner.run(envelope)
    assert second.value.digest == first.value.digest
    assert runner.state_store.records[first.value.digest] is raw
    assert peek(adapter, "g") is not None
    assert peek(adapter, "g").version == before.version  # type: ignore[union-attr]
    assert "mutate" not in adapter.calls


async def test_slc_v3_new_version_keeps_the_old_digest() -> None:
    _store, journal, runner, first = await _persist_pair()
    adapter = runner.boundary.adapter
    assert isinstance(adapter, CountingAdapter)
    adapter.armed = False
    await runner.boundary.mutate(
        GraphMutation.upsert_node(structural_node("n2", "src", "v1", "loc-2", "hash-2"))
    )
    envelope = _persist(runner, "g", "inv-v3")
    arm(adapter, envelope.idempotency_key)
    second = await runner.run(envelope)
    assert second.value.digest != first.value.digest
    assert second.value.version != first.value.version
    assert runner.state_store.records[first.value.digest] == canonical(dict(first.value.artifact))
    fresh_store, fresh_journal = make_journal("run-old")
    fresh_adapter, fresh_boundary = await open_boundary("g", [], [], journal=fresh_journal)
    fresh = runner_for(fresh_boundary, fresh_journal, run_id="run-old", active="run-old")
    restore = _restore(dict(first.value.artifact), first.value.digest, "g", "inv-old")
    restore = _with_run(restore, "run-old")
    arm(fresh_adapter, restore.idempotency_key)
    loaded = await fresh.run(restore)
    assert loaded.value.version == first.value.version
    assert loaded.value.fingerprint == first.value.fingerprint
    assert runner.state_store.records[second.value.digest]


def _with_run(envelope, run_id: str):  # type: ignore[no-untyped-def]
    from swe.graph_operation import OperationEnvelope

    return OperationEnvelope(
        inputs=dict(envelope.to_json()["inputs"]),
        name=envelope.name,
        version=envelope.version,
        auth_scope=envelope.auth_scope,
        run_id=run_id,
        invocation_id=envelope.invocation_id,
        budget=envelope.budget,
    )


async def test_slc_v4_bad_format_or_fingerprint_is_rejected_before_mutate() -> None:
    _store, _journal, runner, result = await _persist_pair()
    artifact = dict(result.value.artifact)
    target, target_journal = make_journal("run-v4")
    adapter, boundary = await open_boundary("g", [structural_node("keep", "src", "v1", "keep", "hash-keep")], [], journal=target_journal)
    fresh = runner_for(boundary, target_journal, run_id="run-v4", active="run-v4")
    before = peek(adapter, "g")
    bad_format = dict(artifact)
    bad_format["format"] = "other/1"
    digest = digest_of(bad_format)
    envelope = _with_run(_restore(bad_format, digest, "g", "inv-format"), "run-v4")
    arm(adapter, envelope.idempotency_key)
    with pytest.raises(OperationInputError):
        await fresh.run(envelope)
    assert_unchanged(before, adapter, "g")
    assert "mutate" not in adapter.calls
    bad_fp = dict(artifact)
    bad_fp["fingerprint"] = "0" * 64
    envelope = _with_run(_restore(bad_fp, digest_of(bad_fp), "g", "inv-fp"), "run-v4")
    arm(adapter, envelope.idempotency_key)
    with pytest.raises(OperationInputError, match="fingerprint"):
        await fresh.run(envelope)
    assert_unchanged(before, adapter, "g")
    bad_version = dict(artifact)
    bad_version["version"] = "7"
    envelope = _with_run(_restore(bad_version, digest_of(bad_version), "g", "inv-ver"), "run-v4")
    arm(adapter, envelope.idempotency_key)
    with pytest.raises(OperationInputError):
        await fresh.run(envelope)
    assert "mutate" not in adapter.calls
    assert target.journals


async def test_slc_v5_and_c2_a2_restore_replays_into_a_fresh_graph() -> None:
    _store, _journal, _runner, result = await _persist_pair()
    artifact = dict(result.value.artifact)
    store, journal = make_journal("run-a2")
    adapter, boundary = await open_boundary("g", [], [], journal=journal)
    fresh = runner_for(boundary, journal, run_id="run-a2", active="run-a2")
    envelope = _with_run(_restore(artifact, result.value.digest, "g", "inv-a2", backend="A2"), "run-a2")
    arm(adapter, envelope.idempotency_key)
    loaded = await fresh.run(envelope)
    snap = peek(adapter, "g")
    assert snap is not None
    assert loaded.value.backend == "A2"
    assert snap.version == artifact["version"]
    assert snap.fingerprint == artifact["fingerprint"]
    assert len(snap.nodes) == len(artifact["nodes"])
    assert len(snap.edges) == len(artifact["edges"])
    assert sorted(edge.kind for edge in snap.edges) == sorted(edge["kind"] for edge in artifact["edges"])
    assert "mutate" not in adapter.calls
    assert "restore" in adapter.calls
    assert store.journals


async def test_slc_c1_and_n3_missing_restore_is_not_an_empty_success() -> None:
    _store, _journal, _runner, result = await _persist_pair()
    store, journal = make_journal("run-c1")
    adapter, boundary = await open_boundary(
        "g",
        [structural_node("keep", "src", "v1", "keep", "hash-keep")],
        [],
        journal=journal,
        capabilities=VENDOR,
    )
    fresh = runner_for(boundary, journal, run_id="run-c1", active="run-c1")
    before = peek(adapter, "g")
    envelope = _with_run(_restore(dict(result.value.artifact), result.value.digest, "g", "inv-c1"), "run-c1")
    arm(adapter, envelope.idempotency_key)
    with pytest.raises(OperationCapabilityError) as caught:
        await fresh.run(envelope)
    assert caught.value.capability == "restore"
    assert_unchanged(before, adapter, "g")
    assert adapter.calls == []
    assert EVENT_RESULT not in journal_text(store, "run-c1")


async def test_slc_c3_and_n6_a2_failure_does_not_fall_back() -> None:
    _store, _journal, _runner, result = await _persist_pair()
    vendor = CountingAdapter(RunStoreOperationJournal(MemoryRunStore(), "vendor"))
    _vstore, journal = make_journal("run-c3")
    adapter = FailingProjection(journal, capabilities=GraphCapabilities.full())
    boundary = GraphBoundary(adapter)
    await boundary.open_graph("g")
    fresh = runner_for(boundary, journal, run_id="run-c3", active="run-c3")
    before = peek(adapter, "g")
    envelope = _with_run(_restore(dict(result.value.artifact), result.value.digest, "g", "inv-c3"), "run-c3")
    arm(adapter, envelope.idempotency_key)
    vendor.calls.clear()
    with pytest.raises(Exception, match="A2 projection failed"):
        await fresh.run(envelope)
    assert_unchanged(before, adapter, "g")
    assert "mutate" not in adapter.calls
    assert vendor.calls == []


async def test_slc_c4_a1_aliases_only_after_verification() -> None:
    store, journal = make_journal()
    node = structural_node("n1", "src", "v1", "loc", "hash-1")
    adapter, boundary = await open_boundary("g", [node], [], journal=journal)
    runner = runner_for(boundary, journal)
    envelope = _persist(runner, "g", "inv-a1-src")
    arm(adapter, envelope.idempotency_key)
    saved = await runner.run(envelope)
    tstore, tjournal = make_journal("run-a1")
    target, tboundary = await open_boundary("g", [], [], journal=tjournal)
    fresh = runner_for(tboundary, tjournal, run_id="run-a1", active="run-a1")
    restore = _with_run(
        _restore(dict(saved.value.artifact), saved.value.digest, "g", "inv-a1", backend="A1"),
        "run-a1",
    )
    arm(target, restore.idempotency_key)
    loaded = await fresh.run(restore)
    assert loaded.value.graph_id == "g"
    assert "::staging::" not in loaded.value.graph_id
    assert loaded.value.backend == "A1"
    assert peek(target, "g").fingerprint == saved.value.fingerprint  # type: ignore[union-attr]
    assert store.journals and tstore.journals


async def test_slc_c5_a1_is_not_selected_without_restore() -> None:
    _store, _journal, _runner, result = await _persist_pair()
    store, journal = make_journal("run-c5")
    adapter, boundary = await open_boundary(
        "g",
        [structural_node("keep", "src", "v1", "keep", "hash-keep")],
        [],
        journal=journal,
        capabilities=VENDOR,
    )
    fresh = runner_for(boundary, journal, run_id="run-c5", active="run-c5")
    before = peek(adapter, "g")
    envelope = _with_run(
        _restore(dict(result.value.artifact), result.value.digest, "g", "inv-c5", backend="A1"),
        "run-c5",
    )
    arm(adapter, envelope.idempotency_key)
    with pytest.raises(OperationCapabilityError):
        await fresh.run(envelope)
    assert_unchanged(before, adapter, "g")
    assert "mutate" not in adapter.calls
    assert EVENT_RESULT not in journal_text(store, "run-c5")


async def test_slc_n1_and_u1_bad_digest_leaves_the_target_unchanged() -> None:
    await _reject_restore("n1", lambda artifact, digest: (artifact, "a" * 64), "digest_mismatch")


async def test_slc_n2_and_u2_bad_fingerprint_leaves_the_target_unchanged() -> None:
    def tamper(artifact, digest):  # type: ignore[no-untyped-def]
        body = dict(artifact)
        body["fingerprint"] = "ab" * 32
        return body, digest_of(body)

    await _reject_restore("n2", tamper, "fingerprint")


async def _reject_restore(invocation: str, tamper, match: str) -> None:  # type: ignore[no-untyped-def]
    _store, _journal, _runner, result = await _persist_pair()
    artifact, digest = tamper(dict(result.value.artifact), result.value.digest)
    run_id = f"run-{invocation}"
    store, journal = make_journal(run_id)
    adapter, boundary = await open_boundary(
        "g",
        [structural_node("keep", "src", "v1", "keep", "hash-keep")],
        [],
        journal=journal,
    )
    fresh = runner_for(boundary, journal, run_id=run_id, active=run_id)
    before = peek(adapter, "g")
    raw = result
    envelope = _with_run(_restore(artifact, digest, "g", f"inv-{invocation}"), run_id)
    arm(adapter, envelope.idempotency_key)
    with pytest.raises(OperationInputError, match=match):
        await fresh.run(envelope)
    assert_unchanged(before, adapter, "g")
    assert adapter.calls == []
    assert raw.value.digest not in fresh.state_store.puts
    assert EVENT_RESULT not in journal_text(store, run_id)


async def test_slc_n4_and_u4_denied_scope_does_not_return_the_recorded_result() -> None:
    store, journal, runner, result = await _persist_pair()
    adapter = runner.boundary.adapter
    assert isinstance(adapter, CountingAdapter)
    denied = runner_for(runner.boundary, journal, scopes={"other"})
    envelope = _persist(denied, "g", "inv-seed")
    arm(adapter, envelope.idempotency_key)
    before = peek(adapter, "g")
    with pytest.raises(OperationAuthorizationError):
        await denied.run(envelope)
    assert_unchanged(before, adapter, "g")
    assert "mutate" not in adapter.calls
    assert result.value.digest in runner.state_store.records
    assert "inv-seed" in journal_text(store)


async def test_slc_n5_missing_or_wrong_format_fails_closed() -> None:
    run_id = "run-n5"
    store, journal = make_journal(run_id)
    adapter, boundary = await open_boundary("g", [], [], journal=journal)
    fresh = runner_for(boundary, journal, run_id=run_id, active=run_id)
    from swe.graph_operation import OperationEnvelope

    missing = OperationEnvelope.restore_state(
        {"graph_id": "g", "digest": "b" * 64},
        auth_scope=SCOPE,
        run_id=run_id,
        invocation_id="inv-missing",
    )
    arm(adapter, missing.idempotency_key)
    before = peek(adapter, "g")
    with pytest.raises(OperationInputError, match="missing"):
        await fresh.run(missing)
    assert adapter.calls == []
    assert_unchanged(before, adapter, "g")
    assert fresh.state_store.records == {}
    assert EVENT_RESULT not in journal_text(store, run_id)


async def test_slc_u3_capability_oracle() -> None:
    await test_slc_c1_and_n3_missing_restore_is_not_an_empty_success()


async def test_slc_u5_format_oracle() -> None:
    await test_slc_v4_bad_format_or_fingerprint_is_rejected_before_mutate()


async def test_slc_u6_a2_failure_oracle() -> None:
    await test_slc_c3_and_n6_a2_failure_does_not_fall_back()


async def test_slc_u7_a1_mismatch_does_not_alias() -> None:
    store, journal = make_journal()
    node = structural_node("n1", "src", "v1", "loc", "hash-1")
    adapter, boundary = await open_boundary("g", [node], [], journal=journal)
    adapter.armed = False
    await boundary.mutate(GraphMutation.upsert_node(node))
    runner = runner_for(boundary, journal)
    envelope = _persist(runner, "g", "inv-u7-src")
    arm(adapter, envelope.idempotency_key)
    saved = await runner.run(envelope)
    assert saved.value.version == 2
    run_id = "run-u7"
    tstore, tjournal = make_journal(run_id)
    sentinel = structural_node("sentinel", "src", "v9", "sent", "hash-sent")
    target, tboundary = await open_boundary("g", [sentinel], [], journal=tjournal)
    holder = target._graphs["g"]
    before = peek(target, "g")
    fresh = runner_for(tboundary, tjournal, run_id=run_id, active=run_id)
    restore = _with_run(
        _restore(dict(saved.value.artifact), saved.value.digest, "g", "inv-u7", backend="A1"),
        run_id,
    )
    arm(target, restore.idempotency_key)
    with pytest.raises(OperationInputError, match="verify"):
        await fresh.run(restore)
    assert target._graphs["g"] is holder
    assert_unchanged(before, target, "g")
    assert "g" not in target.mutated_graphs
    assert fresh.state_store.puts == []
    assert tstore.journals
    assert "::staging::" not in journal_text(tstore, run_id)
    assert store.journals


async def _two_bases(left_node: NodeRecord, right_node: NodeRecord, *, left_edges=(), right_edges=()):  # type: ignore[no-untyped-def]
    async def one(node: NodeRecord, edges, invocation: str, graph_id: str):  # type: ignore[no-untyped-def]
        store, journal = make_journal(f"run-{invocation}")
        adapter, boundary = await open_boundary(graph_id, [node], list(edges), journal=journal)
        runner = runner_for(boundary, journal, run_id=f"run-{invocation}", active=f"run-{invocation}")
        envelope = _with_run(_persist(runner, graph_id, invocation), f"run-{invocation}")
        arm(adapter, envelope.idempotency_key)
        result = await runner.run(envelope)
        return store, runner, result

    left = await one(left_node, left_edges, "left", "left")
    right = await one(right_node, right_edges, "right", "right")
    return left, right


async def _merge_bases(results, invocation: str, *, merge_policy=None, order=None):  # type: ignore[no-untyped-def]
    bases = [
        {"digest": result.value.digest, "artifact": dict(result.value.artifact)}
        for result in results
    ]
    if order is not None:
        bases = [bases[index] for index in order]
    run_id = f"run-{invocation}"
    store, journal = make_journal(run_id)
    adapter, boundary = await open_boundary("scratch", [], [], journal=journal)
    runner = runner_for(boundary, journal, run_id=run_id, active=run_id)
    envelope = _with_run(_merge(bases, invocation, merge_policy=merge_policy), run_id)
    before = peek(adapter, "scratch")
    blobs = {item["digest"]: canonical(item["artifact"]) for item in bases}
    arm(adapter, envelope.idempotency_key)
    return store, adapter, runner, envelope, before, blobs


async def test_slc_m1_merge_keeps_frozen_bases_and_lists_parents() -> None:
    left, right = await _two_bases(
        structural_node("a", "src", "v1", "loc-a", "hash-a"),
        structural_node("b", "src", "v1", "loc-b", "hash-b"),
    )
    results = [left[2], right[2]]
    store, adapter, runner, envelope, before, blobs = await _merge_bases(results, "m1")
    merged = await runner.run(envelope)
    assert_unchanged(before, adapter, "scratch")
    assert "mutate" not in adapter.calls
    for digest, raw in blobs.items():
        assert canonical(dict(next(item.value.artifact for item in results if item.value.digest == digest))) == raw
    assert merged.value.digest not in blobs
    parents = merged.value.artifact["collection"]["lineage"]["parents"]
    assert {(row["digest"], row["base_sha256"]) for row in parents} == {
        (item.value.digest, item.value.artifact["collection"]["base_sha256"]) for item in results
    }
    assert store.journals


async def test_slc_m2_and_n9_dedup_keeps_both_parents_and_stable_relation_ids() -> None:
    node = structural_node("n-left", "src", "v1", "loc", "hash-same")
    other = structural_node("n-right", "src", "v1", "loc", "hash-same")
    edge_left = structural_edge("e-left", "n-left", "n-left", "relation", note="same")
    edge_right = structural_edge("e-right", "n-right", "n-right", "relation", note="same")
    left, right = await _two_bases(node, other, left_edges=[edge_left], right_edges=[edge_right])
    first = await _run_merge([left[2], right[2]], "m2-a")
    second = await _run_merge([right[2], left[2]], "m2-b")
    assert first.value.digest == second.value.digest
    assert len(first.value.artifact["nodes"]) == 1
    provenance = first.value.artifact["collection"]["provenance"]
    assert provenance[0]["parent_digests"] == sorted([left[2].value.digest, right[2].value.digest])
    assert first.value.artifact["edges"][0]["id"] == second.value.artifact["edges"][0]["id"]
    assert len(first.value.artifact["edges"][0]["properties"]["provenance"]) == 2


async def _run_merge(results, invocation: str, **kwargs):  # type: ignore[no-untyped-def]
    _store, _adapter, runner, envelope, _before, _blobs = await _merge_bases(results, invocation, **kwargs)
    return await runner.run(envelope)


async def test_slc_m3_and_n7_and_u9_candidate_conflict_is_quarantined() -> None:
    left_node = structural_node("a", "src", "v1", "loc", "hash-a", candidate_id="same-candidate")
    right_node = structural_node("b", "src", "v1", "loc", "hash-b", candidate_id="same-candidate")
    left, right = await _two_bases(left_node, right_node)
    blobs = {
        left[2].value.digest: left[1].state_store.records[left[2].value.digest],
        right[2].value.digest: right[1].state_store.records[right[2].value.digest],
    }
    _store, adapter, runner, envelope, before, _inline = await _merge_bases([left[2], right[2]], "m3")
    merged = await runner.run(envelope)
    assert_unchanged(before, adapter, "scratch")
    assert "mutate" not in adapter.calls
    assert left[1].state_store.records[left[2].value.digest] is blobs[left[2].value.digest]
    assert right[1].state_store.records[right[2].value.digest] is blobs[right[2].value.digest]
    conflicts = merged.value.artifact["collection"]["conflicts"]
    assert any(item["kind"] == "candidate_conflict" for item in conflicts)
    conflict = next(item for item in conflicts if item["kind"] == "candidate_conflict")
    assert set(conflict["parent_digests"]) == {left[2].value.digest, right[2].value.digest}
    hashes = {body["content_hash"] for body in conflict["bodies"]}
    assert hashes == {"hash-a", "hash-b"}
    assert all(node["id"] != "same-candidate" for node in merged.value.artifact["nodes"])


async def test_slc_m4_and_n8_discovery_is_excluded_not_admitted() -> None:
    admitted = structural_node("a", "src", "v1", "loc-a", "hash-a", trust_plane="admitted")
    discovery = structural_node("d", "src", "v1", "loc-d", "hash-d", trust_plane="discovery")
    left, right = await _two_bases(admitted, discovery)
    merged = await _run_merge([left[2], right[2]], "m4")
    ids = {node["id"] for node in merged.value.artifact["nodes"]}
    admitted_id = pipe_candidate("src", "v1", "loc-a", "hash-a")
    discovery_id = pipe_candidate("src", "v1", "loc-d", "hash-d")
    assert admitted_id in ids
    assert discovery_id not in ids
    assert any(item["kind"] == "discovery_exclusion" and item["candidate_id"] == discovery_id for item in merged.value.exclusions)
    assert left[1].state_store.records[left[2].value.digest] == canonical(dict(left[2].value.artifact))


async def test_slc_m5_n10_n11_n12_version_policy_is_declarative() -> None:
    older = structural_node("old", "src", "v1", "loc", "hash-old", body_token="alpha")
    newer = structural_node("new", "src", "v2", "loc", "hash-new", body_token="beta")
    left, right = await _two_bases(older, newer)
    conflicted = await _run_merge([left[2], right[2]], "m5-conflict", merge_policy=policy(precedence=False))
    kinds = {item["kind"] for item in conflicted.value.conflicts}
    assert "source_version_conflict" in kinds
    assert "cross_version_locator_reuse" in kinds
    assert all(node["properties"].get("locator") != "loc" for node in conflicted.value.artifact["nodes"])
    assert all(node["properties"].get("document_version") != "v2" for node in conflicted.value.artifact["nodes"])
    chosen = await _run_merge(
        [left[2], right[2]],
        "m5-current",
        merge_policy=policy(precedence=True, current="v2"),
    )
    assert any(item["kind"] == "source_version_superseded" for item in chosen.value.conflicts)
    winner_nodes = chosen.value.artifact["nodes"]
    assert len(winner_nodes) == 1
    assert winner_nodes[0]["properties"]["body_token"] == "beta"
    assert winner_nodes[0]["properties"]["locator"] == "loc"
    assert "alpha" not in json.dumps(winner_nodes)


async def test_slc_m6_edges_conflict_instead_of_overwriting() -> None:
    left_node = structural_node("a1", "src-a", "v1", "loc-a", "hash-a")
    right_node = structural_node("b1", "src-b", "v1", "loc-b", "hash-b")
    left_edge = structural_edge("e1", "a1", "a1", "relation", note="one")
    right_edge = structural_edge("e2", "b1", "b1", "relation", note="one")
    extra_left = structural_edge("e3", "a1", "a1", "cites", note="same")
    extra_right = structural_edge("e4", "b1", "b1", "cites", note="same")
    # Different payloads on relation, same payload on cites.  Endpoints differ by node id
    # but retarget through distinct candidates, so use one shared candidate pair.
    shared_left = structural_node("L", "src", "v1", "loc", "hash-same")
    shared_right = structural_node("R", "src", "v1", "loc", "hash-same")
    left, right = await _two_bases(
        shared_left,
        shared_right,
        left_edges=[structural_edge("e1", "L", "L", "relation", note="one"), structural_edge("c1", "L", "L", "cites", note="same")],
        right_edges=[structural_edge("e2", "R", "R", "relation", note="two"), structural_edge("c2", "R", "R", "cites", note="same")],
    )
    merged = await _run_merge([left[2], right[2]], "m6")
    assert any(item["kind"] == "edge_conflict" for item in merged.value.conflicts)
    conflict = next(item for item in merged.value.conflicts if item["kind"] == "edge_conflict")
    assert {body["payload"]["note"] for body in conflict["bodies"]} == {"one", "two"}
    surviving = merged.value.artifact["edges"]
    assert len(surviving) == 1
    assert surviving[0]["kind"] == "cites"
    assert "support" not in surviving[0]["properties"]
    assert len(surviving[0]["properties"]["provenance"]) == 2
    assert left_node and right_node and left_edge and right_edge and extra_left and extra_right


async def test_slc_m7_incompatible_trust_is_quarantined_with_lineage_only() -> None:
    left_node = structural_node("a", "src", "v1", "loc", "hash-same", trust_plane="admitted", candidate_id="same-trust")
    right_node = structural_node("b", "src", "v1", "loc", "hash-same", trust_plane="contested", candidate_id="same-trust")
    left, right = await _two_bases(left_node, right_node)
    merged = await _run_merge([left[2], right[2]], "m7", merge_policy=policy())
    assert any(item["kind"] == "trust_conflict" for item in merged.value.conflicts)
    assert merged.value.artifact["nodes"] == []
    lineage = merged.value.artifact["collection"]["lineage"]
    assert lineage["question_id"] == "q-1"
    assert lineage["need_id"] == "n-1"
    text = json.dumps(merged.value.artifact)
    assert "answer" not in text
    assert "label" not in text
    assert "score" not in text


async def test_slc_m8_parent_order_does_not_change_the_digest() -> None:
    nodes = [
        structural_node("a", "s1", "v1", "l1", "h1"),
        structural_node("b", "s2", "v1", "l2", "h2"),
        structural_node("c", "s3", "v1", "l3", "h3"),
    ]
    saved = []
    for index, node in enumerate(nodes):
        _store, journal = make_journal(f"run-m8-{index}")
        adapter, boundary = await open_boundary(f"g{index}", [node], [], journal=journal)
        runner = runner_for(boundary, journal, run_id=f"run-m8-{index}", active=f"run-m8-{index}")
        envelope = _with_run(_persist(runner, f"g{index}", f"inv-{index}"), f"run-m8-{index}")
        arm(adapter, envelope.idempotency_key)
        saved.append(await runner.run(envelope))
    forward = await _run_merge(saved, "m8-forward")
    backward = await _run_merge(list(reversed(saved)), "m8-backward")
    assert forward.value.digest == backward.value.digest
    for item in saved:
        assert item.value.digest != forward.value.digest


async def test_slc_m9_and_u8_bad_merge_writes_nothing() -> None:
    left, right = await _two_bases(
        structural_node("a", "src", "v1", "loc-a", "hash-a"),
        structural_node("b", "src", "v1", "loc-b", "hash-b"),
    )
    run_id = "run-m9"
    store, journal = make_journal(run_id)
    adapter, boundary = await open_boundary("scratch", [], [], journal=journal)
    fresh = runner_for(boundary, journal, run_id=run_id, active=run_id)
    before = peek(adapter, "scratch")
    raw_left = left[1].state_store.records[left[2].value.digest]
    bases = [
        {"digest": "c" * 64, "artifact": dict(left[2].value.artifact)},
        {"digest": right[2].value.digest, "artifact": dict(right[2].value.artifact)},
    ]
    envelope = _with_run(_merge(bases, "m9-bad"), run_id)
    arm(adapter, envelope.idempotency_key)
    with pytest.raises(OperationInputError):
        await fresh.run(envelope)
    missing = _with_run(_merge(bases, "m9-policy", merge_policy={"declarative": False}), run_id)
    arm(adapter, missing.idempotency_key)
    with pytest.raises(OperationInputError, match="policy"):
        await fresh.run(missing)
    assert_unchanged(before, adapter, "scratch")
    assert "mutate" not in adapter.calls
    assert fresh.state_store.puts == []
    assert left[1].state_store.records[left[2].value.digest] is raw_left
    assert EVENT_RESULT not in journal_text(store, run_id)


async def test_slc_l1_one_run_store_for_persist_restore_and_merge() -> None:
    store = MemoryRunStore()
    journal = RunStoreOperationJournal(store, RUN)
    decoy = MemoryOperationJournal()
    adapter, boundary = await open_boundary(
        "g",
        [structural_node("n1", "src", "v1", "loc", "hash-1")],
        [],
        journal=journal,
    )
    runner = runner_for(boundary, journal)
    envelope = _persist(runner, "g", "inv-l1-save")
    arm(adapter, envelope.idempotency_key)
    saved = await runner.run(envelope)
    fresh_adapter, fresh_boundary = await open_boundary("g", [], [], journal=journal)
    restore_runner = runner_for(fresh_boundary, journal)
    restore = _restore(dict(saved.value.artifact), saved.value.digest, "g", "inv-l1-load")
    arm(fresh_adapter, restore.idempotency_key)
    await restore_runner.run(restore)
    other, other_journal = make_journal("run-other-base")
    other_adapter, other_boundary = await open_boundary(
        "h",
        [structural_node("n2", "src", "v1", "loc-2", "hash-2")],
        [],
        journal=other_journal,
    )
    other_runner = runner_for(other_boundary, other_journal, run_id="run-other-base", active="run-other-base")
    other_envelope = _with_run(_persist(other_runner, "h", "inv-other"), "run-other-base")
    arm(other_adapter, other_envelope.idempotency_key)
    other_saved = await other_runner.run(other_envelope)
    scratch_adapter, scratch_boundary = await open_boundary("scratch", [], [], journal=journal)
    merge_runner = runner_for(scratch_boundary, journal)
    merge_envelope = _merge(
        [
            {"digest": saved.value.digest, "artifact": dict(saved.value.artifact)},
            {"digest": other_saved.value.digest, "artifact": dict(other_saved.value.artifact)},
        ],
        "inv-l1-merge",
    )
    arm(scratch_adapter, merge_envelope.idempotency_key)
    await merge_runner.run(merge_envelope)
    assert set(store.journals) == {f"{RUN}:{GRAPH_OPERATION_JOURNAL_NAMESPACE}"}
    assert store.event_log.get(RUN, []) == []
    assert decoy.keys() == ()
    assert other.journals.keys() == {"run-other-base:graph_operation"}
    assert PERSIST_OPERATION_ID in journal_text(store)
    assert RESTORE_OPERATION_ID in journal_text(store)
    assert MERGE_OPERATION_ID in journal_text(store)


async def test_slc_l2_mark_precedes_adapter_io() -> None:
    store, journal = make_journal()
    adapter, boundary = await open_boundary(
        "g", [structural_node("n1", "src", "v1", "loc", "hash-1")], [], journal=journal
    )
    runner = runner_for(boundary, journal)
    envelope = _persist(runner, "g", "inv-l2")
    arm(adapter, envelope.idempotency_key)
    await runner.run(envelope)
    assert "snapshot" in adapter.calls
    assert store.journals


async def test_slc_l3_caller_ids_are_stable_across_invocations() -> None:
    store, journal = make_journal()
    adapter, boundary = await open_boundary(
        "g", [structural_node("n1", "src", "v1", "loc", "hash-1")], [], journal=journal
    )
    runner = runner_for(boundary, journal)
    first_envelope = _persist(runner, "g", "inv-first")
    arm(adapter, first_envelope.idempotency_key)
    first = await runner.run(first_envelope)
    second_envelope = _persist(runner, "g", "inv-second")
    arm(adapter, second_envelope.idempotency_key)
    second = await runner.run(second_envelope)
    assert first.run_id == RUN and first.invocation_id == "inv-first"
    assert second.invocation_id == "inv-second"
    assert first.idempotency_key != second.idempotency_key
    first_events = await journal.read(first.idempotency_key)
    second_events = await journal.read(second.idempotency_key)
    assert any(event["kind"] == EVENT_RESULT for event in first_events)
    assert any(event["kind"] == EVENT_RESULT for event in second_events)
    assert store.journals


async def test_slc_l4_rejection_does_not_settle_and_replay_does_not_reserve_again() -> None:
    ledger = _Ledger()
    budget = RuntimeBudget(ledger, _Policy(), account="acct")
    envelope_budget = OperationBudget(account="acct")
    _store, _journal, runner, saved = await _persist_pair()
    run_id = "run-l4"
    store, journal = make_journal(run_id)
    adapter, boundary = await open_boundary("g", [], [], journal=journal)
    fresh = runner_for(boundary, journal, run_id=run_id, active=run_id, budget=budget)
    bad = _with_run(
        _restore(dict(saved.value.artifact), "d" * 64, "g", "inv-bad", budget=envelope_budget),
        run_id,
    )
    arm(adapter, bad.idempotency_key)
    with pytest.raises(OperationInputError):
        await fresh.run(bad)
    assert all(name != "settle" for name, _amount in ledger.calls)
    assert ledger.spent_milli == 0
    good = _with_run(
        _restore(dict(saved.value.artifact), saved.value.digest, "g", "inv-good", budget=envelope_budget),
        run_id,
    )
    arm(adapter, good.idempotency_key)
    await fresh.run(good)
    calls = list(ledger.calls)
    replay = await fresh.run(good)
    assert replay.replayed is True
    assert ledger.calls == calls
    assert store.journals


async def test_slc_r1_persist_replay_does_not_snapshot_again() -> None:
    _store, _journal, runner, result = await _persist_pair()
    adapter = runner.boundary.adapter
    assert isinstance(adapter, CountingAdapter)
    envelope = _persist(runner, "g", "inv-seed")
    arm(adapter, envelope.idempotency_key)
    replay = await runner.run(envelope)
    assert replay.replayed is True
    assert replay.value.digest == result.value.digest
    assert adapter.calls == []


async def test_slc_r2_restore_replay_does_not_mutate_or_reread() -> None:
    _store, _journal, _runner, saved = await _persist_pair()
    run_id = "run-r2"
    _rstore, journal = make_journal(run_id)
    adapter, boundary = await open_boundary("g", [], [], journal=journal)
    fresh = runner_for(boundary, journal, run_id=run_id, active=run_id)
    envelope = _with_run(_restore(dict(saved.value.artifact), saved.value.digest, "g", "inv-r2"), run_id)
    arm(adapter, envelope.idempotency_key)
    loaded = await fresh.run(envelope)
    gets = list(fresh.state_store.gets)
    arm(adapter, envelope.idempotency_key)
    replay = await fresh.run(envelope)
    assert replay.replayed is True
    assert replay.value.fingerprint == loaded.value.fingerprint
    assert adapter.calls == []
    assert fresh.state_store.gets == gets
    assert peek(adapter, "g").fingerprint == loaded.value.fingerprint  # type: ignore[union-attr]


async def test_slc_r3_merge_replay_does_not_write_a_second_artifact() -> None:
    left, right = await _two_bases(
        structural_node("a", "src", "v1", "loc-a", "hash-a"),
        structural_node("b", "src", "v1", "loc-b", "hash-b"),
    )
    store, adapter, runner, envelope, _before, blobs = await _merge_bases([left[2], right[2]], "r3")
    merged = await runner.run(envelope)
    puts = list(runner.state_store.puts)
    arm(adapter, envelope.idempotency_key)
    replay = await runner.run(envelope)
    assert replay.replayed is True
    assert replay.value.digest == merged.value.digest
    assert runner.state_store.puts == puts
    assert adapter.calls == []
    for digest, raw in blobs.items():
        assert canonical(
            dict(left[2].value.artifact if left[2].value.digest == digest else right[2].value.artifact)
        ) == raw
    assert store.journals


async def test_slc_r4_and_n13_started_without_result_does_not_redispatch() -> None:
    _store, _journal, _runner, saved = await _persist_pair()
    run_id = "run-r4"
    store, journal = make_journal(run_id)
    adapter, boundary = await open_boundary("g", [], [], journal=journal)
    fresh = runner_for(boundary, journal, run_id=run_id, active=run_id)
    envelope = _with_run(_restore(dict(saved.value.artifact), saved.value.digest, "g", "inv-r4"), run_id)
    await journal.append(
        envelope.idempotency_key,
        {
            "sequence": 0,
            "kind": EVENT_STARTED,
            "operation": envelope.operation,
            "run_id": run_id,
            "invocation_id": envelope.invocation_id,
            "auth_scope": SCOPE,
            "ok": True,
            "error": None,
            "metadata": {"input_digest": envelope.input_digest},
        },
    )
    before = peek(adapter, "g")
    arm(adapter, envelope.idempotency_key)
    with pytest.raises(OperationReplayError, match="started"):
        await fresh.run(envelope)
    assert adapter.calls == []
    assert_unchanged(before, adapter, "g")
    assert store.journals


async def test_slc_n14_different_input_digest_does_not_execute() -> None:
    _store, _journal, _runner, saved = await _persist_pair()
    # Same run, invocation, and auth.  A second artifact is a different input digest.
    run_id = "run-n14"
    rstore, rjournal = make_journal(run_id)
    radapter, rboundary = await open_boundary("g", [], [], journal=rjournal)
    fresh = runner_for(rboundary, rjournal, run_id=run_id, active=run_id)
    first = _with_run(_restore(dict(saved.value.artifact), saved.value.digest, "g", "inv-n14"), run_id)
    arm(radapter, first.idempotency_key)
    await fresh.run(first)
    mutated = dict(saved.value.artifact)
    mutated["collection"] = dict(mutated["collection"])
    mutated["collection"]["source_policy_version"] = "other-policy"
    # base and fingerprint no longer agree; use a second valid persist instead.
    _bstore, bjournal = make_journal("run-n14b")
    badapter, bboundary = await open_boundary(
        "g",
        [structural_node("n9", "src", "v1", "other", "hash-9", source_policy_version="policy-9")],
        [],
        journal=bjournal,
    )
    brunner = runner_for(bboundary, bjournal, run_id="run-n14b", active="run-n14b")
    benvelope = _with_run(_persist(brunner, "g", "inv-b"), "run-n14b")
    arm(badapter, benvelope.idempotency_key)
    other_saved = await brunner.run(benvelope)
    second = _with_run(
        _restore(dict(other_saved.value.artifact), other_saved.value.digest, "g", "inv-n14"),
        run_id,
    )
    assert second.idempotency_key == first.idempotency_key
    assert second.input_digest != first.input_digest
    calls = list(radapter.calls)
    with pytest.raises(OperationReplayError):
        await fresh.run(second)
    assert radapter.calls == calls
    assert rstore.journals


async def test_slc_r5_and_u10_replay_of_rejection_does_not_mutate() -> None:
    _store, _journal, _runner, saved = await _persist_pair()
    run_id = "run-r5"
    store, journal = make_journal(run_id)
    adapter, boundary = await open_boundary(
        "g", [structural_node("keep", "src", "v1", "keep", "hash-keep")], [], journal=journal
    )
    fresh = runner_for(boundary, journal, run_id=run_id, active=run_id)
    envelope = _with_run(_restore(dict(saved.value.artifact), "e" * 64, "g", "inv-r5"), run_id)
    before = peek(adapter, "g")
    arm(adapter, envelope.idempotency_key)
    with pytest.raises(OperationInputError):
        await fresh.run(envelope)
    arm(adapter, envelope.idempotency_key)
    with pytest.raises(OperationInputError):
        await fresh.run(envelope)
    assert adapter.calls == []
    assert_unchanged(before, adapter, "g")
    left, right = await _two_bases(
        structural_node("a", "src", "v1", "loc-a", "hash-a"),
        structural_node("b", "src", "v1", "loc-b", "hash-b"),
    )
    merge_store, merge_adapter, merge_runner, merge_envelope, merge_before, _blobs = await _merge_bases(
        [left[2], right[2]], "r5m", merge_policy={"infer": True}
    )
    with pytest.raises(OperationInputError):
        await merge_runner.run(merge_envelope)
    arm(merge_adapter, merge_envelope.idempotency_key)
    with pytest.raises(OperationInputError):
        await merge_runner.run(merge_envelope)
    assert "mutate" not in merge_adapter.calls
    assert_unchanged(merge_before, merge_adapter, "scratch")
    assert merge_runner.state_store.puts == []
    assert left[1].state_store.records[left[2].value.digest] == canonical(dict(left[2].value.artifact))
    assert store.journals and merge_store.journals


async def test_slc_o1_modules_do_not_import_overgraph_or_traverse() -> None:
    root = Path(__file__).parents[1] / "swe"
    for name in ("graph_operation.py", "graph_state.py"):
        tree = ast.parse((root / name).read_text(encoding="utf-8"))
        modules = {
            alias.name.split(".")[0]
            for node in ast.walk(tree)
            if isinstance(node, ast.Import)
            for alias in node.names
        }
        modules.update(
            node.module.split(".")[0]
            for node in ast.walk(tree)
            if isinstance(node, ast.ImportFrom) and node.module
        )
        assert not modules.intersection({"overgraph", "traverse", "traverse_host"})


async def test_slc_o2_projection_adapter_is_injected() -> None:
    source = (Path(__file__).parents[1] / "swe" / "graph_state.py").read_text(encoding="utf-8")
    operation = (Path(__file__).parents[1] / "swe" / "graph_operation.py").read_text(encoding="utf-8")
    for text in (source, operation):
        lowered = text.lower()
        assert "urllib" not in lowered
        assert "httpx" not in lowered
        assert "socket" not in lowered
    _store, _journal, _runner, saved = await _persist_pair()
    run_id = "run-o2"
    _ostore, journal = make_journal(run_id)
    adapter, boundary = await open_boundary("g", [], [], journal=journal)
    assert boundary.adapter is adapter
    fresh = runner_for(boundary, journal, run_id=run_id, active=run_id)
    envelope = _with_run(_restore(dict(saved.value.artifact), saved.value.digest, "g", "inv-o2"), run_id)
    arm(adapter, envelope.idempotency_key)
    await fresh.run(envelope)
    assert adapter.calls


async def test_slc_o3_no_active_invocation_writes_nothing() -> None:
    store, journal = make_journal()
    adapter, boundary = await open_boundary("g", [], [], journal=journal)
    runner = runner_for(boundary, journal, active=None)
    envelope = _persist(runner, "g", "inv-o3")
    arm(adapter, envelope.idempotency_key)
    with pytest.raises(OperationAuthorizationError, match="no active invocation"):
        await runner.run(envelope)
    assert store.journals == {}
    assert runner.state_store.records == {}
    assert adapter.calls == []


async def test_slc_o4_merge_is_one_bounded_operation() -> None:
    source = (Path(__file__).parents[1] / "swe" / "graph_state.py").read_text(encoding="utf-8")
    assert "scheduler" not in source.lower()
    left, right = await _two_bases(
        structural_node("a", "src", "v1", "loc-a", "hash-a"),
        structural_node("b", "src", "v1", "loc-b", "hash-b"),
    )
    merged = await _run_merge([left[2], right[2]], "o4")
    assert merged.operation == MERGE_OPERATION_ID
    assert merged.value.digest


async def test_slc_f1_fixture_builder_rejects_facit_fields() -> None:
    for key in ("gold", "label", "score", "relevant", "coverage", "relevance_regex"):
        with pytest.raises(ValueError, match="FORBIDDEN"):
            structural_node("n", "src", "v1", "loc", "hash", **{key: "x"})
    with pytest.raises(ValueError, match="FORBIDDEN"):
        structural_node("n", "src", "v1", "loc", "hash", note=SEALED[0])


async def test_slc_f2_forbidden_material_is_not_persisted() -> None:
    for token in SEALED:
        store, journal = make_journal(f"run-f2-{token[:4]}")
        node = NodeRecord(
            node_id="n",
            kinds=("passage",),
            properties={
                "source_id": "src",
                "document_version": "v1",
                "locator": "loc",
                "content_hash": "hash-1",
                "source_policy_version": "policy-1",
                "note": token,
            },
        )
        adapter, boundary = await open_boundary("g", [node], [], journal=journal)
        runner = runner_for(boundary, journal, run_id=f"run-f2-{token[:4]}", active=f"run-f2-{token[:4]}")
        envelope = _with_run(_persist(runner, "g", "inv-f2"), f"run-f2-{token[:4]}")
        before = peek(adapter, "g")
        arm(adapter, envelope.idempotency_key)
        with pytest.raises(OperationForbiddenError):
            await runner.run(envelope)
        assert runner.state_store.records == {}
        assert_unchanged(before, adapter, "g")
        assert token not in journal_text(store, f"run-f2-{token[:4]}")
        assert "mutate" not in adapter.calls


async def test_slc_f2_forbidden_on_load_and_combine() -> None:
    _store, _journal, _runner, saved = await _persist_pair()
    artifact = dict(saved.value.artifact)
    artifact["nodes"] = [dict(node) for node in artifact["nodes"]]
    artifact["nodes"][0] = dict(artifact["nodes"][0])
    artifact["nodes"][0]["properties"] = dict(artifact["nodes"][0]["properties"])
    artifact["nodes"][0]["properties"]["gold"] = "sealed"
    # Fingerprint no longer matches, and the forbidden key is present.
    run_id = "run-f2-load"
    store, journal = make_journal(run_id)
    adapter, boundary = await open_boundary("g", [], [], journal=journal)
    fresh = runner_for(boundary, journal, run_id=run_id, active=run_id)
    envelope = _with_run(_restore(artifact, digest_of(artifact), "g", "inv-f2-load"), run_id)
    before = peek(adapter, "g")
    arm(adapter, envelope.idempotency_key)
    with pytest.raises(OperationForbiddenError):
        await fresh.run(envelope)
    assert fresh.state_store.records == {}
    assert_unchanged(before, adapter, "g")
    assert "gold" not in journal_text(store, run_id)
    clean_left, clean_right = await _two_bases(
        structural_node("a", "src", "v1", "loc-a", "hash-a"),
        structural_node("b", "src", "v1", "loc-b", "hash-b"),
    )
    tainted = dict(clean_right[2].value.artifact)
    tainted["collection"] = dict(tainted["collection"])
    tainted["collection"]["note"] = SEALED[1]
    bases = [
        {"digest": clean_left[2].value.digest, "artifact": dict(clean_left[2].value.artifact)},
        {"digest": digest_of(tainted), "artifact": tainted},
    ]
    merge_run = "run-f2-merge"
    mstore, mjournal = make_journal(merge_run)
    madapter, mboundary = await open_boundary("scratch", [], [], journal=mjournal)
    mrunner = runner_for(mboundary, mjournal, run_id=merge_run, active=merge_run)
    menvelope = _with_run(_merge(bases, "inv-f2-merge"), merge_run)
    arm(madapter, menvelope.idempotency_key)
    with pytest.raises(OperationForbiddenError):
        await mrunner.run(menvelope)
    assert mrunner.state_store.puts == []
    assert SEALED[1] not in journal_text(mstore, merge_run)


async def test_slc_f3_insufficient_and_citation_are_not_labels() -> None:
    store, journal = make_journal("run-f3")
    node = structural_node("n1", "src", "v1", "loc", "hash-1", mark="INSUFFICIENT")
    citation = structural_edge("c1", "n1", "n1", "citation")
    adapter, boundary = await open_boundary("g", [node], [citation], journal=journal)
    runner = runner_for(boundary, journal, run_id="run-f3", active="run-f3")
    envelope = _with_run(_persist(runner, "g", "inv-f3"), "run-f3")
    arm(adapter, envelope.idempotency_key)
    saved = await runner.run(envelope)
    stored_node = saved.value.artifact["nodes"][0]
    assert stored_node["properties"]["mark"] == "INSUFFICIENT"
    assert "label" not in stored_node["properties"]
    assert "absent" not in stored_node["properties"]
    stored_edge = saved.value.artifact["edges"][0]
    assert stored_edge["kind"] == "citation"
    assert "support" not in stored_edge["properties"]
    run_id = "run-f3-load"
    ljournal_store, ljournal = make_journal(run_id)
    ladapter, lboundary = await open_boundary("g", [], [], journal=ljournal)
    fresh = runner_for(lboundary, ljournal, run_id=run_id, active=run_id)
    restore = _with_run(_restore(dict(saved.value.artifact), saved.value.digest, "g", "inv-f3-load"), run_id)
    arm(ladapter, restore.idempotency_key)
    loaded = await fresh.run(restore)
    snap = peek(ladapter, "g")
    assert snap is not None
    assert snap.nodes[0].properties["mark"] == "INSUFFICIENT"
    assert "prior_answer_is_evidence" not in json.dumps(loaded.value.to_json())
    assert "support" not in snap.edges[0].properties
    assert ljournal_store.journals and store.journals


async def test_slc_f4_expected_digest_is_computed_from_the_fixture() -> None:
    source_id, version, locator, content = "src", "v1", "loc", "hash-1"
    expected_candidate = pipe_candidate(source_id, version, locator, content)
    _store, _journal, _runner, saved = await _persist_pair()
    artifact = dict(saved.value.artifact)
    assert expected_candidate in artifact["collection"]["candidate_ids"]
    assert saved.value.fingerprint == peek(_runner.boundary.adapter, "g").fingerprint  # type: ignore[union-attr]
    assert saved.value.digest == digest_of(canonical(artifact))
    text = Path(__file__).read_text(encoding="utf-8")
    for banned in ("gol" + "d/", "label" + "s/"):
        assert banned not in text


async def test_slc_n15_restore_does_not_promote_to_evidence() -> None:
    _store, _journal, _runner, saved = await _persist_pair()
    run_id = "run-n15"
    _nstore, journal = make_journal(run_id)
    adapter, boundary = await open_boundary("g", [], [], journal=journal)
    fresh = runner_for(boundary, journal, run_id=run_id, active=run_id)
    envelope = _with_run(_restore(dict(saved.value.artifact), saved.value.digest, "g", "inv-n15"), run_id)
    arm(adapter, envelope.idempotency_key)
    loaded = await fresh.run(envelope)
    text = json.dumps(loaded.value.to_json())
    assert "prior_answer_is_evidence" not in text
    snap = peek(adapter, "g")
    assert snap is not None
    assert all("prior_answer_is_evidence" not in node.properties for node in snap.nodes)
    assert all("Evidence" not in node.kinds for node in snap.nodes)


async def test_slc_recorded_input_rejected_does_not_restore_later() -> None:
    _store, _journal, source, saved = await _persist_pair()
    raw = source.state_store.records[saved.value.digest]
    run_id = "run-terminal-reject"
    store, journal = make_journal(run_id)
    adapter, boundary = await open_boundary(
        "g",
        [structural_node("keep", "src", "v1", "keep", "hash-keep")],
        [],
        journal=journal,
    )
    fresh = runner_for(boundary, journal, run_id=run_id, active=run_id)
    from swe.graph_operation import OperationEnvelope

    envelope = OperationEnvelope.restore_state(
        {"graph_id": "g", "digest": saved.value.digest},
        auth_scope=SCOPE,
        run_id=run_id,
        invocation_id="inv-terminal",
    )
    before = peek(adapter, "g")
    arm(adapter, envelope.idempotency_key)
    with pytest.raises(OperationInputError, match="missing"):
        await fresh.run(envelope)
    gets = list(fresh.state_store.gets)
    fresh.state_store.put_if_absent(saved.value.digest, raw)
    arm(adapter, envelope.idempotency_key)
    with pytest.raises(OperationInputError, match="missing"):
        await fresh.run(envelope)
    assert fresh.state_store.gets == gets
    assert "restore" not in adapter.calls
    assert_unchanged(before, adapter, "g")
    text = journal_text(store, run_id)
    assert '"kind": "input_rejected"' in text
    assert '"kind": "started"' not in text
    assert '"kind": "result"' not in text


async def test_slc_sealed_token_inside_hex_note_is_not_journaled() -> None:
    token = "0d2401e0"
    note = (token + ("a" * 64))[:64]
    assert len(note) == 64 and token in note
    run_id = "run-hex-seal"
    store, journal = make_journal(run_id)
    node = NodeRecord(
        node_id="n",
        kinds=("passage",),
        properties={
            "source_id": "src",
            "document_version": "v1",
            "locator": "loc",
            "content_hash": "hash-1",
            "source_policy_version": "policy-1",
            "note": note,
        },
    )
    adapter, boundary = await open_boundary("g", [node], [], journal=journal)
    runner = runner_for(boundary, journal, run_id=run_id, active=run_id)
    envelope = _with_run(_persist(runner, "g", "inv-hex-seal"), run_id)
    before = peek(adapter, "g")
    arm(adapter, envelope.idempotency_key)
    with pytest.raises(OperationForbiddenError):
        await runner.run(envelope)
    assert runner.state_store.records == {}
    assert_unchanged(before, adapter, "g")
    assert token not in journal_text(store, run_id)


async def test_slc_explicit_candidate_id_does_not_split_dedup() -> None:
    left_node = structural_node("a", "src", "v1", "loc", "hash-same", candidate_id="forged-a")
    right_node = structural_node("b", "src", "v1", "loc", "hash-same", candidate_id="forged-b")
    left, right = await _two_bases(left_node, right_node)
    merged = await _run_merge([left[2], right[2]], "explicit-id")
    nodes = merged.value.artifact["nodes"]
    expected = pipe_candidate("src", "v1", "loc", "hash-same")
    assert len(nodes) == 1
    assert nodes[0]["id"] == expected
    assert nodes[0]["properties"]["candidate_id"] == expected
    provenance = merged.value.artifact["collection"]["provenance"]
    assert len(provenance) == 1
    assert provenance[0]["candidate_id"] == expected
    assert provenance[0]["parent_digests"] == sorted(
        [left[2].value.digest, right[2].value.digest]
    )
    assert merged.value.artifact["collection"]["conflicts"] == []


async def test_slc_discovery_missing_provenance_is_excluded() -> None:
    admitted = structural_node("a", "src", "v1", "loc-a", "hash-a", trust_plane="admitted")
    base = {
        "source_id": "src",
        "document_version": "v1",
        "locator": "loc-d",
        "content_hash": "hash-d",
        "source_policy_version": "policy-1",
        "trust_plane": "discovery",
    }
    for field in ("source_id", "document_version", "locator", "content_hash"):
        properties = dict(base)
        del properties[field]
        discovery = NodeRecord(node_id="d", kinds=("passage",), properties=properties)
        _left, right = await _two_bases(admitted, discovery)
        merged = await _run_merge([_left[2], right[2]], f"gap-{field}")
        ids = {node["id"] for node in merged.value.artifact["nodes"]}
        assert "d" not in ids
        assert all(
            node["properties"].get("trust_plane") != "discovery"
            for node in merged.value.artifact["nodes"]
        )
        assert any(
            item["kind"] == "discovery_exclusion"
            and item["candidate_id"] == "d"
            and item["trust_plane"] == "discovery"
            and right[2].value.digest in item["parent_digests"]
            for item in merged.value.exclusions
        )


async def test_slc_prior_answer_is_evidence_true_is_forbidden() -> None:
    run_id = "run-evidence-bit"
    store, journal = make_journal(run_id)
    node = NodeRecord(
        node_id="n",
        kinds=("passage",),
        properties={
            "source_id": "src",
            "document_version": "v1",
            "locator": "loc",
            "content_hash": "hash-1",
            "source_policy_version": "policy-1",
            "prior_answer_is_evidence": True,
        },
    )
    adapter, boundary = await open_boundary("g", [node], [], journal=journal)
    runner = runner_for(boundary, journal, run_id=run_id, active=run_id)
    envelope = _with_run(_persist(runner, "g", "inv-evidence"), run_id)
    before = peek(adapter, "g")
    arm(adapter, envelope.idempotency_key)
    with pytest.raises(OperationForbiddenError):
        await runner.run(envelope)
    assert runner.state_store.records == {}
    assert_unchanged(before, adapter, "g")
    assert "prior_answer_is_evidence" not in journal_text(store, run_id)


# Values other than boolean True. The key is forbidden for every one of them.
_EVIDENCE_VALUES = (False, 0, 1, "true", "false", "yes")
_DISGUISED_DISCOVERY = (" discovery ", "Discovery")


def _evidence_label(value: object) -> str:
    return hashlib.sha256(repr(value).encode("ascii")).hexdigest()[:8]


def _inject_evidence(artifact: dict[str, Any], value: object) -> dict[str, Any]:
    tainted = dict(artifact)
    tainted["nodes"] = [dict(node) for node in artifact["nodes"]]
    tainted["nodes"][0] = dict(tainted["nodes"][0])
    properties = dict(tainted["nodes"][0]["properties"])
    properties["prior_answer_is_evidence"] = value
    tainted["nodes"][0]["properties"] = properties
    return tainted


async def test_slc_prior_answer_is_evidence_key_is_not_persisted() -> None:
    for value in _EVIDENCE_VALUES:
        label = _evidence_label(value)
        run_id = f"run-ev-save-{label}"
        store, journal = make_journal(run_id)
        node = NodeRecord(
            node_id="n",
            kinds=("passage",),
            properties={
                "source_id": "src",
                "document_version": "v1",
                "locator": "loc",
                "content_hash": "hash-1",
                "source_policy_version": "policy-1",
                "prior_answer_is_evidence": value,
            },
        )
        adapter, boundary = await open_boundary("g", [node], [], journal=journal)
        runner = runner_for(boundary, journal, run_id=run_id, active=run_id)
        envelope = _with_run(_persist(runner, "g", f"inv-ev-save-{label}"), run_id)
        before = peek(adapter, "g")
        arm(adapter, envelope.idempotency_key)
        with pytest.raises(OperationForbiddenError):
            await runner.run(envelope)
        text = journal_text(store, run_id)
        assert runner.state_store.records == {}, value
        assert_unchanged(before, adapter, "g")
        assert "prior_answer_is_evidence" not in text
        assert f'"kind": "{EVENT_RESULT}"' not in text


async def test_slc_prior_answer_is_evidence_key_is_not_loaded_or_merged() -> None:
    _store, _journal, _runner, saved = await _persist_pair()
    left, right = await _two_bases(
        structural_node("a", "src", "v1", "loc-a", "hash-a"),
        structural_node("b", "src", "v1", "loc-b", "hash-b"),
    )
    for value in _EVIDENCE_VALUES:
        label = _evidence_label(value)
        tainted = _inject_evidence(dict(saved.value.artifact), value)
        run_id = f"run-ev-load-{label}"
        store, journal = make_journal(run_id)
        adapter, boundary = await open_boundary("g", [], [], journal=journal)
        fresh = runner_for(boundary, journal, run_id=run_id, active=run_id)
        envelope = _with_run(
            _restore(tainted, digest_of(tainted), "g", f"inv-ev-load-{label}"),
            run_id,
        )
        before = peek(adapter, "g")
        arm(adapter, envelope.idempotency_key)
        with pytest.raises(OperationForbiddenError):
            await fresh.run(envelope)
        text = journal_text(store, run_id)
        assert fresh.state_store.records == {}, value
        assert_unchanged(before, adapter, "g")
        snap = peek(adapter, "g")
        assert snap is not None
        assert all("prior_answer_is_evidence" not in node.properties for node in snap.nodes)
        assert "prior_answer_is_evidence" not in text
        assert f'"kind": "{EVENT_RESULT}"' not in text

        merged_tainted = _inject_evidence(dict(right[2].value.artifact), value)
        bases = [
            {"digest": left[2].value.digest, "artifact": dict(left[2].value.artifact)},
            {"digest": digest_of(merged_tainted), "artifact": merged_tainted},
        ]
        merge_run = f"run-ev-merge-{label}"
        mstore, mjournal = make_journal(merge_run)
        _madapter, mboundary = await open_boundary("scratch", [], [], journal=mjournal)
        mrunner = runner_for(mboundary, mjournal, run_id=merge_run, active=merge_run)
        menvelope = _with_run(_merge(bases, f"inv-ev-merge-{label}"), merge_run)
        arm(_madapter, menvelope.idempotency_key)
        with pytest.raises(OperationForbiddenError):
            await mrunner.run(menvelope)
        merge_text = journal_text(mstore, merge_run)
        assert mrunner.state_store.puts == [], value
        assert "prior_answer_is_evidence" not in merge_text
        assert f'"kind": "{EVENT_RESULT}"' not in merge_text


async def test_slc_missing_trust_plane_is_not_admitted() -> None:
    for plane in ("absent", " "):
        admitted = structural_node("a", "src", "v1", "loc-a", "hash-a", trust_plane="admitted")
        properties: dict[str, object] = {
            "source_id": "src",
            "document_version": "v1",
            "locator": "loc-bare",
            "content_hash": "hash-bare",
            "source_policy_version": "policy-1",
        }
        if plane != "absent":
            properties["trust_plane"] = plane
        bare = NodeRecord(node_id="bare", kinds=("passage",), properties=properties)
        _left, right = await _two_bases(admitted, bare)
        merged = await _run_merge([_left[2], right[2]], f"bare-{_evidence_label(plane)}")
        admitted_id = pipe_candidate("src", "v1", "loc-a", "hash-a")
        bare_id = pipe_candidate("src", "v1", "loc-bare", "hash-bare")
        nodes = merged.value.artifact["nodes"]
        assert [node["id"] for node in nodes] == [admitted_id]
        assert "bare" not in {node["id"] for node in nodes}
        assert all(node["properties"].get("content_hash") != "hash-bare" for node in nodes)
        assert all(node["properties"].get("trust_plane") != plane for node in nodes)
        match = next(
            item for item in merged.value.exclusions if item["kind"] == "missing_trust_plane"
        )
        assert match["candidate_id"] == bare_id
        assert match.get("trust_plane") != "admitted"
        assert right[2].value.digest in match["parent_digests"]
        assert bare_id not in merged.value.artifact["collection"]["candidate_ids"]


async def test_slc_disguised_discovery_plane_is_not_admitted() -> None:
    for plane in _DISGUISED_DISCOVERY:
        admitted = structural_node("a", "src", "v1", "loc-a", "hash-a", trust_plane="admitted")
        discovery = NodeRecord(
            node_id="d",
            kinds=("passage",),
            properties={
                "source_id": "src",
                "document_version": "v1",
                "locator": "loc-d",
                "content_hash": "hash-d",
                "source_policy_version": "policy-1",
                "trust_plane": plane,
            },
        )
        _left, right = await _two_bases(admitted, discovery)
        merged = await _run_merge([_left[2], right[2]], f"disc-{_evidence_label(plane)}")
        admitted_id = pipe_candidate("src", "v1", "loc-a", "hash-a")
        discovery_id = pipe_candidate("src", "v1", "loc-d", "hash-d")
        nodes = merged.value.artifact["nodes"]
        ids = {node["id"] for node in nodes}
        assert ids == {admitted_id}
        assert "d" not in ids
        assert all(node["properties"].get("trust_plane") != plane for node in nodes)
        assert all(node["properties"].get("trust_plane") != "discovery" for node in nodes)
        assert any(
            item["kind"] == "discovery_exclusion"
            and item["candidate_id"] == discovery_id
            and item["trust_plane"] == "discovery"
            and right[2].value.digest in item["parent_digests"]
            for item in merged.value.exclusions
        )


async def test_slc_disguised_discovery_without_provenance_stays_excluded() -> None:
    for plane in _DISGUISED_DISCOVERY:
        admitted = structural_node("a", "src", "v1", "loc-a", "hash-a", trust_plane="admitted")
        discovery = NodeRecord(
            node_id="d",
            kinds=("passage",),
            properties={
                "source_id": "src",
                "document_version": "v1",
                "locator": "loc-d",
                "source_policy_version": "policy-1",
                "trust_plane": plane,
            },
        )
        _left, right = await _two_bases(admitted, discovery)
        merged = await _run_merge([_left[2], right[2]], f"gap-{_evidence_label(plane)}")
        ids = {node["id"] for node in merged.value.artifact["nodes"]}
        assert "d" not in ids
        assert all(node["properties"].get("trust_plane") != plane for node in merged.value.artifact["nodes"])
        assert any(
            item["kind"] == "discovery_exclusion"
            and item["candidate_id"] == "d"
            and item["trust_plane"] == "discovery"
            and right[2].value.digest in item["parent_digests"]
            for item in merged.value.exclusions
        )
