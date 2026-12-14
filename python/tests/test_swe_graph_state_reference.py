"""Durable artifact-store/reference contract for graph.persist/restore v2.

The v2 operations store the deterministic lossless JSON bytes of the
``swe.graph.state`` artifact in a host-injected async artifact store and put
only a versioned reference in the journal. The artifact format, v1 content
digest formula, graph_id restore rule, operation journal, replay and budget
lifecycle are reused unchanged; v2 input/idempotency identity is lossless.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import subprocess
import sys
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest

from swe_artifact_store_stub import FileArtifactStore, sample_edges, sample_nodes, sample_mutations
from swe.budget import BudgetExceeded, BudgetOutcome, BudgetRequest, RuntimeBudget
from swe.canonicalize import canonicalize, sha256_hex
from swe.graph_boundary import (
    EdgePattern,
    EdgeRecord,
    GraphBoundary,
    GraphMutation,
    InMemoryGraphAdapter,
    NodePattern,
    NodeRecord,
)
from swe.graph_operation import (
    EVENT_ARTIFACT_STORE_FAILED,
    EVENT_RESULT,
    EVENT_STARTED,
    GraphOperationRunner,
    GraphStateArtifactReference,
    MemoryOperationJournal,
    OperationArtifactError,
    OperationBudget,
    OperationEnvelope,
    OperationInputError,
    OperationJournalError,
    OperationReplayError,
    PersistStateV2Result,
    RestoreStateV2Result,
    STATE_FORMAT,
    STATE_VERSION,
)
from swe.traverse_host import find_traverse_server

GRAPH = "scratch-state"
SCOPE = "scope"


class CountingStore:
    def __init__(self, inner: Any) -> None:
        self.inner = inner
        self.puts: list[str] = []
        self.gets: list[str] = []

    async def put_if_absent(self, digest: str, payload: bytes) -> None:
        self.puts.append(digest)
        await self.inner.put_if_absent(digest, payload)

    async def get(self, digest: str) -> bytes | None:
        self.gets.append(digest)
        return await self.inner.get(digest)


class StaticStore:
    def __init__(self, *, value: Any = None, get_error: Exception | None = None, put_error: Exception | None = None) -> None:
        self.value = value
        self.get_error = get_error
        self.put_error = put_error
        self.puts: list[tuple[str, bytes]] = []
        self.gets: list[str] = []

    async def put_if_absent(self, digest: str, payload: bytes) -> None:
        self.puts.append((digest, payload))
        if self.put_error is not None:
            raise self.put_error

    async def get(self, digest: str) -> bytes | None:
        self.gets.append(digest)
        if self.get_error is not None:
            raise self.get_error
        return self.value


class CountingAdapter(InMemoryGraphAdapter):
    def __init__(self) -> None:
        super().__init__()
        self.queries = 0
        self.mutates = 0

    async def query_nodes(
        self, pattern: NodePattern, *, limit: int = 100, cursor: str | None = None
    ) -> Any:
        self.queries += 1
        return await super().query_nodes(pattern, limit=limit, cursor=cursor)

    async def query_edges(
        self, pattern: EdgePattern, *, limit: int = 100, cursor: str | None = None
    ) -> Any:
        self.queries += 1
        return await super().query_edges(pattern, limit=limit, cursor=cursor)

    async def mutate(self, mutations: Any, *, provenance: Any = None) -> Any:
        self.mutates += 1
        return await super().mutate(mutations, provenance=provenance)


class FailOnResultJournal(MemoryOperationJournal):
    async def append(self, key: str, event: Any) -> None:
        if event.get("kind") == EVENT_RESULT:
            raise RuntimeError("result journal append failed")
        await super().append(key, event)


class RecordingLedger:
    def __init__(self, *, allow: bool = True) -> None:
        self.allow = allow
        self.reserve_calls: list[dict[str, Any]] = []
        self.settle_calls: list[dict[str, Any]] = []
        self.release_calls: list[dict[str, Any]] = []
        self._next = 0
        self._ledger_state: dict[str, Any] = {}

    def reserve(self, *, run_id: str, account: str, amount_milli: int, key: str) -> int:
        self.reserve_calls.append(
            {
                "run_id": run_id,
                "account": account,
                "amount_milli": amount_milli,
                "key": key,
            }
        )
        if not self.allow:
            raise ValueError("insufficient funds")
        self._next += 1
        self._ledger_state[key] = {"status": "reserved", "id": self._next}
        return self._next

    def settle(self, *, reservation_id: int, spent_milli: int, key: str) -> None:
        self.settle_calls.append(
            {
                "reservation_id": reservation_id,
                "spent_milli": spent_milli,
                "key": key,
            }
        )
        self._ledger_state[key] = {"status": "settled", "spent_milli": spent_milli}

    def release(self, *, reservation_id: int, key: str) -> None:
        self.release_calls.append({"reservation_id": reservation_id, "key": key})
        self._ledger_state[key] = {"status": "released"}

    def lookup(self, *, key: str) -> dict[str, Any] | None:
        return self._ledger_state.get(key)

    def balance(self, *, account: str) -> dict[str, int]:
        return {"allocated_milli": 1000, "spent_milli": 0, "reserved_milli": 0}

    def events(self) -> list[dict[str, Any]]:
        return []


class FixedPolicy:
    def __init__(self, *, reserve_milli: int = 10, failure_milli: int = 3) -> None:
        self.reserve_milli = reserve_milli
        self.failure_milli = failure_milli

    def reserve(self, request: BudgetRequest) -> int:
        return self.reserve_milli

    def settle(self, request: BudgetRequest, outcome: BudgetOutcome) -> int:
        return self.reserve_milli if outcome.ok else self.failure_milli


def _budget(*, allow: bool = True) -> tuple[RuntimeBudget, RecordingLedger]:
    ledger = RecordingLedger(allow=allow)
    budget = RuntimeBudget(ledger, FixedPolicy(), account="scope-budget")
    return budget, ledger


def _persist_envelope(
    *, graph_id: str = GRAPH, run_id: str = "persist-run", invocation_id: str = "persist-1"
) -> OperationEnvelope:
    return OperationEnvelope.graph_persist_state_v2(
        {"graph_id": graph_id},
        auth_scope=SCOPE,
        run_id=run_id,
        invocation_id=invocation_id,
    )


def _restore_envelope(
    reference: GraphStateArtifactReference,
    *,
    graph_id: str = GRAPH,
    run_id: str = "restore-run",
    invocation_id: str = "restore-1",
) -> OperationEnvelope:
    return OperationEnvelope.graph_restore_state_v2(
        {"graph_id": graph_id, "reference": reference.to_json()},
        auth_scope=SCOPE,
        run_id=run_id,
        invocation_id=invocation_id,
    )


def _reference(
    *,
    digest: str | None = None,
    artifact_sha256: str | None = None,
    size_bytes: int = 1,
    graph_id: str = GRAPH,
) -> GraphStateArtifactReference:
    return GraphStateArtifactReference(
        format=STATE_FORMAT,
        version=STATE_VERSION,
        graph_id=graph_id,
        digest=digest or "a" * 64,
        artifact_sha256=artifact_sha256 or "b" * 64,
        size_bytes=size_bytes,
    )


async def _source_boundary(
    *, adapter: CountingAdapter | None = None, graph_id: str = GRAPH
) -> tuple[GraphBoundary, CountingAdapter]:
    chosen = adapter or CountingAdapter()
    boundary = GraphBoundary(chosen)
    await boundary.open_graph(graph_id)
    await boundary.mutate(*sample_mutations())
    return boundary, chosen


def _lossless_bytes(artifact: dict[str, Any]) -> bytes:
    return json.dumps(
        artifact,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    ).encode("utf-8")


def _content_digest_of(artifact: dict[str, Any]) -> str:
    nodes = artifact.get("nodes") or []
    edges = artifact.get("edges") or []
    content = {
        "nodes": sorted(
            (
                {
                    "id": node["id"],
                    "kinds": list(node["kinds"]),
                    "properties": canonicalize(dict(node["properties"])),
                }
                for node in nodes
            ),
            key=lambda item: item["id"],
        ),
        "edges": sorted(
            (
                {
                    "id": edge["id"],
                    "source": edge["source"],
                    "target": edge["target"],
                    "kind": edge["kind"],
                    "properties": canonicalize(dict(edge["properties"])),
                }
                for edge in edges
            ),
            key=lambda item: item["id"],
        ),
    }
    return sha256_hex(content)


def _artifact(
    *,
    graph_id: str = GRAPH,
    nodes: list[dict[str, Any]] | None = None,
    edges: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    artifact = {
        "format": STATE_FORMAT,
        "version": STATE_VERSION,
        "graph_id": graph_id,
        "digest": "",
        "nodes": nodes
        if nodes is not None
        else [{"id": "n1", "kinds": ["Record"], "properties": {"label": "alpha"}}],
        "edges": edges if edges is not None else [],
    }
    artifact["digest"] = _content_digest_of(artifact)
    return artifact


def _stored_reference(artifact: dict[str, Any]) -> tuple[bytes, GraphStateArtifactReference]:
    raw = _lossless_bytes(artifact)
    reference = GraphStateArtifactReference(
        format=STATE_FORMAT,
        version=STATE_VERSION,
        graph_id=str(artifact["graph_id"]),
        digest=str(artifact["digest"]),
        artifact_sha256=hashlib.sha256(raw).hexdigest(),
        size_bytes=len(raw),
    )
    return raw, reference


class CommitThenRaiseStore:
    def __init__(self, inner: Any, *, error: Exception | None = None) -> None:
        self.inner = inner
        if error is None:
            error = RuntimeError("commit then raise")
        self.error = error
        self.puts: list[str] = []
        self.gets: list[str] = []

    async def put_if_absent(self, digest: str, payload: bytes) -> None:
        self.puts.append(digest)
        await self.inner.put_if_absent(digest, payload)
        raise self.error

    async def get(self, digest: str) -> bytes | None:
        self.gets.append(digest)
        return await self.inner.get(digest)


class CancelAfterPutStore(CommitThenRaiseStore):
    def __init__(self, inner: Any) -> None:
        super().__init__(inner, error=asyncio.CancelledError("cancel after put"))


class CancelOnGetStore:
    def __init__(self) -> None:
        self.gets = 0

    async def put_if_absent(self, digest: str, payload: bytes) -> None:
        raise AssertionError("put must not be called")

    async def get(self, digest: str) -> bytes | None:
        self.gets += 1
        raise asyncio.CancelledError("cancel during get")


class PartialFailAdapter(InMemoryGraphAdapter):
    def __init__(self) -> None:
        super().__init__()
        self.mutates = 0

    async def mutate(self, mutations: Any, *, provenance: Any = None) -> Any:
        self.mutates += 1
        ordered = list(mutations)
        if ordered:
            await super().mutate([ordered[0]], provenance=provenance)
        raise RuntimeError("partial adapter failure")


def test_artifact_reference_roundtrip_and_schema_fail_closed() -> None:
    reference = _reference(size_bytes=123)
    assert GraphStateArtifactReference.from_json(reference.to_json()) == reference
    assert set(reference.to_json()) == {
        "format",
        "version",
        "graph_id",
        "digest",
        "artifact_sha256",
        "size_bytes",
    }
    for patch in (
        {"path": "/tmp/artifact"},
        {"uri": "file:///tmp/artifact"},
        {"url": "https://example.invalid/artifact"},
    ):
        with pytest.raises(OperationInputError, match="unknown fields"):
            GraphStateArtifactReference.from_json({**reference.to_json(), **patch})
    for field, value in (
        ("format", "other"),
        ("version", 2),
        ("graph_id", ""),
        ("digest", "short"),
        ("artifact_sha256", "not-hex"),
        ("size_bytes", -1),
        ("size_bytes", True),
    ):
        with pytest.raises(OperationInputError):
            GraphStateArtifactReference.from_json({**reference.to_json(), field: value})
    missing = reference.to_json()
    del missing["artifact_sha256"]
    with pytest.raises(OperationInputError, match="missing fields"):
        GraphStateArtifactReference.from_json(missing)


async def test_v2_requires_injected_store_and_rejects_inline_artifact(
    tmp_path: Path,
) -> None:
    boundary, adapter = await _source_boundary()
    journal = MemoryOperationJournal()
    runner = GraphOperationRunner(boundary, journal=journal, authorized_scopes={SCOPE})
    envelope = _persist_envelope()
    with pytest.raises(OperationArtifactError) as missing:
        await runner.execute(envelope)
    assert missing.value.cause == "artifact_store_absent"
    assert adapter.queries == 0
    recorded = await journal.read(envelope.idempotency_key)
    assert [event["kind"] for event in recorded] == [EVENT_ARTIFACT_STORE_FAILED]
    assert not any(event["kind"] == EVENT_STARTED for event in recorded)

    # A missing preflight store does not consume the key; injecting the store
    # and retrying the identical envelope succeeds.
    store = FileArtifactStore(tmp_path / "store")
    retry = GraphOperationRunner(
        boundary,
        journal=journal,
        authorized_scopes={SCOPE},
        artifact_store=store,
    )
    result = await retry.execute(envelope)
    assert result.replayed is False
    assert isinstance(result.value, PersistStateV2Result)
    assert adapter.queries > 0

    target_adapter = CountingAdapter()
    target = GraphBoundary(target_adapter)
    await target.open_graph(GRAPH)
    restore = _restore_envelope(result.value.reference)
    restore_runner = GraphOperationRunner(
        target, journal=MemoryOperationJournal(), authorized_scopes={SCOPE}
    )
    with pytest.raises(OperationArtifactError) as no_store:
        await restore_runner.execute(restore)
    assert no_store.value.cause == "artifact_store_absent"
    assert target_adapter.mutates == 0

    with pytest.raises(OperationInputError, match="unknown fields"):
        OperationEnvelope.graph_restore_state_v2(
            {
                "graph_id": GRAPH,
                "reference": result.value.reference.to_json(),
                "artifact": {"format": STATE_FORMAT, "version": STATE_VERSION},
            },
            auth_scope=SCOPE,
            run_id="inline",
            invocation_id="restore-1",
        )
    invalid_store = GraphOperationRunner(
        target,
        journal=MemoryOperationJournal(),
        authorized_scopes={SCOPE},
        artifact_store=object(),
    )
    with pytest.raises(OperationArtifactError) as invalid:
        await invalid_store.execute(restore)
    assert invalid.value.cause == "artifact_store_invalid"
    assert target_adapter.mutates == 0


async def test_persist_v2_journal_is_reference_only_and_restore_reads_fresh_store(
    tmp_path: Path,
) -> None:
    store_dir = tmp_path / "store"
    store = CountingStore(FileArtifactStore(store_dir))
    boundary, _adapter = await _source_boundary()
    journal = MemoryOperationJournal()
    runner = GraphOperationRunner(
        boundary,
        journal=journal,
        authorized_scopes={SCOPE},
        artifact_store=store,
    )
    envelope = _persist_envelope()
    first = await runner.execute(envelope)
    value = first.value
    assert isinstance(value, PersistStateV2Result)
    reference = value.reference
    assert value.graph_id == GRAPH
    assert value.node_count == 2 and value.edge_count == 1
    assert value.state_version == STATE_VERSION
    assert reference.format == STATE_FORMAT
    assert reference.version == STATE_VERSION
    assert reference.graph_id == GRAPH
    assert len(reference.digest) == 64
    assert store.puts == [reference.artifact_sha256]
    raw = (store_dir / reference.artifact_sha256).read_bytes()
    assert len(raw) == reference.size_bytes
    assert hashlib.sha256(raw).hexdigest() == reference.artifact_sha256
    artifact = json.loads(raw.decode("utf-8"))
    assert artifact["format"] == STATE_FORMAT
    assert artifact["version"] == STATE_VERSION
    assert artifact["graph_id"] == GRAPH
    assert artifact["digest"] == reference.digest
    assert len(artifact["nodes"]) == 2 and len(artifact["edges"]) == 1

    recorded = await journal.read(envelope.idempotency_key)
    result_event = next(event for event in recorded if event["kind"] == EVENT_RESULT)
    result_payload = result_event["metadata"]["value"]
    assert "artifact" not in result_payload
    assert result_payload["reference"] == reference.to_json()
    serialized_result = json.dumps(result_payload, sort_keys=True)
    assert '"nodes"' not in serialized_result
    assert '"edges"' not in serialized_result
    assert "alpha" not in json.dumps(recorded, sort_keys=True)

    # A fresh store instance and boundary restore from the reference only.
    fresh_store = CountingStore(FileArtifactStore(store_dir))
    target_adapter = CountingAdapter()
    target = GraphBoundary(target_adapter)
    await target.open_graph(GRAPH)
    restore_journal = MemoryOperationJournal()
    restore_runner = GraphOperationRunner(
        target,
        journal=restore_journal,
        authorized_scopes={SCOPE},
        artifact_store=fresh_store,
    )
    restore_envelope = _restore_envelope(reference)
    restored = await restore_runner.execute(restore_envelope)
    assert isinstance(restored.value, RestoreStateV2Result)
    assert restored.value.graph_id == GRAPH
    assert restored.value.reference == reference
    assert restored.value.digest == reference.digest  # type: ignore[attr-defined]
    assert restored.value.applied == 3
    assert restored.value.node_count == 2 and restored.value.edge_count == 1
    assert restored.value.backend == "A2"
    assert fresh_store.gets == [reference.artifact_sha256]
    assert target_adapter.mutates == 1
    snapshot = await target.snapshot()
    assert [node.node_id for node in snapshot.nodes] == sorted(node.node_id for node in snapshot.nodes)
    assert {node.node_id for node in snapshot.nodes} == {"n1", "n2"}
    assert {edge.edge_id for edge in snapshot.edges} == {"e1"}
    # The restore result journal also carries only the reference, not the artifact.
    restore_events = await restore_journal.read(restore_envelope.idempotency_key)
    restore_result = next(
        event for event in restore_events if event["kind"] == EVENT_RESULT
    )
    assert "artifact" not in restore_result["metadata"]["value"]
    assert restore_result["metadata"]["value"]["reference"] == reference.to_json()


async def test_restore_v2_preserves_v1_graph_id_semantics(tmp_path: Path) -> None:
    store = FileArtifactStore(tmp_path / "store")
    source, _ = await _source_boundary(graph_id="source-state")
    persisted = await GraphOperationRunner(
        source,
        journal=MemoryOperationJournal(),
        authorized_scopes={SCOPE},
        artifact_store=store,
    ).execute(_persist_envelope(graph_id="source-state"))
    reference = persisted.value.reference

    target_adapter = CountingAdapter()
    target = GraphBoundary(target_adapter)
    await target.open_graph("destination-state")
    runner = GraphOperationRunner(
        target,
        journal=MemoryOperationJournal(),
        authorized_scopes={SCOPE},
        artifact_store=store,
    )
    with pytest.raises(OperationInputError, match="is not the target graph"):
        await runner.execute(
            _restore_envelope(reference, graph_id="destination-state")
        )
    assert target_adapter.mutates == 0
    assert (await target.snapshot()).nodes == ()


async def test_restore_v2_missing_and_tampered_references_fail_closed(
    tmp_path: Path,
) -> None:
    store_dir = tmp_path / "store"
    store = FileArtifactStore(store_dir)
    source, _ = await _source_boundary()
    persisted = await GraphOperationRunner(
        source,
        journal=MemoryOperationJournal(),
        authorized_scopes={SCOPE},
        artifact_store=store,
    ).execute(_persist_envelope())
    reference = persisted.value.reference
    artifact_path = store_dir / reference.artifact_sha256
    canonical = artifact_path.read_bytes()

    target_adapter = CountingAdapter()
    target = GraphBoundary(target_adapter)
    await target.open_graph(GRAPH)

    missing_journal = MemoryOperationJournal()
    missing_runner = GraphOperationRunner(
        target,
        journal=missing_journal,
        authorized_scopes={SCOPE},
        artifact_store=FileArtifactStore(tmp_path / "empty-store"),
    )
    with pytest.raises(OperationArtifactError) as missing:
        await missing_runner.execute(_restore_envelope(reference))
    assert missing.value.cause == "artifact_missing"
    assert target_adapter.mutates == 0
    events = await missing_journal.read(_restore_envelope(reference).idempotency_key)
    assert any(event["kind"] == EVENT_ARTIFACT_STORE_FAILED for event in events)
    assert not any(event["kind"] == EVENT_RESULT for event in events)

    artifact_path.write_bytes(canonical[:-1] + b" ")
    tampered_journal = MemoryOperationJournal()
    tampered_runner = GraphOperationRunner(
        target,
        journal=tampered_journal,
        authorized_scopes={SCOPE},
        artifact_store=FileArtifactStore(store_dir),
    )
    with pytest.raises(OperationArtifactError) as tampered:
        await tampered_runner.execute(_restore_envelope(reference))
    assert tampered.value.cause == "artifact_tampered"
    assert target_adapter.mutates == 0
    assert not any(
        event["kind"] == EVENT_RESULT
        for event in await tampered_journal.read(_restore_envelope(reference).idempotency_key)
    )

    # Store read failures are typed and fail closed before mutation.
    failing_runner = GraphOperationRunner(
        target,
        journal=MemoryOperationJournal(),
        authorized_scopes={SCOPE},
        artifact_store=StaticStore(get_error=RuntimeError("store down")),
    )
    with pytest.raises(OperationArtifactError) as store_error:
        await failing_runner.execute(_restore_envelope(reference))
    assert store_error.value.cause == "artifact_store_error"
    assert target_adapter.mutates == 0

    # Bytes that match the reference digest but are not valid canonical JSON
    # fail closed as malformed.
    malformed = b"not-json"
    malformed_ref = _reference(
        artifact_sha256=hashlib.sha256(malformed).hexdigest(),
        size_bytes=len(malformed),
    )
    malformed_runner = GraphOperationRunner(
        target,
        journal=MemoryOperationJournal(),
        authorized_scopes={SCOPE},
        artifact_store=StaticStore(value=malformed),
    )
    with pytest.raises(OperationArtifactError) as malformed_error:
        await malformed_runner.execute(_restore_envelope(malformed_ref))
    assert malformed_error.value.cause == "artifact_malformed"
    assert target_adapter.mutates == 0

    noncanonical = b'{"format": "swe.graph.state"}'
    noncanonical_ref = _reference(
        artifact_sha256=hashlib.sha256(noncanonical).hexdigest(),
        size_bytes=len(noncanonical),
    )
    with pytest.raises(OperationArtifactError) as canonical_error:
        await GraphOperationRunner(
            target,
            journal=MemoryOperationJournal(),
            authorized_scopes={SCOPE},
            artifact_store=StaticStore(value=noncanonical),
        ).execute(_restore_envelope(noncanonical_ref))
    assert canonical_error.value.cause == "artifact_malformed"
    assert target_adapter.mutates == 0


async def test_persist_v2_store_conflict_and_put_failure_fail_closed(
    tmp_path: Path,
) -> None:
    store_dir = tmp_path / "store"
    store = FileArtifactStore(store_dir)
    source, _ = await _source_boundary()
    runner = GraphOperationRunner(
        source,
        journal=MemoryOperationJournal(),
        authorized_scopes={SCOPE},
        artifact_store=store,
    )
    first = await runner.execute(_persist_envelope(invocation_id="persist-1"))
    reference = first.value.reference
    path = store_dir / reference.artifact_sha256
    path.write_bytes(b"corrupt-existing-bytes")

    journal = MemoryOperationJournal()
    conflict_runner = GraphOperationRunner(
        source,
        journal=journal,
        authorized_scopes={SCOPE},
        artifact_store=FileArtifactStore(store_dir),
    )
    with pytest.raises(OperationArtifactError) as conflict:
        await conflict_runner.execute(_persist_envelope(invocation_id="persist-2"))
    assert conflict.value.cause == "artifact_store_error"
    assert path.read_bytes() == b"corrupt-existing-bytes"
    events = await journal.read(
        _persist_envelope(invocation_id="persist-2").idempotency_key
    )
    assert not any(event["kind"] == EVENT_RESULT for event in events)

    failing = GraphOperationRunner(
        source,
        journal=MemoryOperationJournal(),
        authorized_scopes={SCOPE},
        artifact_store=StaticStore(put_error=RuntimeError("disk full")),
    )
    with pytest.raises(OperationArtifactError) as put_error:
        await failing.execute(_persist_envelope(invocation_id="persist-3"))
    assert put_error.value.cause == "artifact_store_error"


async def test_replay_is_historical_receipt_and_new_restore_always_verifies(
    tmp_path: Path,
) -> None:
    store_dir = tmp_path / "store"
    counting = CountingStore(FileArtifactStore(store_dir))
    source, _ = await _source_boundary()
    persist_journal = MemoryOperationJournal()
    persist_env = _persist_envelope()
    persist_runner = GraphOperationRunner(
        source,
        journal=persist_journal,
        authorized_scopes={SCOPE},
        artifact_store=counting,
    )
    persisted = await persist_runner.execute(persist_env)
    reference = persisted.value.reference
    artifact_path = store_dir / reference.artifact_sha256
    artifact_path.unlink()

    counting.puts.clear()
    counting.gets.clear()
    replayed_persist = await persist_runner.execute(persist_env)
    assert replayed_persist.replayed is True
    assert replayed_persist.value.reference == reference
    assert counting.puts == [] and counting.gets == []
    assert not artifact_path.exists()

    # Restore once while artifact exists; then delete it and replay the same
    # invocation: replay is the historical receipt and does not verify store
    # availability again. Persist the artifact again first because the
    # previous replay check removed it.
    source2, _ = await _source_boundary()
    fresh = await GraphOperationRunner(
        source2,
        journal=MemoryOperationJournal(),
        authorized_scopes={SCOPE},
        artifact_store=FileArtifactStore(store_dir),
    ).execute(_persist_envelope(invocation_id="persist-fresh"))
    reference = fresh.value.reference
    artifact_path = store_dir / reference.artifact_sha256
    restore_target_adapter = CountingAdapter()
    restore_target = GraphBoundary(restore_target_adapter)
    await restore_target.open_graph(GRAPH)
    restore_journal = MemoryOperationJournal()
    restore_env = _restore_envelope(reference)
    restore_runner = GraphOperationRunner(
        restore_target,
        journal=restore_journal,
        authorized_scopes={SCOPE},
        artifact_store=FileArtifactStore(store_dir),
    )
    restored = await restore_runner.execute(restore_env)
    assert restored.value.applied == 3
    assert restore_target_adapter.mutates == 1
    artifact_path.unlink()
    replay = await restore_runner.execute(restore_env)
    assert replay.replayed is True
    assert replay.value.reference == reference
    assert restore_target_adapter.mutates == 1
    # A new restore invocation verifies the store again and fails closed.
    with pytest.raises(OperationArtifactError) as missing:
        await restore_runner.execute(
            _restore_envelope(reference, invocation_id="restore-new")
        )
    assert missing.value.cause == "artifact_missing"
    assert restore_target_adapter.mutates == 1


async def test_concurrent_persist_v2_is_atomic_and_immutable(tmp_path: Path) -> None:
    store = FileArtifactStore(tmp_path / "store")
    source, _ = await _source_boundary()
    runners = [
        GraphOperationRunner(
            source,
            journal=MemoryOperationJournal(),
            authorized_scopes={SCOPE},
            artifact_store=store,
        )
        for _ in range(4)
    ]
    envelopes = [
        _persist_envelope(run_id=f"concurrent-{index}", invocation_id=f"persist-{index}")
        for index in range(4)
    ]
    results = await asyncio.gather(
        *(runner.execute(envelope) for runner, envelope in zip(runners, envelopes))
    )
    references = [result.value.reference for result in results]
    assert all(reference == references[0] for reference in references)
    raw = (store.root / references[0].artifact_sha256).read_bytes()
    assert hashlib.sha256(raw).hexdigest() == references[0].artifact_sha256
    assert len(raw) == references[0].size_bytes
    # Direct store contract: concurrent immutable puts of the same bytes are
    # idempotent; conflicting bytes under the same key fail closed.
    payload = b"same-bytes"
    digest = hashlib.sha256(payload).hexdigest()
    await asyncio.gather(*(store.put_if_absent(digest, payload) for _ in range(8)))
    with pytest.raises(ValueError, match="conflict"):
        await store.put_if_absent(digest, b"other-bytes")
    assert (store.root / digest).read_bytes() == payload


async def test_crash_between_store_put_and_journal_result_keeps_pending_hold(
    tmp_path: Path,
) -> None:
    store = CountingStore(FileArtifactStore(tmp_path / "store"))
    source, _ = await _source_boundary()
    journal = FailOnResultJournal()
    budget, ledger = _budget()
    envelope = OperationEnvelope.graph_persist_state_v2(
        {"graph_id": GRAPH},
        auth_scope=SCOPE,
        run_id="crash-run",
        invocation_id="persist-1",
        budget=OperationBudget(account="scope-budget"),
    )
    runner = GraphOperationRunner(
        source,
        journal=journal,
        authorized_scopes={SCOPE},
        budget=budget,
        artifact_store=store,
    )
    with pytest.raises(OperationJournalError):
        await runner.execute(envelope)
    assert len(store.puts) == 1
    recorded = await journal.read(envelope.idempotency_key)
    assert [event["kind"] for event in recorded] == [
        "authorized",
        "budget_reserved",
        EVENT_STARTED,
        "adapter_completed",
    ]
    assert not any(event["kind"] == EVENT_RESULT for event in recorded)
    assert len(budget.pending()) == 1
    assert len(ledger.reserve_calls) == 1
    assert ledger.settle_calls == []
    assert ledger.release_calls == []

    retry_journal = FailOnResultJournal()
    retry_journal._events.update(journal._events)  # type: ignore[attr-defined]
    retry_runner = GraphOperationRunner(
        source,
        journal=retry_journal,
        authorized_scopes={SCOPE},
        budget=budget,
        artifact_store=store,
    )
    with pytest.raises(OperationReplayError, match="started but has no recorded result"):
        await retry_runner.execute(envelope)
    assert len(store.puts) == 1
    assert len(ledger.reserve_calls) == 1
    assert ledger.settle_calls == []
    assert len(budget.pending()) == 1


async def test_budget_denial_precedes_store_and_adapter_io(tmp_path: Path) -> None:
    store = CountingStore(FileArtifactStore(tmp_path / "store"))
    source, adapter = await _source_boundary()
    budget, ledger = _budget(allow=False)
    runner = GraphOperationRunner(
        source,
        journal=MemoryOperationJournal(),
        authorized_scopes={SCOPE},
        budget=budget,
        artifact_store=store,
    )
    envelope = OperationEnvelope.graph_persist_state_v2(
        {"graph_id": GRAPH},
        auth_scope=SCOPE,
        run_id="denied-run",
        invocation_id="persist-1",
        budget=OperationBudget(account="scope-budget"),
    )
    queries_before = adapter.queries
    with pytest.raises(BudgetExceeded):
        await runner.execute(envelope)
    assert adapter.queries == queries_before
    assert store.puts == []

    reference = _reference()
    target_adapter = CountingAdapter()
    target = GraphBoundary(target_adapter)
    await target.open_graph(GRAPH)
    restore_budget, restore_ledger = _budget(allow=False)
    restore_runner = GraphOperationRunner(
        target,
        journal=MemoryOperationJournal(),
        authorized_scopes={SCOPE},
        budget=restore_budget,
        artifact_store=store,
    )
    restore_envelope = OperationEnvelope.graph_restore_state_v2(
        {"graph_id": GRAPH, "reference": reference.to_json()},
        auth_scope=SCOPE,
        run_id="denied-restore",
        invocation_id="restore-1",
        budget=OperationBudget(account="scope-budget"),
    )
    with pytest.raises(BudgetExceeded):
        await restore_runner.execute(restore_envelope)
    assert target_adapter.mutates == 0
    assert store.gets == []


@pytest.mark.skipif(
    find_traverse_server() is None,
    reason="traverse-server 0.9.2 vendor binary is not installed",
)
def test_real_traverse_process_restart_with_durable_file_store(tmp_path: Path) -> None:
    binary = find_traverse_server()
    assert binary is not None
    stub = Path(__file__).with_name("swe_artifact_store_stub.py")
    engine_dir = Path(__file__).resolve().parents[1]
    store_dir = tmp_path / "store"
    reference_path = tmp_path / "reference.json"
    restored_path = tmp_path / "restored.json"
    environment = dict(os.environ)
    environment["PYTHONPATH"] = os.pathsep.join(
        [str(engine_dir), environment.get("PYTHONPATH", "")]
    ).rstrip(os.pathsep)
    environment["PYTHONDONTWRITEBYTECODE"] = "1"
    environment["TRAVERSE_SERVER"] = str(binary)

    write = subprocess.run(
        [
            sys.executable,
            str(stub),
            "write",
            str(store_dir),
            str(reference_path),
        ],
        capture_output=True,
        text=True,
        env=environment,
        check=False,
    )
    assert write.returncode == 0, write.stderr
    written = json.loads(reference_path.read_text(encoding="utf-8"))
    assert written["graph_id"] == GRAPH
    assert written["node_count"] == 2
    assert written["edge_count"] == 1
    assert written["state_version"] == STATE_VERSION
    reference = written["reference"]
    assert reference["format"] == STATE_FORMAT
    assert reference["version"] == STATE_VERSION
    assert reference["graph_id"] == GRAPH
    assert set(reference) == {
        "format",
        "version",
        "graph_id",
        "digest",
        "artifact_sha256",
        "size_bytes",
    }
    artifact_file = store_dir / reference["artifact_sha256"]
    assert artifact_file.is_file()
    raw = artifact_file.read_bytes()
    assert hashlib.sha256(raw).hexdigest() == reference["artifact_sha256"]
    assert len(raw) == reference["size_bytes"]

    read = subprocess.run(
        [
            sys.executable,
            str(stub),
            "read",
            str(store_dir),
            str(reference_path),
            str(restored_path),
        ],
        capture_output=True,
        text=True,
        env=environment,
        check=False,
    )
    assert read.returncode == 0, read.stderr
    restored = json.loads(restored_path.read_text(encoding="utf-8"))
    assert restored["graph_id"] == GRAPH
    assert restored["reference"] == reference
    assert restored["applied"] == 3
    assert restored["node_count"] == 2
    assert restored["edge_count"] == 1
    assert restored["backend"] == "A2"
    assert restored["snapshot"]["nodes"] == [
        {"id": node.node_id, "kinds": list(node.kinds), "properties": dict(node.properties)}
        for node in sorted(sample_nodes(), key=lambda item: item.node_id)
    ]
    assert restored["snapshot"]["edges"] == [
        {
            "id": edge.edge_id,
            "source": edge.source_id,
            "target": edge.target_id,
            "kind": edge.kind,
            "properties": dict(edge.properties),
        }
        for edge in sample_edges()
    ]


async def test_v2_preserves_exact_ids_values_without_nfc_or_crlf_normalization(
    tmp_path: Path,
) -> None:
    graph_id = "g-e\u0301\r\nx"
    nfd = "n-e\u0301"
    nfc = "n-\u00e9"
    edge_id = "e-\u0301\r\n"
    edge_kind = "K\u0301\r\n"
    nodes = [
        NodeRecord(
            nfd,
            ("T\u0301",),
            {"value": "cafe\u0301", "crlf": "a\r\nb", "cr": "c\rd"},
        ),
        NodeRecord(nfc, ("T\u00c9",), {"value": "caf\u00e9"}),
    ]
    edge = EdgeRecord(edge_id, nfd, nfc, edge_kind, {"weight": 1.5})
    source = GraphBoundary(InMemoryGraphAdapter())
    await source.open_graph(graph_id)
    from swe.graph_boundary import GraphMutation

    await source.mutate(
        *(
            [GraphMutation.upsert_node(node) for node in nodes]
            + [GraphMutation.upsert_edge(edge)]
        )
    )
    store_dir = tmp_path / "store"
    journal = MemoryOperationJournal()
    runner = GraphOperationRunner(
        source,
        journal=journal,
        authorized_scopes={SCOPE},
        artifact_store=FileArtifactStore(store_dir),
    )
    persisted = await runner.execute(_persist_envelope(graph_id=graph_id))
    reference = persisted.value.reference
    assert reference.graph_id == graph_id
    raw = (store_dir / reference.artifact_sha256).read_bytes()
    artifact = json.loads(raw.decode("utf-8"))
    assert artifact["graph_id"] == graph_id
    shape = {node["id"]: node for node in artifact["nodes"]}
    assert set(shape) == {nfd, nfc}
    assert shape[nfd]["properties"]["value"] == "cafe\u0301"
    assert shape[nfd]["properties"]["crlf"] == "a\r\nb"
    assert shape[nfd]["properties"]["cr"] == "c\rd"
    assert shape[nfc]["properties"]["value"] == "caf\u00e9"
    assert shape[nfd]["kinds"] == ["T\u0301"]
    assert artifact["edges"][0]["id"] == edge_id
    assert artifact["edges"][0]["kind"] == edge_kind
    assert artifact["edges"][0]["properties"]["weight"] == 1.5

    # v1 digest formula is unchanged and agrees with v2's content digest.
    v1_source = GraphBoundary(InMemoryGraphAdapter())
    await v1_source.open_graph(graph_id)
    await v1_source.mutate(
        *(
            [GraphMutation.upsert_node(node) for node in nodes]
            + [GraphMutation.upsert_edge(edge)]
        )
    )
    v1 = await GraphOperationRunner(
        v1_source, journal=MemoryOperationJournal(), authorized_scopes={SCOPE}
    ).execute(
        OperationEnvelope.graph_persist_state(
            {"graph_id": graph_id},
            auth_scope=SCOPE,
            run_id="v1-persist",
            invocation_id="persist-v1",
        )
    )
    assert v1.value.digest == reference.digest
    assert v1.value.artifact["graph_id"] == graph_id

    target = GraphBoundary(InMemoryGraphAdapter())
    await target.open_graph(graph_id)
    restored = await GraphOperationRunner(
        target,
        journal=MemoryOperationJournal(),
        authorized_scopes={SCOPE},
        artifact_store=FileArtifactStore(store_dir),
    ).execute(_restore_envelope(reference, graph_id=graph_id))
    assert restored.value.reference == reference
    snapshot = await target.snapshot()
    by_id = {node.node_id: node for node in snapshot.nodes}
    assert set(by_id) == {nfd, nfc}
    assert by_id[nfd].properties["value"] == "cafe\u0301"
    assert by_id[nfd].properties["crlf"] == "a\r\nb"
    assert by_id[nfd].properties["cr"] == "c\rd"
    assert by_id[nfd].kinds == ("T\u0301",)
    assert by_id[nfc].properties["value"] == "caf\u00e9"
    (restored_edge,) = snapshot.edges
    assert restored_edge.edge_id == edge_id
    assert restored_edge.kind == edge_kind


async def test_v2_malformed_fields_and_dangling_edge_fail_closed_before_mutate() -> None:
    cases = [
        (
            "empty-node-id",
            _artifact(
                nodes=[{"id": "", "kinds": ["Record"], "properties": {}}],
            ),
        ),
        (
            "empty-node-kind",
            _artifact(
                nodes=[{"id": "n1", "kinds": [""], "properties": {}}],
            ),
        ),
        (
            "non-object-properties",
            _artifact(
                nodes=[{"id": "n1", "kinds": ["Record"], "properties": []}],
            ),
        ),
        (
            "empty-edge-kind",
            _artifact(
                nodes=[
                    {"id": "n1", "kinds": ["Record"], "properties": {}},
                    {"id": "n2", "kinds": ["Record"], "properties": {}},
                ],
                edges=[
                    {
                        "id": "e1",
                        "source": "n1",
                        "target": "n2",
                        "kind": "",
                        "properties": {},
                    }
                ],
            ),
        ),
        (
            "dangling-edge",
            _artifact(
                nodes=[{"id": "n1", "kinds": ["Record"], "properties": {}}],
                edges=[
                    {
                        "id": "e1",
                        "source": "n1",
                        "target": "missing",
                        "kind": "LINKS",
                        "properties": {},
                    }
                ],
            ),
        ),
    ]
    for name, artifact in cases:
        raw, reference = _stored_reference(artifact)
        target_adapter = CountingAdapter()
        target = GraphBoundary(target_adapter)
        await target.open_graph(GRAPH)
        journal = MemoryOperationJournal()
        runner = GraphOperationRunner(
            target,
            journal=journal,
            authorized_scopes={SCOPE},
            artifact_store=StaticStore(value=raw),
        )
        with pytest.raises(OperationArtifactError) as caught:
            await runner.execute(_restore_envelope(reference))
        assert caught.value.cause == "artifact_malformed", name
        assert target_adapter.mutates == 0, name
        events = await journal.read(_restore_envelope(reference).idempotency_key)
        assert any(event["kind"] == EVENT_ARTIFACT_STORE_FAILED for event in events), name
        assert not any(event["kind"] == EVENT_RESULT for event in events), name
        assert not any(event["kind"] == "adapter_failed" for event in events), name


async def test_commit_then_raise_store_put_fails_closed_without_double_charge(
    tmp_path: Path,
) -> None:
    inner = CountingStore(FileArtifactStore(tmp_path / "store"))
    store = CommitThenRaiseStore(inner)
    source, _ = await _source_boundary()
    journal = MemoryOperationJournal()
    budget, ledger = _budget()
    envelope = OperationEnvelope.graph_persist_state_v2(
        {"graph_id": GRAPH},
        auth_scope=SCOPE,
        run_id="commit-raise",
        invocation_id="persist-1",
        budget=OperationBudget(account="scope-budget"),
    )
    runner = GraphOperationRunner(
        source,
        journal=journal,
        authorized_scopes={SCOPE},
        budget=budget,
        artifact_store=store,
    )
    with pytest.raises(OperationArtifactError) as caught:
        await runner.execute(envelope)
    assert caught.value.cause == "artifact_store_error"
    assert len(store.puts) == 1
    assert len(inner.puts) == 1
    recorded = await journal.read(envelope.idempotency_key)
    assert [event["kind"] for event in recorded] == [
        "authorized",
        "budget_reserved",
        EVENT_STARTED,
        EVENT_ARTIFACT_STORE_FAILED,
    ]
    assert not any(event["kind"] == EVENT_RESULT for event in recorded)
    assert len(ledger.reserve_calls) == 1
    assert len(ledger.settle_calls) == 1
    assert ledger.settle_calls[0]["spent_milli"] == 3
    assert ledger.release_calls == []
    retry = GraphOperationRunner(
        source,
        journal=journal,
        authorized_scopes={SCOPE},
        budget=budget,
        artifact_store=store,
    )
    with pytest.raises(OperationReplayError, match="started but has no recorded result"):
        await retry.execute(envelope)
    assert len(store.puts) == 1
    assert len(ledger.reserve_calls) == 1
    assert len(ledger.settle_calls) == 1


async def test_cancel_during_store_put_and_get_fails_closed_and_pending(
    tmp_path: Path,
) -> None:
    inner = CountingStore(FileArtifactStore(tmp_path / "store"))
    store = CancelAfterPutStore(inner)
    source, _ = await _source_boundary()
    journal = MemoryOperationJournal()
    budget, ledger = _budget()
    persist_envelope = OperationEnvelope.graph_persist_state_v2(
        {"graph_id": GRAPH},
        auth_scope=SCOPE,
        run_id="cancel-put",
        invocation_id="persist-1",
        budget=OperationBudget(account="scope-budget"),
    )
    persist_runner = GraphOperationRunner(
        source,
        journal=journal,
        authorized_scopes={SCOPE},
        budget=budget,
        artifact_store=store,
    )
    with pytest.raises(asyncio.CancelledError):
        await persist_runner.execute(persist_envelope)
    assert len(store.puts) == 1 and len(inner.puts) == 1
    recorded = await journal.read(persist_envelope.idempotency_key)
    assert [event["kind"] for event in recorded] == [
        "authorized",
        "budget_reserved",
        EVENT_STARTED,
        "cancelled",
    ]
    assert not any(event["kind"] == EVENT_RESULT for event in recorded)
    assert len(budget.pending()) == 1
    assert len(ledger.reserve_calls) == 1
    assert ledger.settle_calls == [] and ledger.release_calls == []
    with pytest.raises(OperationReplayError, match="started but has no recorded result"):
        await GraphOperationRunner(
            source,
            journal=journal,
            authorized_scopes={SCOPE},
            budget=budget,
            artifact_store=store,
        ).execute(persist_envelope)
    assert len(store.puts) == 1
    assert len(ledger.reserve_calls) == 1
    assert len(budget.pending()) == 1

    # Cancel during get on restore: no mutation, pending hold, replay refuses.
    artifact = _artifact()
    raw, reference = _stored_reference(artifact)
    assert raw
    cancel_get_store = CancelOnGetStore()
    target_adapter = CountingAdapter()
    target = GraphBoundary(target_adapter)
    await target.open_graph(GRAPH)
    restore_journal = MemoryOperationJournal()
    restore_budget, restore_ledger = _budget()
    restore_envelope = OperationEnvelope.graph_restore_state_v2(
        {"graph_id": GRAPH, "reference": reference.to_json()},
        auth_scope=SCOPE,
        run_id="cancel-get",
        invocation_id="restore-1",
        budget=OperationBudget(account="scope-budget"),
    )
    restore_runner = GraphOperationRunner(
        target,
        journal=restore_journal,
        authorized_scopes={SCOPE},
        budget=restore_budget,
        artifact_store=cancel_get_store,
    )
    with pytest.raises(asyncio.CancelledError):
        await restore_runner.execute(restore_envelope)
    assert cancel_get_store.gets == 1
    assert target_adapter.mutates == 0
    restore_events = await restore_journal.read(restore_envelope.idempotency_key)
    assert [event["kind"] for event in restore_events] == [
        "authorized",
        "budget_reserved",
        EVENT_STARTED,
        "cancelled",
    ]
    assert len(restore_budget.pending()) == 1
    assert restore_ledger.reserve_calls and not restore_ledger.settle_calls
    with pytest.raises(OperationReplayError, match="started but has no recorded result"):
        await restore_runner.execute(restore_envelope)
    assert cancel_get_store.gets == 1
    assert target_adapter.mutates == 0
    assert len(restore_budget.pending()) == 1


async def test_restore_adapter_partial_mutation_failure_is_visible_and_not_retried(
    tmp_path: Path,
) -> None:
    store = FileArtifactStore(tmp_path / "store")
    source, _ = await _source_boundary()
    persisted = await GraphOperationRunner(
        source,
        journal=MemoryOperationJournal(),
        authorized_scopes={SCOPE},
        artifact_store=store,
    ).execute(_persist_envelope())
    reference = persisted.value.reference
    adapter = PartialFailAdapter()
    target = GraphBoundary(adapter)
    await target.open_graph(GRAPH)
    journal = MemoryOperationJournal()
    budget, ledger = _budget()
    envelope = OperationEnvelope.graph_restore_state_v2(
        {"graph_id": GRAPH, "reference": reference.to_json()},
        auth_scope=SCOPE,
        run_id="partial-fail",
        invocation_id="restore-1",
        budget=OperationBudget(account="scope-budget"),
    )
    runner = GraphOperationRunner(
        target,
        journal=journal,
        authorized_scopes={SCOPE},
        budget=budget,
        artifact_store=store,
    )
    with pytest.raises(RuntimeError, match="partial adapter failure"):
        await runner.execute(envelope)
    assert adapter.mutates == 1
    snapshot = await target.snapshot()
    # The adapter applied n1 before failing; existing adapter semantics remain
    # adapter-owned (no hidden SWE rollback contract).
    assert {node.node_id for node in snapshot.nodes} == {"n1"}
    events = await journal.read(envelope.idempotency_key)
    assert [event["kind"] for event in events] == [
        "authorized",
        "budget_reserved",
        EVENT_STARTED,
        "adapter_failed",
    ]
    assert not any(event["kind"] == EVENT_RESULT for event in events)
    assert len(ledger.reserve_calls) == 1
    assert len(ledger.settle_calls) == 1
    assert ledger.release_calls == []
    with pytest.raises(OperationReplayError, match="started but has no recorded result"):
        await runner.execute(envelope)
    assert adapter.mutates == 1
    assert len(ledger.reserve_calls) == 1


async def test_restore_journal_result_failure_after_mutation_keeps_pending_hold(
    tmp_path: Path,
) -> None:
    store_dir = tmp_path / "store"
    store = CountingStore(FileArtifactStore(store_dir))
    source, _ = await _source_boundary()
    persisted = await GraphOperationRunner(
        source,
        journal=MemoryOperationJournal(),
        authorized_scopes={SCOPE},
        artifact_store=store,
    ).execute(_persist_envelope())
    reference = persisted.value.reference
    store.gets.clear()
    target_adapter = CountingAdapter()
    target = GraphBoundary(target_adapter)
    await target.open_graph(GRAPH)
    journal = FailOnResultJournal()
    budget, ledger = _budget()
    envelope = OperationEnvelope.graph_restore_state_v2(
        {"graph_id": GRAPH, "reference": reference.to_json()},
        auth_scope=SCOPE,
        run_id="restore-journal-fail",
        invocation_id="restore-1",
        budget=OperationBudget(account="scope-budget"),
    )
    runner = GraphOperationRunner(
        target,
        journal=journal,
        authorized_scopes={SCOPE},
        budget=budget,
        artifact_store=store,
    )
    with pytest.raises(OperationJournalError):
        await runner.execute(envelope)
    assert target_adapter.mutates == 1
    assert store.gets == [reference.artifact_sha256]
    events = await journal.read(envelope.idempotency_key)
    assert [event["kind"] for event in events] == [
        "authorized",
        "budget_reserved",
        EVENT_STARTED,
        "adapter_completed",
    ]
    assert not any(event["kind"] == EVENT_RESULT for event in events)
    assert len(budget.pending()) == 1
    assert len(ledger.reserve_calls) == 1
    assert ledger.settle_calls == [] and ledger.release_calls == []
    with pytest.raises(OperationReplayError, match="started but has no recorded result"):
        await runner.execute(envelope)
    assert target_adapter.mutates == 1
    assert store.gets == [reference.artifact_sha256]
    assert len(ledger.reserve_calls) == 1
    assert len(budget.pending()) == 1


async def test_v2_replay_input_digest_and_idempotency_are_lossless_and_v1_unchanged(
    tmp_path: Path,
) -> None:
    from swe.runtime_thaw import thaw_json

    nfd_graph = "g-e\u0301"
    nfc_graph = "g-\u00e9"
    crlf_graph = "g\r\nx"
    lf_graph = "g\nx"
    nfd_run = "run-e\u0301"
    nfc_run = "run-\u00e9"
    nfd_inv = "inv-e\u0301"
    nfc_inv = "inv-\u00e9"

    first = OperationEnvelope.graph_persist_state_v2(
        {"graph_id": nfd_graph},
        auth_scope="scope",
        run_id=nfd_run,
        invocation_id=nfd_inv,
    )
    second = OperationEnvelope.graph_persist_state_v2(
        {"graph_id": nfc_graph},
        auth_scope="scope",
        run_id=nfc_run,
        invocation_id=nfc_inv,
    )
    assert first.input_digest != second.input_digest
    assert first.idempotency_key != second.idempotency_key
    assert (
        OperationEnvelope.graph_persist_state_v2(
            {"graph_id": crlf_graph},
            auth_scope="scope",
            run_id="run",
            invocation_id="inv",
        ).input_digest
        != OperationEnvelope.graph_persist_state_v2(
            {"graph_id": lf_graph},
            auth_scope="scope",
            run_id="run",
            invocation_id="inv",
        ).input_digest
    )
    assert (
        OperationEnvelope.graph_persist_state_v2(
            {"graph_id": "g"},
            auth_scope="s\r\n",
            run_id="r",
            invocation_id="i",
        ).idempotency_key
        != OperationEnvelope.graph_persist_state_v2(
            {"graph_id": "g"},
            auth_scope="s\n",
            run_id="r",
            invocation_id="i",
        ).idempotency_key
    )
    # v1 keeps its existing normalizing input_digest and key formulas.
    v1_nfd = OperationEnvelope.graph_persist_state(
        {"graph_id": nfd_graph},
        auth_scope="scope",
        run_id=nfd_run,
        invocation_id=nfd_inv,
    )
    v1_nfc = OperationEnvelope.graph_persist_state(
        {"graph_id": nfc_graph},
        auth_scope="scope",
        run_id=nfc_run,
        invocation_id=nfc_inv,
    )
    assert v1_nfd.input_digest == sha256_hex(thaw_json(v1_nfd.inputs))
    assert v1_nfd.input_digest == v1_nfc.input_digest
    assert v1_nfd.idempotency_key == sha256_hex(
        {
            "operation": v1_nfd.operation,
            "run_id": v1_nfd.run_id,
            "invocation_id": v1_nfd.invocation_id,
            "auth_scope": v1_nfd.auth_scope,
        }
    )
    assert v1_nfd.idempotency_key == v1_nfc.idempotency_key

    # Persist replay under the same run/invocation key must reject changed
    # NFD/NFC and CRLF/LF graph inputs instead of returning the first result.
    for index, (first_graph, second_graph) in enumerate(
        ((nfd_graph, nfc_graph), (crlf_graph, lf_graph))
    ):
        store = FileArtifactStore(tmp_path / f"store-{index}")
        source = GraphBoundary(InMemoryGraphAdapter())
        await source.open_graph(first_graph)
        await source.mutate(
            GraphMutation.upsert_node(NodeRecord("n1", ("Record",), {"label": "first"}))
        )
        journal = MemoryOperationJournal()
        runner = GraphOperationRunner(
            source,
            journal=journal,
            authorized_scopes={SCOPE},
            artifact_store=store,
        )
        first_env = _persist_envelope(
            graph_id=first_graph,
            run_id="replay-run",
            invocation_id="persist-1",
        )
        persisted = await runner.execute(first_env)
        assert persisted.replayed is False
        exact_replay = await runner.execute(first_env)
        assert exact_replay.replayed is True
        assert exact_replay.value.reference == persisted.value.reference

        other = GraphBoundary(InMemoryGraphAdapter())
        await other.open_graph(second_graph)
        second_runner = GraphOperationRunner(
            other,
            journal=journal,
            authorized_scopes={SCOPE},
            artifact_store=store,
        )
        changed = _persist_envelope(
            graph_id=second_graph,
            run_id="replay-run",
            invocation_id="persist-1",
        )
        assert changed.idempotency_key == first_env.idempotency_key
        with pytest.raises(OperationReplayError, match="different inputs"):
            await second_runner.execute(changed)
        assert (await other.snapshot()).nodes == ()

    # Restore replay: changed destination graph_id and changed source
    # reference.graph_id under the same run/invocation key must fail closed
    # for both NFD/NFC and CRLF/LF variants.
    for index, (first_graph, second_graph) in enumerate(
        ((nfd_graph, nfc_graph), (crlf_graph, lf_graph))
    ):
        store = FileArtifactStore(tmp_path / f"restore-store-{index}")
        source = GraphBoundary(InMemoryGraphAdapter())
        await source.open_graph(first_graph)
        await source.mutate(
            GraphMutation.upsert_node(
                NodeRecord("n1", ("Record",), {"label": "value"})
            )
        )
        persisted = await GraphOperationRunner(
            source,
            journal=MemoryOperationJournal(),
            authorized_scopes={SCOPE},
            artifact_store=store,
        ).execute(
            _persist_envelope(
                graph_id=first_graph,
                run_id="restore-persist",
                invocation_id="persist-1",
            )
        )
        reference = persisted.value.reference
        reference_second = replace(reference, graph_id=second_graph)
        target_adapter = CountingAdapter()
        target = GraphBoundary(target_adapter)
        await target.open_graph(first_graph)
        journal = MemoryOperationJournal()
        restore_runner = GraphOperationRunner(
            target,
            journal=journal,
            authorized_scopes={SCOPE},
            artifact_store=store,
        )
        restore_env = _restore_envelope(
            reference,
            graph_id=first_graph,
            run_id="restore-replay",
            invocation_id="restore-1",
        )
        restored = await restore_runner.execute(restore_env)
        assert restored.replayed is False
        assert target_adapter.mutates == 1
        exact_restore = await restore_runner.execute(restore_env)
        assert exact_restore.replayed is True
        assert exact_restore.value.reference == reference
        assert target_adapter.mutates == 1

        changed_dest = _restore_envelope(
            reference,
            graph_id=second_graph,
            run_id="restore-replay",
            invocation_id="restore-1",
        )
        changed_ref = _restore_envelope(
            reference_second,
            graph_id=first_graph,
            run_id="restore-replay",
            invocation_id="restore-1",
        )
        changed_backend = OperationEnvelope.graph_restore_state_v2(
            {
                "graph_id": first_graph,
                "reference": reference.to_json(),
                "backend": "B3",
            },
            auth_scope=SCOPE,
            run_id="restore-replay",
            invocation_id="restore-1",
        )
        for changed in (changed_dest, changed_ref, changed_backend):
            assert changed.idempotency_key == restore_env.idempotency_key
            assert changed.input_digest != restore_env.input_digest
            with pytest.raises(OperationReplayError, match="different inputs"):
                await restore_runner.execute(changed)
        assert target_adapter.mutates == 1

    # NFD/NFC run ids are distinct v2 journal and budget keys, not a replay collision.
    budget_ledger = RecordingLedger()
    budget = RuntimeBudget(budget_ledger, FixedPolicy(), account="scope-budget")
    source = GraphBoundary(InMemoryGraphAdapter())
    await source.open_graph("g")
    await source.mutate(
        GraphMutation.upsert_node(NodeRecord("n1", ("Record",), {"label": "value"}))
    )
    journal = MemoryOperationJournal()
    runner = GraphOperationRunner(
        source,
        journal=journal,
        authorized_scopes={SCOPE},
        budget=budget,
        artifact_store=FileArtifactStore(tmp_path / "budget-store"),
    )
    env_a = OperationEnvelope.graph_persist_state_v2(
        {"graph_id": "g"},
        auth_scope=SCOPE,
        run_id=nfd_run,
        invocation_id=nfd_inv,
        budget=OperationBudget(account="scope-budget"),
    )
    env_b = OperationEnvelope.graph_persist_state_v2(
        {"graph_id": "g"},
        auth_scope=SCOPE,
        run_id=nfc_run,
        invocation_id=nfc_inv,
        budget=OperationBudget(account="scope-budget"),
    )
    result_a = await runner.execute(env_a)
    result_b = await runner.execute(env_b)
    assert result_a.replayed is False and result_b.replayed is False
    assert env_a.idempotency_key != env_b.idempotency_key
    assert budget_ledger.reserve_calls[0]["key"] == f"{nfd_run}:{nfd_inv}:reserve"
    assert budget_ledger.reserve_calls[1]["key"] == f"{nfc_run}:{nfc_inv}:reserve"
    assert budget_ledger.reserve_calls[0]["key"] != budget_ledger.reserve_calls[1]["key"]
