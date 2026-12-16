"""Native Traverse BM25 indexing/search through public SWE graph operations.

Real Traverse 0.9.2 servers are started locally (loopback HTTP, in-memory,
no paid calls). Tests skip when the vendor binary is absent. Expected values
(record ids, source text, locators, hashes) are frozen literals independent of
the implementation; only the public SWE contract is exercised.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import uuid
from typing import Any

import pytest

from swe.budget import BudgetRequest, RuntimeBudget
from swe.graph_boundary import (
    FulltextIndexSpec,
    GraphBoundary,
    GraphMutation,
    GraphMutationConflictError,
    InMemoryGraphAdapter,
    NodePattern,
    NodeRecord,
)
from swe.graph_operation import (
    GraphOperationRunner,
    IndexSearchResult,
    MemoryOperationJournal,
    OperationBudget,
    OperationCapabilityError,
    OperationEnvelope,
    OperationIndexConflictError,
    OperationIndexIntegrityError,
    OperationIndexMismatchError,
    OperationIndexMutationError,
    OperationInputError,
    OperationLimitError,
    OperationReplayError,
    RunStoreOperationJournal,
)
from swe.run_store import MemoryRunStore
from swe.traverse_host import (
    SERVER_VERSION,
    ManagedPrivateTraverseBackend,
    TraverseAdapterError,
    TraverseGraphAdapter,
    TraverseServer,
    find_traverse_server,
)
from swe_artifact_store_stub import FileArtifactStore

SERVER_BINARY = find_traverse_server()
requires_traverse = pytest.mark.skipif(
    SERVER_BINARY is None,
    reason="traverse-server 0.9.2 vendor binary is not installed",
)

# Frozen literal fixture (independent of implementation): searchable unit text,
# raw source text, locators and hashes are fixed expectations.
SOURCE_URI = "https://example.test/sfs/1915-218/v1"
DOCUMENT_VERSION = "v1-2026-12-16"
RAW_TEXT_V1 = "Avtalsvillkor jämkas vid oskälighet enligt 36 § avtalslagen."
RAW_TEXT_V2 = "Avtalsvillkor jämkas vid oskälighet enligt 36 § avtalslagen. Ny version."
CONTENT_SHA_V1 = hashlib.sha256(RAW_TEXT_V1.encode("utf-8")).hexdigest()
CONTENT_SHA_V2 = hashlib.sha256(RAW_TEXT_V2.encode("utf-8")).hexdigest()
DOCUMENT_VERSION_V2 = "v2-2026-12-16"

UNIT_A_TEXT = "jämkas avtalsvillkor oskälighet"
UNIT_A_LOCATOR = "chars:0-37"
UNIT_A_RAW_TEXT = RAW_TEXT_V1[0:37]
UNIT_A_RAW_SHA = hashlib.sha256(UNIT_A_RAW_TEXT.encode("utf-8")).hexdigest()
UNIT_A_TEXT_SHA = hashlib.sha256(UNIT_A_TEXT.encode("utf-8")).hexdigest()
UNIT_B_TEXT = "avtalsvillkor ogiltighet"
UNIT_B_LOCATOR = "chars:37-60"
UNIT_B_RAW_TEXT = RAW_TEXT_V1[37:60]
UNIT_B_RAW_SHA = hashlib.sha256(UNIT_B_RAW_TEXT.encode("utf-8")).hexdigest()
UNIT_B_TEXT_SHA = hashlib.sha256(UNIT_B_TEXT.encode("utf-8")).hexdigest()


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
        del key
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


def _runner(
    boundary: GraphBoundary,
    *,
    journal: MemoryOperationJournal | None = None,
    budget: RuntimeBudget | None = None,
) -> GraphOperationRunner:
    return GraphOperationRunner(
        boundary,
        journal=journal if journal is not None else MemoryOperationJournal(),
        authorized_scopes={"scope"},
        budget=budget if budget is not None else _budget()[0],
    )


def _graph_id(tag: str) -> str:
    return f"bm25-{tag}-{uuid.uuid4().hex[:12]}"


@pytest.fixture(scope="module")
def traverse_server() -> TraverseServer:
    if SERVER_BINARY is None:
        pytest.skip("traverse-server 0.9.2 vendor binary is not installed")
    with TraverseServer(
        binary=SERVER_BINARY, memory_limit="256MB", readiness_timeout=20.0
    ) as running:
        assert SERVER_VERSION == "0.9.2"
        yield running


def _ensure_envelope(
    graph_id: str,
    scope: str,
    *,
    source_uri: str = SOURCE_URI,
    document_version: str = DOCUMENT_VERSION,
    content_sha256: str = CONTENT_SHA_V1,
    analyzer: str = "standard",
    invocation_id: str = "ensure-1",
    run_id: str = "index-run",
) -> OperationEnvelope:
    return OperationEnvelope.graph_index_ensure(
        {
            "graph_id": graph_id,
            "scope": scope,
            "source_uri": source_uri,
            "document_version": document_version,
            "content_sha256": content_sha256,
            "analyzer": analyzer,
        },
        auth_scope="scope",
        run_id=run_id,
        invocation_id=invocation_id,
        budget=OperationBudget(account="host"),
    )


def _doc(
    record_id: str,
    text: str,
    *,
    raw_locator: str,
    raw_text_sha256: str,
    text_sha256: str | None = None,
    source_uri: str = SOURCE_URI,
    document_version: str = DOCUMENT_VERSION,
    content_sha256: str = CONTENT_SHA_V1,
) -> dict[str, Any]:
    return {
        "record_id": record_id,
        "text": text,
        "source_uri": source_uri,
        "document_version": document_version,
        "content_sha256": content_sha256,
        "raw_locator": raw_locator,
        "raw_text_sha256": raw_text_sha256,
        "text_sha256": (
            text_sha256
            if text_sha256 is not None
            else hashlib.sha256(text.encode("utf-8")).hexdigest()
        ),
    }


def _doc_a() -> dict[str, Any]:
    return _doc(
        "unit-a",
        UNIT_A_TEXT,
        raw_locator=UNIT_A_LOCATOR,
        raw_text_sha256=UNIT_A_RAW_SHA,
    )


def _doc_b() -> dict[str, Any]:
    return _doc(
        "unit-b",
        UNIT_B_TEXT,
        raw_locator=UNIT_B_LOCATOR,
        raw_text_sha256=UNIT_B_RAW_SHA,
    )


def _write_envelope(
    graph_id: str,
    scope: str,
    definition_digest: str,
    generation: int,
    documents: list[dict[str, Any]],
    *,
    invocation_id: str = "write-1",
    run_id: str = "index-run",
) -> OperationEnvelope:
    return OperationEnvelope.graph_index_write(
        {
            "graph_id": graph_id,
            "scope": scope,
            "definition_digest": definition_digest,
            "generation": generation,
            "documents": documents,
        },
        auth_scope="scope",
        run_id=run_id,
        invocation_id=invocation_id,
        budget=OperationBudget(account="host"),
    )


def _search_envelope(
    graph_id: str,
    scope: str,
    definition_digest: str,
    generation: int,
    *,
    query: str,
    limit: int = 10,
    source_uri: str = SOURCE_URI,
    document_version: str = DOCUMENT_VERSION,
    content_sha256: str = CONTENT_SHA_V1,
    invocation_id: str = "search-1",
    run_id: str = "index-run",
) -> OperationEnvelope:
    return OperationEnvelope.graph_index_search(
        {
            "graph_id": graph_id,
            "scope": scope,
            "source_uri": source_uri,
            "document_version": document_version,
            "content_sha256": content_sha256,
            "definition_digest": definition_digest,
            "generation": generation,
            "query": query,
            "limit": limit,
        },
        auth_scope="scope",
        run_id=run_id,
        invocation_id=invocation_id,
        budget=OperationBudget(account="host"),
    )


def test_index_ensure_rejects_invalid_inputs_before_dispatch() -> None:
    graph_id = "graph-inputs"
    for bad in (
        {"graph_id": "", "scope": "s", "source_uri": SOURCE_URI, "document_version": DOCUMENT_VERSION, "content_sha256": CONTENT_SHA_V1},
        {"graph_id": graph_id, "scope": " ", "source_uri": SOURCE_URI, "document_version": DOCUMENT_VERSION, "content_sha256": CONTENT_SHA_V1},
        {"graph_id": graph_id, "scope": "s", "source_uri": SOURCE_URI, "document_version": DOCUMENT_VERSION, "content_sha256": "not-a-sha"},
        {"graph_id": graph_id, "scope": "s", "source_uri": SOURCE_URI, "document_version": DOCUMENT_VERSION, "content_sha256": CONTENT_SHA_V1, "analyzer": "swedish"},
    ):
        with pytest.raises(OperationInputError):
            OperationEnvelope.graph_index_ensure(
                bad,
                auth_scope="scope",
                run_id="r",
                invocation_id="i",
                budget=OperationBudget(account="host"),
            )


@pytest.mark.asyncio
async def test_index_ensure_requires_native_fulltext_capability() -> None:
    graph_id = "graph-no-capability"
    boundary = GraphBoundary(InMemoryGraphAdapter())
    await boundary.open_graph(graph_id)
    journal = MemoryOperationJournal()
    runner = _runner(boundary, journal=journal)
    envelope = _ensure_envelope(graph_id, "scope-1")
    with pytest.raises(OperationCapabilityError) as excinfo:
        await runner.execute(envelope)
    assert excinfo.value.capability == "fulltext_index"
    events = await journal.events(envelope.idempotency_key)
    assert [event["kind"] for event in events] == ["capability_mismatch"]
    assert not any(event["kind"] == "started" for event in events)


@requires_traverse
@pytest.mark.asyncio
async def test_index_ensure_creates_native_bm25_index_and_is_idempotent(
    traverse_server: TraverseServer,
) -> None:
    graph_id = _graph_id("ensure")
    boundary = GraphBoundary(TraverseGraphAdapter(traverse_server.client))
    await boundary.open_graph(graph_id)
    journal = MemoryOperationJournal()
    budget, ledger = _budget()
    runner = _runner(boundary, journal=journal, budget=budget)

    envelope = _ensure_envelope(graph_id, "sfs-1915-218-v1")
    first = await runner.execute(envelope)
    assert first.replayed is False
    value = first.value
    assert value.graph_id == graph_id
    assert value.scope == "sfs-1915-218-v1"
    assert value.source_uri == SOURCE_URI
    assert value.document_version == DOCUMENT_VERSION
    assert value.content_sha256 == CONTENT_SHA_V1
    assert value.analyzer == "standard"
    assert value.property == "searchable_text"
    assert value.definition_version == 1
    assert len(value.definition_digest) == 64
    assert value.generation == 1
    assert value.status == "created"
    assert len(value.index_name) > 0 and len(value.scope_label) > 0

    # The native Traverse engine really has a FULLTEXT index on the bound
    # label/property (not a Python/mocked BM25 substitute).
    native_indexes = [
        row
        for row in traverse_server.client.rows("SHOW INDEXES")
        if row.get("name") == value.index_name
    ]
    assert len(native_indexes) == 1
    assert native_indexes[0]["type"] == "FULLTEXT"
    assert native_indexes[0]["labelsOrTypes"] == value.scope_label
    assert native_indexes[0]["properties"] == value.property

    # Same envelope replays the recorded result without adapter dispatch or a
    # second reservation.
    replayed = await runner.execute(envelope)
    assert replayed.replayed is True
    assert replayed.value == value
    assert len(ledger.reserve_calls) == 1
    assert len(ledger.settle_calls) == 1

    # A new invocation re-ensures idempotently: same definition/generation and
    # no DDL failure.
    second = await runner.execute(
        _ensure_envelope(graph_id, "sfs-1915-218-v1", invocation_id="ensure-2")
    )
    assert second.replayed is False
    assert second.value.status == "existing"
    assert second.value.definition_digest == value.definition_digest
    assert second.value.index_name == value.index_name
    assert second.value.scope_label == value.scope_label
    assert second.value.generation == value.generation
    assert len(ledger.reserve_calls) == 2 and len(ledger.settle_calls) == 2

    # Descriptor is journaled only as bounded metadata, never raw document text.
    journal_text = json.dumps(
        await journal.events(envelope.idempotency_key), sort_keys=True
    )
    assert RAW_TEXT_V1 not in journal_text
    assert UNIT_A_TEXT not in journal_text


@requires_traverse
@pytest.mark.asyncio
async def test_index_write_and_search_return_bound_native_bm25_hits_without_text(
    traverse_server: TraverseServer,
) -> None:
    graph_id = _graph_id("write-search")
    scope = "sfs-1915-218-v1"
    boundary = GraphBoundary(TraverseGraphAdapter(traverse_server.client))
    await boundary.open_graph(graph_id)
    journal = MemoryOperationJournal()
    budget, ledger = _budget()
    runner = _runner(boundary, journal=journal, budget=budget)
    ensured = await runner.execute(_ensure_envelope(graph_id, scope))
    descriptor = ensured.value

    write_envelope = _write_envelope(
        graph_id,
        scope,
        descriptor.definition_digest,
        descriptor.generation,
        [_doc_a(), _doc_b()],
    )
    written = await runner.execute(write_envelope)
    assert written.replayed is False
    assert written.value.graph_id == graph_id
    assert written.value.scope == scope
    assert written.value.definition_digest == descriptor.definition_digest
    assert written.value.generation == descriptor.generation
    assert written.value.document_count == 2
    assert written.value.inserted_count == 2
    assert written.value.existing_count == 0
    assert written.value.applied == 2
    write_text = json.dumps(written.value.to_json(), sort_keys=True)
    assert UNIT_A_TEXT not in write_text and UNIT_B_TEXT not in write_text
    assert RAW_TEXT_V1 not in write_text

    # Same envelope replays; a new invocation is idempotent on exact documents.
    repeated = await runner.execute(write_envelope)
    assert repeated.replayed is True
    assert repeated.value == written.value
    again = await runner.execute(
        _write_envelope(
            graph_id,
            scope,
            descriptor.definition_digest,
            descriptor.generation,
            [_doc_a(), _doc_b()],
            invocation_id="write-2",
        )
    )
    assert again.replayed is False
    assert again.value.inserted_count == 0
    assert again.value.existing_count == 2
    assert again.value.applied == 0

    search = await runner.execute(
        _search_envelope(
            graph_id,
            scope,
            descriptor.definition_digest,
            descriptor.generation,
            query="jämkas",
        )
    )
    value = search.value
    assert value.graph_id == graph_id
    assert value.scope == scope
    assert value.source_uri == SOURCE_URI
    assert value.document_version == DOCUMENT_VERSION
    assert value.content_sha256 == CONTENT_SHA_V1
    assert value.definition_digest == descriptor.definition_digest
    assert value.generation == descriptor.generation
    assert value.limit == 10
    assert value.returned == 1
    assert value.bounded is True
    assert value.truncated is False
    assert value.empty_result_proves_absence is False
    assert len(value.hits) == 1
    hit = value.hits[0]
    assert hit.record_id == "unit-a"
    assert hit.score > 0 and hit.score == hit.score
    assert hit.source_uri == SOURCE_URI
    assert hit.document_version == DOCUMENT_VERSION
    assert hit.content_sha256 == CONTENT_SHA_V1
    assert hit.raw_locator == UNIT_A_LOCATOR
    assert hit.raw_text_sha256 == UNIT_A_RAW_SHA
    assert hit.text_sha256 == UNIT_A_TEXT_SHA
    hit_json = hit.to_json()
    assert set(hit_json) == {
        "record_id",
        "score",
        "source_uri",
        "document_version",
        "content_sha256",
        "raw_locator",
        "raw_text_sha256",
        "text_sha256",
    }
    result_text = json.dumps(value.to_json(), sort_keys=True)
    assert UNIT_A_TEXT not in result_text
    assert UNIT_B_TEXT not in result_text
    assert RAW_TEXT_V1 not in result_text
    search_journal = json.dumps(
        await journal.events(search.idempotency_key), sort_keys=True
    )
    assert UNIT_A_TEXT not in search_journal
    assert RAW_TEXT_V1 not in search_journal

    # Same search envelope replays the recorded result without a new budget call.
    before_calls = len(ledger.reserve_calls)
    replayed_search = await runner.execute(
        _search_envelope(
            graph_id,
            scope,
            descriptor.definition_digest,
            descriptor.generation,
            query="jämkas",
        )
    )
    assert replayed_search.replayed is True
    assert replayed_search.value == value
    assert len(ledger.reserve_calls) == before_calls

    # Empty hit list is explicit bounded metadata, never proof of absence.
    empty = await runner.execute(
        _search_envelope(
            graph_id,
            scope,
            descriptor.definition_digest,
            descriptor.generation,
            query="ordetfinnsinte",
            invocation_id="search-empty",
        )
    )
    empty_value = empty.value
    assert empty_value.hits == ()
    assert empty_value.returned == 0
    assert empty_value.bounded is True
    assert empty_value.truncated is False
    assert empty_value.empty_result_proves_absence is False


@requires_traverse
@pytest.mark.asyncio
async def test_scope_before_top_k_excludes_stronger_out_of_scope_distractors(
    traverse_server: TraverseServer,
) -> None:
    graph_a = _graph_id("scope-a")
    graph_b = _graph_id("scope-b")
    adapter = TraverseGraphAdapter(traverse_server.client)
    boundary_a = GraphBoundary(adapter)
    await boundary_a.open_graph(graph_a)
    runner_a = _runner(boundary_a)
    boundary_b = GraphBoundary(TraverseGraphAdapter(traverse_server.client))
    await boundary_b.open_graph(graph_b)
    runner_b = _runner(boundary_b)

    scope_in = "scope-in-v1"
    scope_other = "scope-other-v1"
    in_scope_doc = _doc(
        "in-scope-hit",
        "avtalsvillkor jämkas",
        raw_locator=UNIT_A_LOCATOR,
        raw_text_sha256=UNIT_A_RAW_SHA,
    )
    # Strong distractors: same query term many times, in another scope of the
    # same graph and in the same-named scope of another graph. A global top-k
    # followed by a scope post-filter would return an empty list for limit=1.
    strong_text = " ".join(["avtalsvillkor"] * 20)
    strong_docs_a_other = [
        _doc(
            f"other-scope-{i}",
            strong_text,
            raw_locator=UNIT_B_LOCATOR,
            raw_text_sha256=UNIT_B_RAW_SHA,
        )
        for i in range(5)
    ]
    strong_docs_b = [
        _doc(
            f"other-graph-{i}",
            strong_text,
            raw_locator=UNIT_B_LOCATOR,
            raw_text_sha256=UNIT_B_RAW_SHA,
        )
        for i in range(5)
    ]

    in_scope = (await runner_a.execute(_ensure_envelope(graph_a, scope_in))).value
    other_scope = (
        await runner_a.execute(
            _ensure_envelope(graph_a, scope_other, invocation_id="ensure-other")
        )
    ).value
    other_graph = (
        await runner_b.execute(_ensure_envelope(graph_b, scope_in, invocation_id="ensure-b"))
    ).value
    await runner_a.execute(
        _write_envelope(
            graph_a,
            scope_in,
            in_scope.definition_digest,
            in_scope.generation,
            [in_scope_doc],
            invocation_id="write-in",
        )
    )
    await runner_a.execute(
        _write_envelope(
            graph_a,
            scope_other,
            other_scope.definition_digest,
            other_scope.generation,
            strong_docs_a_other,
            invocation_id="write-other-scope",
        )
    )
    await runner_b.execute(
        _write_envelope(
            graph_b,
            scope_in,
            other_graph.definition_digest,
            other_graph.generation,
            strong_docs_b,
            invocation_id="write-other-graph",
        )
    )

    top1 = await runner_a.execute(
        _search_envelope(
            graph_a,
            scope_in,
            in_scope.definition_digest,
            in_scope.generation,
            query="avtalsvillkor",
            limit=1,
            invocation_id="search-in-top1",
        )
    )
    assert top1.value.returned == 1
    assert [hit.record_id for hit in top1.value.hits] == ["in-scope-hit"]
    assert top1.value.bounded is True
    assert top1.value.truncated is True
    assert top1.value.empty_result_proves_absence is False
    assert top1.value.hits[0].raw_locator == UNIT_A_LOCATOR
    assert top1.value.hits[0].raw_text_sha256 == UNIT_A_RAW_SHA

    other_scope_hits = await runner_a.execute(
        _search_envelope(
            graph_a,
            scope_other,
            other_scope.definition_digest,
            other_scope.generation,
            query="avtalsvillkor",
            limit=10,
            invocation_id="search-other-scope",
        )
    )
    assert [h.record_id for h in other_scope_hits.value.hits] == [
        f"other-scope-{i}" for i in range(5)
    ]
    other_graph_hits = await runner_b.execute(
        _search_envelope(
            graph_b,
            scope_in,
            other_graph.definition_digest,
            other_graph.generation,
            query="avtalsvillkor",
            limit=10,
            invocation_id="search-other-graph",
        )
    )
    assert [h.record_id for h in other_graph_hits.value.hits] == [
        f"other-graph-{i}" for i in range(5)
    ]


@requires_traverse
@pytest.mark.asyncio
async def test_conflicts_and_wrong_bindings_fail_closed_before_mutation(
    traverse_server: TraverseServer,
) -> None:
    graph_id = _graph_id("conflicts")
    scope = "sfs-1915-218-v1"
    boundary = GraphBoundary(TraverseGraphAdapter(traverse_server.client))
    await boundary.open_graph(graph_id)
    runner = _runner(boundary)
    descriptor = (
        await runner.execute(_ensure_envelope(graph_id, scope))
    ).value
    await runner.execute(
        _write_envelope(
            graph_id,
            scope,
            descriptor.definition_digest,
            descriptor.generation,
            [_doc_a()],
            invocation_id="write-a",
        )
    )
    snapshot_before = await boundary.snapshot()

    # Changed text for an existing record_id is rejected (append-only exact).
    changed = _doc(
        "unit-a",
        "ändrad text helt annan",
        raw_locator=UNIT_A_LOCATOR,
        raw_text_sha256=UNIT_A_RAW_SHA,
    )
    with pytest.raises(OperationIndexConflictError):
        await runner.execute(
            _write_envelope(
                graph_id,
                scope,
                descriptor.definition_digest,
                descriptor.generation,
                [changed],
                invocation_id="write-changed",
            )
        )
    assert await boundary.snapshot() == snapshot_before

    # A document from a different source version/hash is rejected.
    v2_doc = _doc(
        "unit-v2",
        "avtalsvillkor jämkas ny version",
        raw_locator=UNIT_A_LOCATOR,
        raw_text_sha256=UNIT_A_RAW_SHA,
        document_version=DOCUMENT_VERSION_V2,
        content_sha256=CONTENT_SHA_V2,
    )
    with pytest.raises(OperationIndexMismatchError):
        await runner.execute(
            _write_envelope(
                graph_id,
                scope,
                descriptor.definition_digest,
                descriptor.generation,
                [v2_doc],
                invocation_id="write-v2",
            )
        )
    assert await boundary.snapshot() == snapshot_before

    # Wrong definition digest or generation on write is rejected.
    for bad_write in (
        _write_envelope(graph_id, scope, "f" * 64, descriptor.generation, [_doc_b()], invocation_id="write-bad-digest"),
        _write_envelope(graph_id, scope, descriptor.definition_digest, 99, [_doc_b()], invocation_id="write-bad-gen"),
    ):
        with pytest.raises(OperationIndexMismatchError):
            await runner.execute(bad_write)
    assert await boundary.snapshot() == snapshot_before

    # Same scope with a different definition (analyzer/source version) conflicts.
    with pytest.raises(OperationIndexConflictError):
        await runner.execute(
            _ensure_envelope(graph_id, scope, analyzer="english", invocation_id="ensure-conflict-analyzer")
        )
    with pytest.raises(OperationIndexConflictError):
        await runner.execute(
            _ensure_envelope(
                graph_id,
                scope,
                document_version=DOCUMENT_VERSION_V2,
                content_sha256=CONTENT_SHA_V2,
                invocation_id="ensure-conflict-version",
            )
        )

    # Wrong scope / version / digest / generation on search is rejected.
    cases = [
        _search_envelope(graph_id, "no-such-scope", descriptor.definition_digest, descriptor.generation, query="jämkas", invocation_id="search-noscope"),
        _search_envelope(graph_id, scope, "f" * 64, descriptor.generation, query="jämkas", invocation_id="search-bad-digest"),
        _search_envelope(graph_id, scope, descriptor.definition_digest, 99, query="jämkas", invocation_id="search-bad-gen"),
        _search_envelope(graph_id, scope, descriptor.definition_digest, descriptor.generation, query="jämkas", document_version=DOCUMENT_VERSION_V2, content_sha256=CONTENT_SHA_V2, invocation_id="search-bad-version"),
    ]
    for envelope in cases:
        with pytest.raises(OperationIndexMismatchError):
            await runner.execute(envelope)

    # The valid bound search still finds the original document only.
    valid = await runner.execute(
        _search_envelope(
            graph_id,
            scope,
            descriptor.definition_digest,
            descriptor.generation,
            query="jämkas",
            invocation_id="search-valid",
        )
    )
    assert [hit.record_id for hit in valid.value.hits] == ["unit-a"]


@requires_traverse
@pytest.mark.asyncio
async def test_changed_missing_or_wrong_native_index_fails_closed(
    traverse_server: TraverseServer,
) -> None:
    graph_id = _graph_id("tamper")
    scope = "sfs-1915-218-v1"
    boundary = GraphBoundary(TraverseGraphAdapter(traverse_server.client))
    await boundary.open_graph(graph_id)
    runner = _runner(boundary)
    descriptor = (
        await runner.execute(_ensure_envelope(graph_id, scope))
    ).value
    await runner.execute(
        _write_envelope(
            graph_id,
            scope,
            descriptor.definition_digest,
            descriptor.generation,
            [_doc_a()],
            invocation_id="write-a",
        )
    )
    search = _search_envelope(
        graph_id,
        scope,
        descriptor.definition_digest,
        descriptor.generation,
        query="jämkas",
        invocation_id="search-ok",
    )
    assert [h.record_id for h in (await runner.execute(search)).value.hits] == ["unit-a"]

    # Locate the bound searchable document node through public SWE queries.
    page = await boundary.query_nodes(
        NodePattern(kinds={descriptor.scope_label}), limit=10
    )
    assert len(page.items) == 1
    stored = page.items[0]
    stored_props = dict(stored.properties)

    # Changed text while the bound hash stays stale is rejected (the changed
    # text still matches the query, so the hit must fail the binding check).
    tampered_text = dict(stored_props)
    tampered_text["searchable_text"] = "jämkas manipulerad text"
    await boundary.mutate(
        GraphMutation.upsert_node(
            NodeRecord(stored.node_id, stored.kinds, tampered_text)
        )
    )
    with pytest.raises(OperationIndexIntegrityError):
        await runner.execute(
            _search_envelope(
                graph_id,
                scope,
                descriptor.definition_digest,
                descriptor.generation,
                query="jämkas",
                invocation_id="search-tampered-text",
            )
        )

    # Changed hash is rejected.
    tampered_hash = dict(stored_props)
    tampered_hash["text_sha256"] = "0" * 64
    await boundary.mutate(
        GraphMutation.upsert_node(
            NodeRecord(stored.node_id, stored.kinds, tampered_hash)
        )
    )
    with pytest.raises(OperationIndexIntegrityError):
        await runner.execute(
            _search_envelope(
                graph_id,
                scope,
                descriptor.definition_digest,
                descriptor.generation,
                query="jämkas",
                invocation_id="search-tampered-hash",
            )
        )

    # Missing binding field is rejected.
    missing_field = dict(stored_props)
    del missing_field["raw_locator"]
    await boundary.mutate(
        GraphMutation.upsert_node(
            NodeRecord(stored.node_id, stored.kinds, missing_field)
        )
    )
    with pytest.raises(OperationIndexIntegrityError):
        await runner.execute(
            _search_envelope(
                graph_id,
                scope,
                descriptor.definition_digest,
                descriptor.generation,
                query="jämkas",
                invocation_id="search-missing-field",
            )
        )

    # Restore the exact bound document; search works again.
    await boundary.mutate(
        GraphMutation.upsert_node(NodeRecord(stored.node_id, stored.kinds, stored_props))
    )
    restored_search = await runner.execute(
        _search_envelope(
            graph_id,
            scope,
            descriptor.definition_digest,
            descriptor.generation,
            query="jämkas",
            invocation_id="search-restored-doc",
        )
    )
    assert [h.record_id for h in restored_search.value.hits] == ["unit-a"]

    # Dropping the native backend index makes search fail closed; ensure with a
    # new invocation rebuilds it and bumps the generation.
    traverse_server.client.query(f"DROP INDEX {descriptor.index_name}")
    with pytest.raises(OperationIndexMismatchError):
        await runner.execute(
            _search_envelope(
                graph_id,
                scope,
                descriptor.definition_digest,
                descriptor.generation,
                query="jämkas",
                invocation_id="search-missing-index",
            )
        )
    with pytest.raises(OperationIndexMismatchError):
        await runner.execute(
            _write_envelope(
                graph_id,
                scope,
                descriptor.definition_digest,
                descriptor.generation,
                [_doc_b()],
                invocation_id="write-missing-index",
            )
        )
    rebuilt = await runner.execute(
        _ensure_envelope(graph_id, scope, invocation_id="ensure-rebuild")
    )
    assert rebuilt.value.status == "rebuilt"
    assert rebuilt.value.generation == descriptor.generation + 1
    with pytest.raises(OperationIndexMismatchError):
        await runner.execute(
            _search_envelope(
                graph_id,
                scope,
                descriptor.definition_digest,
                descriptor.generation,
                query="jämkas",
                invocation_id="search-stale-generation",
            )
        )
    after_rebuild = await runner.execute(
        _search_envelope(
            graph_id,
            scope,
            descriptor.definition_digest,
            rebuilt.value.generation,
            query="jämkas",
            invocation_id="search-rebuilt",
        )
    )
    assert [h.record_id for h in after_rebuild.value.hits] == ["unit-a"]

    # A native index with the same name but a different definition is rejected.
    traverse_server.client.query(f"DROP INDEX {descriptor.index_name}")
    traverse_server.client.query(
        f"CREATE FULLTEXT INDEX {descriptor.index_name} FOR (n:WrongLabel) "
        f"ON EACH [n.{descriptor.property}] OPTIONS "
        "{ indexConfig: {`fulltext.analyzer`: 'standard'} }"
    )
    with pytest.raises(OperationIndexMismatchError):
        await runner.execute(
            _search_envelope(
                graph_id,
                scope,
                descriptor.definition_digest,
                rebuilt.value.generation,
                query="jämkas",
                invocation_id="search-wrong-index",
            )
        )
    with pytest.raises(OperationIndexMismatchError):
        await runner.execute(
            _ensure_envelope(graph_id, scope, invocation_id="ensure-wrong-index")
        )
    traverse_server.client.query(f"DROP INDEX {descriptor.index_name}")


@pytest.mark.asyncio
async def test_index_write_and_search_require_native_fulltext_capability() -> None:
    graph_id = "graph-no-capability-op"
    boundary = GraphBoundary(InMemoryGraphAdapter())
    await boundary.open_graph(graph_id)
    runner = _runner(boundary)
    digest = "a" * 64
    for envelope in (
        _write_envelope(graph_id, "s", digest, 1, [_doc_a()]),
        _search_envelope(graph_id, "s", digest, 1, query="jämkas"),
    ):
        with pytest.raises(OperationCapabilityError) as excinfo:
            await runner.execute(envelope)
        assert excinfo.value.capability == "fulltext_index"


@requires_traverse
@pytest.mark.asyncio
async def test_search_limit_truncation_and_deterministic_tie_break(
    traverse_server: TraverseServer,
) -> None:
    graph_id = _graph_id("order")
    scope = "tie-scope"
    boundary = GraphBoundary(TraverseGraphAdapter(traverse_server.client))
    await boundary.open_graph(graph_id)
    runner = _runner(boundary)
    descriptor = (
        await runner.execute(_ensure_envelope(graph_id, scope))
    ).value
    documents = [
        _doc("rank-1", "alpha", raw_locator=UNIT_A_LOCATOR, raw_text_sha256=UNIT_A_RAW_SHA),
        _doc("rank-2", "alpha beta", raw_locator=UNIT_A_LOCATOR, raw_text_sha256=UNIT_A_RAW_SHA),
        _doc("rank-3", "alpha beta gamma", raw_locator=UNIT_A_LOCATOR, raw_text_sha256=UNIT_A_RAW_SHA),
        _doc("tie-zz", "omega", raw_locator=UNIT_A_LOCATOR, raw_text_sha256=UNIT_A_RAW_SHA),
        _doc("tie-aa", "omega", raw_locator=UNIT_A_LOCATOR, raw_text_sha256=UNIT_A_RAW_SHA),
    ]
    await runner.execute(
        _write_envelope(
            graph_id,
            scope,
            descriptor.definition_digest,
            descriptor.generation,
            documents,
            invocation_id="write-5",
        )
    )
    limited = await runner.execute(
        _search_envelope(
            graph_id,
            scope,
            descriptor.definition_digest,
            descriptor.generation,
            query="alpha",
            limit=2,
            invocation_id="search-limited",
        )
    )
    assert limited.value.returned == 2
    assert limited.value.bounded is True
    assert limited.value.truncated is True
    assert limited.value.empty_result_proves_absence is False
    # Native BM25 ranks the shorter document higher (distinct scores).
    assert [hit.record_id for hit in limited.value.hits] == ["rank-1", "rank-2"]
    assert list(limited.value.hits) == sorted(
        limited.value.hits, key=lambda h: (-h.score, h.record_id)
    )
    wide = await runner.execute(
        _search_envelope(
            graph_id,
            scope,
            descriptor.definition_digest,
            descriptor.generation,
            query="alpha",
            limit=10,
            invocation_id="search-wide",
        )
    )
    assert wide.value.returned == 3
    assert wide.value.truncated is False
    assert [hit.record_id for hit in wide.value.hits] == [
        "rank-1",
        "rank-2",
        "rank-3",
    ]
    # Identical BM25 scores tie-break deterministically by record_id ascending.
    tied = await runner.execute(
        _search_envelope(
            graph_id,
            scope,
            descriptor.definition_digest,
            descriptor.generation,
            query="omega",
            limit=10,
            invocation_id="search-tied",
        )
    )
    assert [hit.record_id for hit in tied.value.hits] == ["tie-aa", "tie-zz"]
    assert tied.value.hits[0].score == tied.value.hits[1].score


@requires_traverse
@pytest.mark.asyncio
async def test_restore_and_replay_preserve_bindings_without_external_fetch(
    traverse_server: TraverseServer, tmp_path: Any
) -> None:
    graph_id = _graph_id("restore")
    scope = "sfs-1915-218-v1"
    store = FileArtifactStore(tmp_path / "state-store")
    boundary = GraphBoundary(TraverseGraphAdapter(traverse_server.client))
    await boundary.open_graph(graph_id)
    budget_a, _ledger_a = _budget()
    runner = GraphOperationRunner(
        boundary,
        journal=MemoryOperationJournal(),
        authorized_scopes={"scope"},
        budget=budget_a,
        artifact_store=store,
    )
    descriptor = (
        await runner.execute(_ensure_envelope(graph_id, scope))
    ).value
    await runner.execute(
        _write_envelope(
            graph_id,
            scope,
            descriptor.definition_digest,
            descriptor.generation,
            [_doc_a(), _doc_b()],
            invocation_id="write-a",
        )
    )
    original_search_envelope = _search_envelope(
        graph_id,
        scope,
        descriptor.definition_digest,
        descriptor.generation,
        query="jämkas",
        invocation_id="search-original",
    )
    original = await runner.execute(original_search_envelope)
    assert [h.record_id for h in original.value.hits] == ["unit-a"]
    original_hit = original.value.hits[0]

    persisted = await runner.execute(
        OperationEnvelope.graph_persist_state_v2(
            {"graph_id": graph_id},
            auth_scope="scope",
            run_id="index-run",
            invocation_id="persist-1",
            budget=OperationBudget(account="host"),
        )
    )
    reference = persisted.value.reference
    assert persisted.value.node_count >= 3  # descriptor + two documents

    # Replay of the recorded search returns the recorded result even after the
    # native index is dropped: no adapter dispatch and no new external fetch.
    traverse_server.client.query(f"DROP INDEX {descriptor.index_name}")
    replayed = await runner.execute(original_search_envelope)
    assert replayed.replayed is True
    assert replayed.value == original.value

    # Restore into a fresh Traverse server from the existing artifact store.
    with TraverseServer(
        binary=SERVER_BINARY, memory_limit="256MB", readiness_timeout=20.0
    ) as fresh_server:
        fresh_boundary = GraphBoundary(TraverseGraphAdapter(fresh_server.client))
        await fresh_boundary.open_graph(graph_id)
        budget_b, _ledger_b = _budget()
        fresh_runner = GraphOperationRunner(
            fresh_boundary,
            journal=MemoryOperationJournal(),
            authorized_scopes={"scope"},
            budget=budget_b,
            artifact_store=store,
        )
        restored = await fresh_runner.execute(
            OperationEnvelope.graph_restore_state_v2(
                {"graph_id": graph_id, "reference": reference.to_json()},
                auth_scope="scope",
                run_id="restore-run",
                invocation_id="restore-1",
                budget=OperationBudget(account="host"),
            )
        )
        assert restored.value.node_count == persisted.value.node_count

        # Bindings are restored, but the native index must be rebuilt explicitly.
        with pytest.raises(OperationIndexMismatchError):
            await fresh_runner.execute(
                _search_envelope(
                    graph_id,
                    scope,
                    descriptor.definition_digest,
                    descriptor.generation,
                    query="jämkas",
                    run_id="restore-run",
                    invocation_id="search-before-rebuild",
                )
            )
        rebuilt = await fresh_runner.execute(
            _ensure_envelope(
                graph_id,
                scope,
                run_id="restore-run",
                invocation_id="ensure-after-restore",
            )
        )
        assert rebuilt.value.status == "rebuilt"
        assert rebuilt.value.generation == descriptor.generation + 1
        assert rebuilt.value.definition_digest == descriptor.definition_digest
        with pytest.raises(OperationIndexMismatchError):
            await fresh_runner.execute(
                _search_envelope(
                    graph_id,
                    scope,
                    descriptor.definition_digest,
                    descriptor.generation,
                    query="jämkas",
                    run_id="restore-run",
                    invocation_id="search-old-generation",
                )
            )
        after_restore = await fresh_runner.execute(
            _search_envelope(
                graph_id,
                scope,
                descriptor.definition_digest,
                rebuilt.value.generation,
                query="jämkas",
                run_id="restore-run",
                invocation_id="search-after-restore",
            )
        )
        assert [h.record_id for h in after_restore.value.hits] == ["unit-a"]
        restored_hit = after_restore.value.hits[0]
        assert restored_hit.record_id == original_hit.record_id
        assert restored_hit.raw_locator == original_hit.raw_locator
        assert restored_hit.raw_text_sha256 == original_hit.raw_text_sha256
        assert restored_hit.text_sha256 == original_hit.text_sha256
        assert restored_hit.source_uri == original_hit.source_uri
        assert restored_hit.document_version == original_hit.document_version
        assert restored_hit.content_sha256 == original_hit.content_sha256
        assert restored_hit.score == original_hit.score


@requires_traverse
@pytest.mark.asyncio
async def test_managed_private_backend_and_runstore_journal_bounded_payload() -> None:
    backend = ManagedPrivateTraverseBackend.start(
        binary=SERVER_BINARY, memory_limit="256MB"
    )
    try:
        graph_id = _graph_id("private")
        scope = "sfs-1915-218-v1"
        boundary = GraphBoundary(backend.adapter())
        await boundary.open_graph(graph_id)
        store = MemoryRunStore()
        journal = RunStoreOperationJournal(store, "index-run")
        budget, ledger = _budget()
        runner = GraphOperationRunner(
            boundary,
            journal=journal,
            authorized_scopes={"scope"},
            budget=budget,
        )
        descriptor = (
            await runner.execute(_ensure_envelope(graph_id, scope))
        ).value
        await runner.execute(
            _write_envelope(
                graph_id,
                scope,
                descriptor.definition_digest,
                descriptor.generation,
                [_doc_a(), _doc_b()],
                invocation_id="write-a",
            )
        )
        search = await runner.execute(
            _search_envelope(
                graph_id,
                scope,
                descriptor.definition_digest,
                descriptor.generation,
                query="jämkas",
                invocation_id="search-a",
            )
        )
        assert [h.record_id for h in search.value.hits] == ["unit-a"]
        assert backend.write_active is False
        journal_events = await store.load_journal("index-run:graph_operation")
        assert journal_events
        serialized_journal = json.dumps(journal_events, sort_keys=True)
        assert UNIT_A_TEXT not in serialized_journal
        assert UNIT_B_TEXT not in serialized_journal
        assert RAW_TEXT_V1 not in serialized_journal
        assert len(ledger.reserve_calls) == 3
        assert len(ledger.settle_calls) == 3
        backend.close()
        with pytest.raises(Exception) as excinfo:
            await runner.execute(
                _search_envelope(
                    graph_id,
                    scope,
                    descriptor.definition_digest,
                    descriptor.generation,
                    query="jämkas",
                    invocation_id="search-after-revoke",
                )
            )
        assert "grant" in str(excinfo.value).lower() or "private" in str(excinfo.value).lower()
        # Ensure/write fail closed on a revoked managed grant before `started`.
        with pytest.raises(Exception) as ensure_excinfo:
            await runner.execute(
                _ensure_envelope(
                    graph_id,
                    scope,
                    invocation_id="ensure-after-revoke",
                )
            )
        assert "grant" in str(ensure_excinfo.value).lower()
        events_after = await store.load_journal("index-run:graph_operation")
        revoke_events = [
            event
            for event in events_after
            if event.get("invocation_id") == "ensure-after-revoke"
        ]
        assert [event["kind"] for event in revoke_events] == ["adapter_failed"]
        with pytest.raises(Exception) as write_excinfo:
            await runner.execute(
                _write_envelope(
                    graph_id,
                    scope,
                    descriptor.definition_digest,
                    descriptor.generation,
                    [_doc_b()],
                    invocation_id="write-after-revoke",
                )
            )
        assert "grant" in str(write_excinfo.value).lower()
        events_after = await store.load_journal("index-run:graph_operation")
        write_revoke_events = [
            event
            for event in events_after
            if event.get("invocation_id") == "write-after-revoke"
        ]
        assert [event["kind"] for event in write_revoke_events] == ["adapter_failed"]
    finally:
        backend.close()


@requires_traverse
@pytest.mark.asyncio
async def test_incremental_split_unit_batches_index_and_search_together(
    traverse_server: TraverseServer,
) -> None:
    graph_id = _graph_id("incremental")
    scope = "sfs-1915-218-v1"
    boundary = GraphBoundary(TraverseGraphAdapter(traverse_server.client))
    await boundary.open_graph(graph_id)
    runner = _runner(boundary)
    descriptor = (
        await runner.execute(_ensure_envelope(graph_id, scope))
    ).value
    # Three split units over the same preserved raw text.
    splits = [
        ("split-1", "Avtalsvillkor jämkas", "chars:0-24", 0, 24),
        ("split-2", "vid oskälighet", "chars:24-39", 24, 39),
        ("split-3", "enligt 36 §", "chars:39-51", 39, 51),
    ]
    docs = []
    for record_id, text, locator, start, end in splits:
        raw_piece = RAW_TEXT_V1[start:end]
        docs.append(
            _doc(
                record_id,
                text,
                raw_locator=locator,
                raw_text_sha256=hashlib.sha256(raw_piece.encode("utf-8")).hexdigest(),
            )
        )
    assert [d["raw_locator"] for d in docs] == [s[2] for s in splits]
    first = await runner.execute(
        _write_envelope(
            graph_id,
            scope,
            descriptor.definition_digest,
            descriptor.generation,
            docs[:2],
            invocation_id="write-batch-1",
        )
    )
    assert first.value.inserted_count == 2
    second = await runner.execute(
        _write_envelope(
            graph_id,
            scope,
            descriptor.definition_digest,
            descriptor.generation,
            docs[2:],
            invocation_id="write-batch-2",
        )
    )
    assert second.value.inserted_count == 1
    assert second.value.generation == descriptor.generation
    for query, expected in (
        ("jämkas", "split-1"),
        ("oskälighet", "split-2"),
        ("enligt", "split-3"),
    ):
        found = await runner.execute(
            _search_envelope(
                graph_id,
                scope,
                descriptor.definition_digest,
                descriptor.generation,
                query=query,
                invocation_id=f"search-{expected}",
            )
        )
        assert [h.record_id for h in found.value.hits] == [expected]


@requires_traverse
@pytest.mark.asyncio
async def test_missing_tampered_descriptor_and_orphan_index_rebuild(
    traverse_server: TraverseServer,
) -> None:
    graph_id = _graph_id("descriptor")
    scope = "sfs-1915-218-v1"
    boundary = GraphBoundary(TraverseGraphAdapter(traverse_server.client))
    await boundary.open_graph(graph_id)
    journal = MemoryOperationJournal()
    runner = _runner(boundary, journal=journal)
    descriptor = (
        await runner.execute(_ensure_envelope(graph_id, scope))
    ).value
    await runner.execute(
        _write_envelope(
            graph_id,
            scope,
            descriptor.definition_digest,
            descriptor.generation,
            [_doc_a()],
            invocation_id="write-a",
        )
    )
    page = await boundary.query_nodes(
        NodePattern(kinds={"SweGraphIndex"}), limit=10
    )
    assert len(page.items) == 1
    meta = page.items[0]

    # Tampered descriptor fields are rejected as an integrity failure.
    tampered = dict(meta.properties)
    tampered["analyzer"] = "english"
    await boundary.mutate(
        GraphMutation.upsert_node(NodeRecord(meta.node_id, meta.kinds, tampered))
    )
    with pytest.raises(OperationIndexIntegrityError):
        await runner.execute(
            _search_envelope(
                graph_id,
                scope,
                descriptor.definition_digest,
                descriptor.generation,
                query="jämkas",
                invocation_id="search-tampered-descriptor",
            )
        )
    with pytest.raises(OperationIndexIntegrityError):
        await runner.execute(
            _ensure_envelope(
                graph_id, scope, invocation_id="ensure-tampered-descriptor"
            )
        )
    # Delete the descriptor: lookup fails closed, ensure rebuilds the orphan
    # backend index (dropped/recreated) and writes a fresh descriptor.
    await boundary.mutate(GraphMutation.delete_node(meta.node_id))
    with pytest.raises(OperationIndexMismatchError):
        await runner.execute(
            _search_envelope(
                graph_id,
                scope,
                descriptor.definition_digest,
                descriptor.generation,
                query="jämkas",
                invocation_id="search-no-descriptor",
            )
        )
    rebuilt = await runner.execute(
        _ensure_envelope(graph_id, scope, invocation_id="ensure-orphan-rebuild")
    )
    assert rebuilt.value.status == "rebuilt"
    assert rebuilt.value.generation == 1
    assert rebuilt.value.definition_digest == descriptor.definition_digest
    found = await runner.execute(
        _search_envelope(
            graph_id,
            scope,
            rebuilt.value.definition_digest,
            rebuilt.value.generation,
            query="jämkas",
            invocation_id="search-after-orphan-rebuild",
        )
    )
    assert [h.record_id for h in found.value.hits] == ["unit-a"]

    # Reusing a recorded envelope key with changed inputs fails closed.
    original_search = _search_envelope(
        graph_id,
        scope,
        rebuilt.value.definition_digest,
        rebuilt.value.generation,
        query="jämkas",
        invocation_id="search-replay-key",
    )
    recorded = await runner.execute(original_search)
    assert recorded.replayed is False
    changed = _search_envelope(
        graph_id,
        scope,
        rebuilt.value.definition_digest,
        rebuilt.value.generation,
        query="ogiltighet",
        invocation_id="search-replay-key",
    )
    with pytest.raises(OperationReplayError):
        await runner.execute(changed)

    # A different analyzer is a different bound definition: the same scope
    # conflicts (one active definition per scope), while another scope binds
    # its own distinct digest/index.
    with pytest.raises(OperationIndexConflictError):
        await runner.execute(
            _ensure_envelope(
                graph_id,
                scope,
                analyzer="english",
                invocation_id="ensure-same-scope-english",
            )
        )
    english = (
        await runner.execute(
            _ensure_envelope(
                graph_id,
                "english-scope",
                analyzer="english",
                invocation_id="ensure-english",
            )
        )
    ).value
    assert english.definition_digest != rebuilt.value.definition_digest
    assert english.index_name != rebuilt.value.index_name
    assert english.status == "created"


def test_index_write_and_search_validate_inputs_before_dispatch() -> None:
    graph_id = "graph-inputs"
    digest = "a" * 64
    bad_doc_hash = _doc_a()
    bad_doc_hash["text_sha256"] = "b" * 64
    with pytest.raises(OperationInputError):
        OperationEnvelope.graph_index_write(
            {
                "graph_id": graph_id,
                "scope": "s",
                "definition_digest": digest,
                "generation": 1,
                "documents": [bad_doc_hash],
            },
            auth_scope="scope",
            run_id="r",
            invocation_id="i",
            budget=OperationBudget(account="host"),
        )
    for bad in (
        {"graph_id": graph_id, "scope": "s", "definition_digest": digest, "generation": 0, "documents": [_doc_a()]},
        {"graph_id": graph_id, "scope": "s", "definition_digest": digest, "generation": 1, "documents": []},
        {"graph_id": graph_id, "scope": "s", "definition_digest": digest, "generation": 1, "documents": [{**_doc_a(), "raw_locator": "bad"}]},
        {"graph_id": graph_id, "scope": "s", "definition_digest": digest, "generation": 1, "documents": [{**_doc_a(), "record_id": ""}]},
    ):
        with pytest.raises(OperationInputError):
            OperationEnvelope.graph_index_write(
                bad,
                auth_scope="scope",
                run_id="r",
                invocation_id="i",
                budget=OperationBudget(account="host"),
            )
    for bad_search in (
        {"graph_id": graph_id, "scope": "s", "source_uri": SOURCE_URI, "document_version": DOCUMENT_VERSION, "content_sha256": CONTENT_SHA_V1, "definition_digest": digest, "generation": 1, "query": "", "limit": 1},
        {"graph_id": graph_id, "scope": "s", "source_uri": SOURCE_URI, "document_version": DOCUMENT_VERSION, "content_sha256": CONTENT_SHA_V1, "definition_digest": digest, "generation": 1, "query": "q", "limit": 0},
        {"graph_id": graph_id, "scope": "s", "source_uri": SOURCE_URI, "document_version": DOCUMENT_VERSION, "content_sha256": CONTENT_SHA_V1, "definition_digest": digest, "generation": 1, "query": "q", "limit": 1001},
        {"graph_id": graph_id, "scope": "s", "source_uri": SOURCE_URI, "document_version": DOCUMENT_VERSION, "content_sha256": "bad", "definition_digest": digest, "generation": 1, "query": "q", "limit": 1},
    ):
        with pytest.raises(OperationInputError):
            OperationEnvelope.graph_index_search(
                bad_search,
                auth_scope="scope",
                run_id="r",
                invocation_id="i",
                budget=OperationBudget(account="host"),
            )


class _HookedAdapter:
    """Test wrapper around a public adapter that observes DDL/mutations."""

    def __init__(
        self,
        inner: Any,
        *,
        on_create: Any = None,
        on_mutate: Any = None,
        fail_meta_mutation: bool = False,
    ) -> None:
        self._inner = inner
        self.calls: list[tuple[str, str]] = []
        self._on_create = on_create
        self._on_mutate = on_mutate
        self.fail_meta_mutation = fail_meta_mutation

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)

    async def create_fulltext_index(self, spec: Any) -> Any:
        self.calls.append(("create", spec.index_name))
        if self._on_create is not None:
            await self._on_create(spec)
        return await self._inner.create_fulltext_index(spec)

    async def drop_fulltext_index(self, index_name: str) -> None:
        self.calls.append(("drop", index_name))
        return await self._inner.drop_fulltext_index(index_name)

    async def mutate(self, mutations: Any, *, provenance: Any = None) -> Any:
        for mutation in mutations:
            if mutation.op == "upsert_node" and mutation.node is not None:
                labels = ",".join(mutation.node.kinds)
                self.calls.append(("mutate", labels))
                if self.fail_meta_mutation and "SweGraphIndex" in mutation.node.kinds:
                    raise RuntimeError("injected descriptor mutation failure")
            else:
                self.calls.append((mutation.op, mutation.record_id or ""))
        if self._on_mutate is not None:
            await self._on_mutate(mutations)
        return await self._inner.mutate(mutations, provenance=provenance)


def _large_doc(record_id: str, length: int = 100_000) -> dict[str, Any]:
    text = ("gemensam " * (length // 9 + 1))[:length]
    return _doc(
        record_id,
        text,
        raw_locator=UNIT_A_LOCATOR,
        raw_text_sha256=UNIT_A_RAW_SHA,
    )


def test_bounds_reject_oversized_metadata_batch_search_and_surrogates() -> None:
    graph_id = "graph-bounds"
    digest = "a" * 64
    with pytest.raises(OperationInputError):
        OperationEnvelope.graph_index_ensure(
            {
                "graph_id": graph_id,
                "scope": "s" * 257,
                "source_uri": SOURCE_URI,
                "document_version": DOCUMENT_VERSION,
                "content_sha256": CONTENT_SHA_V1,
            },
            auth_scope="scope",
            run_id="r",
            invocation_id="i",
            budget=OperationBudget(account="host"),
        )
    with pytest.raises(OperationInputError):
        OperationEnvelope.graph_index_ensure(
            {
                "graph_id": graph_id,
                "scope": "s",
                "source_uri": "https://example.test/" + "a" * 2048,
                "document_version": DOCUMENT_VERSION,
                "content_sha256": CONTENT_SHA_V1,
            },
            auth_scope="scope",
            run_id="r",
            invocation_id="i",
            budget=OperationBudget(account="host"),
        )
    with pytest.raises(OperationInputError):
        OperationEnvelope.graph_index_ensure(
            {
                "graph_id": graph_id,
                "scope": "s",
                "source_uri": SOURCE_URI,
                "document_version": "v" * 257,
                "content_sha256": CONTENT_SHA_V1,
            },
            auth_scope="scope",
            run_id="r",
            invocation_id="i",
            budget=OperationBudget(account="host"),
        )
    bad_docs = [
        {**_doc_a(), "record_id": "r" * 257},
        {**_doc_a(), "source_uri": "https://example.test/" + "a" * 2048},
        {**_doc_a(), "document_version": "v" * 257},
        {**_doc_a(), "raw_locator": "chars:0-" + "9" * 130},
        _doc(
            "too-big-text",
            "a" * 100_001,
            raw_locator=UNIT_A_LOCATOR,
            raw_text_sha256=UNIT_A_RAW_SHA,
        ),
        {**_doc_a(), "record_id": "\ud800"},
        {**_doc_a(), "source_uri": "https://example.test/\ud800"},
    ]
    for bad_doc in bad_docs:
        with pytest.raises(OperationInputError):
            OperationEnvelope.graph_index_write(
                {
                    "graph_id": graph_id,
                    "scope": "s",
                    "definition_digest": digest,
                    "generation": 1,
                    "documents": [bad_doc],
                },
                auth_scope="scope",
                run_id="r",
                invocation_id="i",
                budget=OperationBudget(account="host"),
            )
    # Aggregate batch text cap: 11 x 100_000 = 1_100_000 > 1_000_000.
    aggregate = [
        _large_doc(f"agg-{i:02d}")
        for i in range(11)
    ]
    with pytest.raises(OperationInputError):
        OperationEnvelope.graph_index_write(
            {
                "graph_id": graph_id,
                "scope": "s",
                "definition_digest": digest,
                "generation": 1,
                "documents": aggregate,
            },
            auth_scope="scope",
            run_id="r",
            invocation_id="i",
            budget=OperationBudget(account="host"),
        )
    for bad_search in (
        {"graph_id": graph_id, "scope": "s", "source_uri": SOURCE_URI, "document_version": DOCUMENT_VERSION, "content_sha256": CONTENT_SHA_V1, "definition_digest": digest, "generation": 1, "query": "q", "limit": 101},
        {"graph_id": graph_id, "scope": "s", "source_uri": SOURCE_URI, "document_version": DOCUMENT_VERSION, "content_sha256": CONTENT_SHA_V1, "definition_digest": digest, "generation": 1, "query": "q" * 10_001, "limit": 1},
        {"graph_id": graph_id, "scope": "s", "source_uri": "https://example.test/" + "a" * 2048, "document_version": DOCUMENT_VERSION, "content_sha256": CONTENT_SHA_V1, "definition_digest": digest, "generation": 1, "query": "q", "limit": 1},
        {"graph_id": graph_id, "scope": "s", "source_uri": SOURCE_URI, "document_version": DOCUMENT_VERSION, "content_sha256": CONTENT_SHA_V1, "definition_digest": digest, "generation": 1, "query": "\ud800", "limit": 1},
    ):
        with pytest.raises(OperationInputError):
            OperationEnvelope.graph_index_search(
                bad_search,
                auth_scope="scope",
                run_id="r",
                invocation_id="i",
                budget=OperationBudget(account="host"),
            )
    with pytest.raises(OperationInputError):
        OperationEnvelope.graph_index_ensure(
            {
                "graph_id": graph_id,
                "scope": "\ud800",
                "source_uri": SOURCE_URI,
                "document_version": DOCUMENT_VERSION,
                "content_sha256": CONTENT_SHA_V1,
            },
            auth_scope="scope",
            run_id="r",
            invocation_id="i",
            budget=OperationBudget(account="host"),
        )
    # Result deserialization enforces the same metadata bounds.
    valid_hit = {
        "record_id": "ok",
        "score": 1.0,
        "source_uri": SOURCE_URI,
        "document_version": DOCUMENT_VERSION,
        "content_sha256": CONTENT_SHA_V1,
        "raw_locator": UNIT_A_LOCATOR,
        "raw_text_sha256": UNIT_A_RAW_SHA,
        "text_sha256": UNIT_A_TEXT_SHA,
    }
    result_json = {
        "graph_id": graph_id,
        "scope": "s",
        "source_uri": SOURCE_URI,
        "document_version": DOCUMENT_VERSION,
        "content_sha256": CONTENT_SHA_V1,
        "definition_digest": digest,
        "generation": 1,
        "query_sha256": digest,
        "limit": 1,
        "returned": 1,
        "bounded": True,
        "truncated": True,
        "empty_result_proves_absence": False,
        "hits": [valid_hit],
    }
    assert IndexSearchResult.from_json(result_json).returned == 1
    with pytest.raises(OperationInputError):
        IndexSearchResult.from_json(
            {**result_json, "hits": [{**valid_hit, "record_id": "r" * 257}]}
        )
    with pytest.raises(OperationInputError):
        IndexSearchResult.from_json(
            {**result_json, "hits": [{**valid_hit, "raw_locator": "chars:0-" + "9" * 130}]}
        )


@requires_traverse
@pytest.mark.asyncio
async def test_search_readback_bound_fails_closed(
    traverse_server: TraverseServer,
) -> None:
    graph_id = _graph_id("readback")
    scope = "readback-scope"
    boundary = GraphBoundary(TraverseGraphAdapter(traverse_server.client))
    await boundary.open_graph(graph_id)
    runner = _runner(boundary)
    descriptor = (await runner.execute(_ensure_envelope(graph_id, scope))).value
    docs = [_large_doc(f"big-{i}") for i in range(6)]
    for index, batch in enumerate((docs[:3], docs[3:])):
        await runner.execute(
            _write_envelope(
                graph_id,
                scope,
                descriptor.definition_digest,
                descriptor.generation,
                batch,
                invocation_id=f"write-big-{index}",
            )
        )
    with pytest.raises(OperationLimitError):
        await runner.execute(
            _search_envelope(
                graph_id,
                scope,
                descriptor.definition_digest,
                descriptor.generation,
                query="gemensam",
                limit=10,
                invocation_id="search-readback-over-bound",
            )
        )


@requires_traverse
@pytest.mark.asyncio
async def test_adapter_owner_write_guard_and_identifier_and_limit_validation() -> None:
    backend = ManagedPrivateTraverseBackend.start(
        binary=SERVER_BINARY, memory_limit="256MB"
    )
    try:
        adapter = backend.adapter()
        boundary = GraphBoundary(adapter)
        await boundary.open_graph(_graph_id("adapter-guard"))
        with pytest.raises(TraverseAdapterError):
            await adapter.drop_fulltext_index("bad name")
        with pytest.raises(TraverseAdapterError):
            await adapter.create_fulltext_index(
                type(
                    "_NotSpec",
                    (),
                    {
                        "index_name": "swe_ft_not_a_spec",
                        "label": "SweNotASpec",
                        "property": "searchable_text",
                        "analyzer": "standard",
                    },
                )()
            )
        ok_spec = FulltextIndexSpec(
            "swe_ft_guard_ok", "SweGuardOk", "searchable_text", "standard"
        )
        await adapter.create_fulltext_index(ok_spec)
        with pytest.raises(TraverseAdapterError):
            await adapter.search_fulltext_index(ok_spec.index_name, "x", limit=1001)

        held = asyncio.Event()
        release = asyncio.Event()

        async def holder() -> None:
            token = await adapter.acquire_private_write()
            held.set()
            try:
                await release.wait()
            finally:
                await adapter.release_private_write(token)

        task = asyncio.create_task(holder())
        await held.wait()
        try:
            conflict_spec = FulltextIndexSpec(
                "swe_ft_guard_conflict",
                "SweGuardConflict",
                "searchable_text",
                "standard",
            )
            with pytest.raises(GraphMutationConflictError):
                await adapter.create_fulltext_index(conflict_spec)
            with pytest.raises(GraphMutationConflictError):
                await adapter.drop_fulltext_index(ok_spec.index_name)
        finally:
            release.set()
            await task
    finally:
        backend.close()


@requires_traverse
@pytest.mark.asyncio
async def test_ensure_rebuild_writes_generation_before_ddl_and_recovers_interrupted(
    traverse_server: TraverseServer,
) -> None:
    graph_id = _graph_id("rebuild-order")
    scope = "sfs-1915-218-v1"
    hooked = _HookedAdapter(TraverseGraphAdapter(traverse_server.client))
    boundary = GraphBoundary(hooked)
    await boundary.open_graph(graph_id)
    runner = _runner(boundary)
    descriptor = (await runner.execute(_ensure_envelope(graph_id, scope))).value
    await runner.execute(
        _write_envelope(
            graph_id,
            scope,
            descriptor.definition_digest,
            descriptor.generation,
            [_doc_a()],
            invocation_id="write-a",
        )
    )
    traverse_server.client.query(f"DROP INDEX {descriptor.index_name}")
    hooked.calls.clear()
    rebuilt = await runner.execute(
        _ensure_envelope(graph_id, scope, invocation_id="ensure-rebuild-order")
    )
    assert rebuilt.value.status == "rebuilt"
    assert rebuilt.value.generation == descriptor.generation + 1
    kinds = [call[0] for call in hooked.calls]
    assert "mutate" in kinds and "create" in kinds
    assert kinds.index("mutate") < kinds.index("create")

    # Interrupted rebuild: descriptor bump fails before DDL (no native create),
    # then a fresh invocation rebuilds and bumps again; the old generation is
    # refused.
    traverse_server.client.query(f"DROP INDEX {descriptor.index_name}")
    hooked.calls.clear()
    hooked.fail_meta_mutation = True
    with pytest.raises(OperationIndexMutationError):
        await runner.execute(
            _ensure_envelope(
                graph_id, scope, invocation_id="ensure-rebuild-interrupted"
            )
        )
    assert [call[0] for call in hooked.calls] == ["mutate"]
    hooked.fail_meta_mutation = False
    recovered = await runner.execute(
        _ensure_envelope(graph_id, scope, invocation_id="ensure-rebuild-recovered")
    )
    assert recovered.value.status == "rebuilt"
    assert recovered.value.generation == rebuilt.value.generation + 1
    with pytest.raises(OperationIndexMismatchError):
        await runner.execute(
            _search_envelope(
                graph_id,
                scope,
                descriptor.definition_digest,
                rebuilt.value.generation,
                query="jämkas",
                invocation_id="search-old-generation-after-interrupt",
            )
        )
    found = await runner.execute(
        _search_envelope(
            graph_id,
            scope,
            descriptor.definition_digest,
            recovered.value.generation,
            query="jämkas",
            invocation_id="search-after-recovered",
        )
    )
    assert [hit.record_id for hit in found.value.hits] == ["unit-a"]


@requires_traverse
@pytest.mark.asyncio
async def test_forged_node_id_fails_closed(
    traverse_server: TraverseServer,
) -> None:
    graph_id = _graph_id("forged")
    scope = "sfs-1915-218-v1"
    boundary = GraphBoundary(TraverseGraphAdapter(traverse_server.client))
    await boundary.open_graph(graph_id)
    runner = _runner(boundary)
    descriptor = (await runner.execute(_ensure_envelope(graph_id, scope))).value
    await runner.execute(
        _write_envelope(
            graph_id,
            scope,
            descriptor.definition_digest,
            descriptor.generation,
            [_doc_a()],
            invocation_id="write-a",
        )
    )
    forged_text = "jämkas"
    forged_props = {
        "record_id": "forged",
        "searchable_text": forged_text,
        "text_sha256": hashlib.sha256(forged_text.encode("utf-8")).hexdigest(),
        "source_uri": SOURCE_URI,
        "document_version": DOCUMENT_VERSION,
        "content_sha256": CONTENT_SHA_V1,
        "raw_locator": UNIT_A_LOCATOR,
        "raw_text_sha256": UNIT_A_RAW_SHA,
        "index_definition_digest": descriptor.definition_digest,
    }
    await boundary.mutate(
        GraphMutation.upsert_node(
            NodeRecord(
                "forged-node-id",
                (descriptor.scope_label,),
                forged_props,
            )
        )
    )
    with pytest.raises(OperationIndexIntegrityError):
        await runner.execute(
            _search_envelope(
                graph_id,
                scope,
                descriptor.definition_digest,
                descriptor.generation,
                query="jämkas",
                invocation_id="search-forged",
            )
        )


@requires_traverse
@pytest.mark.asyncio
async def test_lossless_identity_v2_unicode_restore_and_v1_normalization(
    traverse_server: TraverseServer, tmp_path: Any
) -> None:
    graph_id = _graph_id("unicode")
    scope = "sfs-1915-218-v1"
    # Lossless identity: NFC/NFD and CRLF/LF are distinct inputs.
    nfc_scope = "scope-så"
    nfd_scope = "scope-sa\u0308"
    ensure_nfc = _ensure_envelope(graph_id, nfc_scope, invocation_id="i1")
    ensure_nfd = _ensure_envelope(graph_id, nfd_scope, invocation_id="i1")
    assert ensure_nfc.input_digest != ensure_nfd.input_digest
    crlf_text = "alpha\r\nbeta"
    lf_text = "alpha\nbeta"
    crlf_doc = _doc(
        "crlf-doc",
        crlf_text,
        raw_locator=UNIT_A_LOCATOR,
        raw_text_sha256=UNIT_A_RAW_SHA,
    )
    lf_doc = _doc(
        "crlf-doc",
        lf_text,
        raw_locator=UNIT_A_LOCATOR,
        raw_text_sha256=UNIT_A_RAW_SHA,
    )
    digest = "a" * 64
    write_crlf = _write_envelope(graph_id, "s", digest, 1, [crlf_doc], invocation_id="w1")
    write_lf = _write_envelope(graph_id, "s", digest, 1, [lf_doc], invocation_id="w1")
    assert write_crlf.input_digest != write_lf.input_digest

    nfd_text = "alpha\r\nja\u0308mkas"
    nfd_sha = hashlib.sha256(nfd_text.encode("utf-8")).hexdigest()
    nfd_doc = _doc(
        "nfd-doc",
        nfd_text,
        raw_locator=UNIT_A_LOCATOR,
        raw_text_sha256=UNIT_A_RAW_SHA,
    )
    boundary = GraphBoundary(TraverseGraphAdapter(traverse_server.client))
    await boundary.open_graph(graph_id)
    store = FileArtifactStore(tmp_path / "unicode-store")
    runner = GraphOperationRunner(
        boundary,
        journal=MemoryOperationJournal(),
        authorized_scopes={"scope"},
        budget=_budget()[0],
        artifact_store=store,
    )
    descriptor = (await runner.execute(_ensure_envelope(graph_id, scope))).value
    await runner.execute(
        _write_envelope(
            graph_id,
            scope,
            descriptor.definition_digest,
            descriptor.generation,
            [nfd_doc],
            invocation_id="write-nfd",
        )
    )
    persisted = await runner.execute(
        OperationEnvelope.graph_persist_state_v2(
            {"graph_id": graph_id},
            auth_scope="scope",
            run_id="index-run",
            invocation_id="persist-v2-unicode",
            budget=OperationBudget(account="host"),
        )
    )
    reference = persisted.value.reference

    # v2 restore into a fresh server preserves exact NFD/CRLF text and hash.
    with TraverseServer(
        binary=SERVER_BINARY, memory_limit="256MB", readiness_timeout=20.0
    ) as fresh:
        fresh_boundary = GraphBoundary(TraverseGraphAdapter(fresh.client))
        await fresh_boundary.open_graph(graph_id)
        fresh_runner = GraphOperationRunner(
            fresh_boundary,
            journal=MemoryOperationJournal(),
            authorized_scopes={"scope"},
            budget=_budget()[0],
            artifact_store=store,
        )
        await fresh_runner.execute(
            OperationEnvelope.graph_restore_state_v2(
                {"graph_id": graph_id, "reference": reference.to_json()},
                auth_scope="scope",
                run_id="restore-unicode",
                invocation_id="restore-1",
                budget=OperationBudget(account="host"),
            )
        )
        rebuilt = await fresh_runner.execute(
            _ensure_envelope(
                graph_id,
                scope,
                run_id="restore-unicode",
                invocation_id="ensure-1",
            )
        )
        found = await fresh_runner.execute(
            _search_envelope(
                graph_id,
                scope,
                rebuilt.value.definition_digest,
                rebuilt.value.generation,
                query="alpha",
                run_id="restore-unicode",
                invocation_id="search-unicode",
            )
        )
        assert [hit.record_id for hit in found.value.hits] == ["nfd-doc"]
        assert found.value.hits[0].text_sha256 == nfd_sha

    # v1 persist_state canonicalizes searchable_text (NFC/LF) while keeping
    # the original hash: v1 is not binding-preserving and exact restore uses v2.
    v1_persisted = await runner.execute(
        OperationEnvelope.graph_persist_state(
            {"graph_id": graph_id},
            auth_scope="scope",
            run_id="index-run",
            invocation_id="persist-v1-unicode",
            budget=OperationBudget(account="host"),
        )
    )
    doc_nodes = [
        node
        for node in v1_persisted.value.artifact["nodes"]
        if node.get("properties", {}).get("record_id") == "nfd-doc"
    ]
    assert len(doc_nodes) == 1
    v1_props = doc_nodes[0]["properties"]
    assert v1_props["searchable_text"] == "alpha\njämkas"
    assert v1_props["text_sha256"] == nfd_sha
    # v1 restore_state replays the canonicalized artifact (NFC/LF text with the
    # original NFD/CRLF hash), which fails closed on search as a binding
    # integrity error; exact binding-preserving restore is the lossless v2 path
    # proved above.
    await runner.execute(
        OperationEnvelope.graph_restore_state(
            {
                "graph_id": graph_id,
                "digest": v1_persisted.value.digest,
                "artifact": v1_persisted.value.artifact,
            },
            auth_scope="scope",
            run_id="index-run",
            invocation_id="restore-v1-unicode",
            budget=OperationBudget(account="host"),
        )
    )
    with pytest.raises(OperationIndexIntegrityError):
        await runner.execute(
            _search_envelope(
                graph_id,
                scope,
                descriptor.definition_digest,
                descriptor.generation,
                query="alpha",
                invocation_id="search-v1-restored",
            )
        )


@requires_traverse
@pytest.mark.asyncio
async def test_owner_guard_covers_operation_ddl_and_mutation() -> None:
    backend = ManagedPrivateTraverseBackend.start(
        binary=SERVER_BINARY, memory_limit="256MB"
    )
    try:
        results: list[BaseException] = []
        boundary_holder: list[GraphBoundary] = []
        runner_holder: list[GraphOperationRunner] = []
        in_hook = False

        async def concurrent_ensure(_spec_or_mutations: Any) -> None:
            nonlocal in_hook
            if in_hook:
                return
            in_hook = True
            try:
                boundary = boundary_holder[0]
                runner = runner_holder[0]

                async def attempt() -> None:
                    await runner.execute(
                        _ensure_envelope(
                            boundary.graph_id or "",
                            "concurrent-scope",
                            invocation_id=f"concurrent-{uuid.uuid4().hex[:8]}",
                        )
                    )

                task = asyncio.create_task(attempt())
                try:
                    await task
                except BaseException as exc:  # noqa: BLE001 - observed conflict
                    results.append(exc)
            finally:
                in_hook = False

        inner = backend.adapter()
        hooked = _HookedAdapter(
            inner, on_create=concurrent_ensure, on_mutate=concurrent_ensure
        )
        boundary = GraphBoundary(hooked)
        await boundary.open_graph(_graph_id("owner-op"))
        boundary_holder.append(boundary)
        runner_holder.append(_runner(boundary))
        descriptor = (
            await runner_holder[0].execute(
                _ensure_envelope(boundary.graph_id or "", "main-scope")
            )
        ).value
        assert results and all(
            isinstance(item, OperationIndexConflictError) for item in results
        )
        results.clear()
        await runner_holder[0].execute(
            _write_envelope(
                boundary.graph_id or "",
                "main-scope",
                descriptor.definition_digest,
                descriptor.generation,
                [_doc_a()],
                invocation_id="write-main",
            )
        )
        assert results and all(
            isinstance(item, OperationIndexConflictError) for item in results
        )
        assert backend.write_active is False
    finally:
        backend.close()
