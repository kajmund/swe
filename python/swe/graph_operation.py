"""Observable, journaled graph operations over the generic graph boundary.

This module owns the read-only operations ``graph.map_candidates.v1``,
``graph.similar_text.v1``, ``graph.similar_text.v2``,
``graph.similar_vectors.v1``, ``graph.read.v1`` and
``graph.read_edges.v1``, two families of state operations, and the
similarity/state execution envelope around a working graph.

Two state-operation families are supported side by side and must not be
confused:

* ``graph.persist_state.v1``, ``graph.restore_state.v1`` and
  ``graph.merge_collections.v1`` (host-supplied adapter path).  They read and
  write through whatever :class:`GraphAdapter` the host injected into the
  :class:`GraphBoundary`.  The in-memory adapter remains the test default; a
  host supplies a durable adapter (for example an OverGraph/Traverse-backed
  one) without this module importing either.  An absent or invalid adapter
  fails closed with a named cause before any effect starts.
* ``graph.state.persist.v1``, ``graph.state.restore.v1`` and
  ``graph.collections.merge.v1`` (the content-addressed state path over
  :mod:`swe.graph_state`, with its runner-owned ``state_store``).

``graph.import_state.v1`` and ``graph.import_state.v2`` share the same managed
private additive import/validation/readback execution and exact-reference
input. v1's ``ImportStateResult`` schema is frozen; v2 returns
``ImportStateV2Result`` with the deterministic lossless full-destination
projection version/digest computed from SWE's already verified readback (see
``swe.graph_state.graph_state_projection_digest``).

``graph.publish_records.v1`` is the generic atomic compare-and-insert
publication operation (see ``docs/specs/swe-graph-publish-records.md``).  It
validates generic label/key/property records, requires an adapter with the
``publish_records`` capability, and returns a bounded receipt with exact
content/readback digest and counts.  It never falls back to mutate/snapshot.

``graph.apply_records.v1`` is the generic append-only exact record operation
(see ``docs/specs/swe-graph-apply-records.md``). It accepts one batch of
:class:`NodeRecord`/:class:`EdgeRecord` inputs directly, requires
``snapshot``, ``mutate`` and ``private_run_backend``, holds the managed
owner-write guard across preflight, mutation and readback, rejects exact
conflicts with existing destination records before mutation, and returns a
bounded result with counts and the full-destination projection digest. It has
no artifact-store dependency and never publishes permanent knowledge.

``graph.index_ensure.v1``, ``graph.index_write.v1`` and
``graph.index_search.v1`` expose a backend-native BM25 fulltext index and
search (see ``docs/specs/swe-graph-bm25-index.md``). Each scoped index is
partitioned by a deterministic internal scope label derived from graph, scope,
source version/hash, analyzer and property, so native top-k is computed only
over in-scope documents (scope before top-k, never post-filtered). The
operations require a ``fulltext_index`` capability, use the existing
envelope/journal/budget/replay contract, bind searchable text to source/version
locator/hash identity, and return bounded metadata-only hits. SWE adds no
search engine, ranking heuristic, vector or hybrid mode.

Constructor names are kept unambiguous by owner decision F2.  The landed
family's names from ``5b959d12``/``46ec527`` -- ``OperationEnvelope.persist_state``,
``restore_state`` and ``merge_collections`` -- remain aliases of the landed
family and never build the capability family.  The capability family uses the
operation-qualified ``OperationEnvelope.graph_persist_state``,
``graph_restore_state`` and ``graph_merge_collections``.

Each operation validates inputs, checks authorization and capability, meters a
host budget, appends a durable mark before the adapter call, records the exact
result and ordered execution events, and replays a recorded result without
touching the adapter again.

``graph.similar_text.v1`` is deterministic token-set (Jaccard) similarity over
a stored node string property.  It is **not** vector search, embedding search,
Traverse index search, semantic search, or a wrapper around a retrieval API.
It reads nodes through the public ``GraphBoundary.query_nodes`` contract, scores
their token sets in this process, and sorts by ``(-score, node_id)`` so the same
graph and inputs always produce the same order.

``graph.similar_text.v2`` keeps that metric and v1's envelope behaviour and adds
two declared input behaviours: Unicode alphanumeric tokenization that keeps
``å``, ``ä`` and ``ö`` inside words, and an opt-in Swedish suffix ``stem``
(``"none"`` or ``"sv"``).  It is still deterministic token-set similarity over
stored properties, not vector, embedding, semantic, or Traverse index search.

``graph.similar_vectors.v1`` is deterministic cosine similarity between a
caller-supplied query vector and a stored node vector property.  The vector
arithmetic is pure standard-library math evaluated in this process.  This
module imports no ``torch``, ``transformers``, ``sentence-transformers``,
``numpy``, or model code; producing the embeddings is a skill-side concern and
never enters SWE.

``graph.read.v1`` is the generic authorized read: explicit start ids, an
optional bounded breadth-first expansion (``out``/``in``/``both``, depth
``0..5``, node and edge limits with an explicit ``truncated`` flag), and the
exact node/edge records it saw.  It uses only ``GraphBoundary.query_nodes``
(with ``NodePattern.ids``) for node lookup and ``GraphBoundary.query_edges`` for
expansion, so it runs on any adapter with ``query`` and ``pagination``.  It
carries the same authorization, budget, journal and replay envelope as every
other operation here and never mutates.

``graph.read_edges.v1`` is the generic authorized incident-edge page: one
anchor node, ``out`` or ``in`` (``both`` is refused in v1), an inclusion
``edge_kinds`` filter, and a bounded page of edges in ``edge_id`` order with
an opaque SWE cursor.  Completeness is the terminal ``complete`` flag; there
is no silent truncation.  The SWE cursor wraps the adapter cursor so
``GraphBoundary`` pagination stays opaque.  Pages must carry a non-empty
``snapshot_version`` that is stable across the walk.  The outer cursor is
unsigned query/order/snapshot binding, not a MAC.  The adapter must
explicitly advertise ``coherent_edge_snapshot`` (the in-memory adapter
opts in; ``GraphCapabilities.full()`` / ``read_only()`` do not; Traverse
0.9.2 never does).  Capability preflight runs before state-session
resolution.  The operation journal must be an ephemeral
``MemoryOperationJournal``; a durable ``RunStoreOperationJournal`` is
refused before any adapter call so edge properties never enter a host
store.  Budget settlement and the public ``OperationEventSink`` record a
receipt, not edge payloads.  Full edge properties exist only in the
ephemeral RAM journal and in the ``OperationResult.value`` returned to
the caller.

The graph backend is always the merged :class:`swe.graph_boundary.GraphBoundary`.
OverGraph and Traverse stay adapters supplied by the host; this module imports
neither.  There is no GUI here, no second ledger, and no new runtime: events use
the existing ``GraphBoundary`` and ``RuntimeBudget`` contracts, and the optional
``RunStoreOperationJournal`` reuses an existing ``RunStore`` journal under a
separate namespace so it never mixes with the runtime's journal v1 event list.

``OperationEnvelope.auth_scope`` is asserted by the trusted host layer that
builds the envelope.  This module enforces that the asserted scope is in the
runner's allowed set; it is not an authentication mechanism.  An optional event
sink is observability only: a sink failure is recorded on the runner and never
changes the operation's journal or budget state.
"""

from __future__ import annotations

import asyncio
import base64
import binascii
import hashlib
import json
import math
import re
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass, field, replace
from types import MappingProxyType
from typing import Any, Protocol

from swe.budget import (
    BudgetError,
    BudgetExceeded,
    BudgetOutcome,
    BudgetRequest,
    BudgetReservation,
    RuntimeBudget,
)
from swe.canonicalize import canonical_json_bytes, canonicalize, sha256_hex
from swe.graph_boundary import (
    MAX_FULLTEXT_READBACK_CHARS,
    MAX_LIMIT,
    EdgePattern,
    EdgeRecord,
    FulltextIndexInfo,
    FulltextIndexSpec,
    GraphBoundary,
    GraphBoundaryError,
    GraphCapabilities,
    GraphCursorError,
    GraphFulltextReadbackError,
    GraphMutation,
    GraphMutationConflictError,
    GraphPublishConflictError,
    GraphPublishPartialError,
    NodePattern,
    NodeRecord,
    PropertyFilter,
    PublishEdgeRecord,
    PublishNodeRecord,
    PublishRecordsReceipt,
    PublishRecordsRequest,
    UnsupportedCapabilityError,
    publish_records_digest,
)
from swe.state_session import (
    StateSessionError,
    ensure_no_pending_state_holds,
    scoped_identity,
)
from swe.graph_state import (
    BACKEND_A1,
    BACKEND_A2,
    GRAPH_STATE_PROJECTION_VERSION,
    ArtifactDraft,
    ArtifactStore,
    ContentAddressedStateStore,
    GraphStateRejected,
    PreparedRestore,
    StateOperationValue,
    mutations_for,
    parse_state_inputs,
    persist_snapshot,
    prepare_merge,
    graph_state_projection_digest,
    prepare_restore,
    project_snapshot,
    same_projection,
    value_from_draft,
)
from swe.runtime_errors import SweRuntimeError
from swe.runtime_thaw import thaw_json
from swe.runtime_validate import is_json_value

OPERATION_NAME = "graph.map_candidates"
OPERATION_VERSION = 1
OPERATION_ID = f"{OPERATION_NAME}.v{OPERATION_VERSION}"
SIMILAR_OPERATION_NAME = "graph.similar_text"
SIMILAR_OPERATION_VERSION = 1
SIMILAR_OPERATION_ID = f"{SIMILAR_OPERATION_NAME}.v{SIMILAR_OPERATION_VERSION}"
SIMILAR_V2_OPERATION_NAME = "graph.similar_text.v2"
SIMILAR_V2_OPERATION_VERSION = 2
SIMILAR_V2_OPERATION_ID = "graph.similar_text.v2"
SIMILAR_VECTORS_OPERATION_NAME = "graph.similar_vectors"
SIMILAR_VECTORS_OPERATION_VERSION = 1
SIMILAR_VECTORS_OPERATION_ID = (
    f"{SIMILAR_VECTORS_OPERATION_NAME}.v{SIMILAR_VECTORS_OPERATION_VERSION}"
)
PERSIST_OPERATION_NAME = "graph.state.persist"
RESTORE_OPERATION_NAME = "graph.state.restore"
MERGE_OPERATION_NAME = "graph.collections.merge"
PERSIST_OPERATION_ID = f"{PERSIST_OPERATION_NAME}.v1"
RESTORE_OPERATION_ID = f"{RESTORE_OPERATION_NAME}.v1"
MERGE_OPERATION_ID = f"{MERGE_OPERATION_NAME}.v1"
PERSIST_STATE_OPERATION_NAME = "graph.persist_state"
PERSIST_STATE_OPERATION_VERSION = 1
PERSIST_STATE_OPERATION_ID = "graph.persist_state.v1"
RESTORE_STATE_OPERATION_NAME = "graph.restore_state"
RESTORE_STATE_OPERATION_VERSION = 1
RESTORE_STATE_OPERATION_ID = "graph.restore_state.v1"
PERSIST_STATE_V2_OPERATION_NAME = "graph.persist_state.v2"
PERSIST_STATE_V2_OPERATION_VERSION = 2
PERSIST_STATE_V2_OPERATION_ID = "graph.persist_state.v2"
RESTORE_STATE_V2_OPERATION_NAME = "graph.restore_state.v2"
RESTORE_STATE_V2_OPERATION_VERSION = 2
RESTORE_STATE_V2_OPERATION_ID = "graph.restore_state.v2"
IMPORT_STATE_OPERATION_NAME = "graph.import_state"
IMPORT_STATE_OPERATION_VERSION = 1
IMPORT_STATE_OPERATION_ID = "graph.import_state.v1"
IMPORT_STATE_V2_OPERATION_NAME = "graph.import_state.v2"
IMPORT_STATE_V2_OPERATION_VERSION = 2
IMPORT_STATE_V2_OPERATION_ID = "graph.import_state.v2"
_IMPORT_OPERATION_NAMES = frozenset(
    {IMPORT_STATE_OPERATION_NAME, IMPORT_STATE_V2_OPERATION_NAME}
)
APPLY_RECORDS_OPERATION_NAME = "graph.apply_records"
APPLY_RECORDS_OPERATION_VERSION = 1
APPLY_RECORDS_OPERATION_ID = "graph.apply_records.v1"
PUBLISH_RECORDS_OPERATION_NAME = "graph.publish_records"
PUBLISH_RECORDS_OPERATION_VERSION = 1
PUBLISH_RECORDS_OPERATION_ID = "graph.publish_records.v1"
MERGE_COLLECTIONS_OPERATION_NAME = "graph.merge_collections"
MERGE_COLLECTIONS_OPERATION_VERSION = 1
MERGE_COLLECTIONS_OPERATION_ID = "graph.merge_collections.v1"
READ_OPERATION_NAME = "graph.read"
READ_OPERATION_VERSION = 1
READ_OPERATION_ID = f"{READ_OPERATION_NAME}.v{READ_OPERATION_VERSION}"
READ_EDGES_OPERATION_NAME = "graph.read_edges"
READ_EDGES_OPERATION_VERSION = 1
READ_EDGES_OPERATION_ID = (
    f"{READ_EDGES_OPERATION_NAME}.v{READ_EDGES_OPERATION_VERSION}"
)
#: Largest BFS depth ``graph.read.v1`` accepts; ``0`` reads the start nodes only.
MAX_READ_DEPTH = 5
#: Largest number of explicit start ids in one ``graph.read.v1`` invocation.
MAX_READ_STARTS = 100
#: Edge directions ``graph.read.v1`` can expand along.
READ_DIRECTIONS = ("out", "in", "both")
#: Incident-edge directions ``graph.read_edges.v1`` accepts.  ``both`` is v2.
READ_EDGES_DIRECTIONS = ("out", "in")
_READ_EDGES_CURSOR_VERSION = 1
_READ_EDGES_CURSOR_MAX_LENGTH = 12_288
#: Bounded history of wrapped adapter cursors used to reject short cycles
#: before a new outer cursor is issued.  Longer cycles fail closed through
#: strictly increasing ``edge_id``.
_READ_EDGES_CURSOR_SEEN = 8
INDEX_ENSURE_OPERATION_NAME = "graph.index_ensure"
INDEX_ENSURE_OPERATION_VERSION = 1
INDEX_ENSURE_OPERATION_ID = "graph.index_ensure.v1"
INDEX_WRITE_OPERATION_NAME = "graph.index_write"
INDEX_WRITE_OPERATION_VERSION = 1
INDEX_WRITE_OPERATION_ID = "graph.index_write.v1"
INDEX_SEARCH_OPERATION_NAME = "graph.index_search"
INDEX_SEARCH_OPERATION_VERSION = 1
INDEX_SEARCH_OPERATION_ID = "graph.index_search.v1"
#: Versioned native BM25 index definition parameters.
INDEX_DEFINITION_FORMAT = "swe.bm25_index"
INDEX_DEFINITION_VERSION = 1
INDEX_DOCUMENT_PROPERTY = "searchable_text"
INDEX_DESCRIPTOR_KIND = "SweGraphIndex"
#: Analyzer vocabulary of the pinned native Traverse 0.9.2 binding.
INDEX_ANALYZERS = ("standard", "simple", "english", "keyword", "whitespace")
#: Bounded search/document inputs and metadata.
MAX_INDEX_DOCUMENTS = 1000
MAX_INDEX_TEXT_CHARS = 100_000
MAX_INDEX_BATCH_TEXT_CHARS = 1_000_000
MAX_INDEX_QUERY_CHARS = 10_000
MAX_INDEX_SEARCH_LIMIT = 100
MAX_INDEX_GRAPH_ID_CHARS = 1_024
MAX_INDEX_SCOPE_CHARS = 256
MAX_INDEX_RECORD_ID_CHARS = 256
MAX_INDEX_SOURCE_URI_CHARS = 2_048
MAX_INDEX_DOCUMENT_VERSION_CHARS = 256
MAX_INDEX_RAW_LOCATOR_CHARS = 128
_INDEX_DOCUMENT_FIELDS = frozenset(
    {
        "record_id",
        "text",
        "source_uri",
        "document_version",
        "content_sha256",
        "raw_locator",
        "raw_text_sha256",
        "text_sha256",
    }
)
_INDEX_STORED_DOCUMENT_FIELDS = frozenset(
    (_INDEX_DOCUMENT_FIELDS - {"text"})
    | {INDEX_DOCUMENT_PROPERTY, "index_definition_digest"}
)
_INDEX_STORED_FIELD_BOUNDS = {
    "record_id": MAX_INDEX_RECORD_ID_CHARS,
    INDEX_DOCUMENT_PROPERTY: MAX_INDEX_TEXT_CHARS,
    "source_uri": MAX_INDEX_SOURCE_URI_CHARS,
    "document_version": MAX_INDEX_DOCUMENT_VERSION_CHARS,
    "raw_locator": MAX_INDEX_RAW_LOCATOR_CHARS,
    "content_sha256": 64,
    "raw_text_sha256": 64,
    "text_sha256": 64,
    "index_definition_digest": 64,
}
_INDEX_DESCRIPTOR_FIELDS = frozenset(
    {
        "format",
        "definition_version",
        "graph_id",
        "scope",
        "source_uri",
        "document_version",
        "content_sha256",
        "analyzer",
        "property",
        "definition_digest",
        "index_name",
        "scope_label",
        "generation",
    }
)
_INDEX_ENSURE_INPUT_FIELDS = frozenset(
    {
        "graph_id",
        "scope",
        "source_uri",
        "document_version",
        "content_sha256",
        "analyzer",
    }
)
_INDEX_ENSURE_REQUIRED_FIELDS = frozenset(
    {"graph_id", "scope", "source_uri", "document_version", "content_sha256"}
)
_CHARS_LOCATOR_RE = re.compile(r"^chars:(\d+)-(\d+)$")
_IMPLEMENTED_VERSIONS = {
    OPERATION_NAME: OPERATION_VERSION,
    SIMILAR_OPERATION_NAME: SIMILAR_OPERATION_VERSION,
    SIMILAR_V2_OPERATION_NAME: SIMILAR_V2_OPERATION_VERSION,
    SIMILAR_VECTORS_OPERATION_NAME: SIMILAR_VECTORS_OPERATION_VERSION,
    PERSIST_OPERATION_NAME: 1,
    RESTORE_OPERATION_NAME: 1,
    MERGE_OPERATION_NAME: 1,
    PERSIST_STATE_OPERATION_NAME: PERSIST_STATE_OPERATION_VERSION,
    RESTORE_STATE_OPERATION_NAME: RESTORE_STATE_OPERATION_VERSION,
    PERSIST_STATE_V2_OPERATION_NAME: PERSIST_STATE_V2_OPERATION_VERSION,
    RESTORE_STATE_V2_OPERATION_NAME: RESTORE_STATE_V2_OPERATION_VERSION,
    IMPORT_STATE_OPERATION_NAME: IMPORT_STATE_OPERATION_VERSION,
    IMPORT_STATE_V2_OPERATION_NAME: IMPORT_STATE_V2_OPERATION_VERSION,
    APPLY_RECORDS_OPERATION_NAME: APPLY_RECORDS_OPERATION_VERSION,
    PUBLISH_RECORDS_OPERATION_NAME: PUBLISH_RECORDS_OPERATION_VERSION,
    MERGE_COLLECTIONS_OPERATION_NAME: MERGE_COLLECTIONS_OPERATION_VERSION,
    READ_OPERATION_NAME: READ_OPERATION_VERSION,
    READ_EDGES_OPERATION_NAME: READ_EDGES_OPERATION_VERSION,
    INDEX_ENSURE_OPERATION_NAME: INDEX_ENSURE_OPERATION_VERSION,
    INDEX_WRITE_OPERATION_NAME: INDEX_WRITE_OPERATION_VERSION,
    INDEX_SEARCH_OPERATION_NAME: INDEX_SEARCH_OPERATION_VERSION,
}
#: Public operation id per registered operation name.  ``graph.similar_text.v2``
#: already carries its version in the name, so the generic ``<name>.v<version>``
#: formula would double the suffix.
_OPERATION_IDS = {
    OPERATION_NAME: OPERATION_ID,
    SIMILAR_OPERATION_NAME: SIMILAR_OPERATION_ID,
    SIMILAR_V2_OPERATION_NAME: SIMILAR_V2_OPERATION_ID,
    SIMILAR_VECTORS_OPERATION_NAME: SIMILAR_VECTORS_OPERATION_ID,
    PERSIST_OPERATION_NAME: PERSIST_OPERATION_ID,
    RESTORE_OPERATION_NAME: RESTORE_OPERATION_ID,
    MERGE_OPERATION_NAME: MERGE_OPERATION_ID,
    PERSIST_STATE_OPERATION_NAME: PERSIST_STATE_OPERATION_ID,
    RESTORE_STATE_OPERATION_NAME: RESTORE_STATE_OPERATION_ID,
    PERSIST_STATE_V2_OPERATION_NAME: PERSIST_STATE_V2_OPERATION_ID,
    RESTORE_STATE_V2_OPERATION_NAME: RESTORE_STATE_V2_OPERATION_ID,
    IMPORT_STATE_OPERATION_NAME: IMPORT_STATE_OPERATION_ID,
    IMPORT_STATE_V2_OPERATION_NAME: IMPORT_STATE_V2_OPERATION_ID,
    APPLY_RECORDS_OPERATION_NAME: APPLY_RECORDS_OPERATION_ID,
    PUBLISH_RECORDS_OPERATION_NAME: PUBLISH_RECORDS_OPERATION_ID,
    MERGE_COLLECTIONS_OPERATION_NAME: MERGE_COLLECTIONS_OPERATION_ID,
    READ_OPERATION_NAME: READ_OPERATION_ID,
    READ_EDGES_OPERATION_NAME: READ_EDGES_OPERATION_ID,
    INDEX_ENSURE_OPERATION_NAME: INDEX_ENSURE_OPERATION_ID,
    INDEX_WRITE_OPERATION_NAME: INDEX_WRITE_OPERATION_ID,
    INDEX_SEARCH_OPERATION_NAME: INDEX_SEARCH_OPERATION_ID,
}
_STATE_OPERATIONS = frozenset(
    {PERSIST_OPERATION_NAME, RESTORE_OPERATION_NAME, MERGE_OPERATION_NAME}
)

_CAPABILITY_STATE_OPERATION_NAMES = frozenset(
    {
        PERSIST_STATE_OPERATION_NAME,
        RESTORE_STATE_OPERATION_NAME,
        PERSIST_STATE_V2_OPERATION_NAME,
        RESTORE_STATE_V2_OPERATION_NAME,
        IMPORT_STATE_OPERATION_NAME,
        IMPORT_STATE_V2_OPERATION_NAME,
        APPLY_RECORDS_OPERATION_NAME,
        PUBLISH_RECORDS_OPERATION_NAME,
        MERGE_COLLECTIONS_OPERATION_NAME,
        INDEX_ENSURE_OPERATION_NAME,
        INDEX_WRITE_OPERATION_NAME,
        INDEX_SEARCH_OPERATION_NAME,
    }
)
_CAPABILITY_STATE_OPERATION_IDS = frozenset(
    {
        PERSIST_STATE_OPERATION_ID,
        RESTORE_STATE_OPERATION_ID,
        PERSIST_STATE_V2_OPERATION_ID,
        RESTORE_STATE_V2_OPERATION_ID,
        IMPORT_STATE_OPERATION_ID,
        IMPORT_STATE_V2_OPERATION_ID,
        APPLY_RECORDS_OPERATION_ID,
        PUBLISH_RECORDS_OPERATION_ID,
        MERGE_COLLECTIONS_OPERATION_ID,
    }
)
_STATE_REFERENCE_OPERATION_IDS = frozenset(
    {
        PERSIST_STATE_V2_OPERATION_ID,
        RESTORE_STATE_V2_OPERATION_ID,
        IMPORT_STATE_OPERATION_ID,
        IMPORT_STATE_V2_OPERATION_ID,
    }
)
#: v2 operation families whose input digest and idempotency identity must be
#: lossless: NFC/NFD and CRLF/LF variants are distinct inputs/identities.
_V2_LOSSLESS_IDENTITY_OPERATIONS = frozenset(
    {
        PERSIST_STATE_V2_OPERATION_NAME,
        RESTORE_STATE_V2_OPERATION_NAME,
        IMPORT_STATE_OPERATION_NAME,
        IMPORT_STATE_V2_OPERATION_NAME,
        APPLY_RECORDS_OPERATION_NAME,
        PUBLISH_RECORDS_OPERATION_NAME,
        INDEX_ENSURE_OPERATION_NAME,
        INDEX_WRITE_OPERATION_NAME,
        INDEX_SEARCH_OPERATION_NAME,
    }
)

#: Every operation id this module implements, in stable order.  The first is
#: the original read-only operation and keeps its exact behavior.
SUPPORTED_OPERATION_IDS = (
    OPERATION_ID,
    SIMILAR_OPERATION_ID,
    SIMILAR_V2_OPERATION_ID,
    SIMILAR_VECTORS_OPERATION_ID,
    PERSIST_OPERATION_ID,
    RESTORE_OPERATION_ID,
    MERGE_OPERATION_ID,
    PERSIST_STATE_OPERATION_ID,
    RESTORE_STATE_OPERATION_ID,
    PERSIST_STATE_V2_OPERATION_ID,
    RESTORE_STATE_V2_OPERATION_ID,
    IMPORT_STATE_OPERATION_ID,
    IMPORT_STATE_V2_OPERATION_ID,
    APPLY_RECORDS_OPERATION_ID,
    PUBLISH_RECORDS_OPERATION_ID,
    MERGE_COLLECTIONS_OPERATION_ID,
    READ_OPERATION_ID,
    READ_EDGES_OPERATION_ID,
    INDEX_ENSURE_OPERATION_ID,
    INDEX_WRITE_OPERATION_ID,
    INDEX_SEARCH_OPERATION_ID,
)

#: Versioned state-envelope format carried by persist/restore/merge artifacts.
STATE_FORMAT = "swe.graph.state"
STATE_VERSION = 1

_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_STATE_FIELDS = frozenset(
    {"format", "version", "graph_id", "digest", "nodes", "edges"}
)
_STATE_NODE_FIELDS = frozenset({"id", "kinds", "properties"})
_STATE_EDGE_FIELDS = frozenset({"id", "source", "target", "kind", "properties"})
_PERSIST_INPUT_FIELDS = frozenset({"graph_id"})
_RESTORE_INPUT_FIELDS = frozenset({"graph_id", "digest", "artifact", "backend"})
_RESTORE_V2_INPUT_FIELDS = frozenset({"graph_id", "reference", "backend"})
_IMPORT_INPUT_FIELDS = frozenset({"graph_id", "sources"})
_APPLY_INPUT_FIELDS = frozenset({"graph_id", "nodes", "edges"})
_REFERENCE_FIELDS = frozenset(
    {"format", "version", "graph_id", "digest", "artifact_sha256", "size_bytes"}
)
_MERGE_INPUT_FIELDS = frozenset(
    {"graph_id", "question_id", "need_id", "policy", "bases"}
)
_BASIS_FIELDS = frozenset({"digest", "artifact"})
_POLICY_FIELDS = frozenset({"declarative", "current_version_precedence"})

#: Journal field that stores the operation idempotency key in a ``RunStore``.
JOURNAL_KEY_FIELD = "idempotency_key"

#: Suffix for the operation's own RunStore journal namespace.  Operation events
#: must never enter the runtime's journal v1 list, whose vocabulary is closed.
GRAPH_OPERATION_JOURNAL_NAMESPACE = "graph_operation"

#: Execution event kinds.  ``result`` is the replay commit point; ``completed``
#: follows settlement so a GUI can show the operation as fully closed.
EVENT_AUTHORIZED = "authorized"
EVENT_AUTHORIZATION_DENIED = "authorization_denied"
EVENT_GRAPH_MISMATCH = "graph_mismatch"
EVENT_BUDGET_RESERVED = "budget_reserved"
EVENT_BUDGET_FREE = "budget_free"
EVENT_BUDGET_REFUSED = "budget_refused"
EVENT_BUDGET_SETTLED = "budget_settled"
EVENT_BUDGET_FAILED = "budget_failed"
EVENT_STARTED = "started"
EVENT_ADAPTER_COMPLETED = "adapter_completed"
EVENT_ADAPTER_FAILED = "adapter_failed"
EVENT_ARTIFACT_STORE_FAILED = "artifact_store_failed"
EVENT_CAPABILITY_MISMATCH = "capability_mismatch"
EVENT_INPUT_REJECTED = "input_rejected"
EVENT_CANCELLED = "cancelled"
EVENT_RESULT = "result"
EVENT_COMPLETED = "completed"

_POST_START_EVENTS = frozenset(
    {
        EVENT_ADAPTER_COMPLETED,
        EVENT_BUDGET_SETTLED,
        EVENT_BUDGET_FAILED,
        EVENT_RESULT,
        EVENT_COMPLETED,
    }
)
_INPUT_FIELDS = frozenset(
    {"graph_id", "candidate_ids", "candidate_field", "kinds", "limit"}
)
_RESULT_FIELDS = frozenset(
    {"graph_id", "candidate_ids", "matches", "unmatched", "returned_nodes", "pages"}
)
_MATCH_FIELDS = frozenset({"candidate_id", "node_ids"})
_SIMILAR_INPUT_FIELDS = frozenset(
    {"graph_id", "query", "field", "kinds", "limit", "min_score", "label_field"}
)
_SIMILAR_MATCH_FIELDS = frozenset({"node_id", "score", "label"})
_SIMILAR_RESULT_FIELDS = frozenset(
    {
        "graph_id",
        "query",
        "field",
        "matches",
        "considered",
        "skipped",
        "returned",
        "pages",
        "min_score",
        "label_field",
    }
)
_SIMILAR_TOKEN_RE = re.compile(r"[a-z0-9]+")
_SIMILAR_V2_INPUT_FIELDS = frozenset(
    {
        "graph_id",
        "query",
        "field",
        "kinds",
        "limit",
        "min_score",
        "label_field",
        "stem",
    }
)
_SIMILAR_V2_RESULT_FIELDS = frozenset(
    {
        "graph_id",
        "query",
        "field",
        "stem",
        "matches",
        "considered",
        "skipped",
        "returned",
        "pages",
        "min_score",
        "label_field",
    }
)
_SIMILAR_V2_TOKEN_RE = re.compile(r"[^\W_]+", re.UNICODE)
#: Minimum token length that is eligible for the Swedish suffix rule.
MIN_TOKEN_LENGTH = 4
#: Minimum length a Swedish stem must keep; otherwise the token is unchanged.
MIN_STEM_LENGTH = 3
#: Swedish suffixes tried longest first, equal lengths in this listed order.
#: The rule removes at most the first matching suffix; there is no second pass.
_SV_SUFFIXES = (
    "arna",
    "erna",
    "orna",
    "ande",
    "else",
    "het",
    "ing",
    "en",
    "n",
    "a",
    "s",
)
_SIMILAR_V2_STEMS = frozenset({"none", "sv"})
_SIMILAR_VECTORS_INPUT_FIELDS = frozenset(
    {
        "graph_id",
        "query_vector",
        "vector_field",
        "kinds",
        "limit",
        "min_score",
        "label_field",
    }
)
_SIMILAR_VECTORS_MATCH_FIELDS = frozenset({"node_id", "score", "label"})
_READ_INPUT_FIELDS = frozenset(
    {
        "graph_id",
        "start_ids",
        "max_depth",
        "direction",
        "edge_kinds",
        "limit",
        "edge_limit",
    }
)
_READ_NODE_FIELDS = frozenset({"id", "kinds", "properties", "depth"})
_READ_EDGE_FIELDS = frozenset({"id", "source", "target", "kind", "properties"})
_READ_RESULT_FIELDS = frozenset(
    {
        "graph_id",
        "start_ids",
        "max_depth",
        "direction",
        "edge_kinds",
        "nodes",
        "edges",
        "missing",
        "truncated",
        "pages",
    }
)
_READ_EDGES_INPUT_FIELDS = frozenset(
    {
        "graph_id",
        "node_id",
        "direction",
        "edge_kinds",
        "limit",
        "cursor",
    }
)
_READ_EDGES_RESULT_FIELDS = frozenset(
    {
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
)
_SIMILAR_VECTORS_RESULT_FIELDS = frozenset(
    {
        "graph_id",
        "vector_field",
        "dimension",
        "matches",
        "considered",
        "skipped",
        "returned",
        "pages",
        "min_score",
        "label_field",
    }
)


class GraphOperationError(SweRuntimeError):
    """Base error for the graph-operation envelope."""

    def __init__(
        self,
        message: str,
        *,
        kind: str = "graph_operation",
        path: str = "",
    ) -> None:
        super().__init__(message, kind=kind, path=path)


class OperationInputError(GraphOperationError):
    """The operation inputs or a recorded value are malformed."""

    def __init__(self, message: str, *, path: str = "inputs") -> None:
        super().__init__(message, kind="input", path=path)


class OperationImportConflictError(OperationInputError):
    """Exact-lossless import conflict between sources or with destination."""

    def __init__(self, message: str, *, path: str = "sources") -> None:
        GraphOperationError.__init__(self, message, kind="import_conflict", path=path)


class OperationApplyConflictError(OperationInputError):
    """Exact-lossless apply conflict, dangling endpoint or active owner writer."""

    def __init__(self, message: str, *, path: str = "records") -> None:
        GraphOperationError.__init__(self, message, kind="apply_conflict", path=path)


class OperationForbiddenError(GraphOperationError):
    """Sealed test material is refused.  The payload is not copied into the ledger."""

    def __init__(self) -> None:
        super().__init__("FORBIDDEN", kind="forbidden", path="artifact")


class OperationUnsupportedError(GraphOperationError):
    """The envelope names an operation/version this module does not implement."""

    def __init__(self, message: str, *, path: str = "operation") -> None:
        super().__init__(message, kind="unsupported", path=path)


class OperationAuthorizationError(GraphOperationError):
    """The caller's authorization scope is not allowed to run the operation."""

    def __init__(self, message: str, *, path: str = "auth_scope") -> None:
        super().__init__(message, kind="authorization", path=path)


class OperationGraphMismatchError(GraphOperationError):
    """The envelope names a graph the open boundary is not querying."""

    def __init__(self, message: str, *, path: str = "graph_id") -> None:
        super().__init__(message, kind="graph", path=path)


class OperationCapabilityError(UnsupportedCapabilityError, GraphOperationError):
    """The adapter lacks a capability the operation requires.

    It is both a graph-boundary capability error and a graph-operation error,
    so callers at either layer catch it.  The adapter is never called without
    the capability and there is no fallback.
    """

    def __init__(
        self,
        capability: str,
        *,
        adapter: str,
        operation: str = OPERATION_NAME,
    ) -> None:
        UnsupportedCapabilityError.__init__(self, capability, adapter=adapter)
        self.kind = "capability"
        self.path = ""
        self.operation = operation


class OperationCancelled(GraphOperationError):
    """Cooperative cancellation was observable before the adapter effect."""

    def __init__(
        self, message: str = "graph operation cancelled", *, path: str = ""
    ) -> None:
        super().__init__(message, kind="cancelled", path=path)


class OperationReplayError(GraphOperationError):
    """A recorded effect has no result, or its result cannot be replayed."""

    def __init__(self, message: str, *, path: str = "journal") -> None:
        super().__init__(message, kind="replay", path=path)


class OperationJournalError(GraphOperationError):
    """The append-before-effect journal could not be read or written."""

    def __init__(self, message: str, *, path: str = "journal") -> None:
        super().__init__(message, kind="journal", path=path)


class OperationLimitError(GraphOperationError):
    """Pagination did not finish inside the operation's bounded page count."""

    def __init__(self, message: str, *, path: str = "pages") -> None:
        super().__init__(message, kind="limit", path=path)


class OperationCursorError(GraphOperationError):
    """A pagination cursor is malformed, mismatched, stale, or non-progressing."""

    def __init__(self, message: str, *, path: str = "cursor") -> None:
        super().__init__(message, kind="cursor", path=path)


class OperationAdapterError(GraphOperationError):
    """The adapter is absent/invalid or returned a value outside the contract.

    ``cause`` is a stable, machine-readable name (``adapter_absent``,
    ``adapter_invalid``, ``adapter_result``) so a caller can branch on it
    instead of parsing prose.
    """

    def __init__(
        self,
        message: str,
        *,
        path: str = "adapter",
        cause: str = "adapter_result",
    ) -> None:
        super().__init__(message, kind="adapter", path=path)
        self.cause = cause


class OperationImportMutationError(OperationAdapterError):
    """Import mutation/readback failed after a possible partial mutation.

    No atomic rollback is claimed. The runner records no result marker and
    leaves the budget hold pending for host reconciliation.
    """

    def __init__(
        self,
        message: str,
        *,
        path: str = "adapter",
        cause: str = "import_mutation_failed",
    ) -> None:
        super().__init__(message, path=path, cause=cause)


class OperationApplyMutationError(OperationAdapterError):
    """Apply mutation/readback failed after a possible partial mutation.

    No atomic rollback is claimed. The runner records no result marker and
    leaves the budget hold pending for host reconciliation.
    """

    def __init__(
        self,
        message: str,
        *,
        path: str = "adapter",
        cause: str = "apply_mutation_failed",
    ) -> None:
        super().__init__(message, path=path, cause=cause)


class OperationIndexConflictError(OperationInputError):
    """An index scope/document conflicts with an existing bound definition."""

    def __init__(self, message: str, *, path: str = "index") -> None:
        GraphOperationError.__init__(
            self, message, kind="index_conflict", path=path
        )


class OperationIndexMismatchError(GraphOperationError):
    """Missing or mismatched scope/index/version/generation binding."""

    def __init__(self, message: str, *, path: str = "index") -> None:
        super().__init__(message, kind="index_mismatch", path=path)


class OperationIndexIntegrityError(GraphOperationError):
    """A descriptor or stored searchable document failed binding checks."""

    def __init__(self, message: str, *, path: str = "index") -> None:
        super().__init__(message, kind="index_integrity", path=path)


class OperationIndexMutationError(OperationAdapterError):
    """Index DDL/mutation/readback failed after a possible backend change.

    No rollback is claimed; the runner records no result marker and leaves the
    budget hold pending for host reconciliation.
    """

    def __init__(
        self,
        message: str,
        *,
        path: str = "adapter",
        cause: str = "index_mutation_failed",
    ) -> None:
        super().__init__(message, path=path, cause=cause)


class OperationPublishConflictError(OperationInputError):
    """An existing record differs from the exact publication record set."""

    def __init__(self, message: str, *, path: str = "publication") -> None:
        super().__init__(message, path=path)


class OperationPublishMutationError(OperationAdapterError):
    """Publication failed/readback mismatched after a possible or committed write.

    No rollback is claimed; the runner records no result marker and leaves the
    budget hold pending for host reconciliation.
    """

    def __init__(
        self,
        message: str,
        *,
        path: str = "adapter",
        cause: str = "publish_mutation_failed",
    ) -> None:
        super().__init__(message, path=path, cause=cause)


class OperationArtifactError(GraphOperationError):
    """A host artifact store or stored artifact reference failed closed."""

    def __init__(
        self,
        message: str,
        *,
        path: str = "artifact_store",
        cause: str = "artifact_store_error",
    ) -> None:
        super().__init__(message, kind="artifact", path=path)
        self.cause = cause


class OperationBudgetRefused(BudgetExceeded):
    """The operation budget is exhausted or outside the envelope authorization."""

    def __init__(self, message: str, *, path: str = "budget") -> None:
        super().__init__(message, path=path)


def _require_text(value: object, field_name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise OperationInputError(
            f"{field_name} must be a non-empty string", path=field_name
        )
    return value


def _require_int(value: object, field_name: str, *, minimum: int = 0) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < minimum:
        raise OperationInputError(
            f"{field_name} must be an integer >= {minimum}", path=field_name
        )
    return value


def _require_score(value: object, field_name: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise OperationInputError(
            f"{field_name} must be a number within 0..1", path=field_name
        )
    score = float(value)
    if not 0.0 <= score <= 1.0:
        raise OperationInputError(
            f"{field_name} must be within 0..1", path=field_name
        )
    return score


def _require_similar_score(value: object, field_name: str) -> float:
    """A finite cosine score in the inclusive range ``-1..1``.

    ``bool`` is rejected even though it is an ``int`` subclass: a boolean is not
    a similarity score.
    """

    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise OperationInputError(
            f"{field_name} must be a number within -1..1", path=field_name
        )
    score = float(value)
    if not math.isfinite(score):
        raise OperationInputError(
            f"{field_name} must be finite", path=field_name
        )
    if not -1.0 <= score <= 1.0:
        raise OperationInputError(
            f"{field_name} must be within -1..1", path=field_name
        )
    return score


def _require_vector(value: object, field_name: str) -> tuple[float, ...]:
    """A non-empty list/tuple of finite numbers; every value becomes a float.

    ``bool`` is rejected element-wise, and non-finite values are refused.  The
    returned tuple is the canonical stored form used by both inputs and results.
    """

    if isinstance(value, str) or not isinstance(value, (list, tuple)):
        raise OperationInputError(
            f"{field_name} must be a list or tuple of numbers", path=field_name
        )
    if not value:
        raise OperationInputError(
            f"{field_name} must not be empty", path=field_name
        )
    vector: list[float] = []
    for item in value:
        if isinstance(item, bool) or not isinstance(item, (int, float)):
            raise OperationInputError(
                f"{field_name} must contain only numbers", path=field_name
            )
        number = float(item)
        if not math.isfinite(number):
            raise OperationInputError(
                f"{field_name} must contain only finite numbers", path=field_name
            )
        vector.append(number)
    return tuple(vector)


def _tokens(text: str) -> frozenset[str]:
    """Casefolded ASCII alphanumeric tokens; the similarity metric's unit."""

    return frozenset(_SIMILAR_TOKEN_RE.findall(text.casefold()))


def _tokens_v2(text: str) -> frozenset[str]:
    """Casefolded Unicode alphanumeric tokens.

    ``[^\\W_]+`` keeps ``å``, ``ä`` and ``ö`` inside words, so ``fågeln`` is one
    token instead of ASCII fragments such as ``f`` and ``geln``.
    """

    return frozenset(_SIMILAR_V2_TOKEN_RE.findall(text.casefold()))


def _stem_sv(token: str) -> str:
    """Apply the declared Swedish suffix rule at most once to one token.

    A token shorter than :data:`MIN_TOKEN_LENGTH` is never stemmed.  The first
    matching suffix in :data:`_SV_SUFFIXES` (longest first) is removed; if the
    resulting stem is shorter than :data:`MIN_STEM_LENGTH`, the original token
    is kept.  There is no second pass and no fallback to another suffix.
    """

    if len(token) < MIN_TOKEN_LENGTH:
        return token
    for suffix in _SV_SUFFIXES:
        if token.endswith(suffix):
            stem = token[: -len(suffix)]
            if len(stem) >= MIN_STEM_LENGTH:
                return stem
            return token
    return token


def _v2_tokens(text: str, stem: str) -> frozenset[str]:
    """Tokenize for v2 and, for ``stem="sv"``, stem every token before scoring."""

    tokens = _tokens_v2(text)
    if stem == "sv":
        return frozenset(_stem_sv(token) for token in tokens)
    return tokens


def _cosine(
    query: tuple[float, ...], vector: tuple[float, ...]
) -> float | None:
    """Cosine similarity of two equal-length vectors, or ``None`` for a zero norm.

    The arithmetic is plain Python ``float`` math: dot product and Euclidean
    norms.  A zero-norm side has no direction, so it is reported as ``None``
    and the caller counts the node as skipped.  The result is clamped to
    ``-1..1`` so binary floating-point rounding cannot violate the result
    contract at the extremes.
    """

    dot = 0.0
    norm_query = 0.0
    norm_vector = 0.0
    for left, right in zip(query, vector):
        dot += left * right
        norm_query += left * left
        norm_vector += right * right
    if norm_query == 0.0 or norm_vector == 0.0:
        return None
    score = dot / (math.sqrt(norm_query) * math.sqrt(norm_vector))
    return max(-1.0, min(1.0, score))


def _node_vector(value: object, dimension: int) -> tuple[float, ...] | None:
    """A usable stored vector, or ``None`` when the node must be skipped.

    A stored value is usable only when it is a list/tuple of exactly
    ``dimension`` finite numbers.  ``bool`` and non-finite elements make it
    unusable.  Unlike the input query vector, a bad stored value is a per-node
    skip, not an operation error.
    """

    if isinstance(value, str) or not isinstance(value, (list, tuple)):
        return None
    if len(value) != dimension:
        return None
    vector: list[float] = []
    for item in value:
        if isinstance(item, bool) or not isinstance(item, (int, float)):
            return None
        number = float(item)
        if not math.isfinite(number):
            return None
        vector.append(number)
    return tuple(vector)


def _require_json(value: object, field_name: str) -> Any:
    try:
        if not is_json_value(value):
            raise OperationInputError(
                f"{field_name} must be a JSON value", path=field_name
            )
    except RecursionError as exc:
        raise OperationInputError(
            f"{field_name} is too deeply nested", path=field_name
        ) from exc
    return thaw_json(value)


def _freeze(value: Any) -> Any:
    if isinstance(value, Mapping):
        return MappingProxyType(
            {str(key): _freeze(item) for key, item in value.items()}
        )
    if isinstance(value, (list, tuple)):
        return tuple(_freeze(item) for item in value)
    return value


def _freeze_mapping(value: Mapping[str, Any], field_name: str) -> Mapping[str, Any]:
    if not isinstance(value, Mapping):
        raise OperationInputError(f"{field_name} must be a mapping", path=field_name)
    return _freeze(dict(value))


def _names(value: object, field_name: str) -> tuple[str, ...]:
    if isinstance(value, str) or not isinstance(value, Sequence):
        raise OperationInputError(
            f"{field_name} must be a sequence of strings", path=field_name
        )
    return tuple(sorted({_require_text(item, field_name) for item in value}))


@dataclass(frozen=True, slots=True)
class OperationBudget:
    """Budget authorization carried by the envelope.

    ``account`` must match the runner's :class:`RuntimeBudget`.  ``limit_milli``
    is an optional envelope ceiling: a policy reservation above it is released
    before the adapter is called and refused.
    """

    account: str
    limit_milli: int | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "account", _require_text(self.account, "account"))
        if self.limit_milli is not None:
            object.__setattr__(
                self,
                "limit_milli",
                _require_int(self.limit_milli, "limit_milli", minimum=0),
            )

    def to_json(self) -> dict[str, Any]:
        return {"account": self.account, "limit_milli": self.limit_milli}

    @classmethod
    def from_json(cls, value: object) -> OperationBudget:
        if not isinstance(value, Mapping):
            raise OperationInputError("budget must be a mapping", path="budget")
        unknown = set(value) - {"account", "limit_milli"}
        if unknown:
            raise OperationInputError(
                f"budget has unknown fields: {sorted(unknown)}", path="budget"
            )
        return cls(
            account=value.get("account"),  # type: ignore[arg-type]
            limit_milli=value.get("limit_milli"),  # type: ignore[arg-type]
        )


@dataclass(frozen=True, slots=True)
class MapCandidatesInputs:
    """Inputs for ``graph.map_candidates.v1``.

    Candidate ids are matched against the node property ``candidate_field``.
    ``kinds`` is an inclusion filter.  ``limit`` bounds one adapter page; a
    larger result is read through the boundary's opaque pagination cursor.
    """

    graph_id: str
    candidate_ids: tuple[str, ...]
    candidate_field: str = "candidate_id"
    kinds: tuple[str, ...] = ()
    limit: int = 100

    def __post_init__(self) -> None:
        object.__setattr__(
            self, "graph_id", _require_text(self.graph_id, "graph_id")
        )
        object.__setattr__(
            self, "candidate_ids", _names(self.candidate_ids, "candidate_ids")
        )
        object.__setattr__(
            self,
            "candidate_field",
            _require_text(self.candidate_field, "candidate_field"),
        )
        object.__setattr__(self, "kinds", _names(self.kinds, "kinds"))
        _require_int(self.limit, "limit", minimum=1)
        if self.limit > MAX_LIMIT:
            raise OperationInputError(
                f"limit must be at most {MAX_LIMIT}", path="limit"
            )

    def to_json(self) -> dict[str, Any]:
        return {
            "graph_id": self.graph_id,
            "candidate_ids": list(self.candidate_ids),
            "candidate_field": self.candidate_field,
            "kinds": list(self.kinds),
            "limit": self.limit,
        }

    @classmethod
    def from_json(cls, value: object) -> MapCandidatesInputs:
        if not isinstance(value, Mapping):
            raise OperationInputError("inputs must be a mapping", path="inputs")
        unknown = set(value) - _INPUT_FIELDS
        if unknown:
            raise OperationInputError(
                f"inputs have unknown fields: {sorted(unknown)}", path="inputs"
            )
        missing = {"graph_id", "candidate_ids"} - set(value)
        if missing:
            raise OperationInputError(
                f"inputs are missing fields: {sorted(missing)}", path="inputs"
            )
        return cls(
            graph_id=value["graph_id"],  # type: ignore[arg-type]
            candidate_ids=value["candidate_ids"],  # type: ignore[arg-type]
            candidate_field=value.get("candidate_field", "candidate_id"),  # type: ignore[arg-type]
            kinds=value.get("kinds", ()),  # type: ignore[arg-type]
            limit=value.get("limit", 100),  # type: ignore[arg-type]
        )


@dataclass(frozen=True, slots=True)
class CandidateMatch:
    """One candidate id and the ordered graph node ids it resolves to."""

    candidate_id: str
    node_ids: tuple[str, ...]

    def __post_init__(self) -> None:
        object.__setattr__(
            self, "candidate_id", _require_text(self.candidate_id, "candidate_id")
        )
        node_ids = tuple(self.node_ids)
        if not node_ids:
            raise OperationInputError(
                "a candidate match requires at least one node id", path="matches"
            )
        for node_id in node_ids:
            _require_text(node_id, "node_ids")
        object.__setattr__(self, "node_ids", tuple(sorted(set(node_ids))))

    def to_json(self) -> dict[str, Any]:
        return {"candidate_id": self.candidate_id, "node_ids": list(self.node_ids)}

    @classmethod
    def from_json(cls, value: object) -> CandidateMatch:
        if not isinstance(value, Mapping):
            raise OperationInputError("a match must be a mapping", path="matches")
        if set(value) - _MATCH_FIELDS:
            raise OperationInputError(
                "a match has unknown fields", path="matches"
            )
        node_ids = value.get("node_ids")
        if isinstance(node_ids, str) or not isinstance(node_ids, Sequence):
            raise OperationInputError(
                "a match requires a node_ids sequence", path="matches"
            )
        return cls(
            candidate_id=value.get("candidate_id"),  # type: ignore[arg-type]
            node_ids=tuple(node_ids),
        )


@dataclass(frozen=True, slots=True)
class MapCandidatesResult:
    """Exact, JSON-serializable result of one candidate mapping."""

    graph_id: str
    candidate_ids: tuple[str, ...]
    matches: tuple[CandidateMatch, ...]
    unmatched: tuple[str, ...]
    returned_nodes: int
    pages: int = 1

    def __post_init__(self) -> None:
        object.__setattr__(
            self, "graph_id", _require_text(self.graph_id, "graph_id")
        )
        object.__setattr__(
            self, "candidate_ids", _names(self.candidate_ids, "candidate_ids")
        )
        object.__setattr__(self, "matches", tuple(self.matches))
        object.__setattr__(
            self, "unmatched", _names(self.unmatched, "unmatched")
        )
        _require_int(self.returned_nodes, "returned_nodes", minimum=0)
        _require_int(self.pages, "pages", minimum=1)
        candidate_set = set(self.candidate_ids)
        matched_ids = [match.candidate_id for match in self.matches]
        if len(set(matched_ids)) != len(matched_ids):
            raise OperationInputError("matches repeat a candidate id", path="matches")
        if set(matched_ids) & set(self.unmatched):
            raise OperationInputError(
                "a candidate is both matched and unmatched", path="matches"
            )
        if set(matched_ids) | set(self.unmatched) != candidate_set:
            raise OperationInputError(
                "matches and unmatched must partition candidate_ids", path="matches"
            )

    @property
    def mapping(self) -> Mapping[str, tuple[str, ...]]:
        return MappingProxyType(
            {match.candidate_id: match.node_ids for match in self.matches}
        )

    def to_json(self) -> dict[str, Any]:
        return {
            "graph_id": self.graph_id,
            "candidate_ids": list(self.candidate_ids),
            "matches": [match.to_json() for match in self.matches],
            "unmatched": list(self.unmatched),
            "returned_nodes": self.returned_nodes,
            "pages": self.pages,
        }

    @classmethod
    def from_json(cls, value: object) -> MapCandidatesResult:
        if not isinstance(value, Mapping):
            raise OperationInputError("result must be a mapping", path="result")
        unknown = set(value) - _RESULT_FIELDS
        if unknown:
            raise OperationInputError(
                f"result has unknown fields: {sorted(unknown)}", path="result"
            )
        missing = _RESULT_FIELDS - set(value)
        if missing:
            raise OperationInputError(
                f"result is missing fields: {sorted(missing)}", path="result"
            )
        matches = value["matches"]
        if isinstance(matches, str) or not isinstance(matches, Sequence):
            raise OperationInputError("matches must be a sequence", path="matches")
        unmatched = value["unmatched"]
        if isinstance(unmatched, str) or not isinstance(unmatched, Sequence):
            raise OperationInputError(
                "unmatched must be a sequence", path="unmatched"
            )
        candidate_ids = value["candidate_ids"]
        if isinstance(candidate_ids, str) or not isinstance(
            candidate_ids, Sequence
        ):
            raise OperationInputError(
                "candidate_ids must be a sequence", path="candidate_ids"
            )
        return cls(
            graph_id=value["graph_id"],  # type: ignore[arg-type]
            candidate_ids=tuple(candidate_ids),
            matches=tuple(CandidateMatch.from_json(item) for item in matches),
            unmatched=tuple(unmatched),
            returned_nodes=value["returned_nodes"],  # type: ignore[arg-type]
            pages=value["pages"],  # type: ignore[arg-type]
        )


def _require_digest(value: object, field_name: str) -> str:
    if not isinstance(value, str) or not _SHA256_RE.fullmatch(value):
        raise OperationInputError(
            f"{field_name} must be 64 lowercase hex characters", path=field_name
        )
    return value


def _require_rows(value: object, field_name: str) -> tuple[Any, ...]:
    if isinstance(value, str) or not isinstance(value, Sequence):
        raise OperationInputError(
            f"{field_name} must be a sequence", path=field_name
        )
    return tuple(value)


@dataclass(frozen=True, slots=True)
class PersistStateInputs:
    """Inputs for ``graph.persist_state.v1``: the graph to snapshot."""

    graph_id: str

    def __post_init__(self) -> None:
        object.__setattr__(
            self, "graph_id", _require_text(self.graph_id, "graph_id")
        )

    def to_json(self) -> dict[str, Any]:
        return {"graph_id": self.graph_id}

    @classmethod
    def from_json(cls, value: object) -> PersistStateInputs:
        if not isinstance(value, Mapping):
            raise OperationInputError("inputs must be a mapping", path="inputs")
        unknown = set(value) - _PERSIST_INPUT_FIELDS
        if unknown:
            raise OperationInputError(
                f"inputs have unknown fields: {sorted(unknown)}", path="inputs"
            )
        missing = _PERSIST_INPUT_FIELDS - set(value)
        if missing:
            raise OperationInputError(
                f"inputs are missing fields: {sorted(missing)}", path="inputs"
            )
        return cls(graph_id=value["graph_id"])  # type: ignore[arg-type]


@dataclass(frozen=True, slots=True)
class RestoreStateInputs:
    """Inputs for ``graph.restore_state.v1``.

    ``artifact`` is the versioned state envelope returned by
    ``graph.persist_state.v1``.  ``backend`` is an informational adapter class
    label; the adapter itself is the one the host injected into the boundary.
    """

    graph_id: str
    digest: str
    artifact: Mapping[str, Any]
    backend: str = "A2"

    def __post_init__(self) -> None:
        object.__setattr__(
            self, "graph_id", _require_text(self.graph_id, "graph_id")
        )
        object.__setattr__(self, "digest", _require_digest(self.digest, "digest"))
        object.__setattr__(
            self, "backend", _require_text(self.backend, "backend")
        )
        if not isinstance(self.artifact, Mapping):
            raise OperationInputError("artifact must be a mapping", path="artifact")
        _require_json(dict(self.artifact), "artifact")
        object.__setattr__(
            self, "artifact", _freeze_mapping(dict(self.artifact), "artifact")
        )

    def to_json(self) -> dict[str, Any]:
        return {
            "graph_id": self.graph_id,
            "digest": self.digest,
            "artifact": thaw_json(self.artifact),
            "backend": self.backend,
        }

    @classmethod
    def from_json(cls, value: object) -> RestoreStateInputs:
        if not isinstance(value, Mapping):
            raise OperationInputError("inputs must be a mapping", path="inputs")
        unknown = set(value) - _RESTORE_INPUT_FIELDS
        if unknown:
            raise OperationInputError(
                f"inputs have unknown fields: {sorted(unknown)}", path="inputs"
            )
        missing = {"graph_id", "digest", "artifact"} - set(value)
        if missing:
            raise OperationInputError(
                f"inputs are missing fields: {sorted(missing)}", path="inputs"
            )
        return cls(
            graph_id=value["graph_id"],  # type: ignore[arg-type]
            digest=value["digest"],  # type: ignore[arg-type]
            artifact=value["artifact"],  # type: ignore[arg-type]
            backend=value.get("backend", "A2"),  # type: ignore[arg-type]
        )


@dataclass(frozen=True, slots=True)
class GraphStateArtifactReference:
    """Versioned reference to one canonical ``swe.graph.state`` artifact.

    ``graph_id`` names the source artifact graph id. A restore input carries
    the destination graph id separately and preserves v1 graph_id semantics.
    ``digest`` is the canonical content digest; ``artifact_sha256`` is the
    digest of the canonical artifact bytes and is the host store key.
    """

    format: str
    version: int
    graph_id: str
    digest: str
    artifact_sha256: str
    size_bytes: int

    def __post_init__(self) -> None:
        object.__setattr__(
            self, "format", _require_text(self.format, "reference.format")
        )
        if self.format != STATE_FORMAT:
            raise OperationInputError(
                f"reference format must be {STATE_FORMAT!r}",
                path="reference.format",
            )
        if isinstance(self.version, bool) or self.version != STATE_VERSION:
            raise OperationInputError(
                f"reference version must be {STATE_VERSION}",
                path="reference.version",
            )
        object.__setattr__(
            self, "graph_id", _require_text(self.graph_id, "reference.graph_id")
        )
        object.__setattr__(
            self, "digest", _require_digest(self.digest, "reference.digest")
        )
        object.__setattr__(
            self,
            "artifact_sha256",
            _require_digest(self.artifact_sha256, "reference.artifact_sha256"),
        )
        _require_int(self.size_bytes, "reference.size_bytes", minimum=0)

    def to_json(self) -> dict[str, Any]:
        return {
            "format": self.format,
            "version": self.version,
            "graph_id": self.graph_id,
            "digest": self.digest,
            "artifact_sha256": self.artifact_sha256,
            "size_bytes": self.size_bytes,
        }

    @classmethod
    def from_json(cls, value: object) -> GraphStateArtifactReference:
        if not isinstance(value, Mapping):
            raise OperationInputError("reference must be a mapping", path="reference")
        unknown = set(value) - _REFERENCE_FIELDS
        if unknown:
            raise OperationInputError(
                f"reference has unknown fields: {sorted(unknown)}",
                path="reference",
            )
        missing = _REFERENCE_FIELDS - set(value)
        if missing:
            raise OperationInputError(
                f"reference is missing fields: {sorted(missing)}",
                path="reference",
            )
        return cls(
            format=value["format"],  # type: ignore[arg-type]
            version=value["version"],  # type: ignore[arg-type]
            graph_id=value["graph_id"],  # type: ignore[arg-type]
            digest=value["digest"],  # type: ignore[arg-type]
            artifact_sha256=value["artifact_sha256"],  # type: ignore[arg-type]
            size_bytes=value["size_bytes"],  # type: ignore[arg-type]
        )


@dataclass(frozen=True, slots=True)
class RestoreStateV2Inputs:
    """Inputs for ``graph.restore_state.v2``: destination graph + reference.

    No inline artifact or path is accepted. The host-injected artifact store
    resolves the reference and the canonical artifact is verified before any
    boundary mutation.
    """

    graph_id: str
    reference: GraphStateArtifactReference
    backend: str = "A2"

    def __post_init__(self) -> None:
        object.__setattr__(
            self, "graph_id", _require_text(self.graph_id, "graph_id")
        )
        reference = self.reference
        if isinstance(reference, Mapping):
            reference = GraphStateArtifactReference.from_json(reference)
        if not isinstance(reference, GraphStateArtifactReference):
            raise OperationInputError(
                "reference must be a GraphStateArtifactReference or mapping",
                path="reference",
            )
        object.__setattr__(self, "reference", reference)
        object.__setattr__(
            self, "backend", _require_text(self.backend, "backend")
        )

    def to_json(self) -> dict[str, Any]:
        return {
            "graph_id": self.graph_id,
            "reference": self.reference.to_json(),
            "backend": self.backend,
        }

    @classmethod
    def from_json(cls, value: object) -> RestoreStateV2Inputs:
        if not isinstance(value, Mapping):
            raise OperationInputError("inputs must be a mapping", path="inputs")
        unknown = set(value) - _RESTORE_V2_INPUT_FIELDS
        if unknown:
            raise OperationInputError(
                f"inputs have unknown fields: {sorted(unknown)}", path="inputs"
            )
        missing = {"graph_id", "reference"} - set(value)
        if missing:
            raise OperationInputError(
                f"inputs are missing fields: {sorted(missing)}", path="inputs"
            )
        return cls(
            graph_id=value["graph_id"],  # type: ignore[arg-type]
            reference=GraphStateArtifactReference.from_json(value["reference"]),
            backend=value.get("backend", "A2"),  # type: ignore[arg-type]
        )


@dataclass(frozen=True, slots=True)
class ImportStateInputs:
    """Inputs for ``graph.import_state.v1``: additive verified import.

    ``sources`` carries 1..N exact v2 artifact references from prior graph
    states. No inline artifact, destination replacement or conflict-winner
    policy is accepted. Identical source references are rejected.
    """

    graph_id: str
    sources: tuple[GraphStateArtifactReference, ...]

    def __post_init__(self) -> None:
        object.__setattr__(
            self, "graph_id", _require_text(self.graph_id, "graph_id")
        )
        raw_sources = self.sources
        if isinstance(raw_sources, (str, bytes, Mapping)) or not isinstance(
            raw_sources, Sequence
        ):
            raise OperationInputError(
                "sources must be a sequence of references", path="sources"
            )
        refs: list[GraphStateArtifactReference] = []
        seen: set[tuple[Any, ...]] = set()
        for raw in raw_sources:
            if isinstance(raw, GraphStateArtifactReference):
                reference = raw
            else:
                reference = GraphStateArtifactReference.from_json(raw)
            identity = (
                reference.format,
                reference.version,
                reference.graph_id,
                reference.digest,
                reference.artifact_sha256,
                reference.size_bytes,
            )
            if identity in seen:
                raise OperationInputError(
                    "duplicate source reference", path="sources"
                )
            seen.add(identity)
            refs.append(reference)
        if not refs:
            raise OperationInputError(
                "sources must contain at least one source reference",
                path="sources",
            )
        object.__setattr__(self, "sources", tuple(refs))

    def to_json(self) -> dict[str, Any]:
        return {
            "graph_id": self.graph_id,
            "sources": [reference.to_json() for reference in self.sources],
        }

    @classmethod
    def from_json(cls, value: object) -> ImportStateInputs:
        if not isinstance(value, Mapping):
            raise OperationInputError("inputs must be a mapping", path="inputs")
        unknown = set(value) - _IMPORT_INPUT_FIELDS
        if unknown:
            raise OperationInputError(
                f"inputs have unknown fields: {sorted(unknown)}", path="inputs"
            )
        missing = _IMPORT_INPUT_FIELDS - set(value)
        if missing:
            raise OperationInputError(
                f"inputs are missing fields: {sorted(missing)}", path="inputs"
            )
        raw_sources = value["sources"]
        if isinstance(raw_sources, (str, bytes, Mapping)) or not isinstance(
            raw_sources, Sequence
        ):
            raise OperationInputError(
                "sources must be a list of references", path="sources"
            )
        return cls(
            graph_id=value["graph_id"],  # type: ignore[arg-type]
            sources=tuple(
                GraphStateArtifactReference.from_json(item)
                for item in raw_sources
            ),
        )


@dataclass(frozen=True, slots=True)
class ImportSourceSummary:
    """Exact source identity and bounded membership proof for one import source.

    ``membership_digest`` is SHA-256 over lossless JSON
    ``{"nodes": sorted node ids, "edges": sorted edge ids}``; it proves the
    source membership without copying full ID lists or payloads into the journal.
    """

    reference: GraphStateArtifactReference
    node_count: int
    edge_count: int
    membership_digest: str

    def __post_init__(self) -> None:
        reference = self.reference
        if isinstance(reference, Mapping):
            reference = GraphStateArtifactReference.from_json(reference)
        if not isinstance(reference, GraphStateArtifactReference):
            raise OperationInputError(
                "reference must be a GraphStateArtifactReference or mapping",
                path="sources.reference",
            )
        object.__setattr__(self, "reference", reference)
        _require_int(self.node_count, "sources.node_count", minimum=0)
        _require_int(self.edge_count, "sources.edge_count", minimum=0)
        _require_digest(self.membership_digest, "sources.membership_digest")

    def to_json(self) -> dict[str, Any]:
        return {
            "reference": self.reference.to_json(),
            "node_count": self.node_count,
            "edge_count": self.edge_count,
            "membership_digest": self.membership_digest,
        }

    @classmethod
    def from_json(cls, value: object) -> ImportSourceSummary:
        fields = {"reference", "node_count", "edge_count", "membership_digest"}
        if not isinstance(value, Mapping):
            raise OperationInputError(
                "source summary must be a mapping", path="sources"
            )
        unknown = set(value) - fields
        if unknown:
            raise OperationInputError(
                f"source summary has unknown fields: {sorted(unknown)}",
                path="sources",
            )
        missing = fields - set(value)
        if missing:
            raise OperationInputError(
                f"source summary is missing fields: {sorted(missing)}",
                path="sources",
            )
        return cls(
            reference=GraphStateArtifactReference.from_json(value["reference"]),
            node_count=value["node_count"],  # type: ignore[arg-type]
            edge_count=value["edge_count"],  # type: ignore[arg-type]
            membership_digest=value["membership_digest"],  # type: ignore[arg-type]
        )


_IMPORT_RESULT_FIELDS = frozenset(
    {
        "graph_id",
        "sources",
        "node_count",
        "edge_count",
        "imported_node_count",
        "imported_edge_count",
        "existing_node_count",
        "existing_edge_count",
        "duplicate_node_count",
        "duplicate_edge_count",
        "applied",
    }
)
_IMPORT_V2_RESULT_FIELDS = _IMPORT_RESULT_FIELDS | {
    "projection_version",
    "projection_digest",
}
_IMPORT_RESULT_COUNT_FIELDS = (
    "node_count",
    "edge_count",
    "imported_node_count",
    "imported_edge_count",
    "existing_node_count",
    "existing_edge_count",
    "duplicate_node_count",
    "duplicate_edge_count",
    "applied",
)


def _validate_import_result_common(result: Any) -> None:
    object.__setattr__(
        result, "graph_id", _require_text(result.graph_id, "graph_id")
    )
    raw_sources = result.sources
    if isinstance(raw_sources, (str, bytes, Mapping)) or not isinstance(
        raw_sources, Sequence
    ):
        raise OperationInputError(
            "result sources must be a sequence", path="result.sources"
        )
    sources = tuple(
        item
        if isinstance(item, ImportSourceSummary)
        else ImportSourceSummary.from_json(item)
        for item in raw_sources
    )
    if not sources:
        raise OperationInputError(
            "result sources must not be empty", path="result.sources"
        )
    object.__setattr__(result, "sources", sources)
    for name in _IMPORT_RESULT_COUNT_FIELDS:
        _require_int(getattr(result, name), name, minimum=0)
    if result.node_count != result.imported_node_count + result.existing_node_count:
        raise OperationInputError(
            "node counts are inconsistent", path="result.node_count"
        )
    if result.edge_count != result.imported_edge_count + result.existing_edge_count:
        raise OperationInputError(
            "edge counts are inconsistent", path="result.edge_count"
        )
    if result.applied != result.imported_node_count + result.imported_edge_count:
        raise OperationInputError(
            "applied count is inconsistent", path="result.applied"
        )


def _import_result_json(result: Any) -> dict[str, Any]:
    return {
        "graph_id": result.graph_id,
        "sources": [source.to_json() for source in result.sources],
        "node_count": result.node_count,
        "edge_count": result.edge_count,
        "imported_node_count": result.imported_node_count,
        "imported_edge_count": result.imported_edge_count,
        "existing_node_count": result.existing_node_count,
        "existing_edge_count": result.existing_edge_count,
        "duplicate_node_count": result.duplicate_node_count,
        "duplicate_edge_count": result.duplicate_edge_count,
        "applied": result.applied,
    }


def _import_result_from_json_common(value: object, fields: frozenset[str]) -> dict[str, Any]:
    if not isinstance(value, Mapping):
        raise OperationInputError("result must be a mapping", path="result")
    unknown = set(value) - fields
    if unknown:
        raise OperationInputError(
            f"result has unknown fields: {sorted(unknown)}", path="result"
        )
    missing = fields - set(value)
    if missing:
        raise OperationInputError(
            f"result is missing fields: {sorted(missing)}", path="result"
        )
    raw_sources = value["sources"]
    if isinstance(raw_sources, (str, bytes, Mapping)) or not isinstance(
        raw_sources, Sequence
    ):
        raise OperationInputError(
            "result sources must be a list", path="result.sources"
        )
    return {
        "graph_id": value["graph_id"],  # type: ignore[arg-type]
        "sources": tuple(
            ImportSourceSummary.from_json(item) for item in raw_sources
        ),
        "node_count": value["node_count"],  # type: ignore[arg-type]
        "edge_count": value["edge_count"],  # type: ignore[arg-type]
        "imported_node_count": value["imported_node_count"],  # type: ignore[arg-type]
        "imported_edge_count": value["imported_edge_count"],  # type: ignore[arg-type]
        "existing_node_count": value["existing_node_count"],  # type: ignore[arg-type]
        "existing_edge_count": value["existing_edge_count"],  # type: ignore[arg-type]
        "duplicate_node_count": value["duplicate_node_count"],  # type: ignore[arg-type]
        "duplicate_edge_count": value["duplicate_edge_count"],  # type: ignore[arg-type]
        "applied": value["applied"],  # type: ignore[arg-type]
    }


@dataclass(frozen=True, slots=True)
class ImportStateResult:
    """Bounded result of one additive exact import; never contains graph payloads."""

    graph_id: str
    sources: tuple[ImportSourceSummary, ...]
    node_count: int
    edge_count: int
    imported_node_count: int
    imported_edge_count: int
    existing_node_count: int
    existing_edge_count: int
    duplicate_node_count: int
    duplicate_edge_count: int
    applied: int

    def __post_init__(self) -> None:
        _validate_import_result_common(self)

    def to_json(self) -> dict[str, Any]:
        return _import_result_json(self)

    @classmethod
    def from_json(cls, value: object) -> ImportStateResult:
        return cls(**_import_result_from_json_common(value, _IMPORT_RESULT_FIELDS))


@dataclass(frozen=True, slots=True)
class ImportStateV2Result:
    """Bounded v2 import result with the verified destination projection digest."""

    graph_id: str
    sources: tuple[ImportSourceSummary, ...]
    node_count: int
    edge_count: int
    imported_node_count: int
    imported_edge_count: int
    existing_node_count: int
    existing_edge_count: int
    duplicate_node_count: int
    duplicate_edge_count: int
    applied: int
    projection_version: str
    projection_digest: str

    def __post_init__(self) -> None:
        _validate_import_result_common(self)
        if self.projection_version != GRAPH_STATE_PROJECTION_VERSION:
            raise OperationInputError(
                f"projection_version must be {GRAPH_STATE_PROJECTION_VERSION}",
                path="projection_version",
            )
        _require_digest(self.projection_digest, "projection_digest")

    def to_json(self) -> dict[str, Any]:
        return {
            **_import_result_json(self),
            "projection_version": self.projection_version,
            "projection_digest": self.projection_digest,
        }

    @classmethod
    def from_json(cls, value: object) -> ImportStateV2Result:
        parsed = _import_result_from_json_common(value, _IMPORT_V2_RESULT_FIELDS)
        assert isinstance(value, Mapping)
        return cls(
            **parsed,
            projection_version=value["projection_version"],  # type: ignore[arg-type]
            projection_digest=value["projection_digest"],  # type: ignore[arg-type]
        )


def _apply_node_from_json(value: object) -> NodeRecord:
    if isinstance(value, NodeRecord):
        properties = _require_json(dict(value.properties), "nodes.properties")
        return NodeRecord(
            node_id=value.node_id,
            kinds=value.kinds,
            properties=properties,
        )
    if not isinstance(value, Mapping) or set(value) != _STATE_NODE_FIELDS:
        raise OperationInputError(
            f"a node must have exactly {sorted(_STATE_NODE_FIELDS)}", path="nodes"
        )
    raw_kinds = value["kinds"]
    if isinstance(raw_kinds, (str, bytes, Mapping)) or not isinstance(
        raw_kinds, Sequence
    ):
        raise OperationInputError("node kinds must be a list of strings", path="nodes")
    kinds = tuple(raw_kinds)
    raw_properties = value["properties"]
    if not isinstance(raw_properties, Mapping):
        raise OperationInputError("node properties must be a mapping", path="nodes")
    properties = _require_json(dict(raw_properties), "nodes.properties")
    try:
        return NodeRecord(
            node_id=value["id"],  # type: ignore[arg-type]
            kinds=kinds,
            properties=properties,
        )
    except (GraphBoundaryError, TypeError) as exc:
        raise OperationInputError(str(exc), path="nodes") from exc


def _apply_edge_from_json(value: object) -> EdgeRecord:
    if isinstance(value, EdgeRecord):
        properties = _require_json(dict(value.properties), "edges.properties")
        return EdgeRecord(
            edge_id=value.edge_id,
            source_id=value.source_id,
            target_id=value.target_id,
            kind=value.kind,
            properties=properties,
        )
    if not isinstance(value, Mapping) or set(value) != _STATE_EDGE_FIELDS:
        raise OperationInputError(
            f"an edge must have exactly {sorted(_STATE_EDGE_FIELDS)}", path="edges"
        )
    raw_properties = value["properties"]
    if not isinstance(raw_properties, Mapping):
        raise OperationInputError("edge properties must be a mapping", path="edges")
    properties = _require_json(dict(raw_properties), "edges.properties")
    try:
        return EdgeRecord(
            edge_id=value["id"],  # type: ignore[arg-type]
            source_id=value["source"],  # type: ignore[arg-type]
            target_id=value["target"],  # type: ignore[arg-type]
            kind=value["kind"],  # type: ignore[arg-type]
            properties=properties,
        )
    except (GraphBoundaryError, TypeError) as exc:
        raise OperationInputError(str(exc), path="edges") from exc


@dataclass(frozen=True, slots=True)
class ApplyRecordsInputs:
    """Inputs for ``graph.apply_records.v1``: one exact append-only batch."""

    graph_id: str
    nodes: tuple[NodeRecord, ...]
    edges: tuple[EdgeRecord, ...]

    def __post_init__(self) -> None:
        object.__setattr__(
            self, "graph_id", _require_text(self.graph_id, "graph_id")
        )
        raw_nodes = self.nodes
        if isinstance(raw_nodes, (str, bytes, Mapping)) or not isinstance(
            raw_nodes, Sequence
        ):
            raise OperationInputError("nodes must be a sequence", path="nodes")
        raw_edges = self.edges
        if isinstance(raw_edges, (str, bytes, Mapping)) or not isinstance(
            raw_edges, Sequence
        ):
            raise OperationInputError("edges must be a sequence", path="edges")
        nodes: list[NodeRecord] = []
        seen_nodes: set[str] = set()
        for raw in raw_nodes:
            node = _apply_node_from_json(raw)
            if node.node_id in seen_nodes:
                raise OperationInputError(
                    f"duplicate node id {node.node_id!r}", path="nodes"
                )
            seen_nodes.add(node.node_id)
            nodes.append(node)
        edges: list[EdgeRecord] = []
        seen_edges: set[str] = set()
        for raw in raw_edges:
            edge = _apply_edge_from_json(raw)
            if edge.edge_id in seen_edges:
                raise OperationInputError(
                    f"duplicate edge id {edge.edge_id!r}", path="edges"
                )
            seen_edges.add(edge.edge_id)
            edges.append(edge)
        if not nodes and not edges:
            raise OperationInputError(
                "at least one node or edge is required", path="nodes"
            )
        object.__setattr__(self, "nodes", tuple(nodes))
        object.__setattr__(self, "edges", tuple(edges))

    def to_json(self) -> dict[str, Any]:
        return {
            "graph_id": self.graph_id,
            "nodes": [_raw_state_node_dict(node) for node in self.nodes],
            "edges": [_raw_state_edge_dict(edge) for edge in self.edges],
        }

    @classmethod
    def from_json(cls, value: object) -> ApplyRecordsInputs:
        if not isinstance(value, Mapping):
            raise OperationInputError("inputs must be a mapping", path="inputs")
        unknown = set(value) - _APPLY_INPUT_FIELDS
        if unknown:
            raise OperationInputError(
                f"inputs have unknown fields: {sorted(unknown)}", path="inputs"
            )
        missing = _APPLY_INPUT_FIELDS - set(value)
        if missing:
            raise OperationInputError(
                f"inputs are missing fields: {sorted(missing)}", path="inputs"
            )
        raw_nodes = value["nodes"]
        raw_edges = value["edges"]
        if isinstance(raw_nodes, (str, bytes, Mapping)) or not isinstance(
            raw_nodes, Sequence
        ):
            raise OperationInputError("nodes must be a list", path="nodes")
        if isinstance(raw_edges, (str, bytes, Mapping)) or not isinstance(
            raw_edges, Sequence
        ):
            raise OperationInputError("edges must be a list", path="edges")
        return cls(
            graph_id=value["graph_id"],  # type: ignore[arg-type]
            nodes=tuple(_apply_node_from_json(item) for item in raw_nodes),
            edges=tuple(_apply_edge_from_json(item) for item in raw_edges),
        )


_APPLY_RESULT_FIELDS = frozenset(
    {
        "graph_id",
        "node_count",
        "edge_count",
        "inserted_node_count",
        "inserted_edge_count",
        "existing_node_count",
        "existing_edge_count",
        "applied",
        "projection_version",
        "projection_digest",
    }
)


@dataclass(frozen=True, slots=True)
class ApplyRecordsResult:
    """Bounded receipt of one exact append-only apply."""

    graph_id: str
    node_count: int
    edge_count: int
    inserted_node_count: int
    inserted_edge_count: int
    existing_node_count: int
    existing_edge_count: int
    applied: int
    projection_version: str
    projection_digest: str

    def __post_init__(self) -> None:
        object.__setattr__(
            self, "graph_id", _require_text(self.graph_id, "graph_id")
        )
        for name in (
            "node_count",
            "edge_count",
            "inserted_node_count",
            "inserted_edge_count",
            "existing_node_count",
            "existing_edge_count",
            "applied",
        ):
            _require_int(getattr(self, name), name, minimum=0)
        if self.node_count != self.inserted_node_count + self.existing_node_count:
            raise OperationInputError(
                "node apply counts are inconsistent", path="node_count"
            )
        if self.edge_count != self.inserted_edge_count + self.existing_edge_count:
            raise OperationInputError(
                "edge apply counts are inconsistent", path="edge_count"
            )
        if self.applied != self.inserted_node_count + self.inserted_edge_count:
            raise OperationInputError("applied count is inconsistent", path="applied")
        if self.projection_version != GRAPH_STATE_PROJECTION_VERSION:
            raise OperationInputError(
                f"projection_version must be {GRAPH_STATE_PROJECTION_VERSION}",
                path="projection_version",
            )
        _require_digest(self.projection_digest, "projection_digest")

    def to_json(self) -> dict[str, Any]:
        return {
            "graph_id": self.graph_id,
            "node_count": self.node_count,
            "edge_count": self.edge_count,
            "inserted_node_count": self.inserted_node_count,
            "inserted_edge_count": self.inserted_edge_count,
            "existing_node_count": self.existing_node_count,
            "existing_edge_count": self.existing_edge_count,
            "applied": self.applied,
            "projection_version": self.projection_version,
            "projection_digest": self.projection_digest,
        }

    @classmethod
    def from_json(cls, value: object) -> ApplyRecordsResult:
        if not isinstance(value, Mapping):
            raise OperationInputError("result must be a mapping", path="result")
        unknown = set(value) - _APPLY_RESULT_FIELDS
        if unknown:
            raise OperationInputError(
                f"result has unknown fields: {sorted(unknown)}", path="result"
            )
        missing = _APPLY_RESULT_FIELDS - set(value)
        if missing:
            raise OperationInputError(
                f"result is missing fields: {sorted(missing)}", path="result"
            )
        return cls(
            **{field_name: value[field_name] for field_name in _APPLY_RESULT_FIELDS}
        )


def _require_utf8_text(
    value: object, field_name: str, max_chars: int | None = None
) -> str:
    text = _require_text(value, field_name)
    try:
        text.encode("utf-8")
    except UnicodeEncodeError as exc:
        raise OperationInputError(
            f"{field_name} must be valid UTF-8 text", path=field_name
        ) from exc
    if max_chars is not None and len(text) > max_chars:
        raise OperationInputError(
            f"{field_name} exceeds {max_chars} characters", path=field_name
        )
    return text


def _require_index_analyzer(value: object, field_name: str = "analyzer") -> str:
    text = _require_text(value, field_name)
    if text not in INDEX_ANALYZERS:
        raise OperationInputError(
            f"{field_name} must be one of {list(INDEX_ANALYZERS)}", path=field_name
        )
    return text


def _require_locator(value: object, field_name: str = "raw_locator") -> str:
    text = _require_utf8_text(value, field_name, MAX_INDEX_RAW_LOCATOR_CHARS)
    match = _CHARS_LOCATOR_RE.fullmatch(text)
    if match is None:
        raise OperationInputError(
            f"{field_name} must be chars:START-END", path=field_name
        )
    start, end = int(match.group(1)), int(match.group(2))
    if start < 0 or end <= start:
        raise OperationInputError(
            f"{field_name} must be a non-empty forward span", path=field_name
        )
    return text


def _index_definition(
    *,
    graph_id: str,
    scope: str,
    source_uri: str,
    document_version: str,
    content_sha256: str,
    analyzer: str,
) -> dict[str, Any]:
    return {
        "format": INDEX_DEFINITION_FORMAT,
        "definition_version": INDEX_DEFINITION_VERSION,
        "graph_id": graph_id,
        "scope": scope,
        "source_uri": source_uri,
        "document_version": document_version,
        "content_sha256": content_sha256,
        "analyzer": analyzer,
        "property": INDEX_DOCUMENT_PROPERTY,
    }


def _index_definition_digest(definition: Mapping[str, Any]) -> str:
    return _lossless_sha256_hex(definition, field_name="index_definition")


def _index_derived_names(definition_digest: str) -> tuple[str, str]:
    return (
        f"swe_fts_{definition_digest}",
        f"SweFts_{definition_digest}",
    )


def _index_meta_node_id(graph_id: str, scope: str) -> str:
    return "swe_idx_meta_" + _lossless_sha256_hex(
        {"kind": "meta", "graph_id": graph_id, "scope": scope},
        field_name="index_meta",
    )


def _index_descriptor_properties(
    *,
    definition: Mapping[str, Any],
    definition_digest: str,
    generation: int,
) -> dict[str, Any]:
    index_name, scope_label = _index_derived_names(definition_digest)
    return {
        "format": INDEX_DEFINITION_FORMAT,
        "definition_version": INDEX_DEFINITION_VERSION,
        "graph_id": definition["graph_id"],
        "scope": definition["scope"],
        "source_uri": definition["source_uri"],
        "document_version": definition["document_version"],
        "content_sha256": definition["content_sha256"],
        "analyzer": definition["analyzer"],
        "property": INDEX_DOCUMENT_PROPERTY,
        "definition_digest": definition_digest,
        "index_name": index_name,
        "scope_label": scope_label,
        "generation": generation,
    }


@dataclass(frozen=True, slots=True)
class IndexEnsureInputs:
    """Inputs for ``graph.index_ensure.v1``: one scoped source-version BM25 index."""

    graph_id: str
    scope: str
    source_uri: str
    document_version: str
    content_sha256: str
    analyzer: str = "standard"

    def __post_init__(self) -> None:
        object.__setattr__(
            self,
            "graph_id",
            _require_utf8_text(
                self.graph_id, "graph_id", MAX_INDEX_GRAPH_ID_CHARS
            ),
        )
        object.__setattr__(
            self, "scope", _require_utf8_text(self.scope, "scope", MAX_INDEX_SCOPE_CHARS)
        )
        object.__setattr__(
            self,
            "source_uri",
            _require_utf8_text(
                self.source_uri, "source_uri", MAX_INDEX_SOURCE_URI_CHARS
            ),
        )
        object.__setattr__(
            self,
            "document_version",
            _require_utf8_text(
                self.document_version,
                "document_version",
                MAX_INDEX_DOCUMENT_VERSION_CHARS,
            ),
        )
        object.__setattr__(
            self,
            "content_sha256",
            _require_digest(self.content_sha256, "content_sha256"),
        )
        object.__setattr__(
            self,
            "analyzer",
            _require_index_analyzer(self.analyzer, "analyzer"),
        )

    def to_json(self) -> dict[str, Any]:
        return {
            "graph_id": self.graph_id,
            "scope": self.scope,
            "source_uri": self.source_uri,
            "document_version": self.document_version,
            "content_sha256": self.content_sha256,
            "analyzer": self.analyzer,
        }

    @classmethod
    def from_json(cls, value: object) -> IndexEnsureInputs:
        if not isinstance(value, Mapping):
            raise OperationInputError("inputs must be a mapping", path="inputs")
        unknown = set(value) - _INDEX_ENSURE_INPUT_FIELDS
        if unknown:
            raise OperationInputError(
                f"inputs have unknown fields: {sorted(unknown)}", path="inputs"
            )
        missing = _INDEX_ENSURE_REQUIRED_FIELDS - set(value)
        if missing:
            raise OperationInputError(
                f"inputs are missing fields: {sorted(missing)}", path="inputs"
            )
        return cls(
            graph_id=value["graph_id"],  # type: ignore[arg-type]
            scope=value["scope"],  # type: ignore[arg-type]
            source_uri=value["source_uri"],  # type: ignore[arg-type]
            document_version=value["document_version"],  # type: ignore[arg-type]
            content_sha256=value["content_sha256"],  # type: ignore[arg-type]
            analyzer=value.get("analyzer", "standard"),  # type: ignore[arg-type]
        )


_INDEX_ENSURE_RESULT_FIELDS = frozenset(
    {
        "graph_id",
        "scope",
        "source_uri",
        "document_version",
        "content_sha256",
        "analyzer",
        "property",
        "index_name",
        "scope_label",
        "definition_version",
        "definition_digest",
        "generation",
        "status",
    }
)
_INDEX_ENSURE_STATUSES = frozenset({"created", "existing", "rebuilt"})


@dataclass(frozen=True, slots=True)
class IndexEnsureResult:
    """Bounded receipt of one scoped native BM25 index ensure."""

    graph_id: str
    scope: str
    source_uri: str
    document_version: str
    content_sha256: str
    analyzer: str
    property: str
    index_name: str
    scope_label: str
    definition_version: int
    definition_digest: str
    generation: int
    status: str

    def __post_init__(self) -> None:
        object.__setattr__(
            self,
            "graph_id",
            _require_utf8_text(
                self.graph_id, "graph_id", MAX_INDEX_GRAPH_ID_CHARS
            ),
        )
        object.__setattr__(
            self, "scope", _require_utf8_text(self.scope, "scope", MAX_INDEX_SCOPE_CHARS)
        )
        object.__setattr__(
            self,
            "source_uri",
            _require_utf8_text(
                self.source_uri, "source_uri", MAX_INDEX_SOURCE_URI_CHARS
            ),
        )
        object.__setattr__(
            self,
            "document_version",
            _require_utf8_text(
                self.document_version,
                "document_version",
                MAX_INDEX_DOCUMENT_VERSION_CHARS,
            ),
        )
        object.__setattr__(
            self,
            "content_sha256",
            _require_digest(self.content_sha256, "content_sha256"),
        )
        object.__setattr__(
            self, "analyzer", _require_index_analyzer(self.analyzer, "analyzer")
        )
        if self.property != INDEX_DOCUMENT_PROPERTY:
            raise OperationInputError(
                f"property must be {INDEX_DOCUMENT_PROPERTY!r}", path="property"
            )
        for field_name in ("index_name", "scope_label"):
            text = _require_text(getattr(self, field_name), field_name)
            if not re.fullmatch(r"^[A-Za-z_][A-Za-z0-9_]*$", text):
                raise OperationInputError(
                    f"{field_name} must be an identifier", path=field_name
                )
        if self.definition_version != INDEX_DEFINITION_VERSION:
            raise OperationInputError(
                f"definition_version must be {INDEX_DEFINITION_VERSION}",
                path="definition_version",
            )
        object.__setattr__(
            self,
            "definition_digest",
            _require_digest(self.definition_digest, "definition_digest"),
        )
        _require_int(self.generation, "generation", minimum=1)
        if self.status not in _INDEX_ENSURE_STATUSES:
            raise OperationInputError(
                f"status must be one of {sorted(_INDEX_ENSURE_STATUSES)}",
                path="status",
            )

    def to_json(self) -> dict[str, Any]:
        return {
            "graph_id": self.graph_id,
            "scope": self.scope,
            "source_uri": self.source_uri,
            "document_version": self.document_version,
            "content_sha256": self.content_sha256,
            "analyzer": self.analyzer,
            "property": self.property,
            "index_name": self.index_name,
            "scope_label": self.scope_label,
            "definition_version": self.definition_version,
            "definition_digest": self.definition_digest,
            "generation": self.generation,
            "status": self.status,
        }

    @classmethod
    def from_json(cls, value: object) -> IndexEnsureResult:
        if not isinstance(value, Mapping):
            raise OperationInputError("result must be a mapping", path="result")
        unknown = set(value) - _INDEX_ENSURE_RESULT_FIELDS
        if unknown:
            raise OperationInputError(
                f"result has unknown fields: {sorted(unknown)}", path="result"
            )
        missing = _INDEX_ENSURE_RESULT_FIELDS - set(value)
        if missing:
            raise OperationInputError(
                f"result is missing fields: {sorted(missing)}", path="result"
            )
        return cls(
            **{
                field_name: value[field_name]
                for field_name in _INDEX_ENSURE_RESULT_FIELDS
            }
        )


@dataclass(frozen=True, slots=True)
class IndexDocument:
    """One bound searchable document for ``graph.index_write.v1``."""

    record_id: str
    text: str
    source_uri: str
    document_version: str
    content_sha256: str
    raw_locator: str
    raw_text_sha256: str
    text_sha256: str

    def __post_init__(self) -> None:
        object.__setattr__(
            self,
            "record_id",
            _require_utf8_text(
                self.record_id, "record_id", MAX_INDEX_RECORD_ID_CHARS
            ),
        )
        text = _require_utf8_text(self.text, "text", MAX_INDEX_TEXT_CHARS)
        object.__setattr__(self, "text", text)
        object.__setattr__(
            self,
            "source_uri",
            _require_utf8_text(
                self.source_uri, "source_uri", MAX_INDEX_SOURCE_URI_CHARS
            ),
        )
        object.__setattr__(
            self,
            "document_version",
            _require_utf8_text(
                self.document_version,
                "document_version",
                MAX_INDEX_DOCUMENT_VERSION_CHARS,
            ),
        )
        object.__setattr__(
            self,
            "content_sha256",
            _require_digest(self.content_sha256, "content_sha256"),
        )
        object.__setattr__(
            self, "raw_locator", _require_locator(self.raw_locator, "raw_locator")
        )
        object.__setattr__(
            self,
            "raw_text_sha256",
            _require_digest(self.raw_text_sha256, "raw_text_sha256"),
        )
        object.__setattr__(
            self, "text_sha256", _require_digest(self.text_sha256, "text_sha256")
        )
        actual = hashlib.sha256(text.encode("utf-8")).hexdigest()
        if actual != self.text_sha256:
            raise OperationInputError(
                "text does not match bound text_sha256", path="text_sha256"
            )

    def to_json(self) -> dict[str, Any]:
        return {
            "record_id": self.record_id,
            "text": self.text,
            "source_uri": self.source_uri,
            "document_version": self.document_version,
            "content_sha256": self.content_sha256,
            "raw_locator": self.raw_locator,
            "raw_text_sha256": self.raw_text_sha256,
            "text_sha256": self.text_sha256,
        }

    @classmethod
    def from_json(cls, value: object) -> IndexDocument:
        if isinstance(value, IndexDocument):
            return value
        if not isinstance(value, Mapping) or set(value) != _INDEX_DOCUMENT_FIELDS:
            raise OperationInputError(
                f"a document must have exactly {sorted(_INDEX_DOCUMENT_FIELDS)}",
                path="documents",
            )
        return cls(
            **{field_name: value[field_name] for field_name in _INDEX_DOCUMENT_FIELDS}
        )


_INDEX_WRITE_INPUT_FIELDS = frozenset(
    {"graph_id", "scope", "definition_digest", "generation", "documents"}
)


@dataclass(frozen=True, slots=True)
class IndexWriteInputs:
    """Inputs for ``graph.index_write.v1``: one bound append-only document batch."""

    graph_id: str
    scope: str
    definition_digest: str
    generation: int
    documents: tuple[IndexDocument, ...]

    def __post_init__(self) -> None:
        object.__setattr__(
            self,
            "graph_id",
            _require_utf8_text(
                self.graph_id, "graph_id", MAX_INDEX_GRAPH_ID_CHARS
            ),
        )
        object.__setattr__(
            self, "scope", _require_utf8_text(self.scope, "scope", MAX_INDEX_SCOPE_CHARS)
        )
        object.__setattr__(
            self,
            "definition_digest",
            _require_digest(self.definition_digest, "definition_digest"),
        )
        _require_int(self.generation, "generation", minimum=1)
        raw = self.documents
        if isinstance(raw, (str, bytes, Mapping)) or not isinstance(raw, Sequence):
            raise OperationInputError("documents must be a sequence", path="documents")
        if not raw:
            raise OperationInputError(
                "at least one document is required", path="documents"
            )
        if len(raw) > MAX_INDEX_DOCUMENTS:
            raise OperationInputError(
                f"documents exceed {MAX_INDEX_DOCUMENTS} per batch",
                path="documents",
            )
        documents: list[IndexDocument] = []
        seen: set[str] = set()
        for item in raw:
            document = IndexDocument.from_json(item)
            if document.record_id in seen:
                raise OperationInputError(
                    f"duplicate record_id {document.record_id!r}", path="documents"
                )
            seen.add(document.record_id)
            documents.append(document)
        if sum(len(document.text) for document in documents) > MAX_INDEX_BATCH_TEXT_CHARS:
            raise OperationInputError(
                f"documents total text exceeds {MAX_INDEX_BATCH_TEXT_CHARS} characters",
                path="documents",
            )
        object.__setattr__(self, "documents", tuple(documents))

    def to_json(self) -> dict[str, Any]:
        return {
            "graph_id": self.graph_id,
            "scope": self.scope,
            "definition_digest": self.definition_digest,
            "generation": self.generation,
            "documents": [document.to_json() for document in self.documents],
        }

    @classmethod
    def from_json(cls, value: object) -> IndexWriteInputs:
        if not isinstance(value, Mapping):
            raise OperationInputError("inputs must be a mapping", path="inputs")
        unknown = set(value) - _INDEX_WRITE_INPUT_FIELDS
        if unknown:
            raise OperationInputError(
                f"inputs have unknown fields: {sorted(unknown)}", path="inputs"
            )
        missing = _INDEX_WRITE_INPUT_FIELDS - set(value)
        if missing:
            raise OperationInputError(
                f"inputs are missing fields: {sorted(missing)}", path="inputs"
            )
        raw_documents = value["documents"]
        if isinstance(raw_documents, (str, bytes, Mapping)) or not isinstance(
            raw_documents, Sequence
        ):
            raise OperationInputError("documents must be a list", path="documents")
        return cls(
            graph_id=value["graph_id"],  # type: ignore[arg-type]
            scope=value["scope"],  # type: ignore[arg-type]
            definition_digest=value["definition_digest"],  # type: ignore[arg-type]
            generation=value["generation"],  # type: ignore[arg-type]
            documents=tuple(
                IndexDocument.from_json(item) for item in raw_documents
            ),
        )


_INDEX_WRITE_RESULT_FIELDS = frozenset(
    {
        "graph_id",
        "scope",
        "definition_digest",
        "generation",
        "document_count",
        "inserted_count",
        "existing_count",
        "applied",
    }
)


@dataclass(frozen=True, slots=True)
class IndexWriteResult:
    """Bounded receipt of one append-only bound document write."""

    graph_id: str
    scope: str
    definition_digest: str
    generation: int
    document_count: int
    inserted_count: int
    existing_count: int
    applied: int

    def __post_init__(self) -> None:
        object.__setattr__(
            self,
            "graph_id",
            _require_utf8_text(
                self.graph_id, "graph_id", MAX_INDEX_GRAPH_ID_CHARS
            ),
        )
        object.__setattr__(
            self, "scope", _require_utf8_text(self.scope, "scope", MAX_INDEX_SCOPE_CHARS)
        )
        object.__setattr__(
            self,
            "definition_digest",
            _require_digest(self.definition_digest, "definition_digest"),
        )
        _require_int(self.generation, "generation", minimum=1)
        for name in (
            "document_count",
            "inserted_count",
            "existing_count",
            "applied",
        ):
            _require_int(getattr(self, name), name, minimum=0)
        if self.document_count != self.inserted_count + self.existing_count:
            raise OperationInputError(
                "document counts are inconsistent", path="document_count"
            )
        if self.applied != self.inserted_count:
            raise OperationInputError("applied count is inconsistent", path="applied")

    def to_json(self) -> dict[str, Any]:
        return {
            "graph_id": self.graph_id,
            "scope": self.scope,
            "definition_digest": self.definition_digest,
            "generation": self.generation,
            "document_count": self.document_count,
            "inserted_count": self.inserted_count,
            "existing_count": self.existing_count,
            "applied": self.applied,
        }

    @classmethod
    def from_json(cls, value: object) -> IndexWriteResult:
        if not isinstance(value, Mapping):
            raise OperationInputError("result must be a mapping", path="result")
        unknown = set(value) - _INDEX_WRITE_RESULT_FIELDS
        if unknown:
            raise OperationInputError(
                f"result has unknown fields: {sorted(unknown)}", path="result"
            )
        missing = _INDEX_WRITE_RESULT_FIELDS - set(value)
        if missing:
            raise OperationInputError(
                f"result is missing fields: {sorted(missing)}", path="result"
            )
        return cls(
            **{
                field_name: value[field_name]
                for field_name in _INDEX_WRITE_RESULT_FIELDS
            }
        )


_INDEX_SEARCH_INPUT_FIELDS = frozenset(
    {
        "graph_id",
        "scope",
        "source_uri",
        "document_version",
        "content_sha256",
        "definition_digest",
        "generation",
        "query",
        "limit",
    }
)


@dataclass(frozen=True, slots=True)
class IndexSearchInputs:
    """Inputs for ``graph.index_search.v1``: one bounded scoped BM25 query."""

    graph_id: str
    scope: str
    source_uri: str
    document_version: str
    content_sha256: str
    definition_digest: str
    generation: int
    query: str
    limit: int = 10

    def __post_init__(self) -> None:
        object.__setattr__(
            self,
            "graph_id",
            _require_utf8_text(
                self.graph_id, "graph_id", MAX_INDEX_GRAPH_ID_CHARS
            ),
        )
        object.__setattr__(
            self, "scope", _require_utf8_text(self.scope, "scope", MAX_INDEX_SCOPE_CHARS)
        )
        object.__setattr__(
            self,
            "source_uri",
            _require_utf8_text(
                self.source_uri, "source_uri", MAX_INDEX_SOURCE_URI_CHARS
            ),
        )
        object.__setattr__(
            self,
            "document_version",
            _require_utf8_text(
                self.document_version,
                "document_version",
                MAX_INDEX_DOCUMENT_VERSION_CHARS,
            ),
        )
        object.__setattr__(
            self,
            "content_sha256",
            _require_digest(self.content_sha256, "content_sha256"),
        )
        object.__setattr__(
            self,
            "definition_digest",
            _require_digest(self.definition_digest, "definition_digest"),
        )
        _require_int(self.generation, "generation", minimum=1)
        query = _require_utf8_text(self.query, "query", MAX_INDEX_QUERY_CHARS)
        object.__setattr__(self, "query", query)
        _require_int(self.limit, "limit", minimum=1)
        if self.limit > MAX_INDEX_SEARCH_LIMIT:
            raise OperationInputError(
                f"limit exceeds {MAX_INDEX_SEARCH_LIMIT}", path="limit"
            )

    def to_json(self) -> dict[str, Any]:
        return {
            "graph_id": self.graph_id,
            "scope": self.scope,
            "source_uri": self.source_uri,
            "document_version": self.document_version,
            "content_sha256": self.content_sha256,
            "definition_digest": self.definition_digest,
            "generation": self.generation,
            "query": self.query,
            "limit": self.limit,
        }

    @classmethod
    def from_json(cls, value: object) -> IndexSearchInputs:
        if not isinstance(value, Mapping):
            raise OperationInputError("inputs must be a mapping", path="inputs")
        unknown = set(value) - _INDEX_SEARCH_INPUT_FIELDS
        if unknown:
            raise OperationInputError(
                f"inputs have unknown fields: {sorted(unknown)}", path="inputs"
            )
        missing = {
            "graph_id",
            "scope",
            "source_uri",
            "document_version",
            "content_sha256",
            "definition_digest",
            "generation",
            "query",
        } - set(value)
        if missing:
            raise OperationInputError(
                f"inputs are missing fields: {sorted(missing)}", path="inputs"
            )
        return cls(
            graph_id=value["graph_id"],  # type: ignore[arg-type]
            scope=value["scope"],  # type: ignore[arg-type]
            source_uri=value["source_uri"],  # type: ignore[arg-type]
            document_version=value["document_version"],  # type: ignore[arg-type]
            content_sha256=value["content_sha256"],  # type: ignore[arg-type]
            definition_digest=value["definition_digest"],  # type: ignore[arg-type]
            generation=value["generation"],  # type: ignore[arg-type]
            query=value["query"],  # type: ignore[arg-type]
            limit=value.get("limit", 10),  # type: ignore[arg-type]
        )


_INDEX_SEARCH_HIT_FIELDS = frozenset(
    {
        "record_id",
        "score",
        "source_uri",
        "document_version",
        "content_sha256",
        "raw_locator",
        "raw_text_sha256",
        "text_sha256",
    }
)


@dataclass(frozen=True, slots=True)
class IndexSearchHit:
    """Bounded metadata-only BM25 hit; never contains document text."""

    record_id: str
    score: float
    source_uri: str
    document_version: str
    content_sha256: str
    raw_locator: str
    raw_text_sha256: str
    text_sha256: str

    def __post_init__(self) -> None:
        object.__setattr__(
            self,
            "record_id",
            _require_utf8_text(
                self.record_id, "record_id", MAX_INDEX_RECORD_ID_CHARS
            ),
        )
        if (
            isinstance(self.score, bool)
            or not isinstance(self.score, (int, float))
            or not math.isfinite(self.score)
        ):
            raise OperationInputError("score must be finite", path="score")
        object.__setattr__(self, "score", float(self.score))
        object.__setattr__(
            self,
            "source_uri",
            _require_utf8_text(
                self.source_uri, "source_uri", MAX_INDEX_SOURCE_URI_CHARS
            ),
        )
        object.__setattr__(
            self,
            "document_version",
            _require_utf8_text(
                self.document_version,
                "document_version",
                MAX_INDEX_DOCUMENT_VERSION_CHARS,
            ),
        )
        object.__setattr__(
            self,
            "content_sha256",
            _require_digest(self.content_sha256, "content_sha256"),
        )
        object.__setattr__(
            self, "raw_locator", _require_locator(self.raw_locator, "raw_locator")
        )
        object.__setattr__(
            self,
            "raw_text_sha256",
            _require_digest(self.raw_text_sha256, "raw_text_sha256"),
        )
        object.__setattr__(
            self, "text_sha256", _require_digest(self.text_sha256, "text_sha256")
        )

    def to_json(self) -> dict[str, Any]:
        return {
            "record_id": self.record_id,
            "score": self.score,
            "source_uri": self.source_uri,
            "document_version": self.document_version,
            "content_sha256": self.content_sha256,
            "raw_locator": self.raw_locator,
            "raw_text_sha256": self.raw_text_sha256,
            "text_sha256": self.text_sha256,
        }

    @classmethod
    def from_json(cls, value: object) -> IndexSearchHit:
        if isinstance(value, IndexSearchHit):
            return value
        if not isinstance(value, Mapping) or set(value) != _INDEX_SEARCH_HIT_FIELDS:
            raise OperationInputError(
                f"a hit must have exactly {sorted(_INDEX_SEARCH_HIT_FIELDS)}",
                path="hits",
            )
        return cls(
            **{
                field_name: value[field_name]
                for field_name in _INDEX_SEARCH_HIT_FIELDS
            }
        )


_INDEX_SEARCH_RESULT_FIELDS = frozenset(
    {
        "graph_id",
        "scope",
        "source_uri",
        "document_version",
        "content_sha256",
        "definition_digest",
        "generation",
        "query_sha256",
        "limit",
        "returned",
        "bounded",
        "truncated",
        "empty_result_proves_absence",
        "hits",
    }
)


@dataclass(frozen=True, slots=True)
class IndexSearchResult:
    """Bounded BM25 hit list with explicit, non-exhaustive limitations."""

    graph_id: str
    scope: str
    source_uri: str
    document_version: str
    content_sha256: str
    definition_digest: str
    generation: int
    query_sha256: str
    limit: int
    returned: int
    bounded: bool
    truncated: bool
    empty_result_proves_absence: bool
    hits: tuple[IndexSearchHit, ...]

    def __post_init__(self) -> None:
        object.__setattr__(
            self,
            "graph_id",
            _require_utf8_text(
                self.graph_id, "graph_id", MAX_INDEX_GRAPH_ID_CHARS
            ),
        )
        object.__setattr__(
            self, "scope", _require_utf8_text(self.scope, "scope", MAX_INDEX_SCOPE_CHARS)
        )
        object.__setattr__(
            self,
            "source_uri",
            _require_utf8_text(
                self.source_uri, "source_uri", MAX_INDEX_SOURCE_URI_CHARS
            ),
        )
        object.__setattr__(
            self,
            "document_version",
            _require_utf8_text(
                self.document_version,
                "document_version",
                MAX_INDEX_DOCUMENT_VERSION_CHARS,
            ),
        )
        object.__setattr__(
            self,
            "content_sha256",
            _require_digest(self.content_sha256, "content_sha256"),
        )
        object.__setattr__(
            self,
            "definition_digest",
            _require_digest(self.definition_digest, "definition_digest"),
        )
        _require_int(self.generation, "generation", minimum=1)
        object.__setattr__(
            self, "query_sha256", _require_digest(self.query_sha256, "query_sha256")
        )
        _require_int(self.limit, "limit", minimum=1)
        if self.limit > MAX_INDEX_SEARCH_LIMIT:
            raise OperationInputError(
                f"limit exceeds {MAX_INDEX_SEARCH_LIMIT}", path="limit"
            )
        _require_int(self.returned, "returned", minimum=0)
        if self.returned > self.limit:
            raise OperationInputError(
                "returned exceeds limit", path="returned"
            )
        if self.bounded is not True:
            raise OperationInputError("bounded must be true", path="bounded")
        if not isinstance(self.truncated, bool):
            raise OperationInputError("truncated must be a boolean", path="truncated")
        if self.empty_result_proves_absence is not False:
            raise OperationInputError(
                "empty_result_proves_absence must be false",
                path="empty_result_proves_absence",
            )
        raw_hits = self.hits
        if isinstance(raw_hits, (str, bytes, Mapping)) or not isinstance(
            raw_hits, Sequence
        ):
            raise OperationInputError("hits must be a sequence", path="hits")
        hits = tuple(IndexSearchHit.from_json(item) for item in raw_hits)
        if len(hits) != self.returned:
            raise OperationInputError(
                "returned does not match the hit count", path="returned"
            )
        if list(hits) != sorted(hits, key=lambda item: (-item.score, item.record_id)):
            raise OperationInputError(
                "hits must be ordered by (-score, record_id)", path="hits"
            )
        record_ids = [hit.record_id for hit in hits]
        if len(set(record_ids)) != len(record_ids):
            raise OperationInputError("hits have duplicate record ids", path="hits")
        for hit in hits:
            if (
                hit.source_uri != self.source_uri
                or hit.document_version != self.document_version
                or hit.content_sha256 != self.content_sha256
            ):
                raise OperationInputError(
                    "hit source binding differs from the result binding", path="hits"
                )
        object.__setattr__(self, "hits", hits)

    def to_json(self) -> dict[str, Any]:
        return {
            "graph_id": self.graph_id,
            "scope": self.scope,
            "source_uri": self.source_uri,
            "document_version": self.document_version,
            "content_sha256": self.content_sha256,
            "definition_digest": self.definition_digest,
            "generation": self.generation,
            "query_sha256": self.query_sha256,
            "limit": self.limit,
            "returned": self.returned,
            "bounded": self.bounded,
            "truncated": self.truncated,
            "empty_result_proves_absence": self.empty_result_proves_absence,
            "hits": [hit.to_json() for hit in self.hits],
        }

    @classmethod
    def from_json(cls, value: object) -> IndexSearchResult:
        if not isinstance(value, Mapping):
            raise OperationInputError("result must be a mapping", path="result")
        unknown = set(value) - _INDEX_SEARCH_RESULT_FIELDS
        if unknown:
            raise OperationInputError(
                f"result has unknown fields: {sorted(unknown)}", path="result"
            )
        missing = _INDEX_SEARCH_RESULT_FIELDS - set(value)
        if missing:
            raise OperationInputError(
                f"result is missing fields: {sorted(missing)}", path="result"
            )
        raw_hits = value["hits"]
        if isinstance(raw_hits, (str, bytes, Mapping)) or not isinstance(
            raw_hits, Sequence
        ):
            raise OperationInputError("hits must be a list", path="hits")
        return cls(
            graph_id=value["graph_id"],  # type: ignore[arg-type]
            scope=value["scope"],  # type: ignore[arg-type]
            source_uri=value["source_uri"],  # type: ignore[arg-type]
            document_version=value["document_version"],  # type: ignore[arg-type]
            content_sha256=value["content_sha256"],  # type: ignore[arg-type]
            definition_digest=value["definition_digest"],  # type: ignore[arg-type]
            generation=value["generation"],  # type: ignore[arg-type]
            query_sha256=value["query_sha256"],  # type: ignore[arg-type]
            limit=value["limit"],  # type: ignore[arg-type]
            returned=value["returned"],  # type: ignore[arg-type]
            bounded=value["bounded"],  # type: ignore[arg-type]
            truncated=value["truncated"],  # type: ignore[arg-type]
            empty_result_proves_absence=value["empty_result_proves_absence"],  # type: ignore[arg-type]
            hits=tuple(IndexSearchHit.from_json(item) for item in raw_hits),
        )


_PUBLISH_INPUT_FIELDS = frozenset({"graph_id", "nodes", "edges"})
_PUBLISH_NODE_FIELDS = frozenset({"label", "key", "properties"})
_PUBLISH_EDGE_FIELDS = frozenset(
    {"from_label", "from_key", "to_label", "to_key", "label", "properties"}
)


def _publish_node_from_json(value: object) -> PublishNodeRecord:
    if isinstance(value, PublishNodeRecord):
        return value
    if not isinstance(value, Mapping) or set(value) != _PUBLISH_NODE_FIELDS:
        raise OperationInputError("node has invalid fields", path="nodes")
    properties = value.get("properties")
    if not isinstance(properties, Mapping):
        raise OperationInputError("properties must be a mapping", path="nodes")
    normalized = _require_json(dict(properties), "nodes.properties")
    try:
        return PublishNodeRecord(
            label=value.get("label"),  # type: ignore[arg-type]
            key=value.get("key"),  # type: ignore[arg-type]
            properties=normalized,
        )
    except GraphBoundaryError as exc:
        raise OperationInputError(str(exc), path="nodes") from exc


def _publish_edge_from_json(value: object) -> PublishEdgeRecord:
    if isinstance(value, PublishEdgeRecord):
        return value
    if not isinstance(value, Mapping) or set(value) != _PUBLISH_EDGE_FIELDS:
        raise OperationInputError("edge has invalid fields", path="edges")
    properties = value.get("properties")
    if not isinstance(properties, Mapping):
        raise OperationInputError("properties must be a mapping", path="edges")
    normalized = _require_json(dict(properties), "edges.properties")
    try:
        return PublishEdgeRecord(
            from_label=value.get("from_label"),  # type: ignore[arg-type]
            from_key=value.get("from_key"),  # type: ignore[arg-type]
            to_label=value.get("to_label"),  # type: ignore[arg-type]
            to_key=value.get("to_key"),  # type: ignore[arg-type]
            label=value.get("label"),  # type: ignore[arg-type]
            properties=normalized,
        )
    except GraphBoundaryError as exc:
        raise OperationInputError(str(exc), path="edges") from exc


@dataclass(frozen=True, slots=True)
class PublishRecordsInputs:
    """Inputs for ``graph.publish_records.v1``: one exact record batch."""

    graph_id: str
    nodes: tuple[PublishNodeRecord, ...]
    edges: tuple[PublishEdgeRecord, ...]

    def __post_init__(self) -> None:
        object.__setattr__(
            self, "graph_id", _require_text(self.graph_id, "graph_id")
        )
        raw_nodes = self.nodes
        if isinstance(raw_nodes, (str, bytes, Mapping)) or not isinstance(
            raw_nodes, Sequence
        ):
            raise OperationInputError("nodes must be a sequence", path="nodes")
        raw_edges = self.edges
        if isinstance(raw_edges, (str, bytes, Mapping)) or not isinstance(
            raw_edges, Sequence
        ):
            raise OperationInputError("edges must be a sequence", path="edges")
        nodes = tuple(_publish_node_from_json(item) for item in raw_nodes)
        edges = tuple(_publish_edge_from_json(item) for item in raw_edges)
        try:
            digest = publish_records_digest(self.graph_id, nodes, edges)
            PublishRecordsRequest(self.graph_id, nodes, edges, digest)
        except GraphBoundaryError as exc:
            raise OperationInputError(str(exc), path="nodes") from exc
        object.__setattr__(self, "nodes", nodes)
        object.__setattr__(self, "edges", edges)

    @property
    def content_digest(self) -> str:
        return publish_records_digest(self.graph_id, self.nodes, self.edges)

    def to_json(self) -> dict[str, Any]:
        return {
            "graph_id": self.graph_id,
            "nodes": [node.to_json() for node in self.nodes],
            "edges": [edge.to_json() for edge in self.edges],
        }

    @classmethod
    def from_json(cls, value: object) -> PublishRecordsInputs:
        if not isinstance(value, Mapping):
            raise OperationInputError("inputs must be a mapping", path="inputs")
        unknown = set(value) - _PUBLISH_INPUT_FIELDS
        if unknown:
            raise OperationInputError(
                f"inputs have unknown fields: {sorted(unknown)}", path="inputs"
            )
        missing = _PUBLISH_INPUT_FIELDS - set(value)
        if missing:
            raise OperationInputError(
                f"inputs are missing fields: {sorted(missing)}", path="inputs"
            )
        raw_nodes = value["nodes"]
        raw_edges = value["edges"]
        if isinstance(raw_nodes, (str, bytes, Mapping)) or not isinstance(
            raw_nodes, Sequence
        ):
            raise OperationInputError("nodes must be a list", path="nodes")
        if isinstance(raw_edges, (str, bytes, Mapping)) or not isinstance(
            raw_edges, Sequence
        ):
            raise OperationInputError("edges must be a list", path="edges")
        return cls(
            graph_id=value["graph_id"],  # type: ignore[arg-type]
            nodes=tuple(_publish_node_from_json(item) for item in raw_nodes),
            edges=tuple(_publish_edge_from_json(item) for item in raw_edges),
        )


@dataclass(frozen=True, slots=True)
class PublishRecordsResult:
    """Bounded receipt of one atomic compare-and-insert publication."""

    graph_id: str
    content_digest: str
    readback_digest: str
    node_count: int
    edge_count: int
    inserted_node_count: int
    inserted_edge_count: int
    reused_node_count: int
    reused_edge_count: int

    def __post_init__(self) -> None:
        object.__setattr__(
            self, "graph_id", _require_text(self.graph_id, "graph_id")
        )
        _require_digest(self.content_digest, "content_digest")
        _require_digest(self.readback_digest, "readback_digest")
        if self.readback_digest != self.content_digest:
            raise OperationInputError(
                "readback digest does not match publication content digest",
                path="readback_digest",
            )
        for name in (
            "node_count",
            "edge_count",
            "inserted_node_count",
            "inserted_edge_count",
            "reused_node_count",
            "reused_edge_count",
        ):
            _require_int(getattr(self, name), name, minimum=0)
        if self.inserted_node_count + self.reused_node_count != self.node_count:
            raise OperationInputError(
                "node publication counts are inconsistent", path="node_count"
            )
        if self.inserted_edge_count + self.reused_edge_count != self.edge_count:
            raise OperationInputError(
                "edge publication counts are inconsistent", path="edge_count"
            )

    def to_json(self) -> dict[str, Any]:
        return {
            "graph_id": self.graph_id,
            "content_digest": self.content_digest,
            "readback_digest": self.readback_digest,
            "node_count": self.node_count,
            "edge_count": self.edge_count,
            "inserted_node_count": self.inserted_node_count,
            "inserted_edge_count": self.inserted_edge_count,
            "reused_node_count": self.reused_node_count,
            "reused_edge_count": self.reused_edge_count,
        }

    @classmethod
    def from_json(cls, value: object) -> PublishRecordsResult:
        fields = {
            "graph_id",
            "content_digest",
            "readback_digest",
            "node_count",
            "edge_count",
            "inserted_node_count",
            "inserted_edge_count",
            "reused_node_count",
            "reused_edge_count",
        }
        if not isinstance(value, Mapping):
            raise OperationInputError("result must be a mapping", path="result")
        unknown = set(value) - fields
        if unknown:
            raise OperationInputError(
                f"result has unknown fields: {sorted(unknown)}", path="result"
            )
        missing = fields - set(value)
        if missing:
            raise OperationInputError(
                f"result is missing fields: {sorted(missing)}", path="result"
            )
        return cls(
            graph_id=value["graph_id"],  # type: ignore[arg-type]
            content_digest=value["content_digest"],  # type: ignore[arg-type]
            readback_digest=value["readback_digest"],  # type: ignore[arg-type]
            node_count=value["node_count"],  # type: ignore[arg-type]
            edge_count=value["edge_count"],  # type: ignore[arg-type]
            inserted_node_count=value["inserted_node_count"],  # type: ignore[arg-type]
            inserted_edge_count=value["inserted_edge_count"],  # type: ignore[arg-type]
            reused_node_count=value["reused_node_count"],  # type: ignore[arg-type]
            reused_edge_count=value["reused_edge_count"],  # type: ignore[arg-type]
        )


@dataclass(frozen=True, slots=True)
class MergeBasis:
    """One persisted state envelope offered to a merge, with its digest."""

    digest: str
    artifact: Mapping[str, Any]

    def __post_init__(self) -> None:
        object.__setattr__(self, "digest", _require_digest(self.digest, "bases.digest"))
        if not isinstance(self.artifact, Mapping):
            raise OperationInputError(
                "bases.artifact must be a mapping", path="bases.artifact"
            )
        _require_json(dict(self.artifact), "bases.artifact")
        object.__setattr__(
            self, "artifact", _freeze_mapping(dict(self.artifact), "bases.artifact")
        )

    def to_json(self) -> dict[str, Any]:
        return {"digest": self.digest, "artifact": thaw_json(self.artifact)}

    @classmethod
    def from_json(cls, value: object) -> MergeBasis:
        if not isinstance(value, Mapping):
            raise OperationInputError(
                "a merge basis must be a mapping", path="bases"
            )
        unknown = set(value) - _BASIS_FIELDS
        if unknown:
            raise OperationInputError(
                f"a merge basis has unknown fields: {sorted(unknown)}", path="bases"
            )
        missing = _BASIS_FIELDS - set(value)
        if missing:
            raise OperationInputError(
                f"a merge basis is missing fields: {sorted(missing)}", path="bases"
            )
        return cls(
            digest=value["digest"],  # type: ignore[arg-type]
            artifact=value["artifact"],  # type: ignore[arg-type]
        )


_DEFAULT_MERGE_POLICY: Mapping[str, Any] = MappingProxyType(
    {"declarative": True, "current_version_precedence": False}
)


@dataclass(frozen=True, slots=True)
class MergeCollectionsInputs:
    """Inputs for ``graph.merge_collections.v1``.

    ``bases`` are persisted state envelopes.  ``policy`` is declarative only:
    ``current_version_precedence`` selects last-basis-wins for a conflicting
    record id; without it the lexicographically smallest base digest wins, so
    the merge is independent of basis order.
    """

    graph_id: str
    bases: tuple[MergeBasis, ...]
    question_id: str | None = None
    need_id: str | None = None
    policy: Mapping[str, Any] = field(default_factory=lambda: _DEFAULT_MERGE_POLICY)

    def __post_init__(self) -> None:
        object.__setattr__(
            self, "graph_id", _require_text(self.graph_id, "graph_id")
        )
        bases = tuple(self.bases)
        if not bases:
            raise OperationInputError(
                "bases must contain at least one basis", path="bases"
            )
        for basis in bases:
            if not isinstance(basis, MergeBasis):
                raise OperationInputError(
                    "bases must contain MergeBasis values", path="bases"
                )
        object.__setattr__(self, "bases", bases)
        if self.question_id is not None:
            object.__setattr__(
                self, "question_id", _require_text(self.question_id, "question_id")
            )
        if self.need_id is not None:
            object.__setattr__(
                self, "need_id", _require_text(self.need_id, "need_id")
            )
        if not isinstance(self.policy, Mapping):
            raise OperationInputError("policy must be a mapping", path="policy")
        unknown = set(self.policy) - _POLICY_FIELDS
        if unknown:
            raise OperationInputError(
                f"policy has unknown fields: {sorted(unknown)}", path="policy"
            )
        for key in ("declarative", "current_version_precedence"):
            if key in self.policy and not isinstance(self.policy[key], bool):
                raise OperationInputError(
                    f"policy.{key} must be a boolean", path=f"policy.{key}"
                )
        object.__setattr__(
            self, "policy", _freeze_mapping(dict(self.policy), "policy")
        )

    def to_json(self) -> dict[str, Any]:
        return {
            "graph_id": self.graph_id,
            "question_id": self.question_id,
            "need_id": self.need_id,
            "policy": thaw_json(self.policy),
            "bases": [basis.to_json() for basis in self.bases],
        }

    @classmethod
    def from_json(cls, value: object) -> MergeCollectionsInputs:
        if not isinstance(value, Mapping):
            raise OperationInputError("inputs must be a mapping", path="inputs")
        unknown = set(value) - _MERGE_INPUT_FIELDS
        if unknown:
            raise OperationInputError(
                f"inputs have unknown fields: {sorted(unknown)}", path="inputs"
            )
        missing = {"graph_id", "bases"} - set(value)
        if missing:
            raise OperationInputError(
                f"inputs are missing fields: {sorted(missing)}", path="inputs"
            )
        bases = _require_rows(value["bases"], "bases")
        return cls(
            graph_id=value["graph_id"],  # type: ignore[arg-type]
            bases=tuple(MergeBasis.from_json(item) for item in bases),
            question_id=value.get("question_id"),  # type: ignore[arg-type]
            need_id=value.get("need_id"),  # type: ignore[arg-type]
            policy=value.get("policy", _DEFAULT_MERGE_POLICY),  # type: ignore[arg-type]
        )


@dataclass(frozen=True, slots=True)
class PersistStateResult:
    """Versioned state envelope plus its canonical content digest."""

    graph_id: str
    digest: str
    artifact: Mapping[str, Any]
    node_count: int
    edge_count: int
    state_version: int = STATE_VERSION

    def __post_init__(self) -> None:
        object.__setattr__(
            self, "graph_id", _require_text(self.graph_id, "graph_id")
        )
        object.__setattr__(self, "digest", _require_digest(self.digest, "digest"))
        if not isinstance(self.artifact, Mapping):
            raise OperationInputError("artifact must be a mapping", path="artifact")
        # The artifact is returned to the host and must be JSON-serializable
        # as-is (the host writes it into its own durable record), so it keeps
        # plain dict/list shapes rather than frozen proxies.
        _require_json(dict(self.artifact), "artifact")
        object.__setattr__(self, "artifact", thaw_json(dict(self.artifact)))
        _require_int(self.node_count, "node_count", minimum=0)
        _require_int(self.edge_count, "edge_count", minimum=0)
        if self.state_version != STATE_VERSION:
            raise OperationInputError(
                f"state_version must be {STATE_VERSION}", path="state_version"
            )

    def to_json(self) -> dict[str, Any]:
        return {
            "graph_id": self.graph_id,
            "digest": self.digest,
            "artifact": thaw_json(self.artifact),
            "node_count": self.node_count,
            "edge_count": self.edge_count,
            "state_version": self.state_version,
        }

    @classmethod
    def from_json(cls, value: object) -> PersistStateResult:
        fields = {
            "graph_id",
            "digest",
            "artifact",
            "node_count",
            "edge_count",
            "state_version",
        }
        if not isinstance(value, Mapping):
            raise OperationInputError("result must be a mapping", path="result")
        unknown = set(value) - fields
        if unknown:
            raise OperationInputError(
                f"result has unknown fields: {sorted(unknown)}", path="result"
            )
        missing = fields - set(value)
        if missing:
            raise OperationInputError(
                f"result is missing fields: {sorted(missing)}", path="result"
            )
        return cls(
            graph_id=value["graph_id"],  # type: ignore[arg-type]
            digest=value["digest"],  # type: ignore[arg-type]
            artifact=value["artifact"],  # type: ignore[arg-type]
            node_count=value["node_count"],  # type: ignore[arg-type]
            edge_count=value["edge_count"],  # type: ignore[arg-type]
            state_version=value["state_version"],  # type: ignore[arg-type]
        )


@dataclass(frozen=True, slots=True)
class RestoreStateResult:
    """Content digest and applied count of a restore."""

    graph_id: str
    digest: str
    applied: int
    node_count: int
    edge_count: int
    backend: str = "A2"

    def __post_init__(self) -> None:
        object.__setattr__(
            self, "graph_id", _require_text(self.graph_id, "graph_id")
        )
        object.__setattr__(self, "digest", _require_digest(self.digest, "digest"))
        _require_int(self.applied, "applied", minimum=0)
        _require_int(self.node_count, "node_count", minimum=0)
        _require_int(self.edge_count, "edge_count", minimum=0)
        object.__setattr__(
            self, "backend", _require_text(self.backend, "backend")
        )

    def to_json(self) -> dict[str, Any]:
        return {
            "graph_id": self.graph_id,
            "digest": self.digest,
            "applied": self.applied,
            "node_count": self.node_count,
            "edge_count": self.edge_count,
            "backend": self.backend,
        }

    @classmethod
    def from_json(cls, value: object) -> RestoreStateResult:
        fields = {
            "graph_id",
            "digest",
            "applied",
            "node_count",
            "edge_count",
            "backend",
        }
        if not isinstance(value, Mapping):
            raise OperationInputError("result must be a mapping", path="result")
        unknown = set(value) - fields
        if unknown:
            raise OperationInputError(
                f"result has unknown fields: {sorted(unknown)}", path="result"
            )
        missing = fields - set(value)
        if missing:
            raise OperationInputError(
                f"result is missing fields: {sorted(missing)}", path="result"
            )
        return cls(
            graph_id=value["graph_id"],  # type: ignore[arg-type]
            digest=value["digest"],  # type: ignore[arg-type]
            applied=value["applied"],  # type: ignore[arg-type]
            node_count=value["node_count"],  # type: ignore[arg-type]
            edge_count=value["edge_count"],  # type: ignore[arg-type]
            backend=value["backend"],  # type: ignore[arg-type]
        )


@dataclass(frozen=True, slots=True)
class PersistStateV2Result:
    """Reference to one persisted canonical artifact; never the artifact payload."""

    graph_id: str
    reference: GraphStateArtifactReference
    node_count: int
    edge_count: int
    state_version: int = STATE_VERSION

    def __post_init__(self) -> None:
        object.__setattr__(
            self, "graph_id", _require_text(self.graph_id, "graph_id")
        )
        reference = self.reference
        if isinstance(reference, Mapping):
            reference = GraphStateArtifactReference.from_json(reference)
        if not isinstance(reference, GraphStateArtifactReference):
            raise OperationInputError(
                "reference must be a GraphStateArtifactReference or mapping",
                path="reference",
            )
        if reference.graph_id != self.graph_id:
            raise OperationInputError(
                "reference graph does not match the persisted graph",
                path="reference.graph_id",
            )
        object.__setattr__(self, "reference", reference)
        _require_int(self.node_count, "node_count", minimum=0)
        _require_int(self.edge_count, "edge_count", minimum=0)
        if self.state_version != STATE_VERSION:
            raise OperationInputError(
                f"state_version must be {STATE_VERSION}", path="state_version"
            )

    @property
    def digest(self) -> str:
        return self.reference.digest

    def to_json(self) -> dict[str, Any]:
        return {
            "graph_id": self.graph_id,
            "reference": self.reference.to_json(),
            "node_count": self.node_count,
            "edge_count": self.edge_count,
            "state_version": self.state_version,
        }

    @classmethod
    def from_json(cls, value: object) -> PersistStateV2Result:
        fields = {
            "graph_id",
            "reference",
            "node_count",
            "edge_count",
            "state_version",
        }
        if not isinstance(value, Mapping):
            raise OperationInputError("result must be a mapping", path="result")
        unknown = set(value) - fields
        if unknown:
            raise OperationInputError(
                f"result has unknown fields: {sorted(unknown)}", path="result"
            )
        missing = fields - set(value)
        if missing:
            raise OperationInputError(
                f"result is missing fields: {sorted(missing)}", path="result"
            )
        return cls(
            graph_id=value["graph_id"],  # type: ignore[arg-type]
            reference=GraphStateArtifactReference.from_json(value["reference"]),
            node_count=value["node_count"],  # type: ignore[arg-type]
            edge_count=value["edge_count"],  # type: ignore[arg-type]
            state_version=value["state_version"],  # type: ignore[arg-type]
        )


@dataclass(frozen=True, slots=True)
class RestoreStateV2Result:
    """Destination graph, source reference and applied restore counts."""

    graph_id: str
    reference: GraphStateArtifactReference
    applied: int
    node_count: int
    edge_count: int
    backend: str = "A2"

    def __post_init__(self) -> None:
        object.__setattr__(
            self, "graph_id", _require_text(self.graph_id, "graph_id")
        )
        reference = self.reference
        if isinstance(reference, Mapping):
            reference = GraphStateArtifactReference.from_json(reference)
        if not isinstance(reference, GraphStateArtifactReference):
            raise OperationInputError(
                "reference must be a GraphStateArtifactReference or mapping",
                path="reference",
            )
        object.__setattr__(self, "reference", reference)
        _require_int(self.applied, "applied", minimum=0)
        _require_int(self.node_count, "node_count", minimum=0)
        _require_int(self.edge_count, "edge_count", minimum=0)
        object.__setattr__(
            self, "backend", _require_text(self.backend, "backend")
        )

    @property
    def digest(self) -> str:
        return self.reference.digest

    def to_json(self) -> dict[str, Any]:
        return {
            "graph_id": self.graph_id,
            "reference": self.reference.to_json(),
            "applied": self.applied,
            "node_count": self.node_count,
            "edge_count": self.edge_count,
            "backend": self.backend,
        }

    @classmethod
    def from_json(cls, value: object) -> RestoreStateV2Result:
        fields = {
            "graph_id",
            "reference",
            "applied",
            "node_count",
            "edge_count",
            "backend",
        }
        if not isinstance(value, Mapping):
            raise OperationInputError("result must be a mapping", path="result")
        unknown = set(value) - fields
        if unknown:
            raise OperationInputError(
                f"result has unknown fields: {sorted(unknown)}", path="result"
            )
        missing = fields - set(value)
        if missing:
            raise OperationInputError(
                f"result is missing fields: {sorted(missing)}", path="result"
            )
        return cls(
            graph_id=value["graph_id"],  # type: ignore[arg-type]
            reference=GraphStateArtifactReference.from_json(value["reference"]),
            applied=value["applied"],  # type: ignore[arg-type]
            node_count=value["node_count"],  # type: ignore[arg-type]
            edge_count=value["edge_count"],  # type: ignore[arg-type]
            backend=value["backend"],  # type: ignore[arg-type]
        )


@dataclass(frozen=True, slots=True)
class MergeCollectionsResult:
    """Deterministic merged content digest and counts."""

    graph_id: str
    digest: str
    node_count: int
    edge_count: int
    applied: int
    merged_from: tuple[str, ...]

    def __post_init__(self) -> None:
        object.__setattr__(
            self, "graph_id", _require_text(self.graph_id, "graph_id")
        )
        object.__setattr__(self, "digest", _require_digest(self.digest, "digest"))
        _require_int(self.node_count, "node_count", minimum=0)
        _require_int(self.edge_count, "edge_count", minimum=0)
        _require_int(self.applied, "applied", minimum=0)
        object.__setattr__(self, "merged_from", tuple(self.merged_from))
        for digest in self.merged_from:
            _require_digest(digest, "merged_from")

    def to_json(self) -> dict[str, Any]:
        return {
            "graph_id": self.graph_id,
            "digest": self.digest,
            "node_count": self.node_count,
            "edge_count": self.edge_count,
            "applied": self.applied,
            "merged_from": list(self.merged_from),
        }

    @classmethod
    def from_json(cls, value: object) -> MergeCollectionsResult:
        fields = {
            "graph_id",
            "digest",
            "node_count",
            "edge_count",
            "applied",
            "merged_from",
        }
        if not isinstance(value, Mapping):
            raise OperationInputError("result must be a mapping", path="result")
        unknown = set(value) - fields
        if unknown:
            raise OperationInputError(
                f"result has unknown fields: {sorted(unknown)}", path="result"
            )
        missing = fields - set(value)
        if missing:
            raise OperationInputError(
                f"result is missing fields: {sorted(missing)}", path="result"
            )
        merged_from = _require_rows(value["merged_from"], "merged_from")
        return cls(
            graph_id=value["graph_id"],  # type: ignore[arg-type]
            digest=value["digest"],  # type: ignore[arg-type]
            node_count=value["node_count"],  # type: ignore[arg-type]
            edge_count=value["edge_count"],  # type: ignore[arg-type]
            applied=value["applied"],  # type: ignore[arg-type]
            merged_from=tuple(merged_from),
        )


def _state_node_dict(node: NodeRecord) -> dict[str, Any]:
    return {
        "id": node.node_id,
        "kinds": list(node.kinds),
        "properties": canonicalize(dict(node.properties)),
    }


def _state_edge_dict(edge: EdgeRecord) -> dict[str, Any]:
    return {
        "id": edge.edge_id,
        "source": edge.source_id,
        "target": edge.target_id,
        "kind": edge.kind,
        "properties": canonicalize(dict(edge.properties)),
    }


def _state_content(
    nodes: Sequence[NodeRecord], edges: Sequence[EdgeRecord]
) -> dict[str, Any]:
    return {
        "nodes": sorted((_state_node_dict(node) for node in nodes), key=lambda d: d["id"]),
        "edges": sorted((_state_edge_dict(edge) for edge in edges), key=lambda d: d["id"]),
    }


def _state_digest(
    nodes: Sequence[NodeRecord], edges: Sequence[EdgeRecord]
) -> str:
    """Canonical content digest: sha256 over the sorted nodes+edges only.

    The graph id is deliberately excluded so the same records digest identically
    wherever they are restored (persist and restore agree; merge is stable).
    """

    return sha256_hex(_state_content(nodes, edges))


def _state_artifact(
    graph_id: str, nodes: Sequence[NodeRecord], edges: Sequence[EdgeRecord]
) -> dict[str, Any]:
    content = _state_content(nodes, edges)
    return {
        "format": STATE_FORMAT,
        "version": STATE_VERSION,
        "graph_id": graph_id,
        "digest": sha256_hex(content),
        "nodes": content["nodes"],
        "edges": content["edges"],
    }


def _raw_json_value(value: object, field_name: str) -> Any:
    """Copy a JSON value without NFC/CR/LF string normalization.

    v2 artifact bytes preserve graph, node and edge identities, kinds and
    property values exactly. The v1 content digest formula is unchanged.
    """

    if value is None or isinstance(value, bool):
        return value
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        if not math.isfinite(value):
            raise OperationInputError(
                f"{field_name} must contain only finite numbers", path=field_name
            )
        return value
    if isinstance(value, str):
        return value
    if isinstance(value, Mapping):
        copied: dict[str, Any] = {}
        for key, item in value.items():
            if not isinstance(key, str):
                raise OperationInputError(
                    f"{field_name} keys must be strings", path=field_name
                )
            copied[key] = _raw_json_value(item, field_name)
        return copied
    if isinstance(value, (list, tuple)):
        return [_raw_json_value(item, field_name) for item in value]
    raise OperationInputError(
        f"{field_name} has unsupported type {type(value).__name__}",
        path=field_name,
    )


def _lossless_json_bytes(value: object, field_name: str = "artifact") -> bytes:
    """Deterministic lossless JSON bytes for v2 artifacts and v2 identity.

    Key order and separators are deterministic, but strings are never NFC or
    CR/LF normalized. This intentionally differs from canonical_json_bytes for
    stored artifact bytes and v2 input/idempotency identity while
    artifact["digest"] keeps the unchanged v1 content digest formula.
    """

    try:
        copied = _raw_json_value(value, field_name)
        text = json.dumps(
            copied,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False,
        )
        return text.encode("utf-8")
    except OperationInputError:
        raise
    except Exception as exc:  # noqa: BLE001 - serialization fails closed
        raise OperationInputError(
            f"{field_name} is not deterministic lossless JSON: {exc}",
            path=field_name,
        ) from exc


def _lossless_sha256_hex(value: object, *, field_name: str) -> str:
    return hashlib.sha256(
        _lossless_json_bytes(value, field_name)
    ).hexdigest()


def _raw_state_node_dict(node: NodeRecord) -> dict[str, Any]:
    return {
        "id": node.node_id,
        "kinds": list(node.kinds),
        "properties": _raw_json_value(dict(node.properties), "artifact.nodes.properties"),
    }


def _raw_state_edge_dict(edge: EdgeRecord) -> dict[str, Any]:
    return {
        "id": edge.edge_id,
        "source": edge.source_id,
        "target": edge.target_id,
        "kind": edge.kind,
        "properties": _raw_json_value(dict(edge.properties), "artifact.edges.properties"),
    }


def _state_artifact_lossless(
    graph_id: str, nodes: Sequence[NodeRecord], edges: Sequence[EdgeRecord]
) -> dict[str, Any]:
    node_rows = sorted((_raw_state_node_dict(node) for node in nodes), key=lambda d: d["id"])
    edge_rows = sorted((_raw_state_edge_dict(edge) for edge in edges), key=lambda d: d["id"])
    return {
        "format": STATE_FORMAT,
        "version": STATE_VERSION,
        "graph_id": graph_id,
        "digest": _state_digest(nodes, edges),
        "nodes": node_rows,
        "edges": edge_rows,
    }


def _state_node_from_json(value: object) -> NodeRecord:
    if not isinstance(value, Mapping):
        raise OperationInputError(
            "an artifact node must be a mapping", path="artifact.nodes"
        )
    unknown = set(value) - _STATE_NODE_FIELDS
    if unknown:
        raise OperationInputError(
            f"an artifact node has unknown fields: {sorted(unknown)}",
            path="artifact.nodes",
        )
    missing = _STATE_NODE_FIELDS - set(value)
    if missing:
        raise OperationInputError(
            f"an artifact node is missing fields: {sorted(missing)}",
            path="artifact.nodes",
        )
    kinds = _require_rows(value["kinds"], "artifact.nodes.kinds")
    if not isinstance(value["properties"], Mapping):
        raise OperationInputError(
            "artifact node properties must be a mapping", path="artifact.nodes"
        )
    return NodeRecord(
        node_id=value["id"],  # type: ignore[arg-type]
        kinds=tuple(kinds),
        properties=_require_json(dict(value["properties"]), "artifact.nodes.properties"),
    )


def _state_edge_from_json(value: object) -> EdgeRecord:
    if not isinstance(value, Mapping):
        raise OperationInputError(
            "an artifact edge must be a mapping", path="artifact.edges"
        )
    unknown = set(value) - _STATE_EDGE_FIELDS
    if unknown:
        raise OperationInputError(
            f"an artifact edge has unknown fields: {sorted(unknown)}",
            path="artifact.edges",
        )
    missing = _STATE_EDGE_FIELDS - set(value)
    if missing:
        raise OperationInputError(
            f"an artifact edge is missing fields: {sorted(missing)}",
            path="artifact.edges",
        )
    if not isinstance(value["properties"], Mapping):
        raise OperationInputError(
            "artifact edge properties must be a mapping", path="artifact.edges"
        )
    return EdgeRecord(
        edge_id=value["id"],  # type: ignore[arg-type]
        source_id=value["source"],  # type: ignore[arg-type]
        target_id=value["target"],  # type: ignore[arg-type]
        kind=value["kind"],  # type: ignore[arg-type]
        properties=_require_json(dict(value["properties"]), "artifact.edges.properties"),
    )


def _raw_state_node_key(node: NodeRecord) -> bytes:
    return _lossless_json_bytes(_raw_state_node_dict(node), field_name="node")


def _raw_state_edge_key(edge: EdgeRecord) -> bytes:
    return _lossless_json_bytes(_raw_state_edge_dict(edge), field_name="edge")


def _source_membership_digest(
    nodes: Sequence[NodeRecord], edges: Sequence[EdgeRecord]
) -> str:
    payload = {
        "nodes": sorted(node.node_id for node in nodes),
        "edges": sorted(edge.edge_id for edge in edges),
    }
    return _lossless_sha256_hex(payload, field_name="sources.membership_digest")


async def _read_verified_state_artifact(
    store: ArtifactStore, reference: GraphStateArtifactReference
) -> tuple[tuple[NodeRecord, ...], tuple[EdgeRecord, ...]]:
    """Read one exact reference and verify bytes, identity and content."""

    try:
        raw = await store.get(reference.artifact_sha256)
    except Exception as exc:  # noqa: BLE001 - store errors fail closed
        raise OperationArtifactError(
            f"artifact_store failed to read {reference.artifact_sha256}: {exc}",
            path="artifact_store",
            cause="artifact_store_error",
        ) from exc
    if raw is None:
        raise OperationArtifactError(
            f"artifact_missing: {reference.artifact_sha256} is not in the store",
            path="reference",
            cause="artifact_missing",
        )
    if not isinstance(raw, (bytes, bytearray)):
        raise OperationArtifactError(
            "artifact store returned a non-bytes payload",
            path="reference",
            cause="artifact_malformed",
        )
    data = bytes(raw)
    if (
        len(data) != reference.size_bytes
        or hashlib.sha256(data).hexdigest() != reference.artifact_sha256
    ):
        raise OperationArtifactError(
            "stored artifact bytes do not match the reference",
            path="reference",
            cause="artifact_tampered",
        )
    try:
        decoded = data.decode("utf-8")
        artifact = json.loads(decoded)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise OperationArtifactError(
            "stored artifact is not valid JSON",
            path="reference",
            cause="artifact_malformed",
        ) from exc
    if not isinstance(artifact, Mapping):
        raise OperationArtifactError(
            "stored artifact is not a JSON object",
            path="reference",
            cause="artifact_malformed",
        )
    try:
        canonical = _lossless_json_bytes(dict(artifact))
    except OperationInputError as exc:
        raise OperationArtifactError(
            f"stored artifact is not deterministic lossless JSON: {exc}",
            path="reference",
            cause="artifact_malformed",
        ) from exc
    if canonical != data:
        raise OperationArtifactError(
            "stored artifact bytes are not deterministic lossless JSON",
            path="reference",
            cause="artifact_malformed",
        )
    if (
        artifact.get("format") != reference.format
        or artifact.get("version") != reference.version
        or artifact.get("graph_id") != reference.graph_id
        or artifact.get("digest") != reference.digest
    ):
        raise OperationArtifactError(
            "stored artifact does not match the reference identity",
            path="reference",
            cause="reference_mismatch",
        )
    try:
        _graph_id, _digest, nodes, edges = _read_state_artifact(
            dict(artifact), reference.digest
        )
        node_ids = {node.node_id for node in nodes}
        for edge in edges:
            if edge.source_id not in node_ids or edge.target_id not in node_ids:
                raise OperationInputError(
                    f"artifact edge {edge.edge_id!r} references a missing node",
                    path="artifact.edges",
                )
    except OperationArtifactError:
        raise
    except Exception as exc:  # noqa: BLE001 - stored artifact validation fails closed
        raise OperationArtifactError(
            f"stored artifact failed validation: {exc}",
            path="reference",
            cause="artifact_malformed",
        ) from exc
    return nodes, edges


def _read_state_artifact(
    artifact: object, expected_digest: str
) -> tuple[str, str, tuple[NodeRecord, ...], tuple[EdgeRecord, ...]]:
    """Validate a versioned state envelope and return its content."""

    if not isinstance(artifact, Mapping):
        raise OperationInputError("artifact must be a mapping", path="artifact")
    unknown = set(artifact) - _STATE_FIELDS
    if unknown:
        raise OperationInputError(
            f"artifact has unknown fields: {sorted(unknown)}", path="artifact"
        )
    missing = _STATE_FIELDS - set(artifact)
    if missing:
        raise OperationInputError(
            f"artifact is missing fields: {sorted(missing)}", path="artifact"
        )
    if artifact["format"] != STATE_FORMAT:
        raise OperationInputError(
            f"artifact format must be {STATE_FORMAT!r}", path="artifact.format"
        )
    version = artifact["version"]
    if isinstance(version, bool) or version != STATE_VERSION:
        raise OperationInputError(
            f"artifact version must be {STATE_VERSION}", path="artifact.version"
        )
    graph_id = _require_text(artifact["graph_id"], "artifact.graph_id")
    digest = _require_digest(artifact["digest"], "artifact.digest")
    _require_digest(expected_digest, "digest")
    if digest != expected_digest:
        raise OperationInputError(
            "artifact digest does not match the requested digest",
            path="artifact.digest",
        )
    nodes = tuple(
        _state_node_from_json(item)
        for item in _require_rows(artifact["nodes"], "artifact.nodes")
    )
    edges = tuple(
        _state_edge_from_json(item)
        for item in _require_rows(artifact["edges"], "artifact.edges")
    )
    if len({node.node_id for node in nodes}) != len(nodes):
        raise OperationInputError(
            "artifact repeats a node id", path="artifact.nodes"
        )
    if len({edge.edge_id for edge in edges}) != len(edges):
        raise OperationInputError(
            "artifact repeats an edge id", path="artifact.edges"
        )
    if _state_digest(nodes, edges) != digest:
        raise OperationInputError(
            "artifact content does not match its canonical digest",
            path="artifact.digest",
        )
    return graph_id, digest, nodes, edges


def _resolve_conflict(
    candidates: Sequence[tuple[int, str, Any]],
    *,
    current_version_precedence: bool,
    canonical: Any,
) -> Any:
    record = candidates[0][2]
    if all(canonical(item[2]) == canonical(record) for item in candidates[1:]):
        return record
    if current_version_precedence:
        return max(candidates, key=lambda item: item[0])[2]
    # Deterministic and order-independent: the smallest base digest wins.
    return min(candidates, key=lambda item: item[1])[2]


def _merge_state_bases(
    bases: Sequence[MergeBasis], policy: Mapping[str, Any]
) -> tuple[tuple[NodeRecord, ...], tuple[EdgeRecord, ...], tuple[str, ...]]:
    precedence = bool(policy.get("current_version_precedence", False))
    node_candidates: dict[str, list[tuple[int, str, NodeRecord]]] = {}
    edge_candidates: dict[str, list[tuple[int, str, EdgeRecord]]] = {}
    merged_from: list[str] = []
    for position, basis in enumerate(bases):
        _graph_id, digest, nodes, edges = _read_state_artifact(
            basis.artifact, basis.digest
        )
        merged_from.append(digest)
        for node in nodes:
            node_candidates.setdefault(node.node_id, []).append(
                (position, digest, node)
            )
        for edge in edges:
            edge_candidates.setdefault(edge.edge_id, []).append(
                (position, digest, edge)
            )
    merged_nodes = tuple(
        _resolve_conflict(
            node_candidates[node_id],
            current_version_precedence=precedence,
            canonical=_state_node_dict,
        )
        for node_id in sorted(node_candidates)
    )
    node_ids = {node.node_id for node in merged_nodes}
    merged_edges = tuple(
        _resolve_conflict(
            edge_candidates[edge_id],
            current_version_precedence=precedence,
            canonical=_state_edge_dict,
        )
        for edge_id in sorted(edge_candidates)
    )
    for edge in merged_edges:
        if edge.source_id not in node_ids or edge.target_id not in node_ids:
            raise OperationInputError(
                f"merged edge {edge.edge_id!r} has an endpoint outside the merged nodes",
                path="bases",
            )
    return merged_nodes, merged_edges, tuple(merged_from)


@dataclass(frozen=True, slots=True)
class _OperationSpec:
    inputs: type
    result: type
    capabilities: tuple[str, ...]


_OPERATION_SPECS: dict[str, _OperationSpec] = {
    OPERATION_ID: _OperationSpec(
        MapCandidatesInputs, MapCandidatesResult, ("query", "pagination")
    ),
    INDEX_ENSURE_OPERATION_ID: _OperationSpec(
        IndexEnsureInputs,
        IndexEnsureResult,
        ("fulltext_index", "query", "pagination", "mutate"),
    ),
    INDEX_WRITE_OPERATION_ID: _OperationSpec(
        IndexWriteInputs,
        IndexWriteResult,
        ("fulltext_index", "query", "pagination", "mutate"),
    ),
    INDEX_SEARCH_OPERATION_ID: _OperationSpec(
        IndexSearchInputs,
        IndexSearchResult,
        ("fulltext_index", "query", "pagination"),
    ),
    PERSIST_STATE_OPERATION_ID: _OperationSpec(
        PersistStateInputs, PersistStateResult, ("query", "pagination")
    ),
    RESTORE_STATE_OPERATION_ID: _OperationSpec(
        RestoreStateInputs, RestoreStateResult, ("mutate",)
    ),
    PERSIST_STATE_V2_OPERATION_ID: _OperationSpec(
        PersistStateInputs, PersistStateV2Result, ("query", "pagination")
    ),
    RESTORE_STATE_V2_OPERATION_ID: _OperationSpec(
        RestoreStateV2Inputs, RestoreStateV2Result, ("mutate",)
    ),
    IMPORT_STATE_OPERATION_ID: _OperationSpec(
        ImportStateInputs,
        ImportStateResult,
        ("snapshot", "mutate", "private_run_backend"),
    ),
    APPLY_RECORDS_OPERATION_ID: _OperationSpec(
        ApplyRecordsInputs,
        ApplyRecordsResult,
        ("snapshot", "mutate", "private_run_backend"),
    ),
    IMPORT_STATE_V2_OPERATION_ID: _OperationSpec(
        ImportStateInputs,
        ImportStateV2Result,
        ("snapshot", "mutate", "private_run_backend"),
    ),
    PUBLISH_RECORDS_OPERATION_ID: _OperationSpec(
        PublishRecordsInputs,
        PublishRecordsResult,
        ("publish_records",),
    ),
    MERGE_COLLECTIONS_OPERATION_ID: _OperationSpec(
        MergeCollectionsInputs, MergeCollectionsResult, ("mutate",)
    ),
}

_ADAPTER_METHODS = {
    "query": ("query_nodes", "query_edges"),
    "mutate": ("mutate",),
    "snapshot": ("snapshot",),
    "private_run_backend": (
        "verify_private_backend",
        "acquire_private_write",
        "release_private_write",
    ),
    "publish_records": ("publish_records",),
    "fulltext_index": (
        "inspect_fulltext_index",
        "create_fulltext_index",
        "drop_fulltext_index",
        "search_fulltext_index",
    ),
}


def _supported_operations_text() -> str:
    return (
        ", ".join(SUPPORTED_OPERATION_IDS[:-1])
        + " and "
        + SUPPORTED_OPERATION_IDS[-1]
    )


@dataclass(frozen=True, slots=True)
class SimilarTextInputs:
    """Inputs for ``graph.similar_text.v1``.

    Nodes are scored by the Jaccard similarity of the casefolded ASCII
    alphanumeric token sets of ``query`` and the node property ``field``.
    ``kinds`` is an inclusion filter.  ``limit`` bounds both one adapter page
    and the number of returned matches.  ``min_score`` is inclusive: a node
    matches when its score is greater than or equal to it.  This is token-set
    similarity over stored properties, not vector, embedding, or Traverse index
    search.
    """

    graph_id: str
    query: str
    field: str = "claim"
    kinds: tuple[str, ...] = ()
    limit: int = 10
    min_score: float = 0.0
    label_field: str | None = None

    def __post_init__(self) -> None:
        object.__setattr__(
            self, "graph_id", _require_text(self.graph_id, "graph_id")
        )
        query = _require_text(self.query, "query")
        if not _tokens(query):
            raise OperationInputError(
                "query must contain at least one token", path="query"
            )
        object.__setattr__(self, "query", query)
        object.__setattr__(self, "field", _require_text(self.field, "field"))
        object.__setattr__(self, "kinds", _names(self.kinds, "kinds"))
        _require_int(self.limit, "limit", minimum=1)
        if self.limit > MAX_LIMIT:
            raise OperationInputError(
                f"limit must be at most {MAX_LIMIT}", path="limit"
            )
        object.__setattr__(
            self, "min_score", _require_score(self.min_score, "min_score")
        )
        if self.label_field is not None:
            object.__setattr__(
                self,
                "label_field",
                _require_text(self.label_field, "label_field"),
            )

    def to_json(self) -> dict[str, Any]:
        return {
            "graph_id": self.graph_id,
            "query": self.query,
            "field": self.field,
            "kinds": list(self.kinds),
            "limit": self.limit,
            "min_score": self.min_score,
            "label_field": self.label_field,
        }

    @classmethod
    def from_json(cls, value: object) -> SimilarTextInputs:
        if not isinstance(value, Mapping):
            raise OperationInputError("inputs must be a mapping", path="inputs")
        unknown = set(value) - _SIMILAR_INPUT_FIELDS
        if unknown:
            raise OperationInputError(
                f"inputs have unknown fields: {sorted(unknown)}", path="inputs"
            )
        missing = {"graph_id", "query"} - set(value)
        if missing:
            raise OperationInputError(
                f"inputs are missing fields: {sorted(missing)}", path="inputs"
            )
        return cls(
            graph_id=value["graph_id"],  # type: ignore[arg-type]
            query=value["query"],  # type: ignore[arg-type]
            field=value.get("field", "claim"),  # type: ignore[arg-type]
            kinds=value.get("kinds", ()),  # type: ignore[arg-type]
            limit=value.get("limit", 10),  # type: ignore[arg-type]
            min_score=value.get("min_score", 0.0),  # type: ignore[arg-type]
            label_field=value.get("label_field"),  # type: ignore[arg-type]
        )


@dataclass(frozen=True, slots=True)
class SimilarMatch:
    """One stored node, its similarity score, and an optional label."""

    node_id: str
    score: float
    label: str | None = None

    def __post_init__(self) -> None:
        object.__setattr__(
            self, "node_id", _require_text(self.node_id, "node_id")
        )
        object.__setattr__(self, "score", _require_score(self.score, "score"))
        if self.label is not None and not isinstance(self.label, str):
            raise OperationInputError(
                "label must be a string or None", path="label"
            )

    def to_json(self) -> dict[str, Any]:
        return {
            "node_id": self.node_id,
            "score": self.score,
            "label": self.label,
        }

    @classmethod
    def from_json(cls, value: object) -> SimilarMatch:
        if not isinstance(value, Mapping):
            raise OperationInputError("a match must be a mapping", path="matches")
        if set(value) - _SIMILAR_MATCH_FIELDS:
            raise OperationInputError(
                "a match has unknown fields", path="matches"
            )
        missing = _SIMILAR_MATCH_FIELDS - set(value)
        if missing:
            raise OperationInputError(
                f"a match is missing fields: {sorted(missing)}", path="matches"
            )
        return cls(
            node_id=value["node_id"],  # type: ignore[arg-type]
            score=value["score"],  # type: ignore[arg-type]
            label=value["label"],  # type: ignore[arg-type]
        )


@dataclass(frozen=True, slots=True)
class SimilarTextResult:
    """Exact, JSON-serializable result of one similarity search."""

    graph_id: str
    query: str
    field: str
    matches: tuple[SimilarMatch, ...]
    considered: int
    skipped: int
    returned: int
    pages: int
    min_score: float
    label_field: str | None = None

    def __post_init__(self) -> None:
        object.__setattr__(
            self, "graph_id", _require_text(self.graph_id, "graph_id")
        )
        query = _require_text(self.query, "query")
        if not _tokens(query):
            raise OperationInputError(
                "query must contain at least one token", path="query"
            )
        object.__setattr__(self, "query", query)
        object.__setattr__(self, "field", _require_text(self.field, "field"))
        object.__setattr__(self, "matches", tuple(self.matches))
        _require_int(self.considered, "considered", minimum=0)
        _require_int(self.skipped, "skipped", minimum=0)
        _require_int(self.returned, "returned", minimum=0)
        _require_int(self.pages, "pages", minimum=1)
        object.__setattr__(
            self, "min_score", _require_score(self.min_score, "min_score")
        )
        if self.label_field is not None:
            object.__setattr__(
                self,
                "label_field",
                _require_text(self.label_field, "label_field"),
            )
        if self.returned != len(self.matches):
            raise OperationInputError(
                "returned must equal the number of matches", path="returned"
            )
        if self.skipped > self.considered:
            raise OperationInputError(
                "skipped must not exceed considered", path="skipped"
            )
        if self.returned > self.considered - self.skipped:
            raise OperationInputError(
                "returned must not exceed considered - skipped", path="returned"
            )

    def to_json(self) -> dict[str, Any]:
        return {
            "graph_id": self.graph_id,
            "query": self.query,
            "field": self.field,
            "matches": [match.to_json() for match in self.matches],
            "considered": self.considered,
            "skipped": self.skipped,
            "returned": self.returned,
            "pages": self.pages,
            "min_score": self.min_score,
            "label_field": self.label_field,
        }

    @classmethod
    def from_json(cls, value: object) -> SimilarTextResult:
        if not isinstance(value, Mapping):
            raise OperationInputError("result must be a mapping", path="result")
        unknown = set(value) - _SIMILAR_RESULT_FIELDS
        if unknown:
            raise OperationInputError(
                f"result has unknown fields: {sorted(unknown)}", path="result"
            )
        missing = _SIMILAR_RESULT_FIELDS - set(value)
        if missing:
            raise OperationInputError(
                f"result is missing fields: {sorted(missing)}", path="result"
            )
        matches = value["matches"]
        if isinstance(matches, str) or not isinstance(matches, Sequence):
            raise OperationInputError("matches must be a sequence", path="matches")
        return cls(
            graph_id=value["graph_id"],  # type: ignore[arg-type]
            query=value["query"],  # type: ignore[arg-type]
            field=value["field"],  # type: ignore[arg-type]
            matches=tuple(SimilarMatch.from_json(item) for item in matches),
            considered=value["considered"],  # type: ignore[arg-type]
            skipped=value["skipped"],  # type: ignore[arg-type]
            returned=value["returned"],  # type: ignore[arg-type]
            pages=value["pages"],  # type: ignore[arg-type]
            min_score=value["min_score"],  # type: ignore[arg-type]
            label_field=value["label_field"],  # type: ignore[arg-type]
        )


@dataclass(frozen=True, slots=True)
class SimilarTextV2Inputs:
    """Inputs for ``graph.similar_text.v2``.

    v2 keeps v1's deterministic token-set (Jaccard) metric and adds Unicode
    alphanumeric tokenization plus an opt-in declared Swedish suffix ``stem``.
    ``kinds`` is an inclusion filter.  ``limit`` bounds both one adapter page
    and the number of returned matches.  ``min_score`` is inclusive.  ``stem``
    is exactly ``"none"`` or ``"sv"``.  This is token-set similarity over stored
    properties, not vector, embedding, or Traverse index search.
    """

    graph_id: str
    query: str
    field: str = "claim"
    kinds: tuple[str, ...] = ()
    limit: int = 10
    min_score: float = 0.0
    label_field: str | None = None
    stem: str = "none"

    def __post_init__(self) -> None:
        object.__setattr__(
            self, "graph_id", _require_text(self.graph_id, "graph_id")
        )
        query = _require_text(self.query, "query")
        if not _tokens_v2(query):
            raise OperationInputError(
                "query must contain at least one token", path="query"
            )
        object.__setattr__(self, "query", query)
        object.__setattr__(self, "field", _require_text(self.field, "field"))
        object.__setattr__(self, "kinds", _names(self.kinds, "kinds"))
        _require_int(self.limit, "limit", minimum=1)
        if self.limit > MAX_LIMIT:
            raise OperationInputError(
                f"limit must be at most {MAX_LIMIT}", path="limit"
            )
        object.__setattr__(
            self, "min_score", _require_score(self.min_score, "min_score")
        )
        if self.label_field is not None:
            object.__setattr__(
                self,
                "label_field",
                _require_text(self.label_field, "label_field"),
            )
        if self.stem not in _SIMILAR_V2_STEMS:
            raise OperationInputError(
                "stem must be 'none' or 'sv'", path="stem"
            )

    def to_json(self) -> dict[str, Any]:
        return {
            "graph_id": self.graph_id,
            "query": self.query,
            "field": self.field,
            "kinds": list(self.kinds),
            "limit": self.limit,
            "min_score": self.min_score,
            "label_field": self.label_field,
            "stem": self.stem,
        }

    @classmethod
    def from_json(cls, value: object) -> SimilarTextV2Inputs:
        if not isinstance(value, Mapping):
            raise OperationInputError("inputs must be a mapping", path="inputs")
        unknown = set(value) - _SIMILAR_V2_INPUT_FIELDS
        if unknown:
            raise OperationInputError(
                f"inputs have unknown fields: {sorted(unknown)}", path="inputs"
            )
        missing = {"graph_id", "query"} - set(value)
        if missing:
            raise OperationInputError(
                f"inputs are missing fields: {sorted(missing)}", path="inputs"
            )
        return cls(
            graph_id=value["graph_id"],  # type: ignore[arg-type]
            query=value["query"],  # type: ignore[arg-type]
            field=value.get("field", "claim"),  # type: ignore[arg-type]
            kinds=value.get("kinds", ()),  # type: ignore[arg-type]
            limit=value.get("limit", 10),  # type: ignore[arg-type]
            min_score=value.get("min_score", 0.0),  # type: ignore[arg-type]
            label_field=value.get("label_field"),  # type: ignore[arg-type]
            stem=value.get("stem", "none"),  # type: ignore[arg-type]
        )


@dataclass(frozen=True, slots=True)
class SimilarTextV2Match:
    """One stored node, its v2 similarity score, and an optional label."""

    node_id: str
    score: float
    label: str | None = None

    def __post_init__(self) -> None:
        object.__setattr__(
            self, "node_id", _require_text(self.node_id, "node_id")
        )
        object.__setattr__(self, "score", _require_score(self.score, "score"))
        if self.label is not None and not isinstance(self.label, str):
            raise OperationInputError(
                "label must be a string or None", path="label"
            )

    def to_json(self) -> dict[str, Any]:
        return {
            "node_id": self.node_id,
            "score": self.score,
            "label": self.label,
        }

    @classmethod
    def from_json(cls, value: object) -> SimilarTextV2Match:
        if not isinstance(value, Mapping):
            raise OperationInputError("a match must be a mapping", path="matches")
        if set(value) - _SIMILAR_MATCH_FIELDS:
            raise OperationInputError(
                "a match has unknown fields", path="matches"
            )
        missing = _SIMILAR_MATCH_FIELDS - set(value)
        if missing:
            raise OperationInputError(
                f"a match is missing fields: {sorted(missing)}", path="matches"
            )
        return cls(
            node_id=value["node_id"],  # type: ignore[arg-type]
            score=value["score"],  # type: ignore[arg-type]
            label=value["label"],  # type: ignore[arg-type]
        )


@dataclass(frozen=True, slots=True)
class SimilarTextV2Result:
    """Exact, JSON-serializable result of one v2 similarity search."""

    graph_id: str
    query: str
    field: str
    stem: str
    matches: tuple[SimilarTextV2Match, ...]
    considered: int
    skipped: int
    returned: int
    pages: int
    min_score: float
    label_field: str | None = None

    def __post_init__(self) -> None:
        object.__setattr__(
            self, "graph_id", _require_text(self.graph_id, "graph_id")
        )
        query = _require_text(self.query, "query")
        if not _tokens_v2(query):
            raise OperationInputError(
                "query must contain at least one token", path="query"
            )
        object.__setattr__(self, "query", query)
        object.__setattr__(self, "field", _require_text(self.field, "field"))
        if self.stem not in _SIMILAR_V2_STEMS:
            raise OperationInputError(
                "stem must be 'none' or 'sv'", path="stem"
            )
        object.__setattr__(self, "matches", tuple(self.matches))
        _require_int(self.considered, "considered", minimum=0)
        _require_int(self.skipped, "skipped", minimum=0)
        _require_int(self.returned, "returned", minimum=0)
        _require_int(self.pages, "pages", minimum=1)
        object.__setattr__(
            self, "min_score", _require_score(self.min_score, "min_score")
        )
        if self.label_field is not None:
            object.__setattr__(
                self,
                "label_field",
                _require_text(self.label_field, "label_field"),
            )
        if self.returned != len(self.matches):
            raise OperationInputError(
                "returned must equal the number of matches", path="returned"
            )
        if self.skipped > self.considered:
            raise OperationInputError(
                "skipped must not exceed considered", path="skipped"
            )
        if self.returned > self.considered - self.skipped:
            raise OperationInputError(
                "returned must not exceed considered - skipped", path="returned"
            )

    def to_json(self) -> dict[str, Any]:
        return {
            "graph_id": self.graph_id,
            "query": self.query,
            "field": self.field,
            "stem": self.stem,
            "matches": [match.to_json() for match in self.matches],
            "considered": self.considered,
            "skipped": self.skipped,
            "returned": self.returned,
            "pages": self.pages,
            "min_score": self.min_score,
            "label_field": self.label_field,
        }

    @classmethod
    def from_json(cls, value: object) -> SimilarTextV2Result:
        if not isinstance(value, Mapping):
            raise OperationInputError("result must be a mapping", path="result")
        unknown = set(value) - _SIMILAR_V2_RESULT_FIELDS
        if unknown:
            raise OperationInputError(
                f"result has unknown fields: {sorted(unknown)}", path="result"
            )
        missing = _SIMILAR_V2_RESULT_FIELDS - set(value)
        if missing:
            raise OperationInputError(
                f"result is missing fields: {sorted(missing)}", path="result"
            )
        matches = value["matches"]
        if isinstance(matches, str) or not isinstance(matches, Sequence):
            raise OperationInputError("matches must be a sequence", path="matches")
        return cls(
            graph_id=value["graph_id"],  # type: ignore[arg-type]
            query=value["query"],  # type: ignore[arg-type]
            field=value["field"],  # type: ignore[arg-type]
            stem=value["stem"],  # type: ignore[arg-type]
            matches=tuple(
                SimilarTextV2Match.from_json(item) for item in matches
            ),
            considered=value["considered"],  # type: ignore[arg-type]
            skipped=value["skipped"],  # type: ignore[arg-type]
            returned=value["returned"],  # type: ignore[arg-type]
            pages=value["pages"],  # type: ignore[arg-type]
            min_score=value["min_score"],  # type: ignore[arg-type]
            label_field=value["label_field"],  # type: ignore[arg-type]
        )


@dataclass(frozen=True, slots=True)
class SimilarVectorsInputs:
    """Inputs for ``graph.similar_vectors.v1``.

    Nodes are scored by the cosine similarity of ``query_vector`` and the
    stored node property ``vector_field``.  A node is skipped when that property
    is missing, is not a list/tuple of finite numbers, has a different length
    than ``query_vector``, or has a zero norm.  ``kinds`` is an inclusion
    filter.  ``limit`` bounds both one adapter page and the number of returned
    matches.  ``min_score`` is inclusive over ``-1..1``.  The arithmetic is pure
    standard-library math; no model or embedding backend is imported.
    """

    graph_id: str
    query_vector: tuple[float, ...]
    vector_field: str = "embedding"
    kinds: tuple[str, ...] = ()
    limit: int = 10
    min_score: float = -1.0
    label_field: str | None = None

    def __post_init__(self) -> None:
        object.__setattr__(
            self, "graph_id", _require_text(self.graph_id, "graph_id")
        )
        object.__setattr__(
            self, "query_vector", _require_vector(self.query_vector, "query_vector")
        )
        object.__setattr__(
            self, "vector_field", _require_text(self.vector_field, "vector_field")
        )
        object.__setattr__(self, "kinds", _names(self.kinds, "kinds"))
        _require_int(self.limit, "limit", minimum=1)
        if self.limit > MAX_LIMIT:
            raise OperationInputError(
                f"limit must be at most {MAX_LIMIT}", path="limit"
            )
        object.__setattr__(
            self, "min_score", _require_similar_score(self.min_score, "min_score")
        )
        if self.label_field is not None:
            object.__setattr__(
                self,
                "label_field",
                _require_text(self.label_field, "label_field"),
            )

    def to_json(self) -> dict[str, Any]:
        return {
            "graph_id": self.graph_id,
            "query_vector": list(self.query_vector),
            "vector_field": self.vector_field,
            "kinds": list(self.kinds),
            "limit": self.limit,
            "min_score": self.min_score,
            "label_field": self.label_field,
        }

    @classmethod
    def from_json(cls, value: object) -> SimilarVectorsInputs:
        if not isinstance(value, Mapping):
            raise OperationInputError("inputs must be a mapping", path="inputs")
        unknown = set(value) - _SIMILAR_VECTORS_INPUT_FIELDS
        if unknown:
            raise OperationInputError(
                f"inputs have unknown fields: {sorted(unknown)}", path="inputs"
            )
        missing = {"graph_id", "query_vector"} - set(value)
        if missing:
            raise OperationInputError(
                f"inputs are missing fields: {sorted(missing)}", path="inputs"
            )
        return cls(
            graph_id=value["graph_id"],  # type: ignore[arg-type]
            query_vector=value["query_vector"],  # type: ignore[arg-type]
            vector_field=value.get("vector_field", "embedding"),  # type: ignore[arg-type]
            kinds=value.get("kinds", ()),  # type: ignore[arg-type]
            limit=value.get("limit", 10),  # type: ignore[arg-type]
            min_score=value.get("min_score", -1.0),  # type: ignore[arg-type]
            label_field=value.get("label_field"),  # type: ignore[arg-type]
        )


@dataclass(frozen=True, slots=True)
class SimilarVectorMatch:
    """One stored node, its cosine score in ``-1..1``, and an optional label."""

    node_id: str
    score: float
    label: str | None = None

    def __post_init__(self) -> None:
        object.__setattr__(
            self, "node_id", _require_text(self.node_id, "node_id")
        )
        object.__setattr__(
            self, "score", _require_similar_score(self.score, "score")
        )
        if self.label is not None and not isinstance(self.label, str):
            raise OperationInputError(
                "label must be a string or None", path="label"
            )

    def to_json(self) -> dict[str, Any]:
        return {
            "node_id": self.node_id,
            "score": self.score,
            "label": self.label,
        }

    @classmethod
    def from_json(cls, value: object) -> SimilarVectorMatch:
        if not isinstance(value, Mapping):
            raise OperationInputError("a match must be a mapping", path="matches")
        if set(value) - _SIMILAR_VECTORS_MATCH_FIELDS:
            raise OperationInputError(
                "a match has unknown fields", path="matches"
            )
        missing = _SIMILAR_VECTORS_MATCH_FIELDS - set(value)
        if missing:
            raise OperationInputError(
                f"a match is missing fields: {sorted(missing)}", path="matches"
            )
        return cls(
            node_id=value["node_id"],  # type: ignore[arg-type]
            score=value["score"],  # type: ignore[arg-type]
            label=value["label"],  # type: ignore[arg-type]
        )


@dataclass(frozen=True, slots=True)
class SimilarVectorsResult:
    """Exact, JSON-serializable result of one cosine similarity search."""

    graph_id: str
    vector_field: str
    dimension: int
    matches: tuple[SimilarVectorMatch, ...]
    considered: int
    skipped: int
    returned: int
    pages: int
    min_score: float
    label_field: str | None = None

    def __post_init__(self) -> None:
        object.__setattr__(
            self, "graph_id", _require_text(self.graph_id, "graph_id")
        )
        object.__setattr__(
            self, "vector_field", _require_text(self.vector_field, "vector_field")
        )
        _require_int(self.dimension, "dimension", minimum=1)
        object.__setattr__(self, "matches", tuple(self.matches))
        _require_int(self.considered, "considered", minimum=0)
        _require_int(self.skipped, "skipped", minimum=0)
        _require_int(self.returned, "returned", minimum=0)
        _require_int(self.pages, "pages", minimum=1)
        object.__setattr__(
            self, "min_score", _require_similar_score(self.min_score, "min_score")
        )
        if self.label_field is not None:
            object.__setattr__(
                self,
                "label_field",
                _require_text(self.label_field, "label_field"),
            )
        if self.returned != len(self.matches):
            raise OperationInputError(
                "returned must equal the number of matches", path="returned"
            )
        if self.skipped > self.considered:
            raise OperationInputError(
                "skipped must not exceed considered", path="skipped"
            )
        if self.returned > self.considered - self.skipped:
            raise OperationInputError(
                "returned must not exceed considered - skipped", path="returned"
            )

    def to_json(self) -> dict[str, Any]:
        return {
            "graph_id": self.graph_id,
            "vector_field": self.vector_field,
            "dimension": self.dimension,
            "matches": [match.to_json() for match in self.matches],
            "considered": self.considered,
            "skipped": self.skipped,
            "returned": self.returned,
            "pages": self.pages,
            "min_score": self.min_score,
            "label_field": self.label_field,
        }

    @classmethod
    def from_json(cls, value: object) -> SimilarVectorsResult:
        if not isinstance(value, Mapping):
            raise OperationInputError("result must be a mapping", path="result")
        unknown = set(value) - _SIMILAR_VECTORS_RESULT_FIELDS
        if unknown:
            raise OperationInputError(
                f"result has unknown fields: {sorted(unknown)}", path="result"
            )
        missing = _SIMILAR_VECTORS_RESULT_FIELDS - set(value)
        if missing:
            raise OperationInputError(
                f"result is missing fields: {sorted(missing)}", path="result"
            )
        matches = value["matches"]
        if isinstance(matches, str) or not isinstance(matches, Sequence):
            raise OperationInputError("matches must be a sequence", path="matches")
        return cls(
            graph_id=value["graph_id"],  # type: ignore[arg-type]
            vector_field=value["vector_field"],  # type: ignore[arg-type]
            dimension=value["dimension"],  # type: ignore[arg-type]
            matches=tuple(
                SimilarVectorMatch.from_json(item) for item in matches
            ),
            considered=value["considered"],  # type: ignore[arg-type]
            skipped=value["skipped"],  # type: ignore[arg-type]
            returned=value["returned"],  # type: ignore[arg-type]
            pages=value["pages"],  # type: ignore[arg-type]
            min_score=value["min_score"],  # type: ignore[arg-type]
            label_field=value["label_field"],  # type: ignore[arg-type]
        )


@dataclass(frozen=True, slots=True)
class GraphReadInputs:
    """Inputs for ``graph.read.v1``.

    ``start_ids`` are explicit anchors.  ``max_depth == 0`` reads only those
    nodes; a positive depth expands breadth-first along edges in
    ``direction`` (``"out"``, ``"in"`` or ``"both"``) whose kind is in
    ``edge_kinds`` (empty means every kind).  ``limit`` bounds the returned
    nodes, ``edge_limit`` the returned edges; hitting either sets
    ``truncated`` on the result instead of silently dropping work.
    """

    graph_id: str
    start_ids: tuple[str, ...]
    max_depth: int = 0
    direction: str = "out"
    edge_kinds: tuple[str, ...] = ()
    limit: int = 100
    edge_limit: int = MAX_LIMIT

    def __post_init__(self) -> None:
        object.__setattr__(
            self, "graph_id", _require_text(self.graph_id, "graph_id")
        )
        start_ids = _names(self.start_ids, "start_ids")
        if not start_ids:
            raise OperationInputError(
                "start_ids must name at least one node", path="start_ids"
            )
        if len(start_ids) > MAX_READ_STARTS:
            raise OperationInputError(
                f"start_ids must name at most {MAX_READ_STARTS} nodes",
                path="start_ids",
            )
        object.__setattr__(self, "start_ids", start_ids)
        _require_int(self.max_depth, "max_depth", minimum=0)
        if self.max_depth > MAX_READ_DEPTH:
            raise OperationInputError(
                f"max_depth must be at most {MAX_READ_DEPTH}", path="max_depth"
            )
        if not isinstance(self.direction, str) or self.direction not in READ_DIRECTIONS:
            raise OperationInputError(
                f"direction must be one of {list(READ_DIRECTIONS)}",
                path="direction",
            )
        object.__setattr__(
            self, "edge_kinds", _names(self.edge_kinds, "edge_kinds")
        )
        for field_name in ("limit", "edge_limit"):
            value = getattr(self, field_name)
            _require_int(value, field_name, minimum=1)
            if value > MAX_LIMIT:
                raise OperationInputError(
                    f"{field_name} must be at most {MAX_LIMIT}", path=field_name
                )

    def to_json(self) -> dict[str, Any]:
        return {
            "graph_id": self.graph_id,
            "start_ids": list(self.start_ids),
            "max_depth": self.max_depth,
            "direction": self.direction,
            "edge_kinds": list(self.edge_kinds),
            "limit": self.limit,
            "edge_limit": self.edge_limit,
        }

    @classmethod
    def from_json(cls, value: object) -> GraphReadInputs:
        if not isinstance(value, Mapping):
            raise OperationInputError("inputs must be a mapping", path="inputs")
        unknown = set(value) - _READ_INPUT_FIELDS
        if unknown:
            raise OperationInputError(
                f"inputs have unknown fields: {sorted(unknown)}", path="inputs"
            )
        missing = {"graph_id", "start_ids"} - set(value)
        if missing:
            raise OperationInputError(
                f"inputs are missing fields: {sorted(missing)}", path="inputs"
            )
        return cls(
            graph_id=value["graph_id"],  # type: ignore[arg-type]
            start_ids=value["start_ids"],  # type: ignore[arg-type]
            max_depth=value.get("max_depth", 0),  # type: ignore[arg-type]
            direction=value.get("direction", "out"),  # type: ignore[arg-type]
            edge_kinds=value.get("edge_kinds", ()),  # type: ignore[arg-type]
            limit=value.get("limit", 100),  # type: ignore[arg-type]
            edge_limit=value.get("edge_limit", MAX_LIMIT),  # type: ignore[arg-type]
        )


def _json_properties(value: object, field_name: str) -> Mapping[str, Any]:
    if not isinstance(value, Mapping):
        raise OperationInputError(f"{field_name} must be a mapping", path=field_name)
    return _freeze(_require_json(value, field_name))


@dataclass(frozen=True, slots=True)
class GraphReadNode:
    """One node returned by ``graph.read.v1`` and its BFS depth from a start."""

    node_id: str
    kinds: tuple[str, ...]
    properties: Mapping[str, Any]
    depth: int

    def __post_init__(self) -> None:
        object.__setattr__(
            self, "node_id", _require_text(self.node_id, "node_id")
        )
        object.__setattr__(self, "kinds", _names(self.kinds, "kinds"))
        object.__setattr__(
            self, "properties", _json_properties(self.properties, "properties")
        )
        _require_int(self.depth, "depth", minimum=0)

    @classmethod
    def from_record(cls, node: NodeRecord, depth: int) -> GraphReadNode:
        return cls(
            node_id=node.node_id,
            kinds=node.kinds,
            properties=node.properties,
            depth=depth,
        )

    def to_json(self) -> dict[str, Any]:
        return {
            "id": self.node_id,
            "kinds": list(self.kinds),
            "properties": thaw_json(self.properties),
            "depth": self.depth,
        }

    @classmethod
    def from_json(cls, value: object) -> GraphReadNode:
        if not isinstance(value, Mapping):
            raise OperationInputError("a node must be a mapping", path="nodes")
        if set(value) != _READ_NODE_FIELDS:
            raise OperationInputError(
                f"a node must have exactly {sorted(_READ_NODE_FIELDS)}",
                path="nodes",
            )
        return cls(
            node_id=value["id"],  # type: ignore[arg-type]
            kinds=value["kinds"],  # type: ignore[arg-type]
            properties=value["properties"],  # type: ignore[arg-type]
            depth=value["depth"],  # type: ignore[arg-type]
        )


@dataclass(frozen=True, slots=True)
class GraphReadEdge:
    """One directed edge traversed by ``graph.read.v1``."""

    edge_id: str
    source_id: str
    target_id: str
    kind: str
    properties: Mapping[str, Any]

    def __post_init__(self) -> None:
        for field_name in ("edge_id", "source_id", "target_id", "kind"):
            object.__setattr__(
                self, field_name, _require_text(getattr(self, field_name), field_name)
            )
        object.__setattr__(
            self, "properties", _json_properties(self.properties, "properties")
        )

    @classmethod
    def from_record(cls, edge: EdgeRecord) -> GraphReadEdge:
        return cls(
            edge_id=edge.edge_id,
            source_id=edge.source_id,
            target_id=edge.target_id,
            kind=edge.kind,
            properties=edge.properties,
        )

    def to_json(self) -> dict[str, Any]:
        return {
            "id": self.edge_id,
            "source": self.source_id,
            "target": self.target_id,
            "kind": self.kind,
            "properties": thaw_json(self.properties),
        }

    @classmethod
    def from_json(cls, value: object) -> GraphReadEdge:
        if not isinstance(value, Mapping):
            raise OperationInputError("an edge must be a mapping", path="edges")
        if set(value) != _READ_EDGE_FIELDS:
            raise OperationInputError(
                f"an edge must have exactly {sorted(_READ_EDGE_FIELDS)}",
                path="edges",
            )
        return cls(
            edge_id=value["id"],  # type: ignore[arg-type]
            source_id=value["source"],  # type: ignore[arg-type]
            target_id=value["target"],  # type: ignore[arg-type]
            kind=value["kind"],  # type: ignore[arg-type]
            properties=value["properties"],  # type: ignore[arg-type]
        )


@dataclass(frozen=True, slots=True)
class GraphReadResult:
    """Exact, JSON-serializable result of one bounded ``graph.read.v1``.

    ``nodes`` are ordered by ``(depth, node_id)`` and ``edges`` by ``edge_id``.
    Every edge endpoint is a returned node.  Every start id is either a
    returned node at depth 0 or listed in ``missing``; a missing start is a
    fact about the graph, not an error.
    """

    graph_id: str
    start_ids: tuple[str, ...]
    max_depth: int
    direction: str
    edge_kinds: tuple[str, ...]
    nodes: tuple[GraphReadNode, ...]
    edges: tuple[GraphReadEdge, ...]
    missing: tuple[str, ...]
    truncated: bool
    pages: int

    def __post_init__(self) -> None:
        object.__setattr__(
            self, "graph_id", _require_text(self.graph_id, "graph_id")
        )
        object.__setattr__(self, "start_ids", _names(self.start_ids, "start_ids"))
        _require_int(self.max_depth, "max_depth", minimum=0)
        if self.direction not in READ_DIRECTIONS:
            raise OperationInputError("direction is not supported", path="direction")
        object.__setattr__(self, "edge_kinds", _names(self.edge_kinds, "edge_kinds"))
        object.__setattr__(self, "nodes", tuple(self.nodes))
        object.__setattr__(self, "edges", tuple(self.edges))
        object.__setattr__(self, "missing", _names(self.missing, "missing"))
        if not isinstance(self.truncated, bool):
            raise OperationInputError("truncated must be a boolean", path="truncated")
        _require_int(self.pages, "pages", minimum=0)

        node_ids = [node.node_id for node in self.nodes]
        if len(set(node_ids)) != len(node_ids):
            raise OperationInputError("node ids must be unique", path="nodes")
        if list(self.nodes) != sorted(
            self.nodes, key=lambda node: (node.depth, node.node_id)
        ):
            raise OperationInputError(
                "nodes must be ordered by (depth, node_id)", path="nodes"
            )
        starts = set(self.start_ids)
        for node in self.nodes:
            if node.depth > self.max_depth:
                raise OperationInputError(
                    "a node depth exceeds max_depth", path="nodes"
                )
            if (node.depth == 0) != (node.node_id in starts):
                raise OperationInputError(
                    "exactly the found start ids have depth 0", path="nodes"
                )
        missing = set(self.missing)
        if not missing <= starts or missing & set(node_ids):
            raise OperationInputError(
                "missing must list start ids that were not returned",
                path="missing",
            )
        if not self.truncated and starts - missing - set(node_ids):
            raise OperationInputError(
                "every start id must be returned or missing", path="start_ids"
            )
        edge_ids = [edge.edge_id for edge in self.edges]
        if edge_ids != sorted(set(edge_ids)):
            raise OperationInputError(
                "edge ids must be unique and ordered", path="edges"
            )
        known = set(node_ids)
        for edge in self.edges:
            if edge.source_id not in known or edge.target_id not in known:
                raise OperationInputError(
                    "every edge endpoint must be a returned node", path="edges"
                )

    def to_json(self) -> dict[str, Any]:
        return {
            "graph_id": self.graph_id,
            "start_ids": list(self.start_ids),
            "max_depth": self.max_depth,
            "direction": self.direction,
            "edge_kinds": list(self.edge_kinds),
            "nodes": [node.to_json() for node in self.nodes],
            "edges": [edge.to_json() for edge in self.edges],
            "missing": list(self.missing),
            "truncated": self.truncated,
            "pages": self.pages,
        }

    @classmethod
    def from_json(cls, value: object) -> GraphReadResult:
        if not isinstance(value, Mapping):
            raise OperationInputError("result must be a mapping", path="result")
        if set(value) != _READ_RESULT_FIELDS:
            raise OperationInputError(
                f"result must have exactly {sorted(_READ_RESULT_FIELDS)}",
                path="result",
            )
        nodes = value["nodes"]
        edges = value["edges"]
        for name, rows in (("nodes", nodes), ("edges", edges)):
            if isinstance(rows, str) or not isinstance(rows, Sequence):
                raise OperationInputError(f"{name} must be a sequence", path=name)
        return cls(
            graph_id=value["graph_id"],  # type: ignore[arg-type]
            start_ids=value["start_ids"],  # type: ignore[arg-type]
            max_depth=value["max_depth"],  # type: ignore[arg-type]
            direction=value["direction"],  # type: ignore[arg-type]
            edge_kinds=value["edge_kinds"],  # type: ignore[arg-type]
            nodes=tuple(GraphReadNode.from_json(item) for item in nodes),
            edges=tuple(GraphReadEdge.from_json(item) for item in edges),
            missing=value["missing"],  # type: ignore[arg-type]
            truncated=value["truncated"],  # type: ignore[arg-type]
            pages=value["pages"],  # type: ignore[arg-type]
        )


@dataclass(frozen=True, slots=True)
class GraphReadEdgesInputs:
    """Inputs for ``graph.read_edges.v1``.

    ``node_id`` is the incident-edge anchor.  ``direction`` is ``out`` or
    ``in``; ``both`` is refused in v1.  ``edge_kinds`` is an inclusion filter
    (empty means every kind).  ``limit`` bounds one returned page.
    ``cursor`` is the opaque SWE continuation from a previous page.
    """

    graph_id: str
    node_id: str
    direction: str = "out"
    edge_kinds: tuple[str, ...] = ()
    limit: int = 100
    cursor: str | None = None

    def __post_init__(self) -> None:
        object.__setattr__(
            self, "graph_id", _require_text(self.graph_id, "graph_id")
        )
        object.__setattr__(
            self, "node_id", _require_text(self.node_id, "node_id")
        )
        if not isinstance(self.direction, str) or self.direction not in READ_EDGES_DIRECTIONS:
            if self.direction == "both":
                raise OperationInputError(
                    "direction 'both' is not supported by graph.read_edges.v1; "
                    "use 'out' or 'in'",
                    path="direction",
                )
            raise OperationInputError(
                f"direction must be one of {list(READ_EDGES_DIRECTIONS)}",
                path="direction",
            )
        object.__setattr__(
            self, "edge_kinds", _names(self.edge_kinds, "edge_kinds")
        )
        _require_int(self.limit, "limit", minimum=1)
        if self.limit > MAX_LIMIT:
            raise OperationInputError(
                f"limit must be at most {MAX_LIMIT}", path="limit"
            )
        if self.cursor is not None:
            if not isinstance(self.cursor, str) or not self.cursor:
                raise OperationInputError(
                    "cursor must be a non-empty string when present",
                    path="cursor",
                )
            if len(self.cursor) > _READ_EDGES_CURSOR_MAX_LENGTH:
                raise OperationInputError(
                    "cursor exceeds the bounded length", path="cursor"
                )

    def to_json(self) -> dict[str, Any]:
        return {
            "graph_id": self.graph_id,
            "node_id": self.node_id,
            "direction": self.direction,
            "edge_kinds": list(self.edge_kinds),
            "limit": self.limit,
            "cursor": self.cursor,
        }

    @classmethod
    def from_json(cls, value: object) -> GraphReadEdgesInputs:
        if not isinstance(value, Mapping):
            raise OperationInputError("inputs must be a mapping", path="inputs")
        unknown = set(value) - _READ_EDGES_INPUT_FIELDS
        if unknown:
            raise OperationInputError(
                f"inputs have unknown fields: {sorted(unknown)}", path="inputs"
            )
        missing = {"graph_id", "node_id"} - set(value)
        if missing:
            raise OperationInputError(
                f"inputs are missing fields: {sorted(missing)}", path="inputs"
            )
        return cls(
            graph_id=value["graph_id"],  # type: ignore[arg-type]
            node_id=value["node_id"],  # type: ignore[arg-type]
            direction=value.get("direction", "out"),  # type: ignore[arg-type]
            edge_kinds=value.get("edge_kinds", ()),  # type: ignore[arg-type]
            limit=value.get("limit", 100),  # type: ignore[arg-type]
            cursor=value.get("cursor"),  # type: ignore[arg-type]
        )


@dataclass(frozen=True, slots=True)
class GraphReadEdgesResult:
    """Exact JSON-serializable page of incident edges.

    ``edges`` are ordered by ``edge_id``.  ``complete`` is true exactly when
    ``next_cursor`` is ``None``.  Completeness is terminal; there is no
    truncated flag.
    """

    graph_id: str
    node_id: str
    direction: str
    edge_kinds: tuple[str, ...]
    edges: tuple[GraphReadEdge, ...]
    next_cursor: str | None
    complete: bool
    snapshot_version: str
    pages: int

    def __post_init__(self) -> None:
        object.__setattr__(
            self, "graph_id", _require_text(self.graph_id, "graph_id")
        )
        object.__setattr__(
            self, "node_id", _require_text(self.node_id, "node_id")
        )
        if self.direction not in READ_EDGES_DIRECTIONS:
            raise OperationInputError(
                "direction is not supported", path="direction"
            )
        object.__setattr__(
            self, "edge_kinds", _names(self.edge_kinds, "edge_kinds")
        )
        object.__setattr__(self, "edges", tuple(self.edges))
        if self.next_cursor is not None:
            if not isinstance(self.next_cursor, str) or not self.next_cursor:
                raise OperationInputError(
                    "next_cursor must be a non-empty string when present",
                    path="next_cursor",
                )
            if len(self.next_cursor) > _READ_EDGES_CURSOR_MAX_LENGTH:
                raise OperationInputError(
                    "next_cursor exceeds the bounded length", path="next_cursor"
                )
        if not isinstance(self.complete, bool):
            raise OperationInputError("complete must be a boolean", path="complete")
        if self.complete != (self.next_cursor is None):
            raise OperationInputError(
                "complete must be true exactly when next_cursor is absent",
                path="complete",
            )
        object.__setattr__(
            self,
            "snapshot_version",
            _require_text(self.snapshot_version, "snapshot_version"),
        )
        _require_int(self.pages, "pages", minimum=0)
        kinds = set(self.edge_kinds)
        previous: str | None = None
        seen: set[str] = set()
        for edge in self.edges:
            if edge.edge_id in seen:
                raise OperationInputError(
                    "edge ids must be unique", path="edges"
                )
            seen.add(edge.edge_id)
            if previous is not None and edge.edge_id <= previous:
                raise OperationInputError(
                    "edge ids must be strictly increasing", path="edges"
                )
            previous = edge.edge_id
            if self.direction == "out" and edge.source_id != self.node_id:
                raise OperationInputError(
                    "outgoing edges must start at node_id", path="edges"
                )
            if self.direction == "in" and edge.target_id != self.node_id:
                raise OperationInputError(
                    "incoming edges must end at node_id", path="edges"
                )
            if kinds and edge.kind not in kinds:
                raise OperationInputError(
                    "edge kind is outside the inclusion filter", path="edges"
                )

    def to_json(self) -> dict[str, Any]:
        return {
            "graph_id": self.graph_id,
            "node_id": self.node_id,
            "direction": self.direction,
            "edge_kinds": list(self.edge_kinds),
            "edges": [edge.to_json() for edge in self.edges],
            "next_cursor": self.next_cursor,
            "complete": self.complete,
            "snapshot_version": self.snapshot_version,
            "pages": self.pages,
        }

    @classmethod
    def from_json(cls, value: object) -> GraphReadEdgesResult:
        if not isinstance(value, Mapping):
            raise OperationInputError("result must be a mapping", path="result")
        if set(value) != _READ_EDGES_RESULT_FIELDS:
            raise OperationInputError(
                f"result must have exactly {sorted(_READ_EDGES_RESULT_FIELDS)}",
                path="result",
            )
        edges = value["edges"]
        if isinstance(edges, str) or not isinstance(edges, Sequence):
            raise OperationInputError("edges must be a sequence", path="edges")
        return cls(
            graph_id=value["graph_id"],  # type: ignore[arg-type]
            node_id=value["node_id"],  # type: ignore[arg-type]
            direction=value["direction"],  # type: ignore[arg-type]
            edge_kinds=value["edge_kinds"],  # type: ignore[arg-type]
            edges=tuple(GraphReadEdge.from_json(item) for item in edges),
            next_cursor=value["next_cursor"],  # type: ignore[arg-type]
            complete=value["complete"],  # type: ignore[arg-type]
            snapshot_version=value["snapshot_version"],  # type: ignore[arg-type]
            pages=value["pages"],  # type: ignore[arg-type]
        )


@dataclass(frozen=True, slots=True)
class StateOperationInputs:
    """Inputs for persist, restore, or merge.  ``body`` is the frozen JSON object."""

    graph_id: str
    body: Mapping[str, Any]


@dataclass(frozen=True, slots=True, kw_only=True)
class OperationEnvelope:
    """Observable identity and inputs for one operation invocation.

    The idempotency key names the logical delivery
    (``operation/version/run/invocation/auth_scope``).  Inputs are recorded
    separately on the result marker and must match exactly on replay; a
    different input under the same key fails closed instead of running twice.
    ``budget_invocation_id`` is optional and affects only the host
    ``RuntimeBudget`` reservation identity, never the envelope idempotency or
    journal key; it must be unique per logical invocation within the run and
    stable across retries/resume.
    """

    inputs: (
        Mapping[str, Any]
        | MapCandidatesInputs
        | SimilarTextInputs
        | SimilarTextV2Inputs
        | SimilarVectorsInputs
        | GraphReadInputs
        | GraphReadEdgesInputs
        | StateOperationInputs
        | PersistStateInputs
        | RestoreStateInputs
        | RestoreStateV2Inputs
        | ImportStateInputs
        | ApplyRecordsInputs
        | PublishRecordsInputs
        | MergeCollectionsInputs
        | IndexEnsureInputs
        | IndexWriteInputs
        | IndexSearchInputs
    )
    auth_scope: str
    run_id: str
    invocation_id: str
    name: str = OPERATION_NAME
    version: int = OPERATION_VERSION
    budget: OperationBudget | Mapping[str, Any] | None = None
    # Optional host budget identity. When set, BudgetRequest.invocation_id
    # uses this value while the envelope's idempotency key, journal identity
    # and replay key stay bound to the raw invocation_id. Callers MUST keep
    # it unique per logical invocation within the run/account (and stable
    # across retries/resume); see docs/specs/swe-budget-runtime.md.
    budget_invocation_id: str | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "name", _require_text(self.name, "name"))
        implemented = _IMPLEMENTED_VERSIONS.get(self.name)
        if (
            isinstance(self.version, bool)
            or not isinstance(self.version, int)
            or implemented is None
            or self.version != implemented
        ):
            raise OperationUnsupportedError(
                f"only {_supported_operations_text()} are implemented, "
                f"got {self.name}.v{self.version}"
            )
        object.__setattr__(
            self, "auth_scope", _require_text(self.auth_scope, "auth_scope")
        )
        object.__setattr__(
            self, "run_id", _require_text(self.run_id, "run_id")
        )
        object.__setattr__(
            self,
            "invocation_id",
            _require_text(self.invocation_id, "invocation_id"),
        )
        object.__setattr__(
            self, "inputs", _freeze_mapping(self._frozen_inputs(), "inputs")
        )
        if isinstance(self.budget, Mapping):
            object.__setattr__(
                self, "budget", OperationBudget.from_json(self.budget)
            )
        elif self.budget is not None and not isinstance(
            self.budget, OperationBudget
        ):
            raise OperationInputError(
                "budget must be an OperationBudget or mapping", path="budget"
            )
        if self.budget_invocation_id is not None:
            object.__setattr__(
                self,
                "budget_invocation_id",
                _require_text(self.budget_invocation_id, "budget_invocation_id"),
            )

    def _frozen_inputs(self) -> dict[str, Any]:
        if self.name == OPERATION_NAME:
            inputs = self.inputs
            if isinstance(inputs, MapCandidatesInputs):
                return inputs.to_json()
            return MapCandidatesInputs.from_json(inputs).to_json()
        if self.name == SIMILAR_OPERATION_NAME:
            inputs = self.inputs
            if isinstance(inputs, SimilarTextInputs):
                return inputs.to_json()
            return SimilarTextInputs.from_json(inputs).to_json()
        if self.name == SIMILAR_V2_OPERATION_NAME:
            inputs = self.inputs
            if isinstance(inputs, SimilarTextV2Inputs):
                return inputs.to_json()
            return SimilarTextV2Inputs.from_json(inputs).to_json()
        if self.name == SIMILAR_VECTORS_OPERATION_NAME:
            inputs = self.inputs
            if isinstance(inputs, SimilarVectorsInputs):
                return inputs.to_json()
            return SimilarVectorsInputs.from_json(inputs).to_json()
        if self.name == READ_OPERATION_NAME:
            inputs = self.inputs
            if isinstance(inputs, GraphReadInputs):
                return inputs.to_json()
            return GraphReadInputs.from_json(inputs).to_json()
        if self.name == READ_EDGES_OPERATION_NAME:
            inputs = self.inputs
            if isinstance(inputs, GraphReadEdgesInputs):
                return inputs.to_json()
            return GraphReadEdgesInputs.from_json(inputs).to_json()
        if self.name in {
            PERSIST_STATE_OPERATION_NAME,
            PERSIST_STATE_V2_OPERATION_NAME,
        }:
            inputs = self.inputs
            if isinstance(inputs, PersistStateInputs):
                return inputs.to_json()
            return PersistStateInputs.from_json(inputs).to_json()
        if self.name == RESTORE_STATE_OPERATION_NAME:
            inputs = self.inputs
            if isinstance(inputs, RestoreStateInputs):
                return inputs.to_json()
            return RestoreStateInputs.from_json(inputs).to_json()
        if self.name == RESTORE_STATE_V2_OPERATION_NAME:
            inputs = self.inputs
            if isinstance(inputs, RestoreStateV2Inputs):
                return inputs.to_json()
            return RestoreStateV2Inputs.from_json(inputs).to_json()
        if self.name in _IMPORT_OPERATION_NAMES:
            inputs = self.inputs
            if isinstance(inputs, ImportStateInputs):
                return inputs.to_json()
            return ImportStateInputs.from_json(inputs).to_json()
        if self.name == APPLY_RECORDS_OPERATION_NAME:
            inputs = self.inputs
            if isinstance(inputs, ApplyRecordsInputs):
                return inputs.to_json()
            return ApplyRecordsInputs.from_json(inputs).to_json()
        if self.name == PUBLISH_RECORDS_OPERATION_NAME:
            inputs = self.inputs
            if isinstance(inputs, PublishRecordsInputs):
                return inputs.to_json()
            return PublishRecordsInputs.from_json(inputs).to_json()
        if self.name == MERGE_COLLECTIONS_OPERATION_NAME:
            inputs = self.inputs
            if isinstance(inputs, MergeCollectionsInputs):
                return inputs.to_json()
            return MergeCollectionsInputs.from_json(inputs).to_json()
        if self.name == INDEX_ENSURE_OPERATION_NAME:
            inputs = self.inputs
            if isinstance(inputs, IndexEnsureInputs):
                return inputs.to_json()
            return IndexEnsureInputs.from_json(inputs).to_json()
        if self.name == INDEX_WRITE_OPERATION_NAME:
            inputs = self.inputs
            if isinstance(inputs, IndexWriteInputs):
                return inputs.to_json()
            return IndexWriteInputs.from_json(inputs).to_json()
        if self.name == INDEX_SEARCH_OPERATION_NAME:
            inputs = self.inputs
            if isinstance(inputs, IndexSearchInputs):
                return inputs.to_json()
            return IndexSearchInputs.from_json(inputs).to_json()
        raw: object = self.inputs
        if isinstance(raw, StateOperationInputs):
            raw = raw.body
        try:
            return parse_state_inputs(self.name, raw)
        except GraphStateRejected as exc:
            raise OperationInputError(exc.code, path=exc.code) from exc

    @property
    def parsed_inputs(
        self,
    ) -> (
        MapCandidatesInputs
        | SimilarTextInputs
        | SimilarTextV2Inputs
        | SimilarVectorsInputs
        | GraphReadInputs
        | GraphReadEdgesInputs
        | StateOperationInputs
        | PersistStateInputs
        | RestoreStateInputs
        | RestoreStateV2Inputs
        | ImportStateInputs
        | ApplyRecordsInputs
        | PublishRecordsInputs
        | MergeCollectionsInputs
        | IndexEnsureInputs
        | IndexWriteInputs
        | IndexSearchInputs
    ):
        if self.name == OPERATION_NAME:
            inputs = self.inputs
            if isinstance(inputs, MapCandidatesInputs):
                return inputs
            return MapCandidatesInputs.from_json(thaw_json(inputs))
        if self.name == SIMILAR_OPERATION_NAME:
            inputs = self.inputs
            if isinstance(inputs, SimilarTextInputs):
                return inputs
            return SimilarTextInputs.from_json(thaw_json(inputs))
        if self.name == SIMILAR_V2_OPERATION_NAME:
            inputs = self.inputs
            if isinstance(inputs, SimilarTextV2Inputs):
                return inputs
            return SimilarTextV2Inputs.from_json(thaw_json(inputs))
        if self.name == SIMILAR_VECTORS_OPERATION_NAME:
            inputs = self.inputs
            if isinstance(inputs, SimilarVectorsInputs):
                return inputs
            return SimilarVectorsInputs.from_json(thaw_json(inputs))
        if self.name == READ_OPERATION_NAME:
            inputs = self.inputs
            if isinstance(inputs, GraphReadInputs):
                return inputs
            return GraphReadInputs.from_json(thaw_json(inputs))
        if self.name == READ_EDGES_OPERATION_NAME:
            inputs = self.inputs
            if isinstance(inputs, GraphReadEdgesInputs):
                return inputs
            return GraphReadEdgesInputs.from_json(thaw_json(inputs))
        if self.name in {
            PERSIST_STATE_OPERATION_NAME,
            PERSIST_STATE_V2_OPERATION_NAME,
        }:
            inputs = self.inputs
            if isinstance(inputs, PersistStateInputs):
                return inputs
            return PersistStateInputs.from_json(thaw_json(inputs))
        if self.name == RESTORE_STATE_OPERATION_NAME:
            inputs = self.inputs
            if isinstance(inputs, RestoreStateInputs):
                return inputs
            return RestoreStateInputs.from_json(thaw_json(inputs))
        if self.name == RESTORE_STATE_V2_OPERATION_NAME:
            inputs = self.inputs
            if isinstance(inputs, RestoreStateV2Inputs):
                return inputs
            return RestoreStateV2Inputs.from_json(thaw_json(inputs))
        if self.name in _IMPORT_OPERATION_NAMES:
            inputs = self.inputs
            if isinstance(inputs, ImportStateInputs):
                return inputs
            return ImportStateInputs.from_json(thaw_json(inputs))
        if self.name == APPLY_RECORDS_OPERATION_NAME:
            inputs = self.inputs
            if isinstance(inputs, ApplyRecordsInputs):
                return inputs
            return ApplyRecordsInputs.from_json(thaw_json(inputs))
        if self.name == PUBLISH_RECORDS_OPERATION_NAME:
            inputs = self.inputs
            if isinstance(inputs, PublishRecordsInputs):
                return inputs
            return PublishRecordsInputs.from_json(thaw_json(inputs))
        if self.name == MERGE_COLLECTIONS_OPERATION_NAME:
            inputs = self.inputs
            if isinstance(inputs, MergeCollectionsInputs):
                return inputs
            return MergeCollectionsInputs.from_json(thaw_json(inputs))
        if self.name == INDEX_ENSURE_OPERATION_NAME:
            inputs = self.inputs
            if isinstance(inputs, IndexEnsureInputs):
                return inputs
            return IndexEnsureInputs.from_json(thaw_json(inputs))
        if self.name == INDEX_WRITE_OPERATION_NAME:
            inputs = self.inputs
            if isinstance(inputs, IndexWriteInputs):
                return inputs
            return IndexWriteInputs.from_json(thaw_json(inputs))
        if self.name == INDEX_SEARCH_OPERATION_NAME:
            inputs = self.inputs
            if isinstance(inputs, IndexSearchInputs):
                return inputs
            return IndexSearchInputs.from_json(thaw_json(inputs))
        body = parse_state_inputs(self.name, thaw_json(self.inputs))
        return StateOperationInputs(graph_id=str(body["graph_id"]), body=body)

    @property
    def operation(self) -> str:
        return _OPERATION_IDS.get(self.name, f"{self.name}.v{self.version}")

    @property
    def input_digest(self) -> str:
        if self.name in _V2_LOSSLESS_IDENTITY_OPERATIONS:
            return _lossless_sha256_hex(thaw_json(self.inputs), field_name="inputs")
        return sha256_hex(thaw_json(self.inputs))

    @property
    def idempotency_key(self) -> str:
        identity = {
            "operation": self.operation,
            "run_id": self.run_id,
            "invocation_id": self.invocation_id,
            "auth_scope": self.auth_scope,
        }
        if self.name in _V2_LOSSLESS_IDENTITY_OPERATIONS:
            return _lossless_sha256_hex(identity, field_name="identity")
        return sha256_hex(identity)

    @classmethod
    def map_candidates(
        cls,
        inputs: MapCandidatesInputs | Mapping[str, Any],
        *,
        auth_scope: str,
        run_id: str,
        invocation_id: str,
        budget: OperationBudget | Mapping[str, Any] | None = None,
        budget_invocation_id: str | None = None,
    ) -> OperationEnvelope:
        return cls(
            inputs=inputs,
            auth_scope=auth_scope,
            run_id=run_id,
            invocation_id=invocation_id,
            budget=budget,
            budget_invocation_id=budget_invocation_id,
        )

    @classmethod
    def similar_text(
        cls,
        inputs: SimilarTextInputs | Mapping[str, Any],
        *,
        auth_scope: str,
        run_id: str,
        invocation_id: str,
        budget: OperationBudget | Mapping[str, Any] | None = None,
    ) -> OperationEnvelope:
        return cls(
            inputs=inputs,
            name=SIMILAR_OPERATION_NAME,
            version=SIMILAR_OPERATION_VERSION,
            auth_scope=auth_scope,
            run_id=run_id,
            invocation_id=invocation_id,
            budget=budget,
        )

    @classmethod
    def similar_text_v2(
        cls,
        inputs: SimilarTextV2Inputs | Mapping[str, Any],
        *,
        auth_scope: str,
        run_id: str,
        invocation_id: str,
        budget: OperationBudget | Mapping[str, Any] | None = None,
    ) -> OperationEnvelope:
        return cls(
            inputs=inputs,
            name=SIMILAR_V2_OPERATION_NAME,
            version=SIMILAR_V2_OPERATION_VERSION,
            auth_scope=auth_scope,
            run_id=run_id,
            invocation_id=invocation_id,
            budget=budget,
        )

    @classmethod
    def similar_vectors(
        cls,
        inputs: SimilarVectorsInputs | Mapping[str, Any],
        *,
        auth_scope: str,
        run_id: str,
        invocation_id: str,
        budget: OperationBudget | Mapping[str, Any] | None = None,
    ) -> OperationEnvelope:
        return cls(
            inputs=inputs,
            name=SIMILAR_VECTORS_OPERATION_NAME,
            version=SIMILAR_VECTORS_OPERATION_VERSION,
            auth_scope=auth_scope,
            run_id=run_id,
            invocation_id=invocation_id,
            budget=budget,
        )

    @classmethod
    def graph_read(
        cls,
        inputs: GraphReadInputs | Mapping[str, Any],
        *,
        auth_scope: str,
        run_id: str,
        invocation_id: str,
        budget: OperationBudget | Mapping[str, Any] | None = None,
    ) -> OperationEnvelope:
        return cls(
            inputs=inputs,
            name=READ_OPERATION_NAME,
            version=READ_OPERATION_VERSION,
            auth_scope=auth_scope,
            run_id=run_id,
            invocation_id=invocation_id,
            budget=budget,
        )

    @classmethod
    def graph_read_edges(
        cls,
        inputs: GraphReadEdgesInputs | Mapping[str, Any],
        *,
        auth_scope: str,
        run_id: str,
        invocation_id: str,
        budget: OperationBudget | Mapping[str, Any] | None = None,
    ) -> OperationEnvelope:
        return cls(
            inputs=inputs,
            name=READ_EDGES_OPERATION_NAME,
            version=READ_EDGES_OPERATION_VERSION,
            auth_scope=auth_scope,
            run_id=run_id,
            invocation_id=invocation_id,
            budget=budget,
        )

    @classmethod
    def state_persist(
        cls,
        inputs: Mapping[str, Any],
        *,
        auth_scope: str,
        run_id: str,
        invocation_id: str,
        budget: OperationBudget | Mapping[str, Any] | None = None,
    ) -> OperationEnvelope:
        return cls(
            inputs=inputs,
            name=PERSIST_OPERATION_NAME,
            version=1,
            auth_scope=auth_scope,
            run_id=run_id,
            invocation_id=invocation_id,
            budget=budget,
        )

    @classmethod
    def state_restore(
        cls,
        inputs: Mapping[str, Any],
        *,
        auth_scope: str,
        run_id: str,
        invocation_id: str,
        budget: OperationBudget | Mapping[str, Any] | None = None,
    ) -> OperationEnvelope:
        return cls(
            inputs=inputs,
            name=RESTORE_OPERATION_NAME,
            version=1,
            auth_scope=auth_scope,
            run_id=run_id,
            invocation_id=invocation_id,
            budget=budget,
        )

    @classmethod
    def state_merge(
        cls,
        inputs: Mapping[str, Any],
        *,
        auth_scope: str,
        run_id: str,
        invocation_id: str,
        budget: OperationBudget | Mapping[str, Any] | None = None,
    ) -> OperationEnvelope:
        return cls(
            inputs=inputs,
            name=MERGE_OPERATION_NAME,
            version=1,
            auth_scope=auth_scope,
            run_id=run_id,
            invocation_id=invocation_id,
            budget=budget,
        )

    # ------------------------------------------------------------------
    # Landed ``graph.state.*`` compatibility aliases (owner decision F2).
    #
    # ``5b959d12`` / ``46ec527`` exposed these three names as the public
    # constructors for the landed content-addressed family.  They keep that
    # exact meaning here; they must never silently build the capability
    # ``graph.persist_state`` / ``restore_state`` / ``merge_collections``
    # family.  ``state_persist`` / ``state_restore`` / ``state_merge`` are the
    # preferred spellings; these aliases exist so a consumer of main's landed
    # API is not given a different operation and result type after the
    # fast-forward.
    # ------------------------------------------------------------------

    @classmethod
    def persist_state(
        cls,
        inputs: Mapping[str, Any],
        *,
        auth_scope: str,
        run_id: str,
        invocation_id: str,
        budget: OperationBudget | Mapping[str, Any] | None = None,
    ) -> OperationEnvelope:
        """Alias of :meth:`state_persist` for the landed ``graph.state.persist.v1``.

        This is the name main used at ``5b959d12``/``46ec527``.  It builds the
        landed family, not the capability ``graph.persist_state.v1`` family.
        """

        return cls.state_persist(
            inputs,
            auth_scope=auth_scope,
            run_id=run_id,
            invocation_id=invocation_id,
            budget=budget,
        )

    @classmethod
    def restore_state(
        cls,
        inputs: Mapping[str, Any],
        *,
        auth_scope: str,
        run_id: str,
        invocation_id: str,
        budget: OperationBudget | Mapping[str, Any] | None = None,
    ) -> OperationEnvelope:
        """Alias of :meth:`state_restore` for the landed ``graph.state.restore.v1``.

        This is the name main used at ``5b959d12``/``46ec527``.  It builds the
        landed family, not the capability ``graph.restore_state.v1`` family.
        """

        return cls.state_restore(
            inputs,
            auth_scope=auth_scope,
            run_id=run_id,
            invocation_id=invocation_id,
            budget=budget,
        )

    @classmethod
    def merge_collections(
        cls,
        inputs: Mapping[str, Any],
        *,
        auth_scope: str,
        run_id: str,
        invocation_id: str,
        budget: OperationBudget | Mapping[str, Any] | None = None,
    ) -> OperationEnvelope:
        """Alias of :meth:`state_merge` for the landed ``graph.collections.merge.v1``.

        This is the name main used at ``5b959d12``/``46ec527``.  It builds the
        landed family, not the capability ``graph.merge_collections.v1`` family.
        """

        return cls.state_merge(
            inputs,
            auth_scope=auth_scope,
            run_id=run_id,
            invocation_id=invocation_id,
            budget=budget,
        )

    # ------------------------------------------------------------------
    # Capability ``graph.*_state`` constructors.  Their operation ids are
    # distinct from the landed family, so their constructor names are
    # operation-qualified as well: ``graph_persist_state`` etc.
    # ------------------------------------------------------------------

    @classmethod
    def graph_persist_state(
        cls,
        inputs: PersistStateInputs | Mapping[str, Any],
        *,
        auth_scope: str,
        run_id: str,
        invocation_id: str,
        budget: OperationBudget | Mapping[str, Any] | None = None,
    ) -> OperationEnvelope:
        return cls(
            inputs=inputs,
            auth_scope=auth_scope,
            run_id=run_id,
            invocation_id=invocation_id,
            name=PERSIST_STATE_OPERATION_NAME,
            version=PERSIST_STATE_OPERATION_VERSION,
            budget=budget,
        )

    @classmethod
    def graph_restore_state(
        cls,
        inputs: RestoreStateInputs | Mapping[str, Any],
        *,
        auth_scope: str,
        run_id: str,
        invocation_id: str,
        budget: OperationBudget | Mapping[str, Any] | None = None,
    ) -> OperationEnvelope:
        return cls(
            inputs=inputs,
            auth_scope=auth_scope,
            run_id=run_id,
            invocation_id=invocation_id,
            name=RESTORE_STATE_OPERATION_NAME,
            version=RESTORE_STATE_OPERATION_VERSION,
            budget=budget,
        )

    @classmethod
    def graph_persist_state_v2(
        cls,
        inputs: PersistStateInputs | Mapping[str, Any],
        *,
        auth_scope: str,
        run_id: str,
        invocation_id: str,
        budget: OperationBudget | Mapping[str, Any] | None = None,
        budget_invocation_id: str | None = None,
    ) -> OperationEnvelope:
        return cls(
            inputs=inputs,
            auth_scope=auth_scope,
            run_id=run_id,
            invocation_id=invocation_id,
            name=PERSIST_STATE_V2_OPERATION_NAME,
            version=PERSIST_STATE_V2_OPERATION_VERSION,
            budget=budget,
            budget_invocation_id=budget_invocation_id,
        )

    @classmethod
    def graph_restore_state_v2(
        cls,
        inputs: RestoreStateV2Inputs | Mapping[str, Any],
        *,
        auth_scope: str,
        run_id: str,
        invocation_id: str,
        budget: OperationBudget | Mapping[str, Any] | None = None,
        budget_invocation_id: str | None = None,
    ) -> OperationEnvelope:
        return cls(
            inputs=inputs,
            auth_scope=auth_scope,
            run_id=run_id,
            invocation_id=invocation_id,
            name=RESTORE_STATE_V2_OPERATION_NAME,
            version=RESTORE_STATE_V2_OPERATION_VERSION,
            budget=budget,
            budget_invocation_id=budget_invocation_id,
        )

    @classmethod
    def graph_import_state(
        cls,
        inputs: ImportStateInputs | Mapping[str, Any],
        *,
        auth_scope: str,
        run_id: str,
        invocation_id: str,
        budget: OperationBudget | Mapping[str, Any] | None = None,
        budget_invocation_id: str | None = None,
    ) -> OperationEnvelope:
        return cls(
            inputs=inputs,
            auth_scope=auth_scope,
            run_id=run_id,
            invocation_id=invocation_id,
            name=IMPORT_STATE_OPERATION_NAME,
            version=IMPORT_STATE_OPERATION_VERSION,
            budget=budget,
            budget_invocation_id=budget_invocation_id,
        )

    @classmethod
    def graph_import_state_v2(
        cls,
        inputs: ImportStateInputs | Mapping[str, Any],
        *,
        auth_scope: str,
        run_id: str,
        invocation_id: str,
        budget: OperationBudget | Mapping[str, Any] | None = None,
        budget_invocation_id: str | None = None,
    ) -> OperationEnvelope:
        return cls(
            inputs=inputs,
            auth_scope=auth_scope,
            run_id=run_id,
            invocation_id=invocation_id,
            name=IMPORT_STATE_V2_OPERATION_NAME,
            version=IMPORT_STATE_V2_OPERATION_VERSION,
            budget=budget,
            budget_invocation_id=budget_invocation_id,
        )

    @classmethod
    def graph_apply_records(
        cls,
        inputs: ApplyRecordsInputs | Mapping[str, Any],
        *,
        auth_scope: str,
        run_id: str,
        invocation_id: str,
        budget: OperationBudget | Mapping[str, Any] | None = None,
        budget_invocation_id: str | None = None,
    ) -> OperationEnvelope:
        return cls(
            inputs=inputs,
            auth_scope=auth_scope,
            run_id=run_id,
            invocation_id=invocation_id,
            name=APPLY_RECORDS_OPERATION_NAME,
            version=APPLY_RECORDS_OPERATION_VERSION,
            budget=budget,
            budget_invocation_id=budget_invocation_id,
        )

    @classmethod
    def graph_publish_records(
        cls,
        inputs: PublishRecordsInputs | Mapping[str, Any],
        *,
        auth_scope: str,
        run_id: str,
        invocation_id: str,
        budget: OperationBudget | Mapping[str, Any] | None = None,
        budget_invocation_id: str | None = None,
    ) -> OperationEnvelope:
        return cls(
            inputs=inputs,
            auth_scope=auth_scope,
            run_id=run_id,
            invocation_id=invocation_id,
            name=PUBLISH_RECORDS_OPERATION_NAME,
            version=PUBLISH_RECORDS_OPERATION_VERSION,
            budget=budget,
            budget_invocation_id=budget_invocation_id,
        )

    @classmethod
    def graph_merge_collections(
        cls,
        inputs: MergeCollectionsInputs | Mapping[str, Any],
        *,
        auth_scope: str,
        run_id: str,
        invocation_id: str,
        budget: OperationBudget | Mapping[str, Any] | None = None,
    ) -> OperationEnvelope:
        return cls(
            inputs=inputs,
            auth_scope=auth_scope,
            run_id=run_id,
            invocation_id=invocation_id,
            name=MERGE_COLLECTIONS_OPERATION_NAME,
            version=MERGE_COLLECTIONS_OPERATION_VERSION,
            budget=budget,
        )

    @classmethod
    def graph_index_ensure(
        cls,
        inputs: IndexEnsureInputs | Mapping[str, Any],
        *,
        auth_scope: str,
        run_id: str,
        invocation_id: str,
        budget: OperationBudget | Mapping[str, Any] | None = None,
        budget_invocation_id: str | None = None,
    ) -> OperationEnvelope:
        return cls(
            inputs=inputs,
            auth_scope=auth_scope,
            run_id=run_id,
            invocation_id=invocation_id,
            name=INDEX_ENSURE_OPERATION_NAME,
            version=INDEX_ENSURE_OPERATION_VERSION,
            budget=budget,
            budget_invocation_id=budget_invocation_id,
        )

    @classmethod
    def graph_index_write(
        cls,
        inputs: IndexWriteInputs | Mapping[str, Any],
        *,
        auth_scope: str,
        run_id: str,
        invocation_id: str,
        budget: OperationBudget | Mapping[str, Any] | None = None,
        budget_invocation_id: str | None = None,
    ) -> OperationEnvelope:
        return cls(
            inputs=inputs,
            auth_scope=auth_scope,
            run_id=run_id,
            invocation_id=invocation_id,
            name=INDEX_WRITE_OPERATION_NAME,
            version=INDEX_WRITE_OPERATION_VERSION,
            budget=budget,
            budget_invocation_id=budget_invocation_id,
        )

    @classmethod
    def graph_index_search(
        cls,
        inputs: IndexSearchInputs | Mapping[str, Any],
        *,
        auth_scope: str,
        run_id: str,
        invocation_id: str,
        budget: OperationBudget | Mapping[str, Any] | None = None,
        budget_invocation_id: str | None = None,
    ) -> OperationEnvelope:
        return cls(
            inputs=inputs,
            auth_scope=auth_scope,
            run_id=run_id,
            invocation_id=invocation_id,
            name=INDEX_SEARCH_OPERATION_NAME,
            version=INDEX_SEARCH_OPERATION_VERSION,
            budget=budget,
            budget_invocation_id=budget_invocation_id,
        )

    def to_json(self) -> dict[str, Any]:
        budget = (
            self.budget.to_json()
            if isinstance(self.budget, OperationBudget)
            else None
        )
        document = {
            "name": self.name,
            "version": self.version,
            "operation": self.operation,
            "inputs": thaw_json(self.inputs),
            "auth_scope": self.auth_scope,
            "run_id": self.run_id,
            "invocation_id": self.invocation_id,
            "idempotency_key": self.idempotency_key,
            "input_digest": self.input_digest,
            "budget": budget,
        }
        if self.budget_invocation_id is not None:
            document["budget_invocation_id"] = self.budget_invocation_id
        return document


@dataclass(frozen=True, slots=True)
class OperationEvent:
    """One ordered execution event suitable for a future GUI event stream."""

    sequence: int
    kind: str
    operation: str
    run_id: str
    invocation_id: str
    auth_scope: str
    ok: bool = True
    error: str | None = None
    metadata: Mapping[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        _require_int(self.sequence, "sequence", minimum=0)
        _require_text(self.kind, "kind")
        _require_text(self.operation, "operation")
        _require_text(self.run_id, "run_id")
        _require_text(self.invocation_id, "invocation_id")
        _require_text(self.auth_scope, "auth_scope")
        if not isinstance(self.ok, bool):
            raise OperationInputError("ok must be a boolean", path="ok")
        if self.error is not None and not isinstance(self.error, str):
            raise OperationInputError(
                "error must be a string or None", path="error"
            )
        if not isinstance(self.metadata, Mapping):
            raise OperationInputError("metadata must be a mapping", path="metadata")
        if any(not isinstance(key, str) for key in self.metadata):
            raise OperationInputError(
                "metadata keys must be strings", path="metadata"
            )
        _require_json(dict(self.metadata), "metadata")
        object.__setattr__(
            self, "metadata", _freeze_mapping(dict(self.metadata), "metadata")
        )

    def to_json(self) -> dict[str, Any]:
        return {
            "sequence": self.sequence,
            "kind": self.kind,
            "operation": self.operation,
            "run_id": self.run_id,
            "invocation_id": self.invocation_id,
            "auth_scope": self.auth_scope,
            "ok": self.ok,
            "error": self.error,
            "metadata": thaw_json(self.metadata),
        }

    @classmethod
    def from_json(cls, value: object) -> OperationEvent:
        if not isinstance(value, Mapping):
            raise OperationJournalError("journal event must be a mapping")
        required = {
            "sequence",
            "kind",
            "operation",
            "run_id",
            "invocation_id",
            "auth_scope",
        }
        missing = required - set(value)
        if missing:
            raise OperationJournalError(
                f"journal event is missing fields: {sorted(missing)}"
            )
        return cls(
            sequence=value["sequence"],  # type: ignore[arg-type]
            kind=value["kind"],  # type: ignore[arg-type]
            operation=value["operation"],  # type: ignore[arg-type]
            run_id=value["run_id"],  # type: ignore[arg-type]
            invocation_id=value["invocation_id"],  # type: ignore[arg-type]
            auth_scope=value["auth_scope"],  # type: ignore[arg-type]
            ok=value.get("ok", True),  # type: ignore[arg-type]
            error=value.get("error"),  # type: ignore[arg-type]
            metadata=value.get("metadata") or {},  # type: ignore[arg-type]
        )


class OperationEventSink(Protocol):
    """Receives one execution event per appended journal event."""

    def emit(self, event: OperationEvent) -> None: ...


class MemoryOperationEventSink:
    """Reference sink for tests and future GUI scaffolding."""

    def __init__(self) -> None:
        self.events: list[OperationEvent] = []

    def emit(self, event: OperationEvent) -> None:
        self.events.append(event)


class OperationJournal(Protocol):
    """Append-only, idempotency-keyed journal for operation events."""

    async def append(self, key: str, event: Mapping[str, Any]) -> None: ...

    async def read(self, key: str) -> list[dict[str, Any]]: ...


class MemoryOperationJournal:
    """In-process reference journal; tests only, not a durable store."""

    def __init__(self) -> None:
        self._events: dict[str, list[dict[str, Any]]] = {}

    async def append(self, key: str, event: Mapping[str, Any]) -> None:
        if not isinstance(key, str) or not key:
            raise OperationJournalError("journal key must be a non-empty string")
        stored = thaw_json(dict(event))
        self._events.setdefault(key, []).append(stored)

    async def read(self, key: str) -> list[dict[str, Any]]:
        return [thaw_json(event) for event in self._events.get(key, ())]

    async def events(self, key: str) -> list[dict[str, Any]]:
        return await self.read(key)

    def keys(self) -> tuple[str, ...]:
        return tuple(sorted(self._events))


class RunStoreOperationJournal:
    """Operation journal over a namespaced ``RunStore`` journal list.

    It adds no store, but it does add a namespace.  Operation events use their
    own ``<run_id>:graph_operation`` journal key so ``RunStore.load_journal``
    for the runtime's run id never returns them.  Mixing these event kinds into
    the runtime's closed journal v1 vocabulary would make the next
    ``WorkflowRunner.resume`` fail closed.  A host must serialize appends for
    one namespaced run; the journal API is append-only per key.
    """

    def __init__(
        self,
        store: Any,
        run_id: str,
        *,
        namespace: str = GRAPH_OPERATION_JOURNAL_NAMESPACE,
    ) -> None:
        if not callable(getattr(store, "save_journal", None)) or not callable(
            getattr(store, "load_journal", None)
        ):
            raise OperationJournalError(
                "RunStore must implement save_journal/load_journal"
            )
        run_id = _require_text(run_id, "run_id")
        namespace = _require_text(namespace, "namespace")
        self._store = store
        self._journal_run_id = f"{run_id}:{namespace}"
        self._key_field = JOURNAL_KEY_FIELD

    @property
    def journal_run_id(self) -> str:
        """The namespaced RunStore journal key used for operation events."""

        return self._journal_run_id

    async def append(self, key: str, event: Mapping[str, Any]) -> None:
        events = await self._store.load_journal(self._journal_run_id)
        stored = thaw_json(dict(event))
        stored[self._key_field] = key
        events.append(stored)
        await self._store.save_journal(self._journal_run_id, events)

    async def read(self, key: str) -> list[dict[str, Any]]:
        events = await self._store.load_journal(self._journal_run_id)
        return [
            thaw_json(event)
            for event in events
            if str(event.get(self._key_field, "")) == key
        ]


@dataclass(frozen=True, slots=True)
class OperationResult:
    """Recorded outcome of one operation invocation."""

    operation: str
    version: int
    idempotency_key: str
    run_id: str
    invocation_id: str
    auth_scope: str
    value: (
        MapCandidatesResult
        | SimilarTextResult
        | SimilarTextV2Result
        | SimilarVectorsResult
        | GraphReadResult
        | GraphReadEdgesResult
        | StateOperationValue
        | PersistStateResult
        | RestoreStateResult
        | PersistStateV2Result
        | RestoreStateV2Result
        | ImportStateResult
        | ImportStateV2Result
        | ApplyRecordsResult
        | PublishRecordsResult
        | MergeCollectionsResult
        | IndexEnsureResult
        | IndexWriteResult
        | IndexSearchResult
    )
    events: tuple[OperationEvent, ...]
    replayed: bool = False
    budget_spent_milli: int | None = None
    state_session: str = ""
    ok: bool = True

    @property
    def graph_id(self) -> str:
        return self.value.graph_id

    @property
    def mapping(self) -> Mapping[str, tuple[str, ...]]:
        if not isinstance(self.value, MapCandidatesResult):
            raise AttributeError(
                "mapping is only defined for graph.map_candidates.v1 results"
            )
        return self.value.mapping


class GraphOperationRunner:
    """Execute ``graph.map_candidates.v1`` through a merged ``GraphBoundary``.

    Order is part of the contract: authorize, replay when a result marker exists,
    preflight capability, reserve budget, append ``started`` before the adapter,
    call the adapter, record the exact result, then settle budget.  A recorded
    ``started`` without ``result`` fails closed on replay; the adapter is never
    re-run to discover what happened.
    """

    def __init__(
        self,
        boundary: GraphBoundary,
        *,
        journal: OperationJournal,
        authorized_scopes: Collection[str],
        budget: RuntimeBudget | None = None,
        events: OperationEventSink | None = None,
        max_pages: int = 100,
        active_run_id: str | None = None,
        artifact_store: ArtifactStore | None = None,
    ) -> None:
        if not isinstance(boundary, GraphBoundary):
            raise TypeError("boundary must be a GraphBoundary")
        if isinstance(authorized_scopes, str) or not isinstance(
            authorized_scopes, Collection
        ):
            raise OperationAuthorizationError(
                "authorized_scopes must be a collection of scope strings"
            )
        scopes = frozenset(
            _require_text(scope, "authorized_scopes")
            for scope in authorized_scopes
        )
        if not scopes:
            raise OperationAuthorizationError(
                "authorized_scopes must not be empty"
            )
        _require_int(max_pages, "max_pages", minimum=1)
        self._boundary = boundary
        self._journal = journal
        self._authorized_scopes = scopes
        self._budget = budget
        self._events = events
        self._max_pages = max_pages
        self._active_run_id = (
            None if active_run_id is None else _require_text(active_run_id, "run_id")
        )
        self.state_store = ContentAddressedStateStore()
        # Optional host-injected durable artifact store for v2 state
        # operations. There is no implicit in-memory fallback for v2.
        self.artifact_store = artifact_store
        # Sink failures are observability loss, not operation failures.
        self._sink_errors: list[tuple[OperationEvent, BaseException]] = []

    @property
    def boundary(self) -> GraphBoundary:
        return self._boundary

    @property
    def sink_errors(self) -> tuple[BaseException, ...]:
        """Event-sink failures observed so far; they never change execution."""

        return tuple(error for _, error in self._sink_errors)

    async def run(
        self,
        envelope: OperationEnvelope,
        *,
        cancel: asyncio.Event | None = None,
    ) -> OperationResult:
        return await self.execute(envelope, cancel=cancel)

    async def execute(
        self,
        envelope: OperationEnvelope,
        *,
        cancel: asyncio.Event | None = None,
    ) -> OperationResult:
        if not isinstance(envelope, OperationEnvelope):
            raise TypeError("envelope must be an OperationEnvelope")
        if envelope.name == READ_EDGES_OPERATION_NAME:
            await self._preflight_read_edges_authorization(envelope)
            # Authorized + MemoryOperationJournal. Capability, then session,
            # then adapter. Durable journals never reach this point.
            capability_error = self._missing_capability(envelope)
            if capability_error is not None:
                await self._record_unscoped_read_edges_event(
                    envelope,
                    EVENT_CAPABILITY_MISMATCH,
                    str(capability_error),
                    metadata={"capability": capability_error.capability},
                )
                raise capability_error
        if envelope.name in _STATE_OPERATIONS and (
            self._active_run_id is None or envelope.run_id != self._active_run_id
        ):
            raise OperationAuthorizationError(
                "no active invocation", path="invocation_id"
            )
        if (
            envelope.name in _CAPABILITY_STATE_OPERATION_NAMES
            or envelope.name == READ_OPERATION_NAME
            or envelope.name == READ_EDGES_OPERATION_NAME
        ):
            if (
                self._active_run_id is not None
                and envelope.run_id != self._active_run_id
            ):
                raise OperationAuthorizationError(
                    f"envelope run {envelope.run_id!r} is not the active run "
                    f"{self._active_run_id!r}",
                    path="run_id",
                )
        state_session = (
            await self._boundary.resolve_state_session(envelope.run_id)
            if self._boundary.state_session_required
            else None
        )
        session_id = state_session.session_id if state_session is not None else ""
        key = scoped_identity(
            envelope.idempotency_key,
            purpose="graph_operation_journal",
            session_id=session_id,
        )
        base_budget_invocation_id = (
            envelope.budget_invocation_id or envelope.invocation_id
        )
        effective_budget_invocation_id = scoped_identity(
            base_budget_invocation_id,
            purpose="graph_operation_budget",
            session_id=session_id,
        )
        if state_session is not None and self._budget is not None:
            ensure_no_pending_state_holds(
                self._budget,
                run_id=envelope.run_id,
                logical_invocation_id=base_budget_invocation_id,
                state_session=session_id,
                invocation_id=effective_budget_invocation_id,
            )
        recorded = await self._read(key)
        recorded_events = tuple(self._parse_event(event) for event in recorded)

        # Authorization is checked before replay so a different scope can never
        # read a recorded result by reusing a run/invocation id.
        if envelope.auth_scope not in self._authorized_scopes:
            await self._append(
                key,
                self._event(
                    len(recorded_events),
                    EVENT_AUTHORIZATION_DENIED,
                    envelope,
                    ok=False,
                    error=f"scope {envelope.auth_scope!r} is not authorized",
                ),
            )
            raise OperationAuthorizationError(
                f"scope {envelope.auth_scope!r} is not authorized for "
                f"{envelope.operation}"
            )

        result_event = next(
            (event for event in recorded_events if event.kind == EVENT_RESULT),
            None,
        )
        if result_event is not None:
            return self._replay(
                envelope,
                key,
                recorded_events,
                result_event,
                state_session=session_id,
            )
        if any(event.kind == EVENT_STARTED for event in recorded_events):
            raise OperationReplayError(
                f"operation {envelope.operation!r} started but has no recorded "
                "result; refusing to re-run the adapter"
            )
        if any(event.kind in _POST_START_EVENTS for event in recorded_events):
            raise OperationReplayError(
                "journal has post-start events without a start/result marker"
            )
        for event in recorded_events:
            recorded_digest = event.metadata.get("input_digest")
            if (
                isinstance(recorded_digest, str)
                and recorded_digest != envelope.input_digest
            ):
                raise OperationReplayError(
                    "same idempotency key has a different input_digest"
                )
        rejected = next(
            (
                event
                for event in recorded_events
                if event.kind == EVENT_INPUT_REJECTED
            ),
            None,
        )
        if rejected is not None:
            _raise_recorded_rejection(rejected)

        expected_graph = envelope.parsed_inputs.graph_id
        if self._boundary.graph_id != expected_graph:
            error = OperationGraphMismatchError(
                f"envelope graph {expected_graph!r} is not the open boundary "
                f"graph {self._boundary.graph_id!r}"
            )
            await self._append(
                key,
                self._event(
                    len(recorded_events),
                    EVENT_GRAPH_MISMATCH,
                    envelope,
                    ok=False,
                    error=str(error),
                ),
            )
            raise error

        prepared: PreparedRestore | ArtifactDraft | None = None
        if envelope.name in {RESTORE_OPERATION_NAME, MERGE_OPERATION_NAME}:
            parsed_state = envelope.parsed_inputs
            if not isinstance(parsed_state, StateOperationInputs):
                raise OperationInputError("format", path="format")
            try:
                if envelope.name == RESTORE_OPERATION_NAME:
                    prepared = prepare_restore(parsed_state.body, self.state_store)
                else:
                    prepared = prepare_merge(parsed_state.body, self.state_store)
            except GraphStateRejected as exc:
                await self._append(
                    key,
                    self._event(
                        len(recorded_events),
                        EVENT_INPUT_REJECTED,
                        envelope,
                        ok=False,
                        error="FORBIDDEN" if exc.code == "forbidden" else exc.code,
                        metadata={
                            "reason": exc.code,
                            "input_digest": envelope.input_digest,
                        },
                    ),
                )
                raise _state_error(exc) from exc

        # The host-supplied adapter path for the graph.persist_state /
        # restore_state / merge_collections family fails closed with a named
        # cause before ``started``.  The ``adapter_failed`` marker is recorded
        # under the idempotency key, but that key is not consumed: no adapter
        # effect happened, and EVENT_ADAPTER_FAILED is deliberately not a
        # post-start event, so a retry with the same invocation id re-runs the
        # fail-closed preflight.  A real post-start failure also records
        # EVENT_STARTED and is refused as an unfinished replay.
        if envelope.operation in _CAPABILITY_STATE_OPERATION_IDS:
            adapter_error = self._invalid_adapter(envelope.operation)
            if adapter_error is not None:
                await self._append(
                    key,
                    self._event(
                        len(recorded_events),
                        EVENT_ADAPTER_FAILED,
                        envelope,
                        ok=False,
                        error=str(adapter_error),
                        metadata={"cause": adapter_error.cause},
                    ),
                )
                raise adapter_error

        if envelope.operation in _STATE_REFERENCE_OPERATION_IDS:
            store_error = self._invalid_artifact_store(envelope.operation)
            if store_error is not None:
                await self._append(
                    key,
                    self._event(
                        len(recorded_events),
                        EVENT_ARTIFACT_STORE_FAILED,
                        envelope,
                        ok=False,
                        error=str(store_error),
                        metadata={
                            "cause": store_error.cause,
                            "input_digest": envelope.input_digest,
                        },
                    ),
                )
                raise store_error

        # Capabilities are required before ``started`` so a refusal cannot burn a key.
        # ``graph.read_edges.v1`` already authorized and preflighted before
        # state-session resolution; a second check here is a no-op when that
        # passed.
        capability_error = self._missing_capability(envelope)
        if capability_error is not None:
            await self._append(
                key,
                self._event(
                    len(recorded_events),
                    EVENT_CAPABILITY_MISMATCH,
                    envelope,
                    ok=False,
                    error=str(capability_error),
                    metadata={"capability": capability_error.capability},
                ),
            )
            raise capability_error

        if (
            envelope.name in _IMPORT_OPERATION_NAMES
            or envelope.name == APPLY_RECORDS_OPERATION_NAME
            or (
                envelope.name
                in {INDEX_ENSURE_OPERATION_NAME, INDEX_WRITE_OPERATION_NAME}
                and self._boundary.capabilities.supports("private_run_backend")
            )
        ):
            try:
                await self._boundary.verify_private_backend()
            except Exception as exc:  # noqa: BLE001 - grant preflight fails closed
                await self._append(
                    key,
                    self._event(
                        len(recorded_events),
                        EVENT_ADAPTER_FAILED,
                        envelope,
                        ok=False,
                        error=_describe(exc),
                        metadata={"cause": "private_backend_grant_invalid"},
                    ),
                )
                raise

        if cancel is not None and cancel.is_set():
            await self._append(
                key,
                self._event(
                    len(recorded_events),
                    EVENT_CANCELLED,
                    envelope,
                    ok=False,
                    error="cancelled before dispatch",
                ),
            )
            raise OperationCancelled()

        events = list(recorded_events)

        async def record(
            kind: str,
            *,
            ok: bool = True,
            error: str | None = None,
            metadata: Mapping[str, Any] | None = None,
        ) -> OperationEvent:
            event = self._event(
                len(events),
                kind,
                envelope,
                ok=ok,
                error=error,
                metadata=metadata,
            )
            await self._append(key, event)
            events.append(event)
            return event

        await record(EVENT_AUTHORIZED, metadata={"operation": envelope.operation})

        reservation: BudgetReservation | None = None
        budget_account: str | None = None
        started = False
        starting_effect = False
        try:
            if self._budget is not None or envelope.budget is not None:
                if self._budget is None or envelope.budget is None:
                    await record(
                        EVENT_BUDGET_REFUSED,
                        ok=False,
                        error="both the envelope budget and the runner budget are required",
                    )
                    raise OperationBudgetRefused(
                        "graph operations require an envelope budget and a runtime budget"
                    )
                if envelope.budget.account != self._budget.account:
                    await record(
                        EVENT_BUDGET_REFUSED,
                        ok=False,
                        error="budget account does not match the runner account",
                    )
                    raise OperationAuthorizationError(
                        f"budget account {envelope.budget.account!r} does not match "
                        f"runner account {self._budget.account!r}",
                        path="budget.account",
                    )
                budget_account = envelope.budget.account
                request = BudgetRequest(
                    run_id=envelope.run_id,
                    invocation_id=effective_budget_invocation_id,
                    node_id=envelope.operation,
                    kind="graph_operation",
                    name=envelope.operation,
                    input=thaw_json(envelope.inputs),
                    logical_invocation_id=base_budget_invocation_id,
                    state_session=session_id,
                )
                try:
                    reservation = self._budget.reserve(request)
                except BudgetError as exc:
                    await record(EVENT_BUDGET_REFUSED, ok=False, error=str(exc))
                    raise
                if reservation is None:
                    await record(
                        EVENT_BUDGET_FREE, metadata={"account": budget_account}
                    )
                else:
                    if (
                        envelope.budget.limit_milli is not None
                        and reservation.reserved_milli
                        > envelope.budget.limit_milli
                    ):
                        await record(
                            EVENT_BUDGET_REFUSED,
                            ok=False,
                            error="reservation exceeds the envelope budget limit",
                        )
                        raise OperationBudgetRefused(
                            f"reservation {reservation.reserved_milli} exceeds "
                            f"envelope limit {envelope.budget.limit_milli}"
                        )
                    await record(
                        EVENT_BUDGET_RESERVED,
                        metadata={
                            "account": budget_account,
                            "amount_milli": reservation.reserved_milli,
                        },
                    )

            if cancel is not None and cancel.is_set():
                await record(
                    EVENT_CANCELLED,
                    ok=False,
                    error="cancelled before the adapter effect",
                )
                raise OperationCancelled()

            starting_effect = True
            await record(
                EVENT_STARTED,
                metadata={"input_digest": envelope.input_digest},
            )
            started = True
            starting_effect = False
        except BaseException as exc:
            # ``CancelledError`` is a BaseException.  No hold may be left as an
            # invisible RESERVED.  Before the started append is known to have
            # committed, release the unused hold; while it may have committed,
            # keep it pending for host reconciliation.
            if reservation is not None and self._budget is not None:
                if starting_effect:
                    self._budget.mark_pending(reservation)
                else:
                    try:
                        self._budget.release(reservation)
                    except Exception as release_error:  # noqa: BLE001
                        exc.add_note(
                            f"budget release failed: {release_error}"
                        )
            raise
        settled = False
        try:
            try:
                value = await self._dispatch(envelope, prepared)
                if state_session is not None:
                    await self._require_unchanged_state_session(
                        state_session, envelope.run_id
                    )
            except asyncio.CancelledError as exc:
                await self._record_cancelled_safely(key, record, exc)
                if reservation is not None and self._budget is not None:
                    self._budget.mark_pending(reservation)
                settled = True
                raise
            except OperationCancelled as exc:
                await record(EVENT_CANCELLED, ok=False, error=str(exc))
                if reservation is not None and self._budget is not None:
                    self._budget.mark_pending(reservation)
                settled = True
                raise
            except UnsupportedCapabilityError as exc:
                await record(
                    EVENT_CAPABILITY_MISMATCH,
                    ok=False,
                    error=str(exc),
                    metadata={"capability": exc.capability},
                )
                await self._settle_failure(reservation, exc)
                settled = True
                raise OperationCapabilityError(
                    exc.capability, adapter=exc.adapter
                ) from exc
            except OperationArtifactError as exc:
                await record(
                    EVENT_ARTIFACT_STORE_FAILED,
                    ok=False,
                    error=_describe(exc),
                    metadata={"cause": exc.cause},
                )
                await self._settle_failure(reservation, exc)
                settled = True
                raise
            except StateSessionError as exc:
                await record(
                    EVENT_ADAPTER_FAILED,
                    ok=False,
                    error=_describe(exc),
                    metadata={"cause": exc.reason},
                )
                if reservation is not None and self._budget is not None:
                    self._budget.mark_pending(reservation)
                settled = True
                raise
            except (
                OperationImportMutationError,
                OperationApplyMutationError,
                OperationPublishMutationError,
                OperationIndexMutationError,
            ) as exc:
                await record(
                    EVENT_ADAPTER_FAILED,
                    ok=False,
                    error=_describe(exc),
                    metadata={"cause": exc.cause},
                )
                if reservation is not None and self._budget is not None:
                    self._budget.mark_pending(reservation)
                settled = True
                raise
            except Exception as exc:
                await record(
                    EVENT_ADAPTER_FAILED, ok=False, error=_describe(exc)
                )
                await self._settle_failure(reservation, exc)
                settled = True
                raise

            await record(
                EVENT_ADAPTER_COMPLETED,
                metadata=self._completed_metadata(value),
            )
            # Record the exact result before settlement: the adapter effect is
            # the thing replay must never repeat, even if metering then fails.
            # Hosts reading TextUnit node content via graph.read.v1 MUST use an
            # ephemeral MemoryOperationJournal; a durable RunStore journal of
            # this event would persist full node properties.
            await record(
                EVENT_RESULT,
                metadata={
                    "value": value.to_json(),
                    "input_digest": envelope.input_digest,
                    "auth_scope": envelope.auth_scope,
                },
            )

            spent: int | None = None
            settlement_error: Exception | None = None
            if reservation is not None and self._budget is not None:
                try:
                    self._budget.settle(
                        reservation,
                        BudgetOutcome(
                            ok=True,
                            value=_budget_settlement_value(envelope.name, value),
                        ),
                    )
                except Exception as exc:  # noqa: BLE001 - result already committed
                    settlement_error = exc
                    settled = True
                    await record(
                        EVENT_BUDGET_FAILED, ok=False, error=_describe(exc)
                    )
                else:
                    spent = reservation.spent_milli
                    settled = True
                    await record(
                        EVENT_BUDGET_SETTLED,
                        metadata={
                            "account": budget_account,
                            "spent_milli": spent,
                        },
                    )
            if settlement_error is None:
                await record(
                    EVENT_COMPLETED, metadata={"budget_spent_milli": spent}
                )

            result = OperationResult(
                operation=envelope.operation,
                version=envelope.version,
                idempotency_key=key,
                run_id=envelope.run_id,
                invocation_id=envelope.invocation_id,
                auth_scope=envelope.auth_scope,
                value=value,
                events=tuple(events),
                replayed=False,
                budget_spent_milli=spent,
                state_session=session_id,
            )
            if settlement_error is not None:
                raise settlement_error
            return result
        finally:
            # A failure after ``started`` may follow an adapter effect.  Keep a
            # possibly billed hold pending instead of silently releasing it.
            if (
                started
                and not settled
                and reservation is not None
                and self._budget is not None
            ):
                self._budget.mark_pending(reservation)

    async def _read(self, key: str) -> list[dict[str, Any]]:
        try:
            events = await self._journal.read(key)
        except GraphOperationError:
            raise
        except Exception as exc:  # noqa: BLE001 - fail closed at the journal edge
            raise OperationJournalError(f"journal read failed: {exc}") from exc
        if not isinstance(events, Sequence) or isinstance(events, str):
            raise OperationJournalError(
                "journal read did not return a sequence"
            )
        normalized: list[dict[str, Any]] = []
        for event in events:
            if not isinstance(event, Mapping):
                raise OperationJournalError(
                    "journal read returned a non-mapping event"
                )
            normalized.append(thaw_json(dict(event)))
        return normalized

    def _parse_event(self, event: Mapping[str, Any]) -> OperationEvent:
        try:
            return OperationEvent.from_json(event)
        except GraphOperationError:
            raise
        except Exception as exc:  # noqa: BLE001 - corrupt journal fails closed
            raise OperationJournalError(
                f"journal event is malformed: {exc}"
            ) from exc

    async def _append(self, key: str, event: OperationEvent) -> None:
        try:
            await self._journal.append(key, event.to_json())
        except GraphOperationError:
            raise
        except Exception as exc:  # noqa: BLE001 - fail closed at the journal edge
            raise OperationJournalError(
                f"journal append failed: {exc}"
            ) from exc
        if self._events is not None:
            try:
                self._events.emit(_sink_visible_event(event))
            except Exception as exc:  # noqa: BLE001 - observability only
                # The durable journal already has this event.  A GUI sink must
                # never turn a never-started operation into a blocked delivery.
                self._sink_errors.append((event, exc))

    def _event(
        self,
        sequence: int,
        kind: str,
        envelope: OperationEnvelope,
        *,
        ok: bool = True,
        error: str | None = None,
        metadata: Mapping[str, Any] | None = None,
    ) -> OperationEvent:
        return OperationEvent(
            sequence=sequence,
            kind=kind,
            operation=envelope.operation,
            run_id=envelope.run_id,
            invocation_id=envelope.invocation_id,
            auth_scope=envelope.auth_scope,
            ok=ok,
            error=error,
            metadata=dict(metadata or {}),
        )

    async def _record_cancelled_safely(
        self,
        key: str,
        record: Any,
        exc: BaseException,
    ) -> None:
        try:
            await record(EVENT_CANCELLED, ok=False, error=_describe(exc))
        except Exception as journal_error:  # noqa: BLE001 - keep cancellation visible
            exc.add_note(
                f"journal append failed during cancellation: {journal_error}"
            )

    async def _settle_failure(
        self,
        reservation: BudgetReservation | None,
        error: BaseException,
    ) -> None:
        if reservation is None or self._budget is None:
            return
        payload = {
            "kind": getattr(error, "kind", "handler"),
            "message": str(error),
            "path": getattr(error, "path", ""),
        }
        try:
            self._budget.settle(
                reservation, BudgetOutcome(ok=False, error=payload)
            )
        except Exception as settle_error:  # noqa: BLE001 - preserve adapter error
            error.add_note(f"budget settlement failed: {settle_error}")

    async def _preflight_read_edges_authorization(
        self, envelope: OperationEnvelope
    ) -> None:
        """Refuse run, scope, graph, and durable journals before capability.

        Order, with no durable journal I/O on any path:

        1. ``active_run_id`` (zero journal I/O).
        2. Journal type / durable-gate, computed without I/O.
        3. ``auth_scope`` then ``graph_id``. The auth/graph error is raised
           even when the journal is durable. Denial receipts
           (``authorization_denied`` / ``graph_mismatch``) are written only
           to an ephemeral ``MemoryOperationJournal``.
        4. Authorized + durable journal raises ``OperationJournalError``
           without journal or adapter I/O.
        """

        if (
            self._active_run_id is not None
            and envelope.run_id != self._active_run_id
        ):
            raise OperationAuthorizationError(
                f"envelope run {envelope.run_id!r} is not the active run "
                f"{self._active_run_id!r}",
                path="run_id",
            )
        ephemeral = _is_ephemeral_read_edges_journal(self._journal)
        if envelope.auth_scope not in self._authorized_scopes:
            if ephemeral:
                await self._record_unscoped_read_edges_event(
                    envelope,
                    EVENT_AUTHORIZATION_DENIED,
                    f"scope {envelope.auth_scope!r} is not authorized",
                )
            raise OperationAuthorizationError(
                f"scope {envelope.auth_scope!r} is not authorized for "
                f"{envelope.operation}"
            )
        expected_graph = envelope.parsed_inputs.graph_id
        if self._boundary.graph_id != expected_graph:
            error = OperationGraphMismatchError(
                f"envelope graph {expected_graph!r} is not the open boundary "
                f"graph {self._boundary.graph_id!r}"
            )
            if ephemeral:
                await self._record_unscoped_read_edges_event(
                    envelope, EVENT_GRAPH_MISMATCH, str(error)
                )
            raise error
        if not ephemeral:
            _require_ephemeral_read_edges_journal(self._journal)

    async def _record_unscoped_read_edges_event(
        self,
        envelope: OperationEnvelope,
        kind: str,
        error: str,
        *,
        metadata: Mapping[str, Any] | None = None,
    ) -> None:
        if not _is_ephemeral_read_edges_journal(self._journal):
            raise OperationJournalError(
                "graph.read_edges.v1 must not write a durable journal"
            )
        key = scoped_identity(
            envelope.idempotency_key,
            purpose="graph_operation_journal",
            session_id="",
        )
        recorded = await self._read(key)
        await self._append(
            key,
            self._event(
                len(recorded),
                kind,
                envelope,
                ok=False,
                error=error,
                metadata=metadata,
            ),
        )

    def _missing_capability(
        self, envelope: OperationEnvelope
    ) -> OperationCapabilityError | None:
        """Return the first missing capability without touching the adapter."""

        for capability in _required_capabilities(envelope.name):
            if not self._boundary.capabilities.supports(capability):
                return OperationCapabilityError(
                    capability,
                    adapter=self._boundary.adapter.name,
                    operation=envelope.name,
                )
        return None

    def _invalid_adapter(self, operation: str) -> OperationAdapterError | None:
        """Return a named-cause error when the boundary's adapter is unusable."""

        adapter = self._boundary.adapter
        if adapter is None:
            return OperationAdapterError(
                f"adapter_absent: no graph adapter is supplied for {operation}",
                path="adapter",
                cause="adapter_absent",
            )
        name = getattr(adapter, "name", None)
        capabilities = getattr(adapter, "capabilities", None)
        if (
            not isinstance(name, str)
            or not name.strip()
            or not isinstance(capabilities, GraphCapabilities)
        ):
            label = name if isinstance(name, str) and name else type(adapter).__name__
            return OperationAdapterError(
                f"adapter_invalid: adapter {label!r} does not expose a name and "
                f"GraphCapabilities for {operation}",
                path="adapter",
                cause="adapter_invalid",
            )
        for capability in _OPERATION_SPECS[operation].capabilities:
            for method in _ADAPTER_METHODS.get(capability, ()):
                if not callable(getattr(adapter, method, None)):
                    return OperationAdapterError(
                        f"adapter_invalid: adapter {name!r} lacks {method}() "
                        f"required by {operation}",
                        path="adapter",
                        cause="adapter_invalid",
                    )
        return None

    def _invalid_artifact_store(self, operation: str) -> OperationArtifactError | None:
        """Return a named-cause error when the v2 host artifact store is unusable."""

        store = self.artifact_store
        if store is None:
            return OperationArtifactError(
                f"artifact_store_absent: no host artifact store is injected for {operation}",
                path="artifact_store",
                cause="artifact_store_absent",
            )
        if not callable(getattr(store, "put_if_absent", None)) or not callable(
            getattr(store, "get", None)
        ):
            return OperationArtifactError(
                "artifact_store_invalid: artifact store must expose async "
                "put_if_absent(digest, payload) and get(digest)",
                path="artifact_store",
                cause="artifact_store_invalid",
            )
        return None

    async def _dispatch(
        self,
        envelope: OperationEnvelope,
        prepared: PreparedRestore | ArtifactDraft | None,
    ) -> (
        MapCandidatesResult
        | SimilarTextResult
        | SimilarTextV2Result
        | SimilarVectorsResult
        | GraphReadResult
        | GraphReadEdgesResult
        | StateOperationValue
        | PersistStateResult
        | RestoreStateResult
        | PersistStateV2Result
        | RestoreStateV2Result
        | ImportStateResult
        | ImportStateV2Result
        | ApplyRecordsResult
        | PublishRecordsResult
        | MergeCollectionsResult
        | IndexEnsureResult
        | IndexWriteResult
        | IndexSearchResult
    ):
        parsed = envelope.parsed_inputs
        if envelope.name == OPERATION_NAME:
            if not isinstance(parsed, MapCandidatesInputs):
                raise OperationInputError("format", path="inputs")
            return await self._map_candidates(parsed)
        if envelope.name == SIMILAR_OPERATION_NAME:
            if not isinstance(parsed, SimilarTextInputs):
                raise OperationInputError("format", path="inputs")
            return await self._similar_text(parsed)
        if envelope.name == SIMILAR_V2_OPERATION_NAME:
            if not isinstance(parsed, SimilarTextV2Inputs):
                raise OperationInputError("format", path="inputs")
            return await self._similar_text_v2(parsed)
        if envelope.name == SIMILAR_VECTORS_OPERATION_NAME:
            if not isinstance(parsed, SimilarVectorsInputs):
                raise OperationInputError("format", path="inputs")
            return await self._similar_vectors(parsed)
        if envelope.name == READ_OPERATION_NAME:
            if not isinstance(parsed, GraphReadInputs):
                raise OperationInputError("format", path="inputs")
            return await self._graph_read(parsed)
        if envelope.name == READ_EDGES_OPERATION_NAME:
            if not isinstance(parsed, GraphReadEdgesInputs):
                raise OperationInputError("format", path="inputs")
            return await self._graph_read_edges(parsed)
        if envelope.name == PERSIST_STATE_OPERATION_NAME:
            if not isinstance(parsed, PersistStateInputs):
                raise OperationInputError("format", path="inputs")
            return await self._persist_state(parsed)
        if envelope.name == RESTORE_STATE_OPERATION_NAME:
            if not isinstance(parsed, RestoreStateInputs):
                raise OperationInputError("format", path="inputs")
            return await self._restore_state(parsed)
        if envelope.name == PERSIST_STATE_V2_OPERATION_NAME:
            if not isinstance(parsed, PersistStateInputs):
                raise OperationInputError("format", path="inputs")
            return await self._persist_state_v2(parsed)
        if envelope.name == RESTORE_STATE_V2_OPERATION_NAME:
            if not isinstance(parsed, RestoreStateV2Inputs):
                raise OperationInputError("format", path="inputs")
            return await self._restore_state_v2(parsed)
        if envelope.name in _IMPORT_OPERATION_NAMES:
            if not isinstance(parsed, ImportStateInputs):
                raise OperationInputError("format", path="inputs")
            return await self._import_state(
                parsed, v2=envelope.name == IMPORT_STATE_V2_OPERATION_NAME
            )
        if envelope.name == APPLY_RECORDS_OPERATION_NAME:
            if not isinstance(parsed, ApplyRecordsInputs):
                raise OperationInputError("format", path="inputs")
            return await self._apply_records(parsed)
        if envelope.name == PUBLISH_RECORDS_OPERATION_NAME:
            if not isinstance(parsed, PublishRecordsInputs):
                raise OperationInputError("format", path="inputs")
            return await self._publish_records(parsed)
        if envelope.name == MERGE_COLLECTIONS_OPERATION_NAME:
            if not isinstance(parsed, MergeCollectionsInputs):
                raise OperationInputError("format", path="inputs")
            return await self._merge_collections(parsed)
        if envelope.name == INDEX_ENSURE_OPERATION_NAME:
            if not isinstance(parsed, IndexEnsureInputs):
                raise OperationInputError("format", path="inputs")
            return await self._index_ensure(parsed)
        if envelope.name == INDEX_WRITE_OPERATION_NAME:
            if not isinstance(parsed, IndexWriteInputs):
                raise OperationInputError("format", path="inputs")
            return await self._index_write(parsed)
        if envelope.name == INDEX_SEARCH_OPERATION_NAME:
            if not isinstance(parsed, IndexSearchInputs):
                raise OperationInputError("format", path="inputs")
            return await self._index_search(parsed)
        if envelope.name == PERSIST_OPERATION_NAME:
            if not isinstance(parsed, StateOperationInputs):
                raise OperationInputError("format", path="inputs")
            return await self._state_persist(parsed.graph_id)
        if envelope.name == RESTORE_OPERATION_NAME:
            if not isinstance(prepared, PreparedRestore):
                raise OperationInputError("format", path="inputs")
            return await self._state_restore(prepared)
        if not isinstance(prepared, ArtifactDraft):
            raise OperationInputError("format", path="inputs")
        return await self._state_merge(prepared)

    async def _state_persist(self, graph_id: str) -> StateOperationValue:
        snapshot = await self._boundary.snapshot()
        if snapshot.graph_id != graph_id:
            raise OperationGraphMismatchError(
                f"snapshot graph {snapshot.graph_id!r} is not {graph_id!r}"
            )
        try:
            draft = persist_snapshot(snapshot)
            self.state_store.put_if_absent(draft.digest, draft.raw)
        except GraphStateRejected as exc:
            raise _state_error(exc) from exc
        return value_from_draft(draft)

    async def _state_restore(self, prepared: PreparedRestore) -> StateOperationValue:
        if self._boundary.capabilities.supports("private_run_backend"):
            async with self._boundary.private_write_guard():
                return await self._state_restore_locked(prepared)
        return await self._state_restore_locked(prepared)

    async def _state_restore_locked(
        self, prepared: PreparedRestore
    ) -> StateOperationValue:
        if prepared.backend == BACKEND_A1:
            return await self._state_restore_a1(prepared)
        if prepared.backend != BACKEND_A2:
            raise OperationInputError("backend", path="backend")
        before = await self._boundary.snapshot()
        try:
            await self._boundary.restore(prepared.draft.snapshot)
        except GraphOperationError:
            raise
        except Exception as exc:
            raise OperationAdapterError(
                "A2 projection failed before commit"
            ) from exc
        after = await self._boundary.snapshot()
        expected = project_snapshot(
            prepared.draft.snapshot, graph_id=prepared.graph_id
        )
        if not same_projection(after, expected):
            try:
                await self._boundary.restore(before)
            except Exception as exc:
                raise OperationAdapterError(
                    "A2 restore left a partial target"
                ) from exc
            raise OperationInputError("verify", path="verify")
        return value_from_draft(
            prepared.draft, graph_id=prepared.graph_id, backend=BACKEND_A2
        )

    async def _state_restore_a1(self, prepared: PreparedRestore) -> StateOperationValue:
        caller = prepared.graph_id
        staging_id = f"{caller}::staging::{prepared.draft.digest[:16]}"
        await self._boundary.open_graph(staging_id)
        try:
            await self._boundary.mutate(*mutations_for(prepared.draft.snapshot))
            staged = await self._boundary.snapshot()
        finally:
            await self._boundary.open_graph(caller)
        expected = project_snapshot(prepared.draft.snapshot, graph_id=caller)
        projected = project_snapshot(staged, graph_id=caller)
        if not same_projection(projected, expected):
            raise OperationInputError("verify", path="verify")
        alias = getattr(self._boundary.adapter, "alias_graph", None)
        if not callable(alias):
            raise OperationAdapterError("A1 staging could not be aliased")
        alias(caller, staging_id)
        verified = await self._boundary.snapshot()
        if not same_projection(verified, expected) or verified.graph_id != caller:
            raise OperationInputError("verify", path="verify")
        return value_from_draft(prepared.draft, graph_id=caller, backend=BACKEND_A1)

    async def _state_merge(self, draft: ArtifactDraft) -> StateOperationValue:
        try:
            self.state_store.put_if_absent(draft.digest, draft.raw)
        except GraphStateRejected as exc:
            raise _state_error(exc) from exc
        return value_from_draft(draft)

    def _completed_metadata(self, value: Any) -> dict[str, Any]:
        if isinstance(value, MapCandidatesResult):
            return {"returned_nodes": value.returned_nodes, "pages": value.pages}
        if isinstance(
            value, (SimilarTextResult, SimilarTextV2Result, SimilarVectorsResult)
        ):
            return {"returned_nodes": value.considered, "pages": value.pages}
        if isinstance(value, GraphReadResult):
            return {
                "returned_nodes": len(value.nodes),
                "returned_edges": len(value.edges),
                "truncated": value.truncated,
                "pages": value.pages,
            }
        if isinstance(value, GraphReadEdgesResult):
            return {
                "returned_edges": len(value.edges),
                "complete": value.complete,
                "pages": value.pages,
            }
        if isinstance(value, IndexEnsureResult):
            return {
                "scope": value.scope,
                "generation": value.generation,
                "status": value.status,
            }
        if isinstance(value, IndexWriteResult):
            return {
                "scope": value.scope,
                "generation": value.generation,
                "inserted": value.inserted_count,
                "existing": value.existing_count,
            }
        if isinstance(value, IndexSearchResult):
            return {
                "scope": value.scope,
                "generation": value.generation,
                "returned": value.returned,
                "truncated": value.truncated,
            }
        return {"nodes": value.node_count, "edges": value.edge_count}

    async def _collect_nodes(self) -> tuple[NodeRecord, ...]:
        pattern = NodePattern()
        page = await self._boundary.query_nodes(pattern, limit=MAX_LIMIT)
        items = list(page.items)
        pages = 1
        while page.next_cursor is not None:
            if pages >= self._max_pages:
                raise OperationLimitError(
                    f"state persist exceeded {self._max_pages} node pages"
                )
            page = await self._boundary.query_nodes(
                pattern, limit=MAX_LIMIT, cursor=page.next_cursor
            )
            items.extend(page.items)
            pages += 1
        return tuple(items)

    async def _collect_edges(self) -> tuple[EdgeRecord, ...]:
        pattern = EdgePattern()
        page = await self._boundary.query_edges(pattern, limit=MAX_LIMIT)
        items = list(page.items)
        pages = 1
        while page.next_cursor is not None:
            if pages >= self._max_pages:
                raise OperationLimitError(
                    f"state persist exceeded {self._max_pages} edge pages"
                )
            page = await self._boundary.query_edges(
                pattern, limit=MAX_LIMIT, cursor=page.next_cursor
            )
            items.extend(page.items)
            pages += 1
        return tuple(items)

    async def _persist_state(
        self, inputs: PersistStateInputs
    ) -> PersistStateResult:
        nodes = await self._collect_nodes()
        edges = await self._collect_edges()
        digest = _state_digest(nodes, edges)
        artifact = _state_artifact(inputs.graph_id, nodes, edges)
        return PersistStateResult(
            graph_id=inputs.graph_id,
            digest=digest,
            artifact=artifact,
            node_count=len(nodes),
            edge_count=len(edges),
        )

    async def _restore_state(
        self, inputs: RestoreStateInputs
    ) -> RestoreStateResult:
        graph_id, digest, nodes, edges = _read_state_artifact(
            inputs.artifact, inputs.digest
        )
        if graph_id != inputs.graph_id:
            raise OperationInputError(
                f"artifact graph {graph_id!r} is not the target graph "
                f"{inputs.graph_id!r}",
                path="artifact.graph_id",
            )
        mutations: list[GraphMutation] = [
            GraphMutation.upsert_node(node) for node in nodes
        ] + [GraphMutation.upsert_edge(edge) for edge in edges]
        applied = 0
        if mutations:
            result = await self._boundary.mutate(*mutations)
            applied = result.applied
        return RestoreStateResult(
            graph_id=inputs.graph_id,
            digest=digest,
            applied=applied,
            node_count=len(nodes),
            edge_count=len(edges),
            backend=inputs.backend,
        )

    async def _persist_state_v2(
        self, inputs: PersistStateInputs
    ) -> PersistStateV2Result:
        store = self.artifact_store
        if store is None:
            raise OperationArtifactError(
                "artifact_store_absent: no host artifact store is injected",
                path="artifact_store",
                cause="artifact_store_absent",
            )
        nodes = await self._collect_nodes()
        edges = await self._collect_edges()
        try:
            artifact = _state_artifact_lossless(inputs.graph_id, nodes, edges)
            raw = _lossless_json_bytes(artifact)
        except OperationInputError:
            raise
        except Exception as exc:  # noqa: BLE001 - serialization fails closed
            raise OperationInputError(
                f"artifact is not deterministic lossless JSON: {exc}",
                path="artifact",
            ) from exc
        artifact_sha256 = hashlib.sha256(raw).hexdigest()
        reference = GraphStateArtifactReference(
            format=STATE_FORMAT,
            version=STATE_VERSION,
            graph_id=inputs.graph_id,
            digest=str(artifact["digest"]),
            artifact_sha256=artifact_sha256,
            size_bytes=len(raw),
        )
        try:
            await store.put_if_absent(artifact_sha256, raw)
        except Exception as exc:  # noqa: BLE001 - store errors fail closed
            raise OperationArtifactError(
                f"artifact_store failed to persist {artifact_sha256}: {exc}",
                path="artifact_store",
                cause="artifact_store_error",
            ) from exc
        return PersistStateV2Result(
            graph_id=inputs.graph_id,
            reference=reference,
            node_count=len(nodes),
            edge_count=len(edges),
        )

    async def _restore_state_v2(
        self, inputs: RestoreStateV2Inputs
    ) -> RestoreStateV2Result:
        store = self.artifact_store
        if store is None:
            raise OperationArtifactError(
                "artifact_store_absent: no host artifact store is injected",
                path="artifact_store",
                cause="artifact_store_absent",
            )
        reference = inputs.reference
        nodes, edges = await _read_verified_state_artifact(store, reference)
        if reference.graph_id != inputs.graph_id:
            raise OperationInputError(
                f"artifact graph {reference.graph_id!r} is not the target graph "
                f"{inputs.graph_id!r}",
                path="artifact.graph_id",
            )
        mutations: list[GraphMutation] = [
            GraphMutation.upsert_node(node) for node in nodes
        ] + [GraphMutation.upsert_edge(edge) for edge in edges]
        applied = 0
        if mutations:
            result = await self._boundary.mutate(*mutations)
            applied = result.applied
        return RestoreStateV2Result(
            graph_id=inputs.graph_id,
            reference=reference,
            applied=applied,
            node_count=len(nodes),
            edge_count=len(edges),
            backend=inputs.backend,
        )

    async def _import_state(
        self, inputs: ImportStateInputs, *, v2: bool = False
    ) -> ImportStateResult | ImportStateV2Result:
        store = self.artifact_store
        if store is None:
            raise OperationArtifactError(
                "artifact_store_absent: no host artifact store is injected",
                path="artifact_store",
                cause="artifact_store_absent",
            )
        try:
            token = await self._boundary.acquire_private_write()
        except GraphMutationConflictError as exc:
            raise OperationImportConflictError(
                "destination has an active private-backend writer",
                path="destination",
            ) from exc
        try:
            result = await self._import_state_under_owner(inputs, store, v2=v2)
        except BaseException as exc:
            try:
                await self._boundary.release_private_write(token)
            except Exception as release_exc:  # noqa: BLE001 - keep original failure
                exc.add_note(f"private owner write release failed: {release_exc}")
            raise
        try:
            await self._boundary.release_private_write(token)
        except Exception as exc:  # noqa: BLE001 - destination may be changed
            raise OperationImportMutationError(
                "import completed but private owner write release failed; "
                "destination may be changed",
                path="adapter",
                cause="import_mutation_failed",
            ) from exc
        return result

    async def _import_state_under_owner(
        self, inputs: ImportStateInputs, store: ArtifactStore, *, v2: bool = False
    ) -> ImportStateResult | ImportStateV2Result:
        await self._boundary.verify_private_backend()
        node_union: dict[str, tuple[NodeRecord, bytes]] = {}
        edge_union: dict[str, tuple[EdgeRecord, bytes]] = {}
        duplicate_node_count = 0
        duplicate_edge_count = 0
        summaries: list[ImportSourceSummary] = []
        for reference in inputs.sources:
            nodes, edges = await _read_verified_state_artifact(store, reference)
            for node in nodes:
                key = _raw_state_node_key(node)
                existing = node_union.get(node.node_id)
                if existing is not None:
                    if existing[1] != key:
                        raise OperationImportConflictError(
                            f"import conflict for node {node.node_id!r} between sources",
                            path="sources",
                        )
                    duplicate_node_count += 1
                else:
                    node_union[node.node_id] = (node, key)
            for edge in edges:
                key = _raw_state_edge_key(edge)
                existing_edge = edge_union.get(edge.edge_id)
                if existing_edge is not None:
                    if existing_edge[1] != key:
                        raise OperationImportConflictError(
                            f"import conflict for edge {edge.edge_id!r} between sources",
                            path="sources",
                        )
                    duplicate_edge_count += 1
                else:
                    edge_union[edge.edge_id] = (edge, key)
            summaries.append(
                ImportSourceSummary(
                    reference=reference,
                    node_count=len(nodes),
                    edge_count=len(edges),
                    membership_digest=_source_membership_digest(nodes, edges),
                )
            )
        for edge_id, (edge, _key) in edge_union.items():
            if edge.source_id not in node_union or edge.target_id not in node_union:
                raise OperationImportConflictError(
                    f"import edge {edge_id!r} has an endpoint outside the imported nodes",
                    path="sources",
                )

        snapshot_before = await self._boundary.snapshot()
        if snapshot_before.graph_id != inputs.graph_id:
            raise OperationGraphMismatchError(
                f"envelope graph {inputs.graph_id!r} is not the open boundary "
                f"graph {snapshot_before.graph_id!r}"
            )
        dest_nodes = {
            node.node_id: (node, _raw_state_node_key(node))
            for node in snapshot_before.nodes
        }
        dest_edges = {
            edge.edge_id: (edge, _raw_state_edge_key(edge))
            for edge in snapshot_before.edges
        }
        missing_nodes: list[NodeRecord] = []
        existing_node_count = 0
        for node_id in sorted(node_union):
            node, key = node_union[node_id]
            existing = dest_nodes.get(node_id)
            if existing is not None:
                if existing[1] != key:
                    raise OperationImportConflictError(
                        f"import conflict for node {node_id!r} with destination",
                        path="destination",
                    )
                existing_node_count += 1
            else:
                missing_nodes.append(node)
        missing_edges: list[EdgeRecord] = []
        existing_edge_count = 0
        for edge_id in sorted(edge_union):
            edge, key = edge_union[edge_id]
            existing_edge = dest_edges.get(edge_id)
            if existing_edge is not None:
                if existing_edge[1] != key:
                    raise OperationImportConflictError(
                        f"import conflict for edge {edge_id!r} with destination",
                        path="destination",
                    )
                existing_edge_count += 1
            else:
                missing_edges.append(edge)
        mutations: list[GraphMutation] = [
            GraphMutation.upsert_node(node) for node in missing_nodes
        ] + [GraphMutation.upsert_edge(edge) for edge in missing_edges]
        applied = 0
        if mutations:
            try:
                mutation_result = await self._boundary.mutate(*mutations)
            except OperationImportMutationError:
                raise
            except Exception as exc:  # noqa: BLE001 - destination may be partial
                raise OperationImportMutationError(
                    "import mutation failed; destination may be partially changed",
                    path="adapter",
                    cause="import_mutation_failed",
                ) from exc
            if mutation_result.applied != len(mutations):
                raise OperationImportMutationError(
                    f"import mutation applied {mutation_result.applied} of "
                    f"{len(mutations)} records; destination may be partially changed",
                    path="adapter",
                    cause="import_mutation_failed",
                )
            applied = mutation_result.applied
        try:
            await self._boundary.verify_private_backend()
            snapshot_after = await self._boundary.snapshot()
            await self._boundary.verify_private_backend()
        except OperationImportMutationError:
            raise
        except Exception as exc:  # noqa: BLE001 - readback fails closed
            raise OperationImportMutationError(
                "import readback failed; destination state may be unknown",
                path="destination",
                cause="import_readback_mismatch",
            ) from exc
        expected_nodes = {
            node_id: key for node_id, (_node, key) in dest_nodes.items()
        }
        for node in missing_nodes:
            expected_nodes[node.node_id] = _raw_state_node_key(node)
        expected_edges = {
            edge_id: key for edge_id, (_edge, key) in dest_edges.items()
        }
        for edge in missing_edges:
            expected_edges[edge.edge_id] = _raw_state_edge_key(edge)
        actual_nodes = {
            node.node_id: _raw_state_node_key(node)
            for node in snapshot_after.nodes
        }
        actual_edges = {
            edge.edge_id: _raw_state_edge_key(edge)
            for edge in snapshot_after.edges
        }
        if (
            snapshot_after.graph_id != inputs.graph_id
            or actual_nodes != expected_nodes
            or actual_edges != expected_edges
        ):
            raise OperationImportMutationError(
                "destination changed during import; readback mismatch",
                path="destination",
                cause="import_readback_mismatch",
            )
        common_result = {
            "graph_id": inputs.graph_id,
            "sources": tuple(summaries),
            "node_count": len(node_union),
            "edge_count": len(edge_union),
            "imported_node_count": len(missing_nodes),
            "imported_edge_count": len(missing_edges),
            "existing_node_count": existing_node_count,
            "existing_edge_count": existing_edge_count,
            "duplicate_node_count": duplicate_node_count,
            "duplicate_edge_count": duplicate_edge_count,
            "applied": applied,
        }
        if v2:
            return ImportStateV2Result(
                **common_result,
                projection_version=GRAPH_STATE_PROJECTION_VERSION,
                projection_digest=graph_state_projection_digest(snapshot_after),
            )
        return ImportStateResult(**common_result)

    async def _apply_records(self, inputs: ApplyRecordsInputs) -> ApplyRecordsResult:
        try:
            token = await self._boundary.acquire_private_write()
        except GraphMutationConflictError as exc:
            raise OperationApplyConflictError(
                "destination has an active private-backend writer",
                path="destination",
            ) from exc
        try:
            result = await self._apply_records_under_owner(inputs)
        except BaseException as exc:
            try:
                await self._boundary.release_private_write(token)
            except Exception as release_exc:  # noqa: BLE001 - keep original failure
                exc.add_note(f"private owner write release failed: {release_exc}")
            raise
        try:
            await self._boundary.release_private_write(token)
        except Exception as exc:
            raise OperationApplyMutationError(
                "apply completed but private owner write release failed; "
                "destination may be changed",
                path="adapter",
                cause="apply_mutation_failed",
            ) from exc
        return result

    async def _apply_records_under_owner(
        self, inputs: ApplyRecordsInputs
    ) -> ApplyRecordsResult:
        await self._boundary.verify_private_backend()
        node_union = {
            node.node_id: (node, _raw_state_node_key(node)) for node in inputs.nodes
        }
        edge_union = {
            edge.edge_id: (edge, _raw_state_edge_key(edge)) for edge in inputs.edges
        }

        snapshot_before = await self._boundary.snapshot()
        if snapshot_before.graph_id != inputs.graph_id:
            raise OperationGraphMismatchError(
                f"envelope graph {inputs.graph_id!r} is not the open boundary "
                f"graph {snapshot_before.graph_id!r}"
            )
        dest_nodes = {
            node.node_id: (node, _raw_state_node_key(node))
            for node in snapshot_before.nodes
        }
        dest_edges = {
            edge.edge_id: (edge, _raw_state_edge_key(edge))
            for edge in snapshot_before.edges
        }

        missing_nodes: list[NodeRecord] = []
        existing_node_count = 0
        for node_id in sorted(node_union):
            node, key = node_union[node_id]
            existing = dest_nodes.get(node_id)
            if existing is not None:
                if existing[1] != key:
                    raise OperationApplyConflictError(
                        f"apply conflict for node {node_id!r} with destination",
                        path="destination",
                    )
                existing_node_count += 1
            else:
                missing_nodes.append(node)
        missing_edges: list[EdgeRecord] = []
        existing_edge_count = 0
        for edge_id in sorted(edge_union):
            edge, key = edge_union[edge_id]
            existing_edge = dest_edges.get(edge_id)
            if existing_edge is not None:
                if existing_edge[1] != key:
                    raise OperationApplyConflictError(
                        f"apply conflict for edge {edge_id!r} with destination",
                        path="destination",
                    )
                existing_edge_count += 1
            else:
                missing_edges.append(edge)
        known_node_ids = set(dest_nodes) | set(node_union)
        for edge_id in sorted(edge_union):
            edge, _key = edge_union[edge_id]
            if (
                edge.source_id not in known_node_ids
                or edge.target_id not in known_node_ids
            ):
                raise OperationApplyConflictError(
                    f"apply edge {edge_id!r} has an endpoint outside the graph",
                    path="edges",
                )

        mutations: list[GraphMutation] = [
            GraphMutation.upsert_node(node) for node in missing_nodes
        ] + [GraphMutation.upsert_edge(edge) for edge in missing_edges]
        applied = 0
        if mutations:
            try:
                mutation_result = await self._boundary.mutate(*mutations)
            except OperationApplyMutationError:
                raise
            except Exception as exc:  # noqa: BLE001 - destination may be partial
                raise OperationApplyMutationError(
                    "apply mutation failed; destination may be partially changed",
                    path="adapter",
                    cause="apply_mutation_failed",
                ) from exc
            if mutation_result.applied != len(mutations):
                raise OperationApplyMutationError(
                    f"apply mutation applied {mutation_result.applied} of "
                    f"{len(mutations)} records; destination may be partially changed",
                    path="adapter",
                    cause="apply_mutation_failed",
                )
            applied = mutation_result.applied
        try:
            await self._boundary.verify_private_backend()
            snapshot_after = await self._boundary.snapshot()
            await self._boundary.verify_private_backend()
        except OperationApplyMutationError:
            raise
        except Exception as exc:  # noqa: BLE001 - readback fails closed
            raise OperationApplyMutationError(
                "apply readback failed; destination state may be unknown",
                path="destination",
                cause="apply_readback_mismatch",
            ) from exc

        expected_nodes = {
            node_id: key for node_id, (_node, key) in dest_nodes.items()
        }
        for node in missing_nodes:
            expected_nodes[node.node_id] = _raw_state_node_key(node)
        expected_edges = {
            edge_id: key for edge_id, (_edge, key) in dest_edges.items()
        }
        for edge in missing_edges:
            expected_edges[edge.edge_id] = _raw_state_edge_key(edge)
        actual_nodes = {
            node.node_id: _raw_state_node_key(node)
            for node in snapshot_after.nodes
        }
        actual_edges = {
            edge.edge_id: _raw_state_edge_key(edge)
            for edge in snapshot_after.edges
        }
        if (
            snapshot_after.graph_id != inputs.graph_id
            or actual_nodes != expected_nodes
            or actual_edges != expected_edges
        ):
            raise OperationApplyMutationError(
                "destination changed during apply; readback mismatch",
                path="destination",
                cause="apply_readback_mismatch",
            )
        return ApplyRecordsResult(
            graph_id=inputs.graph_id,
            node_count=len(node_union),
            edge_count=len(edge_union),
            inserted_node_count=len(missing_nodes),
            inserted_edge_count=len(missing_edges),
            existing_node_count=existing_node_count,
            existing_edge_count=existing_edge_count,
            applied=applied,
            projection_version=GRAPH_STATE_PROJECTION_VERSION,
            projection_digest=graph_state_projection_digest(snapshot_after),
        )

    async def _acquire_index_owner(self) -> str | None:
        if not self._boundary.capabilities.supports("private_run_backend"):
            return None
        await self._boundary.verify_private_backend()
        try:
            return await self._boundary.acquire_private_write()
        except GraphMutationConflictError as exc:
            raise OperationIndexConflictError(
                "scope index has an active private-backend writer",
                path="destination",
            ) from exc

    async def _run_under_index_owner(self, operation: Any) -> Any:
        token = await self._acquire_index_owner()
        try:
            result = await operation()
        except BaseException as exc:
            if token is not None:
                try:
                    await self._boundary.release_private_write(token)
                except Exception as release_exc:  # noqa: BLE001
                    exc.add_note(
                        f"private owner write release failed: {release_exc}"
                    )
            raise
        if token is not None:
            try:
                await self._boundary.release_private_write(token)
            except Exception as exc:  # noqa: BLE001
                raise OperationIndexMutationError(
                    "index operation completed but private owner write release "
                    "failed; destination may be changed",
                    path="adapter",
                    cause="index_mutation_failed",
                ) from exc
        return result

    async def _read_index_descriptor(
        self, meta_id: str
    ) -> dict[str, Any] | None:
        nodes, _pages = await self._nodes_by_id([meta_id])
        node = nodes.get(meta_id)
        if node is None:
            return None
        if node.kinds != (INDEX_DESCRIPTOR_KIND,):
            raise OperationIndexIntegrityError(
                "index descriptor node has unexpected kinds", path="descriptor"
            )
        props = dict(node.properties)
        if set(props) != _INDEX_DESCRIPTOR_FIELDS:
            raise OperationIndexIntegrityError(
                "index descriptor has missing or unknown fields", path="descriptor"
            )
        text_fields = {
            "graph_id": MAX_INDEX_GRAPH_ID_CHARS,
            "scope": MAX_INDEX_SCOPE_CHARS,
            "source_uri": MAX_INDEX_SOURCE_URI_CHARS,
            "document_version": MAX_INDEX_DOCUMENT_VERSION_CHARS,
            "content_sha256": 64,
            "analyzer": 32,
            "property": len(INDEX_DOCUMENT_PROPERTY) + 1,
            "definition_digest": 64,
            "index_name": 80,
            "scope_label": 80,
        }
        for field_name, max_chars in text_fields.items():
            value = props.get(field_name)
            if not isinstance(value, str) or not value.strip():
                raise OperationIndexIntegrityError(
                    f"index descriptor field {field_name!r} is malformed",
                    path="descriptor",
                )
            if len(value) > max_chars:
                raise OperationIndexIntegrityError(
                    f"index descriptor field {field_name!r} is too long",
                    path="descriptor",
                )
            try:
                value.encode("utf-8")
            except UnicodeEncodeError as exc:
                raise OperationIndexIntegrityError(
                    f"index descriptor field {field_name!r} is not valid UTF-8",
                    path="descriptor",
                ) from exc
        if props.get("format") != INDEX_DEFINITION_FORMAT:
            raise OperationIndexIntegrityError(
                "index descriptor format is unsupported", path="descriptor"
            )
        if (
            isinstance(props.get("definition_version"), bool)
            or props.get("definition_version") != INDEX_DEFINITION_VERSION
        ):
            raise OperationIndexIntegrityError(
                "index descriptor definition_version is unsupported",
                path="descriptor",
            )
        if props.get("property") != INDEX_DOCUMENT_PROPERTY:
            raise OperationIndexIntegrityError(
                "index descriptor property is inconsistent", path="descriptor"
            )
        if props.get("analyzer") not in INDEX_ANALYZERS:
            raise OperationIndexIntegrityError(
                "index descriptor analyzer is unsupported", path="descriptor"
            )
        if not _SHA256_RE.fullmatch(props["content_sha256"]):
            raise OperationIndexIntegrityError(
                "index descriptor content_sha256 is malformed", path="descriptor"
            )
        generation = props.get("generation")
        if (
            isinstance(generation, bool)
            or not isinstance(generation, int)
            or generation < 1
        ):
            raise OperationIndexIntegrityError(
                "index descriptor generation is malformed", path="descriptor"
            )
        definition = _index_definition(
            graph_id=props["graph_id"],
            scope=props["scope"],
            source_uri=props["source_uri"],
            document_version=props["document_version"],
            content_sha256=props["content_sha256"],
            analyzer=props["analyzer"],
        )
        digest = _index_definition_digest(definition)
        index_name, scope_label = _index_derived_names(digest)
        if (
            props["definition_digest"] != digest
            or props["index_name"] != index_name
            or props["scope_label"] != scope_label
        ):
            raise OperationIndexIntegrityError(
                "index descriptor digest/derived names are inconsistent",
                path="descriptor",
            )
        return {
            "node": node,
            "properties": props,
            "definition": definition,
            "definition_digest": digest,
            "index_name": index_name,
            "scope_label": scope_label,
            "generation": generation,
            "graph_id": props["graph_id"],
            "scope": props["scope"],
            "source_uri": props["source_uri"],
            "document_version": props["document_version"],
            "content_sha256": props["content_sha256"],
            "analyzer": props["analyzer"],
        }

    @staticmethod
    def _native_index_matches(
        info: FulltextIndexInfo | None, spec: FulltextIndexSpec
    ) -> bool:
        return (
            info is not None
            and info.index_type == "FULLTEXT"
            and info.index_name == spec.index_name
            and info.label == spec.label
            and info.property == spec.property
        )

    async def _write_index_descriptor_node(
        self,
        meta_id: str,
        properties: Mapping[str, Any],
    ) -> None:
        node = NodeRecord(
            node_id=meta_id,
            kinds=(INDEX_DESCRIPTOR_KIND,),
            properties=dict(properties),
        )
        try:
            mutation = await self._boundary.mutate(
                GraphMutation.upsert_node(node)
            )
        except OperationIndexMutationError:
            raise
        except Exception as exc:  # noqa: BLE001 - destination may be partial
            raise OperationIndexMutationError(
                "index descriptor mutation failed; destination may be partially changed",
                path="adapter",
                cause="index_mutation_failed",
            ) from exc
        if mutation.applied != 1:
            raise OperationIndexMutationError(
                f"index descriptor mutation applied {mutation.applied} of 1 records; "
                "destination may be partially changed",
                path="adapter",
                cause="index_mutation_failed",
            )
        try:
            if self._boundary.capabilities.supports("private_run_backend"):
                await self._boundary.verify_private_backend()
            readback, _pages = await self._nodes_by_id([meta_id])
        except OperationIndexMutationError:
            raise
        except Exception as exc:  # noqa: BLE001 - readback fails closed
            raise OperationIndexMutationError(
                "index descriptor readback failed; destination state may be unknown",
                path="adapter",
                cause="index_readback_mismatch",
            ) from exc
        stored = readback.get(meta_id)
        if stored is None or _raw_state_node_key(stored) != _raw_state_node_key(node):
            raise OperationIndexMutationError(
                "index descriptor readback mismatch",
                path="destination",
                cause="index_readback_mismatch",
            )

    @staticmethod
    def _index_ensure_result(
        inputs: IndexEnsureInputs,
        digest: str,
        spec: FulltextIndexSpec,
        generation: int,
        status: str,
    ) -> IndexEnsureResult:
        return IndexEnsureResult(
            graph_id=inputs.graph_id,
            scope=inputs.scope,
            source_uri=inputs.source_uri,
            document_version=inputs.document_version,
            content_sha256=inputs.content_sha256,
            analyzer=inputs.analyzer,
            property=INDEX_DOCUMENT_PROPERTY,
            index_name=spec.index_name,
            scope_label=spec.label,
            definition_version=INDEX_DEFINITION_VERSION,
            definition_digest=digest,
            generation=generation,
            status=status,
        )

    async def _index_ensure(self, inputs: IndexEnsureInputs) -> IndexEnsureResult:
        return await self._run_under_index_owner(
            lambda: self._index_ensure_under_owner(inputs)
        )

    async def _index_ensure_under_owner(
        self, inputs: IndexEnsureInputs
    ) -> IndexEnsureResult:
        if self._boundary.capabilities.supports("private_run_backend"):
            await self._boundary.verify_private_backend()
        definition = _index_definition(
            graph_id=inputs.graph_id,
            scope=inputs.scope,
            source_uri=inputs.source_uri,
            document_version=inputs.document_version,
            content_sha256=inputs.content_sha256,
            analyzer=inputs.analyzer,
        )
        digest = _index_definition_digest(definition)
        index_name, scope_label = _index_derived_names(digest)
        spec = FulltextIndexSpec(
            index_name=index_name,
            label=scope_label,
            property=INDEX_DOCUMENT_PROPERTY,
            analyzer=inputs.analyzer,
        )
        meta_id = _index_meta_node_id(inputs.graph_id, inputs.scope)
        descriptor = await self._read_index_descriptor(meta_id)
        if descriptor is not None:
            if (
                descriptor["definition_digest"] != digest
                or descriptor["definition"] != definition
            ):
                raise OperationIndexConflictError(
                    "scope already has a different index definition", path="scope"
                )
            info = await self._boundary.inspect_fulltext_index(spec.index_name)
            if info is not None:
                if not self._native_index_matches(info, spec):
                    raise OperationIndexMismatchError(
                        "native fulltext index differs from the declared definition",
                        path="index",
                    )
                return self._index_ensure_result(
                    inputs, digest, spec, descriptor["generation"], "existing"
                )
            # Persist the incremented generation before DDL so an interrupted
            # rebuild cannot later be mistaken for the old generation.
            generation = descriptor["generation"] + 1
            properties = _index_descriptor_properties(
                definition=definition,
                definition_digest=digest,
                generation=generation,
            )
            await self._write_index_descriptor_node(meta_id, properties)
            try:
                created = await self._boundary.create_fulltext_index(spec)
            except UnsupportedCapabilityError:
                raise
            except Exception as exc:  # noqa: BLE001 - backend DDL failure
                raise OperationIndexMutationError(
                    "native fulltext index rebuild failed", cause="index_backend_failed"
                ) from exc
            if not self._native_index_matches(created, spec):
                raise OperationIndexMutationError(
                    "rebuilt native fulltext index does not match the declared definition",
                    cause="index_backend_failed",
                )
            return self._index_ensure_result(
                inputs, digest, spec, generation, "rebuilt"
            )
        info = await self._boundary.inspect_fulltext_index(spec.index_name)
        status = "created"
        if info is not None:
            if not self._native_index_matches(info, spec):
                raise OperationIndexConflictError(
                    "native index name exists with a different definition",
                    path="index",
                )
            try:
                await self._boundary.drop_fulltext_index(spec.index_name)
            except UnsupportedCapabilityError:
                raise
            except Exception as exc:  # noqa: BLE001 - backend DDL failure
                raise OperationIndexMutationError(
                    "orphan native fulltext index could not be dropped",
                    cause="index_backend_failed",
                ) from exc
            status = "rebuilt"
        generation = 1
        properties = _index_descriptor_properties(
            definition=definition,
            definition_digest=digest,
            generation=generation,
        )
        await self._write_index_descriptor_node(meta_id, properties)
        try:
            created = await self._boundary.create_fulltext_index(spec)
        except UnsupportedCapabilityError:
            raise
        except Exception as exc:  # noqa: BLE001 - backend DDL failure
            raise OperationIndexMutationError(
                "native fulltext index creation failed", cause="index_backend_failed"
            ) from exc
        if not self._native_index_matches(created, spec):
            raise OperationIndexMutationError(
                "created native fulltext index does not match the declared definition",
                cause="index_backend_failed",
            )
        return self._index_ensure_result(inputs, digest, spec, generation, status)

    async def _resolve_index_descriptor(
        self, graph_id: str, scope: str
    ) -> dict[str, Any]:
        meta_id = _index_meta_node_id(graph_id, scope)
        descriptor = await self._read_index_descriptor(meta_id)
        if descriptor is None:
            raise OperationIndexMismatchError(
                f"index descriptor is missing for scope {scope!r}", path="scope"
            )
        if descriptor["graph_id"] != graph_id or descriptor["scope"] != scope:
            raise OperationIndexIntegrityError(
                "index descriptor graph/scope binding is inconsistent",
                path="descriptor",
            )
        return descriptor

    @staticmethod
    def _index_spec(descriptor: Mapping[str, Any]) -> FulltextIndexSpec:
        return FulltextIndexSpec(
            index_name=descriptor["index_name"],
            label=descriptor["scope_label"],
            property=INDEX_DOCUMENT_PROPERTY,
            analyzer=descriptor["analyzer"],
        )

    async def _verify_index_backend(
        self, descriptor: Mapping[str, Any], spec: FulltextIndexSpec
    ) -> None:
        info = await self._boundary.inspect_fulltext_index(spec.index_name)
        if not self._native_index_matches(info, spec):
            raise OperationIndexMismatchError(
                "native fulltext index is missing or differs from the declared definition",
                path="index",
            )

    @staticmethod
    def _index_doc_node_id(
        graph_id: str, definition_digest: str, record_id: str
    ) -> str:
        return "swe_ftdoc_" + _lossless_sha256_hex(
            {
                "kind": "doc",
                "graph_id": graph_id,
                "definition_digest": definition_digest,
                "record_id": record_id,
            },
            field_name="index_document",
        )

    @staticmethod
    def _index_doc_properties(
        document: IndexDocument, definition_digest: str
    ) -> dict[str, Any]:
        return {
            "record_id": document.record_id,
            INDEX_DOCUMENT_PROPERTY: document.text,
            "text_sha256": document.text_sha256,
            "source_uri": document.source_uri,
            "document_version": document.document_version,
            "content_sha256": document.content_sha256,
            "raw_locator": document.raw_locator,
            "raw_text_sha256": document.raw_text_sha256,
            "index_definition_digest": definition_digest,
        }

    async def _index_write(self, inputs: IndexWriteInputs) -> IndexWriteResult:
        return await self._run_under_index_owner(
            lambda: self._index_write_under_owner(inputs)
        )

    async def _index_write_under_owner(
        self, inputs: IndexWriteInputs
    ) -> IndexWriteResult:
        if self._boundary.capabilities.supports("private_run_backend"):
            await self._boundary.verify_private_backend()
        descriptor = await self._resolve_index_descriptor(
            inputs.graph_id, inputs.scope
        )
        if descriptor["definition_digest"] != inputs.definition_digest:
            raise OperationIndexMismatchError(
                "definition_digest does not match the scope index",
                path="definition_digest",
            )
        if descriptor["generation"] != inputs.generation:
            raise OperationIndexMismatchError(
                "generation does not match the scope index", path="generation"
            )
        spec = self._index_spec(descriptor)
        await self._verify_index_backend(descriptor, spec)
        digest = descriptor["definition_digest"]
        scope_label = descriptor["scope_label"]
        expected: list[tuple[IndexDocument, NodeRecord]] = []
        for document in inputs.documents:
            if (
                document.source_uri != descriptor["source_uri"]
                or document.document_version != descriptor["document_version"]
                or document.content_sha256 != descriptor["content_sha256"]
            ):
                raise OperationIndexMismatchError(
                    f"document {document.record_id!r} source version/hash does not "
                    "match the scope index binding",
                    path="documents",
                )
            node = NodeRecord(
                node_id=self._index_doc_node_id(
                    inputs.graph_id, digest, document.record_id
                ),
                kinds=(scope_label,),
                properties=self._index_doc_properties(document, digest),
            )
            expected.append((document, node))
        node_ids = [node.node_id for _doc, node in expected]
        existing_nodes, _pages = await self._nodes_by_id(node_ids)
        missing: list[NodeRecord] = []
        existing_count = 0
        for document, node in expected:
            existing = existing_nodes.get(node.node_id)
            if existing is not None:
                if _raw_state_node_key(existing) != _raw_state_node_key(node):
                    raise OperationIndexConflictError(
                        f"index document {document.record_id!r} already exists "
                        "with different content or binding",
                        path="documents",
                    )
                existing_count += 1
            else:
                missing.append(node)
        applied = 0
        if missing:
            try:
                mutation = await self._boundary.mutate(
                    *[
                        GraphMutation.upsert_node(node)
                        for node in sorted(missing, key=lambda item: item.node_id)
                    ]
                )
            except UnsupportedCapabilityError:
                raise
            except OperationIndexMutationError:
                raise
            except Exception as exc:  # noqa: BLE001 - destination may be partial
                raise OperationIndexMutationError(
                    "index document mutation failed; destination may be partially changed",
                    path="adapter",
                    cause="index_mutation_failed",
                ) from exc
            if mutation.applied != len(missing):
                raise OperationIndexMutationError(
                    f"index document mutation applied {mutation.applied} of "
                    f"{len(missing)} records; destination may be partially changed",
                    path="adapter",
                    cause="index_mutation_failed",
                )
            applied = mutation.applied
            try:
                if self._boundary.capabilities.supports("private_run_backend"):
                    await self._boundary.verify_private_backend()
                readback, _pages = await self._nodes_by_id(node_ids)
                info = await self._boundary.inspect_fulltext_index(spec.index_name)
            except UnsupportedCapabilityError:
                raise
            except OperationIndexMutationError:
                raise
            except Exception as exc:  # noqa: BLE001 - readback fails closed
                raise OperationIndexMutationError(
                    "index document readback failed; destination state may be unknown",
                    path="adapter",
                    cause="index_readback_mismatch",
                ) from exc
            if not self._native_index_matches(info, spec):
                raise OperationIndexMutationError(
                    "native fulltext index is missing or changed after document write",
                    path="destination",
                    cause="index_readback_mismatch",
                )
            for _document, node in expected:
                stored = readback.get(node.node_id)
                if stored is None or _raw_state_node_key(stored) != _raw_state_node_key(node):
                    raise OperationIndexMutationError(
                        "index document readback mismatch",
                        path="destination",
                        cause="index_readback_mismatch",
                    )
        return IndexWriteResult(
            graph_id=inputs.graph_id,
            scope=inputs.scope,
            definition_digest=digest,
            generation=descriptor["generation"],
            document_count=len(expected),
            inserted_count=len(missing),
            existing_count=existing_count,
            applied=applied,
        )

    async def _index_search(self, inputs: IndexSearchInputs) -> IndexSearchResult:
        descriptor = await self._resolve_index_descriptor(
            inputs.graph_id, inputs.scope
        )
        if descriptor["definition_digest"] != inputs.definition_digest:
            raise OperationIndexMismatchError(
                "definition_digest does not match the scope index",
                path="definition_digest",
            )
        if descriptor["generation"] != inputs.generation:
            raise OperationIndexMismatchError(
                "generation does not match the scope index", path="generation"
            )
        if (
            descriptor["source_uri"] != inputs.source_uri
            or descriptor["document_version"] != inputs.document_version
            or descriptor["content_sha256"] != inputs.content_sha256
        ):
            raise OperationIndexMismatchError(
                "source version/hash does not match the scope index binding",
                path="source",
            )
        spec = self._index_spec(descriptor)
        await self._verify_index_backend(descriptor, spec)
        try:
            raw_hits = await self._boundary.search_fulltext_index(
                spec.index_name, inputs.query, limit=inputs.limit
            )
        except GraphFulltextReadbackError as exc:
            raise OperationLimitError(
                "fulltext search readback exceeds the bounded payload size",
                path="limit",
            ) from exc
        readback_total = 0
        for raw in raw_hits:
            stored_text = raw.properties.get(INDEX_DOCUMENT_PROPERTY)
            if isinstance(stored_text, str):
                readback_total += len(stored_text)
        if readback_total > MAX_FULLTEXT_READBACK_CHARS:
            raise OperationLimitError(
                "fulltext search readback exceeds the bounded payload size",
                path="limit",
            )
        expected_props = _INDEX_STORED_DOCUMENT_FIELDS
        hits: list[IndexSearchHit] = []
        seen: set[str] = set()
        for raw in raw_hits:
            if raw.graph_id != inputs.graph_id:
                raise OperationIndexIntegrityError(
                    "fulltext hit belongs to a different graph scope", path="hits"
                )
            if descriptor["scope_label"] not in raw.labels:
                raise OperationIndexIntegrityError(
                    "fulltext hit lacks the bound scope label", path="hits"
                )
            props = dict(raw.properties)
            if set(props) != expected_props:
                raise OperationIndexIntegrityError(
                    "stored searchable document has missing or unexpected fields",
                    path="hits",
                )
            for field_name, max_chars in _INDEX_STORED_FIELD_BOUNDS.items():
                value = props.get(field_name)
                if not isinstance(value, str) or not value.strip():
                    raise OperationIndexIntegrityError(
                        f"stored searchable document field {field_name!r} is malformed",
                        path="hits",
                    )
                if len(value) > max_chars:
                    raise OperationIndexIntegrityError(
                        f"stored searchable document field {field_name!r} is too long",
                        path="hits",
                    )
                try:
                    value.encode("utf-8")
                except UnicodeEncodeError as exc:
                    raise OperationIndexIntegrityError(
                        f"stored searchable document field {field_name!r} is not valid UTF-8",
                        path="hits",
                    ) from exc
            if props["index_definition_digest"] != descriptor["definition_digest"]:
                raise OperationIndexIntegrityError(
                    "stored searchable document belongs to a different index definition",
                    path="hits",
                )
            if (
                props["source_uri"] != descriptor["source_uri"]
                or props["document_version"] != descriptor["document_version"]
                or props["content_sha256"] != descriptor["content_sha256"]
            ):
                raise OperationIndexIntegrityError(
                    "stored searchable document source version/hash differs from the scope",
                    path="hits",
                )
            if not _SHA256_RE.fullmatch(props["text_sha256"]) or not _SHA256_RE.fullmatch(
                props["raw_text_sha256"]
            ):
                raise OperationIndexIntegrityError(
                    "stored searchable document hash is malformed", path="hits"
                )
            match = _CHARS_LOCATOR_RE.fullmatch(props["raw_locator"])
            if match is None or int(match.group(2)) <= int(match.group(1)):
                raise OperationIndexIntegrityError(
                    "stored searchable document locator is malformed", path="hits"
                )
            try:
                actual = hashlib.sha256(
                    props[INDEX_DOCUMENT_PROPERTY].encode("utf-8")
                ).hexdigest()
            except UnicodeEncodeError as exc:
                raise OperationIndexIntegrityError(
                    "stored searchable text is not valid UTF-8", path="hits"
                ) from exc
            if actual != props["text_sha256"]:
                raise OperationIndexIntegrityError(
                    "stored searchable text does not match its bound text_sha256",
                    path="hits",
                )
            record_id = props["record_id"]
            expected_node_id = self._index_doc_node_id(
                inputs.graph_id, descriptor["definition_digest"], record_id
            )
            if raw.node_id != expected_node_id:
                raise OperationIndexIntegrityError(
                    "fulltext hit node id does not match its bound record identity",
                    path="hits",
                )
            if record_id in seen:
                raise OperationIndexIntegrityError(
                    "duplicate record_id among fulltext hits", path="hits"
                )
            seen.add(record_id)
            hits.append(
                IndexSearchHit(
                    record_id=record_id,
                    score=raw.score,
                    source_uri=props["source_uri"],
                    document_version=props["document_version"],
                    content_sha256=props["content_sha256"],
                    raw_locator=props["raw_locator"],
                    raw_text_sha256=props["raw_text_sha256"],
                    text_sha256=props["text_sha256"],
                )
            )
        hits.sort(key=lambda item: (-item.score, item.record_id))
        if len(hits) > inputs.limit:
            hits = hits[: inputs.limit]
        returned = len(hits)
        return IndexSearchResult(
            graph_id=inputs.graph_id,
            scope=inputs.scope,
            source_uri=inputs.source_uri,
            document_version=inputs.document_version,
            content_sha256=inputs.content_sha256,
            definition_digest=descriptor["definition_digest"],
            generation=descriptor["generation"],
            query_sha256=hashlib.sha256(inputs.query.encode("utf-8")).hexdigest(),
            limit=inputs.limit,
            returned=returned,
            bounded=True,
            truncated=returned >= inputs.limit,
            empty_result_proves_absence=False,
            hits=tuple(hits),
        )

    async def _publish_records(
        self, inputs: PublishRecordsInputs
    ) -> PublishRecordsResult:
        expected = inputs.content_digest
        request = PublishRecordsRequest(
            graph_id=inputs.graph_id,
            nodes=inputs.nodes,
            edges=inputs.edges,
            content_digest=expected,
        )
        try:
            receipt = await self._boundary.publish_records(request)
        except GraphPublishConflictError as exc:
            raise OperationPublishConflictError(str(exc)) from exc
        except GraphPublishPartialError as exc:
            raise OperationPublishMutationError(
                str(exc), path="adapter", cause=exc.cause
            ) from exc
        except Exception as exc:  # noqa: BLE001 - publication may be partially applied
            raise OperationPublishMutationError(
                str(exc), path="adapter", cause="publish_mutation_failed"
            ) from exc
        if not isinstance(receipt, PublishRecordsReceipt):
            raise OperationPublishMutationError(
                "publish adapter returned an invalid receipt",
                path="adapter",
                cause="publish_readback_mismatch",
            )
        if (
            receipt.graph_id != inputs.graph_id
            or receipt.content_digest != expected
            or receipt.readback_digest != expected
        ):
            raise OperationPublishMutationError(
                "publication readback or receipt differs from the requested content",
                path="destination",
                cause="publish_readback_mismatch",
            )
        if (
            receipt.inserted_node_count + receipt.reused_node_count != len(inputs.nodes)
            or receipt.inserted_edge_count + receipt.reused_edge_count != len(inputs.edges)
        ):
            raise OperationPublishMutationError(
                "publication receipt counts do not match the requested record set",
                path="destination",
                cause="publish_readback_mismatch",
            )
        return PublishRecordsResult(
            graph_id=receipt.graph_id,
            content_digest=receipt.content_digest,
            readback_digest=receipt.readback_digest,
            node_count=len(inputs.nodes),
            edge_count=len(inputs.edges),
            inserted_node_count=receipt.inserted_node_count,
            inserted_edge_count=receipt.inserted_edge_count,
            reused_node_count=receipt.reused_node_count,
            reused_edge_count=receipt.reused_edge_count,
        )

    async def _merge_collections(
        self, inputs: MergeCollectionsInputs
    ) -> MergeCollectionsResult:
        nodes, edges, merged_from = _merge_state_bases(inputs.bases, inputs.policy)
        digest = _state_digest(nodes, edges)
        mutations: list[GraphMutation] = [
            GraphMutation.upsert_node(node) for node in nodes
        ] + [GraphMutation.upsert_edge(edge) for edge in edges]
        applied = 0
        if mutations:
            result = await self._boundary.mutate(*mutations)
            applied = result.applied
        return MergeCollectionsResult(
            graph_id=inputs.graph_id,
            digest=digest,
            node_count=len(nodes),
            edge_count=len(edges),
            applied=applied,
            merged_from=merged_from,
        )

    async def _map_candidates(
        self, inputs: MapCandidatesInputs
    ) -> MapCandidatesResult:
        pattern = NodePattern(
            kinds=frozenset(inputs.kinds),
            properties=(
                PropertyFilter(
                    inputs.candidate_field, "in", inputs.candidate_ids
                ),
            ),
        )
        page = await self._boundary.query_nodes(pattern, limit=inputs.limit)
        nodes = list(page.items)
        pages = 1
        while page.next_cursor is not None:
            if pages >= self._max_pages:
                raise OperationLimitError(
                    f"candidate mapping exceeded {self._max_pages} pages"
                )
            page = await self._boundary.query_nodes(
                pattern, limit=inputs.limit, cursor=page.next_cursor
            )
            nodes.extend(page.items)
            pages += 1

        candidates = set(inputs.candidate_ids)
        by_candidate: dict[str, list[str]] = {
            candidate: [] for candidate in candidates
        }
        for node in nodes:
            value = node.properties.get(inputs.candidate_field)
            if not isinstance(value, str) or value not in candidates:
                raise OperationAdapterError(
                    f"node {node.node_id!r} matched the candidate query without "
                    f"a valid {inputs.candidate_field!r} property"
                )
            by_candidate[value].append(node.node_id)

        matches = tuple(
            CandidateMatch(
                candidate_id=candidate,
                node_ids=tuple(sorted(set(by_candidate[candidate]))),
            )
            for candidate in inputs.candidate_ids
            if by_candidate[candidate]
        )
        unmatched = tuple(
            candidate
            for candidate in inputs.candidate_ids
            if not by_candidate[candidate]
        )
        return MapCandidatesResult(
            graph_id=inputs.graph_id,
            candidate_ids=inputs.candidate_ids,
            matches=matches,
            unmatched=unmatched,
            returned_nodes=len(nodes),
            pages=pages,
        )

    async def _similar_text(
        self, inputs: SimilarTextInputs
    ) -> SimilarTextResult:
        pattern = NodePattern(kinds=frozenset(inputs.kinds))
        page = await self._boundary.query_nodes(pattern, limit=inputs.limit)
        nodes = list(page.items)
        pages = 1
        while page.next_cursor is not None:
            if pages >= self._max_pages:
                raise OperationLimitError(
                    f"similarity search exceeded {self._max_pages} pages"
                )
            page = await self._boundary.query_nodes(
                pattern, limit=inputs.limit, cursor=page.next_cursor
            )
            nodes.extend(page.items)
            pages += 1

        query_tokens = _tokens(inputs.query)
        scored: list[SimilarMatch] = []
        skipped = 0
        for node in nodes:
            value = node.properties.get(inputs.field)
            if not isinstance(value, str):
                skipped += 1
                continue
            node_tokens = _tokens(value)
            union = query_tokens | node_tokens
            score = len(query_tokens & node_tokens) / len(union)
            if score < inputs.min_score:
                continue
            label: str | None = None
            if inputs.label_field is not None:
                candidate = node.properties.get(inputs.label_field)
                if isinstance(candidate, str):
                    label = candidate
            scored.append(
                SimilarMatch(node_id=node.node_id, score=score, label=label)
            )

        scored.sort(key=lambda match: (-match.score, match.node_id))
        matches = tuple(scored[: inputs.limit])
        return SimilarTextResult(
            graph_id=inputs.graph_id,
            query=inputs.query,
            field=inputs.field,
            matches=matches,
            considered=len(nodes),
            skipped=skipped,
            returned=len(matches),
            pages=pages,
            min_score=inputs.min_score,
            label_field=inputs.label_field,
        )

    async def _similar_text_v2(
        self, inputs: SimilarTextV2Inputs
    ) -> SimilarTextV2Result:
        pattern = NodePattern(kinds=frozenset(inputs.kinds))
        page = await self._boundary.query_nodes(pattern, limit=inputs.limit)
        nodes = list(page.items)
        pages = 1
        while page.next_cursor is not None:
            if pages >= self._max_pages:
                raise OperationLimitError(
                    f"similarity search exceeded {self._max_pages} pages"
                )
            page = await self._boundary.query_nodes(
                pattern, limit=inputs.limit, cursor=page.next_cursor
            )
            nodes.extend(page.items)
            pages += 1

        query_tokens = _v2_tokens(inputs.query, inputs.stem)
        scored: list[SimilarTextV2Match] = []
        skipped = 0
        for node in nodes:
            value = node.properties.get(inputs.field)
            if not isinstance(value, str):
                skipped += 1
                continue
            node_tokens = _v2_tokens(value, inputs.stem)
            union = query_tokens | node_tokens
            score = len(query_tokens & node_tokens) / len(union)
            if score < inputs.min_score:
                continue
            label: str | None = None
            if inputs.label_field is not None:
                candidate = node.properties.get(inputs.label_field)
                if isinstance(candidate, str):
                    label = candidate
            scored.append(
                SimilarTextV2Match(
                    node_id=node.node_id, score=score, label=label
                )
            )

        scored.sort(key=lambda match: (-match.score, match.node_id))
        matches = tuple(scored[: inputs.limit])
        return SimilarTextV2Result(
            graph_id=inputs.graph_id,
            query=inputs.query,
            field=inputs.field,
            stem=inputs.stem,
            matches=matches,
            considered=len(nodes),
            skipped=skipped,
            returned=len(matches),
            pages=pages,
            min_score=inputs.min_score,
            label_field=inputs.label_field,
        )

    async def _similar_vectors(
        self, inputs: SimilarVectorsInputs
    ) -> SimilarVectorsResult:
        pattern = NodePattern(kinds=frozenset(inputs.kinds))
        page = await self._boundary.query_nodes(pattern, limit=inputs.limit)
        nodes = list(page.items)
        pages = 1
        while page.next_cursor is not None:
            if pages >= self._max_pages:
                raise OperationLimitError(
                    f"similarity search exceeded {self._max_pages} pages"
                )
            page = await self._boundary.query_nodes(
                pattern, limit=inputs.limit, cursor=page.next_cursor
            )
            nodes.extend(page.items)
            pages += 1

        dimension = len(inputs.query_vector)
        scored: list[SimilarVectorMatch] = []
        skipped = 0
        for node in nodes:
            value = node.properties.get(inputs.vector_field)
            vector = _node_vector(value, dimension)
            if vector is None:
                skipped += 1
                continue
            score = _cosine(inputs.query_vector, vector)
            if score is None:
                skipped += 1
                continue
            if score < inputs.min_score:
                continue
            label: str | None = None
            if inputs.label_field is not None:
                candidate = node.properties.get(inputs.label_field)
                if isinstance(candidate, str):
                    label = candidate
            scored.append(
                SimilarVectorMatch(node_id=node.node_id, score=score, label=label)
            )

        scored.sort(key=lambda match: (-match.score, match.node_id))
        matches = tuple(scored[: inputs.limit])
        return SimilarVectorsResult(
            graph_id=inputs.graph_id,
            vector_field=inputs.vector_field,
            dimension=dimension,
            matches=matches,
            considered=len(nodes),
            skipped=skipped,
            returned=len(matches),
            pages=pages,
            min_score=inputs.min_score,
            label_field=inputs.label_field,
        )

    async def _graph_read(self, inputs: GraphReadInputs) -> GraphReadResult:
        """Bounded breadth-first read from explicit start ids.

        Expansion uses only ``GraphBoundary.query_edges`` with endpoint-bound
        ``EdgePattern`` values and node records come from ``query_nodes`` with
        an id filter (:meth:`_nodes_by_id`), so every direction works on any
        adapter with ``query`` and ``pagination``.  Frontier nodes and their edges are visited in
        sorted order, so the same graph and inputs always give the same
        result, including where ``limit``/``edge_limit`` truncate it.
        """

        pages = 0
        found, used = await self._nodes_by_id(inputs.start_ids)
        pages += used
        missing = tuple(node_id for node_id in inputs.start_ids if node_id not in found)
        truncated = len(found) > inputs.limit
        depths: dict[str, int] = {
            node_id: 0 for node_id in sorted(found)[: inputs.limit]
        }
        records: dict[str, NodeRecord] = {
            node_id: found[node_id] for node_id in depths
        }
        traversed: dict[str, EdgeRecord] = {}
        frontier = sorted(depths)
        for level in range(1, inputs.max_depth + 1):
            if not frontier:
                break
            reached: list[str] = []
            for node_id in frontier:
                edges, used = await self._incident_edges(node_id, inputs)
                pages += used
                for edge in edges:
                    other = (
                        edge.target_id if edge.source_id == node_id else edge.source_id
                    )
                    if other not in depths:
                        if len(depths) >= inputs.limit:
                            truncated = True
                            continue
                        depths[other] = level
                        reached.append(other)
                    traversed[edge.edge_id] = edge
            frontier = sorted(set(reached))

        unresolved = tuple(sorted(set(depths) - set(records)))
        if unresolved:
            fetched, used = await self._nodes_by_id(unresolved)
            pages += used
            absent = [node_id for node_id in unresolved if node_id not in fetched]
            if absent:
                raise OperationAdapterError(
                    f"adapter returned edges to unknown nodes: {absent[:5]}",
                    cause="adapter_result",
                )
            records.update(fetched)

        edges = sorted(traversed.values(), key=lambda edge: edge.edge_id)
        if len(edges) > inputs.edge_limit:
            truncated = True
            edges = edges[: inputs.edge_limit]
        nodes = sorted(
            (
                GraphReadNode.from_record(records[node_id], depth)
                for node_id, depth in depths.items()
            ),
            key=lambda node: (node.depth, node.node_id),
        )
        return GraphReadResult(
            graph_id=inputs.graph_id,
            start_ids=inputs.start_ids,
            max_depth=inputs.max_depth,
            direction=inputs.direction,
            edge_kinds=inputs.edge_kinds,
            nodes=tuple(nodes),
            edges=tuple(GraphReadEdge.from_record(edge) for edge in edges),
            missing=missing,
            truncated=truncated,
            pages=pages,
        )

    async def _nodes_by_id(
        self, node_ids: Sequence[str]
    ) -> tuple[dict[str, NodeRecord], int]:
        """Point lookup of node records through ``GraphBoundary.query_nodes``.

        ``NodePattern.ids`` restricts the query to the requested ids, so only
        the ``query`` and ``pagination`` capabilities are needed.  The result
        is filtered to the requested ids again as defence in depth: an adapter
        that ignored the filter would page through extra nodes and hit
        ``max_pages`` instead of returning a wrong answer.  Unknown ids are
        simply absent.
        """

        ids = sorted(set(node_ids))
        if not ids:
            return {}, 0
        wanted = set(ids)
        pattern = NodePattern(ids=frozenset(ids))
        page = await self._boundary.query_nodes(pattern, limit=MAX_LIMIT)
        nodes = list(page.items)
        pages = 1
        while page.next_cursor is not None:
            if pages >= self._max_pages:
                raise OperationLimitError(
                    f"graph read exceeded {self._max_pages} node pages"
                )
            page = await self._boundary.query_nodes(
                pattern, limit=MAX_LIMIT, cursor=page.next_cursor
            )
            nodes.extend(page.items)
            pages += 1
        return {node.node_id: node for node in nodes if node.node_id in wanted}, pages

    async def _incident_edges(
        self, node_id: str, inputs: GraphReadInputs
    ) -> tuple[list[EdgeRecord], int]:
        """Edges at ``node_id`` in ``inputs.direction``, ordered by edge id."""

        kinds = frozenset(inputs.edge_kinds)
        patterns: list[EdgePattern] = []
        if inputs.direction in ("out", "both"):
            patterns.append(EdgePattern(kinds=kinds, source_id=node_id))
        if inputs.direction in ("in", "both"):
            patterns.append(EdgePattern(kinds=kinds, target_id=node_id))
        edges: dict[str, EdgeRecord] = {}
        pages = 0
        for pattern in patterns:
            page = await self._boundary.query_edges(pattern, limit=MAX_LIMIT)
            used = 1
            for edge in page.items:
                edges[edge.edge_id] = edge
            while page.next_cursor is not None:
                if used >= self._max_pages:
                    raise OperationLimitError(
                        f"graph read exceeded {self._max_pages} edge pages"
                    )
                page = await self._boundary.query_edges(
                    pattern, limit=MAX_LIMIT, cursor=page.next_cursor
                )
                for edge in page.items:
                    edges[edge.edge_id] = edge
                used += 1
            pages += used
        return sorted(edges.values(), key=lambda edge: edge.edge_id), pages

    async def _graph_read_edges(
        self, inputs: GraphReadEdgesInputs
    ) -> GraphReadEdgesResult:
        """One incident-edge page through ``GraphBoundary.query_edges``.

        SWE owns the outer cursor (query signature, snapshot version, last
        ``edge_id``, wrapped adapter cursor).  The adapter cursor stays
        opaque.  A missing, changed, or empty snapshot version, a
        non-progressing cursor, an oversized or empty-with-next page, or an
        edge that fails endpoint/direction/kind/order checks fail closed.
        """

        signature = _read_edges_query_signature(inputs)
        adapter_cursor: str | None = None
        after_edge_id: str | None = None
        expected_snapshot: str | None = None
        seen_adapter_cursors: tuple[str, ...] = ()
        if inputs.cursor is not None:
            adapter_cursor, after_edge_id, expected_snapshot, seen_adapter_cursors = (
                _decode_read_edges_cursor(inputs.cursor, signature)
            )
        kinds = frozenset(inputs.edge_kinds)
        if inputs.direction == "out":
            pattern = EdgePattern(kinds=kinds, source_id=inputs.node_id)
        else:
            pattern = EdgePattern(kinds=kinds, target_id=inputs.node_id)
        try:
            page = await self._boundary.query_edges(
                pattern, limit=inputs.limit, cursor=adapter_cursor
            )
        except GraphCursorError as exc:
            raise OperationCursorError(str(exc)) from exc
        except GraphBoundaryError as exc:
            raise OperationAdapterError(str(exc), cause="adapter_result") from exc
        snapshot_version = page.snapshot_version
        if not isinstance(snapshot_version, str) or not snapshot_version.strip():
            raise OperationCursorError(
                "adapter page is missing a non-empty snapshot_version"
            )
        if (
            expected_snapshot is not None
            and snapshot_version != expected_snapshot
        ):
            raise OperationCursorError(
                "snapshot_version changed between pages; restart the query"
            )
        items = page.items
        if len(items) > inputs.limit:
            raise OperationAdapterError(
                "adapter returned more edges than the requested limit",
                cause="adapter_result",
            )
        next_adapter_cursor = page.next_cursor
        if next_adapter_cursor is not None and (
            not isinstance(next_adapter_cursor, str) or not next_adapter_cursor
        ):
            raise OperationAdapterError(
                "adapter next_cursor must be a non-empty string",
                cause="adapter_result",
            )
        if not items and next_adapter_cursor is not None:
            raise OperationAdapterError(
                "adapter returned an empty page with a next cursor",
                cause="adapter_result",
            )
        if next_adapter_cursor is not None and (
            next_adapter_cursor == adapter_cursor
            or next_adapter_cursor in seen_adapter_cursors
        ):
            raise OperationCursorError(
                "adapter cursor did not advance; refusing to continue"
            )
        previous = after_edge_id
        seen: set[str] = set()
        for edge in items:
            if not isinstance(edge, EdgeRecord):
                raise OperationAdapterError(
                    "adapter returned an invalid edge record",
                    cause="adapter_result",
                )
            if edge.edge_id in seen:
                raise OperationAdapterError(
                    "adapter returned duplicate edge ids",
                    cause="adapter_result",
                )
            seen.add(edge.edge_id)
            if previous is not None and edge.edge_id <= previous:
                raise OperationAdapterError(
                    "adapter returned edge ids that are not strictly increasing",
                    cause="adapter_result",
                )
            previous = edge.edge_id
            if inputs.direction == "out" and edge.source_id != inputs.node_id:
                raise OperationAdapterError(
                    "adapter returned an edge that is not outgoing from node_id",
                    cause="adapter_result",
                )
            if inputs.direction == "in" and edge.target_id != inputs.node_id:
                raise OperationAdapterError(
                    "adapter returned an edge that is not incoming to node_id",
                    cause="adapter_result",
                )
            if kinds and edge.kind not in kinds:
                raise OperationAdapterError(
                    "adapter returned an edge kind outside the inclusion filter",
                    cause="adapter_result",
                )
        next_cursor: str | None = None
        if next_adapter_cursor is not None:
            history = (*seen_adapter_cursors, next_adapter_cursor)
            if len(history) > _READ_EDGES_CURSOR_SEEN:
                history = history[-_READ_EDGES_CURSOR_SEEN:]
            next_cursor = _encode_read_edges_cursor(
                signature=signature,
                snapshot_version=snapshot_version,
                after_edge_id=items[-1].edge_id,
                adapter_cursor=next_adapter_cursor,
                seen_adapter_cursors=history,
            )
        return GraphReadEdgesResult(
            graph_id=inputs.graph_id,
            node_id=inputs.node_id,
            direction=inputs.direction,
            edge_kinds=inputs.edge_kinds,
            edges=tuple(GraphReadEdge.from_record(edge) for edge in items),
            next_cursor=next_cursor,
            complete=next_cursor is None,
            snapshot_version=snapshot_version,
            pages=1,
        )

    async def _require_unchanged_state_session(
        self, expected: object, run_id: str
    ) -> None:
        try:
            current = await self._boundary.resolve_state_session(run_id)
        except Exception as exc:  # noqa: BLE001 - session loss during effect is unknown
            raise StateSessionError(
                f"state session changed during operation: {exc}",
                reason="state_session_changed",
            ) from exc
        expected_id = getattr(expected, "session_id", "")
        if current.session_id != expected_id:
            raise StateSessionError(
                "state session changed during operation",
                reason="state_session_changed",
            )

    def _replay(
        self,
        envelope: OperationEnvelope,
        key: str,
        recorded_events: tuple[OperationEvent, ...],
        result_event: OperationEvent,
        *,
        state_session: str = "",
    ) -> OperationResult:
        if not any(event.kind == EVENT_STARTED for event in recorded_events):
            raise OperationReplayError(
                "recorded result has no preceding started marker"
            )
        if result_event.operation != envelope.operation:
            raise OperationReplayError(
                f"recorded operation {result_event.operation!r} does not match "
                f"{envelope.operation!r}"
            )
        metadata = result_event.metadata
        if metadata.get("input_digest") != envelope.input_digest:
            raise OperationReplayError(
                "recorded result belongs to different inputs; refusing to replay"
            )
        if metadata.get("auth_scope") != envelope.auth_scope:
            raise OperationReplayError(
                "recorded result belongs to a different authorization scope"
            )
        try:
            recorded_value = metadata.get("value")
            if envelope.name == OPERATION_NAME:
                value: (
                    MapCandidatesResult
                    | SimilarTextResult
                    | SimilarTextV2Result
                    | SimilarVectorsResult
                    | GraphReadResult
                    | GraphReadEdgesResult
                    | StateOperationValue
                    | PersistStateResult
                    | RestoreStateResult
                    | PersistStateV2Result
                    | RestoreStateV2Result
                    | ImportStateResult
                    | ImportStateV2Result
                    | ApplyRecordsResult
                    | MergeCollectionsResult
                    | IndexEnsureResult
                    | IndexWriteResult
                    | IndexSearchResult
                ) = MapCandidatesResult.from_json(recorded_value)
            elif envelope.name == SIMILAR_OPERATION_NAME:
                value = SimilarTextResult.from_json(recorded_value)
            elif envelope.name == SIMILAR_V2_OPERATION_NAME:
                value = SimilarTextV2Result.from_json(recorded_value)
            elif envelope.name == SIMILAR_VECTORS_OPERATION_NAME:
                value = SimilarVectorsResult.from_json(recorded_value)
            elif envelope.name == READ_OPERATION_NAME:
                value = GraphReadResult.from_json(recorded_value)
            elif envelope.name == READ_EDGES_OPERATION_NAME:
                value = GraphReadEdgesResult.from_json(recorded_value)
            elif envelope.name == PERSIST_STATE_OPERATION_NAME:
                value = PersistStateResult.from_json(recorded_value)
            elif envelope.name == RESTORE_STATE_OPERATION_NAME:
                value = RestoreStateResult.from_json(recorded_value)
            elif envelope.name == PERSIST_STATE_V2_OPERATION_NAME:
                value = PersistStateV2Result.from_json(recorded_value)
            elif envelope.name == RESTORE_STATE_V2_OPERATION_NAME:
                value = RestoreStateV2Result.from_json(recorded_value)
            elif envelope.name == IMPORT_STATE_OPERATION_NAME:
                value = ImportStateResult.from_json(recorded_value)
            elif envelope.name == IMPORT_STATE_V2_OPERATION_NAME:
                value = ImportStateV2Result.from_json(recorded_value)
            elif envelope.name == APPLY_RECORDS_OPERATION_NAME:
                value = ApplyRecordsResult.from_json(recorded_value)
            elif envelope.name == PUBLISH_RECORDS_OPERATION_NAME:
                value = PublishRecordsResult.from_json(recorded_value)
            elif envelope.name == MERGE_COLLECTIONS_OPERATION_NAME:
                value = MergeCollectionsResult.from_json(recorded_value)
            elif envelope.name == INDEX_ENSURE_OPERATION_NAME:
                value = IndexEnsureResult.from_json(recorded_value)
            elif envelope.name == INDEX_WRITE_OPERATION_NAME:
                value = IndexWriteResult.from_json(recorded_value)
            elif envelope.name == INDEX_SEARCH_OPERATION_NAME:
                value = IndexSearchResult.from_json(recorded_value)
            else:
                value = StateOperationValue.from_json(recorded_value)
        except (GraphOperationError, GraphStateRejected) as exc:
            raise OperationReplayError(
                f"recorded result is malformed: {exc}"
            ) from exc
        spent = metadata.get("budget_spent_milli")
        if spent is None:
            settled = next(
                (
                    event
                    for event in recorded_events
                    if event.kind == EVENT_BUDGET_SETTLED
                ),
                None,
            )
            if settled is not None:
                spent = settled.metadata.get("spent_milli")
        if spent is not None and (
            isinstance(spent, bool)
            or not isinstance(spent, int)
            or spent < 0
        ):
            raise OperationReplayError("recorded budget amount is malformed")
        return OperationResult(
            operation=envelope.operation,
            version=envelope.version,
            idempotency_key=key,
            run_id=envelope.run_id,
            invocation_id=envelope.invocation_id,
            auth_scope=envelope.auth_scope,
            value=value,
            events=recorded_events,
            replayed=True,
            budget_spent_milli=spent,
            state_session=state_session,
        )


async def execute_operation(
    envelope: OperationEnvelope,
    boundary: GraphBoundary,
    *,
    journal: OperationJournal,
    authorized_scopes: Collection[str],
    budget: RuntimeBudget | None = None,
    events: OperationEventSink | None = None,
    cancel: asyncio.Event | None = None,
    max_pages: int = 100,
    active_run_id: str | None = None,
    artifact_store: ArtifactStore | None = None,
) -> OperationResult:
    """One-shot convenience wrapper around :class:`GraphOperationRunner`."""

    runner = GraphOperationRunner(
        boundary,
        journal=journal,
        authorized_scopes=authorized_scopes,
        budget=budget,
        events=events,
        max_pages=max_pages,
        active_run_id=active_run_id,
        artifact_store=artifact_store,
    )
    return await runner.run(envelope, cancel=cancel)


def _read_edges_query_signature(inputs: GraphReadEdgesInputs) -> str:
    return sha256_hex(
        {
            "operation": READ_EDGES_OPERATION_ID,
            "graph_id": inputs.graph_id,
            "node_id": inputs.node_id,
            "direction": inputs.direction,
            "edge_kinds": list(inputs.edge_kinds),
        }
    )


def _encode_read_edges_cursor(
    *,
    signature: str,
    snapshot_version: str,
    after_edge_id: str,
    adapter_cursor: str,
    seen_adapter_cursors: tuple[str, ...] = (),
) -> str:
    payload = {
        "v": _READ_EDGES_CURSOR_VERSION,
        "q": signature,
        "s": snapshot_version,
        "e": after_edge_id,
        "c": adapter_cursor,
        "h": list(seen_adapter_cursors),
    }
    raw = json.dumps(
        payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True
    ).encode("ascii")
    encoded = base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=")
    if len(encoded) > _READ_EDGES_CURSOR_MAX_LENGTH:
        raise OperationAdapterError(
            "wrapped cursor exceeds the bounded length",
            cause="adapter_result",
        )
    return encoded


def _decode_read_edges_cursor(
    cursor: str, signature: str
) -> tuple[str, str, str, tuple[str, ...]]:
    if not isinstance(cursor, str) or not cursor:
        raise OperationCursorError("cursor is not a bounded opaque string")
    if len(cursor) > _READ_EDGES_CURSOR_MAX_LENGTH:
        raise OperationCursorError("cursor exceeds the bounded length")
    try:
        padded = cursor + "=" * (-len(cursor) % 4)
        raw = base64.b64decode(
            padded.encode("ascii"), altchars=b"-_", validate=True
        )
        payload = json.loads(raw)
    except (UnicodeEncodeError, binascii.Error, ValueError, json.JSONDecodeError) as exc:
        raise OperationCursorError("cursor is malformed") from exc
    version = payload.get("v") if isinstance(payload, dict) else None
    if (
        not isinstance(payload, dict)
        or type(version) is not int
        or version != _READ_EDGES_CURSOR_VERSION
    ):
        raise OperationCursorError("cursor version is unsupported")
    if payload.get("q") != signature:
        raise OperationCursorError("cursor does not belong to this query")
    adapter_cursor = payload.get("c")
    after_edge_id = payload.get("e")
    snapshot_version = payload.get("s")
    history = payload.get("h")
    if not isinstance(adapter_cursor, str) or not adapter_cursor:
        raise OperationCursorError("cursor adapter payload is malformed")
    if not isinstance(after_edge_id, str) or not after_edge_id:
        raise OperationCursorError("cursor edge payload is malformed")
    if not isinstance(snapshot_version, str) or not snapshot_version.strip():
        raise OperationCursorError("cursor snapshot_version is missing")
    if not isinstance(history, list) or not all(
        isinstance(item, str) and item for item in history
    ):
        raise OperationCursorError("cursor history payload is malformed")
    extra = set(payload) - {"v", "q", "s", "e", "c", "h"}
    if extra:
        raise OperationCursorError("cursor payload is malformed")
    return adapter_cursor, after_edge_id, snapshot_version, tuple(history)


def _describe(error: BaseException) -> str:
    return f"{type(error).__name__}: {error}"


def _is_ephemeral_read_edges_journal(journal: OperationJournal) -> bool:
    """True for in-process RAM journals; computed without I/O."""

    return isinstance(journal, MemoryOperationJournal)


def _require_ephemeral_read_edges_journal(journal: OperationJournal) -> None:
    """Refuse durable journals before ``graph.read_edges.v1`` reads edges.

    Edge properties may live in RAM on ``MemoryOperationJournal`` for
    replay.  ``RunStoreOperationJournal`` (and any other durable journal)
    is classified without I/O and fail-closed after authorization so no
    durable read, save, or write happens on any ``graph.read_edges.v1`` path.
    """

    if _is_ephemeral_read_edges_journal(journal):
        return
    raise OperationJournalError(
        "graph.read_edges.v1 requires an ephemeral MemoryOperationJournal; "
        "edge properties must not enter a durable RunStore journal"
    )


def _read_edges_receipt(value: GraphReadEdgesResult) -> dict[str, Any]:
    """Counts/status only; never edge records or properties."""

    return {
        "graph_id": value.graph_id,
        "node_id": value.node_id,
        "complete": value.complete,
        "pages": value.pages,
        "snapshot_version": value.snapshot_version,
        "edge_count": len(value.edges),
    }


def _read_edges_receipt_from_stored(value: Any) -> dict[str, Any]:
    if isinstance(value, GraphReadEdgesResult):
        return _read_edges_receipt(value)
    if isinstance(value, Mapping):
        edges = value.get("edges")
        if isinstance(edges, (str, bytes)) or not isinstance(edges, Sequence):
            count = 0
        else:
            count = len(edges)
        return {
            "graph_id": value.get("graph_id"),
            "node_id": value.get("node_id"),
            "complete": value.get("complete"),
            "pages": value.get("pages"),
            "snapshot_version": value.get("snapshot_version"),
            "edge_count": count,
        }
    raise OperationAdapterError(
        "graph.read_edges.v1 receipt is not a GraphReadEdgesResult",
        cause="adapter_result",
    )


def _sink_visible_event(event: OperationEvent) -> OperationEvent:
    """Public sinks never see ``graph.read_edges.v1`` edge payloads."""

    if event.operation != READ_EDGES_OPERATION_ID:
        return event
    if event.kind != EVENT_RESULT:
        return event
    metadata = dict(event.metadata)
    metadata["value"] = _read_edges_receipt_from_stored(metadata.get("value"))
    return replace(event, metadata=metadata)


def _budget_settlement_value(name: str, value: Any) -> Any:
    """Budget outcomes must not persist ``graph.read_edges.v1`` edge payloads."""

    if name != READ_EDGES_OPERATION_NAME:
        return value.to_json()
    if not isinstance(value, GraphReadEdgesResult):
        raise OperationAdapterError(
            "graph.read_edges.v1 budget settlement is not a GraphReadEdgesResult",
            cause="adapter_result",
        )
    return _read_edges_receipt(value)


def _required_capabilities(name: str) -> tuple[str, ...]:
    if name in (
        OPERATION_NAME,
        SIMILAR_OPERATION_NAME,
        SIMILAR_V2_OPERATION_NAME,
        SIMILAR_VECTORS_OPERATION_NAME,
        PERSIST_STATE_OPERATION_NAME,
        PERSIST_STATE_V2_OPERATION_NAME,
    ):
        return ("query", "pagination")
    if name == READ_OPERATION_NAME:
        return ("query", "pagination")
    if name == READ_EDGES_OPERATION_NAME:
        return ("query", "pagination", "coherent_edge_snapshot")
    if name == PERSIST_OPERATION_NAME:
        return ("snapshot",)
    if name == RESTORE_OPERATION_NAME:
        return ("restore",)
    if name in _IMPORT_OPERATION_NAMES or name == APPLY_RECORDS_OPERATION_NAME:
        return ("snapshot", "mutate", "private_run_backend")
    if name == PUBLISH_RECORDS_OPERATION_NAME:
        return ("publish_records",)
    if name == INDEX_ENSURE_OPERATION_NAME:
        return ("fulltext_index", "query", "pagination", "mutate")
    if name == INDEX_WRITE_OPERATION_NAME:
        return ("fulltext_index", "query", "pagination", "mutate")
    if name == INDEX_SEARCH_OPERATION_NAME:
        return ("fulltext_index", "query", "pagination")
    if name in (
        RESTORE_STATE_OPERATION_NAME,
        RESTORE_STATE_V2_OPERATION_NAME,
        MERGE_COLLECTIONS_OPERATION_NAME,
    ):
        return ("mutate",)
    return ()


def _state_error(exc: GraphStateRejected) -> GraphOperationError:
    if exc.code == "forbidden":
        return OperationForbiddenError()
    return OperationInputError(exc.code, path=exc.code)


def _raise_recorded_rejection(event: OperationEvent) -> None:
    """Replay a recorded ``input_rejected``.  The key does not run again."""

    reason = event.metadata.get("reason")
    code = reason if isinstance(reason, str) and reason else (event.error or "format")
    if code == "forbidden" or event.error == "FORBIDDEN":
        raise OperationForbiddenError()
    raise OperationInputError(str(code), path=str(code))


__all__ = [
    "APPLY_RECORDS_OPERATION_ID",
    "APPLY_RECORDS_OPERATION_NAME",
    "APPLY_RECORDS_OPERATION_VERSION",
    "GRAPH_OPERATION_JOURNAL_NAMESPACE",
    "GRAPH_STATE_PROJECTION_VERSION",
    "IMPORT_STATE_OPERATION_ID",
    "IMPORT_STATE_OPERATION_NAME",
    "IMPORT_STATE_OPERATION_VERSION",
    "INDEX_ANALYZERS",
    "INDEX_DEFINITION_FORMAT",
    "INDEX_DEFINITION_VERSION",
    "INDEX_DESCRIPTOR_KIND",
    "INDEX_DOCUMENT_PROPERTY",
    "INDEX_ENSURE_OPERATION_ID",
    "INDEX_ENSURE_OPERATION_NAME",
    "INDEX_ENSURE_OPERATION_VERSION",
    "INDEX_SEARCH_OPERATION_ID",
    "INDEX_SEARCH_OPERATION_NAME",
    "INDEX_SEARCH_OPERATION_VERSION",
    "INDEX_WRITE_OPERATION_ID",
    "INDEX_WRITE_OPERATION_NAME",
    "INDEX_WRITE_OPERATION_VERSION",
    "IndexDocument",
    "IndexEnsureInputs",
    "IndexEnsureResult",
    "IndexSearchHit",
    "IndexSearchInputs",
    "IndexSearchResult",
    "IndexWriteInputs",
    "IndexWriteResult",
    "IMPORT_STATE_V2_OPERATION_ID",
    "IMPORT_STATE_V2_OPERATION_NAME",
    "IMPORT_STATE_V2_OPERATION_VERSION",
    "JOURNAL_KEY_FIELD",
    "MERGE_COLLECTIONS_OPERATION_ID",
    "MERGE_COLLECTIONS_OPERATION_NAME",
    "MERGE_COLLECTIONS_OPERATION_VERSION",
    "MERGE_OPERATION_ID",
    "MERGE_OPERATION_NAME",
    "MIN_STEM_LENGTH",
    "MIN_TOKEN_LENGTH",
    "OPERATION_ID",
    "OPERATION_NAME",
    "OPERATION_VERSION",
    "MAX_INDEX_BATCH_TEXT_CHARS",
    "MAX_INDEX_DOCUMENTS",
    "MAX_INDEX_DOCUMENT_VERSION_CHARS",
    "MAX_INDEX_GRAPH_ID_CHARS",
    "MAX_INDEX_QUERY_CHARS",
    "MAX_INDEX_RAW_LOCATOR_CHARS",
    "MAX_INDEX_RECORD_ID_CHARS",
    "MAX_INDEX_SCOPE_CHARS",
    "MAX_INDEX_SEARCH_LIMIT",
    "MAX_INDEX_SOURCE_URI_CHARS",
    "MAX_INDEX_TEXT_CHARS",
    "MAX_READ_DEPTH",
    "MAX_READ_STARTS",
    "PERSIST_OPERATION_ID",
    "PERSIST_OPERATION_NAME",
    "PERSIST_STATE_OPERATION_ID",
    "PERSIST_STATE_OPERATION_NAME",
    "PERSIST_STATE_OPERATION_VERSION",
    "PERSIST_STATE_V2_OPERATION_ID",
    "PERSIST_STATE_V2_OPERATION_NAME",
    "PERSIST_STATE_V2_OPERATION_VERSION",
    "PUBLISH_RECORDS_OPERATION_ID",
    "PUBLISH_RECORDS_OPERATION_NAME",
    "PUBLISH_RECORDS_OPERATION_VERSION",
    "READ_DIRECTIONS",
    "READ_EDGES_DIRECTIONS",
    "READ_EDGES_OPERATION_ID",
    "READ_EDGES_OPERATION_NAME",
    "READ_EDGES_OPERATION_VERSION",
    "READ_OPERATION_ID",
    "READ_OPERATION_NAME",
    "READ_OPERATION_VERSION",
    "RESTORE_OPERATION_ID",
    "RESTORE_OPERATION_NAME",
    "RESTORE_STATE_OPERATION_ID",
    "RESTORE_STATE_OPERATION_NAME",
    "RESTORE_STATE_OPERATION_VERSION",
    "RESTORE_STATE_V2_OPERATION_ID",
    "RESTORE_STATE_V2_OPERATION_NAME",
    "RESTORE_STATE_V2_OPERATION_VERSION",
    "STATE_FORMAT",
    "STATE_VERSION",
    "SUPPORTED_OPERATION_IDS",
    "SIMILAR_OPERATION_ID",
    "SIMILAR_OPERATION_NAME",
    "SIMILAR_OPERATION_VERSION",
    "SIMILAR_V2_OPERATION_ID",
    "SIMILAR_V2_OPERATION_NAME",
    "SIMILAR_V2_OPERATION_VERSION",
    "SIMILAR_VECTORS_OPERATION_ID",
    "SIMILAR_VECTORS_OPERATION_NAME",
    "SIMILAR_VECTORS_OPERATION_VERSION",
    "ApplyRecordsInputs",
    "ApplyRecordsResult",
    "CandidateMatch",
    "GraphOperationError",
    "GraphReadEdge",
    "GraphReadEdgesInputs",
    "GraphReadEdgesResult",
    "GraphReadInputs",
    "GraphReadNode",
    "GraphReadResult",
    "GraphOperationRunner",
    "GraphStateArtifactReference",
    "ImportSourceSummary",
    "ImportStateInputs",
    "ImportStateResult",
    "ImportStateV2Result",
    "graph_state_projection_digest",
    "MapCandidatesInputs",
    "MapCandidatesResult",
    "MergeBasis",
    "MergeCollectionsInputs",
    "MergeCollectionsResult",
    "MemoryOperationEventSink",
    "MemoryOperationJournal",
    "OperationAdapterError",
    "OperationApplyConflictError",
    "OperationApplyMutationError",
    "OperationArtifactError",
    "OperationAuthorizationError",
    "OperationImportConflictError",
    "OperationImportMutationError",
    "OperationIndexConflictError",
    "OperationIndexIntegrityError",
    "OperationIndexMismatchError",
    "OperationIndexMutationError",
    "OperationPublishConflictError",
    "OperationPublishMutationError",
    "OperationBudget",
    "OperationBudgetRefused",
    "OperationCancelled",
    "OperationCapabilityError",
    "OperationCursorError",
    "OperationEnvelope",
    "OperationForbiddenError",
    "OperationEvent",
    "OperationEventSink",
    "OperationGraphMismatchError",
    "OperationInputError",
    "OperationJournal",
    "OperationJournalError",
    "OperationLimitError",
    "OperationReplayError",
    "OperationResult",
    "OperationUnsupportedError",
    "PersistStateInputs",
    "PersistStateResult",
    "PublishRecordsInputs",
    "PublishRecordsResult",
    "PersistStateV2Result",
    "RestoreStateInputs",
    "RestoreStateResult",
    "RestoreStateV2Inputs",
    "RestoreStateV2Result",
    "RunStoreOperationJournal",
    "SimilarMatch",
    "SimilarTextInputs",
    "SimilarTextResult",
    "SimilarTextV2Inputs",
    "SimilarTextV2Match",
    "SimilarTextV2Result",
    "SimilarVectorMatch",
    "SimilarVectorsInputs",
    "SimilarVectorsResult",
    "execute_operation",
]
