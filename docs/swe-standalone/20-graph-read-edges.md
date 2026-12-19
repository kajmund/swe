# 20 — `graph.read_edges.v1`

**Operation id:** `graph.read_edges.v1` (`READ_EDGES_OPERATION_NAME =
"graph.read_edges"`, `READ_EDGES_OPERATION_VERSION = 1`,
`READ_EDGES_OPERATION_ID = "graph.read_edges.v1"`).
**Kind:** read operation. It is **not** in either state-operation set and
never mutates.
**Owner:** SWE owns the execution envelope (validation, authorization,
capability gate, budget, journal, replay), the outer pagination cursor, and
the fail-closed page checks. The host supplies the `GraphBoundary` adapter.
Graph semantics, ranking and provenance stay with the caller.

## 1. Purpose and non-claim

`graph.read.v1` walks a bounded neighbourhood and **truncates** when the node
or edge set hits `MAX_LIMIT`. That is the wrong primitive for a complete
incident-edge inventory of one anchor: a dump node with more than
`MAX_LIMIT` outgoing edges cannot be listed without silent truncation.

`graph.read_edges.v1` is the generic authorized page of edges incident to
**one** node. Completeness is a terminal `complete` flag (`next_cursor is
None`). There is no `truncated` flag and no silent drop.

It is **not** a query language, a multi-hop walk, a ranking, or a domain
schema. `graph.read.v1` remains the neighbourhood read.
`graph.map_candidates.v1` remains node-id mapping. Text and vector similarity
remain `graph.similar_text.*` and `graph.similar_vectors.v1`.

## 2. Inputs (`GraphReadEdgesInputs`)

| Field | Type | Default | Rule |
| --- | --- | --- | --- |
| `graph_id` | `str` | required | non-empty; must equal the open boundary graph |
| `node_id` | `str` | required | non-empty incident-edge anchor |
| `direction` | `str` | `"out"` | `"out"` or `"in"` only |
| `edge_kinds` | `tuple[str, ...]` | `()` | inclusion filter; empty means every kind |
| `limit` | `int` | `100` | `1..MAX_LIMIT` (1000, unchanged) |
| `cursor` | `str \| None` | `None` | opaque SWE continuation from a previous page |

`from_json` rejects unknown keys and requires `graph_id` and `node_id`.
`direction="both"` is refused with an explicit error in v1 (double-counting
and self-loop complexity). A later version may add it.

## 3. Semantics

1. **Pattern.** The runner builds one endpoint-bound `EdgePattern`:
   `source_id=node_id` for `out`, `target_id=node_id` for `in`, plus the
   `edge_kinds` inclusion filter. It calls `GraphBoundary.query_edges` once
   per invocation with the caller `limit` and the **unwrapped adapter
   cursor**.
2. **Order.** Returned `edges` are strictly increasing by `edge_id`. The
   in-memory adapter pages `query_edges` in that order.
3. **Page checks (fail closed).** Oversized page (`len(items) > limit`);
   empty page with `next_cursor`; duplicate `edge_id`; non-strictly-increasing
   `edge_id` within the page or versus the previous page's last `edge_id`;
   wrong endpoint for `direction`; kind outside `edge_kinds`; adapter error;
   missing/empty `Page.snapshot_version`; snapshot version that differs from
   the cursor; adapter `next_cursor` that is not `None` and not a non-empty
   `str`; adapter cursor that does not advance or repeats a wrapped cursor
   from this walk. No partial result is recorded.
4. **Completeness.** `complete` is true exactly when `next_cursor` is
   `None`. The caller walks `next_cursor` until `complete`. Missing edges
   are not reported as `truncated`.
5. **Empty terminal page.** An anchor with no matching edges returns
   `edges=()`, `complete=true`. That is a fact about the graph, not an error.

## 4. Result (`GraphReadEdgesResult`)

| Field | Meaning |
| --- | --- |
| `graph_id`, `node_id`, `direction`, `edge_kinds` | echoed inputs |
| `edges` | `GraphReadEdge` (`id`/`source`/`target`/`kind`/`properties`), ordered by `edge_id` |
| `next_cursor` | opaque SWE cursor, or `null` when complete |
| `complete` | `true` iff `next_cursor is None` |
| `snapshot_version` | non-empty adapter state token, identical on every page of one walk |
| `pages` | adapter pages read in this invocation (one `query_edges` call) |

JSON uses exact field sets. `to_json`/`from_json` round-trip. Construction
and replay reject unknown keys, unordered or duplicate edge ids, edges that
fail the endpoint/kind filter, a missing snapshot version, and
`complete`/`next_cursor` disagreement.

Result and edges carry only graph-edge fields. They do not carry host-store
locators, SQLite payloads, or domain labels beyond the generic `kind`.

## 5. Outer cursor and snapshot version

SWE generates the outer cursor. The payload is opaque **unsigned** JSON
(`{v,q,s,e,c,h}` base64url). It is **not** a MAC, HMAC, or authentication
tag. Integrity here means structural and binding checks, not
tamper-proofing against an attacker who can mint a well-formed payload.

The payload binds:

- `v` — cursor format version; must be JSON integer `1` (`true` is not `1`)
- `q` — query signature (`graph_id`, `node_id`, `direction`, `edge_kinds`)
- `s` — `snapshot_version`
- `e` — last returned `edge_id`
- `c` — the adapter's opaque `next_cursor`
- `h` — bounded history of wrapped adapter cursors (cycle detection)

Callers never parse it. Fail-closed (`OperationCursorError`) cases:

- malformed encoding or JSON
- unsupported or non-integer `v`
- `q` that does not match this query
- missing/empty `s`, `e`, or `c`
- extra payload fields
- `snapshot_version` that no longer matches the adapter page
- adapter `next_cursor` that is empty, non-string, unchanged, or already
  in `h`

Changing `e` inside a still-well-formed payload with matching `q`/`s` can
skip edges; that is a remaining bound of an unsigned cursor, the same as
`GraphBoundary` pagination cursors. Order and completeness still fail closed
on duplicate or non-increasing `edge_id`.

The adapter cursor stays inside the wrapper so `GraphBoundary` and host
adapters remain opaque. Before wrapping, `page.next_cursor` must be `None`
or a non-empty `str`.

`Page` has an optional `snapshot_version` (default `None` for legacy
callers). `graph.read_edges.v1` requires a non-empty value on every page.
The in-memory adapter supplies `"{version}:{identity fingerprint}"` from the
mutation counter plus node/edge ids (state is adapter-local and atomic with
mutation in that process). A third-party adapter that omits
`snapshot_version` is refused. Mutation between pages on a capable adapter
changes the token and fail-closes the continuation.

`TraverseGraphAdapter` (Traverse 0.9.2) does **not** advertise
`coherent_edge_snapshot`. The vendor server has no database-wide version, no
multi-database transaction, and no enforced single-owner mutation guard, so
a reserved-DB or in-process token is not a multi-client snapshot proof.
`graph.read_edges.v1` fail-closes on that adapter before any `query_edges`
call. An OverGraph adapter that later enforces an owner/guard (Q27) may set
the capability true.

## 6. Capability

The operation requires `("query", "pagination", "coherent_edge_snapshot")`,
preflighted **after** session-independent authorization and the durable-journal
gate, and **before** state-session resolution, journal-key scoping, and
`started`. `coherent_edge_snapshot` defaults false.
`GraphCapabilities.full()` and `read_only()` do **not** set it. The
in-memory adapter opts in explicitly when constructed without a caller
descriptor. Traverse 0.9.2 never advertises it, including when the caller
passes `GraphCapabilities.full()`. A missing capability raises
`OperationCapabilityError` and neither `resolve_state_session` nor
`query_edges` is called. There is no fallback, no silent partial page, and
no token workaround.

## 7. Authorization, journal, replay, budget

The envelope is `OperationEnvelope.graph_read_edges(...)`. It reuses
`GraphOperationRunner` with the same rules as `graph.read.v1`. Execute
order for this operation:

1. **`active_run_id`.** An envelope for another run raises
   `OperationAuthorizationError` with **zero** journal I/O (no read, save, or
   write), before journal-type classification.
2. **Journal type / durable-gate.** Whether the journal is an ephemeral
   `MemoryOperationJournal` is computed **without I/O** (`isinstance`). No
   durable store is opened, loaded, or written.
3. **`auth_scope` then `graph_id`.** These raise the same
   `OperationAuthorizationError` / `OperationGraphMismatchError` even when
   the journal is durable. A durable journal still does **no** read, save, or
   write (a public receipt-only `OperationEventSink` is optional and is not
   required for the denial). An ephemeral `MemoryOperationJournal` records
   the approved denial receipts: `authorization_denied` / `graph_mismatch`.
   A missing `coherent_edge_snapshot` does not mask these errors.
4. **Authorized + durable journal.** `OperationJournalError` with no journal
   I/O and no adapter call. A durable `RunStoreOperationJournal` is never
   read or written on any `graph.read_edges.v1` path.
5. **Authorized + `MemoryOperationJournal`.** Capability preflight
   (`query`+`pagination`+`coherent_edge_snapshot`), then state-session
   resolution (when required), then adapter / `started`.

Replay and budget follow the same runner contract as `graph.read.v1`:

- a recorded `result` replays `GraphReadEdgesResult.from_json` without
  touching the adapter, even if the graph changed since;
- a recorded `started` without a result fails closed;
- a different `input_digest` under the same idempotency key fails closed;
- ordered events: `authorized`, optional `budget_free`/`budget_reserved`,
  `started`, `adapter_completed` (`returned_edges`, `complete`, `pages`),
  `result`, optional `budget_settled`, `completed`;
- the budget needs both an envelope budget and a runner budget, or neither.
  A policy that prices the call at zero records `budget_free`.

`graph.read_edges.v1` may keep full edge properties only in an ephemeral
`MemoryOperationJournal` (RAM, for replay) and in the caller-facing
`OperationResult.value` / `OperationResult.events`. Those caller objects
are **RAM-only**: a host MUST NOT persist them (JSONL, SQLite, RunStore, or
any other durable sink). The only public persistence path is
`OperationEventSink`, which receives a receipt on `result` (`graph_id`,
`node_id`, `complete`, `pages`, `snapshot_version`, `edge_count`) and counts
on `adapter_completed`, never edge payloads — including
`MemoryOperationEventSink`. A durable `RunStoreOperationJournal` is refused
with `OperationJournalError` after a successful `auth_scope`/`graph_id`
check and before any adapter call; that refusal performs no journal
read/save/write. Auth and graph denials against a durable journal also
perform no journal I/O.
Budget settlement records the same receipt, never edge properties. Hosts
must not use SQLite as a knowledge store for this operation.

## 8. Provenance and graph scope

`graph_id` must match the open `GraphBoundary`. The operation does not add
a SQLite edge cache, a second knowledge store, or a `MAX_LIMIT` raise.
Persistent reusable knowledge remains authoritative in the graph store
through SWE public graph operations
([swe-state-and-knowledge-boundary.md](../specs/swe-state-and-knowledge-boundary.md)).

## 9. Non-goals

- Domain types (including document/unit schemas) in the SWE API
- `direction="both"` in v1
- Raising `MAX_LIMIT`
- New host-store tables, dual-write, or artifact fallback
- Importing OverGraph, Traverse, or Research into `graph_operation.py`
- Replacing `graph.read.v1` neighbourhood walks or
  `graph.map_candidates.v1` node mapping

## 10. Dependency boundary

`python/swe/graph_operation.py` imports no OverGraph, Traverse or Research
module. Tests enforce this with an AST import scan.
