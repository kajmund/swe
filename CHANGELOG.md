# Changelog

All notable changes to this project are documented here.

## Unreleased

- Add `graph.read_edges.v1`, the generic authorized incident-edge page: one
  anchor node, `out`/`in` (v1 refuses `both`), an inclusion `edge_kinds`
  filter, `limit` `1..MAX_LIMIT` (1000 unchanged, default 100), and an opaque
  SWE cursor that wraps the adapter cursor with the query signature,
  `snapshot_version`, and last `edge_id`. Completeness is terminal
  `complete`; there is no silent `truncated`. Pages must carry a non-empty
  `snapshot_version` (generic `Page.snapshot_version`). Requires
  `query`+`pagination`+`coherent_edge_snapshot` (default false; not implied
  by `full()`/`read_only()`; in-memory adapter opts in explicitly; Traverse
  0.9.2 never advertises it and fail-closes after session-independent
  authorization and before state-session resolution or `query_edges`).
  Execute order is `active_run_id` (zero journal I/O), journal-type gate
  without I/O, `auth_scope`/`graph_id` (Memory denial receipts only; durable
  journals are not read or written), then `OperationJournalError` for an
  authorized durable journal, else capability preflight, state-session, and
  adapter. Edge payloads may exist only in an ephemeral
  `MemoryOperationJournal` and the caller `OperationResult.value`/`events`
  (RAM-only; hosts must not persist them); a durable
  `RunStoreOperationJournal` is never read or written on this operation;
  budget settlement and the public event sink are receipt-only. In-memory
  adapters fingerprint local identity. Adapter `next_cursor` must be a
  non-empty string and must advance (short cycles rejected) before wrap.
  The outer cursor is unsigned integrity/order binding, not a MAC. Malformed
  or mismatched cursors, mutation between pages, oversized/empty-with-next
  pages, duplicates, non-increasing `edge_id`, wrong endpoint/kind, and
  adapter errors fail closed. Reuses `GraphOperationRunner` (authorization,
  journal, replay, budget, `active_run_id`) as `graph.read.v1`. Spec:
  `docs/swe-standalone/20-graph-read-edges.md`.
- Add generic native BM25 fulltext index operations
  `graph.index_ensure.v1`, `graph.index_write.v1` and
  `graph.index_search.v1` over `GraphBoundary`/`GraphOperationRunner`
  (journal, budget, replay, lossless identity). Each scoped index is
  partitioned by a deterministic internal scope label derived from graph,
  scope, source version/hash, analyzer and property so native top-k is
  computed before any scope check (no post-filter trap). Inputs/outputs bind
  index definition/generation, searchable text, source version and
  raw-byte locator/hash; explicit metadata/text/batch/readback bounds; hits
  are bounded metadata-only (no text/snippet) with explicit
  `bounded`/`truncated`/`empty_result_proves_absence=false` limitations;
  changed/missing binding fields or node identity, non-UTF-8 input, wrong
  version/scope/index and missing or differently defined native indexes fail
  closed; lossless v2 graph state restore preserves bindings, rebuild persists
  the generation bump before DDL so interrupted rebuilds cannot accept the old
  generation. Adds the `fulltext_index` adapter capability (Traverse 0.9.2
  binding; excluded from `GraphCapabilities.full()` so the in-memory adapter
  never claims a search engine), validates identifiers/limits and holds the
  owner-write guard in mutating native index methods, and creates new Traverse
  nodes with labels at creation so native fulltext indexes observe them. Spec:
  `docs/specs/swe-graph-bm25-index.md`.
- `graph.read.v1` no longer requires the `subgraph` capability: node records
  are looked up with `query_nodes` and a new `NodePattern.ids` inclusion
  filter, so the operation runs on the Traverse host adapter (query, mutate,
  pagination, snapshot). `InMemoryGraphAdapter` applies `ids` via
  `NodePattern.matches`; `TraverseGraphAdapter` compiles it to
  `n.__swe_id IN $ids`. `ids` enters cursor signatures only when non-empty.
- Add `graph.read.v1`, the generic authorized graph read: explicit start ids,
  optional bounded breadth-first expansion (`out`/`in`/`both`, depth `0..5`,
  edge-kind filter, node and edge limits with an explicit `truncated` flag),
  and the exact node/edge records read. It runs through the existing
  `GraphOperationRunner` envelope (scope authorization before replay, optional
  active-run binding, capability preflight for `query`/`subgraph`/`pagination`,
  budget, append-before-effect journal, exact replay) and never mutates. Spec:
  `docs/swe-standalone/19-graph-read.md`. Unblocks kajmund/research#234.
- Correct the exact-cache reference L1 description from FIFO to LRU
  (`(last_access_ms, inserted_at_ms, key)`, already pinned by
  `test_hits_refresh_lru_eviction_order`) and state that the 10,000-hit warm
  phase measures hot-key throughput, not working-set reuse. Add a deterministic
  working-set characterization, an updated opt-in budget-dispatch boundary test,
  and the updated REA/budget audit that records the original 2026-11-23
  findings, which gaps PR #11/#16/#17 have since closed, and that PR #15 is an
  experiments-only adaptive-tariff comparison rather than a production policy.
- Add an opt-in first-class runtime budget. `WorkflowResources.budget` accepts
  `swe.budget.RuntimeBudget`, which composes a host policy with the existing
  Rust `swe-budget` ledger exposed as `swe_budget.Ledger`. Dispatch reserves
  atomically before the handler/provider call and settles once; host
  reconciliation may release a pending hold. Cancel/timeout/abandonment keep
  the reservation pending so already-billed funds are not reused early.
  Unknown cost fails closed; no general retry is added. SWD 1.0, journal v1,
  `RunResult`, and the Rust machine are unchanged. Failed settlements are
  marked pending and exposed through `pending()` / `unresolved()`;
  `reconcile_invocation(invocation_id, ...)` finishes them without releasing
  reserved funds early or allowing a double settlement. `resume` restores open
  and terminal holds from the ledger; a terminal delivery is refused before a
  re-dispatch, and terminal in-process retention is bounded (input dropped).
  The PyO3 shell lives in `crates/swe-budget-py` (wheel `swe-budget-native`),
  so `swe-native` keeps no `swe-budget` dependency and its package dry run
  passes.
- Give cancelled siblings a cancel grace before they count as abandoned, and
  signal `InvocationHandle` from `reap_owned` when `run` / `resume` itself is
  cancelled so hosts still see `handle.cancel`.
- Add `InvocationHandle` and `current_invocation()` around every handler and
  provider call. Hosts keep `async def handler(payload)` and read the
  ContextVar. SWE sets `handle.cancel` and `reason` (`timeout` vs `cancel`)
  before `task.cancel()`. Unfinished work is detached into a bounded
  abandoned-work registry so `reap_owned` cannot hang; exceeding the cap
  fails closed on new dispatch. The registry is keyed by task identity so
  resume of the same invocation id cannot overwrite an earlier attempt.
  Orphaned exact-cache provider computes count toward the same cap of the
  runner whose capacity owns the compute, including when caches are shared.
  The cache notifies that owner immediately when the last waiter leaves, so
  late exceptions are consumed without charging a coalesced runner; the last
  waiter still drops the L1 flight. Compute cancellation precedes that
  notification, whose failure is contained so it cannot replace the waiter's
  cancellation. SWE does not claim the provider received cancel, stopped
  billing, or that the OS socket closed.
- Add host-owned per-action timeouts on `WorkflowResources.action_timeouts`,
  keyed by SWD node id. SWD 1.0 is unchanged, retry stays unsupported, and
  action expiry does not call `Machine.tick`. Once the per-action deadline
  has passed, the invocation is terminal `kind=timeout` even if the handler
  swallows `CancelledError` or later returns a value; the late result is
  discarded. Expiry uses handler completion time, not delayed settlement.
  After cancel, SWE waits a short grace period and then detaches a task
  that has not finished into a runner-owned abandoned-work registry (cap =
  `concurrency`), including when `cancel_event` fires during grace. New
  dispatch fails closed at that cap. Blocking I/O (`time.sleep`, blocking
  sockets, threads that ignore cancel) is not force-stopped and may continue
  after SWE has settled the timeout.
- Accept structured invocation errors (`kind`, `message`, optional `path` and
  opaque `payload`) on `InvocationRecord.error` and `Machine.fail`, while still
  replaying legacy string errors as `handler`. No journal schema change.
  Live and replayed failures share one normalization; empty messages and
  non-JSON payloads fail cleanly. `RunStore` must persist the error as JSON.
- Extract the generic SWE kernel, Python host, budget ledger, reference app,
  frozen contracts, and verification gates into an independent repository.
- Add a static microtask DAG compiler that lowers batches to existing SWD 1.0
  map stages, with bounded concurrency, cancellation, replay coverage, and a
  10,000-operation throughput quality gate. No frozen wire contract changes.
- Add ActionOffer 0.x and a bounded exact `DecisionCache` L1, with approve
  going through existing SWE dispatch, budget, cancellation, and journal
  recovery. Frozen wire contracts and `decision_cache_key` are unchanged.
- Serialize ActionOffer approve/reject/revoke through a persistent store
  claim, persist handler effects for cross-host retry, and fail closed when
  exact-cache isolation (`auth_scope`, `policy_version`, `model`) is missing.
- Make ActionOffer claim takeover a lease-token CAS, refuse const-alias
  collisions, skip freshness only when completed or replayable work exists,
  and keep both the definition cache and L1 decision cache on true LRU eviction.
- Reconcile expired ActionOffers when a handler effect is already persisted,
  so crash recovery can settle without a second side effect.
