# Verifiable execution sessions and stateful-node rehydration (v1)

**Status:** implemented host API. **Contract version:** `swe.execution-session.v1`.

## Problem

Operation journals and `WorkflowRunner` replay historical receipts without
re-running handlers or reading adapters. That is unsafe when the execution
state behind a graph boundary was lost or replaced (for example a restarted
in-memory Traverse server or a cleared workspace): a historical receipt must
never be treated as proof of the current state. Adapter-object identity is not
backend-state identity.

## Verifiable backend session marker

A stateful backend adapter exposes a **backend-resident session marker per
`(graph_id, state_key)`** (state_key is the run/workspace key):

- **Controlled host bootstrap only:** `GraphBoundary.bootstrap_state_session`
  (adapter-specific) creates the marker if absent and returns the existing
  token if present. Creation is a single backend atomic create-if-absent
  (`MERGE ... ON CREATE` on the real Traverse backend): concurrent bootstraps
  converge on one stored token; explicit `session_id` conflict fails closed
  rather than overwriting the winner. No operation lazily creates a marker.
- **Read-only resolution:** `GraphBoundary.resolve_state_session` reads the
  marker without writing. Missing/unreadable markers raise `StateSessionError`
  (`state_session_unavailable`) and fail closed before journal writes, budget
  reservation or adapter effects.
- **Backend-derived identity:** the same backend state instance reconnected by
  a fresh adapter/client resolves the same token; clear and server restart
  invalidate the marker (or the backend state), so the next resolution fails
  closed until controlled host bootstrap creates a new token.
- **Filtering:** internal marker storage is not exposed through SWE graph or
  client user surfaces (`health` filters the reserved internal database and
  its memory; public `query` rejects the reserved database; graph
  query/snapshot/count/clear paths never include markers).
- **Traverse implementation:** `TraverseGraphAdapter(require_state_session=True)`
  stores markers in the reserved internal Traverse database
  `__swe_state_sessions__` through SWE's public host API. `TraverseClient.clear`
  deletes the matching markers together with the user graph; a server restart
  loses them. The marker database is created only by explicit bootstrap.
- **Legacy compatibility:** adapters that do not opt in keep the legacy
  unscoped behavior (`state_session_required == False`); stateful hosts must
  opt in.

## Operation session binding

`GraphOperationRunner` and `TextUnitStore` resolve the session marker **once
before** journal lookup/write, budget reservation and adapter effects, and use
that same session id for the whole operation (including lazy graph open):

- Journal keys and effective budget invocation ids are scoped to the session
  id via lossless structured JSON SHA-256 (`swe.state_session.scoped_identity`,
  purpose-separated; empty session keeps legacy identity).
- `OperationResult.state_session` records the resolved session.
- A session change during an effect (marker missing or changed after adapter
  work, before a result is recorded) raises `StateSessionError`
  (`state_session_changed`): no result receipt is written and the budget hold
  is marked pending, never settled as success or silently released.
- **Typed stateful budget key namespace:** budget requests/reservations for
  stateful operations carry `state_session` and `logical_invocation_id`.
  Their ledger keys use the versioned colon-free namespace
  `swe-session-v1-<unpadded canonical base64url(canonical ASCII JSON
  [run_id, effective invocation_id, logical_invocation_id, state_session,
  suffix])>`. Legacy keys remain the unchanged colon-delimited
  `<run_id>:<invocation_id>:<suffix>`. A stateful key contains no colon while
  every legacy key contains colons, so the namespaces are structurally
  disjoint for arbitrary run/invocation IDs, including colons, `sfs1.`-like
  values and Unicode. Typed identities must be valid Unicode scalar strings:
  surrogate code points are rejected before any ledger I/O (and lone
  surrogate escapes in a stored typed key fail restore closed), keeping v1
  key encoding injective over accepted scalar inputs. `RuntimeBudget.restore`
  accepts only a strict canonical unpadded base64url round-trip with canonical
  ASCII JSON; it validates key suffix and run id against the actual reserve
  event and fails closed with `BudgetStateError` on malformed/mismatched
  typed keys, including trailing characters, padding or colon suffixes. A
  prefix-looking key is treated as legacy metadata only when it matches the
  actual legacy `<event_run>:<invocation_id>:<suffix>` shape for that event;
  it is never misclassified, and legacy parsing/behavior for empty
  `state_session` requests is unchanged.
- **Pending hold guard:** before starting an operation under a verified
  session, SWE distinguishes live locally owned active reservations from
  restored/unknown holds and fails closed (`state_session_pending_hold`) when
  the run has:
  1. an unresolved hold without typed session metadata (empty `state_session`)
     that is **not** a live locally owned `RESERVED` reservation created or
     admitted by the current `RuntimeBudget` instance (for example a restored,
     pending, legacy, or pre-version stateful hold); or
  2. a typed unresolved hold from a prior session for the **same logical
     delivery** (even if locally owned and still `RESERVED`).

  A live locally owned `RESERVED` untyped hold belongs to a concurrent normal
  workflow handler/provider in the same process (including the parent handler
  of a stateful operation) and is allowed. Restored holds are always `PENDING`
  and `locally_owned=False`: they are never assumed active after resume, and
  an untyped restored hold must be reconciled explicitly. Concurrent active
  holds from other invocations in the same verified session and typed
  unrelated logical deliveries are allowed. The host reconciles unresolved
  holds with existing `RuntimeBudget.reconcile` / `reconcile_invocation` using
  the invocation id exposed by `pending()`/`reservation_for()`; no silent
  release, no automatic rewrite or migration of legacy keys, no duplicate
  settlement; same-session pending retry idempotence remains RuntimeBudget's
  existing behavior.

`graph.import_state.v1`, `graph.import_state.v2` and
`graph.apply_records.v1` are covered by the same session binding: their journal
and budget identities are session-scoped, a change during dispatch yields a
pending hold and no result marker, and owner write ownership is released on
failure before the session-change check fails closed. They require a
grant-bound managed private run backend; see
[managed private run backends](swe-managed-private-backend.md) and
[generic apply records](swe-graph-apply-records.md).

## Generic stateful-node / rehydration contract

`WorkflowResources.stateful_nodes: Mapping[str, StatefulNodePolicy]` declares
task nodes whose completed results depend on execution state; `state_session`
is a host provider resolving the current verified session id (read-only).

- Stateful entries must be task nodes (never provider decisions or external
  effect-delivery nodes). `StatefulNodePolicy` supplies an explicit pure/
  ephemeral `rehydrate(payload)` callback; the original handler is **not**
  re-executed. `stable_result(value)` projects the node result to its declared
  stable semantic result (excluding session/replay metadata).
- `InvocationRecord.state_session` binds a completed stateful result to the
  session that produced it. Hosts that opt into stateful nodes must persist
  and restore this field; legacy/empty state_session on a completed stateful
  invocation fails closed on resume.
- Resume resolves the current session before replay/dispatch/budget. Completed
  **non-stateful nodes and all provider invocations replay exactly as before**
  (provider costs/effects are not repeated). A completed successful stateful
  node (`ok=True`) with the same session replays normally; with a different
  session SWE dispatches the declared rehydrate callback through
  `run_rehydrator` under an active SWE invocation handle
  (semaphore/cancellation/action-deadline owned by SWE). Failed stateful
  records (`ok=False`) are never rehydrated into success; their recorded
  failure is retained/fail-closed.
- Rehydration does not reserve or settle a second workflow-node budget entry;
  the original logical node settlement remains authoritative, while real SWE
  operations invoked by the callback are budgeted by those operations under
  the current session.
- The callback's stable result must match the recorded stable result. On
  success the machine completes with the original recorded result and the
  invocation record's `state_session` is updated to the current session;
  mismatch/failure/session change during effect fails closed without
  completing downstream replay.

## Minimal pinned tests

`python/tests/test_swe_stateful_session.py` (real pinned Traverse 0.9.2) pins:

- missing marker fail-closed; controlled bootstrap; fresh adapter reconnect
  same session; clear invalidation; server restart on same port/key
  invalidation; marker filtering from health/public query;
- TextUnit reconnect replay without duplicate budget; clear/new session real
  operation; pending old-session hold fail-closed then host reconcile/retry;
- session change during effect yields pending hold and no result receipt;
- WorkflowRunner crash before persist (task cancellation after materialize and
  provider, persist incomplete) → new Traverse server/session → resume
  rehydrates materialize state via explicit callback, provider counter stays
  1, persist reads actual restored units, stable result ignores session
  metadata, updated invocation session persisted;
- legacy stateful invocation without `state_session` fails closed;
- failed stateful invocation under a changed session retains failure and does
  not invoke the rehydrator;
- concurrent explicit/implicit bootstraps converge atomically;
- same-session concurrent active hold is allowed while a typed prior-session
  unresolved hold for the same logical delivery is blocked until reconcile,
  including restored budget metadata across a real process restart;
- unresolved untyped/legacy holds (including pre-version stateful key shapes)
  fail closed across process restart until exact host reconciliation; stateful
  and legacy keys remain disjoint for colon, `sfs1.` lookalike and Unicode
  IDs; malformed/mismatched/non-canonical typed keys fail restore closed;
  legitimate legacy prefix-lookalikes are validated against actual event
  run/suffix;
- a real `WorkflowRunner` with concurrent active provider and parent handler
  reservations allows a stateful SWE graph operation; restored/pending/unknown
  untyped holds and typed prior-session holds remain blocked, while live
  locally owned `RESERVED` is distinguished from restored holds;
- typed identity surrogate code points are rejected before any ledger I/O
  using explicit scalar input validation, while valid Unicode scalar IDs
  (astral/emoji, NFC/NFD, CRLF) round-trip injectively.
