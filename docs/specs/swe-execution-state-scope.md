# Execution-state generation scoping for stateful graph operations (v1)

**Status:** implemented host API. **Contract version:** `swe.execution-state-scope.v1`.

## Why

Operation journals and the exact replay contract return historical receipts
without re-reading an adapter or re-running a handler. That is correct for a
durable state whose execution instance is unchanged, but not when the state
behind a boundary was lost or replaced (for example a new in-memory Traverse
server process). A historical receipt is not proof of the state on a new
instance. A host must not have to build its own epoch/replay engine in domain
code to make that distinction.

## Adapter declaration

`GraphSession.state_generation` is an optional exact string identifying one
execution-state instance behind the adapter:

- Non-empty generation: the adapter declares a specific execution-state
  instance. `TraverseGraphAdapter` generates a fresh token for each adapter
  instance (host may pass an explicit stable token for a durable server), and
  `InMemoryGraphAdapter` accepts an optional `state_generation` for tests or
  hosts that need instance-scoped state.
- Empty generation (default): legacy unscoped replay contract is preserved.

`GraphBoundary.state_generation` exposes the session generation (or the
adapter's `state_generation` property before open). The host binding owns
choosing/creating the token for its backend; SWE owns how operation identity,
journal lookup, replay and budget behave with it.

## Operation scoping rules

When the generation is non-empty, SWE derives scoped identities using
`swe.state_scope.scoped_identity` (SHA-256 over lossless structured JSON
`[version, purpose, identity, generation]`; strings are never NFC/CRLF
normalized):

- `GraphOperationRunner` scopes its operation journal key
  (`purpose="graph_operation_journal"`) and effective budget invocation id
  (`purpose="graph_operation_budget"`) to the boundary generation. Replay only
  sees receipts recorded for the same generation; a new generation executes the
  real adapter operation and reserves/journals under the new identity. The
  returned `OperationResult.idempotency_key` is the effective scoped journal
  key.
- `TextUnitStore` scopes its `RunStoreOperationJournal` key
  (`purpose="textunit_journal"`) and budget invocation id
  (`purpose="textunit_budget"`; `budget_invocation_id` accepts
  `state_generation=`) to the boundary generation. Existing empty-generation
  callers keep the legacy keys and replay behaviour.

The scoping applies to all operations on the boundary, including state
persist/restore v2 and TextUnit materialize/query/traverse/assess. It changes
no artifact/reference schema and no provider semantics. A new generation does
not by itself publish evidence; domain code still owns source/evidence binding
and publication policy, and must verify the actual state before publishing.

## Failure and recovery boundary

Replay remains a historical receipt for the same execution-state generation.
If an adapter state is lost within the same declared generation, the adapter
violated its generation contract; SWE does not silently turn replay into a new
effect. If host/domain code needs to recover, it calls SWE operations on a new
generation; SWE journals and budgets those as new operations rather than
reusing the old receipt. Workflow-level handler results remain SWE's resume
contract; domain handlers that depend on stateful adapters must verify actual
state before downstream/publication and may rehydrate through these SWE
operations.

## Tests

`python/tests/test_swe_state_scope.py` pins scoped GraphOperationRunner v2
restore replay/budget behaviour, scoped TextUnitStore journal/budget/replay
behaviour and Traverse adapter generation uniqueness.
`python/tests/test_textunit_traverse_budget.py` includes a real Traverse test
where a new adapter generation materializes real state after the previous
state is cleared.
