# Generic atomic record publication (`graph.publish_records.v1`)

**Status:** implemented generic SWE operation and reference adapter contract.
It knows no domain labels or schemas.  Backend bindings, including a
neutral OverGraph binding, live outside SWE core.

## Operation

`graph.publish_records.v1` (`PUBLISH_RECORDS_OPERATION_ID`) atomically
compare-and-inserts one exact set of generic records into the open graph.

- Input (`PublishRecordsInputs`): `graph_id`, `nodes` and `edges`.
  - A node record is `PublishNodeRecord(label, key, properties)`.
  - An edge record is `PublishEdgeRecord(from_label, from_key, to_label,
    to_key, label, properties)`.
  - Record identities are exact `(label, key)` for nodes and exact
    `(from_label, from_key, to_label, to_key, label)` for edges.  Edge
    endpoints must be included in `nodes` in the same request (an unchanged
    existing node can be included and is reused).
  - Duplicate node identities, duplicate node keys across labels, duplicate
    edge identities, missing/extra fields, non-JSON properties and empty
    record sets fail with `OperationInputError` before dispatch.  Node keys
    are unique within one publication batch because the reference graph model
    addresses a node by its key.  Edge endpoints not present in `nodes` fail
    closed.
  - `publish_records_digest` is the deterministic lossless content identity:
    SHA-256 over canonical JSON of the versioned schema
    (`swe.graph.publish_records.v1`), exact `graph_id`, nodes sorted by
    `(label, key)` and edges sorted by endpoint labels/keys and label.  All
    strings, property keys/values, locators and code points are preserved
    exactly; NFD/NFC and CR/LF differences are distinct (no normalization).
    Exact JSON types are distinct too: `bool`, `int`, `float` and signed zero
    are never conflated, including recursively inside maps/lists.
    `publish_properties_equal` provides the same strict JSON comparison for
    backend bindings (not Python `==`).  `PublishRecordsRequest` requires
    `content_digest == publish_records_digest(graph_id, nodes, edges)`.
    The empty/id/record metadata is bounded; no full payloads enter journal
    metadata.
- Envelope: `OperationEnvelope.graph_publish_records(...)`.  The operation
  uses the existing `GraphOperationRunner` authorization, journal, replay,
  budget and state-session contracts.  Its input digest and idempotency key
  use the lossless v2 identity, so changed record content under the same
  journal key fails with `OperationReplayError` before adapter dispatch.
- Required capability: `publish_records`.  There is **no fallback** to
  `mutate`, `snapshot` or separate read-then-write calls.  An adapter must
  advertise the capability only if it implements the atomic backend contract
  below; otherwise the operation fails closed with `OperationCapabilityError`
  before `started`.

## Atomic backend contract (no TOCTOU)

A `publish_records` adapter method receives one `PublishRecordsRequest`
(`graph_id`, exact `nodes`/`edges`, expected `content_digest`) and must:

1. Open one backend transaction and, inside that same transaction, read every
   requested node/edge by its exact identity (not through a pre-transaction
   snapshot followed by a separate write).  Existing edges must be resolved
   over the actual graph records by exact publication identity, not only by a
   synthetic node/edge id; caller-chosen ids from normal mutation or restore
   must still be compared and reused.  If multiple existing edges match the
   same publication edge identity, fail closed with
   `GraphPublishConflictError` rather than guessing.
2. For every existing record: compare the full exact record (labels, keys,
   endpoint labels/keys, kind, properties) with strict JSON-type equality and
   no normalization.  `True` vs `1` vs `1.0`, `-0.0` vs `0.0` and nested
   type differences are conflicts.
   - Identical record: reuse it without writing.
   - Any different content for the same identity: fail closed with
     `GraphPublishConflictError` **before any mutation** (rollback the
     transaction; no overwrite/delete).
3. For missing records: insert them inside the same transaction, after all
   conflicts are ruled out.  Never update, clear or delete existing records.
   A backend that cannot read and write the requested records in the same
   transaction/isolation domain must not advertise `publish_records`; there
   is no partial fallback or promise of transactionality that the backend
   cannot prove.
4. Perform readback inside the transaction and verify every requested node and
   edge exactly; then commit.  The readback digest must be computed from the
   actual readback records reconstructed inside the transaction (and from
   actual committed readback where exposed), never from the request records.
   On commit conflict (another writer changed a read/written identity after
   the transaction began) fail closed with `GraphPublishConflictError`; on
   commit uncertainty/mismatch raise `GraphPublishPartialError`.  After
   commit, verify the persisted readback again where the backend exposes
   committed reads; mismatch is a partial outcome.
5. Return bounded `PublishRecordsReceipt(graph_id, content_digest,
   readback_digest, inserted_node_count, inserted_edge_count,
   reused_node_count, reused_edge_count)` with `readback_digest ==
   content_digest` and exact `inserted + reused == requested counts`.

`GraphBoundary.publish_records` and the runner validate receipt shape, graph
id, exact digest/readback and count invariants before success.  A malformed,
non-receipt, invalid-field or mismatched receipt raises
`OperationPublishMutationError` with `cause="publish_readback_mismatch"`; it is
never success.

## Failure, conflict, partial and replay semantics

- Exact reuse is idempotent: a new invocation over an identical existing record
  set returns inserted counts `0`, exact reused counts and the same
  `content_digest`; it does not rewrite existing records.  The same envelope
  key replay returns the recorded receipt without adapter dispatch.
- Existing different content raises `OperationPublishConflictError` with no
  result marker and no overwrite; other missing records in the same batch are
  not written because conflict checking precedes insertion.
- Adapter/transport/commit/readback failure after any possible write raises
  `OperationPublishMutationError` (`cause="publish_mutation_failed"` or
  `"publish_readback_mismatch"`).  No result marker is written; a pending
  budget hold is left for host reconciliation; a retry of the same started
  journal key is refused with `OperationReplayError`.  No atomic rollback is
  claimed for a backend failure after commit; the failure is fail-closed and
  the host reconciles.
- The journal result contains only graph id, versioned content digest,
  readback digest and counts — never record payloads or property values.
- Cancellation/session-change behavior follows the existing runner contracts;
  a session change during publication fails closed without a result marker.

## Production neutral OverGraph binding and verification

SWE core does not import OverGraph.  The production neutral binding lives
outside SWE core in `python/swe/overgraph_adapter.py`
(`OverGraphPublishAdapter`).  A host opens its OverGraph handle inside the
active SWE invocation and injects it; the binding owns the generic
one-transaction compare-and-insert/readback/receipt algorithm and has no
Research/domain labels, no fallback path and no second store or engine.  The
host retains invocation guarding, cancellation and handle lifecycle
(`close_database=False` by default).  The test suite exercises this production
binding against a real `OverGraph` handle (`overgraph==0.18.0` dev dependency),
using one real `OverGraph.begin_write_txn()` per publication:

- `WriteTxn.get_node_by_key` and `WriteTxn.get_edge_by_triple` read existing
  records inside the same transaction and see this transaction's staged writes.
- OverGraph rejects a concurrent commit that changed a node key or edge triple
  after the transaction began (`transaction conflict`), so two concurrent
  compare-and-insert transactions cannot both succeed or overwrite each other.
- Rolling back on conflict/readback failure leaves no staged record; a failure
  after commit leaves the committed record visible but returns no SWE success
  receipt (explicit partial outcome).

Tests cover the production `OverGraphPublishAdapter` with real OverGraph
exact readback reconstructed from actual views, replay/new-invocation reuse,
node/edge conflict rollback, concurrent node and edge compare-and-insert
conflicts (no TOCTOU), post-commit partial failure, an actual staged-readback
mismatch (perturbed staged record rolled back), malformed receipt
shapes/counts/graph/digests, strict JSON type conflicts
(`bool`/`int`/`float`/signed zero/nested), invalid inputs, capability
fail-closed and bounded journal content.  Tests subclass the production
adapter only through protected no-op transaction-observation hooks to place a
barrier or inject failure; compare/insert/readback logic is not duplicated in
tests or Research.

The reference `InMemoryGraphAdapter` implements the same contract under its
adapter lock with copy-on-write validation before applying missing records,
exact JSON-type comparison, actual staged readback reconstruction and existing
edge resolution over all caller-chosen edge ids (including mutate/restore
records); ambiguous pre-existing edges fail closed.
