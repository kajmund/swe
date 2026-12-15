# Generic append-only record application (`graph.apply_records.v1`)

**Status:** implemented generic SWE operation over managed private run
backends. It knows no domain labels, versioning policy or Research schemas.

## Operation

`graph.apply_records.v1` (`APPLY_RECORDS_OPERATION_ID`) additively applies one
exact batch of generic `NodeRecord` and `EdgeRecord` inputs to the open graph,
without an artifact store, publication capability or permanent-knowledge
meaning.

- Input (`ApplyRecordsInputs`): `graph_id`, `nodes` and `edges`.
  - A node is exactly `{"id", "kinds", "properties"}`: non-empty text `id`, a
    sequence of non-empty text `kinds` (normalised sorted/unique by
    `NodeRecord`) and a JSON object `properties`.
  - An edge is exactly `{"id", "source", "target", "kind", "properties"}`:
    non-empty text id/source/target/kind and a JSON object properties.
  - Duplicate node ids or duplicate edge ids within one batch, unknown or
    missing fields, non-JSON properties and an empty batch fail with
    `OperationInputError` before dispatch.
  - Edge endpoints may be incoming nodes or existing destination nodes, but
    must exist in their union at preflight; a dangling edge fails closed
    before any mutation.
- Envelope: `OperationEnvelope.graph_apply_records(...)`. Input digests and
  idempotency keys use the lossless v2 identity, so exact strings (including
  NFD/NFC and CRLF/LF variants) and exact JSON types (`bool`, `int`, `float`,
  signed zero, nested values) remain distinct. Changed inputs under the same
  journal key fail with `OperationReplayError` before dispatch.
- Required capabilities: `snapshot`, `mutate` and `private_run_backend`. The
  operation runs only on a grant-bound `ManagedPrivateTraverseBackend`; shared
  or persistent backends fail closed with `OperationCapabilityError` before
  budget reservation or mutation. A claimed capability without an issued
  managed grant fails grant verification.

## Relation to existing graph write operations

`graph.import_state.v1/v2` consume pre-existing `swe.graph.state` artifact
references produced through SWE graph state persistence; there is no public
operation that builds such an artifact from a new caller-supplied record batch.
`graph.restore_state.v1` accepts an inline artifact but is overwrite-capable
and does not require a private grant, snapshot preflight or readback.
`graph.publish_records.v1` requires an atomic backend transaction capability
that Traverse does not advertise. `graph.apply_records.v1` is the generic
direct-record append-only operation for grant-bound private graphs; it reuses
the existing managed-private owner-write guard, snapshot/mutate/readback
algorithm and lossless identity contract. It does not replace or change any
state-artifact or publication operation.

## Exact append-only semantics

1. Acquire the managed private owner-write guard and verify the active grant.
   The guard is held across the whole preflight, mutation and readback window;
   any concurrent SWE write path on the same managed backend fails closed.
2. Snapshot the destination and verify its `graph_id`. Records are identified
   exactly by node id and edge id; equality is exact lossless JSON comparison
   of kinds/properties and edge endpoints/kind/properties with no NFC/CRLF
   normalisation and no Python `==` type conflation (`True`/`1`/`1.0` differ).
3. For every incoming record:
   - identical existing destination record: skip and count as existing;
   - same id with different exact content: fail closed with
     `OperationApplyConflictError` before any mutation;
   - missing record: append to the sorted node-then-edge mutation list.
   All incoming edges must resolve endpoints in the destination-plus-incoming
   node set; otherwise fail closed before mutation. Existing destination
   records not in the batch are preserved untouched. There is no clear,
   delete, overwrite or conflict-winner option.
4. If mutations are needed, call `GraphBoundary.mutate` once with missing
   nodes then edges in sorted id order. The applied count must equal the
   mutation count.
5. Read back a full destination snapshot and verify it equals the exact
   expected destination (pre-existing records plus appended records). A
   readback mismatch, failed mutation, grant revocation or early release fails
   closed as described below.

Traverse mutation application is sequential and not claimed atomic. On a
partial mutation failure or readback mismatch the operation raises
`OperationApplyMutationError` with cause `apply_mutation_failed` or
`apply_readback_mismatch`; already-written records remain visible. No rollback
is claimed, no result marker is written, the budget hold stays pending for
host reconciliation, and a retry of the same started journal key fails with
`OperationReplayError`.

## Bounded result and projection

`ApplyRecordsResult` contains only compact metadata: `graph_id`, input batch
`node_count`/`edge_count`, `inserted_node_count`/`inserted_edge_count`,
`existing_node_count`/`existing_edge_count`, `applied`, and the full-destination
`projection_version`/`projection_digest` computed by
`swe.graph_state.graph_state_projection_digest` from the verified readback.
The journal `result` event contains this bounded result only, never node/edge
payloads or id lists.

## Journal, replay, cancellation and sessions

The operation reuses the existing `GraphOperationRunner` authorization, journal,
replay, budget and `swe.execution-session.v1` contracts. The same envelope key
replays the recorded result without adapter dispatch; changed inputs under the
same key fail closed. A session change during dispatch follows the existing
rule: no result marker, pending budget hold until host reconciliation. A
cancellation or ordinary failure releases owner-write ownership in `finally`.
A grant revocation or backend close during preflight or effect fails closed;
failures after a possible mutation leave a pending hold and no result marker.

## Minimal verification

Real pinned Traverse tests cover additive insertion into a non-empty private
graph, exact idempotent reuse, replay and changed-input refusal, node/edge and
dangling-endpoint conflicts before mutation, shared/fake/revoked grant refusal,
owner-write serialization across preflight/mutate/readback, cancellation
release, partial mutation failure with pending hold and replay refusal, rogue
readback mismatch, grant revocation mid-apply, session rotation with pending
no-result retry, lossless identity, input validation and bounded result
serialization.
