# Durable graph state artifacts (v2 reference contract)

**Status:** implemented host API. The v1 inline contracts
(`graph.persist_state.v1`, `graph.restore_state.v1`) are unchanged; the older
`graph.state.*` family is also unchanged.

## Operations

- `graph.persist_state.v2` (`PERSIST_STATE_V2_OPERATION_ID`) snapshots the open
  `GraphBoundary` graph through the existing `query`/`pagination` capabilities,
  builds the `swe.graph.state` version 1 artifact, writes its deterministic
  lossless JSON bytes to the host-injected durable artifact store, and returns
  `PersistStateV2Result`.
- `graph.restore_state.v2` (`RESTORE_STATE_V2_OPERATION_ID`) reads deterministic
  lossless artifact bytes from the host-injected store using the reference,
  verifies the bytes and the artifact format/version/content digest, and
  restores through the existing `mutate` capability as `RestoreStateV2Result`.
- `graph.import_state.v1` (`IMPORT_STATE_OPERATION_ID`) imports 1..N exact
  artifact references additively into the open destination graph without
  replacing, deleting or silently overwriting destination state. It requires
  the `snapshot`, `mutate` and `private_run_backend` capabilities on a
  host-managed private run backend and a host-injected artifact store, and
  returns a bounded `ImportStateResult`. Its result schema is frozen.
- `graph.import_state.v2` (`IMPORT_STATE_V2_OPERATION_ID`) uses the same
  exact-reference input, managed-private capabilities, validation, additive
  union, conflict rules, owner-write guard, journal, replay, budget and
  session contract as v1 and returns a bounded `ImportStateV2Result` that adds
  the deterministic lossless full-destination projection digest computed from
  SWE's already verified readback. No extra source read, destination or
  mutation is added.
- `graph.apply_records.v1` (`APPLY_RECORDS_OPERATION_ID`) applies one direct
  caller-supplied batch of generic nodes/edges append-only on a managed
  private backend without an artifact store (see
  [generic apply records](swe-graph-apply-records.md)). It reuses the same
  exact-lossless conflict/readback and owner-write contract, but is not a state
  artifact or reference operation.

The envelope constructors are `OperationEnvelope.graph_persist_state_v2(...)`,
`OperationEnvelope.graph_restore_state_v2(...)`,
`OperationEnvelope.graph_import_state(...)` (v1) and
`OperationEnvelope.graph_import_state_v2(...)` (v2). `graph.apply_records.v1`
has its own constructor `OperationEnvelope.graph_apply_records(...)` and
lossless identity. All reuse the existing runner journal, authorization scope,
idempotency/replay mechanism and `RuntimeBudget` lifecycle. Their input digest
and idempotency key use the lossless v2 identity described below; v1 identity
is unchanged.

## Host artifact store

`GraphOperationRunner(..., artifact_store=...)` accepts an optional
`ArtifactStore` (defined in `swe.graph_state`):

```python
class ArtifactStore(Protocol):
    async def put_if_absent(self, digest: str, payload: bytes) -> None: ...
    async def get(self, digest: str) -> bytes | None: ...
```

- The store is host-owned and durable; SWE imports no backend and opens no
  path, URL or credential. SWE's contract requires atomic immutable publish;
  a host that needs power-loss durability must make publication durable in its
  own store (for example directory-entry fsync or a transaction). The test
  file store proves process-restart persistence and concurrent atomic publish,
  not power-loss durability (it fsyncs file bytes but not the directory entry).
- `put_if_absent` must be atomic and immutable. Writing the same digest with
  the same bytes is idempotent; writing different bytes under an existing
  digest must fail closed (for example a conflict error). Concurrent writers
  of the same artifact must leave one immutable copy.
- `get` returns the exact stored bytes or `None` when absent. Store errors are
  wrapped as `OperationArtifactError(cause="artifact_store_error")`; they never
  fall through to an adapter mutation.
- There is no implicit in-memory fallback for v2. A v2 envelope with no
  injected store fails closed before `started` with
  `OperationArtifactError(cause="artifact_store_absent", path="artifact_store")`;
  an object without callable `put_if_absent`/`get` fails with
  `cause="artifact_store_invalid"`. A preflight failure records
  `artifact_store_failed` without consuming the key or reserving budget.
- A reference contains no path or URL. `GraphStateArtifactReference.from_json`
  rejects unknown fields.

## Reference identity

`GraphStateArtifactReference` fields:

| Field | Meaning |
| --- | --- |
| `format` | must be `swe.graph.state` (`STATE_FORMAT`) |
| `version` | must be `1` (`STATE_VERSION`) |
| `graph_id` | exact source artifact graph id (no NFC/CRLF normalization) |
| `digest` | unchanged v1 content digest over sorted nodes/edges (excludes `graph_id`) |
| `artifact_sha256` | SHA-256 of the deterministic lossless artifact bytes; this is the store key |
| `size_bytes` | exact deterministic lossless artifact byte length |

The stored artifact bytes use a deterministic lossless JSON encoding
(`sort_keys=True`, compact separators, UTF-8, no NFC or CR/LF string
normalization). Graph ids, node/edge ids, kinds and property values are
preserved exactly; `canonical_json_bytes` is instead used only by the unchanged
v1 content-digest formula. `artifact["digest"]` keeps that v1 content digest
formula so v1 and v2 agree, while `artifact_sha256` covers the exact lossless
bytes including the exact `graph_id` and is the store key. This avoids collapse
of distinct NFD/NFC and CRLF/LF identities and keeps a persisted reference
restorable to the exact original identities. Restore verifies both
`artifact_sha256`/`size_bytes` and the existing `_read_state_artifact`
format/version/content-digest checks.

### v2 identity and replay

- `OperationEnvelope.input_digest` for the two v2 operations is SHA-256 over
  the deterministic lossless JSON bytes of the frozen envelope inputs. NFD/NFC
  and CRLF/LF differences in `graph_id`, destination `graph_id`,
  `reference.graph_id`, `backend` or any other v2 input produce distinct
  digests. A changed input presented under the same run/invocation/journal key
  fails closed with `OperationReplayError` before the graph-mismatch check, any
  artifact-store read or any adapter mutation; it never returns the earlier
  result. v1 keeps its existing canonical input digest unchanged.
- `OperationEnvelope.idempotency_key` for v2 is SHA-256 over the deterministic
  lossless JSON bytes of `operation`, `run_id`, `invocation_id` and
  `auth_scope`. NFD/NFC or CRLF/LF variants of those raw identifiers are
  distinct v2 journal/replay keys. v1 keeps its existing canonical key
  unchanged. Journal event fields, metadata, the recorded result value and the
  replay `input_digest`/`auth_scope` checks preserve and compare raw strings.
- The existing `RuntimeBudget` and ledger keys continue to use raw `run_id` and
  `budget_invocation_id`/`invocation_id` strings without NFC/CRLF
  normalization. The lossless v2 journal key therefore cannot collapse two
  raw budget identities either.
- Source `reference.graph_id` and destination restore `graph_id` are compared
  as exact raw strings; the restore target rule is unchanged.

`PersistStateV2Result` contains `graph_id`, `reference`, `node_count`,
`edge_count` and `state_version`. Its journal `result` event contains the
reference, never the artifact payload, nodes, edges or bytes.

`RestoreStateV2Inputs` contains the destination `graph_id`, `reference` and
informational `backend` (default `A2`). Unknown fields, including an inline
`artifact`, are rejected. `RestoreStateV2Result` contains the destination
`graph_id`, the source `reference`, `applied`, `node_count`, `edge_count` and
`backend`.

## Graph identity and restore semantics

The reference's `graph_id` is the source artifact graph id; the restore input's
`graph_id` is the destination graph id. v1 graph-id semantics are preserved:
after verification, a source artifact graph id different from the destination
graph id fails closed with `OperationInputError` (`artifact graph ... is not
the target graph ...`) before any mutation. The two identities stay separate
in the reference and restore input so a future contract can opt into a
different destination rule without changing the reference schema.

## Verified additive import (`graph.import_state.v1` and `graph.import_state.v2`)

`ImportStateInputs` contains the destination `graph_id` and `sources`: 1..N
exact `GraphStateArtifactReference` values. Inline artifacts and a
conflict-winner policy are rejected; identical duplicate references in the
same input are rejected with `OperationInputError` (`sources`). Source graph
ids are preserved exactly in each reference and may differ from the
destination graph id.

Before any destination snapshot or mutation, every reference is read from the
injected `ArtifactStore` and verified exactly as restore v2 verifies bytes,
size, `artifact_sha256`, deterministic lossless JSON, format/version,
source graph id, content digest and record/edge validity. Validation failure
uses the same `OperationArtifactError` causes (`artifact_store_absent`,
`artifact_store_invalid`, `artifact_store_error`, `artifact_missing`,
`artifact_tampered`, `artifact_malformed`, `reference_mismatch`).

### Exact additive union and fail-closed overlap

Records are keyed by node id for nodes and edge id for edges. Equality is
exact lossless comparison of the raw record (node kinds/properties; edge
source/target/kind/properties), with no NFC or CR/LF normalization:

- identical records repeated across sources are deduplicated once;
- the same record already present identically in the destination is skipped;
- a source/source or source/destination record with the same id but different
  exact content fails closed with `OperationImportConflictError` **before any
  mutation**;
- all source edges must resolve endpoints inside the imported node union;
- destination records not mentioned by the sources are preserved untouched.

Only missing nodes and edges are written, in sorted node-then-edge order via
the existing `GraphBoundary.mutate` capability. There is no clear, delete or
whole-destination replacement. A pre-mutation snapshot and post-mutation
readback must both match the exact expected destination state (before state
plus missing imported records); readback mismatch fails closed.

### Managed private backend and partial-mutation boundary

`graph.import_state.v1` and `graph.import_state.v2` are supported only on a
host-managed private run backend (`ManagedPrivateTraverseBackend`) issuing a revocable, non-serializable
`PrivateBackendGrant` from an actual started isolated server instance. It
requires the `snapshot`, `mutate` and `private_run_backend` capabilities; an
adapter without the managed grant (shared or persistent backend) fails with
`OperationCapabilityError` before `started`, budget reservation or artifact
reads. Snapshot/readback is correctness verification, not concurrency
protection: all SWE write paths on the grant-bound backend (mutate, restore,
legacy alias commit and additional adapters) are serialized by the lifecycle
owner write ownership, which import holds across its entire preflight,
mutation and readback. Grant validity is verified before dispatch and during
the effect; revoked/stale grants and concurrent owner writes fail closed.
See [managed private run backends](swe-managed-private-backend.md) for the
explicit host-isolation prerequisite, lifecycle/credential restart rules and
owner-write serialization contract. There is no general distributed lease or
backend fencing claim.

Traverse adapter mutation application is sequential and not claimed atomic.
If a mutation raises, returns an inconsistent applied count, readback fails or
readback differs, either import operation (v1 or v2) raises
`OperationImportMutationError` (`import_mutation_failed` or
`import_readback_mismatch`). No result marker is written, no atomic rollback
is claimed, and any already-applied destination records remain visible. The
runner records `adapter_failed`, leaves the `RuntimeBudget` hold **pending**
for host reconciliation and refuses a retry of the same started journal key
with `OperationReplayError`. A session change during dispatch follows the
existing `swe.execution-session.v1` rule: no result marker and pending hold
until host reconcile.

### Bounded result and provenance

`ImportStateResult` returns only compact metadata, never node/edge payloads or
full ID lists:

- `graph_id`, union `node_count`/`edge_count`, `imported_*` counts,
  `existing_*` counts, `duplicate_*` counts and `applied`;
- `sources`: one `ImportSourceSummary` per input reference preserving the
  exact `GraphStateArtifactReference`, its node/edge counts and
  `membership_digest` = SHA-256 over lossless JSON
  `{"nodes": sorted node ids, "edges": sorted edge ids}` of that source.

`ImportStateV2Result` keeps those bounded fields and adds:

- `projection_version`: the exact projection format string
  (`GRAPH_STATE_PROJECTION_VERSION == "swe.graph.projection.v1"`);
- `projection_digest`: the 64-hex SHA-256 deterministic lossless projection
  digest of the **full destination** state from SWE's already verified
  `snapshot_after` readback (which equals the expected destination state in the
  readback check above). Pre-existing destination records preserved by additive
  import are included in this destination projection even though `node_count`
  and `edge_count` remain the source-union counts.

The journal result contains this compact summary/projection digest only, never
node/edge payloads or ID lists. Research owns source selection/revalidation and
OverGraph indexing of final knowledge and relevant dump references; SWE owns
only generic verified import/merge and leaves OverGraph outside this contract.

### Public destination projection digest

`swe.graph_state.graph_state_projection(snapshot)` and
`swe.graph_state.graph_state_projection_digest(snapshot)` are the public
deterministic, versioned, lossless **content** projection API. The projection
object is:

```
{
  "projection": "swe.graph.projection.v1",
  "graph_id": <exact GraphSnapshot.graph_id>,
  "nodes": [
    {"id": ..., "kinds": [...], "properties": {...}}, ...  # sorted by node id
  ],
  "edges": [
    {"id": ..., "source": ..., "target": ..., "kind": ..., "properties": {...}},
    ...  # sorted by (source_id, target_id, kind, edge_id)
  ]
}
```

Every node/edge `id`, kind, property key/value (including any locator stored in
properties), edge endpoint/kind/property and graph id is preserved exactly.
Canonical JSON (`sort_keys=True`, compact separators, ASCII-escaped JSON)
preserves every string code point without NFC/CRLF normalization; the digest
is SHA-256 over those canonical bytes. The `projection` field versions the
projection schema independently of `graph.import_state` operation versions and
the `swe.graph.state` artifact version.

`GraphSnapshot.version` is deliberately **excluded**: it is an adapter-local
counter (for example a fresh Traverse adapter starts at version 0) and is not
a portable graph revision. The digest verifies graph **content, not mutation
history**; an unchanged destination observed through a fresh public
adapter/boundary over the same backend produces the same digest. Any content
change (node/edge id, kind, properties or locator, endpoint or added/removed
record) changes the digest. Session and journal identity remain separate
SWE lifecycle/replay bindings.

Callers compare the receipt with a live snapshot through any public graph
boundary/adapter API:

```
live = await boundary.snapshot()
assert result.projection_version == GRAPH_STATE_PROJECTION_VERSION
assert result.projection_digest == graph_state_projection_digest(live)
```

The digest is bound to the exact references, owner session and journal by the
existing v2 lossless input digest/idempotency identity, `graph.import_state.v2`
result event and `ImportStateV2Result.from_json` replay validation. The v1
operation and `ImportStateResult`/`from_json` schema are unchanged and frozen;
v1 and v2 share the same import, validation, conflict and readback execution
code.

## Verification and fail-closed causes

Restore reads only the injected store by `reference.artifact_sha256`, then
checks in order:

1. store read error -> `OperationArtifactError(cause="artifact_store_error")`;
2. missing digest -> `cause="artifact_missing"`;
3. non-bytes payload, length/digest mismatch, invalid JSON, bytes that do not
   match the deterministic lossless encoding, or stored artifact validation
   failure -> `cause="artifact_tampered"` or `cause="artifact_malformed"`;
4. artifact format/version/source graph id/content digest not matching the
   reference -> `cause="reference_mismatch"`;
5. v1 graph-id target rule -> `OperationInputError`;
6. only then `boundary.mutate`.

Stored-artifact validation includes all node/edge id and kind text fields,
properties shape/JSON values, duplicate ids, and edge endpoint references
before mutation. Empty/invalid ids or kinds, non-object properties, dangling
edges and any `GraphBoundaryError`/`SwdParseError`/validation exception from
the stored artifact are classified as `OperationArtifactError` with
`cause="artifact_malformed"`; no boundary mutation occurs on any artifact
failure. Persist store failures fail closed with `cause="artifact_store_error"`
and no result marker is recorded. Adapter mutation atomicity remains
adapter-owned (the v2 restore does not add a hidden rollback contract); an
adapter that partially mutates and then raises leaves the existing adapter
behavior visible and the operation fails closed without retry.

## Journal, replay, budget and crash boundaries

- The operation journal keeps its existing event order and idempotency
  mechanism; v2 uses the lossless identity above while v1 keeps its unchanged
  key. Journal event fields and metadata preserve raw strings. v2 result events
  carry the reference; the artifact payload is not journaled by SWE.
- Replay is a historical receipt: a recorded result is returned without
  re-reading the store or adapter, even if the artifact is later deleted. The
  replay check compares the recorded lossless v2 `input_digest` and
  `auth_scope` exactly, so changed inputs never replay. A new restore
  invocation always reads and verifies the store; a new persist invocation
  always writes through `put_if_absent`.
- When the boundary declares a verifiable backend session
  (`state_session_required`; see
  [execution sessions](swe-execution-session.md)), operations resolve the
  session marker read-only before journal/budget/effect and scope journal and
  budget identities to it. A missing/changed session fails closed (a change
  during an effect leaves a pending hold, never a success receipt).
- Budget reserves before dispatch and settlement follows the existing
  `RuntimeBudget` contract, using raw identifier strings. An artifact store or
  stored-artifact failure after `started` records `artifact_store_failed`; an
  adapter failure after `started`, including a mutation that partially applies
  and then raises, records `adapter_failed`. Both settle the failure cost (or
  leave the hold pending if settlement fails) and never publish a result
  marker; a partial adapter mutation remains visible as described above. If
  the store write succeeds but the journal result append fails, no false
  receipt is published: retry of the same started key fails closed with
  `OperationReplayError` and the budget hold stays pending/reconcilable; no
  second store write or charge is issued by SWE.
