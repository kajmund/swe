# Durable graph state artifacts (v2 reference contract)

**Status:** implemented host API. The v1 inline contracts
(`graph.persist_state.v1`, `graph.restore_state.v1`) are unchanged; the older
`graph.state.*` family is also unchanged.

## Operations

- `graph.persist_state.v2` (`PERSIST_STATE_V2_OPERATION_ID`) snapshots the open
  `GraphBoundary` graph through the existing `query`/`pagination` capabilities,
  builds the canonical `swe.graph.state` version 1 artifact, writes its
  canonical bytes to the host-injected durable artifact store, and returns
  `PersistStateV2Result`.
- `graph.restore_state.v2` (`RESTORE_STATE_V2_OPERATION_ID`) reads canonical
  artifact bytes from the host-injected store using the reference, verifies
  the bytes and canonical artifact/digest, and restores through the existing
  `mutate` capability as `RestoreStateV2Result`.

The envelope constructors are `OperationEnvelope.graph_persist_state_v2(...)`
and `OperationEnvelope.graph_restore_state_v2(...)`. Both reuse the existing
runner journal, authorization scope, idempotency key, replay and
`RuntimeBudget` lifecycle.

## Host artifact store

`GraphOperationRunner(..., artifact_store=...)` accepts an optional
`ArtifactStore` (defined in `swe.graph_state`):

```python
class ArtifactStore(Protocol):
    async def put_if_absent(self, digest: str, payload: bytes) -> None: ...
    async def get(self, digest: str) -> bytes | None: ...
```

- The store is host-owned and durable; SWE imports no backend and opens no
  path, URL or credential.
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
| `graph_id` | source artifact graph id |
| `digest` | existing canonical content digest over sorted nodes/edges (excludes `graph_id`) |
| `artifact_sha256` | SHA-256 of the canonical artifact bytes; this is the store key |
| `size_bytes` | exact canonical artifact byte length |

The canonical artifact bytes are `canonical_json_bytes(artifact)` using
`swe.canonicalize`. Because the existing content digest deliberately excludes
`graph_id` while the serialized artifact includes it, the store key is
`artifact_sha256`, and restore verifies both `artifact_sha256`/`size_bytes`
and the existing `_read_state_artifact` format/version/content-digest checks.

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

## Verification and fail-closed causes

Restore reads only the injected store by `reference.artifact_sha256`, then
checks in order:

1. store read error -> `OperationArtifactError(cause="artifact_store_error")`;
2. missing digest -> `cause="artifact_missing"`;
3. non-bytes payload, length/digest mismatch, invalid/non-canonical JSON, or
   stored artifact validation failure -> `cause="artifact_tampered"` or
   `cause="artifact_malformed"`;
4. artifact format/version/source graph id/content digest not matching the
   reference -> `cause="reference_mismatch"`;
5. v1 graph-id target rule -> `OperationInputError`;
6. only then `boundary.mutate`.

No boundary mutation occurs on any artifact failure. Persist store failures
fail closed with `cause="artifact_store_error"` and no result marker is
recorded.

## Journal, replay, budget and crash boundaries

- The operation journal keeps its existing event order and idempotency key.
  v2 result events carry the reference; the artifact payload is not journaled
  by SWE.
- Replay is a historical receipt: a recorded result is returned without
  re-reading the store or adapter, even if the artifact is later deleted. A
  new restore invocation always reads and verifies the store; a new persist
  invocation always writes through `put_if_absent`.
- Budget reserves before dispatch and settlement follows the existing
  `RuntimeBudget` contract. A store/adapter failure after `started` records
  `artifact_store_failed`, settles the failure cost (or leaves the hold pending
  if settlement fails) and never publishes a result marker. If the store write
  succeeds but the journal result append fails, no false receipt is published:
  retry of the same started key fails closed with `OperationReplayError` and
  the budget hold stays pending/reconcilable; no second store write or charge
  is issued by SWE.
