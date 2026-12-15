# Managed private run backends and exclusive owner writes

**Status:** implemented public host lifecycle for the Traverse backend.
Import operations require a grant-bound managed private backend; shared or
persistent graph backends are not importable.

## Problem and scope

A multi-step additive import must protect its destination snapshot/preflight,
mutation and readback from concurrent SWE writes. A marker-based "lease"
checked only before/after a multi-write adapter loop is not correct: a stale
writer can still land a write after lease transfer or revocation, a capability
descriptor can bypass enforcement, and replacement/alias write paths can
bypass it too. Traverse's public HTTP API does not provide atomic per-write
fencing, conditional writes, transaction endpoints or per-database writer
ownership that SWE could enforce.

The supported contract is therefore a **managed private run backend**: a real,
isolated backend instance owned by one SWE host process and one active run
workspace. This is an explicit **host/platform isolation prerequisite**, not
backend fencing. SWE verifies the host-issued grant, owner process, active
instance and serialized owner writes; the host guarantees that the private
endpoint/credential is not shared and that an old instance cannot reach a new
one. No general distributed lease, backend lock marker or stale-lease recovery
is part of this contract.

## Public lifecycle

`ManagedPrivateTraverseBackend.start(...)` (in `swe.traverse_host`) starts a
fresh isolated local Traverse server instance and only after successful startup
issues one opaque `PrivateBackendGrant` (from `swe.private_backend`).

- **Issued from an actual instance:** the grant cannot be constructed by
  callers; its constructor is private and lifecycle verification requires
  object identity with the grant registered by that active started backend.
- **One owner/process:** the grant is bound to the starting process id, a
  unique backend instance id (`pvt_...`), a lifecycle id and the backend
  instance. Use from another process, a fake grant or a revoked/stale grant
  fails closed with `PrivateBackendGrantError`.
- **Not serializable:** pickle, copy and deepcopy of a grant raise `TypeError`;
  repr does not reveal endpoints or credentials.
- **Revocable:** `revoke()` / `close()` invalidates the grant before stopping
  and reaping the server process. Revoked or stale grants fail closed for all
  adapters and import preflight.
- **Fresh instance and credential on every start/restart:** each start
  generates a new instance id and a fresh server API key. `restart()` stops the
  old instance safely and starts a new server; `restart(reuse_ports=True)` may
  reuse the port numbers but always uses a fresh credential, so stale
  credentials receive an authentication error from the new instance. No
  persisted/loaded Traverse database file may be reused across private
  lifecycles.
- **No public server/client escape:** the managed backend does not expose its
  raw server, client or credential. `backend.adapter(...)` returns a
  grant-bound `TraverseGraphAdapter`; its `.client` property fails closed.
  Constructing a raw `TraverseGraphAdapter` over a managed backend's client (if
  the host internally does so) is detected from the client's owner marker,
  automatically grant-bound and forced to advertise `private_run_backend`.

The host isolation prerequisite is explicit: backend endpoint, credential and
grant are made available only to the one active run owner; no other SWE adapter
or external writer is given access. The host must safely close the old instance
and ensure stale processes/endpoints cannot reach a new instance. Traverse's
public HTTP API cannot prove this isolation to SWE; verification is of the
host-issued grant/instance lifecycle, not a backend fencing token. Direct
non-SWE access to the private backend violates the host prerequisite.

## Capability and write serialization

`GraphCapabilities.private_run_backend` advertises a grant-bound managed
private backend. Grant-bound adapters expose:

- `verify_private_backend()` — verifies the exact active grant, instance id,
  lifecycle id and owner pid;
- `acquire_private_write(grant)` / `release_private_write(grant, token)` — an
  owner-scoped exclusive write ownership held in the lifecycle object (not a
  backend marker).

The lifecycle serializes all SWE writes for the owner instance:

- Every mutating method on a grant-bound adapter (`mutate`, and any future
  `restore`/`alias_graph` implementation) must verify the grant and hold the
  lifecycle owner write ownership for its entire effect.
- `GraphBoundary.mutate` and `GraphBoundary.restore` acquire the same owner
  write ownership when the adapter supports `private_run_backend`.
- `GraphOperationRunner._state_restore` holds the same owner write ownership
  across legacy A2 restore or A1 staging-mutate + alias commit.
- Reentrant acquisition by the same owner task is allowed so an import (which
  holds the owner guard across its whole preflight/mutate/readback) can call
  `GraphBoundary.mutate` internally; any other task or adapter over the same
  managed backend fails closed with `GraphMutationConflictError` before
  writing.
- A capability descriptor cannot bypass this: enforcement is based on the
  adapter's grant-bound private backend, and descriptor flag is forced true
  when the client belongs to a managed backend.

`graph.import_state.v1`, `graph.import_state.v2` and
`graph.apply_records.v1` require `snapshot`, `mutate` and
`private_run_backend`. Before `started` or budget reservation (and before
artifact reads for import), the runner verifies the active private grant.
During dispatch the operation holds the lifecycle owner write guard over the
**entire** source-artifact/direct-record preflight, destination
snapshot/conflict check, mutation and readback/verification. A revoked grant or
conflicting owner write fails closed before further writes; no write path
(mutate, restore, alias or additional adapters sharing the managed backend) can
run concurrently. See [generic apply records](swe-graph-apply-records.md) for
the direct-record operation's bounded result and failure semantics.

Adapters on shared or persistent backends (for example a plain
`TraverseServer`/`TraverseGraphAdapter` or any adapter without a managed grant)
do not advertise `private_run_backend`; import and direct record application fail with
`OperationCapabilityError` before artifact reads/mutation. A caller-supplied
`GraphCapabilities` descriptor claiming `private_run_backend` without a grant
fails grant verification (including at boundary open/use) before started.
Import and direct record application are never enabled on shared or persistent
backends under this contract.

## Failure, cancellation and no atomic rollback

- Cancellation or ordinary failure while holding owner write ownership releases
  it in `finally`; a subsequent normal mutation/import succeeds (subject to
  grant/session checks).
- Grant revocation or backend close during an import makes subsequent grant
  verification/writes fail closed; the transport/process is stopped and old
  adapters/grant cannot reach a restarted instance.
- If an import mutation fails, returns an inconsistent applied count, or
  readback fails/mismatches after a possible write, `OperationImportMutationError`
  (`import_mutation_failed` / `import_readback_mismatch`) is raised: no result
  marker is written, the `RuntimeBudget` hold stays pending for host
  reconciliation, retry of the same started key fails `OperationReplayError`,
  and already-applied destination records remain visible. No atomic rollback is
  claimed. Snapshot/readback is correctness verification, not concurrency
  protection.
- Session change during dispatch keeps the existing
  `state_session_changed` pending/no-result rule.

## Minimal tests

- Two private source runs / a fresh private destination run: exact additive
  union, idempotence, conflicts, tamper, replay/budget, destination
  preservation (same import suite).
- Grant cannot be caller-minted; pickle/copy/deepcopy fail; fake/foreign grant
  fails; grant/owner-pid mismatch fails; revoked grant and old adapters fail.
- Two private runs with distinct instance ids/credentials; restart with fresh
  ports and with `reuse_ports=True`: old credential rejected (HTTP 401), old
  adapter/grant stale, old instance stopped, new adapter works.
- Concurrent write on the same private backend (through another adapter and
  through a raw adapter with explicit capability descriptor) fails closed with
  `GraphMutationConflictError` while import holds owner write ownership across
  preflight/mutate/readback; write ownership is released on cancel and failure.
- Legacy restore/alias paths on a private-bound adapter require owner write
  ownership; adapters lacking the managed grant cannot run import.
- Shared Traverse adapter or descriptor-claimed private capability without a
  managed grant fails closed before artifact reads or mutation.
