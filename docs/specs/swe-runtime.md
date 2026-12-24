# SWE runtime

**Status:** Rust kernel and Python host adapter implemented for SWD 1.0.

## Ownership

The Rust crate `swe-native` owns deterministic machine semantics: scheduling,
branch paths, invocation ids, routing, barriers, expression evaluation, events,
information-need contracts, operation gates, and journal recovery decisions.
It emits effects but performs no I/O.

The Python package `swe-engine` owns authoring and host integration: JSON Schema
validation, graph checks, YAML loading, async task/provider dispatch, deadlines,
cancellation, injected prompts, cache/run-store protocols, and projection to the
native module. The host owns the concrete handlers and adapters.

The host's ownership covers its external clients, parsing and output
interpretation. A task may perform the I/O necessary to complete the action
declared by the host; its implementation does not become an engine dependency
just because SWE invokes it. Example: Research binds a source-retrieval handler
to an SWD task. SWE sees the handler key, typed input and completion, not the
source API or evidence rules. This ownership applies to the distributed Python
package as well as the native kernel; current source-bundling exceptions are
documented in the [USDI migration note](../../README_USDI_CORE.md).

## Execution

1. `compile_definition` validates registries and the SWD graph and returns an
   immutable canonical document plus its SHA-256 hash.
2. `start_run` creates a machine with a stable run id and input.
3. The host repeatedly asks the kernel for effects, dispatches task/provider
   invocations, and returns typed completions.
4. The kernel records events and routes until an `end` node or a typed failure.

Fork/map completion order cannot change the owning join's result. Invocation ids
include run, node, branch path, loop epoch, and serial components so replay can
match persisted results exactly.

## Persistence and recovery

`swe.run_store.RunStore` is the Python durable-run protocol; applications supply
its implementation. The Rust journal is append-only and records attempts,
reservations, confirmed results, settlement, release, abandonment, and pending
reconciliation. Recovery is selected by delivery class:

- pure work may be recomputed;
- an idempotent external effect may be retried with its delivery key;
- an unknown non-idempotent external effect fails closed;
- a confirmed result is replayed without re-execution.

The frozen journal header/events are in `contracts/`. `swe-budget` separately
replays its ledger and deduplicates settlement by charge id.

## Failures and limits

Unknown handlers/providers/choices, malformed completions, missing prompt data,
invalid bindings, deadlines, and host exceptions become typed failures. Limits
bound steps, graph depth, map concurrency, and wall-clock runtime.
Host-owned `WorkflowResources.action_timeouts` bound individual task and
provider invocations by SWD node id without changing the SWD document.
Action expiry cancels that asyncio task and is terminal for the invocation
(`kind=timeout`, `path=nodes.{node_id}`); it does not call `Machine.tick`
(tick remains workflow-wide). Host `cancel_event` is terminal `cancelled`,
not timeout. A handler that swallows `CancelledError` or returns after the
deadline does not complete or route; the late result is discarded and does
not write a second journal row. Expiry uses the handler's completion time,
so a delayed `RunStore.record` cannot convert a timely success into a
timeout.

Each handler and provider call is bound to `InvocationHandle` via
`current_invocation()`. The handle's `deadline_ms` is
`min(action deadline, workflow deadline)`. On action timeout, workflow tick,
or host `cancel_event`, SWE sets `handle.cancel` and `reason` (`timeout` vs
`cancel`) and only then `task.cancel()`, so the Event is visible before
`CancelledError`. Handler signatures stay `async def handler(payload)`.

After cancel, SWE persists terminal status without waiting for physical I/O,
waits a short grace period, and detaches unfinished work into a bounded
abandoned-work registry (cap defaults to runner `concurrency`). The registry
is keyed by task identity, so two attempts of the same invocation id both
occupy a slot. Exact-cache provider computes that outlive their waiters are
immediately adopted into the same cap through an explicit cache-owner
capability; owner-filtered harvesting remains a deduplicated fallback. Cache
compute cancellation is requested before notification, and notification
failure cannot replace the waiter's cancellation or escape cleanup. A shared
cache never charges one runner's orphan to another runner's registry.
The registry is observable (`abandoned_count`, invocation ids, age).
Exceeding the cap fails closed on new dispatch
(`kind=limit`); the success path never waits for abandoned I/O.
`WorkflowRunner.run` / `resume` `finally` may cancel abandoned tasks but
must not hang: a tiny timeout, then detach. A host `cancel_event` during
that grace still uses the bounded detach path.

SWE cannot guarantee that a provider received cancel, that a provider
stopped billing, or that an OS thread or socket actually closed if the host
ignores `InvocationHandle.cancel`. `task.cancel()` is cooperative asyncio
only; blocking I/O (`time.sleep`, blocking sockets, threads that ignore
cancel) is not aborted by SWE. Retry stays unsupported.

Budget settlement is opt-in on the Python runtime path. When
`WorkflowResources.budget` is provided, dispatch reserves atomically before the
handler/provider call, settles or releases exactly once, and keeps the
reservation pending when cancel or timeout makes the external charge unknown.
The ledger is the existing `swe-budget` crate, exposed to Python as
`swe_budget.Ledger`; SWE does not invent a second ledger. Without a budget
resource the previous behaviour is unchanged. Timeout and cancel must not call
`complete` / `fail` twice on the machine, so a host that settles from those
completions cannot double-settle. A timed-out or cancelled invocation that
never completed is not replayed as success; resume of a persisted
timeout/cancel stays failed/cancelled and does not re-dispatch. The full
contract is in [`swe-budget-runtime.md`](swe-budget-runtime.md).

## External effect journal

Journal schema v1 stays the native append-only log (`AttemptStarted`,
`ResultConfirmed`, `ChargeReserved`, `ChargeSettled`,
`ChargePendingReconciliation`, `plan_recovery`). The Python runner writes it
only when the host sets `WorkflowResources.effect_deliveries` (SWD node id to
`pure`, `replayable`, `external_idempotent`, or `external_non_idempotent`).
Undeclared nodes keep the cancel and budget behaviour above.

For an external delivery the handler awaits `begin_external_effect()` before
external I/O. That appends `AttemptStarted` and, when a runtime-budget
reservation exists, `ChargeReserved` for the reserved ceiling. Cancel before
that call appends no attempt and releases only the unused reservation. Cancel
after that call, including cancellation of the runner task, leaves the attempt
open, appends `ChargePendingReconciliation` when a charge was reserved, and
`mark_pending` on the same runtime-budget reservation. It does not settle that
charge and it does not release it as zero. A confirmed return appends
`ResultConfirmed` and `ChargeSettled` for the policy's actual amount, which
may be lower than the ceiling. The ledger's release of an unspent remainder
after a confirmed settlement is that unused ceiling, not an unknown effect.

A runner task cancelled after the effect has started persists run status
`cancelled`. Resume of a non-running run does not re-dispatch. Resume loads
the stored v1 events into the runner journal before dispatch, including when
the resumed runner does not declare the delivery. A plan of `fail_stop`,
`replay_requires_result`, or `idempotent_retry` fails closed and does not
call the handler. A confirmed attempt whose invocation record is missing is
applied through the existing replay path and is not started again; the stored
event list is what a later save writes back. A confirmed gap that is not a
plain ok result fails closed. Pure open attempts stay on the existing
recompute path. Retry stays unsupported. An exact provider-cache hit performs
no new external I/O, so it does not require `begin_external_effect`. A cache
miss runs the provider on the cache task, which shares that invocation's
effect cell, so the mark is still recorded before the provider I/O.
`RunStore.save_journal` / `load_journal` persist the v1 event list when the
store implements them. `MemoryRunStore` does. A running resume that declared
an external delivery and whose store cannot load the journal fails closed.

The host API is generic. It is not an OverGraph client and it does not add a
ledger or a USD pre-reservation.

## Generic progress

The runtime also computes a storage-neutral ``RunProgress`` snapshot
(``swe.run-progress.v1``) from the compiled definition, ``RunRecord`` and
public events. Live snapshots are available through
``WorkflowRunner.progress(run_id)`` and the optional
``WorkflowResources.progress_sink`` observer; stored or restarted runs use
``swe.progress.project_run_progress`` through the existing ``RunStore``. The
projection is observational, never guesses unknown fields or timing, and
adds no storage, scheduler or domain logic. See
[run progress](swe-run-progress.md).

## Non-goals

The runtime is not a broker, database, distributed scheduler, provider SDK, or
prompt catalog. It makes no exactly-once claim for unknown external side effects;
that guarantee requires an idempotent external system or fail-stop recovery.
Cancel and timeout are at-most-once for the machine and the journal, not for
unknown provider or OS effects.


## Stateful nodes and rehydration

`WorkflowResources.stateful_nodes` declares task nodes whose completed results
depend on a verifiable execution session (`WorkflowResources.state_session`).
Non-stateful nodes and providers keep the existing historical replay contract.
On resume, a completed stateful node whose recorded `InvocationRecord.state_session`
differs from the current verified session (or a missing legacy binding) fails
closed or is rehydrated through the node's explicit pure/ephemeral callback;
SWE owns dispatch, handles, cancellation and deadline, does not re-run the
original handler, does not settle a duplicate workflow-node charge, and
requires the stable semantic result to match. See
[execution sessions](swe-execution-session.md).
