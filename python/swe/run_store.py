"""Durable run-store contract shared by the SWE adapter and its implementations.

`swe.runtime` writes one `RunRecord` per transition and replays
`InvocationRecord`s on resume. Applications implement this contract for their
durable storage, so the runtime stays independent of any persistence backend.

`WorkflowResources` is the other half of the same contract: the host-supplied
resources a run may use. It lives here so the durable-run types and the
injected resources are declared together.
"""

from __future__ import annotations

import asyncio
from collections import defaultdict
from collections.abc import Awaitable, Callable, Collection, Mapping, Sequence
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Protocol

from swe.budget import RuntimeBudget
from swe.cache import DecisionCache
from swe.state_session import StatefulNodePolicy

if TYPE_CHECKING:
    from swe.progress import RunProgress


@dataclass(frozen=True)
class RunRecord:
    """Durable run snapshot as of one transition boundary."""

    run_id: str
    definition_sha256: str
    status: str
    input: Mapping[str, Any]
    output: Any
    error: Mapping[str, Any] | None
    started_at_ms: int
    updated_at_ms: int
    finished_at_ms: int | None
    last_seq: int


@dataclass(frozen=True)
class InvocationRecord:
    """Persisted handler outcome; replayed instead of running the handler again.

    ``error`` is ``None`` on success. Legacy records may store a string.
    New failures store the normalized ``{kind, message, path}`` mapping with an
    optional opaque JSON ``payload``. Domain kinds are host data; SWE does not
    interpret them. ``RunStore`` must persist it as a JSON value, not ``str()``.

    ``state_session`` binds a completed stateful-node result to the verified
    execution-state session marker that produced it. Hosts implementing
    ``WorkflowResources.stateful_nodes`` must persist and restore this field;
    legacy/empty values fail closed on stateful resume.
    """

    invocation_id: str
    node_id: str
    ok: bool
    value: Any
    error: str | Mapping[str, Any] | None
    state_session: str = ""


class RunStore(Protocol):
    """Durable run sink implemented by the embedding application.

    Implementations must persist ``InvocationRecord.error`` as a JSON value
    (``null``, a string, or a mapping) and return it the same way from
    ``replay_results``. Never store ``str()`` of a mapping: replay would read
    it back as a legacy ``handler`` message and lose ``kind``, ``path`` and
    ``payload``.

    ``record_delta`` is the persistence path the runtime calls. A store that
    only implements ``record`` does not satisfy this contract: the protocol
    stub raises, and the runtime refuses a store that still inherits it.
    """

    async def record(
        self,
        run: RunRecord,
        *,
        events: Sequence[Mapping[str, Any]] = (),
        invocation: InvocationRecord | None = None,
    ) -> None: ...

    async def record_delta(
        self,
        *,
        run_id: str,
        definition_sha256: str,
        status: str,
        input: Mapping[str, Any],
        output_delta: Mapping[str, Any],
        error: Mapping[str, Any] | None,
        started_at_ms: int,
        updated_at_ms: int,
        finished_at_ms: int | None,
        last_seq: int,
        events: Sequence[Mapping[str, Any]] = (),
        invocation: InvocationRecord | None = None,
    ) -> None:
        raise NotImplementedError("run store must persist output deltas")

    async def load_run(self, run_id: str) -> RunRecord | None: ...

    async def replay_results(self, run_id: str) -> Mapping[str, InvocationRecord]: ...

    async def events(self, run_id: str) -> list[dict[str, Any]]: ...


class MemoryRunStore:
    """In-process RunStore for tests, offer recovery, and local hosts."""

    def __init__(self) -> None:
        self.runs: dict[str, RunRecord] = {}
        self.invocations: dict[str, dict[str, InvocationRecord]] = defaultdict(dict)
        self.event_log: dict[str, list[dict[str, Any]]] = defaultdict(list)
        self.journals: dict[str, list[dict[str, Any]]] = defaultdict(list)

    async def record(
        self,
        run: RunRecord,
        *,
        events: Sequence[Mapping[str, Any]] = (),
        invocation: InvocationRecord | None = None,
    ) -> None:
        self.runs[run.run_id] = run
        self.event_log[run.run_id].extend(dict(event) for event in events)
        if invocation is not None:
            self.invocations[run.run_id][invocation.invocation_id] = invocation

    async def record_delta(
        self,
        *,
        run_id: str,
        definition_sha256: str,
        status: str,
        input: Mapping[str, Any],
        output_delta: Mapping[str, Any],
        error: Mapping[str, Any] | None,
        started_at_ms: int,
        updated_at_ms: int,
        finished_at_ms: int | None,
        last_seq: int,
        events: Sequence[Mapping[str, Any]] = (),
        invocation: InvocationRecord | None = None,
    ) -> None:
        previous = self.runs.get(run_id)
        merged = (
            dict(previous.output)
            if previous is not None and isinstance(previous.output, dict)
            else {}
        )
        merged.update(dict(output_delta))
        await self.record(
            RunRecord(
                run_id=run_id,
                definition_sha256=definition_sha256,
                status=status,
                input=input,
                output=merged,
                error=error,
                started_at_ms=started_at_ms,
                updated_at_ms=updated_at_ms,
                finished_at_ms=finished_at_ms,
                last_seq=last_seq,
            ),
            events=events,
            invocation=invocation,
        )

    async def load_run(self, run_id: str) -> RunRecord | None:
        return self.runs.get(run_id)

    async def replay_results(self, run_id: str) -> Mapping[str, InvocationRecord]:
        return dict(self.invocations.get(run_id, {}))

    async def events(self, run_id: str) -> list[dict[str, Any]]:
        return list(self.event_log.get(run_id, []))

    async def save_journal(
        self, run_id: str, events: Sequence[Mapping[str, Any]],
    ) -> None:
        """Replace the journal v1 event list for one run."""

        self.journals[run_id] = [dict(event) for event in events]

    async def load_journal(self, run_id: str) -> list[dict[str, Any]]:
        """Return the journal v1 events saved for one run."""

        return [dict(event) for event in self.journals.get(run_id, [])]


@dataclass(frozen=True)
class WorkflowResources:
    """Optional run resources shared by the runner and provider dispatch.

    ``prompt_keys`` is the active prompt catalog. It is required once the
    definition contains a provider decision, exactly like the compile-time
    allowlist: execution never renders a prompt that is not declared.

    ``action_timeouts`` is host-owned and keyed by SWD node id. It does not
    change the SWD document, does not call ``Machine.tick``, and does not
    enable retry (retry stays unsupported in SWE v1). When the per-action
    deadline has passed, the invocation is terminal ``kind=timeout`` even if
    the handler later returns a value. Expiry is judged at handler completion
    time. Host ``cancel_event`` is terminal ``cancelled``, not timeout. After
    cancel, SWE waits a short grace period and then detaches a task that has
    not finished into a bounded abandoned-work registry; blocking I/O
    (``time.sleep``, blocking sockets, threads that ignore cancel) is not
    force-stopped. A host ``cancel_event`` during that grace still uses the
    bounded detach path so ``reap_owned`` cannot hang. Hosts abort sockets
    from ``InvocationHandle.cancel``.

    ``budget`` is an optional :class:`swe.budget.RuntimeBudget`. When present,
    every handler and provider call is priced by its policy, reserved atomically
    before dispatch, and settled once by dispatch; host reconciliation may
    release a pending hold. The ledger remains the existing Rust ``swe-budget``
    crate; this resource adds no second ledger. Cancellation and action timeout
    keep the reservation pending rather than releasing funds that may already
    have been billed.

    ``effect_deliveries`` is an optional map of SWD node id to a journal v1
    delivery class (``pure``, ``replayable``, ``external_idempotent``,
    ``external_non_idempotent``). It is empty by default. A declared external
    node awaits ``begin_external_effect()`` before I/O. Cancel before that mark
    releases only the unused reservation. Cancel after it keeps the charge
    pending and records ``ChargePendingReconciliation``. Undeclared nodes are
    unchanged.

    ``stateful_nodes`` opts into the generic stateful-node/rehydration contract
    (``swe.execution-session.v1``): completed stateful task results are bound to
    a verified execution-state session and, on resume under a changed session,
    rehydrated through the node's explicit pure/ephemeral ``rehydrate``
    callback instead of replaying a stale historical receipt. Provider
    decisions and external-delivery nodes cannot be stateful. ``state_session``
    resolves the current verified session id read-only before replay/dispatch
    and budget; missing markers fail closed.

    ``progress_sink`` is an optional host observer for the generic
    ``RunProgress`` contract (``swe.run-progress.v1``). The runtime computes
    the snapshot and calls it after every persisted/observed transition, plus
    once at the initial transition. A sync or async callback is accepted. It
    is observational: an exception from the callback is ignored so progress
    reporting can never change run status, routing or replay. It is not a
    storage interface and requires no RunStore extension.
    """

    providers: Mapping[str, Callable[..., Awaitable[Any]]] = field(
        default_factory=dict
    )
    prompts: Mapping[str, str] | None = None
    prompt_keys: Collection[str] | None = None
    cache: DecisionCache | None = None
    cancel_event: asyncio.Event | None = None
    action_timeouts: Mapping[str, int] = field(default_factory=dict)
    budget: RuntimeBudget | None = None
    effect_deliveries: Mapping[str, str] = field(default_factory=dict)
    state_session: Callable[[str], Any] | None = None
    stateful_nodes: Mapping[str, StatefulNodePolicy] = field(default_factory=dict)
    progress_sink: Callable[["RunProgress"], Awaitable[None] | None] | None = None
