"""Thin asyncio adapter around the Rust SWE machine.

Python compiles SWD, owns the event loop, and runs registered async handlers and
decision providers. Rust owns routing, join barriers, and typed events. The
adapter never calls into Rust while awaiting a handler or a provider.

Deadline: the driver waits with the remaining monotonic timeout and calls
`Machine.tick(now_ms)` when it expires. Tick fails the run and emits
`CancelInvocation` for open handlers. Each handler and provider call is bound
to an `InvocationHandle` (`current_invocation()`). On action timeout,
workflow tick, or host `cancel_event`, SWE sets `handle.cancel` and
`reason` (`timeout` vs `cancel`) and only then `task.cancel()`, so the Event
is visible before `CancelledError`.

Per-action deadlines come from host-owned `WorkflowResources.action_timeouts`
(SWD node id → seconds). The driver waits `min(workflow remaining, soonest
action remaining)` and cancels that invocation's asyncio task on expiry.
Tick stays workflow-wide: action expiry does not call `Machine.tick`. Once
the per-action deadline has passed, the invocation is terminal `kind=timeout`
even if the handler swallows `CancelledError` or later returns a value; the
late result is discarded and does not `complete()` or route. Expiry is judged
at handler completion time, not at delayed settlement. Host `cancel_event`
is terminal `cancelled`, not timeout. After cancel, SWE waits
`CANCEL_GRACE_SECONDS` and then detaches a task that has not finished into
a bounded abandoned-work registry so `reap_owned` cannot hang, including
when `cancel_event` fires during grace. A failed fork waits that grace
before registering sibling handlers as abandoned. The registry is keyed by
task identity; resume of the same invocation id cannot drop an earlier
attempt. Orphaned exact-cache provider computes count toward the same cap.
Blocking I/O (`time.sleep`, blocking sockets, threads that ignore cancel)
is not force-stopped and may continue after SWE has settled the timeout;
the host must abort sockets from `InvocationHandle.cancel`. Retry stays
unsupported. When `WorkflowResources.budget` is set, dispatch reserves
before the handler/provider call and settles once; host reconciliation may
release a pending hold. Cancel and timeout keep the reservation pending so
funds that may already be billed are not reused early.

External effects are opt-in. ``WorkflowResources.effect_deliveries`` maps a
node id to a journal v1 delivery class. The handler awaits
``begin_external_effect()`` before external I/O. Cancel before that mark
releases only the unused reservation. Cancel after it appends
``ChargePendingReconciliation``, keeps the runtime-budget reservation
pending, and persists terminal ``cancelled`` when the runner task itself is
cancelled. Resume loads the stored journal, fails closed on an open external
attempt, and replays a confirmed result whose invocation record is missing
instead of starting that effect again. Undeclared nodes keep the behaviour
above.

Persistence: `WorkflowRunner(..., run_store=store)` writes every transition to
a durable store as one transaction. `WorkflowRunner.resume` / `resume_run`
replays the deterministic machine under the same run id, start time and input,
completing invocations whose result is already persisted instead of calling
their handler again. `run_workflow` keeps the phase-2 signature and is an
unpersisted runner.
"""

from __future__ import annotations

import asyncio
import inspect
import json
import re
import uuid
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

from swe.budget import BudgetReservation, RuntimeBudget
from swe.cache import CacheComputeOwner, OwnedOrphanDecisionCache
from swe.definition import CompiledDefinition
from swe.effect_journal import (
    DELIVERIES,
    EXTERNAL_DELIVERIES,
    EffectJournal,
    blocks_resume,
    confirmed_replay_gap,
    should_release_unused,
)
from swe.invocation_error import live_invocation_error, normalize_invocation_error
from swe.invocation_handle import (
    AbandonedWorkRegistry,
    CancelReason,
    InvocationHandle,
    consume_task_result,
    invocation_deadline_ms,
    make_invocation_handle,
    request_cancel,
)
from swe.progress import RunProgress, project_run_progress
from swe.run_store import (
    InvocationRecord,
    RunRecord,
    RunStore,
    WorkflowResources,
)
from swe.runtime_clock import FrozenClock, WorkflowClock
from swe.runtime_dispatch import (
    CANCEL_GRACE_SECONDS,
    CapacityLimiter,
    Handler,
    HandlerOutcome,
    ProviderDispatch,
    cancel_all,
    cancel_invocations,
    reap_owned,
    run_rehydrator,
    spawn_invocations,
)
from swe.runtime_errors import SweHandlerError, SwePreflightError, SweRuntimeError
from swe.runtime_preflight import (
    assert_handlers_registered,
    assert_phase2_supported,
    assert_providers_registered,
)
from swe.runtime_thaw import thaw_json
from swe.runtime_validate import require_json_value
from swe.schema import NODE_ID_PATTERN
from swe.state_session import StateSession, StateSessionError, StatefulNodePolicy

_NODE_ID_RE = re.compile(NODE_ID_PATTERN)
_MIN_ACTION_TIMEOUT_SECONDS = 1
_MAX_ACTION_TIMEOUT_SECONDS = 86_400
_ACTION_CANCEL_GRACE_SECONDS = CANCEL_GRACE_SECONDS


@dataclass
class _Driver:
    machine: Any
    handlers: Mapping[str, Handler]
    provider_dispatch: ProviderDispatch
    nodes: Mapping[str, Any]
    clock: WorkflowClock | FrozenClock
    cancel_event: asyncio.Event | None
    pending: dict[str, asyncio.Task[HandlerOutcome]]
    semaphore: CapacityLimiter
    run_id: str
    definition_sha256: str
    input_data: Mapping[str, Any]
    started_at_ms: int
    run_store: RunStore | None
    replay: dict[str, InvocationRecord]
    persisted_events: int
    persisted_seq: int
    persisted_output_generation: int
    last_seq: int
    progress_events: list[dict[str, Any]]
    action_timeouts: Mapping[str, int]
    abandoned: AbandonedWorkRegistry
    compiled: CompiledDefinition
    budget: RuntimeBudget | None = None
    journal: EffectJournal | None = None
    effect_deliveries: Mapping[str, str] = field(default_factory=dict)
    state_session_id: str = ""
    stateful_nodes: Mapping[str, StatefulNodePolicy] = field(default_factory=dict)
    state_session_provider: Any | None = None
    rehydrating: dict[str, InvocationRecord] = field(default_factory=dict)
    budget_slots: dict[str, list[BudgetReservation | None]] = field(
        default_factory=dict
    )
    invocation_nodes: dict[str, str] = field(default_factory=dict)
    handles: dict[str, InvocationHandle] = field(default_factory=dict)
    cancel_task: asyncio.Task[bool] | None = None
    invocation_deadlines: dict[str, int] = field(default_factory=dict)
    action_expired: set[str] = field(default_factory=set)
    interrupt_reason: CancelReason | None = None
    progress_sink: Callable[[RunProgress], Any] | None = None
    last_record: RunRecord | None = None


try:
    import swe_native
except ImportError as exc:  # pragma: no cover - exercised by importorskip tests
    swe_native = None
    _IMPORT_ERROR = exc
else:
    _IMPORT_ERROR = None


@dataclass(frozen=True)
class RunResult:
    run_id: str
    status: str
    output: Any
    events: list[dict[str, Any]]
    error: dict[str, Any] | None


@dataclass(frozen=True)
class _RunStart:
    machine: Any
    document: Mapping[str, Any]
    clock: WorkflowClock | FrozenClock
    run_id: str
    input_data: Mapping[str, Any]
    started_at_ms: int
    replay: dict[str, InvocationRecord]
    persisted_events: int
    last_seq: int
    journal_events: tuple[Mapping[str, Any], ...] = ()
    state_session_id: str = ""
    stateful_nodes: Mapping[str, StatefulNodePolicy] = field(default_factory=dict)


def require_native() -> Any:
    if swe_native is None:
        raise SweRuntimeError(
            "swe_native is not built; install the swe-native wheel (maturin build --manifest-path crates/swe-native/Cargo.toml) or run `make swe-native` in the host repository",
            kind="preflight",
        ) from _IMPORT_ERROR
    return swe_native


class WorkflowRunner:
    """Run configuration: handlers, resources and an optional durable store."""

    def __init__(
        self,
        compiled: CompiledDefinition,
        handlers: Mapping[str, Handler],
        *,
        resources: WorkflowResources | None = None,
        run_store: RunStore | None = None,
        clock: WorkflowClock | FrozenClock | None = None,
        concurrency: int = 32,
    ) -> None:
        self.compiled = compiled
        self.handlers = handlers
        self.resources = resources or WorkflowResources()
        if self.resources.progress_sink is not None and not callable(
            self.resources.progress_sink
        ):
            raise SwePreflightError(
                "progress_sink must be callable",
                path="progress_sink",
            )
        self._active_drivers: dict[str, list[_Driver]] = {}
        self.action_timeouts = _validate_action_timeouts(self.resources.action_timeouts)
        self.effect_deliveries = _validate_effect_deliveries(
            self.resources.effect_deliveries
        )
        _validate_budget(self.resources.budget)
        self.run_store = run_store
        self.clock = clock
        self.concurrency = concurrency
        # One runner-wide semaphore makes active and detached work share the
        # same capacity reservation. An abandoned handler keeps its permit
        # until it actually finishes, so later or concurrent runs cannot
        # create more untracked work than the documented concurrency cap.
        self._semaphore = CapacityLimiter(concurrency)
        self.abandoned = AbandonedWorkRegistry(cap=concurrency)
        abandoned = self.abandoned

        def adopt_cache_orphan(task: asyncio.Task[Mapping[str, Any]]) -> None:
            abandoned.register("swe-cache", "cache", task)

        self._cache_owner = CacheComputeOwner(adopt_cache_orphan)

    @property
    def abandoned_count(self) -> int:
        return self.abandoned.abandoned_count

    def progress(self, run_id: str) -> RunProgress | None:
        """Return the live generic progress snapshot for one active run.

        Returns ``None`` when the run is not active in this runner. Persisted
        or restarted runs use :func:`swe.progress.project_run_progress` with
        the stored ``RunRecord`` and events instead.
        """
        drivers = self._active_drivers.get(run_id)
        if not drivers:
            return None
        driver = drivers[-1]
        now_ms = driver.clock.now_ms()
        events = list(driver.machine.events())
        record = driver.last_record
        if record is None:
            status = str(driver.machine.status())
            record = RunRecord(
                run_id=driver.run_id,
                definition_sha256=driver.definition_sha256,
                status=status,
                input=driver.input_data,
                output=driver.machine.output(),
                error=driver.machine.error(),
                started_at_ms=driver.started_at_ms,
                updated_at_ms=now_ms,
                finished_at_ms=now_ms if status != "running" else None,
                last_seq=int(events[-1]["seq"]) if events else 0,
            )
        return project_run_progress(
            driver.compiled,
            record,
            events,
            now_ms=now_ms,
        )

    def _register_driver(self, driver: _Driver) -> None:
        self._active_drivers.setdefault(driver.run_id, []).append(driver)

    def _unregister_driver(self, driver: _Driver) -> None:
        drivers = self._active_drivers.get(driver.run_id)
        if drivers is None:
            return
        for index, active in enumerate(drivers):
            if active is driver:
                del drivers[index]
                break
        if not drivers:
            self._active_drivers.pop(driver.run_id, None)

    async def run(
        self,
        input_data: Mapping[str, Any] | None = None,
        *,
        run_id: str | None = None,
    ) -> RunResult:
        """Start a new run; with a store every transition is persisted."""
        native = require_native()
        document = thaw_json(self.compiled.document)
        assert_phase2_supported(document)
        assert_handlers_registered(document, self.handlers)
        assert_providers_registered(
            document,
            self.resources.providers,
            self.resources.prompts,
            self.resources.cache,
            prompt_keys=self.resources.prompt_keys,
        )
        machine = native.Machine()
        run_id = run_id or f"run-{uuid.uuid4().hex[:12]}"
        clock = self.clock or WorkflowClock()
        payload = thaw_json(input_data or {})
        started_at_ms = clock.now_ms()
        stateful_nodes = _validate_stateful_nodes(self.resources, document)
        state_session_id = await _resolve_workflow_state_session(
            self.resources, run_id, stateful_nodes
        )
        outcome = machine.start(document, self.compiled.sha256, run_id, payload, started_at_ms)
        driver = _build_driver(self, _RunStart(
            machine=machine,
            document=document,
            clock=clock,
            run_id=run_id,
            input_data=payload,
            started_at_ms=started_at_ms,
            replay={},
            persisted_events=0,
            last_seq=0,
            state_session_id=state_session_id,
            stateful_nodes=stateful_nodes,
        ))
        self._register_driver(driver)
        try:
            await _persist(driver)
            return await self._execute(driver, outcome)
        except asyncio.CancelledError:
            await _seal_task_cancel(driver)
            raise
        finally:
            self._unregister_driver(driver)
            await reap_owned(
                driver.pending,
                driver.cancel_task,
                driver.abandoned,
                driver.invocation_nodes,
                driver.handles,
                driver.interrupt_reason or "cancel",
            )
            _harvest_cache_orphans(driver)
            _mark_abandoned_budget(driver)
            driver.cancel_task = None

    async def resume(self, run_id: str) -> RunResult:
        """Continue a persisted run after a crash; terminal runs return as-is."""
        store = self.run_store
        if store is None:
            raise SweRuntimeError("resume requires a run store", kind="resume")
        stored = await store.load_run(run_id)
        if stored is None:
            raise SweRuntimeError(f"no persisted run {run_id!r}", kind="resume")
        if stored.definition_sha256 != self.compiled.sha256:
            raise SweRuntimeError(
                f"persisted run {run_id!r} was started from another definition",
                kind="resume",
            )
        if self.resources.budget is not None:
            self.resources.budget.restore(run_id=run_id)
        if stored.status != "running":
            return RunResult(
                run_id=run_id,
                status=stored.status,
                output=stored.output,
                events=await store.events(run_id),
                error=None if stored.error is None else dict(stored.error),
            )
        stateful_nodes = _validate_stateful_nodes(self.resources, self.compiled.document)
        state_session_id = await _resolve_workflow_state_session(
            self.resources, run_id, stateful_nodes
        )
        journal_resume = await _journal_resume(self, store, run_id)
        if journal_resume.block:
            return await _fail_closed_resume(self, store, stored)
        native = require_native()
        document = thaw_json(self.compiled.document)
        assert_phase2_supported(document)
        assert_handlers_registered(document, self.handlers)
        assert_providers_registered(
            document,
            self.resources.providers,
            self.resources.prompts,
            self.resources.cache,
            prompt_keys=self.resources.prompt_keys,
        )
        machine = native.Machine()
        clock = self.clock or WorkflowClock()
        events = await store.events(run_id)
        outcome = machine.start(
            document,
            self.compiled.sha256,
            run_id,
            dict(stored.input),
            stored.started_at_ms,
        )
        replay = {
            **dict(await store.replay_results(run_id)),
            **journal_resume.replays,
        }
        if stateful_nodes:
            for record in replay.values():
                if record.node_id in stateful_nodes and not record.state_session:
                    return await _fail_closed_stateful_resume(
                        self, store, stored, record.node_id
                    )
        driver = _build_driver(self, _RunStart(
            machine=machine,
            document=document,
            clock=clock,
            run_id=run_id,
            input_data=dict(stored.input),
            started_at_ms=stored.started_at_ms,
            replay=replay,
            persisted_events=len(events),
            last_seq=stored.last_seq,
            journal_events=tuple(journal_resume.events),
            state_session_id=state_session_id,
            stateful_nodes=stateful_nodes,
        ))
        driver.last_record = stored
        if driver.progress_sink is not None:
            driver.progress_events = [dict(event) for event in events]
        self._register_driver(driver)
        try:
            return await self._execute(driver, outcome)
        except asyncio.CancelledError:
            await _seal_task_cancel(driver)
            raise
        finally:
            self._unregister_driver(driver)
            await reap_owned(
                driver.pending,
                driver.cancel_task,
                driver.abandoned,
                driver.invocation_nodes,
                driver.handles,
                driver.interrupt_reason or "cancel",
            )
            _harvest_cache_orphans(driver)
            _mark_abandoned_budget(driver)
            driver.cancel_task = None

    async def _execute(self, driver: _Driver, outcome: Mapping[str, Any]) -> RunResult:
        await _drive(driver, outcome)
        return _run_result(driver)


def _build_driver(runner: WorkflowRunner, start: _RunStart) -> _Driver:
    return _Driver(
        machine=start.machine,
        handlers=runner.handlers,
        provider_dispatch=ProviderDispatch(
            providers=runner.resources.providers,
            prompts=runner.resources.prompts,
            cache=runner.resources.cache,
            cache_owner=runner._cache_owner,
        ),
        nodes=start.document["nodes"],
        clock=start.clock,
        cancel_event=runner.resources.cancel_event,
        pending={},
        semaphore=runner._semaphore,
        run_id=start.run_id,
        definition_sha256=runner.compiled.sha256,
        input_data=start.input_data,
        started_at_ms=start.started_at_ms,
        run_store=runner.run_store,
        replay=start.replay,
        persisted_events=start.persisted_events,
        persisted_seq=start.last_seq,
        persisted_output_generation=0,
        last_seq=start.last_seq,
        progress_events=[],
        action_timeouts=runner.action_timeouts,
        abandoned=runner.abandoned,
        budget=runner.resources.budget,
        journal=_resume_journal(runner, start.journal_events),
        effect_deliveries=dict(runner.effect_deliveries),
        state_session_id=start.state_session_id,
        stateful_nodes=start.stateful_nodes,
        state_session_provider=runner.resources.state_session,
        compiled=runner.compiled,
        progress_sink=runner.resources.progress_sink,
    )


async def run_workflow(
    compiled: CompiledDefinition,
    handlers: Mapping[str, Handler],
    input_data: Mapping[str, Any] | None = None,
    *,
    resources: WorkflowResources | None = None,
    run_id: str | None = None,
    clock: WorkflowClock | FrozenClock | None = None,
    concurrency: int = 32,
) -> RunResult:
    """Unpersisted run. Use `WorkflowRunner(run_store=...)` for durable runs."""
    runner = WorkflowRunner(
        compiled,
        handlers,
        resources=resources,
        clock=clock,
        concurrency=concurrency,
    )
    return await runner.run(input_data, run_id=run_id)


async def resume_run(
    compiled: CompiledDefinition,
    handlers: Mapping[str, Handler],
    *,
    resources: WorkflowResources | None = None,
    run_store: RunStore,
    run_id: str,
    clock: WorkflowClock | FrozenClock | None = None,
    concurrency: int = 32,
) -> RunResult:
    """Continue a persisted run after a crash; terminal runs return as-is."""
    runner = WorkflowRunner(
        compiled,
        handlers,
        resources=resources,
        run_store=run_store,
        clock=clock,
        concurrency=concurrency,
    )
    return await runner.resume(run_id)


async def _drive(driver: _Driver, outcome: Mapping[str, Any]) -> None:
    if _cancelled(driver):
        await _cancel_run(driver)
        return
    await _apply_effects(driver, outcome["effects"])
    while driver.machine.status() == "running":
        if _cancelled(driver):
            await _cancel_run(driver)
            break
        if not driver.pending:
            if _remaining_seconds(driver) <= 0:
                await _timeout_run(driver)
            break
        await _apply_one(driver)
    if driver.run_store is not None:
        await _persist(driver)


async def _cancel_run(driver: _Driver) -> None:
    driver.interrupt_reason = "cancel"
    outcome = driver.machine.cancel(driver.clock.now_ms())
    _note_open_effects(driver, "cancelled")
    await _persist(driver)
    await _apply_effects(driver, outcome["effects"])
    await _detach_pending(driver)


async def _persist(driver: _Driver, invocation: InvocationRecord | None = None) -> None:
    if driver.run_store is None and driver.progress_sink is None:
        return
    machine = driver.machine
    new_events = list(machine.events_after(driver.persisted_seq))
    if new_events:
        driver.persisted_seq = int(new_events[-1]["seq"])
        driver.last_seq = driver.persisted_seq
        driver.persisted_events += len(new_events)
    generation, output_delta = machine.output_delta(driver.persisted_output_generation)
    if not isinstance(output_delta, dict):
        raise SweRuntimeError("output delta must be an object", kind="persist")
    status = machine.status()
    now = driver.clock.now_ms()
    previous = driver.last_record.output if driver.last_record is not None else {}
    merged = dict(previous) if isinstance(previous, dict) else {}
    merged.update(output_delta)
    record = RunRecord(
        run_id=driver.run_id,
        definition_sha256=driver.definition_sha256,
        status=status,
        input=driver.input_data,
        output=merged,
        error=machine.error(),
        started_at_ms=driver.started_at_ms,
        updated_at_ms=now,
        finished_at_ms=now if status != "running" else None,
        last_seq=driver.last_seq,
    )
    if driver.run_store is not None:
        await _persist_journal(driver)
        record_delta = getattr(type(driver.run_store), "record_delta", None)
        if record_delta is None or record_delta is RunStore.record_delta:
            raise SweRuntimeError(
                "run store must persist output deltas",
                kind="persist",
            )
        await driver.run_store.record_delta(
            run_id=driver.run_id,
            definition_sha256=driver.definition_sha256,
            status=status,
            input=driver.input_data,
            output_delta=output_delta,
            error=machine.error(),
            started_at_ms=driver.started_at_ms,
            updated_at_ms=now,
            finished_at_ms=record.finished_at_ms,
            last_seq=driver.last_seq,
            events=new_events,
            invocation=invocation,
        )
    driver.persisted_output_generation = int(generation)
    driver.last_record = record
    if driver.progress_sink is not None:
        driver.progress_events.extend(dict(event) for event in new_events)
        await _notify_progress(driver, record, driver.progress_events, now)


async def _notify_progress(
    driver: _Driver,
    record: RunRecord,
    events: Sequence[Mapping[str, Any]],
    now_ms: int,
) -> None:
    await _notify_progress_sink(
        driver.progress_sink,
        driver.compiled,
        record,
        events,
        now_ms,
    )


async def _notify_progress_sink(
    sink: Callable[[RunProgress], Any] | None,
    compiled: CompiledDefinition,
    record: RunRecord,
    events: Sequence[Mapping[str, Any]],
    now_ms: int,
) -> None:
    if sink is None:
        return
    try:
        snapshot = project_run_progress(
            compiled,
            record,
            events,
            now_ms=now_ms,
        )
        result = sink(snapshot)
        if inspect.isawaitable(result):
            await result
    except Exception:  # noqa: BLE001 - progress is observational only
        return


def _begin_rehydration(
    driver: _Driver,
    effect: Mapping[str, Any],
    record: InvocationRecord,
) -> None:
    invocation_id = str(effect["invocation_id"])
    node_id = str(effect["node_id"])
    policy = driver.stateful_nodes[node_id]
    handle = _bind_handle(driver, effect)
    driver.rehydrating[invocation_id] = record
    task = asyncio.create_task(
        run_rehydrator(
            effect,
            policy,
            driver.nodes,
            driver.semaphore,
            driver.clock.now_ms,
            handle,
        ),
        name=f"swe:{invocation_id}",
    )
    driver.pending[invocation_id] = task
    _arm_action_deadline(driver, effect)


def _stable_result_key(policy: StatefulNodePolicy, value: Any, node_id: str) -> str:
    projected = value if policy.stable_result is None else policy.stable_result(value)
    projected = require_json_value(projected, node_id=node_id)
    return json.dumps(
        projected,
        sort_keys=True,
        ensure_ascii=False,
        separators=(",", ":"),
    )


def _validate_stateful_nodes(
    resources: WorkflowResources,
    document: Mapping[str, Any],
) -> dict[str, StatefulNodePolicy]:
    policies = resources.stateful_nodes
    if not policies:
        return {}
    if not callable(resources.state_session):
        raise SwePreflightError(
            "stateful_nodes require a state_session provider",
            path="state_session",
        )
    nodes = document.get("nodes") if isinstance(document, Mapping) else None
    node_map = nodes if isinstance(nodes, Mapping) else {}
    validated: dict[str, StatefulNodePolicy] = {}
    for node_id, policy in policies.items():
        if not isinstance(node_id, str) or _NODE_ID_RE.fullmatch(node_id) is None:
            raise SwePreflightError(
                f"invalid stateful node id {node_id!r}",
                path=(
                    f"stateful_nodes.{node_id}"
                    if isinstance(node_id, str)
                    else "stateful_nodes"
                ),
            )
        node = node_map.get(node_id)
        if not isinstance(node, Mapping):
            raise SwePreflightError(
                f"stateful node {node_id!r} is not in the workflow",
                path=f"stateful_nodes.{node_id}",
            )
        if node.get("type") != "task":
            raise SwePreflightError(
                "stateful nodes must be task handlers",
                path=f"stateful_nodes.{node_id}",
            )
        if not isinstance(policy, StatefulNodePolicy):
            raise SwePreflightError(
                "stateful node policy must be a StatefulNodePolicy",
                path=f"stateful_nodes.{node_id}",
            )
        delivery = resources.effect_deliveries.get(node_id)
        if delivery in EXTERNAL_DELIVERIES:
            raise SwePreflightError(
                "stateful node cannot declare an external effect delivery",
                path=f"effect_deliveries.{node_id}",
            )
        validated[node_id] = policy
    return validated


async def _call_state_session_provider(provider: Any, run_id: str) -> str:
    if not callable(provider):
        raise StateSessionError(
            "state_session provider is unavailable",
            reason="state_session_unavailable",
            path="state_session",
        )
    value = provider(run_id)
    if inspect.isawaitable(value):
        value = await value
    session_id = value.session_id if isinstance(value, StateSession) else value
    if not isinstance(session_id, str) or not session_id.strip():
        raise StateSessionError(
            "state_session provider returned an invalid session id",
            reason="invalid_state_session",
            path="state_session",
        )
    return session_id


async def _resolve_workflow_state_session(
    resources: WorkflowResources,
    run_id: str,
    stateful_nodes: Mapping[str, StatefulNodePolicy],
) -> str:
    if not stateful_nodes:
        return ""
    return await _call_state_session_provider(resources.state_session, run_id)


async def _fail_closed_stateful_resume(
    runner: WorkflowRunner,
    store: RunStore,
    stored: RunRecord,
    node_id: str,
) -> RunResult:
    clock = runner.clock or WorkflowClock()
    now = clock.now_ms()
    error = {
        "kind": "state_session",
        "message": (
            f"legacy stateful invocation for node {node_id!r} has no "
            "state_session binding; refusing resume"
        ),
        "path": f"nodes.{node_id}",
    }
    failed = RunRecord(
        run_id=stored.run_id,
        definition_sha256=stored.definition_sha256,
        status="failed",
        input=stored.input,
        output=stored.output,
        error=error,
        started_at_ms=stored.started_at_ms,
        updated_at_ms=now,
        finished_at_ms=now,
        last_seq=stored.last_seq,
    )
    await store.record(failed)
    events = await store.events(stored.run_id)
    await _notify_progress_sink(
        runner.resources.progress_sink,
        runner.compiled,
        failed,
        events,
        now,
    )
    return RunResult(
        run_id=stored.run_id,
        status="failed",
        output=stored.output,
        events=events,
        error=error,
    )


async def _apply_effects(driver: _Driver, effects: Sequence[Mapping[str, Any]]) -> None:
    queue = list(effects)
    while queue:
        produced: list[Mapping[str, Any]] = []
        for effect in queue:
            produced.extend(await _apply_effect(driver, effect))
        queue = produced


async def _apply_effect(
    driver: _Driver, effect: Mapping[str, Any],
) -> list[Mapping[str, Any]]:
    if effect["type"] == "cancel_invocation":
        reason = driver.interrupt_reason or "cancel"
        cancel_invocations([effect], driver.pending, driver.handles, reason)
        return []
    if driver.machine.status() != "running":
        return []
    invocation_id = str(effect["invocation_id"])
    if (
        effect["type"] in {"invoke_handler", "invoke_provider"}
        and _cancelled(driver)
    ):
        return []
    replayed = driver.replay.pop(invocation_id, None)
    if replayed is None:
        if effect["type"] in {"invoke_handler", "invoke_provider"}:
            _harvest_cache_orphans(driver)
            if driver.abandoned.at_capacity():
                return await _fail_abandoned_cap(driver, effect)
            _bind_handle(driver, effect)
        spawn_invocations(
            [effect],
            handlers=driver.handlers,
            nodes=driver.nodes,
            pending=driver.pending,
            semaphore=driver.semaphore,
            provider_dispatch=driver.provider_dispatch,
            now_ms=driver.clock.now_ms,
            handles=driver.handles,
            budget=driver.budget,
            budget_slots=driver.budget_slots,
            run_id=driver.run_id,
        )
        _arm_action_deadline(driver, effect)
        return []
    node_id = str(effect.get("node_id") or replayed.node_id)
    if node_id in driver.stateful_nodes:
        if effect["type"] != "invoke_handler":
            raise StateSessionError(
                "stateful nodes must be task handlers, not providers",
                reason="stateful_node_invalid",
                path=f"nodes.{node_id}",
            )
        if replayed.ok and replayed.state_session != driver.state_session_id:
            _begin_rehydration(driver, effect, replayed)
            return []
    outcome = _apply_replay(driver, replayed)
    await _persist(driver)
    return list(outcome["effects"])


def _apply_replay(driver: _Driver, record: InvocationRecord) -> dict[str, Any]:
    now = driver.clock.now_ms()
    if record.ok:
        return driver.machine.complete(record.invocation_id, record.value, now)
    error = normalize_invocation_error(record.error)
    return driver.machine.fail(record.invocation_id, error, now)


def _cancelled(driver: _Driver) -> bool:
    return driver.cancel_event is not None and driver.cancel_event.is_set()


def _remaining_seconds(driver: _Driver) -> float:
    return _remaining_ms(driver, driver.clock.now_ms()) / 1000.0


def _remaining_ms(driver: _Driver, now_ms: int) -> int:
    deadline = int(driver.machine.deadline_ms())
    if now_ms >= deadline:
        return 0
    return deadline - now_ms


def _soonest_action_remaining_ms(driver: _Driver, now_ms: int) -> int | None:
    soonest: int | None = None
    for invocation_id, deadline in driver.invocation_deadlines.items():
        task = driver.pending.get(invocation_id)
        if task is None or task.done():
            continue
        if invocation_id in driver.action_expired:
            continue
        remaining = int(deadline) - now_ms
        if soonest is None or remaining < soonest:
            soonest = remaining
    return soonest


def _bind_handle(driver: _Driver, effect: Mapping[str, Any]) -> InvocationHandle:
    invocation_id = str(effect["invocation_id"])
    node_id = str(effect["node_id"])
    driver.invocation_nodes[invocation_id] = node_id
    handle = make_invocation_handle(
        invocation_id=invocation_id,
        node_id=node_id,
        deadline_ms=invocation_deadline_ms(
            now_ms=driver.clock.now_ms(),
            workflow_deadline_ms=int(driver.machine.deadline_ms()),
            action_timeout_seconds=driver.action_timeouts.get(node_id),
        ),
    )
    delivery = driver.effect_deliveries.get(node_id)
    if delivery is not None and driver.journal is not None:
        handle.effect.delivery = delivery
        handle.effect.action = str(
            effect.get("handler") or effect.get("provider") or node_id
        )

        async def begin(bound: InvocationHandle = handle) -> None:
            await _begin_declared_effect(driver, bound)

        async def confirm(
            value: Any,
            reservation: BudgetReservation | None,
            bound: InvocationHandle = handle,
        ) -> None:
            await _confirm_declared_effect(driver, bound, value, reservation)

        handle.effect.begin = begin
        handle.effect.on_confirmed = confirm
    driver.handles[invocation_id] = handle
    return handle


def _arm_action_deadline(driver: _Driver, effect: Mapping[str, Any]) -> None:
    if effect["type"] not in {"invoke_handler", "invoke_provider"}:
        return
    node_id = str(effect["node_id"])
    if node_id not in driver.action_timeouts:
        return
    invocation_id = str(effect["invocation_id"])
    handle = driver.handles.get(invocation_id)
    if handle is None:
        return
    driver.invocation_deadlines[invocation_id] = handle.deadline_ms


def _cancel_actions_due_by(driver: _Driver, cutoff_ms: int) -> None:
    for invocation_id, deadline in list(driver.invocation_deadlines.items()):
        if invocation_id in driver.action_expired:
            continue
        task = driver.pending.get(invocation_id)
        if task is None or task.done():
            continue
        if int(deadline) > cutoff_ms:
            continue
        driver.interrupt_reason = "timeout"
        request_cancel(driver.handles.get(invocation_id), task, "timeout")
        driver.action_expired.add(invocation_id)


def _action_deadline_passed(driver: _Driver, invocation_id: str) -> bool:
    deadline = driver.invocation_deadlines.get(invocation_id)
    if deadline is None:
        return False
    return driver.clock.now_ms() >= int(deadline)


def _first_done_invocation(driver: _Driver) -> str | None:
    for invocation_id, task in driver.pending.items():
        if task.done():
            return invocation_id
    return None


def _expired_unfinished(driver: _Driver) -> list[str]:
    return [
        invocation_id
        for invocation_id, task in driver.pending.items()
        if invocation_id in driver.action_expired and not task.done()
    ]


async def _detach_pending(driver: _Driver) -> None:
    still = [task for task in driver.pending.values() if not task.done()]
    if still:
        await asyncio.wait(still, timeout=_ACTION_CANCEL_GRACE_SECONDS)
    _abandon_pending(driver)


def _abandon_pending(driver: _Driver) -> None:
    for invocation_id, task in list(driver.pending.items()):
        driver.pending.pop(invocation_id, None)
        driver.invocation_deadlines.pop(invocation_id, None)
        driver.action_expired.discard(invocation_id)
        node_id = driver.invocation_nodes.pop(invocation_id, "")
        handle = driver.handles.pop(invocation_id, None)
        if handle is not None:
            if not handle.cancel.is_set():
                request_cancel(
                    handle, task, driver.interrupt_reason or "timeout"
                )
        elif not task.done():
            task.cancel()
        _note_open_effects(driver, driver.interrupt_reason or "cancelled")
        _mark_pending_slot(driver, invocation_id, handle)
        driver.abandoned.register(invocation_id, node_id, task)
    _harvest_cache_orphans(driver)


def _mark_pending_slot(
    driver: _Driver,
    invocation_id: str,
    handle: InvocationHandle | None = None,
) -> None:
    """Mark the abandoned attempt's own reservation, not a retry's fresh one.

    A declared external node that has not started I/O releases that unused
    reservation. Every other hold stays pending, including an effect that
    already started.
    """

    if driver.budget is None:
        return
    slot = driver.budget_slots.pop(invocation_id, None)
    if not slot or slot[0] is None:
        return
    if handle is None:
        handle = driver.handles.get(invocation_id)
    reservation = slot[0]
    if should_release_unused(handle):
        driver.budget.release(reservation)
        return
    driver.budget.mark_pending(reservation)


def _mark_abandoned_budget(driver: _Driver) -> None:
    """Expose every abandoned handler's own hold to the host for reconciliation."""

    if driver.budget is None:
        return
    for invocation_id in driver.abandoned.invocation_ids():
        _mark_pending_slot(driver, invocation_id)


def _harvest_cache_orphans(driver: _Driver) -> None:
    cache = driver.provider_dispatch.cache
    if not isinstance(cache, OwnedOrphanDecisionCache):
        return
    for task in cache.orphaned_computes_for(driver.provider_dispatch.cache_owner):
        driver.abandoned.register("swe-cache", "cache", task)


def _fail_action_timeout(
    driver: _Driver, invocation_id: str,
) -> tuple[dict[str, Any], InvocationRecord]:
    node_id = driver.invocation_nodes.pop(invocation_id, "")
    timeout = driver.action_timeouts.get(node_id, 0)
    payload = live_invocation_error(
        SweHandlerError(
            f"action timeout_seconds {timeout} exceeded",
            kind="timeout",
            path=f"nodes.{node_id}",
        )
    )
    outcome = driver.machine.fail(invocation_id, payload, driver.clock.now_ms())
    return outcome, InvocationRecord(invocation_id, node_id, False, None, payload)


async def _fail_abandoned_cap(
    driver: _Driver, effect: Mapping[str, Any],
) -> list[Mapping[str, Any]]:
    invocation_id = str(effect["invocation_id"])
    node_id = str(effect["node_id"])
    payload = live_invocation_error(
        SweHandlerError(
            f"abandoned work cap {driver.abandoned.cap} exceeded",
            kind="limit",
            path="abandoned",
        )
    )
    outcome = driver.machine.fail(invocation_id, payload, driver.clock.now_ms())
    await _persist(
        driver, InvocationRecord(invocation_id, node_id, False, None, payload)
    )
    return list(outcome["effects"])


def _slot_reservation(
    driver: _Driver, invocation_id: str,
) -> BudgetReservation | None:
    slot = driver.budget_slots.get(invocation_id)
    if not slot:
        return None
    return slot[0]


async def _begin_declared_effect(driver: _Driver, handle: InvocationHandle) -> None:
    if handle.cancel.is_set():
        raise asyncio.CancelledError
    delivery = handle.effect.delivery
    if driver.journal is None or delivery not in EXTERNAL_DELIVERIES:
        raise SweRuntimeError(
            "begin_external_effect requires an external delivery class",
            kind="preflight",
            path=f"nodes.{handle.node_id}",
        )
    if handle.effect.started:
        raise SweRuntimeError(
            "external effect already started",
            kind="handler",
            path=f"nodes.{handle.node_id}",
        )
    reservation = _slot_reservation(driver, handle.invocation_id)
    reserved = None if reservation is None else int(reservation.reserved_milli)
    driver.journal.begin(
        run_id=driver.run_id,
        invocation_id=handle.invocation_id,
        node_id=handle.node_id,
        action=handle.effect.action or handle.node_id,
        delivery=delivery,
        now_ms=int(driver.clock.now_ms()),
        reserved_milli=reserved,
    )
    handle.effect.started = True
    await _persist_journal(driver)


async def _confirm_declared_effect(
    driver: _Driver,
    handle: InvocationHandle,
    value: Any,
    reservation: BudgetReservation | None,
) -> None:
    if driver.journal is None or not handle.effect.started:
        return
    spent = None if reservation is None else int(reservation.spent_milli)
    driver.journal.confirm(
        handle.invocation_id,
        now_ms=int(driver.clock.now_ms()),
        value=value,
        spent_milli=spent,
    )
    await _persist_journal(driver)


def _note_open_effects(driver: _Driver, reason: str) -> None:
    journal = driver.journal
    if journal is None:
        return
    now_ms = int(driver.clock.now_ms())
    for invocation_id in journal.open_ids():
        journal.note_unknown(invocation_id, now_ms, reason)


async def _persist_journal(driver: _Driver) -> None:
    journal = driver.journal
    store = driver.run_store
    if journal is None or store is None:
        return
    save = getattr(store, "save_journal", None)
    if save is None:
        return
    await save(driver.run_id, journal.events())


async def _seal_task_cancel(driver: _Driver) -> None:
    """Persist ``cancelled`` when a runner-task cancel races a started effect."""

    journal = driver.journal
    if journal is None or not journal.open_external():
        return
    _note_open_effects(driver, "cancelled")
    if driver.machine.status() == "running":
        driver.interrupt_reason = "cancel"
        driver.machine.cancel(driver.clock.now_ms())
    await _persist(driver)


def _resume_journal(
    runner: WorkflowRunner, events: tuple[Mapping[str, Any], ...],
) -> EffectJournal | None:
    if events:
        return EffectJournal.load([dict(event) for event in events])
    if runner.effect_deliveries:
        return EffectJournal()
    return None


@dataclass(frozen=True)
class _JournalResume:
    events: tuple[Mapping[str, Any], ...]
    block: bool
    replays: dict[str, InvocationRecord]


async def _journal_resume(
    runner: WorkflowRunner, store: RunStore, run_id: str,
) -> _JournalResume:
    """Load the durable journal before any re-dispatch.

    An open external attempt fails closed even when this runner no longer
    declares that delivery. A confirmed attempt with no invocation record is
    replayed; an unreplayable confirmation fails closed. Either way the stored
    event list is what a later save writes back.
    """

    external = any(
        delivery in EXTERNAL_DELIVERIES
        for delivery in runner.effect_deliveries.values()
    )
    load = getattr(store, "load_journal", None)
    if load is None:
        return _JournalResume((), external, {})
    loaded = await load(run_id)
    events = tuple(dict(event) for event in loaded)
    if not events:
        return _JournalResume((), False, {})
    require_native()
    if blocks_resume(events):
        return _JournalResume(events, True, {})
    known = set((await store.replay_results(run_id)).keys())
    gap = confirmed_replay_gap(list(events), known)
    if gap is None:
        return _JournalResume(events, True, {})
    replays = {
        invocation_id: InvocationRecord(
            invocation_id,
            action or invocation_id,
            True,
            value,
            None,
        )
        for invocation_id, action, value in gap
    }
    return _JournalResume(events, False, replays)


async def _fail_closed_resume(
    runner: WorkflowRunner, store: RunStore, stored: RunRecord,
) -> RunResult:
    clock = runner.clock or WorkflowClock()
    now = clock.now_ms()
    error = {
        "kind": "handler",
        "message": "unknown external effect pending reconciliation",
        "path": "journal",
    }
    failed = RunRecord(
        run_id=stored.run_id,
        definition_sha256=stored.definition_sha256,
        status="failed",
        input=stored.input,
        output=stored.output,
        error=error,
        started_at_ms=stored.started_at_ms,
        updated_at_ms=now,
        finished_at_ms=now,
        last_seq=stored.last_seq,
    )
    await store.record(failed)
    events = await store.events(stored.run_id)
    await _notify_progress_sink(
        runner.resources.progress_sink,
        runner.compiled,
        failed,
        events,
        now,
    )
    return RunResult(
        run_id=stored.run_id,
        status="failed",
        output=stored.output,
        events=events,
        error=error,
    )


def _validate_effect_deliveries(deliveries: Mapping[str, str]) -> dict[str, str]:
    validated: dict[str, str] = {}
    for node_id, delivery in deliveries.items():
        if not isinstance(node_id, str) or _NODE_ID_RE.fullmatch(node_id) is None:
            raise SwePreflightError(
                f"invalid effect delivery node id {node_id!r}",
                path=(
                    f"effect_deliveries.{node_id}"
                    if isinstance(node_id, str)
                    else "effect_deliveries"
                ),
            )
        if not isinstance(delivery, str) or delivery not in DELIVERIES:
            raise SwePreflightError(
                f"unknown effect delivery {delivery!r}",
                path=f"effect_deliveries.{node_id}",
            )
        validated[node_id] = delivery
    return validated


def _validate_action_timeouts(action_timeouts: Mapping[str, int]) -> dict[str, int]:
    validated: dict[str, int] = {}
    for node_id, timeout in action_timeouts.items():
        if not isinstance(node_id, str) or _NODE_ID_RE.fullmatch(node_id) is None:
            raise SwePreflightError(
                f"invalid action timeout node id {node_id!r}",
                path=f"action_timeouts.{node_id}" if isinstance(node_id, str) else "action_timeouts",
            )
        if isinstance(timeout, bool) or not isinstance(timeout, int):
            raise SwePreflightError(
                "action timeout_seconds must be an integer",
                path=f"action_timeouts.{node_id}",
            )
        if not _MIN_ACTION_TIMEOUT_SECONDS <= timeout <= _MAX_ACTION_TIMEOUT_SECONDS:
            raise SwePreflightError(
                "action timeout_seconds must be between 1 and 86400",
                path=f"action_timeouts.{node_id}",
            )
        validated[node_id] = timeout
    return validated


def _validate_budget(budget: object | None) -> None:
    if budget is None:
        return
    for name in (
        "reserve",
        "settle",
        "release",
        "mark_pending",
        "mark_pending_invocation",
        "restore",
    ):
        if not callable(getattr(budget, name, None)):
            raise SwePreflightError(
                f"budget is missing {name}()",
                path="budget",
            )


async def _timeout_run(driver: _Driver) -> None:
    driver.interrupt_reason = "timeout"
    now = max(driver.clock.now_ms(), driver.machine.deadline_ms())
    outcome = driver.machine.tick(now)
    await _persist(driver)
    await _apply_effects(driver, outcome["effects"])
    await _detach_pending(driver)


async def _apply_one(driver: _Driver) -> None:
    now_ms = driver.clock.now_ms()
    workflow_ms = _remaining_ms(driver, now_ms)
    if workflow_ms <= 0:
        await _timeout_run(driver)
        return
    done_id = _first_done_invocation(driver)
    if done_id is not None:
        await _settle_invocation(driver, done_id)
        return
    action_ms = _soonest_action_remaining_ms(driver, now_ms)
    if action_ms is not None and action_ms <= 0:
        _cancel_actions_due_by(driver, now_ms)
    unfinished = _expired_unfinished(driver)
    if unfinished:
        await _settle_expired_unfinished(driver, unfinished)
        return
    if action_ms is not None and action_ms < workflow_ms:
        timeout = action_ms / 1000.0
        action_cutoff_ms: int | None = now_ms + action_ms
    else:
        timeout = workflow_ms / 1000.0
        action_cutoff_ms = None
    watch = set(driver.pending.values())
    if driver.cancel_event is not None:
        if driver.cancel_task is None or driver.cancel_task.done():
            driver.cancel_task = asyncio.create_task(driver.cancel_event.wait(), name="swe:cancel")
        watch.add(driver.cancel_task)
    finished, _ = await asyncio.wait(
        watch,
        return_when=asyncio.FIRST_COMPLETED,
        timeout=timeout,
    )
    if _cancelled(driver):
        return
    if not finished:
        if action_cutoff_ms is not None:
            _cancel_actions_due_by(driver, action_cutoff_ms)
        else:
            await _timeout_run(driver)
        return
    tasks = [task for task in finished if task.get_name() != "swe:cancel"]
    if not tasks:
        return
    invocation_id = tasks[0].get_name().removeprefix("swe:")
    await _settle_invocation(driver, invocation_id)


async def _settle_expired_unfinished(
    driver: _Driver, unfinished: Sequence[str],
) -> None:
    watch = [
        driver.pending[invocation_id]
        for invocation_id in unfinished
        if invocation_id in driver.pending
    ]
    if watch:
        await asyncio.wait(
            watch,
            return_when=asyncio.FIRST_COMPLETED,
            timeout=_ACTION_CANCEL_GRACE_SECONDS,
        )
    if _cancelled(driver):
        _abandon_pending(driver)
        return
    for invocation_id in unfinished:
        task = driver.pending.get(invocation_id)
        if task is not None and task.done():
            await _settle_invocation(driver, invocation_id)
            return
    invocation_id = unfinished[0]
    task = driver.pending.pop(invocation_id, None)
    node_id = driver.invocation_nodes.get(invocation_id, "")
    handle = driver.handles.pop(invocation_id, None)
    if task is not None and not task.done():
        _note_open_effects(driver, "timeout")
        _mark_pending_slot(driver, invocation_id, handle)
        driver.abandoned.register(invocation_id, node_id, task)
    elif task is not None:
        consume_task_result(task)
    driver.invocation_deadlines.pop(invocation_id, None)
    driver.action_expired.discard(invocation_id)
    _harvest_cache_orphans(driver)
    outcome, invocation = _fail_action_timeout(driver, invocation_id)
    await _finish_invocation(driver, outcome, invocation)


def _task_completed_at_ms(task: asyncio.Task[HandlerOutcome]) -> int | None:
    if not task.done() or task.cancelled():
        return None
    if task.exception() is not None:
        return None
    return task.result().completed_at_ms


def _invocation_expired(
    driver: _Driver,
    invocation_id: str,
    task: asyncio.Task[HandlerOutcome],
) -> bool:
    if invocation_id in driver.action_expired:
        return True
    deadline = driver.invocation_deadlines.get(invocation_id)
    if deadline is None:
        return False
    completed_at_ms = _task_completed_at_ms(task)
    if completed_at_ms is not None:
        return completed_at_ms >= int(deadline)
    return _action_deadline_passed(driver, invocation_id)


async def _settle_invocation(driver: _Driver, invocation_id: str) -> None:
    task = driver.pending.pop(invocation_id, None)
    if task is None:
        return
    expired = _invocation_expired(driver, invocation_id, task)
    driver.invocation_deadlines.pop(invocation_id, None)
    driver.action_expired.discard(invocation_id)
    driver.handles.pop(invocation_id, None)
    if expired:
        consume_task_result(task)
        outcome, invocation = _fail_action_timeout(driver, invocation_id)
        await _finish_invocation(driver, outcome, invocation)
        return
    if task.cancelled():
        _note_open_effects(driver, "cancelled")
        await _persist_journal(driver)
        driver.invocation_nodes.pop(invocation_id, None)
        return
    outcome, invocation = await _report_task_checked(driver, invocation_id, task)
    if invocation is None:
        await _persist_journal(driver)
        return
    await _finish_invocation(driver, outcome, invocation)


async def _finish_invocation(
    driver: _Driver,
    outcome: Mapping[str, Any],
    invocation: InvocationRecord,
) -> None:
    await _persist(driver, invocation)
    await _apply_effects(driver, outcome["effects"])
    if outcome["status"] != "running":
        error = driver.machine.error()
        if driver.interrupt_reason is not None:
            reason: CancelReason = driver.interrupt_reason
        elif isinstance(error, dict) and error.get("kind") == "timeout":
            reason = "timeout"
        else:
            reason = "cancel"
        cancel_all(driver.pending, driver.handles, reason)
        await _detach_pending(driver)


async def _report_task_checked(
    driver: _Driver,
    invocation_id: str,
    task: asyncio.Task[HandlerOutcome],
) -> tuple[dict[str, Any], InvocationRecord | None]:
    node_id = driver.invocation_nodes.get(invocation_id, "")
    if node_id in driver.stateful_nodes and not task.cancelled():
        error = task.exception()
        if error is None:
            result = task.result()
            if result.ok:
                try:
                    current = await _call_state_session_provider(
                        driver.state_session_provider, driver.run_id
                    )
                except Exception as exc:  # noqa: BLE001 - session loss fails closed
                    current = ""
                    error = StateSessionError(
                        f"state session check failed: {exc}",
                        reason="state_session_changed",
                    )
                else:
                    error = None
                if error is not None or current != driver.state_session_id:
                    slots = driver.budget_slots.pop(invocation_id, [])
                    for reservation in slots:
                        if reservation is not None and driver.budget is not None:
                            driver.budget.mark_pending(reservation)
                    payload = live_invocation_error(
                        error
                        or StateSessionError(
                            "state session changed during effect",
                            reason="state_session_changed",
                        )
                    )
                    outcome = driver.machine.fail(
                        invocation_id, payload, driver.clock.now_ms()
                    )
                    driver.invocation_nodes.pop(invocation_id, None)
                    driver.rehydrating.pop(invocation_id, None)
                    return outcome, InvocationRecord(
                        invocation_id,
                        node_id,
                        False,
                        None,
                        payload,
                        driver.state_session_id,
                    )
    return _report_task(driver, invocation_id, task)


def _report_task(
    driver: _Driver,
    invocation_id: str,
    task: asyncio.Task[HandlerOutcome],
) -> tuple[dict[str, Any], InvocationRecord | None]:
    original = driver.rehydrating.pop(invocation_id, None)
    error = task.exception()
    if error is not None:
        payload = live_invocation_error(error)
        outcome = driver.machine.fail(invocation_id, payload, driver.clock.now_ms())
        node_id = driver.invocation_nodes.pop(invocation_id, "")
        return outcome, InvocationRecord(
            invocation_id,
            node_id,
            False,
            None,
            payload,
            driver.state_session_id if node_id in driver.stateful_nodes else "",
        )
    result = task.result()
    if result.cancelled:
        _note_open_effects(driver, "cancelled")
        driver.invocation_nodes.pop(invocation_id, None)
        return {"status": "running", "effects": []}, None
    mapped_node_id = driver.invocation_nodes.pop(invocation_id, "")
    node_id = result.node_id or mapped_node_id
    if original is not None:
        policy = driver.stateful_nodes[node_id]
        if not original.ok:
            payload = live_invocation_error(
                StateSessionError(
                    "failed stateful invocation cannot be rehydrated",
                    reason="stateful_failure_not_rehydratable",
                    path=f"nodes.{node_id}",
                )
            )
            outcome = driver.machine.fail(invocation_id, payload, driver.clock.now_ms())
            return outcome, InvocationRecord(
                invocation_id,
                node_id,
                False,
                None,
                payload,
                driver.state_session_id,
            )
        if not result.ok:
            payload = live_invocation_error(result.value)
            outcome = driver.machine.fail(invocation_id, payload, driver.clock.now_ms())
            return outcome, InvocationRecord(
                invocation_id,
                node_id,
                False,
                None,
                payload,
                driver.state_session_id,
            )
        try:
            recorded_key = _stable_result_key(policy, original.value, node_id)
            rehydrated_key = _stable_result_key(policy, result.value, node_id)
        except Exception as exc:  # noqa: BLE001 - malformed result fails closed
            payload = live_invocation_error(exc)
            outcome = driver.machine.fail(invocation_id, payload, driver.clock.now_ms())
            return outcome, InvocationRecord(
                invocation_id,
                node_id,
                False,
                None,
                payload,
                driver.state_session_id,
            )
        if recorded_key != rehydrated_key:
            payload = live_invocation_error(
                SweHandlerError(
                    "state rehydration result does not match recorded stable result",
                    path=f"nodes.{node_id}",
                    kind="state_session",
                )
            )
            outcome = driver.machine.fail(invocation_id, payload, driver.clock.now_ms())
            return outcome, InvocationRecord(
                invocation_id,
                node_id,
                False,
                None,
                payload,
                driver.state_session_id,
            )
        outcome = driver.machine.complete(
            invocation_id, original.value, driver.clock.now_ms()
        )
        return outcome, InvocationRecord(
            invocation_id,
            node_id,
            True,
            original.value,
            None,
            driver.state_session_id,
        )
    if result.ok:
        outcome = driver.machine.complete(invocation_id, result.value, driver.clock.now_ms())
        session = driver.state_session_id if node_id in driver.stateful_nodes else ""
        return outcome, InvocationRecord(
            invocation_id, node_id, True, result.value, None, session
        )
    payload = live_invocation_error(result.value)
    outcome = driver.machine.fail(invocation_id, payload, driver.clock.now_ms())
    session = driver.state_session_id if node_id in driver.stateful_nodes else ""
    return outcome, InvocationRecord(
        invocation_id, node_id, False, None, payload, session
    )


def _run_result(driver: _Driver) -> RunResult:
    return RunResult(
        run_id=driver.run_id,
        status=driver.machine.status(),
        output=driver.machine.output(),
        events=list(driver.machine.events()),
        error=driver.machine.error(),
    )
