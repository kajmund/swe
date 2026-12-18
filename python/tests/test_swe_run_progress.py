"""Generic SWE progress projection: live, persisted, unknown and failure paths."""

from __future__ import annotations

import asyncio
from contextlib import suppress
from typing import Any

import pytest

pytest.importorskip("swe_native")

from swe.effect_journal import begin_external_effect
from swe.progress import RUN_PROGRESS_SCHEMA, project_run_progress
from swe.run_store import InvocationRecord, MemoryRunStore, RunRecord, WorkflowResources
from swe.state_session import StatefulNodePolicy
from swe.runtime import WorkflowRunner, run_workflow
from swe.runtime_clock import FrozenClock
from swe_runtime_helpers import compile_runtime

pytestmark = pytest.mark.swe_runtime


def _task_flow(*, timeout_seconds: int = 10) -> Any:
    return compile_runtime(
        {
            "work": {"type": "task", "handler": "demo.work", "next": "done"},
            "done": {"type": "end", "status": "completed"},
        },
        name="progress_task",
        entrypoint="work",
        limits={"max_steps": 40, "max_depth": 4, "timeout_seconds": timeout_seconds},
        handlers=frozenset({"demo.work"}),
    )


def _map_flow(*, concurrency: int = 2) -> Any:
    return compile_runtime(
        {
            "fanout": {
                "type": "map",
                "items": "$.needs",
                "child": "run_need",
                "concurrency": concurrency,
                "next": "done",
            },
            "run_need": {"type": "task", "handler": "demo.need"},
            "done": {"type": "end", "status": "completed"},
        },
        name="progress_map",
        entrypoint="fanout",
        limits={"max_steps": 80, "max_depth": 4, "timeout_seconds": 30},
        handlers=frozenset({"demo.need"}),
    )


def _fork_flow() -> Any:
    return compile_runtime(
        {
            "split": {
                "type": "fork",
                "branches": {"left": "left", "right": "right"},
                "join": "together",
            },
            "left": {"type": "task", "handler": "demo.left"},
            "right": {"type": "task", "handler": "demo.right"},
            "together": {"type": "join", "mode": "all", "next": "done"},
            "done": {"type": "end", "status": "completed"},
        },
        name="progress_fork",
        entrypoint="split",
        limits={"max_steps": 40, "max_depth": 4, "timeout_seconds": 30},
        handlers=frozenset({"demo.left", "demo.right"}),
    )


async def test_live_progress_observer_and_runner_snapshot() -> None:
    clock = FrozenClock(1000)
    started = asyncio.Event()
    release = asyncio.Event()
    snapshots: list[Any] = []

    async def work(_payload: dict[str, object]) -> dict[str, object]:
        started.set()
        await release.wait()
        return {"ok": True}

    def sink(snapshot: Any) -> None:
        snapshots.append(snapshot)

    runner = WorkflowRunner(
        _task_flow(),
        {"demo.work": work},
        resources=WorkflowResources(progress_sink=sink),
        run_store=MemoryRunStore(),
        clock=clock,
    )
    task = asyncio.create_task(runner.run({}, run_id="progress-live"))
    try:
        await asyncio.wait_for(started.wait(), timeout=2)
        clock.advance(2500)
        snapshot = runner.progress("progress-live")
        assert snapshot is not None
        assert snapshot.schema_version == RUN_PROGRESS_SCHEMA
        assert snapshot.status == "running"
        assert snapshot.timeout_seconds == 10
        assert snapshot.started_at_ms == 1000
        assert snapshot.deadline_at_ms == 11000
        assert snapshot.observed_at_ms == 3500
        assert snapshot.elapsed_ms == 2500
        assert snapshot.remaining_ms == 7500
        assert snapshot.inactivity_ms == 2500
        assert snapshot.unknown_reasons == {}
        assert [step.node_id for step in snapshot.active_steps] == ["work"]
        assert snapshot.active_steps[0].state == "started"
        assert snapshot.active_steps[0].handler == "demo.work"
        assert snapshot.latest_activity is not None
        assert snapshot.latest_activity.type == "NodeStarted"
        assert snapshot.latest_activity.node_id == "work"
        payload = snapshot.to_json()
        assert payload["time"]["remaining_ms"] == 7500
        assert payload["latest_activity"]["type"] == "NodeStarted"
        assert snapshots
    finally:
        release.set()

    result = await asyncio.wait_for(task, timeout=2)
    assert result.status == "completed"
    final = snapshots[-1]
    assert final.status == "completed"
    assert final.active_steps == ()
    assert final.latest_activity is not None
    assert final.latest_activity.type == "RunCompleted"
    assert final.elapsed_ms == 2500
    assert final.remaining_ms is None
    assert final.inactivity_ms is None
    assert final.unknown_reasons["remaining_ms"] == "run_terminal"
    assert final.unknown_reasons["inactivity_ms"] == "run_terminal"
    assert runner.progress("progress-live") is None


async def test_async_progress_observer_is_awaited_and_errors_are_isolated() -> None:
    seen: list[Any] = []

    async def sink(snapshot: Any) -> None:
        await asyncio.sleep(0)
        seen.append(snapshot)
        if snapshot.status == "running":
            raise RuntimeError("observer failure must not fail the run")

    async def work(_payload: dict[str, object]) -> dict[str, object]:
        return {"ok": True}

    result = await run_workflow(
        _task_flow(),
        {"demo.work": work},
        {},
        resources=WorkflowResources(progress_sink=sink),
    )
    assert result.status == "completed"
    assert seen
    assert seen[-1].status == "completed"


async def test_map_progress_reports_actual_jobs_while_running_and_completed() -> None:
    started = {index: asyncio.Event() for index in range(3)}
    release = {index: asyncio.Event() for index in range(3)}
    snapshots: list[Any] = []

    async def need(payload: dict[str, object]) -> dict[str, object]:
        index = int(payload["index"])
        started[index].set()
        await release[index].wait()
        return {"index": index}

    def sink(snapshot: Any) -> None:
        snapshots.append(snapshot)

    runner = WorkflowRunner(
        _map_flow(),
        {"demo.need": need},
        resources=WorkflowResources(progress_sink=sink),
        run_store=MemoryRunStore(),
        clock=FrozenClock(0),
    )
    task = asyncio.create_task(runner.run({"needs": ["a", "b", "c"]}, run_id="progress-map"))
    try:
        await asyncio.wait_for(started[0].wait(), timeout=2)
        await asyncio.wait_for(started[1].wait(), timeout=2)
        snapshot = runner.progress("progress-map")
        assert snapshot is not None
        groups = [group for group in snapshot.job_groups if group.container_type == "map"]
        assert len(groups) == 1
        group = groups[0]
        assert group.container_node_id == "fanout"
        assert group.total == 3
        assert group.spawned == 2
        assert group.completed == 0
        assert group.failed == 0
        assert group.active == 2
        assert group.remaining == 3
        assert group.state == "running"
        assert group.to_json()["total"] == 3

        release[0].set()
        await asyncio.wait_for(started[2].wait(), timeout=2)
        middle = runner.progress("progress-map")
        assert middle is not None
        middle_group = [
            item for item in middle.job_groups if item.container_type == "map"
        ][0]
        assert middle_group.total == 3
        assert middle_group.spawned == 3
        assert middle_group.completed == 1
        assert middle_group.active == 2
        assert middle_group.remaining == 2
    finally:
        for event in release.values():
            event.set()

    result = await asyncio.wait_for(task, timeout=2)
    assert result.status == "completed"
    assert result.output["fanout"]["result"] == [
        {"index": 0},
        {"index": 1},
        {"index": 2},
    ]
    final_group = [
        group for group in snapshots[-1].job_groups if group.container_type == "map"
    ][0]
    assert final_group.total == 3
    assert final_group.spawned == 3
    assert final_group.completed == 3
    assert final_group.failed == 0
    assert final_group.active == 0
    assert final_group.remaining == 0
    assert final_group.state == "completed"


async def test_fork_group_reports_known_total_and_unknown_completion() -> None:
    left_started = asyncio.Event()
    release = asyncio.Event()

    async def left(_payload: dict[str, object]) -> dict[str, object]:
        left_started.set()
        await release.wait()
        return {"side": "left"}

    async def right(_payload: dict[str, object]) -> dict[str, object]:
        return {"side": "right"}

    runner = WorkflowRunner(
        _fork_flow(),
        {"demo.left": left, "demo.right": right},
        run_store=MemoryRunStore(),
        clock=FrozenClock(0),
    )
    task = asyncio.create_task(runner.run({}, run_id="progress-fork"))
    try:
        await asyncio.wait_for(left_started.wait(), timeout=2)
        snapshot = runner.progress("progress-fork")
        assert snapshot is not None
        group = [item for item in snapshot.job_groups if item.container_type == "fork"][0]
        assert group.total == 2
        assert group.spawned == 2
        assert group.completed is None
        assert group.remaining is None
        assert group.unknown_reasons["completed"] == "fork_branch_completion_not_observable"
    finally:
        release.set()
    result = await asyncio.wait_for(task, timeout=2)
    assert result.status == "completed"


async def test_persisted_projection_reads_terminal_elapsed_without_clock() -> None:
    clock = FrozenClock(0)

    async def work(_payload: dict[str, object]) -> dict[str, object]:
        clock.advance(500)
        return {"ok": True}

    store = MemoryRunStore()
    compiled = _task_flow()
    runner = WorkflowRunner(
        compiled,
        {"demo.work": work},
        run_store=store,
        clock=clock,
    )
    result = await runner.run({}, run_id="persisted-progress")
    assert result.status == "completed"
    record = await store.load_run("persisted-progress")
    assert record is not None
    events = await store.events("persisted-progress")
    snapshot = project_run_progress(compiled, record, events)
    assert snapshot.status == "completed"
    assert snapshot.elapsed_ms == 500
    assert snapshot.remaining_ms is None
    assert snapshot.inactivity_ms is None
    assert snapshot.unknown_reasons["remaining_ms"] == "run_terminal"
    assert snapshot.unknown_reasons["inactivity_ms"] == "run_terminal"
    assert snapshot.active_steps == ()
    assert snapshot.latest_activity is not None
    assert snapshot.latest_activity.type == "RunCompleted"
    assert snapshot.to_json()["time"]["elapsed_ms"] == 500


def test_projection_reports_unknown_timing_for_missing_or_mismatched_clock() -> None:
    compiled = _task_flow(timeout_seconds=10)
    record = RunRecord(
        run_id="manual-running",
        definition_sha256=compiled.sha256,
        status="running",
        input={},
        output={},
        error=None,
        started_at_ms=100,
        updated_at_ms=200,
        finished_at_ms=None,
        last_seq=1,
    )
    no_clock = project_run_progress(compiled, record, [])
    assert no_clock.status == "running"
    assert no_clock.elapsed_ms is None
    assert no_clock.remaining_ms is None
    assert no_clock.inactivity_ms is None
    assert no_clock.unknown_reasons == {
        "elapsed_ms": "observation_clock_unavailable",
        "remaining_ms": "observation_clock_unavailable",
        "inactivity_ms": "observation_clock_unavailable",
    }
    good = project_run_progress(compiled, record, [], now_ms=1200)
    assert good.elapsed_ms == 1100
    assert good.remaining_ms == 8900
    assert good.inactivity_ms == 1000
    assert good.unknown_reasons == {}
    mismatch = project_run_progress(compiled, record, [], now_ms=50)
    assert mismatch.elapsed_ms is None
    assert mismatch.remaining_ms is None
    assert mismatch.inactivity_ms is None
    assert set(mismatch.unknown_reasons.values()) == {"clock_domain_mismatch"}
    assert mismatch.observed_at_ms is None


async def test_failed_run_projection_reports_error_and_no_active_steps() -> None:
    clock = FrozenClock(0)

    async def work(_payload: dict[str, object]) -> dict[str, object]:
        clock.advance(100)
        raise RuntimeError("boom")

    store = MemoryRunStore()
    compiled = _task_flow()
    result = await WorkflowRunner(
        compiled,
        {"demo.work": work},
        run_store=store,
        clock=clock,
    ).run({}, run_id="progress-failed")
    assert result.status == "failed"
    record = await store.load_run("progress-failed")
    assert record is not None
    snapshot = project_run_progress(compiled, record, await store.events("progress-failed"))
    assert snapshot.status == "failed"
    assert snapshot.active_steps == ()
    assert snapshot.error is not None
    assert "boom" in str(snapshot.error.get("message"))
    assert snapshot.latest_activity is not None
    assert snapshot.latest_activity.type == "RunFailed"
    assert snapshot.elapsed_ms == 100
    assert snapshot.to_json()["error"] is not None


def _event(
    seq: int | None,
    event_type: str,
    *,
    node_id: str | None = None,
    instance_id: str | None = None,
    lineage: dict[str, Any] | None = None,
    payload: dict[str, Any] | None = None,
) -> dict[str, Any]:
    event: dict[str, Any] = {
        "type": event_type,
        "run_id": "synthetic",
        "definition_sha256": "x",
        "node_instance_id": instance_id,
        "node_id": node_id,
        "lineage": lineage,
        "payload": payload or {},
    }
    if seq is not None:
        event["seq"] = seq
    return event


def _synthetic_record(compiled: Any, *, status: str = "running") -> RunRecord:
    return RunRecord(
        run_id="synthetic",
        definition_sha256=compiled.sha256,
        status=status,
        input={},
        output={},
        error=None,
        started_at_ms=0,
        updated_at_ms=10,
        finished_at_ms=10 if status != "running" else None,
        last_seq=10,
    )


def _map_spawn_events(totals: list[int | None]) -> list[dict[str, Any]]:
    instance = "map-1"
    lineage_base = {
        "branch_path": "",
        "fork_instance_id": None,
        "map_instance_id": instance,
        "loop_epoch": 0,
    }
    events = [
        _event(
            1,
            "NodeScheduled",
            node_id="fanout",
            instance_id=instance,
            lineage=lineage_base,
        )
    ]
    for index, total in enumerate(totals):
        payload: dict[str, Any] = {"index": index}
        if total is not None:
            payload["total"] = total
        events.append(
            _event(
                index + 2,
                "BranchSpawned",
                node_id="fanout",
                instance_id=f"{instance}[{index}]",
                lineage={**lineage_base, "branch_path": str(index)},
                payload=payload,
            )
        )
    return events


def test_conflicting_map_totals_are_sticky_and_explicit() -> None:
    compiled = _map_flow()
    record = _synthetic_record(compiled)
    progress = project_run_progress(compiled, record, _map_spawn_events([3, 4, 3]))
    group = progress.job_groups[0]
    assert group.total is None
    assert group.remaining is None
    assert group.unknown_reasons["total"] == "conflicting_map_total"
    assert group.unknown_reasons["remaining"] == "conflicting_map_total"
    assert group.state != "completed"


def test_older_branch_stream_without_total_reports_unknown_or_definition_total() -> None:
    compiled = _map_flow()
    progress = project_run_progress(
        compiled, _synthetic_record(compiled), _map_spawn_events([None, None])
    )
    map_group = progress.job_groups[0]
    assert map_group.total is None
    assert map_group.spawned == 2
    assert map_group.unknown_reasons["total"] == "total_not_recorded"
    assert map_group.unknown_reasons["remaining"] == "total_not_recorded"

    fork_compiled = _fork_flow()
    fork_instance = "fork-1"
    fork_lineage = {
        "branch_path": "",
        "fork_instance_id": fork_instance,
        "map_instance_id": None,
        "loop_epoch": 0,
    }
    events = [
        _event(
            1,
            "NodeScheduled",
            node_id="split",
            instance_id=fork_instance,
            lineage=fork_lineage,
        ),
        _event(
            2,
            "BranchSpawned",
            node_id="split",
            instance_id=f"{fork_instance}/left",
            lineage={**fork_lineage, "branch_path": "left"},
            payload={"branch": "left"},
        ),
        _event(
            3,
            "BranchSpawned",
            node_id="split",
            instance_id=f"{fork_instance}/right",
            lineage={**fork_lineage, "branch_path": "right"},
            payload={"branch": "right"},
        ),
    ]
    fork_progress = project_run_progress(
        fork_compiled, _synthetic_record(fork_compiled), events
    )
    fork_group = fork_progress.job_groups[0]
    assert fork_group.total == 2
    assert fork_group.spawned == 2
    assert fork_group.unknown_reasons["completed"] == "fork_branch_completion_not_observable"
    assert fork_group.unknown_reasons["failed"] == "fork_branch_completion_not_observable"
    assert fork_group.unknown_reasons["active"] == "fork_branch_completion_not_observable"
    assert fork_group.unknown_reasons["remaining"] == "fork_branch_completion_not_observable"


def test_zero_item_map_on_terminal_run_is_not_running() -> None:
    compiled = _map_flow()
    instance = "map-empty"
    events = [
        _event(
            1,
            "NodeScheduled",
            node_id="fanout",
            instance_id=instance,
            lineage={
                "branch_path": "",
                "fork_instance_id": None,
                "map_instance_id": instance,
                "loop_epoch": 0,
            },
        )
    ]
    record = _synthetic_record(compiled, status="completed")
    progress = project_run_progress(compiled, record, events)
    assert progress.active_steps == ()
    group = progress.job_groups[0]
    assert group.spawned == 0
    assert group.total is None
    assert group.unknown_reasons["total"] == "map_total_not_recorded"
    assert group.state == "completed"
    assert group.active == 0


def test_terminal_progress_keeps_elapsed_when_observation_clock_mismatches() -> None:
    compiled = _task_flow()
    record = RunRecord(
        run_id="terminal-mismatch",
        definition_sha256=compiled.sha256,
        status="completed",
        input={},
        output={},
        error=None,
        started_at_ms=100,
        updated_at_ms=500,
        finished_at_ms=500,
        last_seq=1,
    )
    progress = project_run_progress(compiled, record, [], now_ms=50)
    assert progress.status == "completed"
    assert progress.elapsed_ms == 400
    assert progress.remaining_ms is None
    assert progress.inactivity_ms is None
    assert progress.unknown_reasons["remaining_ms"] == "run_terminal"
    assert progress.unknown_reasons["inactivity_ms"] == "run_terminal"
    assert progress.unknown_reasons["observed_at_ms"] == "clock_domain_mismatch"
    assert progress.observed_at_ms is None


async def test_concurrent_failure_clears_active_steps_and_stops_group() -> None:
    left_started = asyncio.Event()

    async def left(_payload: dict[str, object]) -> dict[str, object]:
        left_started.set()
        await asyncio.Event().wait()
        return {"side": "left"}

    async def right(_payload: dict[str, object]) -> dict[str, object]:
        await left_started.wait()
        raise RuntimeError("sibling failed")

    compiled = _fork_flow()
    store = MemoryRunStore()
    result = await WorkflowRunner(
        compiled,
        {"demo.left": left, "demo.right": right},
        run_store=store,
        clock=FrozenClock(0),
    ).run({}, run_id="concurrent-failure")
    assert result.status == "failed"
    record = await store.load_run("concurrent-failure")
    assert record is not None
    snapshot = project_run_progress(
        compiled, record, await store.events("concurrent-failure")
    )
    assert snapshot.status == "failed"
    assert snapshot.active_steps == ()
    fork_groups = [group for group in snapshot.job_groups if group.container_type == "fork"]
    assert fork_groups
    assert fork_groups[0].state == "failed"


async def test_cancel_and_action_timeout_progress_are_terminal_without_active_steps() -> None:
    cancel = asyncio.Event()
    started = asyncio.Event()

    async def wait_for_cancel(_payload: dict[str, object]) -> dict[str, object]:
        started.set()
        await asyncio.Event().wait()
        return {"ok": False}

    compiled = _task_flow()
    cancel_store = MemoryRunStore()
    task = asyncio.create_task(
        WorkflowRunner(
            compiled,
            {"demo.work": wait_for_cancel},
            resources=WorkflowResources(cancel_event=cancel),
            run_store=cancel_store,
            clock=FrozenClock(0),
        ).run({}, run_id="cancel-progress")
    )
    await asyncio.wait_for(started.wait(), timeout=2)
    cancel.set()
    cancelled = await asyncio.wait_for(task, timeout=2)
    assert cancelled.status == "cancelled"
    cancel_record = await cancel_store.load_run("cancel-progress")
    assert cancel_record is not None
    cancel_progress = project_run_progress(
        compiled, cancel_record, await cancel_store.events("cancel-progress")
    )
    assert cancel_progress.status == "cancelled"
    assert cancel_progress.active_steps == ()

    timeout_store = MemoryRunStore()
    timed_out = await asyncio.wait_for(
        WorkflowRunner(
            compiled,
            {"demo.work": wait_for_cancel},
            resources=WorkflowResources(action_timeouts={"work": 1}),
            run_store=timeout_store,
            clock=FrozenClock(0),
        ).run({}, run_id="timeout-progress"),
        timeout=5,
    )
    assert timed_out.status == "failed"
    timeout_record = await timeout_store.load_run("timeout-progress")
    assert timeout_record is not None
    timeout_progress = project_run_progress(
        compiled, timeout_record, await timeout_store.events("timeout-progress")
    )
    assert timeout_progress.status == "failed"
    assert timeout_progress.error is not None
    assert timeout_progress.error["kind"] == "timeout"
    assert timeout_progress.active_steps == ()
    await _cancel_swe_tasks()


async def _cancel_swe_tasks() -> None:
    from swe_runtime_helpers import swe_tasks

    leftover = swe_tasks()
    for task in leftover:
        task.cancel()
    if leftover:
        await asyncio.gather(*leftover, return_exceptions=True)


async def test_sync_progress_observer_errors_are_isolated() -> None:
    seen: list[Any] = []

    def sink(snapshot: Any) -> None:
        seen.append(snapshot)
        raise RuntimeError("sync observer failure")

    async def work(_payload: dict[str, object]) -> dict[str, object]:
        return {"ok": True}

    result = await run_workflow(
        _task_flow(),
        {"demo.work": work},
        {},
        resources=WorkflowResources(progress_sink=sink),
    )
    assert result.status == "completed"
    assert seen and seen[-1].status == "completed"


async def test_fail_closed_resume_notifies_progress_sink() -> None:
    store = MemoryRunStore()
    started = asyncio.Event()

    async def work(_payload: dict[str, object]) -> dict[str, object]:
        await begin_external_effect()
        started.set()
        await asyncio.Event().wait()
        return {"wrote": True}

    run_task = asyncio.create_task(
        WorkflowRunner(
            _task_flow(),
            {"demo.work": work},
            resources=WorkflowResources(
                effect_deliveries={"work": "external_non_idempotent"}
            ),
            run_store=store,
        ).run({}, run_id="resume-fail-closed")
    )
    try:
        await asyncio.wait_for(started.wait(), timeout=2)
        crashed = MemoryRunStore()
        crashed.runs["resume-fail-closed"] = store.runs["resume-fail-closed"]
        crashed.event_log["resume-fail-closed"] = [
            dict(event) for event in store.event_log["resume-fail-closed"]
        ]
        crashed.journals["resume-fail-closed"] = [
            dict(event) for event in store.journals["resume-fail-closed"]
        ]
    finally:
        run_task.cancel()
        with suppress(asyncio.CancelledError):
            await run_task
    snapshots: list[Any] = []

    async def must_not_run(_payload: dict[str, object]) -> dict[str, object]:
        raise AssertionError("fail-closed resume must not dispatch a handler")

    resumed = await WorkflowRunner(
        _task_flow(),
        {"demo.work": must_not_run},
        resources=WorkflowResources(
            effect_deliveries={"work": "external_non_idempotent"},
            progress_sink=snapshots.append,
        ),
        run_store=crashed,
    ).resume("resume-fail-closed")
    assert resumed.status == "failed"
    assert snapshots
    assert snapshots[-1].status == "failed"
    assert snapshots[-1].active_steps == ()
    assert snapshots[-1].latest_activity is not None


def test_root_lineage_and_unsequenced_tail_activity_are_preserved() -> None:
    compiled = _task_flow()
    record = _synthetic_record(compiled)
    root_lineage = {
        "branch_path": "",
        "fork_instance_id": None,
        "map_instance_id": None,
        "loop_epoch": 0,
    }
    progress = project_run_progress(
        compiled,
        record,
        [
            _event(
                5,
                "NodeStarted",
                node_id="work",
                instance_id="work-1",
                lineage=root_lineage,
            ),
            _event(
                None,
                "NodeCompleted",
                node_id="work",
                instance_id="work-1",
                lineage=root_lineage,
            ),
        ],
    )
    assert progress.latest_activity is not None
    assert progress.latest_activity.type == "NodeCompleted"
    assert progress.latest_activity.lineage is not None
    assert progress.latest_activity.lineage.branch_path == ""
    assert progress.active_steps == ()


async def test_multi_node_map_child_completion_is_counted() -> None:
    compiled = compile_runtime(
        {
            "fanout": {
                "type": "map",
                "items": "$.needs",
                "child": "first",
                "concurrency": 1,
                "next": "done",
            },
            "first": {"type": "task", "handler": "demo.first", "next": "last"},
            "last": {"type": "task", "handler": "demo.last"},
            "done": {"type": "end", "status": "completed"},
        },
        name="multi_node_map",
        entrypoint="fanout",
        limits={"max_steps": 80, "max_depth": 4, "timeout_seconds": 30},
        handlers=frozenset({"demo.first", "demo.last"}),
    )
    first_last_started = asyncio.Event()
    release = asyncio.Event()
    last_calls = 0

    async def first(payload: dict[str, object]) -> dict[str, object]:
        return {"item": payload.get("item")}

    async def last(_payload: dict[str, object]) -> dict[str, object]:
        nonlocal last_calls
        last_calls += 1
        if last_calls == 1:
            first_last_started.set()
            await release.wait()
        return {"ok": True}

    store = MemoryRunStore()
    runner = WorkflowRunner(
        compiled,
        {"demo.first": first, "demo.last": last},
        run_store=store,
        clock=FrozenClock(0),
    )
    task = asyncio.create_task(runner.run({"needs": ["a", "b"]}, run_id="multi-node-map"))
    try:
        await asyncio.wait_for(first_last_started.wait(), timeout=2)
        running = project_run_progress(
            compiled,
            await store.load_run("multi-node-map"),
            await store.events("multi-node-map"),
        )
        group = running.job_groups[0]
        assert group.total == 2
        assert group.spawned == 1
        assert group.completed == 0
        assert group.failed == 0
        assert group.active == 1
        assert group.remaining == 2
    finally:
        release.set()
    result = await asyncio.wait_for(task, timeout=2)
    assert result.status == "completed"
    final = project_run_progress(
        compiled,
        await store.load_run("multi-node-map"),
        await store.events("multi-node-map"),
    )
    group = final.job_groups[0]
    assert group.spawned == 2
    assert group.completed == 2
    assert group.active == 0
    assert group.remaining == 0
    assert group.state == "completed"


def _nested_fork_flow(*, join_next: bool = True, direct_fork: bool = False) -> Any:
    join_node: dict[str, Any] = {"type": "join", "mode": "all"}
    if join_next:
        join_node["next"] = "after"
    nodes: dict[str, Any] = {
        "fanout": {
            "type": "map",
            "items": "$.needs",
            "child": "fork" if direct_fork else "gate",
            "concurrency": 1,
            "next": "done",
        },
        "fork": {
            "type": "fork",
            "branches": {"left": "left", "right": "right"},
            "join": "j",
        },
        "left": {"type": "task", "handler": "demo.ok"},
        "right": {"type": "task", "handler": "demo.ok"},
        "j": join_node,
        "done": {"type": "end", "status": "completed"},
    }
    if join_next:
        nodes["after"] = {"type": "task", "handler": "demo.ok"}
    if not direct_fork:
        nodes["gate"] = {
            "type": "decision",
            "evaluator": "expression",
            "condition": {"eq": [{"var": "$.input.flag"}, {"const": True}]},
            "routes": {"true": "fork", "false": "last"},
        }
        nodes["last"] = {"type": "task", "handler": "demo.ok"}
    return compile_runtime(
        nodes,
        name="nested_fork_map_child",
        entrypoint="fanout",
        limits={"max_steps": 80, "max_depth": 4, "timeout_seconds": 30},
        handlers=frozenset({"demo.ok"}),
    )


@pytest.mark.parametrize(
    ("label", "join_next", "direct_fork", "expected_completed"),
    [
        ("decision_to_fork_join_next", True, False, 1),
        ("decision_to_fork_terminal_join", False, False, None),
        ("direct_fork_join_next", True, True, 1),
    ],
)
async def test_nested_fork_map_child_counts_do_not_overcount(
    label: str, join_next: bool, direct_fork: bool, expected_completed: int | None
) -> None:
    compiled = _nested_fork_flow(join_next=join_next, direct_fork=direct_fork)

    async def ok(_payload: dict[str, object]) -> dict[str, object]:
        return {}

    store = MemoryRunStore()
    result = await WorkflowRunner(
        compiled,
        {"demo.ok": ok},
        run_store=store,
        clock=FrozenClock(0),
    ).run({"needs": [1], "flag": True}, run_id=f"nested-{label}")
    assert result.status == "completed"
    record = await store.load_run(f"nested-{label}")
    assert record is not None
    progress = project_run_progress(compiled, record, await store.events(f"nested-{label}"))
    outer = next(
        group for group in progress.job_groups if group.container_node_id == "fanout"
    )
    assert outer.total == 1
    assert outer.spawned == 1
    if expected_completed is None:
        assert outer.completed is None
        assert outer.unknown_reasons["completed"] == "map_child_completion_not_observable"
        assert outer.state == "completed"
    else:
        assert outer.completed == expected_completed
        assert outer.completed <= outer.spawned
        assert outer.failed == 0
        assert outer.remaining == 0
        assert outer.state == "completed"


async def test_fail_closed_stateful_resume_notifies_progress_sink() -> None:
    compiled = compile_runtime(
        {
            "materialize": {
                "type": "task",
                "handler": "demo.materialize",
                "next": "done",
            },
            "done": {"type": "end", "status": "completed"},
        },
        name="stateful_fail_closed",
        entrypoint="materialize",
        limits={"max_steps": 8, "max_depth": 2, "timeout_seconds": 30},
        handlers=frozenset({"demo.materialize"}),
    )
    store = MemoryRunStore()
    await store.record(
        RunRecord(
            run_id="stateful-fail-closed",
            definition_sha256=compiled.sha256,
            status="running",
            input={},
            output={},
            error=None,
            started_at_ms=0,
            updated_at_ms=0,
            finished_at_ms=None,
            last_seq=0,
        ),
        invocation=InvocationRecord(
            "inv-1", "materialize", True, {"ok": True}, None
        ),
    )
    snapshots: list[Any] = []

    async def rehydrate(_payload: dict[str, object]) -> dict[str, object]:
        return {"ok": True}

    async def must_not_run(_payload: dict[str, object]) -> dict[str, object]:
        raise AssertionError("stateful fail-closed resume must not dispatch")

    resumed = await WorkflowRunner(
        compiled,
        {"demo.materialize": must_not_run},
        resources=WorkflowResources(
            state_session=lambda run_id: f"session-{run_id}",
            stateful_nodes={
                "materialize": StatefulNodePolicy(rehydrate=rehydrate)
            },
            progress_sink=snapshots.append,
        ),
        run_store=store,
        clock=FrozenClock(0),
    ).resume("stateful-fail-closed")
    assert resumed.status == "failed"
    assert resumed.error is not None
    assert resumed.error["kind"] == "state_session"
    assert snapshots
    assert snapshots[-1].status == "failed"
    assert snapshots[-1].active_steps == ()
