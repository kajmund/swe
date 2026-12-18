"""Generic SWE progress projection: live, persisted, unknown and failure paths."""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

pytest.importorskip("swe_native")

from swe.progress import RUN_PROGRESS_SCHEMA, project_run_progress
from swe.run_store import MemoryRunStore, RunRecord, WorkflowResources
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
