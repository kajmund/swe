"""Generic, storage-neutral progress projection for SWE runs.

The schema and projection in this module are owned by SWE.  They are derived
only from the compiled SWD definition, the public ``RunRecord`` and the
public runtime event stream.  No host database, domain vocabulary or
workflow-specific handler is consulted.

``project_run_progress`` is the pure projection used for stored/restarted
runs.  ``WorkflowRunner.progress`` and the optional
``WorkflowResources.progress_sink`` use the same projection for live runs.
Fields that cannot be established truthfully are omitted as ``None`` and
listed in an ``unknown_reasons`` mapping: progress never guesses.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

from swe.definition import CompiledDefinition
from swe.run_store import RunRecord

RUN_PROGRESS_SCHEMA = "swe.run-progress.v1"

_TERMINAL_STATUSES = frozenset({"completed", "incomplete", "failed", "cancelled"})
_CONTAINER_TYPES = frozenset({"map", "fork"})
_TIMING_FIELDS = ("elapsed_ms", "remaining_ms", "inactivity_ms")


@dataclass(frozen=True)
class ProgressLineage:
    """Generic execution lineage carried by a runtime event or step."""

    branch_path: str
    fork_instance_id: str | None = None
    map_instance_id: str | None = None
    loop_epoch: int | None = None

    def to_json(self) -> dict[str, Any]:
        return {
            "branch_path": self.branch_path,
            "fork_instance_id": self.fork_instance_id,
            "map_instance_id": self.map_instance_id,
            "loop_epoch": self.loop_epoch,
        }


@dataclass(frozen=True)
class ProgressStep:
    """One active (scheduled or started) SWD node invocation."""

    node_id: str
    node_instance_id: str
    node_type: str | None
    handler: str | None
    state: str
    lineage: ProgressLineage | None = None

    def to_json(self) -> dict[str, Any]:
        return {
            "node_id": self.node_id,
            "node_instance_id": self.node_instance_id,
            "node_type": self.node_type,
            "handler": self.handler,
            "state": self.state,
            "lineage": None if self.lineage is None else self.lineage.to_json(),
        }


@dataclass(frozen=True)
class ProgressLatestActivity:
    """The latest runtime event observed for the run."""

    seq: int | None
    type: str
    node_id: str | None = None
    node_instance_id: str | None = None
    lineage: ProgressLineage | None = None

    def to_json(self) -> dict[str, Any]:
        return {
            "seq": self.seq,
            "type": self.type,
            "node_id": self.node_id,
            "node_instance_id": self.node_instance_id,
            "lineage": None if self.lineage is None else self.lineage.to_json(),
        }


@dataclass(frozen=True)
class ProgressJobGroup:
    """Observed job fan-out for one map or fork container instance."""

    container_node_id: str
    container_instance_id: str
    container_type: str
    child_node_id: str | None
    total: int | None
    spawned: int
    completed: int | None
    failed: int | None
    active: int | None
    remaining: int | None
    state: str
    unknown_reasons: Mapping[str, str] = field(default_factory=dict)

    def to_json(self) -> dict[str, Any]:
        return {
            "container_node_id": self.container_node_id,
            "container_instance_id": self.container_instance_id,
            "container_type": self.container_type,
            "child_node_id": self.child_node_id,
            "total": self.total,
            "spawned": self.spawned,
            "completed": self.completed,
            "failed": self.failed,
            "active": self.active,
            "remaining": self.remaining,
            "state": self.state,
            "unknown_reasons": dict(self.unknown_reasons),
        }


@dataclass(frozen=True)
class RunProgress:
    """One computed snapshot of generic SWE progress."""

    schema_version: str
    run_id: str
    definition_sha256: str
    definition_name: str | None
    status: str
    started_at_ms: int | None
    updated_at_ms: int | None
    finished_at_ms: int | None
    timeout_seconds: int | None
    deadline_at_ms: int | None
    observed_at_ms: int | None
    elapsed_ms: int | None
    remaining_ms: int | None
    inactivity_ms: int | None
    unknown_reasons: Mapping[str, str]
    active_steps: tuple[ProgressStep, ...]
    job_groups: tuple[ProgressJobGroup, ...]
    latest_activity: ProgressLatestActivity | None
    error: Mapping[str, Any] | None

    def to_json(self) -> dict[str, Any]:
        return {
            "schema_version": self.schema_version,
            "run_id": self.run_id,
            "definition_sha256": self.definition_sha256,
            "definition_name": self.definition_name,
            "status": self.status,
            "time": {
                "started_at_ms": self.started_at_ms,
                "updated_at_ms": self.updated_at_ms,
                "finished_at_ms": self.finished_at_ms,
                "timeout_seconds": self.timeout_seconds,
                "deadline_at_ms": self.deadline_at_ms,
                "observed_at_ms": self.observed_at_ms,
                "elapsed_ms": self.elapsed_ms,
                "remaining_ms": self.remaining_ms,
                "inactivity_ms": self.inactivity_ms,
            },
            "unknown_reasons": dict(self.unknown_reasons),
            "active_steps": [step.to_json() for step in self.active_steps],
            "job_groups": [group.to_json() for group in self.job_groups],
            "latest_activity": (
                None if self.latest_activity is None else self.latest_activity.to_json()
            ),
            "error": None if self.error is None else dict(self.error),
        }


def project_run_progress(
    compiled: CompiledDefinition,
    record: RunRecord,
    events: Sequence[Mapping[str, Any]],
    *,
    now_ms: int | None = None,
) -> RunProgress:
    """Project generic progress from public SWE records and events.

    ``now_ms`` is optional.  When supplied it must belong to the same host
    clock domain as ``record.started_at_ms`` and ``record.updated_at_ms``.
    When it is omitted, or is earlier than the stored transition, dynamic
    timing fields are ``None`` with an explicit reason.  Terminal elapsed time
    is read from the persisted run timestamps and does not require ``now_ms``.
    """

    if not isinstance(compiled, CompiledDefinition):
        raise TypeError("compiled must be a CompiledDefinition")
    if not isinstance(record, RunRecord):
        raise TypeError("record must be a RunRecord")
    if record.definition_sha256 != compiled.sha256:
        raise ValueError(
            "compiled definition does not match the run record definition_sha256"
        )
    if not isinstance(events, Sequence) or isinstance(events, (str, bytes)):
        raise TypeError("events must be a sequence of event mappings")

    ordered = _ordered_events(events)
    document = compiled.document
    nodes = document.get("nodes") if isinstance(document, Mapping) else {}
    nodes = nodes if isinstance(nodes, Mapping) else {}

    active, groups, latest = _reduce_events(nodes, ordered)
    status = str(record.status)
    timeout_seconds = _timeout_seconds(document)
    (
        deadline_at_ms,
        elapsed_ms,
        remaining_ms,
        inactivity_ms,
        observed_at_ms,
        timing_unknown,
    ) = _timing(record, status, timeout_seconds, now_ms)

    group_snapshots = tuple(
        _finish_group(group, status=status) for group in groups.values()
    )
    step_snapshots = tuple(
        _step_snapshot(step) for step in active.values()
    )
    return RunProgress(
        schema_version=RUN_PROGRESS_SCHEMA,
        run_id=record.run_id,
        definition_sha256=record.definition_sha256,
        definition_name=str(getattr(compiled, "name", "") or "") or None,
        status=status,
        started_at_ms=_int_or_none(record.started_at_ms),
        updated_at_ms=_int_or_none(record.updated_at_ms),
        finished_at_ms=_int_or_none(record.finished_at_ms),
        timeout_seconds=timeout_seconds,
        deadline_at_ms=deadline_at_ms,
        observed_at_ms=observed_at_ms,
        elapsed_ms=elapsed_ms,
        remaining_ms=remaining_ms,
        inactivity_ms=inactivity_ms,
        unknown_reasons=timing_unknown,
        active_steps=step_snapshots,
        job_groups=group_snapshots,
        latest_activity=latest,
        error=(
            None
            if record.error is None
            else dict(record.error)
            if isinstance(record.error, Mapping)
            else {"message": str(record.error)}
        ),
    )


def _ordered_events(events: Sequence[Mapping[str, Any]]) -> list[Mapping[str, Any]]:
    indexed: list[tuple[int, int, Mapping[str, Any]]] = []
    for position, event in enumerate(events):
        if not isinstance(event, Mapping):
            raise TypeError("events must contain mappings")
        seq = event.get("seq")
        key = seq if isinstance(seq, int) and not isinstance(seq, bool) else position
        indexed.append((key, position, event))
    indexed.sort(key=lambda item: (item[0], item[1]))
    return [item[2] for item in indexed]


def _timeout_seconds(document: Mapping[str, Any]) -> int | None:
    limits = document.get("limits")
    if not isinstance(limits, Mapping):
        return None
    value = limits.get("timeout_seconds")
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        return None
    return value


def _int_or_none(value: Any) -> int | None:
    if isinstance(value, bool) or not isinstance(value, int):
        return None
    return value


def _timing(
    record: RunRecord,
    status: str,
    timeout_seconds: int | None,
    now_ms: int | None,
) -> tuple[
    int | None,
    int | None,
    int | None,
    int | None,
    int | None,
    Mapping[str, str],
]:
    started = _int_or_none(record.started_at_ms)
    updated = _int_or_none(record.updated_at_ms)
    finished = _int_or_none(record.finished_at_ms)
    unknown: dict[str, str] = {}
    terminal = status in _TERMINAL_STATUSES
    deadline = (
        started + timeout_seconds * 1000
        if started is not None and timeout_seconds is not None
        else None
    )
    valid_timestamps = (
        started is not None
        and updated is not None
        and started >= 0
        and updated >= started
        and (not terminal or (finished is not None and finished >= started))
    )
    if not valid_timestamps:
        for field_name in _TIMING_FIELDS:
            unknown[field_name] = "invalid_run_timestamps"
        if timeout_seconds is None:
            unknown["deadline_at_ms"] = "timeout_unknown"
        return deadline, None, None, None, None, unknown
    assert started is not None and updated is not None
    if timeout_seconds is None:
        unknown["remaining_ms"] = "timeout_unknown"

    observed = _int_or_none(now_ms)
    if now_ms is not None and observed is None:
        for field_name in _TIMING_FIELDS:
            unknown.setdefault(field_name, "invalid_observation_clock")
        return deadline, None, None, None, None, unknown

    if observed is not None and (observed < started or observed < updated):
        for field_name in _TIMING_FIELDS:
            unknown[field_name] = "clock_domain_mismatch"
        return deadline, None, None, None, None, unknown

    if terminal:
        elapsed = finished - started if finished is not None else None
        if elapsed is None:
            unknown["elapsed_ms"] = "invalid_run_timestamps"
        unknown["remaining_ms"] = "run_terminal"
        unknown["inactivity_ms"] = "run_terminal"
        return deadline, elapsed, None, None, observed, unknown

    if observed is None:
        for field_name in _TIMING_FIELDS:
            if field_name == "remaining_ms" and timeout_seconds is None:
                continue
            unknown.setdefault(field_name, "observation_clock_unavailable")
        return deadline, None, None, None, None, unknown

    elapsed = observed - started
    remaining = max(deadline - observed, 0) if deadline is not None else None
    if deadline is None:
        unknown["remaining_ms"] = "timeout_unknown"
    inactivity = observed - updated
    return deadline, elapsed, remaining, inactivity, observed, unknown


def _lineage_from_event(event: Mapping[str, Any]) -> ProgressLineage | None:
    raw = event.get("lineage")
    if not isinstance(raw, Mapping):
        return None
    branch_path = raw.get("branch_path")
    if not isinstance(branch_path, str) or not branch_path:
        return None
    fork_id = raw.get("fork_instance_id")
    map_id = raw.get("map_instance_id")
    epoch = raw.get("loop_epoch")
    return ProgressLineage(
        branch_path=branch_path,
        fork_instance_id=fork_id if isinstance(fork_id, str) and fork_id else None,
        map_instance_id=map_id if isinstance(map_id, str) and map_id else None,
        loop_epoch=epoch if isinstance(epoch, int) and not isinstance(epoch, bool) else None,
    )


def _node_definition(nodes: Mapping[str, Any], node_id: Any) -> Mapping[str, Any]:
    if not isinstance(node_id, str):
        return {}
    node = nodes.get(node_id)
    return node if isinstance(node, Mapping) else {}


def _node_type(node_def: Mapping[str, Any]) -> str | None:
    value = node_def.get("type")
    return str(value) if isinstance(value, str) and value else None


def _handler(node_def: Mapping[str, Any]) -> str | None:
    node_type = _node_type(node_def)
    if node_type == "task":
        value = node_def.get("handler")
    elif node_type == "decision" and node_def.get("evaluator") == "provider":
        value = node_def.get("provider")
    else:
        value = node_def.get("handler") or node_def.get("provider")
    return str(value) if isinstance(value, str) and value else None


def _step_snapshot(step: dict[str, Any]) -> ProgressStep:
    return ProgressStep(
        node_id=str(step["node_id"]),
        node_instance_id=str(step["node_instance_id"]),
        node_type=step.get("node_type"),
        handler=step.get("handler"),
        state=str(step["state"]),
        lineage=step.get("lineage"),
    )


def _reduce_events(
    nodes: Mapping[str, Any],
    events: Sequence[Mapping[str, Any]],
) -> tuple[
    dict[str, dict[str, Any]],
    dict[tuple[str, str], dict[str, Any]],
    ProgressLatestActivity | None,
]:
    active: dict[str, dict[str, Any]] = {}
    groups: dict[tuple[str, str], dict[str, Any]] = {}
    latest: ProgressLatestActivity | None = None
    for event in events:
        event_type = event.get("type")
        if not isinstance(event_type, str) or not event_type:
            continue
        seq = _int_or_none(event.get("seq"))
        node_id = event.get("node_id")
        node_id = node_id if isinstance(node_id, str) and node_id else None
        instance_id = event.get("node_instance_id")
        instance_id = (
            instance_id if isinstance(instance_id, str) and instance_id else None
        )
        lineage = _lineage_from_event(event)
        latest = ProgressLatestActivity(
            seq=seq,
            type=event_type,
            node_id=node_id,
            node_instance_id=instance_id,
            lineage=lineage,
        )
        if event_type == "NodeScheduled" and instance_id is not None and node_id is not None:
            node_def = _node_definition(nodes, node_id)
            node_type = _node_type(node_def)
            if node_type in _CONTAINER_TYPES:
                _ensure_group(groups, nodes, node_id, instance_id, node_type, event)
            else:
                if instance_id not in active:
                    active[instance_id] = {
                        "node_id": node_id,
                        "node_instance_id": instance_id,
                        "node_type": node_type,
                        "handler": _handler(node_def),
                        "state": "scheduled",
                        "lineage": lineage,
                    }
        elif event_type in {"NodeStarted", "ProviderInvoked"}:
            if instance_id is not None and node_id is not None:
                node_def = _node_definition(nodes, node_id)
                node_type = _node_type(node_def)
                if node_type in _CONTAINER_TYPES:
                    continue
                step = active.get(instance_id)
                if step is None:
                    step = {
                        "node_id": node_id,
                        "node_instance_id": instance_id,
                        "node_type": node_type,
                        "handler": _handler(node_def),
                        "state": "started",
                        "lineage": lineage,
                    }
                    active[instance_id] = step
                else:
                    step["state"] = "started"
                    if step.get("node_type") is None:
                        step["node_type"] = node_type
                    if step.get("handler") is None:
                        step["handler"] = _handler(node_def)
        elif event_type in {"NodeCompleted", "NodeFailed"}:
            if instance_id is not None:
                active.pop(instance_id, None)
            if (
                node_id is not None
                and lineage is not None
                and lineage.map_instance_id is not None
            ):
                group = groups.get(("map", lineage.map_instance_id))
                if group is not None:
                    _count_map_job_outcome(
                        group,
                        node_id,
                        lineage,
                        completed=event_type == "NodeCompleted",
                    )
        elif event_type == "BranchSpawned":
            _record_branch_spawn(groups, nodes, node_id, lineage, event)
    return active, groups, latest


def _ensure_group(
    groups: dict[tuple[str, str], dict[str, Any]],
    nodes: Mapping[str, Any],
    container_node_id: str,
    container_instance_id: str,
    container_type: str,
    event: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    key = (container_type, container_instance_id)
    group = groups.get(key)
    if group is not None:
        return group
    node_def = _node_definition(nodes, container_node_id)
    child_node_id = node_def.get("child") if container_type == "map" else None
    child_node_id = child_node_id if isinstance(child_node_id, str) else None
    total: int | None = None
    unknown: dict[str, str] = {}
    if container_type == "fork":
        branches = node_def.get("branches")
        if isinstance(branches, Mapping):
            total = len(branches)
        else:
            unknown["total"] = "fork_branches_unknown"
    else:
        total = _payload_total(event) if event is not None else None
        if total is None:
            unknown["total"] = "map_total_not_recorded"
    group = {
        "container_node_id": container_node_id,
        "container_instance_id": container_instance_id,
        "container_type": container_type,
        "child_node_id": child_node_id,
        "total": total,
        "spawned_jobs": set(),
        "completed_jobs": set(),
        "failed_jobs": set(),
        "unknown": unknown,
        "map_total_conflict": False,
    }
    groups[key] = group
    _annotate_group_completability(group, nodes)
    return group


def _annotate_group_completability(
    group: dict[str, Any], nodes: Mapping[str, Any]
) -> None:
    if group["container_type"] != "map":
        group["unknown"]["completed"] = "fork_branch_completion_not_observable"
        return
    child_id = group.get("child_node_id")
    child_def = _node_definition(nodes, child_id)
    child_type = _node_type(child_def)
    if child_id and child_type == "task" and not child_def.get("next"):
        return
    for field_name in ("completed", "failed", "active", "remaining"):
        group["unknown"][field_name] = "map_child_completion_not_observable"


def _payload_total(event: Mapping[str, Any] | None) -> int | None:
    if event is None:
        return None
    payload = event.get("payload")
    if not isinstance(payload, Mapping):
        return None
    value = payload.get("total")
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        return None
    return value


def _record_branch_spawn(
    groups: dict[tuple[str, str], dict[str, Any]],
    nodes: Mapping[str, Any],
    container_node_id: str | None,
    lineage: ProgressLineage | None,
    event: Mapping[str, Any],
) -> None:
    if container_node_id is None:
        return
    node_def = _node_definition(nodes, container_node_id)
    container_type = _node_type(node_def)
    if container_type not in _CONTAINER_TYPES:
        return
    if lineage is None:
        return
    container_instance_id = (
        lineage.map_instance_id
        if container_type == "map"
        else lineage.fork_instance_id
    )
    if container_instance_id is None:
        return
    group = _ensure_group(
        groups,
        nodes,
        container_node_id,
        container_instance_id,
        container_type,
        event if container_type == "map" else None,
    )
    job_key = lineage.branch_path
    if group["container_type"] == "fork":
        payload = event.get("payload")
        branch = payload.get("branch") if isinstance(payload, Mapping) else None
        if isinstance(branch, str) and branch:
            job_key = f"{job_key}:{branch}"
    group["spawned_jobs"].add(job_key)
    total = _payload_total(event)
    if (
        total is not None
        and group["container_type"] == "map"
        and total != group["total"]
    ):
        if group["total"] is None:
            group["total"] = total
            group["unknown"].pop("total", None)
        else:
            group["map_total_conflict"] = True
            group["unknown"]["total"] = "conflicting_map_total"
            group["total"] = None


def _count_map_job_outcome(
    group: dict[str, Any],
    node_id: str,
    lineage: ProgressLineage,
    *,
    completed: bool,
) -> None:
    if group["container_type"] != "map":
        return
    if group.get("child_node_id") != node_id:
        return
    if any(
        reason == "map_child_completion_not_observable"
        for reason in group["unknown"].values()
    ):
        return
    key = lineage.branch_path
    if key in group["completed_jobs"] or key in group["failed_jobs"]:
        return
    if completed:
        group["completed_jobs"].add(key)
    else:
        group["failed_jobs"].add(key)


def _finish_group(group: dict[str, Any], *, status: str) -> ProgressJobGroup:
    unknown = dict(group["unknown"])
    spawned = len(group["spawned_jobs"])
    total = group["total"]
    container_type = group["container_type"]
    completed: int | None
    failed: int | None
    active: int | None
    remaining: int | None
    if container_type == "map" and not any(
        reason == "map_child_completion_not_observable" for reason in unknown.values()
    ):
        completed = len(group["completed_jobs"])
        failed = len(group["failed_jobs"])
        active = max(spawned - completed - failed, 0)
        if total is not None:
            remaining = max(total - completed - failed, 0)
            unknown.pop("remaining", None)
        else:
            remaining = None
            unknown.setdefault("remaining", "total_unknown")
    else:
        completed = None
        failed = None
        active = None
        remaining = None
        unknown.setdefault("completed", "completion_not_observable")
        unknown.setdefault("failed", "completion_not_observable")
        unknown.setdefault("active", "completion_not_observable")
        unknown.setdefault("remaining", "completion_not_observable")
    if total is None:
        unknown.setdefault("total", "total_unknown")
        unknown.setdefault("remaining", "total_unknown")
    if (
        container_type == "map"
        and total is not None
        and completed is not None
        and failed is not None
        and completed + failed >= total
    ):
        state = "completed"
    elif container_type == "map" and total is not None and spawned > total:
        state = "unknown"
        unknown["spawned"] = "spawned_exceeds_total"
    elif container_type == "map" and completed is not None:
        state = "running"
    else:
        state = "unknown" if total is None and spawned == 0 else "running"
    return ProgressJobGroup(
        container_node_id=str(group["container_node_id"]),
        container_instance_id=str(group["container_instance_id"]),
        container_type=container_type,
        child_node_id=group.get("child_node_id"),
        total=total,
        spawned=spawned,
        completed=completed,
        failed=failed,
        active=active,
        remaining=remaining,
        state=state,
        unknown_reasons=unknown,
    )


__all__ = [
    "RUN_PROGRESS_SCHEMA",
    "ProgressJobGroup",
    "ProgressLatestActivity",
    "ProgressLineage",
    "ProgressStep",
    "RunProgress",
    "project_run_progress",
]
