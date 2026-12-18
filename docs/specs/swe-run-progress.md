# SWE generic run progress

**Status:** implemented public contract, `swe.run-progress.v1` (2026-12-18).
**Scope:** generic, storage-neutral progress for any SWE workflow run.

## Ownership

SWE owns the progress schema, projection, timing rules and playback semantics.
The projection depends only on:

- the compiled SWD definition (`CompiledDefinition.document` and `sha256`);
- the public `RunRecord` written by the runtime/host `RunStore`;
- the public runtime event list (`RunEvent` mappings).

It never reads a host database, workflow output, prompt, provider payload or
domain vocabulary. A host maps generic node ids/steps to its own phases and
presents them; it does not recompute or guess progress.

There is no new storage layer, cache, database or required `RunStore` method.
The existing `RunStore.record` transition boundary and event stream remain the
single source. `MemoryRunStore` and every existing durable store work
unchanged.

## Public API

- `swe.progress.RUN_PROGRESS_SCHEMA = "swe.run-progress.v1"`
- `swe.progress.project_run_progress(compiled, record, events, *, now_ms=None)
  -> RunProgress`: pure projection for stored, restarted or inspected runs.
  `events` is the public `RunStore.events(run_id)` list.
- `WorkflowRunner.progress(run_id) -> RunProgress | None`: live snapshot for a
  run currently active in that runner; `None` when no such active run exists.
- `WorkflowResources.progress_sink`: optional sync or async observer callback
  receiving `RunProgress` after every persisted/observed runtime transition
  (including the initial and terminal transition). The callback is
  observational; an exception it raises is ignored and never changes run
  status, routing, completion or replay. It is not a persistence contract.
- `RunProgress.to_json()` returns the JSON-compatible schema below.

`RunProgress` and its component dataclasses are exported from `swe` as well as
`swe.progress`.

## Schema

```json
{
  "schema_version": "swe.run-progress.v1",
  "run_id": "run-123",
  "definition_sha256": "…",
  "definition_name": "…",
  "status": "running",
  "time": {
    "started_at_ms": 1000,
    "updated_at_ms": 1000,
    "finished_at_ms": null,
    "timeout_seconds": 1800,
    "deadline_at_ms": 1801000,
    "observed_at_ms": 2500,
    "elapsed_ms": 1500,
    "remaining_ms": 1798500,
    "inactivity_ms": 1500
  },
  "unknown_reasons": {},
  "active_steps": [
    {
      "node_id": "work",
      "node_instance_id": "…",
      "node_type": "task",
      "handler": "demo.work",
      "state": "started",
      "lineage": {
        "branch_path": "…",
        "fork_instance_id": null,
        "map_instance_id": null,
        "loop_epoch": 0
      }
    }
  ],
  "job_groups": [
    {
      "container_node_id": "fanout",
      "container_instance_id": "…",
      "container_type": "map",
      "child_node_id": "run_need",
      "total": 3,
      "spawned": 2,
      "completed": 0,
      "failed": 0,
      "active": 2,
      "remaining": 3,
      "state": "running",
      "unknown_reasons": {}
    }
  ],
  "latest_activity": {
    "seq": 2,
    "type": "NodeStarted",
    "node_id": "work",
    "node_instance_id": "…",
    "lineage": {}
  },
  "error": null
}
```

### Active steps

A step is an SWD node invocation currently scheduled or started, derived from
`NodeScheduled` (`state: scheduled`) and `NodeStarted` / `ProviderInvoked`
(`state: started`). `NodeCompleted` and `NodeFailed` remove that instance.
Map and fork container nodes are represented as `job_groups`, not active
steps. `node_type` and `handler`/`provider` come from the compiled definition.
Unknown event kinds are ignored for structural fields; the latest event is
still reported.

### Job groups

A group represents one observed `map` or `fork` container instance. It is
created from the container's `NodeScheduled` event or its first
`BranchSpawned` event. Runtime `BranchSpawned` events include the generic
`total` count (`items.len()` for maps, `branches.len()` for forks); older
event streams without `total` yield `total: null` and
`unknown_reasons.total = "total_not_recorded"` (or `"map_total_not_recorded"`
when no branch was observed).

Counts never guess:

- `spawned` is the number of distinct observed `BranchSpawned` jobs.
- For a map whose `child` is a terminal `task` (no `next`), job completion and
  failure are counted from child `NodeCompleted` / `NodeFailed` events carrying
  the container's `map_instance_id`; `completed`, `failed`, `active` and
  `remaining` are then actual integers.
- For a map child that can execute more than one node, or for fork branches,
  branch-completion events are not part of the public event vocabulary. Those
  fields are `null` with an explicit reason such as
  `map_child_completion_not_observable` or
  `fork_branch_completion_not_observable`; `spawned` and known `total` remain
  available.
- `active = max(spawned - completed - failed, 0)`;
  `remaining = max(total - completed - failed, 0)` when total is known.
- Conflicting recorded totals yield `total: null` and
  `unknown_reasons.total = "conflicting_map_total"`.
- `state` is `completed` only when a map's known total has all jobs
  completed/failed; otherwise it is `running` or `unknown` as applicable.

No derived percentage, phase name or domain label is produced by SWE.

### Latest activity and error

`latest_activity` is the event with the greatest `seq` (or last event when
`seq` is missing): `seq`, `type`, `node_id`, `node_instance_id`, optional
lineage. Per-event wall-clock timestamps do not exist in the runtime event
stream, so no timestamp is invented for an event. `error` is the persisted
`RunRecord.error` mapping (or `None`); it is not derived from prose.

### Time and clock domain

All stored timestamps use the host-supplied runtime clock passed to the
machine (`WorkflowClock` by default). `timeout_seconds` comes from
`definition.limits.timeout_seconds`; `deadline_at_ms = started_at_ms +
timeout_seconds * 1000`.

`now_ms` is optional and, when supplied, MUST belong to the same host clock
domain as the stored run timestamps.

- Running run, consistent `now_ms`: `elapsed_ms = now_ms - started_at_ms`,
  `remaining_ms = max(deadline_at_ms - now_ms, 0)`,
  `inactivity_ms = now_ms - updated_at_ms`, `observed_at_ms = now_ms`.
- Running run, `now_ms` omitted: `elapsed_ms`, `remaining_ms` and
  `inactivity_ms` are `null`; reasons are `observation_clock_unavailable`
  (or `timeout_unknown` when the definition has no timeout).
- `now_ms` earlier than `started_at_ms` or `updated_at_ms`: dynamic timing is
  `null` with `clock_domain_mismatch`; the rest of the snapshot is still
  returned. A caller that cannot prove the clock domain must pass `now_ms=None`
  rather than guessing.
- Terminal run (`completed`, `incomplete`, `failed`, `cancelled`):
  `elapsed_ms = finished_at_ms - started_at_ms` when the persisted timestamps
  are valid; `remaining_ms` and `inactivity_ms` are `null` with reason
  `run_terminal` (not applicable after termination). Terminal elapsed does not
  require `now_ms`.
- Malformed/inconsistent persisted timestamps yield `null` timing fields with
  `invalid_run_timestamps`.

`unknown_reasons` maps each unknown/unavailable timing field name to a stable
machine-readable reason. A `null` value in the schema is never silently
interpreted as zero.

## Runtime lifecycle and restart

The runtime computes the projection after every transition (the same boundary
where `RunStore.record` persists the new `RunRecord` and events), invokes
`progress_sink` when configured, and keeps the live snapshot available through
`WorkflowRunner.progress(run_id)`. It does not poll or create a background
task.

For a persisted run, or after a process restart, a host loads `RunRecord` and
events through its existing `RunStore` public methods and calls
`project_run_progress` with the matching compiled definition. Structural
progress, counts, latest activity, error and status remain available. Dynamic
timing uses the explicit `now_ms` rule above; if the host cannot establish the
same clock domain, it passes `now_ms=None` and receives explicit unknown
reasons.

## Non-goals

The contract is not a UI, notification service, storage format, domain phase
mapper, cost ledger or trace replacement. It exposes no provider prompts or
handler outputs. Detailed event inspection remains the existing runtime event
stream; a host may present both separately.
