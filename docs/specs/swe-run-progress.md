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
For any terminal `RunRecord.status` (`completed`, `incomplete`, `failed`,
`cancelled`) `active_steps` is empty: a terminal run has no active execution,
including cancelled sibling invocations that never emitted a per-node event.
Unknown event kinds are ignored for structural fields; the latest event is
still reported.

### Job groups

A group represents one observed `map` or `fork` container instance. It is
created from the container's `NodeScheduled` event or its first
`BranchSpawned` event. Runtime `BranchSpawned` events include the generic
`total` count (`items.len()` for maps, `branches.len()` for forks). For maps
the recorded event total is used; for forks `total` is derived from the
compiled definition's branch map (and the event total is used only if it fills
a previously unknown total). A fork without a usable branch map reports
`total: null` with `unknown_reasons.total = "fork_branches_unknown"`.

Counts never guess:

- `spawned` is the number of distinct observed `BranchSpawned` jobs.
- For a map whose child graph has an observable completion path (every
  decision route and fork branch completes, fork branches resume through
  `join.next`, and the job's own branch path reaches a terminal task — a task
  with no `next`), a job completes when its own-branch terminal task emits
  `NodeCompleted` and no other invocation remains active in that
  `(map_instance_id, branch_path)` job; `NodeFailed` in the job's own branch
  path counts the job as failed. Terminal tasks inside a nested fork branch
  have nested `branch_path` values and are never counted as extra outer jobs.
  `completed`, `failed`, `active` and `remaining` are then actual integers.
- For a fork, or a map child graph whose completion requires a join without a
  terminal task (or another path with no observable own-branch terminal task),
  completion is not part of the public event vocabulary. Those fields are
  `null` with the explicit reason `fork_branch_completion_not_observable` or
  `map_child_completion_not_observable`; `spawned` and a known `total` remain
  available.
- `active = max(spawned - completed - failed, 0)`;
  `remaining = max(total - completed - failed, 0)` when total is known. For a
  terminal run `active` is `0` whenever the field is known (no active work),
  including cancelled siblings that have no per-node terminal event.
- `total` is `null` in these cases, with the stated reason:
  - `map_total_not_recorded`: the map group was created from `NodeScheduled`
    and no branch has yet been observed (including a zero-item map);
  - `total_not_recorded`: a map `BranchSpawned` event was observed without a
    `total` field (older event stream);
  - `conflicting_map_total`: recorded map totals disagree. This state is
    sticky: a later event never repopulates `total`;
  - `fork_branches_unknown`: the definition has no fork branch map.
  When `total` is `null`, `remaining` is also `null` with the same reason.
- `state` precedence: `completed` when a map's known total has every job
  completed and none failed; otherwise on a terminal run `state` is the
  terminal `RunRecord.status` (`failed`, `cancelled`, `incomplete`, or
  `completed`) — so a terminal unobservable, conflicted or zero-item group can
  carry the terminal status while its counts remain `null`; otherwise `state`
  is `running` or `unknown` as applicable.

No derived percentage, phase name or domain label is produced by SWE.

### Latest activity and error

`latest_activity` is the event with the greatest `seq`; events missing `seq`
are ordered after all sequenced events in their input order, so an unsequenced
tail is not moved before earlier numbered events. It carries `seq`, `type`,
`node_id`, `node_instance_id`, and optional lineage (root lineage is preserved
with `branch_path: ""`). Per-event wall-clock timestamps do not exist in the
runtime event stream, so no timestamp is invented for an event. `error` is the
persisted `RunRecord.error` mapping (or `None`); it is not derived from prose.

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
  require `now_ms` and is preserved even if a supplied `now_ms` is invalid or
  belongs to another clock domain; in that case `observed_at_ms` is `null` with
  `unknown_reasons.observed_at_ms` (`clock_domain_mismatch` or
  `invalid_observation_clock`).
- Malformed/inconsistent persisted timestamps yield `null` timing fields with
  `invalid_run_timestamps`.
- `timeout_seconds` missing/invalid yields `deadline_at_ms: null` and
  `remaining_ms: null` with reason `timeout_unknown` (unless terminal, where
  `run_terminal` applies).

`unknown_reasons` maps each unknown/unavailable timing field name to a stable
machine-readable reason. A `null` value in the schema is never silently
interpreted as zero.

## Runtime lifecycle and restart

The runtime computes the projection after every transition (the same boundary
where `RunStore.record` persists the new `RunRecord` and events), invokes
`progress_sink` when configured, and keeps the live snapshot available through
`WorkflowRunner.progress(run_id)`. It does not poll or create a background
task. Fail-closed resume paths that persist a terminal failed record also
notify `progress_sink` with that record and the stored events.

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
