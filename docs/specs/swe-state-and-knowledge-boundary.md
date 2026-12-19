# Host state and knowledge boundary

**Status:** normative contract for every SWE embedding host and host-supplied
store. This contract adds no storage backend, schema, operation, or service.

## Purpose and scope

SWE executes workflows, journals run state, and exposes generic graph
operations. It does not own a database or a knowledge model. This contract
defines the boundary between host-owned operational state and persistent
reusable knowledge so a host cannot turn a convenient run store into a second,
parallel knowledge store.

Terms used in this contract:

- **Operational state** is execution and recovery data for one run or for the
  service that schedules it: run records, runtime events, invocation replay
  records, checkpoints, effect journals, cost and budget settlement records,
  identity/ownership/audit/idempotency records, and temporary run-local
  working results or audit copies.
- **Persistent reusable knowledge** is any durable record a later run may
  retrieve or reuse as knowledge, including facts, evidence, source identity
  and versions, relations, provenance, verified conclusions, reusable
  questions, and TextUnits or other materialized knowledge records.
- **Host store** is any host-supplied persistence behind a SWE protocol, such
  as a `RunStore`, `ArtifactStore`, or host-owned database or file store.
  SQLite is one possible host store, not a SWE-owned storage layer.
- **Authoritative graph store** is the host's graph backend accessed through
  SWE public graph operations (`graph.publish_records.v1`, `graph.read.v1`,
  `graph.read_edges.v1`, graph state operations, textunit operations, graph
  search/index operations, and their versioned successors). OverGraph and
  Traverse are example host graph backends; SWE core imports neither.

## Normative rules

1. **SWE owns no knowledge storage.** SWE defines execution, replay, journal,
   budget, and generic graph-operation contracts. The embedding host owns
   every concrete store, schema, backend, and migration. This contract does
   not add a database or storage service to SWE.
2. **Operational state may use any host store.** A host MAY keep run records,
   events, invocation records, replay checkpoints, effect journals,
   cost/budget reconciliation records, idempotency/ownership/audit records,
   and run-local temporary results or audit snapshots in SQLite or another
   host store.
3. **Persistent reusable knowledge MUST have its authoritative source in the
   graph store through SWE public graph operations.** A host store MUST NOT
   be the authoritative knowledge store, the only content store for reusable
   knowledge, or a cross-run knowledge retrieval index. Cross-run reuse of
   knowledge MUST go through graph operations and graph references, never
   SQL queries, table scans, or host-store discovery.
4. **A graph reference does not make a host store authoritative.** A graph
   node containing only a digest, key, or reference to reusable knowledge
   whose authoritative content exists only in a host store (including an
   `ArtifactStore` backed by SQLite or files) is not sufficient to satisfy
   rule 3. When a payload is reusable knowledge, the authoritative
   representation MUST be in the graph store. Host artifact bytes MAY remain
   as run-local implementation data or an immutable transfer/audit copy only
   when they are not the authoritative source for cross-run knowledge.
5. **Run-local snapshots and audit copies are permitted.** A `RunStore` and
   `ArtifactStore` may persist per-run checkpoints, replay records, and audit
   snapshots, including knowledge-shaped node outputs, provided they remain
   scoped to the run (or an immutable snapshot of it) and are never used as
   the cross-run knowledge source. `RunStore.load_run`, `replay_results`,
   `events`, and journal APIs are per-run recovery/audit interfaces, not
   cross-run knowledge retrieval.
6. **Artifact stores are opaque technical stores.** `ArtifactStore`
   (`put_if_absent`/`get`) supplies immutable bytes for graph state artifact
   operations and run-local snapshots. A reference contains no path or URL;
   `get` receives only an exact digest. The store is host-owned and is not an
   implicit fallback or an alternate knowledge graph. Operations using state
   artifacts remain generic, but the host remains bound by rules 3 and 4
   whenever artifact content is reusable knowledge.
7. **Graph operations stay generic.** SWE public graph operations and
   `GraphBoundary` contracts remain backend-neutral and domain-neutral; host
   bindings stay outside SWE core. No new parallel knowledge storage or
   retrieval layer is introduced to work around a host persistence gap.
8. **No compatibility promise for non-compliant host stores.** This contract
   does not preserve an existing host cache or schema as a supported
   knowledge store. Migration or retirement of a non-compliant host store is
   a host-owned, separately reviewed change. Existing data MUST NOT be deleted
   merely because a host store falls outside this boundary.
9. **Conformance is the host's responsibility.** SWE tests prove SWE protocol
   and operation semantics; they do not prove that a host store satisfies
   this boundary. A host claiming compliance must be able to name its
   authoritative graph path and show that no reusable knowledge is read or
   reused across runs from a non-graph store.
10. **TextUnits are persistent only in the graph store.** The authoritative
    TextUnit record, including raw unit text/quote bytes, structure,
    relations, and other unit properties, MUST live in the graph store
    accessed through SWE public graph operations (`graph.publish_records.v1`,
    `graph.read.v1`, `graph.read_edges.v1`, `graph.apply_records.v1`, the
    `textunit.*` family, and their successors). A host `RunStore` effect journal (every
    `run_id`, including the shared TextUnitStore key
    `textunit:graph_operation`), `ArtifactStore`, event log, invocation
    record, or cache MUST NOT persist serialized TextUnit payloads, task
    bodies, quotes, or unit bytes as a reusable knowledge source. Only
    run-state, explicit graph references/IDs/hashes/locators/counts/receipts,
    and temporary run-local working results that are not a parallel TextUnit
    store are permitted. TextUnitStore journals only compact operational
    metadata (`swe.textunit.receipt.v1`). Its ledger key is not scoped to the
    caller's workflow `run_id`; host hygiene MUST scan every journal
    `run_id`. Replay and rehydration MUST read the already-open injected
    `GraphBoundary` working graph. TextUnit lookup uses kind `TextUnit` and
    property `unit_id`; a durable working-graph node id may differ from
    `unit_id`. Replay MUST verify identity fields, `quote_present`,
    `relation_targets`, and `properties_digest` (including assess) and MUST
    fail closed on a missing, unopened, non-unique, digest-mismatched, or
    malformed/partial receipt; a missing digest or truncated field is not a
    skipped check. They MUST NOT reconstruct TextUnit content from the host
    journal, MUST NOT re-run the original mutation, and MUST NOT fall back
    to artifacts. TextUnitStore does not talk to OverGraph; the host refills
    the working graph from the authoritative store before replay/query/assess.
    Process-local working memory on a live `TextUnitStore` is not a
    persistence path. SWE adds no parallel TextUnit storage layer and no new
    operation for this invariant.
11. **Generic graph-operation journals remain host-owned.**
    `GraphOperationRunner` records `"value": value.to_json()` on the result
    event. `graph.read.v1` results include full node properties.
    `graph.read_edges.v1` results include full edge properties only in an
    ephemeral `MemoryOperationJournal` and in the caller-facing
    `OperationResult.value` / `OperationResult.events`. Those caller
    objects are RAM-only and MUST NOT be persisted by the host. A durable
    `RunStoreOperationJournal` is classified without I/O and is never read
    or written on any `graph.read_edges.v1` path (auth/graph denials keep
    their typed errors and write no durable receipt; an authorized call
    raises `OperationJournalError` before the adapter). The public
    `OperationEventSink` is the only persistence path and receives a
    receipt/count only, never edge payloads. Hosts that read TextUnit
    content MUST use an ephemeral journal (the in-process
    `MemoryOperationJournal`) for `graph.read.v1` as well and MUST keep the
    outer SWD node result compact (ids/hash/count/receipt).
    `graph.map_candidates.v1` journals candidate/node ids only.
    `graph.publish_records.v1` journals a bounded receipt.
    `graph.persist_state.v2` / restore / import write opaque graph snapshots
    to a host `ArtifactStore`; those operations stay generic, but a host
    MUST NOT use them as the authoritative TextUnit store or as a resume
    fallback.

## Relationship to existing SWE contracts

- [`swe-runtime.md`](swe-runtime.md) owns runtime execution, persistence
  protocols, recovery, cancellation, and workflow limits.
- [`swe-graph-state-artifacts.md`](swe-graph-state-artifacts.md) owns durable
  graph state artifacts and the host `ArtifactStore` reference contract.
- [`swe-graph-publish-records.md`](swe-graph-publish-records.md) owns atomic
  generic record publication.
- [`../architecture/textunit-operations.md`](../architecture/textunit-operations.md)
  owns the generic TextUnit execution seam; this contract governs where
  reusable TextUnit knowledge is authoritative.
- [`swe-budget-runtime.md`](swe-budget-runtime.md) owns runtime budget
  reservation and settlement.

Where those documents describe mechanics, this contract defines which data
may be operational state and which data must have an authoritative graph
source. They are complementary, not alternate storage layers.
