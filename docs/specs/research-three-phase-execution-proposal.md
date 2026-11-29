# SWE execution contract proposal: three-phase Research investigations

**Status:** Joint architecture proposal; no runtime or frozen-contract change made.  
**Date:** 2026-11-29  
**Companion:** [Research three-phase architecture](https://github.com/kajmund/research/pull/200) in `kajmund/Research`.  
**Normative constraints:** [SWE runtime](../specs/swe-runtime.md), [SWD 1.1](../specs/swe-swd-1.1.md), [budget runtime](../specs/swe-budget-runtime.md), [Research/SWE boundary](https://github.com/kajmund/research/blob/main/docs/architecture/swe-research-execution-boundary.md).

## Why SWE must change together with Research

The proposed Research flow is **collect candidate material → map a discovery graph → perform semantic evidence review**. Research defines the meaning of the three phases, source policies, graph schemas, source admissibility and final answer policy. SWE is responsible for making them *observable, reproducible and safely executable*. Merely documenting a new Research stage while hiding graph and web calls in existing handlers would breach the shared boundary.

Not every capability requires changing the Rust kernel. First use existing SWD tasks, maps, decisions, fork/join, invocation handles, journal, replay/resume and runtime budget. Introduce generic SWE functionality only when a tested gap is demonstrated and version it without modifying frozen SWD 1.0 contracts.

## Ownership of required changes

| Capability | SWE responsibility | Research responsibility |
|---|---|---|
| Phase transitions | Explicit, traceable operation sequencing; snapshots bound to invocation IDs | Meaning of collection, map and review completion; failure/insufficiency policy |
| Collection | Bounded concurrent source operations, error handling, cancellation, journal | Source adapters, queries, candidate extraction, provenance |
| Snapshot boundary | Persist/replay immutable snapshot identity and digest in operation I/O | Canonical candidate manifest, source IDs/version/locators, access scope |
| Traverse mapping | Register a **generic graph-analysis operation** and backend adapter, resource limits and trace | Discovery projection schema, graph relation meaning, algorithm selection and ranking |
| Tavily/web bridge | Independently authorized/metered source-search operations; replay identity | Discovery-only web policy, query design, URLs/hashes, source eligibility |
| Laya screening | Optional batch map, bounded concurrency, CPU/GPU resource ceiling, observable results | Screening semantics, domain calibration, non-pruning guardrails |
| Jev escalation | Explicit provider decision and paid invocation(s), ledger accounting | What warrants escalation, support/contradiction/insufficiency and citation rules |
| Feedback loop | Bounded second collection round via existing workflow decisions / loop epochs | Decide when more evidence is needed, version new snapshot and map |
| Persistence | All runtime graph effects dispatched from active SWE operations | OverGraph fact/provenance policy and validity |

**All** Research-initiated reads/writes to OverGraph, and all Traverse projection construction/queries, must run through an active SWE workflow operation. Never add a direct fallback from a Research controller. SWE core must remain backend- and domain-neutral; a neutral backend binding or host handler can implement the graph I/O.

## Versioned operation proposals

The following are **candidate handler names**, not assertions of existing deployed APIs:

- `research.collect_candidates.v1`: `{question_id, need_ids, source_policy_version, auth_scope, prior_snapshot_id?}` → immutable candidate manifest and explicit collection completeness.
- `research.freeze_snapshot.v1`: manifest → `{snapshot_id, digest, provenance_index, incomplete_reasons}`; pure or idempotent handling as appropriate.
- `graph.map_candidates.v1`: `{snapshot_id, digest, mapping_policy_version, backend, auth_scope, limits}` → `{map_id, map_digest, ranked_candidate_ids, hypotheses, diagnostics}`; Traverse may be a host backend, not an authority for truth.
- `research.discover_web_hints.v1`: `{map_id, question_id, query_policy, auth_scope}` → bounded `DISCOVERY_ONLY` hints with source identity, observation time and hash. Never an automatic P8 admission.
- `research.screen_candidates.v1`: bounded batch with checkpoint/model identity and calibration metadata → Laya observations; low scores must not unilaterally discard decisive candidates.
- `research.review_evidence.v1`: candidate IDs and source locators → Jev/source-grounded verdicts that still pass Research admission and need-relevance.
- `research.propose_next_round.v1`: pure policy decision; SWE authorizes or declines the next bounded collection round.

These interfaces need separate schemas, effect/delivery classification and tests before implementation. For a fixed candidate list, SWD 1.1 `ready` maps or `swe.microtasks` may suffice; dynamic item admission is **not** supported by SWD 1.1. A second investigation round should be a separately observable iteration, not mutation of a compiled SWD graph.

## Runtime contracts to preserve

1. **Authorization and scope.** Every graph/web operation carries auth scope, source policy version and invocation identity. Reused projections must be invalidated when source versions or access change.
2. **Budget and resources.** Independent paid web/Jev calls get independent SWE-visible decisions, reservations and settlements under the existing ledger. Local Laya may be *zero provider charge* yet still consumes bounded compute and must not bypass concurrency, deadline or cancellation.
3. **Replay/resume.** A confirmed collection result, map digest, web hint and assessment must replay without silently repeating expensive effects. A charged-but-unconfirmed call follows existing reconciliation/fail-closed rules.
4. **Provenance and admission.** Discovery graph edges are hypotheses, not P8 evidence. Source approval does not propagate through Tavily links. Synthesis never cites discovery hints as independent support.
5. **Aborted/partial work.** Missing data, truncation, source outages or a failed map produce explicit incomplete/failure outcomes; never silently conclude absence.
6. **Observability.** A trace must identify SWD node, run/invocation, input snapshot and output digest, dispatch decision, backend/model version, elapsed time, resource use and cost.
7. **No domain leakage.** SWE executes generic operations; Research defines evidence relevance and permitted source semantics. Legal ontology is not inserted into the SWE kernel.

## Integration slices across both repositories

| Slice | SWE deliverable | Research deliverable | Gate |
|---|---|---|---|
| 0. Contract & offline fixture | Agree operation signatures and trace requirements | Frozen candidate snapshot and independent gold evidence | Both sides review identical schemas |
| 1. Graph mapping | Pluggable graph analysis through active operation and journal | Traverse projection + mapping diagnostics | Replay identity, no direct graph bypass |
| 2. Discovery web | Authorized, metered, replayable optional web operation | Tavily hints + strict discovery-only semantics | Zero evidence laundering; negative controls |
| 3. Fast review | Bounded Laya batch + selective Jev dispatch | Calibration, relevance, source anchoring | Preserve decisive evidence and correct citations |
| 4. Feedback | Bounded SWD iteration using existing primitives | Source-gap and next-round proposals | Fresh snapshot digest, no hidden scheduler |
| 5. End-to-end A/B | Cost, concurrency and trace instrumentation | Same frozen question/candidates and scoring | CompleteEvidence not degraded; measurable marginal gain |

Do not create a large new milestone or disturb frozen M0–M5. Implement a *prepared-only* adapter first if necessary and describe it as such until an active SWD node and trace prove integration.

## Explicit acceptance evidence

- The exact active workflow and reachable nodes, not just registered handlers.
- Successful and denied graph dispatch traces, including failure of SWE availability with **no** fallback I/O.
- Frozen snapshot → mapping → review chain with stable hashes and restart/replay.
- Tavily hints never admitted directly, even when connecting two otherwise trusted sources.
- Laya false-negative evaluation against decisive counterevidence across relevant domains.
- Cost/latency/RAM/concurrency measurements on identical replayable candidates against the existing Research workflow.
- Existing local full CI and independent DeepSeek harness review receipts required by `AGENTS.md` in each repository before merge.

**Decision sought:** Treat this as one cross-repo architectural initiative with **two owned deliverables**. SWE changes the observable execution and resource contracts; Research changes investigation semantics and policy. Neither repository should claim integration from documentation alone.
