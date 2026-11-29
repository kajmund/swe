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

## Experimental adapter-memory operations (Doc-to-LoRA, 2026-11-29)

**Companion:** [Research PR #200](https://github.com/kajmund/research/pull/200), section "Experimental Doc-to-LoRA adapter memory and asymmetric review". This is a cross-repository *design proposal only*; no claim that an adapter backend is currently available or that SWD wire contracts need changing.

### Responsibility split

- **Research:** decides which original-document/TextUnit cluster is useful, source trust and scope, which claims to ask about, semantics of `HAS_SUPPORT?` and `HAS_CONTRADICTION?`, Laya/Jev escalation and final P8/citation policy.
- **SWE:** executes authorized adapter generation, cache lookup, loading, selection, switching, optional parallel evaluation, resource limits, cancellation and replay through explicitly reachable nodes; metering covers local compute even when no paid provider charge occurs.
- **Host model adapter:** implements concrete hypernetwork/model-family-specific LoRA loading and composition without pushing those mechanics into SWE's generic Rust kernel.
- **OverGraph/Traverse:** remain behind active SWE operations. Traverse may propose cluster IDs; adapter-generated assertions cannot be persisted as verified OverGraph facts without independent source review.

### Candidate operation interfaces (version these before implementation)

| Operation | Input | Output / audit |
|---|---|---|
| `adapter.generate.v1` | immutable source snapshot/cluster digest, authorized TextUnit references, generator checkpoint and policy version, limits | artifact digest, compatibility manifest, generation time and compute cost |
| `adapter.resolve.v1` | artifact/version, base-model digest, auth scope | compatible hit/miss/rejected with reason and immutable registry identity |
| `adapter.load.v1` | artifact ID, base model, memory budget and worker scope | load handle, resident RAM/VRAM, latency and evict/release lifecycle |
| `adapter.select.v1` | question/cluster candidate IDs, routing policy and compatible manifests | selected ordered IDs and auditable deterministic decision inputs |
| `adapter.evaluate.v1` | selected handle(s), claim and source scope, `HAS_SUPPORT?`/`HAS_CONTRADICTION?` task | `YES`/`NO`/`UNKNOWN`, calibration, source candidates, trace; **screening only** |
| `adapter.compose.v1` | compatible adapter manifests and explicit experimental method | merged artifact or unsupported/error, quality-experiment identity |
| `adapter.release.v1` | owned handles | release/eviction receipt, no cross-run or cross-tenant leakage |

These are versioned *candidate handler contracts*, not installed APIs. Before expanding the SWE core, implement them as host-provided handlers using existing SWD task/map/decision semantics. Local parallel evaluation may use existing map/microtasks, bounded by CPU/GPU/VRAM quotas. Unsupported simultaneous adapter activation must fail explicitly or fall back only through an **authorized workflow branch** (e.g. sequential/parallel isolated workers), never a hidden composition attempt.

### Execution and safety contract

1. **Pinned compatibility:** source snapshot/version/hash, authorization scope, hypernetwork digest, base model digest, target modules/rank/composition mode, artifact hash and policy version all participate in cache identity. Model mismatch fails closed.
2. **Sensitive knowledge isolation:** generated LoRA weights can encode confidential content. Artifact access, RAM/VRAM residency, storage, export, cleanup and audit follow original-source authorization and deletion/invalidation. Prevent cross-tenant reuse and ensure expired adapters cannot be selected on a stale cache key.
3. **Replay and paid effects:** record generation and loading outcomes with stable invocation IDs, task effects, checkpoint versions and artifact digests. Avoid re-generating confirmed artifacts during resume; handle unknown charged-but-unconfirmed effects according to existing journal/ledger rules.
4. **Resource cost:** distinguish provider USD, local GPU/CPU time, RAM/VRAM occupancy, loading/switching latency and storage; `$0 marginal API price` does not mean unlimited concurrent work. Bound retries, fan-out, resident adapters and cumulative generation work.
5. **Evidence boundary:** adapter verdicts are review-assistance, not evidence admission. A negative `HAS_SUPPORT?` is not a claim that the corpus disproves a proposition, and negative screening cannot alone prune decisive source passages. Jev and source-anchored validation remain explicit authorized operations.
6. **No surprise composition:** rank concatenation and latent-space merging require explicit compatibility and independent quality tests; treating a combined adapter as lossless corpus storage is prohibited.
7. **No new generic scheduler:** leverage SWE map, resource budgets, timeout/cancellation, journal and replay rather than Research-origin orchestration.
8. **Observability:** emit generator time, adapter cache hits, selection IDs, load/switch latency, peak resident memory, inference time, false-negative and abstention scoring references, downstream Jev calls and cost per source-verified answer.

### Minimal demonstration and acceptance

Start with a frozen synthetic 100–500 TextUnit fixture. Compare source-retrieval-only, single selected adapter, adapter plus source snippets, multiple selected/parallel adapters, and a separately opt-in composition test. Include mixed supports/contradicts, missing facts, changed source versions and two-tenant authorization controls.

**Cross-repo acceptance:** Research supplies independently reviewed gold answers and citation locators; SWE proves each adapter operation is reachable from an active SWD node, with dispatch/denial, budget, cancellation, journal/replay and no direct backend bypass. Report failure modes and per-arm accuracy, critical false negatives, CompleteEvidence, p95 latency and total cost including generation. Do not promote a model-memory shortcut if it increases unsupported claims or loses decisive contradictory evidence.

Any frozen contract change requires its own versioned decision and compatibility tests, separate from these documentation PRs.
