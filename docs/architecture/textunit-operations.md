# TextUnit operations — the SWE-owned execution seam (design for review)

Status: **design, for review; normative direction on merge.** Owner decision
(Erik, 2026-12-09, L-1166). Design owner: t2z0. Implementation owner: t1st.
No implementation lands from this document; the operation family, schemas and
gate are reviewed first.

## 0. Decision this document serves

Long-document work follows:

> full originals → lossless structural **TextUnits** (stable locators / version
> / hash + relations) → **Traverse working memory** (via SWE/OverGraph, before
> evidence review) → **SWE map/microtasks** (Laya/JEV) → verification / admission.

SWE owns execution mechanics: bounded fan-out, concurrency, budget, journal,
replay, cancellation. Research/OverGraph owns the TextUnit schema, structural
segmentation, provenance, ranking, reader choice and admission. **No reader owns
a chunker, scheduler or ledger.**

## 1. Boundary

- SWE does **not** define a TextUnit type, legal structure, relevance, ranking,
  admission, or a reader chain. The existing contracts already place the
  knowledge model, document ingest and TextUnits outside `swe-core`
  (`docs/swe-standalone/06-extraction-plan.md:90`,
  `docs/swe-standalone/04-public-contracts.md:238/254/274`).
- SWE carries a TextUnit as an **opaque, source-neutral record** and enforces
  only mechanical properties: shape, exact byte/span/hash binding, coverage,
  bounded pages, authorization, budget, journal and replay.
- The execution envelope is the existing graph operation envelope
  (`python/swe/graph_operation.py:51-53, 498`): versioned operation id, input
  validation, capability check, host budget, durable journal mark before
  adapter I/O, exact result and ordered events, replay without redispatch.
- The graph backend is `swe.graph_boundary.GraphBoundary`
  (`python/swe/graph_boundary.py:500-531`); Traverse and OverGraph stay host
  adapters. This module imports neither.
- The source-neutral span primitives already exist:
  `swe.usdi.span_projection` (`SpanRef`, `TimeRange`, `TimedSpan`,
  `verify_document`, `verify_unit_coverage`).

## 2. The TextUnit record (opaque to SWE)

A unit is a JSON-like record. SWE validates only the fields marked
*mechanical*; the rest are Research/OverGraph data.

```json
{
  "unit_id": "…",                         // mechanical: non-empty, stable
  "document": {
    "source_uri": "…",                    // mechanical
    "version": "…",                       // mechanical
    "content_sha256": "…64 hex…",         // mechanical (raw preserved bytes)
    "normalization_version": "…"          // mechanical, e.g. WHITESPACE_COLLAPSE_V1
  },
  "span": {
    "locator": "chars:START-END",         // mechanical; normalized coverage space
    "raw_locator": "chars:START-END",     // mechanical; raw admitted bytes
    "raw_text_sha256": "…64 hex…",        // mechanical; hash over raw unit text
    "coverage_sha256": "…64 hex…",        // mechanical; hash over normalized unit text
    "quote": "optional exact raw text"    // mechanical when present
  },
  "structure": {
    "kind": "heading|paragraph|sentence|segment|cue",  // Research vocabulary
    "parent_id": "…", "ordinal": 0,
    "path": ["…"], "parser_version": "…"
  },
  "relations": [
    {"type": "…", "target_unit_id": "…", "properties": {}}
  ],
  "properties": {}
}
```

Mechanical checks: `unit_id` unique within the materialization; both locators
parse as `chars:start-end`; `raw_text_sha256` and `coverage_sha256` are 64
lowercase hex; when `quote` is present `sha256(quote) == raw_text_sha256` and
the raw locator re-slices the preserved bytes (`raw[start:end] == quote`); a
relation target is a unit id in the same materialization or an explicitly
external id; `content_sha256` is 64 lowercase hex.

**Durable identity vs materialization scope.** `unit_id` is unique within one
materialization. The durable identity that survives re-materialization is the
tuple (`source_uri`, `document.version`, `content_sha256`,
`normalization_version`, `parser_version`, `raw_locator`, `raw_text_sha256`).
A deterministic segmenter for that tuple must reproduce the same unit ids;
otherwise `unit_id` is explicitly materialization-scoped and the tuple is the
identity. The durable tuple is a **pure function of the segmenter**
(`segmenter_id`, `parser_version`) and the document version/bytes: the same
inputs reproduce the same tuple and ids. No cross-version or
cross-coordinate-space reuse.

**Coordinate space (pinned).** `raw_locator` is the canonical evidence locator:
character offsets over the **preserved original** bytes. Leaf units cover the
normalized original text for coverage/completeness in a separate normalized
coordinate space; `coverage_sha256` hashes the normalized unit text. The two
spaces are never conflated, and the normalization version is carried
separately.
Evidence identity and admission bind to the **raw** preserved bytes:
`raw_text_sha256`/`quote` hash the raw unit text, and `raw_locator` must
re-slice the admitted raw bytes. A `normalization_version` change — like a
`parser_version` or document version change — invalidates unit identity and
requires re-assessment; locators are never reused across versions or
coordinate spaces. (Research primitives: `normalize_evidence_text`,
`NORMALIZATION_KEY`, `RAW_TEXT_KEY`, `bound_raw_text_coordinates`.)

**Coverage.** Sibling units at one structural level must tile the original with
no gaps and no overlaps, or the materialization must carry a typed exclusion
(e.g. `excluded_front_matter`) with the exact range. A materialization result
returns the union coverage, identical to the existing
`CoverageRange`/`PassageCoverageTrace` discipline on the Research side.

## 3. Operation family (v1)

All four use the `graph.map_candidates.v1` envelope: versioned id, validated
inputs, capability preflight, budget reserve/settle, journal mark before I/O,
ordered events, replay, cancellation, bounded pages.

### 3.1 `textunit.materialize.v1`

Inputs: the preserved-original document reference (`source_uri`, `version`,
`content_sha256`, `normalization_version` / coordinate space), a declared pure
segmenter (`segmenter_id`, `parser_version`) **or** a precomputed unit stream,
and a page/cursor bound.

Behavior: verify the original bytes hash; run the declared segmenter (pure, no
I/O, Research/OverGraph-owned) or accept the precomputed stream; run the
mechanical checks and coverage check for each page; journal a compact receipt;
write units through the injected `GraphBoundary` (a run-local working graph
such as Traverse — not a host `ArtifactStore` and not OverGraph; SWE core
does not import OverGraph). The host publishes authoritative TextUnits with
`graph.publish_records.v1` and, on resume, refills the working graph with
`graph.read.v1` plus `graph.apply_records.v1` **before** TextUnitStore
replay/query/assess. Live query/assess and TextUnit replay look up units by
kind `TextUnit` and property `unit_id`; the working-graph node id MAY be a
durable host key and MUST NOT be required to equal `unit_id`. Duplicate
`unit_id` matches fail closed. Return unit ids and the coverage report. A
failed check is a typed operation error; nothing partial is written as if
complete.

### 3.2 `textunit.query.v1`

Inputs: document reference, unit ids or a locator range, relation types, limit,
cursor. Returns the matching unit records and relation edges. Query only; no
traversal. Capability: `query`.

### 3.3 `textunit.traverse.v1`

Inputs: start unit ids, edge types, direction, depth, limit, cursor. Returns
reached unit ids, edges and an opaque cursor. Discovery only: a reached unit is
a hint, never evidence.

Capability: requires the boundary to advertise `traverse` (and `paths` /
`subgraph` only if used). **`swe.traverse_host` advertises only
query/mutate/pagination/snapshot (`python/swe/traverse_host.py:10-12`), so this
operation fails closed today.** Two admissible resolutions for the implementation
review: extend the Traverse adapter with the traversal capability, or
materialize relation edges and query them explicitly through `textunit.query.v1`
/ the generic boundary. A missing capability raises a typed
`UnsupportedCapabilityError`; it never returns an empty result.

### 3.4 `textunit.assess.v1`

The map/microtask envelope. One task item per materialized unit (or a view of
it). The item is **self-sufficient**: a handler receives everything it needs
without re-reading the run.

```json
{
  "unit_id": "…",                       // materialized unit assessed (parent when a view is present)
  "source_uri": "…", "document_version": "…", "content_sha256": "…64 hex…",
  "normalization_version": "…", "parser_version": "…",
  "raw_locator": "chars:S-E", "raw_text_sha256": "…64 hex…",
  "coverage_sha256": "…64 hex…", "structure_path": ["…"],
  "relations": [{"type": "…", "target_unit_id": "…"}],
  "view": {
    "covered_unit_ids": ["…"],
    "complete": false,
    "uncovered_ranges": [{"locator": "chars:S2-E2", "reason": "…"}]
  }
}
```

- `view` is present only when the model-input bound is smaller than the unit.
  `unit_id` stays the **materialized unit** (the parent); `covered_unit_ids`
  names the child units actually assessed; `complete` plus `uncovered_ranges`
  (each with a typed reason) make coverage explicit. A bounded view is never
  presented as a unit and never as a silent prefix. The model-input bound is an
  **opaque Research parameter**, not a SWE constant (never a 16k unit id).
  `covered_unit_ids` and `uncovered_ranges` are **canonically ordered** (sorted
  by `unit_id` / `raw_locator`) so replay hashes are deterministic;
  `complete=false` requires a non-empty `uncovered_ranges`, and
  `complete=true` requires it empty. The typed-reason vocabulary is
  Research-owned.
- The SWE task dispatches a Research-provided assess handler (the reader chain:
  Laya/JEV/etc.) inside the SWE run; SWE does not choose readers, thresholds,
  aggregation or admission.
- **Result echo** (recorded in the journal and returned per item): `unit_id`,
  `source_uri`, `document_version`, `content_sha256`, `normalization_version`,
  `raw_locator`, `raw_text_sha256`, view coverage
  (`covered_unit_ids`/`complete`/`uncovered_ranges`), outcome
  (`SUPPORTS`/`CONTRADICTS`/`INSUFFICIENT`/abstention), confidence, reason and
  provider identity.
- Journal before the provider call; budget reserve/settle; typed outcomes
  travel as data; replay returns the recorded outcome without redispatch.
- Fan-out uses `swe.microtasks` (static DAG → homogeneous task layers,
  `a490b31`); no per-item routing and no second scheduler.

## 4. Ordering invariant (the gate defines it)

For one run:

1. `textunit.materialize.v1` journal entry exists for each assessed document
   version/content hash.
2. `textunit.traverse.v1` (or an explicit typed "traverse not required for this
   need") journal entry precedes the first assessment of that need.
3. Every `textunit.assess.v1` input names a unit id that exists in the
   materialization for the same `document.version` + `content_sha256`; when a
   view is present, every `covered_unit_id` is a materialized unit for that same
   version + hash, and the view is complete or its gaps carry typed reasons.
4. Assess iterates materialized units/views, never reader windows: a bounded
   view names its covered units; otherwise the assessment input is the complete
   unit.
5. The run ledger contains every materialize/traverse/assess entry with budget
   reserve/settle; replay does not redispatch.

## 5. Gate specification — `textunit_pipeline_check`

Report-only first, then `--strict`; reuse the `provider_boundary_check` /
`overgraph_boundary` scaffolding (file collection, allowlist, report/strict,
stale-entry failure).

Static checks (Research tree):

- No module imports a Traverse or OverGraph client outside a declared SWE
  operation; the temporary reader (PR #282) is an allowlisted deviation with a
  removal condition.
- No new reader-owned chunker/scheduler/ledger names; known mechanisms
  (`ordinary_reader.READER_MAX_PASSAGE_CHARS`,
  `ordinary_live_reader._reader_windows`,
  `proposition_extract.select_*_passages`) stay allowlisted until the
  replacement lands. The PR #282 allowlist entry carries a **machine-checkable
  retirement condition**: `remove_when` = `textunit_pipeline_check --strict`
  passes with the entry absent **and** fixtures A+B pass. Strict mode fails a
  stale entry when the replacement trace (`textunit.materialize.v1` reachable in
  the active SWD) is present, so retirement cannot be forgotten.
- The `textunit.*` operation ids appear only in the SWE-side implementation and
  the Research dispatcher, not in a second client.

Trace checks (run artifact):

- Above ordering invariant holds.
- No assessment input is shorter than its source unit range without a
  `view.covered_locator` or a typed uncovered reason.
- Ledger entries exist for materialize/traverse/assess; cost is reserved and
  settled.
- Unsupported capability produced a typed error, not an empty result.

## 6. Ledger and replay

- Reuse `RunStoreOperationJournal` under a `textunit_operation` namespace, as
  `graph.map_candidates.v1` uses `graph_operation`; never mix with the runtime
  journal v1 vocabulary.
- Record compact operational metadata only: operation id/version, input hash,
  auth scope, budget reserve/settle, unit ids, document version + content
  hash, locators, property/path digests, counts, receipt kind
  `swe.textunit.receipt.v1`, provider identity for assess, cancellation.
  The host journal MUST NOT contain TextUnit properties, assess task bodies,
  quotes, or unit bytes. Those remain in the graph store.
- The TextUnitStore ledger key is the shared namespace `textunit:graph_operation`
  (`RunStoreOperationJournal` with run id `textunit`). It is **not** scoped to
  the caller's workflow `run_id`. A host SQLite `effect_journal` that stores
  many runs in one file therefore has one TextUnit ledger row for the process;
  hygiene MUST scan every `effect_journal.run_id`, not only the current run.
- Replay does not redispatch mutate, reserve, settle, or provider calls.
  When the recorded receipt names units or paths, replay rehydrates from the
  already-open injected `GraphBoundary` working graph. TextUnit receipts are
  resolved by kind `TextUnit` and property `unit_id` (not `node_id == unit_id`)
  and fail closed on a missing or non-unique match. Replay verifies every
  applicable identity field, `quote_present`, `relation_targets`, and
  `properties_digest` (including `textunit.assess.v1`), plus path
  `node_digests` length and every edge `properties_digest`. A missing, empty,
  or truncated receipt field is a mismatch, not a skipped check. Replay
  fail-closes if the graph is unopened, missing, digest-mismatched, or the
  receipt is malformed. It MUST NOT reconstruct TextUnit content from the
  journal payload. TextUnitStore does not talk to OverGraph; the host MUST
  refill the working graph from the authoritative graph store before
  replay/query/assess. An empty materialization (no units,
  `document_length == 0`) may replay from the compact receipt without opening
  a graph. For stateful backends with `state_session_required`, `TextUnitStore`
  resolves the backend session marker before journal/budget/effect, scopes its
  journal and budget identities to the verified session, detects session
  changes during an effect as pending/unknown, and refuses new-session work
  while an old-session unresolved hold exists (see
  [execution sessions](../specs/swe-execution-session.md)).
- See the host [state and knowledge boundary](../specs/swe-state-and-knowledge-boundary.md)
  for the invariant that TextUnits are persistent only in the graph store.

## 7. Non-goals

- No TextUnit type, legal parser or structural vocabulary in `swe-core`.
- No second scheduler, queue or spend ledger.
- No reader-owned chunking; no implicit truncation.
- No admission or trust promotion in any `textunit.*` operation.
- No new runtime: the existing `WorkflowRunner`, `RuntimeBudget`, `RunStore`,
  `GraphBoundary` and microtasks are the substrate.

## 8. Open decisions (owner / Research)

1. JEV wire change for unit identity: locator-only encoding in the existing
   `source.locator`, or an explicit unit block plus a prompt-identity version
   bump (Research).
2. Unit granularity and minimum schema: structural (heading/paragraph/sentence)
   vs semantic; relation vocabulary (Research).
3. Typed-reason naming: keep `window_uncovered` through the interim gate or
   introduce a unit-specific reason (Research).
4. Whether Traverse-before-assessment is mandatory for every need or only
   long/multi-unit sources (owner). **Owner must resolve this before the gate
   runs in `--strict`.** Default until then: every long-document need has
   either a `textunit.traverse.v1` entry or a typed "traverse not required"
   exception; long/multi-unit sources require traverse.
5. Parity-fixture ownership and the exact retirement condition for PR #282
   (t1yw/t2j7).
6. SWE-specific: extend the Traverse adapter vs materialize-edges-and-query;
   segmenter registration mechanism; the TextUnit store binding (OverGraph
   adapter outside `swe-core`); one materialize operation vs
   materialize + append pages.
7. Coordinate space is **pinned for design**: normalized leaf coverage +
   raw-byte evidence identity/admission, with normalization version and both
   locators on every unit. Remaining implementation choice: how the
   raw↔normalized mapping is carried (explicit map vs recomputation from the
   pinned normalization).

## 9. Review and implementation order

1. Design review of this document: t1st, t1yw/t2dc, t2ft, owner; t2z0 resolves
   comments.
2. SWE implementation PR: operation schemas, envelope reuse, capability
   declarations, offline fixtures; tests for the ordering and fail-closed
   behavior.
3. Research adapter: materialize/assess handlers, dispatch, and the
   `textunit_pipeline_check` gate.
4. Gold-fixture verification (t2j7 HD/DV; 36 § + two DV unit locators; one typed
   abstention) and, only with explicit owner authorization, one bounded live
   diagnostic.
5. Only then does the PR #282 interim windowed reader retire. No parallel
   long-document implementation before that.
