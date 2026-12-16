# Native BM25 fulltext index operations (`graph.index_ensure.v1`, `graph.index_write.v1`, `graph.index_search.v1`)

**Status:** implemented generic SWE operations over a backend-native fulltext
index. SWE owns execution, validation, budget, journal and replay; the host
adapter owns the native index engine; Research owns query construction, scope
choice, candidate verification, raw-text rehydration and evidence admission.

Normative context: [SWE runtime](swe-runtime.md),
[SWE runtime budget](swe-budget-runtime.md),
[TextUnit operations](../architecture/textunit-operations.md),
[swe-graph-apply-records.md](swe-graph-apply-records.md), and the
SWE–Research execution boundary (Research owns evidence; SWE owns dispatch,
budget, journal and replay). This contract adds no search engine, ranking
heuristic, vector search, hybrid search or second ledger/store.

## 1. Native binding and scope before top-k

The pinned native binding is Traverse 0.9.2. Measured native facts:

- `CREATE FULLTEXT INDEX <name> FOR (n:<Label>) ON EACH [n.<property>] OPTIONS
  { indexConfig: {`fulltext.analyzer`: '<analyzer>'} }` and
  `CALL db.awaitIndexes()` create a native BM25 fulltext index; `SHOW INDEXES`
  reports `name`, `type`, `labelsOrTypes`, `properties` (it does **not** report
  the analyzer/indexConfig).
- `CALL db.index.fulltext.queryNodes($index_name, $query, $limit) YIELD node,
  score` returns BM25 hits. There is no native snippet/highlight function and
  no Swedish analyzer; accepted analyzers are `standard`, `simple`, `english`,
  `keyword`, `whitespace`. The analyzers are native and do **not** perform
  Unicode NFC/NFD normalization: a document stored with NFD text matches an NFD
  query but not an NFC query under `standard` (and vice versa). SWE does not
  rewrite document text or queries; query/text normalization consistency is
  Research-owned, and an empty bounded result must never be mistaken for
  absence.
- Fulltext indexes are per database + label + property, not per SWE graph
  property (`__swe_graph`). A `WHERE` after `YIELD` is applied **after**
  top-k: a global top-k followed by an in-scope post-filter can return an empty
  hit list even when an in-scope match exists.
- Traverse 0.9.2 does not index labels that are added to a node after its
  creation in an existing fulltext index.

**Scope is enforced before top-k.** Each bound `(graph_id, scope, source
version/hash, analyzer, property)` gets a deterministic lossless definition
digest and derived names:

- `definition_digest = lossless_sha256({format, definition_version, graph_id,
  scope, source_uri, document_version, content_sha256, analyzer, property})`
- index name `swe_fts_<definition_digest>`
- internal scope label `SweFts_<definition_digest>`
- fixed stored property `searchable_text` (public input/output field is `text`)

Every searchable document node is written inside the SWE graph namespace
(`__swe_graph = graph_id`) with the scope label as its label and
`searchable_text` as the indexed property. The native fulltext index is created
on `(scope_label, searchable_text)`. Top-k is therefore computed only over
documents in that scope; no in-scope predicate is applied after top-k. Scope
labels include the graph id hash, so another SWE graph in the same Traverse
database uses a different label and index. The regression test proves an
in-scope match is returned at `limit=1` even when another scope of the same
graph and the same-named scope of another graph hold stronger BM25 distractors
that would occupy a global top-k and post-filter to an empty result.

All returned hits are still verified against the open graph id, the bound scope
label, the deterministic document node id, the definition digest, source
binding, stored property set and text hash. A hit that violates these checks is
an integrity error, never silently filtered out.

## 2. Operations

All three operations use `OperationEnvelope`, `GraphOperationRunner`,
`RunStoreOperationJournal`/`MemoryOperationJournal` and `RuntimeBudget`. Input
identity and digests for these operations are lossless (NFC/NFD and CRLF/LF
variants remain distinct). Every string input must be valid UTF-8 text (lone
surrogates fail with `OperationInputError` before dispatch). Each result is
bounded metadata only.

Required capabilities:

- `fulltext_index` on every operation (new `GraphCapabilities.fulltext_index`,
  default `False` and excluded from `GraphCapabilities.full()` so the in-memory
  reference adapter never claims a native BM25 engine).
- Ensure and write additionally require `query`, `pagination`, `mutate`.
- Search requires `query`, `pagination`.
- When the adapter supports `private_run_backend`, ensure and write verify the
  managed grant before `started` and hold the existing exclusive owner-write
  guard across preflight, DDL/mutation and readback; the adapter's own
  `create_fulltext_index`/`drop_fulltext_index` also acquire the reentrant
  managed owner-write guard for direct adapter callers. Search verifies a
  claimed grant. There is no Python BM25 fallback and no adapter without
  `fulltext_index` is called.

**Product bounds (enforced on inputs and result deserialization):**

- documents per write batch: 1..1000;
- searchable text per document: 1..100000 characters;
- total document text per write batch: at most 1000000 characters;
- query: 1..10000 characters;
- search limit: 1..100 (default 10);
- metadata strings: `graph_id` <= 1024, `scope` <= 256, `record_id` <= 256,
  `source_uri` <= 2048, `document_version` <= 256, `raw_locator` <= 128
  characters (plus `chars:START-END` forward-span syntax);
- accepted native search readback: at most 500000 characters of hit properties
  across the bounded hit set; exceeding it fails closed with
  `OperationLimitError` (adapter/boundary enforce the same cap).

### 2.1 `graph.index_ensure.v1`

Inputs (`IndexEnsureInputs`): `graph_id`, `scope`, `source_uri`,
`document_version`, `content_sha256` (64 lowercase hex), optional `analyzer`
(default `standard`, one of `standard|simple|english|keyword|whitespace`).
Unknown/invalid/oversized fields, malformed digest, empty text, invalid UTF-8
or unsupported analyzer fail with `OperationInputError` before dispatch.

One active definition exists per `(graph_id, scope)` (descriptor node id
`"swe_idx_meta_" + lossless_sha256({kind:"meta", graph_id, scope})`, kind
`SweGraphIndex`). Descriptor properties bind `format="swe.bm25_index"`,
`definition_version=1`, `graph_id`, `scope`, source fields, `analyzer`,
`property="searchable_text"`, `definition_digest`, `index_name`,
`scope_label`, `generation`. Descriptor reads validate every field type,
length, UTF-8 validity and digest/derived-name consistency; tampered or
malformed descriptors fail `OperationIndexIntegrityError`.

Behavior:

- No descriptor and no native index: write descriptor `generation=1` via the
  owner write guard, then create the native index, await, verify `FULLTEXT` on
  the bound label/property, status `created`.
- Matching descriptor and matching native index: idempotent no-op, status
  `existing`, same generation.
- Matching descriptor and missing native index (for example after restoring a
  graph snapshot into a fresh backend): **persist the incremented descriptor
  generation first**, then recreate the native index from the graph's
  already-restored nodes only, status `rebuilt`. Because the generation is
  committed before DDL, an interrupted rebuild (descriptor bump succeeded but
  native creation failed) leaves the old generation refused; a later ensure
  bumps again and rebuilds, and searches expecting the old generation fail
  closed.
- No descriptor but an orphan native index with the same name, label and
  property: drop the orphan, write descriptor `generation=1`, then recreate the
  native index with the declared analyzer, status `rebuilt`. If the orphan name
  has a different definition, fail closed with `OperationIndexConflictError`
  before mutation/DDL.
- Descriptor whose definition differs (analyzer/source/scope/digest) fails
  `OperationIndexConflictError`; matching descriptor with a native index on a
  different label/property/type fails `OperationIndexMismatchError` without
  overwriting.
- Native DDL or descriptor mutation/readback failure raises
  `OperationIndexMutationError`; the runner records no result marker, leaves
  the budget hold pending for host reconciliation, and retry of the same
  journal key fails closed.

Output (`IndexEnsureResult`): `graph_id`, `scope`, `source_uri`,
`document_version`, `content_sha256`, `analyzer`, `property`, `index_name`,
`scope_label`, `definition_version`, `definition_digest`, `generation`,
`status` (`created|existing|rebuilt`).

### 2.2 `graph.index_write.v1`

Inputs (`IndexWriteInputs`): `graph_id`, `scope`, `definition_digest`,
`generation`, and a bounded non-empty `documents` batch. Each document
(`IndexDocument`) has exactly:

- `record_id`: non-empty UTF-8 caller identity (for example a TextUnit unit
  id), at most 256 characters,
- `text`: non-empty UTF-8 searchable text, at most 100000 characters; stored as
  the node's `searchable_text` property,
- `source_uri` (<= 2048), `document_version` (<= 256), `content_sha256`,
- `raw_locator`: `chars:START-END` non-empty forward raw-byte span, at most 128
  characters,
- `raw_text_sha256`, `text_sha256`: 64 lowercase hex; `text_sha256` must equal
  `sha256(text.encode("utf-8"))`.

Duplicate `record_id` in one batch, excess aggregate text, invalid UTF-8 or any
missing/invalid field fails `OperationInputError` before dispatch. Before any
mutation the operation verifies the scope descriptor, matching
`definition_digest`/`generation`, matching native index definition, and that
every document's `source_uri`/`document_version`/`content_sha256` matches the
descriptor's bound source version/hash (wrong version/source fails
`OperationIndexMismatchError`).

Each document is stored as a normal graph node with deterministic node id
`"swe_ftdoc_" + lossless_sha256({kind:"doc", graph_id, definition_digest,
record_id})`, the single scope label, and properties `record_id`,
`searchable_text`, `text_sha256`, `source_uri`, `document_version`,
`content_sha256`, `raw_locator`, `raw_text_sha256`,
`index_definition_digest`. New nodes are created with their labels at creation
time so the native fulltext index observes them.

Write semantics are append-only and exact:

- identical existing document node: counted as existing, not rewritten;
- same node id/record with different text, hash or binding: fail closed with
  `OperationIndexConflictError` before mutation;
- new documents: mutate nodes, verify applied count, read back and compare the
  exact node records, and re-inspect the native index. Any mutation or readback
  failure is `OperationIndexMutationError` (pending hold, no result marker).

Output (`IndexWriteResult`): bounded counts only — `graph_id`, `scope`,
`definition_digest`, `generation`, `document_count`, `inserted_count`,
`existing_count`, `applied`. No document text is echoed.

### 2.3 `graph.index_search.v1`

Inputs (`IndexSearchInputs`): `graph_id`, `scope`, `source_uri`,
`document_version`, `content_sha256`, `definition_digest`, `generation`,
`query` (non-empty UTF-8, at most 10000 characters), optional `limit` (1..100,
default 10). Invalid/oversized/non-UTF-8 inputs fail `OperationInputError`
before dispatch.

The operation resolves and validates the descriptor, requires the expected
source version/hash, definition digest and generation (mismatch or missing
descriptor fails `OperationIndexMismatchError`), verifies the native index
exists with exactly the bound label/property/type (missing or changed index
fails `OperationIndexMismatchError`), then calls native
`db.index.fulltext.queryNodes(index_name, query, limit)` with parameters. SWE
does not parse, rewrite or re-rank the query; native BM25 scores are returned.
No exhaustive scan or vector/hybrid path exists. Native readback above the
bounded payload cap fails closed with `OperationLimitError`.

Every native hit is verified before it may appear in the result:

- hit graph id equals the input `graph_id`; labels contain the bound scope
  label; `node_id` equals the deterministic document node id for the record;
- stored properties are exactly the bound document fields; every field is a
  non-empty, bounded, valid UTF-8 string; `index_definition_digest` matches the
  descriptor; source version/hash matches the descriptor; locator and hash
  formats are valid;
- `sha256(stored searchable_text)` equals the stored `text_sha256` (changed
  text or changed hash on a returned document fails closed);
- `record_id` values are unique.

Any violation fails the whole operation with `OperationIndexIntegrityError`
(no partial result). Hits are ordered by `(-score, record_id)` and bounded by
`limit`.

Output (`IndexSearchResult`): `graph_id`, `scope`, `source_uri`,
`document_version`, `content_sha256`, `definition_digest`, `generation`,
`query_sha256`, `limit`, `returned`, `bounded` (always `true`), `truncated`,
`empty_result_proves_absence` (always `false`), and `hits`. `truncated` is
conservative: it is `true` when `returned >= limit` (the bound was reached; it
does not claim additional matches exist). Each hit (`IndexSearchHit`) has
exactly `record_id`, `score`, `source_uri`, `document_version`,
`content_sha256`, `raw_locator`, `raw_text_sha256`, `text_sha256` — never
`text`, a snippet, or arbitrary node properties. Result construction and
deserialization enforce the same metadata bounds. Research rehydrates exact
original text from its verified raw source artifact via locator/content hash.
An empty hit list is a bounded non-exhaustive result and is never evidence of
absence.

## 3. Journal, budget, replay and restore

- Every invocation uses the existing envelope identity, authorization scope,
  journal events and `RuntimeBudget` reserve/settle lifecycle. Local native
  compute is priced by the host policy as before.
- Replaying the same envelope key returns the recorded bounded result without
  adapter dispatch or a second reservation. Reusing the key with changed inputs
  fails closed with `OperationReplayError`. A `started` marker without a result
  fails closed; mutation failures leave the deadline/charge policy unchanged
  from other graph operations.
- Descriptor and document nodes are ordinary graph nodes. Exact
  binding-preserving persistence uses the lossless **v2** state path
  (`graph.persist_state.v2` / `graph.restore_state.v2` with the host artifact
  store): it preserves `searchable_text` (including NFD and CRLF bytes),
  `text_sha256` and every binding field, with no new store and no external
  fetch. The frozen **v1** graph-state serialization canonicalizes strings
  (NFC, CRLF/CR -> LF) and is not binding-preserving: a v1 artifact normalizes
  `searchable_text` while keeping the original hash, so a v1-restored hit fails
  closed with `OperationIndexIntegrityError`; v1 is not the supported exact
  restore path for index documents. After restoring into a fresh Traverse
  backend the native index is absent; search fails closed until
  `graph.index_ensure.v1` runs with a new invocation, rebuilds the native index
  from restored nodes only (with generation persisted before DDL) and bumps the
  descriptor generation; searches expecting the old generation fail closed.
- The no-document-text guarantee is scoped to the three `graph.index_*`
  operations: their results, journal events and event-sink metadata never
  contain searchable or full document text. Generic operations over the same
  nodes can expose stored node properties (for example `graph.read.v1`,
  `graph.persist_state.v1` returns the full artifact including
  `searchable_text` in its result/journal; prefer v2 when text must stay out of
  generic operation journals). The generic runner passes the operation input
  (`thaw_json(envelope.inputs)`) to a host `BudgetPolicy.reserve/settle` as
  `BudgetRequest.input`, so a host budget policy observes `index_write`
  document text in memory, and pending holds retain that request until
  reconciliation; SWE does not journal that input.

## 4. Failure classes

- `OperationInputError`: malformed/oversized/non-UTF-8 envelope inputs or
  recorded result values (before dispatch / on replay validation).
- `OperationCapabilityError`: adapter lacks `fulltext_index` or another
  required capability; no fallback.
- `OperationIndexConflictError`: same scope with a different definition, or
  same record with different text/hash/binding.
- `OperationIndexMismatchError`: missing/tampered/mismatched descriptor, wrong
  scope/version/source/definition digest/generation, missing or differently
  defined native index.
- `OperationIndexIntegrityError`: malformed/tampered descriptor, or a native
  hit whose stored node id, fields/hash/binding/scope fails verification.
- `OperationIndexMutationError`: DDL/mutation/readback failure after a possible
  backend change; pending hold, no result marker.
- `OperationLimitError`: native fulltext readback exceeds the bounded payload
  cap.
- `OperationReplayError`: recorded key reused with different inputs, or started
  without result.

## 5. Adapter notes and explicit limitations

- `TraverseGraphAdapter` advertises `fulltext_index` and maps
  `inspect_fulltext_index`, `create_fulltext_index`, `drop_fulltext_index`
  and `search_fulltext_index` to Traverse 0.9.2. `SHOW INDEXES` is the
  authority for index presence/type/label/property. The adapter validates
  identifiers/spec instances before DDL, holds the managed owner-write guard
  around mutating fulltext methods, caps search limit at the boundary maximum
  and enforces the readback payload bound.
- Traverse 0.9.2 does not index labels added after node creation for an
  existing fulltext index. The adapter therefore creates new nodes with their
  labels in the `MERGE` pattern (and uses `MATCH` for existing nodes), so
  newly written searchable documents enter the bound index.
- Traverse `SHOW INDEXES` does not expose the analyzer configuration. The
  analyzer is bound in the definition digest, derived index name and descriptor;
  an orphan same-name backend index without a descriptor is dropped and
  recreated with the declared analyzer. External DDL tampering that keeps the
  same name, label and property but changes the analyzer is not observable
  through `SHOW INDEXES`.
- There is no native snippet/highlight function; hits carry identity/score/
  binding metadata only. Document text stays in the write input, the persisted
  graph node and the bounded native search readback used for hash verification;
  `graph.index_*` operation results, journal events and event-sink metadata
  never contain searchable or full document text.
- Bounded top-k cannot prove absence and cannot detect an out-of-top-k
  document that was modified or removed outside the write operation. Changed
  text/hash or missing binding fields on returned hits, altered node identity,
  changed/missing native index definitions and wrong scope/version/generation
  all fail closed.
- Equal scores at the truncation boundary are selected by the native engine's
  bounded top-k; returned hits are ordered by `(-score, record_id)`. Ties
  within the returned set are ordered deterministically by `record_id`.
- The native analyzer does not normalize Unicode composition/line endings;
  text and query normalization must be consistent on the Research side.
- `graph.similar_text.v1/v2` and `graph.similar_vectors.v1` remain exhaustive
  in-process similarity scans and are not native index search; this contract
  does not use them.
- Search hits are candidates only. Research still owns source authorization,
  P8 admission, verification against materialized unit identity and the raw
  source, and bounded substrate for extraction/review. This SWE change makes no
  Research production change and claims no end-to-end Research integration.

## 6. Minimal verification

`python/tests/test_swe_graph_bm25_index.py` (real local Traverse 0.9.2;
skips when the vendor binary is absent) covers: native index creation and
idempotency; same-envelope replay and changed-input refusal; capability
fail-closed without the native vendor binding; bound write and metadata-only
native BM25 search; scope-before-top-k regression with stronger distractors in
another scope and another graph; exact append-only conflicts and wrong
source/version/scope/digest/generation rejection; changed text/hash, missing
binding fields, tampered descriptor, missing/wrong native index and orphan
rebuild fail-closed behaviour; forged node identity rejection; metadata,
aggregate batch and native readback bounds and UTF-8 validation; incremental
split-unit batches; bounded truncation and deterministic ordering; restore into
a fresh Traverse server with rebuild and generation bump, and replay without
adapter dispatch; lossless NFC/NFD and CRLF/LF identity, v2 Unicode/CRLF
restore, and pinned v1 canonicalization fail-closed behaviour; rebuild
generation persisted before DDL with interrupted-rebuild recovery; managed
private backend owner guard (including concurrency across DDL/mutation and
adapter-level direct guard), grant revocation pre-`started` for ensure and
write, RunStore journal and payload checks that no document text is smuggled
into results/journal.
