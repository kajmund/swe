# 15 — `graph.similar_vectors.v1`

**Operation id:** `graph.similar_vectors.v1` (`SIMILAR_VECTORS_OPERATION_NAME =
"graph.similar_vectors"`, `SIMILAR_VECTORS_OPERATION_VERSION = 1`,
`SIMILAR_VECTORS_OPERATION_ID = "graph.similar_vectors.v1"`).
**Kind:** read operation. It is **not** in the state-operation set.
**Owner:** SWE owns the execution envelope (validation, capability gate,
budget, journal, replay) and the cosine arithmetic. The host supplies the
`GraphBoundary` adapter. The embedder that produces the stored vectors is
skill-side and never enters SWE.

## 1. Non-claim

This operation is **deterministic cosine similarity** over a stored node vector
property. It is **not** vector search, embedding search, semantic search, a
retrieval index, a wrapper around a model, or a Traverse index query. The vector
arithmetic is pure Python standard-library math evaluated in process, using only
the public `GraphBoundary.query_nodes` contract. The module imports no `torch`,
`transformers`, `sentence-transformers`, `numpy`, or model code.

A vector property is just data. The operation never embeds text, loads a model,
chooses a fallback embedding, or calls an external service. The caller supplies
the query vector; the skill-side embedder is the only component that produces
one.

## 2. Inputs (`SimilarVectorsInputs`)

| Field | Type | Default | Rule |
| --- | --- | --- | --- |
| `graph_id` | `str` | required | non-empty; must equal the open boundary graph |
| `query_vector` | `tuple[float, ...]` | required | non-empty list/tuple of finite numbers; `bool` is rejected element-wise |
| `vector_field` | `str` | `"embedding"` | non-empty; node property that holds the stored vector |
| `kinds` | `tuple[str, ...]` | `()` | inclusion filter on node kinds |
| `limit` | `int` | `10` | `1..MAX_LIMIT` (1000); bounds one adapter page **and** the returned matches |
| `min_score` | `float` | `-1.0` | finite, `-1..1` inclusive; a node matches when `score >= min_score` |
| `label_field` | `str \| None` | `None` | when present, non-empty |

`to_json` returns exactly these keys and serializes `query_vector` as a JSON
list. `from_json` rejects unknown keys and requires `graph_id` and
`query_vector`. An empty `query_vector`, a non-list/tuple value, a `bool`
element, or a non-finite element is an `OperationInputError`; it is never
treated as an empty or match-all query. Integers are accepted and converted to
`float`.

## 3. Cosine metric

```python
dot    = sum(q_i * v_i)
norm_q = sqrt(sum(q_i * q_i))
norm_v = sqrt(sum(v_i * v_i))
score  = dot / (norm_q * norm_v)          # finite, in -1..1
```

The arithmetic is Python `float` (double precision) with the standard library
`math` module. The result is clamped to `[-1.0, 1.0]` so binary rounding at the
extremes cannot violate the result contract. Cosine is scale-invariant, so a
stored vector that is already L2-normalized (the skill embedder's default) and
an unnormalized copy of it score identically.

`dimension = len(query_vector)` is echoed on the result.

## 4. Dimension and skip rules

A node is counted in `skipped` and is never matched when any of these holds:

- the `vector_field` property is missing;
- its value is not a list/tuple (a string is not a vector);
- its length differs from `len(query_vector)` (dimension mismatch);
- an element is not a number, is a `bool`, or is not finite (`nan`, `inf`);
- either the query norm or the stored vector norm is `0.0` (no direction).

A valid vector whose score is below `min_score` is **not** skipped; it is
filtered out of the matches, exactly as `graph.similar_text` treats `min_score`.
`considered` counts every node returned by the adapter pages; `skipped` counts
the unusable vectors above; `returned` counts the matches.

## 5. Ordering, ties, and result (`SimilarVectorsResult`)

Matches are filtered by `score >= min_score`, sorted by `(-score, node_id)`,
then truncated to `limit`. This order is total: `node_id` breaks every score
tie, so the same graph and inputs always produce the same sequence. A top-score
tie is a caller concern; the operation's order is fixed at `(-score, node_id)`.
The caller does not re-rank the answer.

| Field | Meaning |
| --- | --- |
| `graph_id`, `vector_field`, `min_score`, `label_field` | echoed inputs |
| `dimension` | `len(query_vector)`, at least `1` |
| `matches` | `SimilarVectorMatch(node_id, score, label)` tuples in the order above |
| `considered` | every node returned by the query pages |
| `skipped` | considered nodes with an unusable vector or a zero norm |
| `returned` | `len(matches)` |
| `pages` | adapter pages read, at least `1` |

`score` is a finite float in `-1..1`; a `bool` is rejected. `label` is
`node.properties[label_field]` when that value is a `str`, else `None`; it is
always `None` when `label_field` is `None`. Validation: `dimension >= 1`,
`returned == len(matches)`, `0 <= skipped <= considered`, `returned <=
considered - skipped`, `pages >= 1`, `-1 <= min_score <= 1`. `to_json` and
`from_json` use exact field sets and reject unknown keys.

## 6. Capability

The operation requires `("query", "pagination")`. Both are preflighted before
the `started` event is appended: a missing capability raises
`OperationCapabilityError` and the adapter is never called. There is no
fallback to a full scan, an unbounded result, an in-process store, or a model.
`limit` bounds each adapter page; the runner follows `next_cursor` up to the
runner's `max_pages` and raises `OperationLimitError` beyond it.

## 7. Idempotency, journal, replay, budget

The envelope is `OperationEnvelope.similar_vectors(...)` with name and version
explicit. It reuses the existing runner unchanged:

- authorization is checked before replay;
- a recorded `result` marker replays `SimilarVectorsResult.from_json` without
  querying the adapter again;
- a recorded `started` without a result fails closed (`OperationReplayError`);
- a different `input_digest` under the same idempotency key fails closed;
- the ordered events are `authorized`, optional `budget_free` or
  `budget_reserved`, `started`, `adapter_completed`, `result`, optional
  `budget_settled`, `completed`;
- budget reserve and settlement are unchanged; replay never reserves again.

The result is deterministic, so repeat delivery under the same key returns
byte-identical `value` and `events` with `replayed=True`.

## 8. Errors

All are typed `GraphOperationError` subclasses unless noted.

| Error | Cause |
| --- | --- |
| `OperationInputError` | malformed inputs, a bad vector/score/limit, or a recorded result |
| `OperationUnsupportedError` | unknown operation or wrong version |
| `OperationAuthorizationError` | scope not allowed, or budget account mismatch |
| `OperationGraphMismatchError` | `graph_id` is not the open boundary graph |
| `OperationCapabilityError` | `query` or `pagination` is unavailable |
| `OperationLimitError` | pagination exceeded `max_pages` |
| `OperationCancelled` | cancellation was observed before the effect |
| `OperationReplayError` | a started effect has no result, or replay disagrees |
| `OperationJournalError` | the append-before-effect journal failed |
| `OperationBudgetRefused` (a `BudgetExceeded`) | budget refused or exceeded |

## 9. Dependency boundary

`python/swe/graph_operation.py` implements the metric with `math` only. It must
not import `torch`, `transformers`, `sentence_transformers`, `numpy`, or any
model runtime. Tests enforce this with an AST import scan. A regression in that
scan blocks delivery: producing embeddings is a skill-side concern and must
never reintroduce a model dependency into SWE.

## 10. Skill-side embedder pins and settings

The skill-side embedder under `skills/autoresearch/scripts/` is additive and
outside the SWE runtime. It produces `float32` vectors for `graph.similar_vectors`
to compare. The pinned model is
`sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2`, an immutable
commit (never a moving tag), Apache-2.0.

Verified pins (Hugging Face API, revision
`e8f8c211226b894fcb81acc59f3b34ba3efd5f42`; per-file SHA-256):

| File | SHA-256 |
| --- | --- |
| `config.json` | `6300193cb75e01cf80c96decef7187dfb33094d97cc1490b7ead6ff134476e4e` |
| `model.safetensors` | `eaa086f0ffee582aeb45b36e34cdd1fe2d6de2bef61f8a559a1bbc9bd955917b` |
| `tokenizer.json` | `2c3387be76557bd40970cec13153b3bbf80407865484b209e655e5e4729076b8` |
| `tokenizer_config.json` | `5036ea374ffedd706e3bef33e2e0d6953cb868ef8a490e76e32ba0faa37a6b9b` |
| `special_tokens_map.json` | `378eb3bf733eb16e65792d7e3fda5b8a4631387ca04d2015199c4d4f22ae554d` |
| `sentence_bert_config.json` | `70f4448f31320443fe3557cacea5abf2dcc4915dda8c80646bec9f3bb0aa5a1f` |
| `modules.json` | `8f4b264b80206c830bebbdcae377e137925650a433b689343a63bdc9b3145460` |
| `config_sentence_transformers.json` | `b8c64b5cece00d8424b4896ea75b512b6008576088497609dfeb6bd63e6d36b8` |

Encode settings (`embedder_pins.json` → `encode`): `dtype: "float32"`,
`device: "cpu"`, `normalize_embeddings: true`,
`max_seq_length: 128` (from `sentence_bert_config.json`), `batch_size: 32`.
The model's declared `max_seq_length` is 128; the tokenizer's own
`model_max_length` is 512 and is not used for encoding.

The embedder verifies each local cache file's SHA-256 against the pins before
loading. A missing file, missing pin, or mismatch raises a typed
`EmbedderPinError`; no substitute model is ever chosen. The embedder itself is
not loading-tested here (it would download the model); the skill test checks
the pins' shape and the SWE dependency boundary only.

**Tolerance.** Given the same stored vectors and query vector, the operation's
answer is exact and replay-identical. Across two embedder implementations,
compare cosine scores with an absolute tolerance of `1e-6`; `float32`
embeddings retain about seven significant decimal digits, and the operation
computes in double precision. `normalize_embeddings: true` is a convenience,
not a correctness requirement: cosine divides by both norms, so normalized and
unnormalized copies of the same vector score identically.
