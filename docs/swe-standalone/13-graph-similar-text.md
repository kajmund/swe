# 13 — `graph.similar_text.v1`

**Operation id:** `graph.similar_text.v1` (`SIMILAR_OPERATION_NAME =
"graph.similar_text"`, version `1`).
**Kind:** read operation. It is not in the state-operation set.
**Owner:** SWE owns the execution envelope (validation, capability gate,
budget, journal, replay). The host supplies the `GraphBoundary` adapter.

## 1. Non-claim

This operation is **deterministic token-set similarity** over a stored node
string property. It is **not** vector search, embedding search, semantic
search, Traverse index search, a retrieval API, or a wrapper around any
external search service. It scores the token sets in process, using only the
public `GraphBoundary.query_nodes` contract, and it imports no graph backend.

## 2. Inputs (`SimilarTextInputs`)

| Field | Type | Default | Rule |
| --- | --- | --- | --- |
| `graph_id` | `str` | required | non-empty; must equal the open boundary graph |
| `query` | `str` | required | non-empty and has at least one token |
| `field` | `str` | `"claim"` | non-empty; node property to score |
| `kinds` | `tuple[str, ...]` | `()` | inclusion filter on node kinds |
| `limit` | `int` | `10` | `1..MAX_LIMIT` (1000); bounds one adapter page **and** the returned matches |
| `min_score` | `float` | `0.0` | `0..1` inclusive; a node matches when `score >= min_score` |
| `label_field` | `str \| None` | `None` | when present, non-empty |

`to_json` returns exactly these keys. `from_json` rejects unknown keys and
requires `graph_id` and `query`. A query with no tokeniseable characters (for
example `"!!!"`) is rejected rather than treated as a match-all.

## 3. Metric

```python
_TOKENS = re.compile(r"[a-z0-9]+")
tokens(text) = set(_TOKENS.findall(text.casefold()))     # ASCII alphanumeric
score(query, node_text) = |tokens(query) & tokens(node_text)|
                        / |tokens(query) | tokens(node_text)|   # Jaccard
```

The query token set is non-empty, so the union is non-empty and the score is
well defined. Nodes whose `field` property is missing or not a `str` are
counted in `skipped` and are never matched. A string value with no tokens
scores `0.0` and may still match when `min_score` is `0.0`.

## 4. Ordering and result (`SimilarTextResult`)

Matches are filtered by `score >= min_score`, sorted by `(-score, node_id)`,
then truncated to `limit`. This order is total: `node_id` breaks every score
tie, so the same graph and inputs always produce the same sequence. The
returned order is final; the caller does not re-rank the answer.

| Field | Meaning |
| --- | --- |
| `graph_id`, `query`, `field`, `min_score`, `label_field` | echoed inputs |
| `matches` | `SimilarMatch(node_id, score, label)` tuples in the order above |
| `considered` | every node returned by the query pages |
| `skipped` | considered nodes whose `field` is missing or not a `str` |
| `returned` | `len(matches)` |
| `pages` | adapter pages read, at least `1` |

`label` is `node.properties[label_field]` when that value is a `str`, else
`None`; it is always `None` when `label_field` is `None`. Validation: `returned
== len(matches)`, `0 <= skipped <= considered`, `returned <= considered -
skipped`, `pages >= 1`, `0 <= min_score <= 1`. `to_json` and `from_json` use
exact field sets and reject unknown keys.

## 5. Capability

The operation requires `("query", "pagination")`. Both are preflighted before
the `started` event is appended: a missing capability raises
`OperationCapabilityError` and the adapter is never called. There is no
fallback to a full scan, an unbounded result, or an in-process store. `limit`
bounds each adapter page; the runner follows `next_cursor` up to the runner's
`max_pages` and raises `OperationLimitError` beyond it.

## 6. Idempotency, journal, replay, budget

The envelope is `OperationEnvelope.similar_text(...)` with name and version
explicit. It reuses the existing runner:

- authorization is checked before replay;
- a recorded `result` marker replays `SimilarTextResult.from_json` without
  querying the adapter again;
- a recorded `started` without a result fails closed (`OperationReplayError`);
- a different `input_digest` under the same idempotency key fails closed;
- the ordered events are `authorized`, optional `budget_free` or
  `budget_reserved`, `started`, `adapter_completed`, `result`, optional
  `budget_settled`, `completed`;
- budget reserve and settlement are unchanged; replay never reserves again.

The result is deterministic, so repeat delivery under the same key returns
byte-identical `value` and `events` with `replayed=True`.

## 7. Errors

All are typed `GraphOperationError` subclasses unless noted.

| Error | Cause |
| --- | --- |
| `OperationInputError` | malformed inputs or a recorded result |
| `OperationUnsupportedError` | unknown operation or wrong version |
| `OperationAuthorizationError` | scope not allowed, or budget account mismatch |
| `OperationGraphMismatchError` | `graph_id` is not the open boundary graph |
| `OperationCapabilityError` | `query` or `pagination` is unavailable |
| `OperationLimitError` | pagination exceeded `max_pages` |
| `OperationCancelled` | cancellation was observed before the effect |
| `OperationReplayError` | a started effect has no result, or replay disagrees |
| `OperationJournalError` | the append-before-effect journal failed |
| `OperationBudgetRefused` (a `BudgetExceeded`) | budget refused or exceeded |
