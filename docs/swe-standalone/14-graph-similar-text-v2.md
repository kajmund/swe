# 14 — `graph.similar_text.v2`

**Operation id:** `graph.similar_text.v2` (`SIMILAR_V2_OPERATION_NAME =
"graph.similar_text.v2"`, version `2`, `SIMILAR_V2_OPERATION_ID =
"graph.similar_text.v2"`).
**Kind:** read operation. It is not in the state-operation set.
**Owner:** SWE owns the execution envelope (validation, capability gate,
budget, journal, replay). The host supplies the `GraphBoundary` adapter.

v2 is v1 plus two declared input behaviours: Unicode alphanumeric tokenization
that keeps `å`, `ä` and `ö` inside words, and an opt-in Swedish suffix `stem`.
The metric remains deterministic token-set Jaccard similarity. v1 stays
byte-behaviour unchanged and remains registered as `graph.similar_text.v1`.

## 1. Non-claim

This operation is **deterministic token-set similarity** over a stored node
string property. It is **not** vector search, embedding search, semantic
search, Traverse index search, a retrieval API, or a wrapper around any
external search service. The declared Swedish suffix rule is a fixed suffix
stripper, not a lemmatizer or a language model. It scores token sets in
process, using only the public `GraphBoundary.query_nodes` contract, and it
imports no graph backend.

## 2. Inputs (`SimilarTextV2Inputs`)

| Field | Type | Default | Rule |
| --- | --- | --- | --- |
| `graph_id` | `str` | required | non-empty; must equal the open boundary graph |
| `query` | `str` | required | non-empty and has at least one v2 token |
| `field` | `str` | `"claim"` | non-empty; node property to score |
| `kinds` | `tuple[str, ...]` | `()` | inclusion filter on node kinds |
| `limit` | `int` | `10` | `1..MAX_LIMIT` (1000); bounds one adapter page **and** the returned matches |
| `min_score` | `float` | `0.0` | `0..1` inclusive; a node matches when `score >= min_score` |
| `label_field` | `str \| None` | `None` | when present, non-empty |
| `stem` | `str` | `"none"` | exactly `"none"` or `"sv"` |

Validation is v1's validation plus the `stem` domain. `to_json` returns exactly
these keys. `from_json` rejects unknown keys and requires `graph_id` and
`query`. A query with no tokeniseable characters (for example `"!!!"`) is
rejected rather than treated as a match-all.

## 3. Tokenization (v2)

```python
_TOKENS_V2 = re.compile(r"[^\W_]+", re.UNICODE)
tokens_v2(text) = _TOKENS_V2.findall(text.casefold())
```

`[^\W_]+` is a run of Unicode word characters excluding `_`. `å`, `ä` and `ö`
are word characters, so `fågeln` is one token, never ASCII fragments such as
`f` and `geln`. Thus the tokens of `fågeln sitter på den varma mattan` are
`fågeln`, `sitter`, `på`, `den`, `varma`, `mattan`.

The same tokenizer is used for the query and for each stored `field` value,
before any stemming and before the token sets are compared.

## 4. Swedish stem (`stem="sv"`)

`stem="none"` applies no rule. `stem="sv"` applies this fixed rule to **every
token of the query and of each stored field value** before scoring.

- A token is stemmed **at most once**. The first matching suffix is removed;
  there is no second pass and no fallback to another suffix.
- **Eligibility:** only a token whose length is at least
  `MIN_TOKEN_LENGTH = 4` is stemmed. Shorter tokens are kept unchanged.
- **Suffix order**, longest first; equal lengths in this listed order:
  `-arna`, `-erna`, `-orna`, `-ande`, `-else`, `-het`, `-ing`, `-en`, `-n`,
  `-a`, `-s`.
- **Result guard:** accept the stem only if its length is at least
  `MIN_STEM_LENGTH = 3`; otherwise keep the original token.

The exact table:

| Token | Length | First matching suffix | Stem | Result | Why |
| --- | --- | --- | --- | --- | --- |
| `fågeln` | 6 | `-n` | `fågel` | `fågel` | `-en` does not match (token ends `ln`); `-n` matches |
| `varma` | 5 | `-a` | `varm` | `varm` | stem length 4 passes the guard |
| `mattan` | 6 | `-n` | `matta` | `matta` | `-en` does not match; `-n` matches |
| `fågarna` | 7 | `-arna` | `fåg` | `fåg` | longest suffix first; stem length 3 passes |
| `kvarkar` | 7 | none | — | `kvarkar` | no suffix matches |
| `glaciär` | 7 | none | — | `glaciär` | no suffix matches |
| `hus` | 3 | none | — | `hus` | below `MIN_TOKEN_LENGTH`, never stemmed |

The rule is not a lemmatizer: it is applied independently to query and stored
tokens, so a token that gains or loses a suffix between the two sides may still
fail to converge. That is the declared behaviour, not a semantic match.

## 5. Metric

```python
score(query, node_text) = |tokens_v2(query, stem) & tokens_v2(node_text, stem)|
                        / |tokens_v2(query, stem) | tokens_v2(node_text, stem)|
```

This is Jaccard similarity over the (possibly stemmed) token sets. The query
token set is non-empty, so the union is non-empty and the score is well
defined. Nodes whose `field` property is missing or not a `str` are counted in
`skipped` and are never matched. A string value with no tokens scores `0.0`
and may still match when `min_score` is `0.0`.

## 6. Ordering and result (`SimilarTextV2Result`)

Matches are filtered by `score >= min_score`, sorted by `(-score, node_id)`,
then truncated to `limit`. This order is total: `node_id` breaks every score
tie, so the same graph and inputs always produce the same sequence. The
returned order is final; the caller does not re-rank the answer.

| Field | Meaning |
| --- | --- |
| `graph_id`, `query`, `field`, `stem`, `min_score`, `label_field` | echoed inputs |
| `matches` | `SimilarTextV2Match(node_id, score, label)` tuples in the order above |
| `considered` | every node returned by the query pages |
| `skipped` | considered nodes whose `field` is missing or not a `str` |
| `returned` | `len(matches)` |
| `pages` | adapter pages read, at least `1` |

`label` is `node.properties[label_field]` when that value is a `str`, else
`None`; it is always `None` when `label_field` is `None`. Validation: `stem` is
`"none"` or `"sv"`, `returned == len(matches)`, `0 <= skipped <= considered`,
`returned <= considered - skipped`, `pages >= 1`, `0 <= min_score <= 1`.
`to_json` and `from_json` use exact field sets and reject unknown keys.

## 7. Capability

The operation requires `("query", "pagination")`. Both are preflighted before
the `started` event is appended: a missing capability raises
`OperationCapabilityError` and the adapter is never called. There is no
fallback to a full scan, an unbounded result, or an in-process store. `limit`
bounds each adapter page; the runner follows `next_cursor` up to the runner's
`max_pages` and raises `OperationLimitError` beyond it.

## 8. Idempotency, journal, replay, budget

The envelope is `OperationEnvelope.similar_text_v2(...)` with name and version
explicit. It reuses the existing runner unchanged:

- authorization is checked before replay;
- a recorded `result` marker replays `SimilarTextV2Result.from_json` without
  querying the adapter again;
- a recorded `started` without a result fails closed (`OperationReplayError`);
- a different `input_digest` under the same idempotency key fails closed;
- the ordered events are `authorized`, optional `budget_free` or
  `budget_reserved`, `started`, `adapter_completed`, `result`, optional
  `budget_settled`, `completed`;
- budget reserve and settlement are unchanged; replay never reserves again.

The result is deterministic, so repeat delivery under the same key returns
byte-identical `value` and `events` with `replayed=True`.

## 9. Errors

All are typed `GraphOperationError` subclasses unless noted.

| Error | Cause |
| --- | --- |
| `OperationInputError` | malformed inputs, a bad `stem`, or a recorded result |
| `OperationUnsupportedError` | unknown operation or wrong version |
| `OperationAuthorizationError` | scope not allowed, or budget account mismatch |
| `OperationGraphMismatchError` | `graph_id` is not the open boundary graph |
| `OperationCapabilityError` | `query` or `pagination` is unavailable |
| `OperationLimitError` | pagination exceeded `max_pages` |
| `OperationCancelled` | cancellation was observed before the effect |
| `OperationReplayError` | a started effect has no result, or replay disagrees |
| `OperationJournalError` | the append-before-effect journal failed |
| `OperationBudgetRefused` (a `BudgetExceeded`) | budget refused or exceeded |
