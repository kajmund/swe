# 19 — `graph.read.v1`

**Operation id:** `graph.read.v1` (`READ_OPERATION_NAME = "graph.read"`,
`READ_OPERATION_VERSION = 1`, `READ_OPERATION_ID = "graph.read.v1"`).
**Kind:** read operation. It is **not** in either state-operation set and
never mutates.
**Owner:** SWE owns the execution envelope (validation, authorization,
capability gate, budget, journal, replay) and the bounded breadth-first walk.
The host supplies the `GraphBoundary` adapter (for example an OverGraph or
Traverse binding). Graph semantics, ranking and provenance stay with the
caller.

## 1. Purpose and non-claim

`graph.read.v1` is the generic authorized read boundary a host uses instead of
talking to a graph backend directly: point reads of nodes by id, neighbours,
and bounded multi-hop traversal. Research's MCP tools `get_node`,
`get_neighbors` and `traverse_graph` map onto it
([kajmund/research#234](https://github.com/kajmund/research/issues/234)).

It is **not** a query language, a text or semantic search, a path finder, or a
ranking. Text and vector similarity remain `graph.similar_text.*` and
`graph.similar_vectors.v1`.

## 2. Inputs (`GraphReadInputs`)

| Field | Type | Default | Rule |
| --- | --- | --- | --- |
| `graph_id` | `str` | required | non-empty; must equal the open boundary graph |
| `start_ids` | `tuple[str, ...]` | required | `1..MAX_READ_STARTS` (100) non-empty ids; de-duplicated and sorted |
| `max_depth` | `int` | `0` | `0..MAX_READ_DEPTH` (5); `0` reads the start nodes only |
| `direction` | `str` | `"out"` | `"out"`, `"in"` or `"both"` |
| `edge_kinds` | `tuple[str, ...]` | `()` | inclusion filter on edge kind; empty means every kind |
| `limit` | `int` | `100` | `1..MAX_LIMIT` (1000); maximum returned nodes |
| `edge_limit` | `int` | `1000` | `1..MAX_LIMIT`; maximum returned edges |

`from_json` rejects unknown keys (there is no free-form query field) and
requires `graph_id` and `start_ids`.

## 3. Semantics

1. **Start lookup.** Start ids are resolved through `GraphBoundary.subgraph`
   with the ids as seeds and an edge pattern bound to a self-loop on the first
   id, so the call can only return existing seeds. A start id that does not
   exist is listed in `missing`; that is a fact about the graph, not an error.
2. **Expansion.** For each level `1..max_depth`, every frontier node (in
   sorted order) is expanded with `GraphBoundary.query_edges` using an
   endpoint-bound `EdgePattern` (`source_id` for `out`, `target_id` for `in`,
   both for `both`) and the `edge_kinds` filter. Edges are visited in
   `edge_id` order. A newly reached node gets the current level as `depth`.
3. **Bounds.** When the node set is full (`limit`), further new nodes are not
   added, the edges that would reach them are not returned, and `truncated`
   becomes `true`. If more than `limit` start ids exist, the first `limit` in
   sorted order are returned. After expansion, edges are sorted by `edge_id`
   and cut at `edge_limit`, again setting `truncated`. Truncation is
   deterministic.
4. **Edges returned** are the edges traversed during expansion. Edges between
   two nodes that were both reached at the last level are not looked up.
5. **Node records** for reached nodes are fetched with the same subgraph
   lookup. An edge that points at a node the adapter cannot return fails
   closed with `OperationAdapterError(cause="adapter_result")`; no partial
   result is recorded.

## 4. Result (`GraphReadResult`)

| Field | Meaning |
| --- | --- |
| `graph_id`, `start_ids`, `max_depth`, `direction`, `edge_kinds` | echoed inputs |
| `nodes` | `GraphReadNode(node_id, kinds, properties, depth)` ordered by `(depth, node_id)` |
| `edges` | `GraphReadEdge(edge_id, source_id, target_id, kind, properties)` ordered by `edge_id` |
| `missing` | start ids that do not exist |
| `truncated` | `true` when `limit` or `edge_limit` cut the result |
| `pages` | adapter pages read |

JSON shapes: a node is `{"id", "kinds", "properties", "depth"}` and an edge is
`{"id", "source", "target", "kind", "properties"}`. Properties must be JSON; a
non-JSON property from the adapter fails the operation closed.

Validation on construction and on replay: node ids unique and ordered; exactly
the returned start ids have depth `0`; no depth above `max_depth`; `missing`
is a subset of `start_ids` disjoint from the returned nodes; unless
`truncated`, every start id is returned or missing; edge ids unique and
ordered; every edge endpoint is a returned node. `to_json`/`from_json` use
exact field sets.

## 5. Capability

The operation requires `("query", "subgraph", "pagination")`, preflighted
before `started`. A missing capability raises `OperationCapabilityError` and
the adapter is never called. There is no fallback to a full node scan.
Each paginated call is bounded by the runner's `max_pages`
(`OperationLimitError`).

## 6. Authorization, journal, replay, budget

The envelope is `OperationEnvelope.graph_read(...)`. It reuses the runner
unchanged, plus one rule shared with the capability state family: when the
runner was built with `active_run_id`, an envelope for another run is refused
with `OperationAuthorizationError` before any journal read or adapter call.

- `auth_scope` must be in the runner's authorized scopes; this is checked
  before replay, and a denial is journaled as `authorization_denied`;
- a recorded `result` replays `GraphReadResult.from_json` without touching the
  adapter, even if the graph changed since;
- a recorded `started` without a result fails closed;
- a different `input_digest` under the same idempotency key fails closed;
- ordered events: `authorized`, optional `budget_free`/`budget_reserved`,
  `started`, `adapter_completed` (`returned_nodes`, `returned_edges`,
  `truncated`, `pages`), `result`, optional `budget_settled`, `completed`;
- the budget needs both an envelope budget and a runner budget, or neither.

## 7. Dependency boundary

`python/swe/graph_operation.py` imports no OverGraph, Traverse or Research
module. Tests enforce this with an AST import scan.
