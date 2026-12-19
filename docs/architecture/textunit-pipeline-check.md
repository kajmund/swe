# `textunit_pipeline_check` — gate spec and regression (phase 3)

Status: normative gate spec; implementation slice only. No Research integration,
no reader chunking, no paid/GPU work. An admitted trace has exactly one
ledger, and that ledger is not reader-owned. `materialize`, `query`,
`traverse`, and `assess` append one RunStore journal, described below.
`map_units` is outside those four operations.

## What it checks

The trace is a `TextUnitOperationTrace` emitted by one textunit operation, not
document content and not a caller-fed dict. `textunit_pipeline_check(trace)`
returns a list of violations; empty is pass, any item is fail closed.

A `TextUnitOperationTrace` is read through `to_dict()`. A `Mapping`, including
a dict whose fields would otherwise pass, is not evidence: the check records
`trace was not emitted by a textunit operation` and still evaluates the fields
below. Any other object returns only that violation.

| Key | Type | Fail-closed condition |
|---|---|---|
| `units_materialized` | bool | false / absent |
| `assessment_before_units` | bool | true |
| `coverage_gaps` | list | non-empty unreceipted gaps |
| `truncation_without_receipt` | bool | true |
| `ledgers` | list | length != 1, or the ledger is reader-owned |
| `ledger_before_provider` | bool | false when `assessed_units` is non-empty |
| `reader_chunking` | bool | true |
| `traverse_bypass` | bool | true |
| `provenance_missing` | bool | true |

## Regression fixtures

1. Units materialized, one SWE ledger, provider ledger entry present, no gaps:
   pass.
2. Assessment before units: fail.
3. Reader chunking: fail.
4. Two ledgers: fail.
5. Direct Traverse/OverGraph bypass: fail.
6. Silent truncation: fail.
7. Missing unit locator/hash provenance: fail.

A pass is an operation-emitted `TextUnitOperationTrace`. The same fields in a
caller dict are not a pass.

For `textunit.query.v1` and `textunit.assess.v1`, `units_materialized` is true
when the requested unit ids are present exactly once in the store's
materialized set or are verified exactly once against a live graph-boundary
read, even if the `TextUnitStore` has a fresh process-local cache (for example
after restart, verified restore or import of graph-backed live units).
It stays false for empty requests, missing/extra/duplicate nodes or mismatched
unit ids, and missing `assess` still raises `TextUnitNotFoundError`. Required
state-session resolution runs before the live read, so a missing or mismatched
session fails closed without reporting units as materialized.

## Boundary with the design

The design is `docs/architecture/textunit-operations.md` (PR #35). This gate is
mechanical only; Research owns semantic coverage/admission. The temporary PR
#282 reader must not grow into a chunker, scheduler or ledger; JEVCrawl chunks
are not a model.

## Ledger, and the calls that stay outside it

`materialize`, `query`, `traverse`, and `assess` emit the trace inside the
operation and append the call to one RunStore journal,
`textunit:graph_operation`. The caller's `run_id` and `invocation_id` are the
event key `{run_id}:{invocation_id}` and fields in that journal, not a second
journal id. The emitted trace's `ledgers` value is that one id. The durable
journal event is a compact receipt (`swe.textunit.receipt.v1`): ids, locators,
hashes, counts, digests. It MUST NOT carry TextUnit properties, assess tasks,
quotes, or unit bytes. Replay of a recorded call returns before reserve,
settle, mutate, or a second journal append. When the receipt names units or
paths, replay reads the already-open `GraphBoundary` graph (TextUnits by kind
`TextUnit` and property `unit_id`) and fail-closes on an unopened, missing,
non-unique, digest-mismatched, or malformed/partial receipt; it does not
reconstruct TextUnit content from the journal. A new `TextUnitStore` over the same
RunStore but a different empty graph therefore fail-closes. An empty
materialization (no units) may replay from the compact receipt without
opening a graph.

`map_units` is not one of those four operations, and none of them calls it.
It builds `RunStoreOperationJournal` with the caller `run_id` and the
`graph_operation` namespace. Constructing that journal does not write a
RunStore key. A caller `run_id` other than `textunit` is a second
`<run_id>:graph_operation` journal when `map_units` appends. A call to
`materialize`, `query`, `traverse`, or `assess` does not open it.

`materialize` with no units and `document_length == 0` reads `run_id` and
`invocation_id` and appends one compact receipt to `textunit:graph_operation`.
It does not open or mutate. Replay of that event returns the recorded empty
materialization before reserve, settle, open, mutate, a node query, or
traverse, including from a new `TextUnitStore` over the same RunStore. A
non-zero `document_length` with no units, or preserved bytes whose decoded
character length is not `document_length`, raises before those writes.

`content_sha256` is compared to the preserved source bytes before open,
mutate, cache, journal, reserve, or settle. A missing source does not skip
that check. Coverage is the full decoded character length. Every unit's
`normalized_locator`, `coverage_sha256`, `normalization_version`, and
`parser_version` are required and checked against that unit. The emitted
trace takes `coverage_gaps`, `truncation_without_receipt`, `reader_chunking`,
and `traverse_bypass` from the operation result.

This spec does not authorize Research integration, arms, labels, or paid work.
