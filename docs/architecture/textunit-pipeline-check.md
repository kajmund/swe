# `textunit_pipeline_check` — gate spec and regression (phase 3)

Status: normative gate spec; implementation slice only. No Research integration,
no reader chunking, no second ledger, no paid/GPU work.

## What it checks

A trace is a small JSON object from the SWE TextUnit execution path, not
document content. `textunit_pipeline_check(trace)` returns a list of violations;
empty is pass, any item is fail closed.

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

## Boundary with the design

The design is `docs/architecture/textunit-operations.md` (PR #35). This gate is
mechanical only; Research owns semantic coverage/admission. The temporary PR
#282 reader must not grow into a chunker, scheduler or ledger; JEVCrawl chunks
are not a model.

## Partial-slice limits (explicit, #36)

This slice is **not** the canonical pipeline and does **not** satisfy the
phase-2 gate. It has typed errors for missing units and coverage gaps, but it
lacks: source-bytes re-slice + `content_sha256`; `normalization_version`,
normalized locator, `coverage_sha256` and `parser_version`; view-vs-unit with
typed uncovered ranges; journaled `textunit.traverse.v1`; durable identity; and
an operation-emitted gate trace (the gate helper is caller-fed here). All four
ops must move into the existing envelope and a durable RunStore ledger in v2.
No reliance, Research integration, arms, labels or paid work is authorized
until those gaps close and an exact-head review passes.
