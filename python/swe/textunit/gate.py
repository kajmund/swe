"""Fail-closed phase-2/3 gate for the one long-document pipeline."""
from __future__ import annotations

from typing import Any


def textunit_pipeline_check(trace: dict[str, Any]) -> list[str]:
    """Return violations; empty list means the traced pipeline is admissible.

    The trace is intentionally small and mechanical. It is not an admission
    decision and does not read content.
    """
    violations: list[str] = []

    if not trace.get("units_materialized"):
        violations.append("no materialized TextUnit before assessment")
    if trace.get("assessment_before_units"):
        violations.append("assessment ran before TextUnit materialization")
    if trace.get("reader_chunking"):
        violations.append("reader-owned chunking/windowing in the pipeline")
    if trace.get("traverse_bypass"):
        violations.append("Traverse bypass or direct OverGraph access")
    if trace.get("truncation_without_receipt"):
        violations.append("silent truncation without typed gap/next_cursor")
    if trace.get("coverage_gaps"):
        violations.append("unreceipted coverage gap")
    if trace.get("provenance_missing"):
        violations.append("assessment/microtask missing unit locator/hash provenance")

    ledgers = trace.get("ledgers", [])
    if len(ledgers) != 1:
        violations.append("pipeline must have exactly one ledger")
    if ledgers and "reader" in str(ledgers[0]).lower():
        violations.append("reader owns the ledger")
    if trace.get("assessed_units") and not trace.get("ledger_before_provider"):
        violations.append("provider call without SWE ledger entry")
    return violations
