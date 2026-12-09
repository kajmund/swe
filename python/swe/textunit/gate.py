"""Fail-closed phase-2/3 gate for the one long-document pipeline."""
from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True, slots=True)
class TextUnitOperationTrace:
    """Trace emitted by one textunit operation. A caller-built dict is not one."""

    op: str
    run_id: str
    invocation_id: str
    result: Mapping[str, Any]
    units_materialized: bool
    assessment_before_units: bool = False
    coverage_gaps: tuple[Any, ...] = ()
    truncation_without_receipt: bool = False
    ledgers: tuple[str, ...] = ()
    ledger_before_provider: bool = False
    reader_chunking: bool = False
    traverse_bypass: bool = False
    provenance_missing: bool = False
    assessed_units: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        object.__setattr__(self, "result", dict(self.result))
        object.__setattr__(self, "coverage_gaps", tuple(self.coverage_gaps))
        object.__setattr__(self, "ledgers", tuple(self.ledgers))
        object.__setattr__(self, "assessed_units", tuple(self.assessed_units))

    def to_dict(self) -> dict[str, Any]:
        return {
            "op": self.op,
            "run_id": self.run_id,
            "invocation_id": self.invocation_id,
            "result": dict(self.result),
            "units_materialized": self.units_materialized,
            "assessment_before_units": self.assessment_before_units,
            "coverage_gaps": list(self.coverage_gaps),
            "truncation_without_receipt": self.truncation_without_receipt,
            "ledgers": list(self.ledgers),
            "ledger_before_provider": self.ledger_before_provider,
            "reader_chunking": self.reader_chunking,
            "traverse_bypass": self.traverse_bypass,
            "provenance_missing": self.provenance_missing,
            "assessed_units": list(self.assessed_units),
        }

    def __getitem__(self, key: str) -> Any:
        return self.to_dict()[key]

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> TextUnitOperationTrace:
        return cls(
            op=str(data["op"]),
            run_id=str(data["run_id"]),
            invocation_id=str(data["invocation_id"]),
            result=dict(data.get("result") or {}),
            units_materialized=bool(data.get("units_materialized")),
            assessment_before_units=bool(data.get("assessment_before_units")),
            coverage_gaps=tuple(data.get("coverage_gaps") or ()),
            truncation_without_receipt=bool(data.get("truncation_without_receipt")),
            ledgers=tuple(data.get("ledgers") or ()),
            ledger_before_provider=bool(data.get("ledger_before_provider")),
            reader_chunking=bool(data.get("reader_chunking")),
            traverse_bypass=bool(data.get("traverse_bypass")),
            provenance_missing=bool(data.get("provenance_missing")),
            assessed_units=tuple(data.get("assessed_units") or ()),
        )


def textunit_pipeline_check(trace: Any) -> list[str]:
    """Return violations; empty list means the traced pipeline is admissible.

    The trace is intentionally small and mechanical. It is not an admission
    decision and does not read content. Only a trace emitted by a textunit
    operation is evidence; a caller-built dict is not.
    """
    violations: list[str] = []
    if isinstance(trace, TextUnitOperationTrace):
        data: Mapping[str, Any] = trace.to_dict()
    elif isinstance(trace, Mapping):
        violations.append("trace was not emitted by a textunit operation")
        data = trace
    else:
        return ["trace was not emitted by a textunit operation"]

    if not data.get("units_materialized"):
        violations.append("no materialized TextUnit before assessment")
    if data.get("assessment_before_units"):
        violations.append("assessment ran before TextUnit materialization")
    if data.get("reader_chunking"):
        violations.append("reader-owned chunking/windowing in the pipeline")
    if data.get("traverse_bypass"):
        violations.append("Traverse bypass or direct OverGraph access")
    if data.get("truncation_without_receipt"):
        violations.append("silent truncation without typed gap/next_cursor")
    if data.get("coverage_gaps"):
        violations.append("unreceipted coverage gap")
    if data.get("provenance_missing"):
        violations.append("assessment/microtask missing unit locator/hash provenance")

    ledgers = data.get("ledgers", [])
    if len(ledgers) != 1:
        violations.append("pipeline must have exactly one ledger")
    if ledgers and "reader" in str(ledgers[0]).lower():
        violations.append("reader owns the ledger")
    if data.get("assessed_units") and not data.get("ledger_before_provider"):
        violations.append("provider call without SWE ledger entry")
    return violations
