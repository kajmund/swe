"""Minimal executable in-memory materialize/query/traverse/assess slice."""
from __future__ import annotations

import asyncio
import hashlib
import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from swe.graph_boundary import (
    MAX_LIMIT,
    EdgePattern,
    EdgeRecord,
    GraphBoundary,
    GraphMutation,
    GraphPath,
    InMemoryGraphAdapter,
    NodePattern,
    NodeRecord,
    PropertyFilter,
    UnsupportedCapabilityError,
)
from swe.budget import BudgetOutcome, BudgetRequest, RuntimeBudget
from swe.graph_operation import (
    GraphOperationRunner,
    MapCandidatesInputs,
    OperationBudget,
    OperationEnvelope,
    RunStoreOperationJournal,
)
from swe.run_store import MemoryRunStore
from swe.state_session import (
    StateSession,
    StateSessionError,
    ensure_no_pending_state_holds,
    scoped_identity,
)


class _MemoryLedger:
    def __init__(self) -> None:
        self.spent = 0

    def reserve(self, *, run_id: str, account: str, amount_milli: int, key: str) -> int:
        return 1

    def settle(self, *, reservation_id: int, spent_milli: int, key: str) -> None:
        self.spent += spent_milli

    def release(self, *, reservation_id: int, key: str) -> None:
        return None

    def lookup(self, *, key: str):
        return None

    def balance(self, *, account: str):
        return {"allocated_milli": 1000, "spent_milli": self.spent, "reserved_milli": 0}

    def events(self):
        return ()


class _FixedPolicy:
    def reserve(self, request: BudgetRequest) -> int:
        return 1

    def settle(self, request: BudgetRequest, outcome: BudgetOutcome) -> int:
        return 1 if outcome.ok else 0


from .gate import TextUnitOperationTrace
from .model import (
    Materialization,
    TextUnitCoverageError,
    TextUnitError,
    TextUnitGraphError,
    TextUnitNotFoundError,
    TextUnitRecord,
    TextUnitRelationError,
    TextUnitReplayError,
    _LOCATOR,
)

# Shared operation-journal namespace, not the caller's workflow run_id.
# Host stores that keep many runs in one file therefore have one TextUnit
# ledger key (`textunit:graph_operation`); hygiene must scan every journal id.
_LEDGER_RUN_ID = "textunit"
_LEDGER_NAMESPACE = "graph_operation"
_LEDGER_ID = f"{_LEDGER_RUN_ID}:{_LEDGER_NAMESPACE}"
TEXTUNIT_JOURNAL_RECEIPT_KIND = "swe.textunit.receipt.v1"
_UNIT_RECEIPT_FIELDS = (
    "unit_id",
    "source_uri",
    "document_version",
    "content_sha256",
    "raw_locator",
    "raw_text_sha256",
    "normalization_version",
    "normalized_locator",
    "coverage_sha256",
    "parser_version",
)
_ASSESS_RECEIPT_FIELDS = (
    "unit_id",
    "source_uri",
    "document_version",
    "content_sha256",
    "raw_locator",
    "raw_text_sha256",
)


def _jsonable(value: Any) -> Any:
    if isinstance(value, Mapping):
        return {str(key): _jsonable(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_jsonable(item) for item in value]
    return value


def _digest(payload: Mapping[str, Any]) -> str:
    encoded = json.dumps(_jsonable(payload), sort_keys=True, separators=(",", ":")).encode()
    return hashlib.sha256(encoded).hexdigest()


def _digest_properties(unit: TextUnitRecord) -> dict[str, Any]:
    """Record form for the materialize input digest.

    The stored graph properties omit an absent optional quote, but the
    materialize digest predates that omission and always included
    ``"quote": null``. Keep the digest form separate so existing journals
    remain replayable. The digest is not a stored TextUnit payload.
    """

    properties = unit.properties()
    properties.setdefault("quote", None)
    return properties


def _unit_receipt_from_mapping(data: Mapping[str, Any]) -> dict[str, Any]:
    """Compact identity/digest receipt. Never copies quote, tasks, or bytes."""

    receipt = {
        field: data.get(field) if data.get(field) is not None else ""
        for field in _UNIT_RECEIPT_FIELDS
    }
    receipt["unit_id"] = str(data.get("unit_id") or "")
    receipt["quote_present"] = data.get("quote") is not None
    properties = {
        key: value
        for key, value in data.items()
        if key != "quote"
    }
    if data.get("quote") is not None:
        # Digest includes quote when present so replay can detect graph
        # tampering; the quote bytes themselves are not stored.
        properties["quote"] = data["quote"]
    receipt["properties_digest"] = _digest(_jsonable(properties))
    relations = data.get("relations") or ()
    receipt["relation_targets"] = [
        {
            "type": str(rel.get("type") or "RELATED"),
            "target_unit_id": str(rel.get("target_unit_id") or ""),
        }
        for rel in relations
        if isinstance(rel, Mapping)
    ]
    return receipt


def _path_receipt_from_mapping(data: Mapping[str, Any]) -> dict[str, Any]:
    nodes = data.get("nodes") or ()
    edges = data.get("edges") or ()
    return {
        "node_ids": [str(node.get("node_id") or "") for node in nodes if isinstance(node, Mapping)],
        "node_digests": [
            _digest(_jsonable(node.get("properties") or {}))
            for node in nodes
            if isinstance(node, Mapping)
        ],
        "edges": [
            {
                "edge_id": str(edge.get("edge_id") or ""),
                "source_id": str(edge.get("source_id") or ""),
                "target_id": str(edge.get("target_id") or ""),
                "kind": str(edge.get("kind") or ""),
                "properties_digest": _digest(_jsonable(edge.get("properties") or {})),
            }
            for edge in edges
            if isinstance(edge, Mapping)
        ],
    }


def _compact_result(op: str, result: Mapping[str, Any]) -> dict[str, Any]:
    """Host-journal payload: ids, locators, hashes, counts, digests, receipt."""

    if op == "textunit.materialize.v1":
        units = [
            _unit_receipt_from_mapping(item)
            for item in result.get("units") or ()
            if isinstance(item, Mapping)
        ]
        return {
            "kind": TEXTUNIT_JOURNAL_RECEIPT_KIND,
            "document_version": result.get("document_version") or "",
            "document_length": result.get("document_length"),
            "decoded_length": result.get("decoded_length"),
            "unit_ids": [item["unit_id"] for item in units],
            "units": units,
        }
    if op == "textunit.query.v1":
        units = [
            _unit_receipt_from_mapping(item)
            for item in result.get("units") or ()
            if isinstance(item, Mapping)
        ]
        return {
            "kind": TEXTUNIT_JOURNAL_RECEIPT_KIND,
            "unit_ids": [item["unit_id"] for item in units],
            "units": units,
        }
    if op == "textunit.assess.v1":
        units = [
            _unit_receipt_from_mapping(item)
            for item in result.get("tasks") or ()
            if isinstance(item, Mapping)
        ]
        return {
            "kind": TEXTUNIT_JOURNAL_RECEIPT_KIND,
            "unit_ids": [item["unit_id"] for item in units],
            "units": units,
        }
    if op == "textunit.traverse.v1":
        return {
            "kind": TEXTUNIT_JOURNAL_RECEIPT_KIND,
            "next_cursor": result.get("next_cursor"),
            "boundary_traverse": result.get("boundary_traverse"),
            "paths": [
                _path_receipt_from_mapping(item)
                for item in result.get("items") or ()
                if isinstance(item, Mapping)
            ],
        }
    raise TextUnitError(f"cannot compact journal result for {op}")


def _receipt_from_event(op: str, result: Mapping[str, Any]) -> dict[str, Any]:
    if result.get("kind") == TEXTUNIT_JOURNAL_RECEIPT_KIND:
        return dict(result)
    return _compact_result(op, result)


def _journal_trace(trace: TextUnitOperationTrace, receipt: Mapping[str, Any]) -> dict[str, Any]:
    data = trace.to_dict()
    data["result"] = _jsonable(receipt)
    return data


def _replay_trace(event: Mapping[str, Any], result: Mapping[str, Any]) -> TextUnitOperationTrace:
    data = dict(event.get("trace") or {})
    data["result"] = _jsonable(result)
    return TextUnitOperationTrace.from_dict(data)


def _require_receipt_digest(value: Any, *, what: str) -> str:
    if not isinstance(value, str) or not value:
        raise TextUnitReplayError(f"recorded {what} is missing properties_digest")
    return value


def _relation_targets_from(relations: Any, *, recorded: bool) -> list[dict[str, str]]:
    if not isinstance(relations, (list, tuple)):
        if recorded:
            raise TextUnitReplayError("recorded invocation is missing relation_targets")
        raise TextUnitReplayError("authoritative graph TextUnit relations are not replayable")
    targets: list[dict[str, str]] = []
    for rel in relations:
        if not isinstance(rel, Mapping):
            raise TextUnitReplayError(
                "recorded invocation has a malformed relation target"
                if recorded
                else "authoritative graph TextUnit relations are not replayable"
            )
        targets.append(
            {
                "type": str(rel.get("type") or "RELATED"),
                "target_unit_id": str(rel.get("target_unit_id") or ""),
            }
        )
    return targets


def _replay_properties_payload(unit: TextUnitRecord, *, op: str) -> dict[str, Any]:
    """Digest payload that matches the compact receipt for ``op``.

    Assess journals the task shape, not the full unit properties, so replay
    hashes the same assess fields (including relations) rather than skipping
    the digest.
    """

    if op == "textunit.assess.v1":
        payload = {
            "unit_id": unit.unit_id,
            "source_uri": unit.source_uri,
            "document_version": unit.document_version,
            "content_sha256": unit.content_sha256,
            "raw_locator": unit.raw_locator,
            "raw_text_sha256": unit.raw_text_sha256,
            "relations": [dict(rel) for rel in unit.relations],
        }
        if unit.quote is not None:
            payload["quote"] = unit.quote
        return payload
    return unit.properties()


def _verify_unit_against_receipt(
    unit: TextUnitRecord,
    receipt: Mapping[str, Any],
    *,
    op: str,
) -> None:
    fields = _ASSESS_RECEIPT_FIELDS if op == "textunit.assess.v1" else _UNIT_RECEIPT_FIELDS
    for field in fields:
        if field not in receipt:
            raise TextUnitReplayError(
                f"recorded TextUnit {receipt.get('unit_id') or unit.unit_id} is missing {field}"
            )
        expected = receipt.get(field)
        actual = getattr(unit, field)
        if str(actual) != str(expected if expected is not None else ""):
            raise TextUnitReplayError(
                f"authoritative graph TextUnit {unit.unit_id} {field} mismatch"
            )
    if "quote_present" not in receipt:
        raise TextUnitReplayError(
            f"recorded TextUnit {unit.unit_id} is missing quote_present"
        )
    if (unit.quote is not None) != bool(receipt.get("quote_present")):
        raise TextUnitReplayError(
            f"authoritative graph TextUnit {unit.unit_id} quote presence mismatch"
        )
    expected_targets = _relation_targets_from(receipt.get("relation_targets"), recorded=True)
    actual_targets = _relation_targets_from(list(unit.relations), recorded=False)
    if expected_targets != actual_targets:
        raise TextUnitReplayError(
            f"authoritative graph TextUnit {unit.unit_id} relation_targets mismatch"
        )
    expected_digest = _require_receipt_digest(
        receipt.get("properties_digest"),
        what=f"TextUnit {unit.unit_id}",
    )
    actual_digest = _digest(_jsonable(_replay_properties_payload(unit, op=op)))
    if actual_digest != expected_digest:
        raise TextUnitReplayError(
            f"authoritative graph TextUnit {unit.unit_id} digest mismatch"
        )


def _decode_source(source_bytes: bytes) -> str:
    try:
        return source_bytes.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise TextUnitCoverageError("source_bytes is not valid UTF-8") from exc


def _spans_from_units(units: Sequence[Any]) -> list[tuple[int, int]]:
    spans: list[tuple[int, int]] = []
    for unit in units:
        locator = unit.get("raw_locator") if isinstance(unit, Mapping) else getattr(unit, "raw_locator", None)
        if not isinstance(locator, str):
            continue
        match = _LOCATOR.fullmatch(locator)
        if match is None:
            continue
        spans.append((int(match.group(1)), int(match.group(2))))
    spans.sort()
    return spans


def _flags_from_result(
    op: str, result: Mapping[str, Any]
) -> tuple[tuple[tuple[int, int], ...], bool, bool, bool]:
    """Coverage and bypass flags from the operation result, not from constants."""
    reader_chunking = bool(result.get("reader_chunks") or result.get("windows"))
    if op == "textunit.traverse.v1":
        traverse_bypass = result.get("boundary_traverse") is not True
    else:
        traverse_bypass = bool(result.get("direct_overgraph"))
    document_length = result.get("document_length")
    decoded_length = result.get("decoded_length")
    if not isinstance(document_length, int) and not isinstance(decoded_length, int):
        return (), False, reader_chunking, traverse_bypass
    full = decoded_length if isinstance(decoded_length, int) else document_length
    assert isinstance(full, int)
    gaps: list[tuple[int, int]] = []
    cursor = 0
    for start, end in _spans_from_units(result.get("units") or ()):
        if start > cursor:
            gaps.append((cursor, start))
        elif start < cursor:
            gaps.append((start, cursor))
        cursor = max(cursor, end)
    if cursor < full:
        gaps.append((cursor, full))
    if (
        isinstance(document_length, int)
        and isinstance(decoded_length, int)
        and document_length != decoded_length
        and document_length < decoded_length
        and (document_length, decoded_length) not in gaps
    ):
        gaps.append((document_length, decoded_length))
    length_mismatch = (
        isinstance(document_length, int)
        and isinstance(decoded_length, int)
        and document_length != decoded_length
    )
    uncovered = cursor != full or length_mismatch
    receipt = bool(result.get("typed_gaps") or result.get("gap_receipts"))
    return tuple(gaps), uncovered and not receipt, reader_chunking, traverse_bypass


def _require_id(value: str, name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise TextUnitError(f"{name} must be a non-empty string")
    return value


@dataclass(frozen=True, slots=True)
class AssessmentTask:
    unit_id: str
    source_uri: str
    document_version: str
    content_sha256: str
    raw_locator: str
    raw_text_sha256: str
    quote: str | None
    relations: tuple[dict[str, Any], ...]


class TextUnitQueryResult(tuple):
    def __new__(cls, items, *, replayed: bool, trace: TextUnitOperationTrace):
        result = super().__new__(cls, tuple(items))
        result.replayed = replayed
        result.trace = trace
        return result


class TextUnitAssessResult(tuple):
    def __new__(cls, items, *, replayed: bool, trace: TextUnitOperationTrace):
        result = super().__new__(cls, tuple(items))
        result.replayed = replayed
        result.trace = trace
        return result


@dataclass(frozen=True, slots=True)
class TextUnitPage:
    items: tuple[Any, ...]
    next_cursor: str | None
    replayed: bool
    trace: TextUnitOperationTrace


class TextUnitStore:
    """In-memory SWE-owned store over GraphBoundary; no reader chunking."""

    def __init__(
        self,
        boundary: GraphBoundary | None = None,
        graph_id: str = "textunits",
        run_store: Any | None = None,
        runtime_budget: RuntimeBudget | None = None,
    ) -> None:
        self.boundary = boundary or GraphBoundary(InMemoryGraphAdapter())
        self.graph_id = graph_id
        self.events: list[dict[str, Any]] = []
        self._units: dict[str, TextUnitRecord] = {}
        self._last_trace: TextUnitOperationTrace | None = None
        self._journal: list[dict[str, Any]] = []
        self._run_store = run_store if run_store is not None else MemoryRunStore()
        self._runtime_budget = (
            runtime_budget
            if runtime_budget is not None
            else RuntimeBudget(_MemoryLedger(), _FixedPolicy(), account="textunit")
        )
        self._ledger = self._runtime_budget.ledger

    async def open(self) -> None:
        await self.boundary.open_graph(self.graph_id)

    async def materialize(
        self,
        units: Sequence[TextUnitRecord],
        *,
        document_length: int,
        source_bytes: bytes | None = None,
        run_id: str = "textunit",
        invocation_id: str = "materialize",
    ) -> Materialization:
        if document_length < 0:
            raise TextUnitCoverageError("document_length must be non-negative")
        decoded = ""
        if not units:
            if document_length != 0:
                raise TextUnitCoverageError("no units for non-empty document")
            if source_bytes is not None:
                decoded = _decode_source(source_bytes)
                if len(decoded) != 0:
                    raise TextUnitCoverageError("document_length does not match the decoded source")
        else:
            decoded = self._validate_coverage(units, document_length=document_length, source_bytes=source_bytes)
            self._validate_relations(units)
        run_id = _require_id(run_id, "run_id")
        invocation_id = _require_id(invocation_id, "invocation_id")
        op = "textunit.materialize.v1"
        digest = _digest({
            "document_length": document_length,
            "source_sha256": hashlib.sha256(source_bytes).hexdigest() if source_bytes is not None else None,
            "units": [_digest_properties(unit) for unit in units],
        })
        session = await self._resolve_state_session(run_id)
        session_id = session.session_id if session is not None else ""
        logical_budget_id = self.budget_invocation_id(op, run_id, invocation_id)
        effective_budget_id = self.budget_invocation_id(
            op, run_id, invocation_id, session_id=session_id
        )
        if session is not None:
            ensure_no_pending_state_holds(
                self._runtime_budget,
                run_id=run_id,
                logical_invocation_id=logical_budget_id,
                state_session=session_id,
                invocation_id=effective_budget_id,
            )
        saved = await self._saved(run_id, invocation_id, op, digest, session_id=session_id)
        if saved is not None:
            return await self._replay_materialization(saved)
        if units and self.boundary.graph_id is not None and self.boundary.graph_id != self.graph_id:
            raise TextUnitGraphError(f"active graph {self.boundary.graph_id!r} != store graph {self.graph_id!r}")
        reservation = self._reserve(run_id, invocation_id, op, session_id=session_id)
        effect_started = False
        settlement_started = False
        settled = False
        try:
            if units:
                effect_started = True
                if self.boundary.graph_id is None:
                    await self.open()
                mutations = [GraphMutation.upsert_node(NodeRecord(unit.unit_id, ("TextUnit",), unit.properties())) for unit in units]
                for unit in units:
                    for i, rel in enumerate(unit.relations):
                        target = rel.get("target_unit_id")
                        mutations.append(GraphMutation.upsert_edge(EdgeRecord(
                            edge_id=f"{unit.unit_id}:{rel.get('type', 'RELATED')}:{target}:{i}",
                            source_id=unit.unit_id, target_id=str(target),
                            kind=str(rel.get("type", "RELATED")),
                            properties=dict(rel.get("properties") or {}),
                        )))
                await self.boundary.mutate(*mutations)
                for unit in units:
                    self._units[unit.unit_id] = unit
            result = {
                "document_version": units[0].document_version if units else "",
                "document_length": document_length,
                "decoded_length": len(decoded) if units or source_bytes is not None else 0,
                "units": [_jsonable(unit.properties()) for unit in units],
            }
            trace = self._emit(op=op, run_id=run_id, invocation_id=invocation_id, result=result)
            effect_started = True
            await self._require_session_unchanged(session_id, run_id)
            await self._finish(
                run_id, invocation_id, op, digest, result, trace,
                {"op": op, "count": len(units), "units": [unit.unit_id for unit in units]},
                session_id=session_id,
            )
            settlement_started = True
            self._settle(reservation)
            settled = True
            return Materialization(
                document_version=units[0].document_version if units else "",
                units=tuple(units),
                replayed=False,
                trace=trace,
            )
        except BaseException as exc:
            if not settled:
                self._abort_reservation(
                    reservation,
                    effect_started=effect_started,
                    settlement_started=settlement_started,
                    error=exc,
                )
            raise

    def _validate_coverage(
        self,
        units: Sequence[TextUnitRecord],
        *,
        document_length: int,
        source_bytes: bytes | None,
    ) -> str:
        sources = {(unit.source_uri, unit.document_version, unit.content_sha256) for unit in units}
        if len(sources) != 1:
            raise TextUnitCoverageError("all units must share source_uri/document_version")
        seen: set[str] = set()
        spans: list[tuple[int, int]] = []
        for unit in units:
            if unit.unit_id in seen:
                raise TextUnitCoverageError(f"duplicate unit_id {unit.unit_id}")
            seen.add(unit.unit_id)
            match = _LOCATOR.fullmatch(unit.raw_locator)
            assert match is not None
            start, end = int(match.group(1)), int(match.group(2))
            if start < 0 or end > document_length:
                raise TextUnitCoverageError("unit span outside document_length")
            spans.append((start, end))
        spans.sort()
        cursor = 0
        for start, end in spans:
            if start != cursor:
                raise TextUnitCoverageError("interior coverage gap or overlap")
            cursor = end
        if cursor != document_length:
            raise TextUnitCoverageError("units do not cover the declared document length")
        if source_bytes is None:
            raise TextUnitCoverageError("preserved source bytes are required to verify content_sha256")
        digest = hashlib.sha256(source_bytes).hexdigest()
        if any(unit.content_sha256 != digest for unit in units):
            raise TextUnitCoverageError("unit content_sha256 does not match source bytes")
        if len({unit.content_sha256 for unit in units}) != 1:
            raise TextUnitCoverageError("mixed content_sha256 in one materialization")
        decoded = _decode_source(source_bytes)
        if len(decoded) != document_length:
            raise TextUnitCoverageError("document_length does not match the decoded source")
        for unit in units:
            match = _LOCATOR.fullmatch(unit.raw_locator)
            assert match is not None
            start, end = int(match.group(1)), int(match.group(2))
            if end > len(decoded):
                raise TextUnitCoverageError("raw locator exceeds the decoded source")
            raw_text = decoded[start:end]
            if hashlib.sha256(raw_text.encode("utf-8")).hexdigest() != unit.raw_text_sha256:
                raise TextUnitCoverageError("raw locator does not match raw_text_sha256 over decoded text")
            if unit.quote is not None and raw_text != unit.quote:
                raise TextUnitCoverageError("raw locator does not re-slice decoded source text")
            if (
                not unit.normalized_locator
                or not unit.coverage_sha256
                or not unit.normalization_version
                or not unit.parser_version
            ):
                raise TextUnitCoverageError("normalization metadata is required")
            normalized = " ".join(raw_text.split())
            normalized_match = _LOCATOR.fullmatch(unit.normalized_locator)
            assert normalized_match is not None
            norm_start, norm_end = int(normalized_match.group(1)), int(normalized_match.group(2))
            if norm_start < 0 or norm_end > len(normalized) or normalized[norm_start:norm_end] != normalized:
                raise TextUnitCoverageError("normalized_locator must cover the unit-relative normalized text")
            if hashlib.sha256(normalized.encode("utf-8")).hexdigest() != unit.coverage_sha256:
                raise TextUnitCoverageError("coverage_sha256 does not match normalized text")
        return decoded

    @staticmethod
    def _validate_relations(units: Sequence[TextUnitRecord]) -> None:
        ids = {unit.unit_id for unit in units}
        for unit in units:
            for rel in unit.relations:
                if rel.get("target_unit_id") not in ids:
                    raise TextUnitRelationError(
                        f"external relation target {rel.get('target_unit_id')!r} is not materialized"
                    )

    async def query(
        self,
        unit_ids: Sequence[str],
        *,
        run_id: str = "textunit",
        invocation_id: str = "query",
    ) -> TextUnitQueryResult:
        run_id = _require_id(run_id, "run_id")
        invocation_id = _require_id(invocation_id, "invocation_id")
        op = "textunit.query.v1"
        digest = _digest({"unit_ids": list(unit_ids)})
        session = await self._resolve_state_session(run_id)
        session_id = session.session_id if session is not None else ""
        logical_budget_id = self.budget_invocation_id(op, run_id, invocation_id)
        effective_budget_id = self.budget_invocation_id(
            op, run_id, invocation_id, session_id=session_id
        )
        if session is not None:
            ensure_no_pending_state_holds(
                self._runtime_budget,
                run_id=run_id,
                logical_invocation_id=logical_budget_id,
                state_session=session_id,
                invocation_id=effective_budget_id,
            )
        saved = await self._saved(run_id, invocation_id, op, digest, session_id=session_id)
        if saved is not None:
            return await self._replay_query(saved)
        reservation = self._reserve(run_id, invocation_id, op, session_id=session_id)
        effect_started = False
        settlement_started = False
        settled = False
        try:
            effect_started = True
            found = await self._find_units(unit_ids)
            result = {"units": [_jsonable(unit.properties()) for unit in found]}
            trace = self._emit(
                op=op,
                run_id=run_id,
                invocation_id=invocation_id,
                result=result,
                units_materialized=self._exact_requested_units(unit_ids, found),
            )
            effect_started = True
            await self._require_session_unchanged(session_id, run_id)
            await self._finish(
                run_id, invocation_id, op, digest, result, trace, session_id=session_id
            )
            settlement_started = True
            self._settle(reservation)
            settled = True
            return TextUnitQueryResult(found, replayed=False, trace=trace)
        except BaseException as exc:
            if not settled:
                self._abort_reservation(
                    reservation,
                    effect_started=effect_started,
                    settlement_started=settlement_started,
                    error=exc,
                )
            raise

    async def traverse(
        self,
        start_ids: Sequence[str],
        *,
        max_depth: int = 1,
        run_id: str = "textunit",
        invocation_id: str = "traverse",
    ) -> TextUnitPage:
        run_id = _require_id(run_id, "run_id")
        invocation_id = _require_id(invocation_id, "invocation_id")
        op = "textunit.traverse.v1"
        digest = _digest({"start_ids": list(start_ids), "max_depth": max_depth})
        session = await self._resolve_state_session(run_id)
        session_id = session.session_id if session is not None else ""
        logical_budget_id = self.budget_invocation_id(op, run_id, invocation_id)
        effective_budget_id = self.budget_invocation_id(
            op, run_id, invocation_id, session_id=session_id
        )
        if session is not None:
            ensure_no_pending_state_holds(
                self._runtime_budget,
                run_id=run_id,
                logical_invocation_id=logical_budget_id,
                state_session=session_id,
                invocation_id=effective_budget_id,
            )
        saved = await self._saved(run_id, invocation_id, op, digest, session_id=session_id)
        if saved is not None:
            return await self._replay_page(saved)
        if not self.boundary.capabilities.traverse:
            raise UnsupportedCapabilityError("traverse", adapter="textunit-store")
        reservation = self._reserve(run_id, invocation_id, op, session_id=session_id)
        effect_started = False
        settlement_started = False
        settled = False
        try:
            effect_started = True
            page = await self.boundary.traverse(start_ids, max_depth=max_depth)
            result = {
                "items": [_jsonable(_path_to_json(item)) for item in page.items],
                "next_cursor": page.next_cursor,
                "boundary_traverse": True,
            }
            trace = self._emit(op=op, run_id=run_id, invocation_id=invocation_id, result=result)
            effect_started = True
            await self._require_session_unchanged(session_id, run_id)
            await self._finish(
                run_id, invocation_id, op, digest, result, trace, session_id=session_id
            )
            settlement_started = True
            self._settle(reservation)
            settled = True
            return TextUnitPage(items=page.items, next_cursor=page.next_cursor, replayed=False, trace=trace)
        except BaseException as exc:
            if not settled:
                self._abort_reservation(
                    reservation,
                    effect_started=effect_started,
                    settlement_started=settlement_started,
                    error=exc,
                )
            raise

    @staticmethod
    def budget_invocation_id(
        op: str,
        run_id: str,
        invocation_id: str,
        *,
        session_id: str = "",
    ) -> str:
        """Stable host-reconciliation id for every TextUnit budget request.

        The id is unique per ``(op, run_id, invocation_id)`` within the
        RuntimeBudget account and stable across retries/resume of the same
        verified execution-state session.  An empty session keeps the legacy
        unscoped id. It is passed as ``OperationEnvelope.budget_invocation_id``,
        so it never changes the envelope idempotency key or the graph-operation
        journal/replay key.
        """

        return scoped_identity(
            f"{op}:{run_id}:{invocation_id}",
            purpose="textunit_budget",
            session_id=session_id,
        )

    async def map_units(self, unit_ids: Sequence[str], *, run_id: str, invocation_id: str):
        """Use the existing graph.map_candidates.v1 envelope for unit-id mapping."""
        runtime_budget = self._runtime_budget
        runner = GraphOperationRunner(
            self.boundary,
            journal=RunStoreOperationJournal(self._run_store, run_id),
            authorized_scopes={"textunit"},
            budget=runtime_budget,
        )
        envelope = OperationEnvelope.map_candidates(
            MapCandidatesInputs(
                graph_id=self.graph_id,
                candidate_ids=tuple(unit_ids),
                candidate_field="unit_id",
                kinds=("TextUnit",),
                limit=100,
            ),
            auth_scope="textunit",
            run_id=run_id,
            invocation_id=invocation_id,
            budget=OperationBudget(account=self._runtime_budget.account),
            budget_invocation_id=self.budget_invocation_id(
                "graph.map_candidates.v1", run_id, invocation_id
            ),
        )
        return await runner.run(envelope)

    async def assess(
        self,
        unit_ids: Sequence[str],
        *,
        run_id: str = "textunit",
        invocation_id: str = "assess",
    ) -> TextUnitAssessResult:
        run_id = _require_id(run_id, "run_id")
        invocation_id = _require_id(invocation_id, "invocation_id")
        op = "textunit.assess.v1"
        digest = _digest({"unit_ids": list(unit_ids)})
        session = await self._resolve_state_session(run_id)
        session_id = session.session_id if session is not None else ""
        logical_budget_id = self.budget_invocation_id(op, run_id, invocation_id)
        effective_budget_id = self.budget_invocation_id(
            op, run_id, invocation_id, session_id=session_id
        )
        if session is not None:
            ensure_no_pending_state_holds(
                self._runtime_budget,
                run_id=run_id,
                logical_invocation_id=logical_budget_id,
                state_session=session_id,
                invocation_id=effective_budget_id,
            )
        saved = await self._saved(run_id, invocation_id, op, digest, session_id=session_id)
        if saved is not None:
            return await self._replay_assess(saved)
        reservation = self._reserve(run_id, invocation_id, op, session_id=session_id)
        effect_started = False
        graph_io = [False]
        settlement_started = False
        settled = False
        try:
            found = await self._find_units(unit_ids, graph_io=graph_io)
            effect_started = graph_io[0]
            found_ids = {unit.unit_id for unit in found}
            missing = [unit_id for unit_id in unit_ids if unit_id not in found_ids]
            if missing:
                error = TextUnitNotFoundError(
                    f"not materialized: {', '.join(missing)}"
                )
                if graph_io[0]:
                    self._abort_reservation(
                        reservation,
                        effect_started=True,
                        settlement_started=False,
                        error=error,
                    )
                else:
                    self._release(reservation)
                reservation = None
                raise error
            tasks = tuple(
                AssessmentTask(
                    unit_id=unit.unit_id, source_uri=unit.source_uri, document_version=unit.document_version,
                    content_sha256=unit.content_sha256, raw_locator=unit.raw_locator,
                    raw_text_sha256=unit.raw_text_sha256, quote=unit.quote,
                    relations=tuple(dict(rel) for rel in unit.relations),
                )
                for unit in found
            )
            result = {"tasks": [_jsonable(_task_to_json(task)) for task in tasks]}
            trace = self._emit(
                op=op,
                run_id=run_id,
                invocation_id=invocation_id,
                result=result,
                assessed_units=tuple(task.unit_id for task in tasks),
                ledger_before_provider=True,
                units_materialized=self._exact_requested_units(unit_ids, found),
            )
            effect_started = True
            await self._require_session_unchanged(session_id, run_id)
            await self._finish(
                run_id, invocation_id, op, digest, result, trace,
                {"op": op, "units": [unit.unit_id for unit in found]},
                session_id=session_id,
            )
            settlement_started = True
            self._settle(reservation)
            settled = True
            return TextUnitAssessResult(tasks, replayed=False, trace=trace)
        except BaseException as exc:
            if not settled and reservation is not None:
                self._abort_reservation(
                    reservation,
                    effect_started=effect_started or graph_io[0],
                    settlement_started=settlement_started,
                    error=exc,
                )
            raise

    async def _find_units(
        self,
        unit_ids: Sequence[str],
        *,
        graph_io: list[bool] | None = None,
    ) -> list[TextUnitRecord]:
        found: list[TextUnitRecord] = []
        for unit_id in unit_ids:
            if unit_id in self._units:
                found.append(self._units[unit_id])
                continue
            if self.boundary.graph_id is None:
                continue
            if graph_io is not None:
                graph_io[0] = True
            page = await self.boundary.query_nodes(NodePattern(
                kinds=frozenset({"TextUnit"}),
                properties=(PropertyFilter("unit_id", "eq", unit_id),),
            ))
            for node in page.items:
                found.append(self._from_node(node))
        return found

    def _journal_for_ledger(self) -> RunStoreOperationJournal:
        return RunStoreOperationJournal(self._run_store, _LEDGER_RUN_ID, namespace=_LEDGER_NAMESPACE)

    async def _resolve_state_session(self, run_id: str) -> StateSession | None:
        if not getattr(self.boundary, "state_session_required", False):
            return None
        if self.boundary.graph_id is None:
            await self.open()
        return await self.boundary.resolve_state_session(run_id)

    async def _require_session_unchanged(self, session_id: str, run_id: str) -> None:
        if not session_id:
            return
        try:
            current = await self._resolve_state_session(run_id)
        except Exception as exc:  # noqa: BLE001 - lost session during effect is unknown
            raise StateSessionError(
                f"state session changed during operation: {exc}",
                reason="state_session_changed",
            ) from exc
        if current is None or current.session_id != session_id:
            raise StateSessionError(
                "state session changed during operation",
                reason="state_session_changed",
            )

    def _journal_key(self, run_id: str, invocation_id: str, session_id: str) -> str:
        return scoped_identity(
            f"{run_id}:{invocation_id}",
            purpose="textunit_journal",
            session_id=session_id,
        )

    async def _saved(
        self,
        run_id: str,
        invocation_id: str,
        op: str,
        digest: str,
        *,
        session_id: str = "",
    ) -> dict[str, Any] | None:
        events = await self._journal_for_ledger().read(
            self._journal_key(run_id, invocation_id, session_id)
        )
        if not events:
            return None
        event = events[-1]
        if event.get("op") != op or event.get("input_digest") != digest:
            raise TextUnitError("recorded invocation does not match this call")
        trace_data = event.get("trace")
        if not isinstance(trace_data, Mapping) or not isinstance(event.get("result"), Mapping):
            raise TextUnitError("recorded invocation has no replayable result")
        return event

    async def _finish(
        self,
        run_id: str,
        invocation_id: str,
        op: str,
        digest: str,
        result: Mapping[str, Any],
        trace: TextUnitOperationTrace,
        memory_event: Mapping[str, Any] | None = None,
        *,
        session_id: str = "",
    ) -> None:
        receipt = _compact_result(op, result)
        await self._journal_for_ledger().append(self._journal_key(run_id, invocation_id, session_id), {
            "op": op,
            "run_id": run_id,
            "invocation_id": invocation_id,
            "input_digest": digest,
            "result": receipt,
            "trace": _journal_trace(trace, receipt),
        })
        if memory_event is not None:
            self._journal.append(dict(memory_event))

    @staticmethod
    def _exact_requested_units(
        unit_ids: Sequence[str], found: Sequence[TextUnitRecord]
    ) -> bool:
        """True only when live reads returned every requested unit exactly once.

        This covers graph-backed units after restart or verified import without
        relying on the process-local ``_units`` cache. Empty requests, missing
        or extra/duplicate nodes, and mismatched unit ids stay false; session
        validation still happens before any graph read.
        """

        requested = list(unit_ids)
        if not requested or len(found) != len(requested):
            return False
        return [unit.unit_id for unit in found] == requested

    def _emit(
        self,
        *,
        op: str,
        run_id: str,
        invocation_id: str,
        result: Mapping[str, Any],
        assessed_units: tuple[str, ...] = (),
        ledger_before_provider: bool = False,
        units_materialized: bool | None = None,
    ) -> TextUnitOperationTrace:
        stored = _jsonable(result)
        gaps, truncation, reader_chunking, traverse_bypass = _flags_from_result(op, stored)
        materialized = bool(self._units) if units_materialized is None else bool(units_materialized)
        trace = TextUnitOperationTrace(
            op=op,
            run_id=run_id,
            invocation_id=invocation_id,
            result=stored,
            units_materialized=materialized,
            assessment_before_units=False,
            coverage_gaps=gaps,
            truncation_without_receipt=truncation,
            ledgers=(_LEDGER_ID,),
            ledger_before_provider=ledger_before_provider,
            reader_chunking=reader_chunking,
            traverse_bypass=traverse_bypass,
            provenance_missing=False,
            assessed_units=assessed_units,
        )
        self._last_trace = trace
        return trace

    def _reserve(
        self, run_id: str, invocation_id: str, op: str, *, session_id: str = ""
    ):
        return self._runtime_budget.reserve(BudgetRequest(
            run_id=run_id,
            invocation_id=self.budget_invocation_id(
                op, run_id, invocation_id, session_id=session_id
            ),
            node_id=op,
            kind="textunit",
            name=op,
            input={"op": op, "run_id": run_id, "invocation_id": invocation_id},
            logical_invocation_id=self.budget_invocation_id(
                op, run_id, invocation_id
            ),
            state_session=session_id,
        ))

    def _settle(self, reservation: Any) -> None:
        if reservation is None:
            return
        self._runtime_budget.settle(reservation, BudgetOutcome(ok=True, value={"ok": True}))

    def _release(self, reservation: Any) -> None:
        if reservation is None:
            return
        self._runtime_budget.release(reservation)

    def _abort_reservation(
        self,
        reservation: Any,
        *,
        effect_started: bool,
        settlement_started: bool,
        error: BaseException,
    ) -> None:
        """Close a reservation on failure without releasing a possible charge.

        Pre-effect failures release the unused hold. Once graph I/O, journal
        persistence, or settlement has begun, the SWE RuntimeBudget contract
        keeps the hold pending or records a failure settlement; it is never
        released here.
        """

        if reservation is None:
            return
        if isinstance(error, StateSessionError):
            self._runtime_budget.mark_pending(reservation)
            return
        if settlement_started:
            self._runtime_budget.mark_pending(reservation)
            return
        if not effect_started:
            try:
                self._release(reservation)
            except Exception as release_error:  # noqa: BLE001 - keep original error
                error.add_note(f"budget release failed: {release_error}")
            return
        if isinstance(error, asyncio.CancelledError):
            self._runtime_budget.mark_pending(reservation)
            return
        payload = {
            "kind": getattr(error, "kind", "handler"),
            "message": str(error),
            "path": getattr(error, "path", ""),
        }
        try:
            self._runtime_budget.settle(
                reservation, BudgetOutcome(ok=False, error=payload)
            )
        except Exception as settle_error:  # noqa: BLE001 - keep original error
            error.add_note(f"budget settlement failed: {settle_error}")

    async def _ensure_graph_for_read(self) -> None:
        if self.boundary.graph_id is None:
            raise TextUnitReplayError("authoritative graph is not open")
        if self.boundary.graph_id != self.graph_id:
            raise TextUnitGraphError(
                f"active graph {self.boundary.graph_id!r} != store graph {self.graph_id!r}"
            )

    async def _load_nodes_by_ids(
        self,
        node_ids: Sequence[str],
        *,
        kinds: frozenset[str] = frozenset(),
    ) -> list[NodeRecord]:
        wanted = [str(node_id) for node_id in node_ids]
        if not wanted:
            return []
        await self._ensure_graph_for_read()
        found: dict[str, NodeRecord] = {}
        cursor: str | None = None
        pattern = NodePattern(kinds=kinds, ids=frozenset(wanted))
        while True:
            page = await self.boundary.query_nodes(
                pattern,
                limit=min(MAX_LIMIT, max(len(wanted), 1)),
                cursor=cursor,
            )
            for node in page.items:
                found[node.node_id] = node
                property_id = node.properties.get("unit_id")
                if property_id is not None:
                    found[str(property_id)] = node
            if page.next_cursor is None:
                break
            cursor = page.next_cursor
        missing = [node_id for node_id in wanted if node_id not in found]
        if missing:
            raise TextUnitReplayError(
                f"authoritative graph missing TextUnit(s): {', '.join(missing)}"
            )
        return [found[node_id] for node_id in wanted]

    async def _load_textunits_by_unit_ids(
        self,
        unit_ids: Sequence[str],
    ) -> list[NodeRecord]:
        """Replay lookup matches live query/assess: kind TextUnit + property unit_id.

        The working-graph node_id may be a durable host key and MUST NOT be
        required to equal ``unit_id``. Duplicate matches fail closed.
        """

        wanted = [str(unit_id) for unit_id in unit_ids]
        if not wanted:
            return []
        await self._ensure_graph_for_read()
        nodes: list[NodeRecord] = []
        for unit_id in wanted:
            found: dict[str, NodeRecord] = {}
            cursor: str | None = None
            pattern = NodePattern(
                kinds=frozenset({"TextUnit"}),
                properties=(PropertyFilter("unit_id", "eq", unit_id),),
            )
            while True:
                page = await self.boundary.query_nodes(
                    pattern,
                    limit=MAX_LIMIT,
                    cursor=cursor,
                )
                for node in page.items:
                    found[node.node_id] = node
                if page.next_cursor is None:
                    break
                cursor = page.next_cursor
            if not found:
                raise TextUnitReplayError(
                    f"authoritative graph missing TextUnit(s): {unit_id}"
                )
            if len(found) != 1:
                raise TextUnitReplayError(
                    f"authoritative graph has multiple TextUnit nodes for unit_id {unit_id}"
                )
            nodes.append(next(iter(found.values())))
        return nodes

    async def _rehydrate_units(
        self,
        receipts: Sequence[Mapping[str, Any]],
        *,
        op: str,
    ) -> list[TextUnitRecord]:
        unit_ids = [str(item.get("unit_id") or "") for item in receipts]
        if any(not unit_id for unit_id in unit_ids):
            raise TextUnitReplayError("recorded invocation is missing unit ids")
        nodes = await self._load_textunits_by_unit_ids(unit_ids)
        units: list[TextUnitRecord] = []
        for node, receipt in zip(nodes, receipts, strict=True):
            try:
                unit = self._from_node(node)
            except (KeyError, TypeError, TextUnitError) as exc:
                raise TextUnitReplayError(
                    f"authoritative graph TextUnit {receipt.get('unit_id')} is not replayable"
                ) from exc
            _verify_unit_against_receipt(unit, receipt, op=op)
            self._units[unit.unit_id] = unit
            units.append(unit)
        return units

    async def _load_edge(
        self,
        spec: Mapping[str, Any],
    ) -> EdgeRecord:
        edge_id = str(spec.get("edge_id") or "")
        source_id = str(spec.get("source_id") or "")
        target_id = str(spec.get("target_id") or "")
        kind = str(spec.get("kind") or "")
        if not edge_id or not source_id or not target_id or not kind:
            raise TextUnitReplayError("recorded traverse path is missing edge identity")
        page = await self.boundary.query_edges(
            EdgePattern(
                kinds=frozenset({kind}),
                source_id=source_id,
                target_id=target_id,
            )
        )
        expected = _require_receipt_digest(
            spec.get("properties_digest"),
            what=f"edge {edge_id}",
        )
        for edge in page.items:
            if edge.edge_id != edge_id:
                continue
            actual = _digest(_jsonable(dict(edge.properties)))
            if actual != expected:
                raise TextUnitReplayError(
                    f"authoritative graph edge {edge_id} digest mismatch"
                )
            return edge
        raise TextUnitReplayError(f"authoritative graph missing edge {edge_id}")

    async def _rehydrate_paths(
        self, receipts: Sequence[Mapping[str, Any]]
    ) -> list[GraphPath]:
        if not receipts:
            return []
        await self._ensure_graph_for_read()
        paths: list[GraphPath] = []
        for spec in receipts:
            node_ids = [str(item) for item in spec.get("node_ids") or ()]
            nodes = await self._load_nodes_by_ids(node_ids) if node_ids else []
            expected_digests = spec.get("node_digests")
            if not isinstance(expected_digests, (list, tuple)):
                raise TextUnitReplayError("recorded traverse path is missing node_digests")
            if len(expected_digests) != len(nodes):
                raise TextUnitReplayError(
                    "recorded traverse path node_digests length mismatch"
                )
            for node, expected in zip(nodes, expected_digests, strict=True):
                digest = _require_receipt_digest(
                    expected, what=f"node {node.node_id}"
                )
                actual = _digest(_jsonable(dict(node.properties)))
                if actual != digest:
                    raise TextUnitReplayError(
                        f"authoritative graph node {node.node_id} digest mismatch"
                    )
            edges = [await self._load_edge(item) for item in spec.get("edges") or ()]
            try:
                paths.append(GraphPath(nodes=tuple(nodes), edges=tuple(edges)))
            except Exception as exc:  # noqa: BLE001 - malformed graph path is fail-closed
                raise TextUnitReplayError("authoritative graph path is not replayable") from exc
        return paths

    async def _replay_materialization(self, event: Mapping[str, Any]) -> Materialization:
        receipt = _receipt_from_event(str(event["op"]), event["result"])
        unit_receipts = [item for item in receipt.get("units") or () if isinstance(item, Mapping)]
        if unit_receipts:
            units = tuple(await self._rehydrate_units(unit_receipts, op=str(event["op"])))
            live = {
                "document_version": receipt.get("document_version") or (units[0].document_version if units else ""),
                "document_length": receipt.get("document_length"),
                "decoded_length": receipt.get("decoded_length"),
                "units": [_jsonable(unit.properties()) for unit in units],
            }
        else:
            units = ()
            live = {
                "document_version": receipt.get("document_version") or "",
                "document_length": receipt.get("document_length"),
                "decoded_length": receipt.get("decoded_length"),
                "units": [],
            }
        trace = _replay_trace(event, live)
        self._last_trace = trace
        return Materialization(
            document_version=str(receipt.get("document_version") or (units[0].document_version if units else "")),
            units=units,
            replayed=True,
            trace=trace,
        )

    async def _replay_query(self, event: Mapping[str, Any]) -> TextUnitQueryResult:
        receipt = _receipt_from_event(str(event["op"]), event["result"])
        unit_receipts = [item for item in receipt.get("units") or () if isinstance(item, Mapping)]
        units = tuple(await self._rehydrate_units(unit_receipts, op=str(event["op"]))) if unit_receipts else ()
        live = {"units": [_jsonable(unit.properties()) for unit in units]}
        trace = _replay_trace(event, live)
        self._last_trace = trace
        return TextUnitQueryResult(units, replayed=True, trace=trace)

    async def _replay_assess(self, event: Mapping[str, Any]) -> TextUnitAssessResult:
        receipt = _receipt_from_event(str(event["op"]), event["result"])
        unit_receipts = [item for item in receipt.get("units") or () if isinstance(item, Mapping)]
        units = await self._rehydrate_units(unit_receipts, op=str(event["op"])) if unit_receipts else []
        tasks = tuple(
            AssessmentTask(
                unit_id=unit.unit_id,
                source_uri=unit.source_uri,
                document_version=unit.document_version,
                content_sha256=unit.content_sha256,
                raw_locator=unit.raw_locator,
                raw_text_sha256=unit.raw_text_sha256,
                quote=unit.quote,
                relations=tuple(dict(rel) for rel in unit.relations),
            )
            for unit in units
        )
        live = {"tasks": [_jsonable(_task_to_json(task)) for task in tasks]}
        trace = _replay_trace(event, live)
        self._last_trace = trace
        return TextUnitAssessResult(tasks, replayed=True, trace=trace)

    async def _replay_page(self, event: Mapping[str, Any]) -> TextUnitPage:
        receipt = _receipt_from_event(str(event["op"]), event["result"])
        path_receipts = [item for item in receipt.get("paths") or () if isinstance(item, Mapping)]
        items = tuple(await self._rehydrate_paths(path_receipts))
        live = {
            "items": [_jsonable(_path_to_json(item)) for item in items],
            "next_cursor": receipt.get("next_cursor"),
            "boundary_traverse": receipt.get("boundary_traverse"),
        }
        trace = _replay_trace(event, live)
        self._last_trace = trace
        return TextUnitPage(
            items=items,
            next_cursor=receipt.get("next_cursor"),
            replayed=True,
            trace=trace,
        )

    @property
    def gate_trace(self) -> TextUnitOperationTrace | dict[str, Any]:
        if self._last_trace is None:
            return {}
        return self._last_trace

    @property
    def journal(self) -> tuple[dict[str, Any], ...]:
        return tuple(self._journal)

    @staticmethod
    def _from_node(node: NodeRecord) -> TextUnitRecord:
        properties = node.properties
        return TextUnitRecord(
            unit_id=str(properties["unit_id"]), source_uri=str(properties["source_uri"]),
            document_version=str(properties["document_version"]), content_sha256=str(properties["content_sha256"]),
            raw_locator=str(properties["raw_locator"]), raw_text_sha256=str(properties["raw_text_sha256"]),
            quote=properties.get("quote"),
            normalization_version=str(properties.get("normalization_version") or ""),
            normalized_locator=str(properties.get("normalized_locator") or ""),
            coverage_sha256=str(properties.get("coverage_sha256") or ""),
            parser_version=str(properties.get("parser_version") or ""),
            structure=properties.get("structure") or {},
            relations=tuple(properties.get("relations") or ()),
        )


def _task_to_json(task: AssessmentTask) -> dict[str, Any]:
    return {
        "unit_id": task.unit_id,
        "source_uri": task.source_uri,
        "document_version": task.document_version,
        "content_sha256": task.content_sha256,
        "raw_locator": task.raw_locator,
        "raw_text_sha256": task.raw_text_sha256,
        "quote": task.quote,
        "relations": [dict(rel) for rel in task.relations],
    }


def _path_to_json(path: GraphPath) -> dict[str, Any]:
    return {
        "nodes": [
            {"node_id": node.node_id, "kinds": list(node.kinds), "properties": dict(node.properties)}
            for node in path.nodes
        ],
        "edges": [
            {
                "edge_id": edge.edge_id,
                "source_id": edge.source_id,
                "target_id": edge.target_id,
                "kind": edge.kind,
                "properties": dict(edge.properties),
            }
            for edge in path.edges
        ],
    }
