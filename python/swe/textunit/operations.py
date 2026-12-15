"""Minimal executable in-memory materialize/query/traverse/assess slice."""
from __future__ import annotations

import asyncio
import hashlib
import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from swe.graph_boundary import (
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
from .model import Materialization, TextUnitCoverageError, TextUnitError, TextUnitGraphError, TextUnitNotFoundError, TextUnitRecord, TextUnitRelationError, _LOCATOR

_LEDGER_RUN_ID = "textunit"
_LEDGER_NAMESPACE = "graph_operation"
_LEDGER_ID = f"{_LEDGER_RUN_ID}:{_LEDGER_NAMESPACE}"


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
    remain replayable.
    """

    properties = unit.properties()
    properties.setdefault("quote", None)
    return properties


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


def _unit_from_json(data: Mapping[str, Any]) -> TextUnitRecord:
    return TextUnitRecord(
        unit_id=str(data["unit_id"]),
        source_uri=str(data["source_uri"]),
        document_version=str(data["document_version"]),
        content_sha256=str(data["content_sha256"]),
        raw_locator=str(data["raw_locator"]),
        raw_text_sha256=str(data["raw_text_sha256"]),
        quote=data.get("quote"),
        normalization_version=str(data.get("normalization_version") or ""),
        normalized_locator=str(data.get("normalized_locator") or ""),
        coverage_sha256=str(data.get("coverage_sha256") or ""),
        parser_version=str(data.get("parser_version") or ""),
        structure=dict(data.get("structure") or {}),
        relations=tuple(dict(item) for item in data.get("relations") or ()),
    )


def _task_from_json(data: Mapping[str, Any]) -> AssessmentTask:
    return AssessmentTask(
        unit_id=str(data["unit_id"]),
        source_uri=str(data["source_uri"]),
        document_version=str(data["document_version"]),
        content_sha256=str(data["content_sha256"]),
        raw_locator=str(data["raw_locator"]),
        raw_text_sha256=str(data["raw_text_sha256"]),
        quote=data.get("quote"),
        relations=tuple(dict(item) for item in data.get("relations") or ()),
    )


def _path_from_json(data: Mapping[str, Any]) -> GraphPath:
    nodes = tuple(
        NodeRecord(str(node["node_id"]), tuple(node.get("kinds") or ()), dict(node.get("properties") or {}))
        for node in data["nodes"]
    )
    edges = tuple(
        EdgeRecord(
            edge_id=str(edge["edge_id"]),
            source_id=str(edge["source_id"]),
            target_id=str(edge["target_id"]),
            kind=str(edge["kind"]),
            properties=dict(edge.get("properties") or {}),
        )
        for edge in data.get("edges") or ()
    )
    return GraphPath(nodes=nodes, edges=edges)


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
            return self._materialization_from(saved)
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
            return self._query_from(saved)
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
            return self._page_from(saved)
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
            return self._assess_from(saved)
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
        self._last_trace = TextUnitOperationTrace.from_dict(trace_data)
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
        await self._journal_for_ledger().append(self._journal_key(run_id, invocation_id, session_id), {
            "op": op,
            "run_id": run_id,
            "invocation_id": invocation_id,
            "input_digest": digest,
            "result": _jsonable(result),
            "trace": trace.to_dict(),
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

    def _materialization_from(self, event: Mapping[str, Any]) -> Materialization:
        result = event["result"]
        units = tuple(_unit_from_json(item) for item in result.get("units") or ())
        return Materialization(
            document_version=str(result.get("document_version") or ""),
            units=units,
            replayed=True,
            trace=self._last_trace,
        )

    def _query_from(self, event: Mapping[str, Any]) -> TextUnitQueryResult:
        units = tuple(_unit_from_json(item) for item in event["result"].get("units") or ())
        assert self._last_trace is not None
        return TextUnitQueryResult(units, replayed=True, trace=self._last_trace)

    def _assess_from(self, event: Mapping[str, Any]) -> TextUnitAssessResult:
        tasks = tuple(_task_from_json(item) for item in event["result"].get("tasks") or ())
        assert self._last_trace is not None
        return TextUnitAssessResult(tasks, replayed=True, trace=self._last_trace)

    def _page_from(self, event: Mapping[str, Any]) -> TextUnitPage:
        result = event["result"]
        items = tuple(_path_from_json(item) for item in result.get("items") or ())
        assert self._last_trace is not None
        return TextUnitPage(
            items=items,
            next_cursor=result.get("next_cursor"),
            replayed=True,
            trace=self._last_trace,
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
