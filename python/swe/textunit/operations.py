"""Minimal executable in-memory materialize/query/traverse/assess slice."""
from __future__ import annotations

import asyncio
import hashlib
from dataclasses import dataclass
from typing import Any, Sequence

from swe.graph_boundary import (
    EdgeRecord,
    GraphBoundary,
    GraphMutation,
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

from .model import Materialization, TextUnitCoverageError, TextUnitGraphError, TextUnitNotFoundError, TextUnitRecord, TextUnitRelationError, _LOCATOR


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


class TextUnitStore:
    """In-memory SWE-owned store over GraphBoundary; no reader chunking."""

    def __init__(self, boundary: GraphBoundary | None = None, graph_id: str = "textunits") -> None:
        self.boundary = boundary or GraphBoundary(InMemoryGraphAdapter())
        self.graph_id = graph_id
        self.events: list[dict[str, Any]] = []
        self._units: dict[str, TextUnitRecord] = {}
        self._trace: dict[str, Any] = {}
        self._journal: list[dict[str, Any]] = []
        self._run_store = MemoryRunStore()
        self._ledger = _MemoryLedger()
        self._runtime_budget = RuntimeBudget(self._ledger, _FixedPolicy(), account="textunit")

    async def open(self) -> None:
        await self.boundary.open_graph(self.graph_id)

    async def materialize(self, units: Sequence[TextUnitRecord], *, document_length: int, source_bytes: bytes | None = None) -> Materialization:
        if document_length < 0:
            raise TextUnitCoverageError("document_length must be non-negative")
        if not units:
            if document_length == 0:
                return Materialization(document_version="", units=())
            raise TextUnitCoverageError("no units for non-empty document")
        sources = {(u.source_uri, u.document_version, u.content_sha256) for u in units}
        if len(sources) != 1:
            raise TextUnitCoverageError("all units must share source_uri/document_version")
        seen: set[str] = set()
        spans: list[tuple[int, int]] = []
        for unit in units:
            if unit.unit_id in seen:
                raise TextUnitCoverageError(f"duplicate unit_id {unit.unit_id}")
            seen.add(unit.unit_id)
            m = _LOCATOR.fullmatch(unit.raw_locator)
            assert m is not None
            start, end = int(m.group(1)), int(m.group(2))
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
        if source_bytes is not None:
            digest = hashlib.sha256(source_bytes).hexdigest()
            if any(u.content_sha256 != digest for u in units):
                raise TextUnitCoverageError("unit content_sha256 does not match source bytes")
            if len({u.content_sha256 for u in units}) != 1:
                raise TextUnitCoverageError("mixed content_sha256 in one materialization")
            try:
                decoded = source_bytes.decode("utf-8")
            except UnicodeDecodeError as exc:
                raise TextUnitCoverageError("source_bytes is not valid UTF-8") from exc
            for u in units:
                m = _LOCATOR.fullmatch(u.raw_locator)
                assert m is not None
                raw_text = decoded[int(m.group(1)):int(m.group(2))]
                if hashlib.sha256(raw_text.encode("utf-8")).hexdigest() != u.raw_text_sha256:
                    raise TextUnitCoverageError("raw locator does not match raw_text_sha256 over decoded text")
                if u.quote is not None and raw_text != u.quote:
                    raise TextUnitCoverageError("raw locator does not re-slice decoded source text")
                normalized = " ".join(raw_text.split())
                if u.normalized_locator:
                    nm = _LOCATOR.fullmatch(u.normalized_locator)
                    assert nm is not None
                    a, b = int(nm.group(1)), int(nm.group(2))
                    if a < 0 or b > len(normalized) or normalized[a:b] != normalized:
                        raise TextUnitCoverageError("normalized_locator must cover the unit-relative normalized text")
                if u.coverage_sha256 and hashlib.sha256(normalized.encode("utf-8")).hexdigest() != u.coverage_sha256:
                    raise TextUnitCoverageError("coverage_sha256 does not match normalized text")
                if not u.normalization_version or not u.parser_version:
                    raise TextUnitCoverageError("normalization_version and parser_version are required")
        if self.boundary.graph_id is None:
            await self.open()
        if self.boundary.graph_id != self.graph_id:
            raise TextUnitGraphError(f"active graph {self.boundary.graph_id!r} != store graph {self.graph_id!r}")
        ids = {u.unit_id for u in units}
        for unit in units:
            for rel in unit.relations:
                if rel.get("target_unit_id") not in ids:
                    raise TextUnitRelationError(f"external relation target {rel.get('target_unit_id')!r} is not materialized")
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
        self._trace = {"units_materialized": True, "coverage_gaps": [], "truncation_without_receipt": False,
                       "ledgers": ["swe:runstore"], "reader_chunking": False, "traverse_bypass": False,
                       "provenance_missing": False}
        self._journal.append({"op": "textunit.materialize.v1", "count": len(units), "units": [u.unit_id for u in units]})
        await self._record("textunit", "materialize", "textunit.materialize.v1", {"units": [u.unit_id for u in units]})
        return Materialization(document_version=units[0].document_version if units else "", units=tuple(units))

    async def _record(self, run_id: str, invocation_id: str, op: str, payload: dict[str, Any]) -> None:
        journal = RunStoreOperationJournal(self._run_store, run_id)
        await journal.append(f"{run_id}:{invocation_id}", {"op": op, **payload})

    async def query(self, unit_ids: Sequence[str], *, run_id: str = "textunit", invocation_id: str = "query") -> tuple[TextUnitRecord, ...]:
        out = []
        for uid in unit_ids:
            if uid in self._units:
                out.append(self._units[uid])
                continue
            page = await self.boundary.query_nodes(NodePattern(kinds=frozenset({"TextUnit"}), properties=(PropertyFilter("unit_id", "eq", uid),)))
            for node in page.items:
                out.append(self._from_node(node))
        await self._record(run_id, invocation_id, "textunit.query.v1", {"units": [u.unit_id for u in out]})
        return tuple(out)

    async def traverse(self, start_ids: Sequence[str], *, max_depth: int = 1):
        # Fail closed: do not return [] when the adapter lacks traversal.
        if not self.boundary.capabilities.traverse:
            raise UnsupportedCapabilityError("traverse", adapter="textunit-store")
        page = await self.boundary.traverse(start_ids, max_depth=max_depth)
        await self._record("textunit", "traverse", "textunit.traverse.v1", {"start": list(start_ids), "returned": len(page.items)})
        return page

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
            budget=OperationBudget(account="textunit"),
        )
        return await runner.run(envelope)

    async def assess(self, unit_ids: Sequence[str]) -> tuple[AssessmentTask, ...]:
        units = await self.query(unit_ids)
        found = {u.unit_id for u in units}
        missing = [uid for uid in unit_ids if uid not in found]
        if missing:
            raise TextUnitNotFoundError(f"not materialized: {', '.join(missing)}")
        self._journal.append({"op": "textunit.assess.v1", "units": [u.unit_id for u in units]})
        await self._record("textunit", "assess", "textunit.assess.v1", {"units": [u.unit_id for u in units]})
        return tuple(
            AssessmentTask(
                unit_id=u.unit_id, source_uri=u.source_uri, document_version=u.document_version,
                content_sha256=u.content_sha256, raw_locator=u.raw_locator,
                raw_text_sha256=u.raw_text_sha256, quote=u.quote,
                relations=tuple(dict(r) for r in u.relations),
            )
            for u in units
        )

    @property
    def gate_trace(self) -> dict[str, Any]:
        return dict(self._trace)

    @property
    def journal(self) -> tuple[dict[str, Any], ...]:
        return tuple(self._journal)

    @staticmethod
    def _from_node(node: NodeRecord) -> TextUnitRecord:
        p = node.properties
        return TextUnitRecord(
            unit_id=str(p["unit_id"]), source_uri=str(p["source_uri"]),
            document_version=str(p["document_version"]), content_sha256=str(p["content_sha256"]),
            raw_locator=str(p["raw_locator"]), raw_text_sha256=str(p["raw_text_sha256"]),
            quote=p.get("quote"),
            normalization_version=str(p.get("normalization_version") or ""),
            normalized_locator=str(p.get("normalized_locator") or ""),
            coverage_sha256=str(p.get("coverage_sha256") or ""),
            parser_version=str(p.get("parser_version") or ""),
            structure=p.get("structure") or {},
            relations=tuple(p.get("relations") or ()),
        )
