import asyncio
import hashlib
from dataclasses import replace

import pytest

from swe.graph_boundary import GraphBoundary, GraphCapabilities, InMemoryGraphAdapter, UnsupportedCapabilityError
from swe.graph_operation import RunStoreOperationJournal
from swe.textunit import TextUnitRecord, TextUnitStore, textunit_pipeline_check
from swe.textunit.model import TextUnitNotFoundError, TextUnitRelationError


def unit(uid, start, end, text):
    return TextUnitRecord(
        unit_id=uid,
        source_uri="contract:1",
        document_version="v1",
        content_sha256="a" * 64,
        raw_locator=f"chars:{start}-{end}",
        raw_text_sha256=hashlib.sha256(text.encode()).hexdigest(),
        quote=text,
        structure={"kind": "paragraph", "ordinal": start},
        relations=(),
    )


def test_materialize_query_assess_roundtrip():
    async def run():
        store = TextUnitStore()
        await store.open()
        units = [unit("u1", 0, 5, "alpha"), unit("u2", 5, 10, "beta")]
        m = await store.materialize(units, document_length=10)
        assert m.coverage == ((0, 5), (5, 10))
        assert [u.unit_id for u in await store.query(["u1", "u2"])] == ["u1", "u2"]
        mapped = await store.map_units(["u1", "u2"], run_id="r1", invocation_id="i1")
        mapped2 = await store.map_units(["u1", "u2"], run_id="r1", invocation_id="i1")
        assert mapped.replayed is False
        assert mapped2.replayed is True
        assert mapped.value.mapping["u1"] == ("u1",)
        tasks = await store.assess(["u1"])
        assert tasks[0].unit_id == "u1"
        assert tasks[0].raw_locator == "chars:0-5"
        assert [e["op"] for e in store.journal] == [
            "textunit.materialize.v1", "textunit.assess.v1"
        ]
    asyncio.run(run())


def test_traverse_fails_closed_without_capability():
    class QueryOnly(InMemoryGraphAdapter):
        @property
        def capabilities(self):
            return GraphCapabilities(query=True, mutate=True, pagination=True)

    async def run():
        store = TextUnitStore(GraphBoundary(QueryOnly()))
        await store.open()
        await store.materialize([unit("u1", 0, 5, "alpha")], document_length=5)
        with pytest.raises(UnsupportedCapabilityError):
            await store.traverse(["u1"])
    asyncio.run(run())


def test_overlap_rejected():
    async def run():
        store = TextUnitStore()
        with pytest.raises(ValueError):
            await store.materialize([unit("u1", 0, 6, "alpha"), unit("u2", 5, 10, "beta")], document_length=10)
    asyncio.run(run())


def test_relation_edges_materialized_and_traversable():
    async def run():
        store = TextUnitStore()
        await store.open()
        u1 = unit("u1", 0, 5, "alpha")
        u2 = unit("u2", 5, 10, "beta")
        u1 = replace(u1, relations=({"type": "NEXT", "target_unit_id": "u2"},))
        await store.materialize([u1, u2], document_length=10)
        page = await store.traverse(["u1"], max_depth=1)
        assert page.items
    asyncio.run(run())


def test_graph_mismatch_rejected():
    async def run():
        store = TextUnitStore(graph_id="textunits")
        await store.open()
        await store.boundary.open_graph("other")
        with pytest.raises(Exception):
            await store.materialize([unit("u1", 0, 5, "alpha")], document_length=5)
    asyncio.run(run())


def test_assess_missing_unit_typed_error():
    async def run():
        store = TextUnitStore()
        await store.open()
        with pytest.raises(Exception):
            await store.assess(["missing"])
    asyncio.run(run())


def test_coverage_gap_typed_error():
    async def run():
        store = TextUnitStore()
        with pytest.raises(Exception):
            await store.materialize([unit("u1", 0, 5, "alpha")], document_length=10)
    asyncio.run(run())


def test_materialize_rejects_interior_gap_without_mutation():
    async def run():
        store = TextUnitStore()
        await store.open()
        with pytest.raises(Exception):
            await store.materialize([unit("u1", 0, 10, "a"), unit("u2", 20, 30, "b")], document_length=30)
        assert store._units == {}
    asyncio.run(run())


def test_materialize_rejects_empty_nonzero_and_mixed_and_range():
    async def run():
        store = TextUnitStore()
        await store.open()
        with pytest.raises(Exception):
            await store.materialize([], document_length=5)
        u1 = unit("u1", 0, 5, "a")
        u2 = replace(unit("u2", 5, 10, "b"), source_uri="other")
        with pytest.raises(Exception):
            await store.materialize([u1, u2], document_length=10)
        with pytest.raises(Exception):
            await store.materialize([unit("u3", 0, 11, "c")], document_length=10)
        assert store._units == {}
    asyncio.run(run())


def test_external_relation_typed_and_budget_replay_unchanged():
    async def run():
        store = TextUnitStore()
        await store.open()
        u1 = replace(unit("u1", 0, 5, "a"), relations=({"type": "NEXT", "target_unit_id": "ext"},))
        with pytest.raises(Exception):
            await store.materialize([u1], document_length=5)
        u1 = unit("u1", 0, 5, "a")
        await store.materialize([u1], document_length=5)
        await store.map_units(["u1"], run_id="r", invocation_id="i")
        spent = store._ledger.spent
        await store.map_units(["u1"], run_id="r", invocation_id="i")
        assert store._ledger.spent == spent
    asyncio.run(run())


def test_source_bytes_identity_and_gate_trace():
    async def run():
        store = TextUnitStore()
        await store.open()
        raw = b"alpha"
        u = replace(unit("u1", 0, 5, "alpha"), content_sha256=hashlib.sha256(raw).hexdigest(),
                    normalization_version="n1", parser_version="p1")
        await store.materialize([u], document_length=5, source_bytes=raw)
        assert store.gate_trace["units_materialized"] is True
        bad = replace(u, content_sha256="b" * 64)
        with pytest.raises(Exception):
            await store.materialize([bad], document_length=5, source_bytes=raw)
    asyncio.run(run())


def test_multibyte_character_locators_and_identity():
    async def run():
        raw = "Åsa får äta öl".encode("utf-8")
        text = raw.decode("utf-8")
        u = TextUnitRecord("u1", "svc", "v1", hashlib.sha256(raw).hexdigest(), "chars:0-3",
                           hashlib.sha256("Åsa".encode()).hexdigest(), quote="Åsa",
                           normalization_version="n1", parser_version="p1")
        store = TextUnitStore()
        await store.open()
        await store.materialize([u], document_length=3, source_bytes=raw)
        assert (await store.query(["u1"]))[0].quote == "Åsa"
    asyncio.run(run())


def test_mixed_content_without_source_bytes_rejected():
    async def run():
        store = TextUnitStore()
        await store.open()
        u1 = unit("u1", 0, 5, "a")
        u2 = replace(unit("u2", 5, 10, "b"), content_sha256="b" * 64)
        with pytest.raises(Exception):
            await store.materialize([u1, u2], document_length=10)
    asyncio.run(run())


def test_normalized_locator_is_unit_relative():
    async def run():
        raw = "xx Åsa".encode("utf-8")
        u0 = TextUnitRecord("u0", "svc", "v1", hashlib.sha256(raw).hexdigest(), "chars:0-3",
                            hashlib.sha256("xx ".encode()).hexdigest(), quote="xx ",
                            normalization_version="n1", parser_version="p1")
        u1 = TextUnitRecord("u1", "svc", "v1", hashlib.sha256(raw).hexdigest(), "chars:3-6",
                            hashlib.sha256("Åsa".encode()).hexdigest(), quote="Åsa",
                            normalization_version="n1", parser_version="p1", normalized_locator="chars:0-3")
        store = TextUnitStore()
        await store.open()
        await store.materialize([u0, u1], document_length=6, source_bytes=raw)
    asyncio.run(run())


def test_all_ops_write_runstore_journal():
    async def run():
        store = TextUnitStore()
        await store.open()
        await store.materialize([unit("u1", 0, 5, "alpha")], document_length=5)
        await store.query(["u1"])
        await store.assess(["u1"])
        journal = RunStoreOperationJournal(store._run_store, "textunit")
        events = await journal.read("textunit:materialize")
        assert events and events[0]["op"] == "textunit.materialize.v1"
    asyncio.run(run())


def test_gate_pass_and_failures():
    caller = {"units_materialized": True, "ledgers": ["swe:runstore"], "assessed_units": ["u1"], "ledger_before_provider": True}
    assert "trace was not emitted by a textunit operation" in textunit_pipeline_check(caller)
    assert "assessment ran before TextUnit materialization" in textunit_pipeline_check({"units_materialized": True, "assessment_before_units": True, "ledgers": ["swe"]})
    assert "reader-owned chunking/windowing in the pipeline" in textunit_pipeline_check({"units_materialized": True, "reader_chunking": True, "ledgers": ["swe"]})
    assert "pipeline must have exactly one ledger" in textunit_pipeline_check({"units_materialized": True, "ledgers": ["a", "b"]})


def _adapter_graphs(store):
    graphs = getattr(store.boundary.adapter, "_graphs", {})
    return {
        "graph_id": store.boundary.graph_id,
        "ids": sorted(graphs),
        "versions": {gid: state.version for gid, state in graphs.items()},
        "nodes": {gid: sorted(state.nodes) for gid, state in graphs.items()},
    }


async def _ledger_events(store):
    return await store._run_store.load_journal("textunit:graph_operation")


def test_rejected_materialize_leaves_boundary_and_runstore():
    async def run():
        store = TextUnitStore()
        before_graph = _adapter_graphs(store)
        before_events = await _ledger_events(store)
        before_journal = store.journal
        external = replace(unit("u1", 0, 5, "a"), relations=({"type": "NEXT", "target_unit_id": "ext"},))
        with pytest.raises(TextUnitRelationError):
            await store.materialize([external], document_length=5)
        assert store._units == {}
        assert store.journal == before_journal
        assert _adapter_graphs(store) == before_graph
        assert store.boundary.graph_id is None
        assert await _ledger_events(store) == before_events

        opened = TextUnitStore()
        await opened.open()
        await opened.materialize([unit("u1", 0, 5, "alpha")], document_length=5)
        graph = _adapter_graphs(opened)
        events = await _ledger_events(opened)
        journal = opened.journal
        units = dict(opened._units)
        with pytest.raises(TextUnitRelationError):
            await opened.materialize([external], document_length=5)
        assert opened._units == units
        assert opened.journal == journal
        assert _adapter_graphs(opened) == graph
        assert await _ledger_events(opened) == events
    asyncio.run(run())


def test_ops_replay_from_one_ledger_without_new_reserve_settle_or_mutation():
    async def run():
        store = TextUnitStore()
        units = [unit("u1", 0, 5, "alpha")]
        first = await store.materialize(units, document_length=5, run_id="caller-run", invocation_id="mat-1")
        assert first.replayed is False
        version = (await store.boundary.snapshot()).version
        spent = store._ledger.spent
        events = await _ledger_events(store)
        assert spent > 0
        assert events and events[0]["run_id"] == "caller-run" and events[0]["invocation_id"] == "mat-1"

        second = await store.materialize(units, document_length=5, run_id="caller-run", invocation_id="mat-1")
        assert second.replayed is True
        assert [u.unit_id for u in second.units] == ["u1"]
        assert (await store.boundary.snapshot()).version == version
        assert store._ledger.spent == spent
        assert await _ledger_events(store) == events

        queried = await store.query(["u1"], run_id="caller-run", invocation_id="q-1")
        traversed = await store.traverse(["u1"], run_id="caller-run", invocation_id="t-1")
        assessed = await store.assess(["u1"], run_id="caller-run", invocation_id="a-1")
        assert queried[0].unit_id == "u1"
        assert traversed.items
        assert assessed[0].unit_id == "u1"
        assert list(store._run_store.journals) == ["textunit:graph_operation"]
        recorded = await _ledger_events(store)
        assert [event["op"] for event in recorded] == [
            "textunit.materialize.v1",
            "textunit.query.v1",
            "textunit.traverse.v1",
            "textunit.assess.v1",
        ]
        assert {(event["run_id"], event["invocation_id"]) for event in recorded} == {
            ("caller-run", "mat-1"),
            ("caller-run", "q-1"),
            ("caller-run", "t-1"),
            ("caller-run", "a-1"),
        }

        spent = store._ledger.spent
        await store.query(["u1"], run_id="caller-run", invocation_id="q-1")
        await store.traverse(["u1"], run_id="caller-run", invocation_id="t-1")
        await store.assess(["u1"], run_id="caller-run", invocation_id="a-1")
        assert store._ledger.spent == spent
        assert (await store.boundary.snapshot()).version == version
        assert await _ledger_events(store) == recorded

        store2 = TextUnitStore(run_store=store._run_store)
        assert store2.boundary.graph_id is None
        assert store2._ledger.spent == 0
        replayed = await store2.materialize(units, document_length=5, run_id="caller-run", invocation_id="mat-1")
        assert replayed.replayed is True
        assert [u.unit_id for u in replayed.units] == ["u1"]
        again = await store2.query(["u1"], run_id="caller-run", invocation_id="q-1")
        paths = await store2.traverse(["u1"], run_id="caller-run", invocation_id="t-1")
        tasks = await store2.assess(["u1"], run_id="caller-run", invocation_id="a-1")
        assert again.replayed is True and again[0].unit_id == "u1"
        assert paths.replayed is True and paths.items
        assert tasks.replayed is True and tasks[0].unit_id == "u1"
        assert store2.boundary.graph_id is None
        assert _adapter_graphs(store2)["ids"] == []
        assert store2._ledger.spent == 0
        assert await _ledger_events(store2) == recorded
        assert (await store.boundary.snapshot()).version == version
    asyncio.run(run())


def test_assess_missing_unit_does_not_journal_query():
    async def run():
        store = TextUnitStore()
        await store.open()
        with pytest.raises(TextUnitNotFoundError):
            await store.assess(["missing"])
        assert store.journal == ()
        assert await _ledger_events(store) == []
        assert list(store._run_store.journals) == []
    asyncio.run(run())


def test_gate_consumes_operation_emitted_trace():
    async def run():
        caller = {
            "units_materialized": True,
            "ledgers": ["swe:runstore"],
            "assessed_units": ["u1"],
            "ledger_before_provider": True,
        }
        assert textunit_pipeline_check(caller) != []
        store = TextUnitStore()
        result = await store.materialize(
            [unit("u1", 0, 5, "alpha")],
            document_length=5,
            run_id="caller-run",
            invocation_id="mat-1",
        )
        assert result.trace.op == "textunit.materialize.v1"
        assert result.trace.run_id == "caller-run"
        assert result.trace.invocation_id == "mat-1"
        assert result.trace.result["units"][0]["unit_id"] == "u1"
        assert textunit_pipeline_check(result.trace) == []
        assert store.gate_trace["op"] == "textunit.materialize.v1"
        assert store.gate_trace["run_id"] == "caller-run"
        assert store.gate_trace["invocation_id"] == "mat-1"
        assessed = await store.assess(["u1"], run_id="caller-run", invocation_id="a-1")
        assert assessed.trace.op == "textunit.assess.v1"
        assert assessed.trace.units_materialized is True
        assert len(assessed.trace.ledgers) == 1
        assert "reader" not in assessed.trace.ledgers[0].lower()
        assert textunit_pipeline_check(assessed.trace) == []
        assert store.gate_trace["op"] == "textunit.assess.v1"
        assert store.gate_trace["invocation_id"] == "a-1"
    asyncio.run(run())
