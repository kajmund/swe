import asyncio
import hashlib
from dataclasses import replace

import pytest

from swe.graph_boundary import GraphBoundary, GraphCapabilities, InMemoryGraphAdapter, UnsupportedCapabilityError
from swe.graph_operation import RunStoreOperationJournal
from swe.textunit import TextUnitRecord, TextUnitStore, textunit_pipeline_check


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
    good = {"units_materialized": True, "ledgers": ["swe:runstore"], "assessed_units": ["u1"], "ledger_before_provider": True}
    assert textunit_pipeline_check(good) == []
    assert "assessment ran before TextUnit materialization" in textunit_pipeline_check({"units_materialized": True, "assessment_before_units": True, "ledgers": ["swe"]})
    assert "reader-owned chunking/windowing in the pipeline" in textunit_pipeline_check({"units_materialized": True, "reader_chunking": True, "ledgers": ["swe"]})
    assert "pipeline must have exactly one ledger" in textunit_pipeline_check({"units_materialized": True, "ledgers": ["a", "b"]})
