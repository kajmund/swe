import asyncio
import hashlib
from dataclasses import replace

import pytest

from swe.graph_boundary import (
    GraphBoundary,
    GraphCapabilities,
    GraphMutation,
    InMemoryGraphAdapter,
    NodeRecord,
    UnsupportedCapabilityError,
)
from swe.graph_operation import RunStoreOperationJournal
from swe.textunit import TextUnitRecord, TextUnitReplayError, TextUnitStore, textunit_pipeline_check
from swe.textunit.model import TextUnitCoverageError, TextUnitNotFoundError, TextUnitRelationError


def _normalized(text):
    return " ".join(text.split())


def _sha_text(text):
    return hashlib.sha256(text.encode()).hexdigest()


def unit(uid, start, end, text):
    normalized = _normalized(text)
    return TextUnitRecord(
        unit_id=uid,
        source_uri="contract:1",
        document_version="v1",
        content_sha256="a" * 64,
        raw_locator=f"chars:{start}-{end}",
        raw_text_sha256=_sha_text(text),
        quote=text,
        normalization_version="n1",
        parser_version="p1",
        normalized_locator=f"chars:0-{len(normalized)}",
        coverage_sha256=_sha_text(normalized),
        structure={"kind": "paragraph", "ordinal": start},
        relations=(),
    )


def pack(parts):
    source = "".join(text for _, text in parts)
    raw = source.encode()
    content = hashlib.sha256(raw).hexdigest()
    cursor = 0
    units = []
    for uid, text in parts:
        end = cursor + len(text)
        normalized = _normalized(text)
        units.append(TextUnitRecord(
            unit_id=uid,
            source_uri="contract:1",
            document_version="v1",
            content_sha256=content,
            raw_locator=f"chars:{cursor}-{end}",
            raw_text_sha256=_sha_text(text),
            quote=text,
            normalization_version="n1",
            parser_version="p1",
            normalized_locator=f"chars:0-{len(normalized)}",
            coverage_sha256=_sha_text(normalized),
            structure={"kind": "paragraph", "ordinal": cursor},
            relations=(),
        ))
        cursor = end
    return units, raw, len(source)


def test_materialize_query_assess_roundtrip():
    async def run():
        store = TextUnitStore()
        await store.open()
        units, raw, length = pack([("u1", "alpha"), ("u2", "betas")])
        m = await store.materialize(units, document_length=length, source_bytes=raw)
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
        units, raw, length = pack([("u1", "alpha")])
        await store.materialize(units, document_length=length, source_bytes=raw)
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
        units, raw, length = pack([("u1", "alpha"), ("u2", "betas")])
        units[0] = replace(units[0], relations=({"type": "NEXT", "target_unit_id": "u2"},))
        await store.materialize(units, document_length=length, source_bytes=raw)
        page = await store.traverse(["u1"], max_depth=1)
        assert page.items
        assert page.trace.traverse_bypass is False
        assert page.trace.reader_chunking is False
        assert page.trace.truncation_without_receipt is False
    asyncio.run(run())


def test_graph_mismatch_rejected():
    async def run():
        store = TextUnitStore(graph_id="textunits")
        await store.open()
        await store.boundary.open_graph("other")
        units, raw, length = pack([("u1", "alpha")])
        with pytest.raises(Exception):
            await store.materialize(units, document_length=length, source_bytes=raw)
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
        units, raw, length = pack([("u1", "alpha")])
        external = replace(units[0], relations=({"type": "NEXT", "target_unit_id": "ext"},))
        with pytest.raises(Exception):
            await store.materialize([external], document_length=length, source_bytes=raw)
        await store.materialize(units, document_length=length, source_bytes=raw)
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
        parts = [("u0", "Åsa f"), ("u1", "år "), ("u2", "äta "), ("u3", "öl")]
        source = "".join(text for _, text in parts)
        assert source == "Åsa får äta öl"
        assert len(source) == 14
        assert len(source.encode()) == 18
        assert source[5] == "å" and source[8] == "ä" and source[12] == "ö"
        units, raw, length = pack(parts)
        assert length == 14
        assert [item.raw_locator for item in units] == [
            "chars:0-5", "chars:5-8", "chars:8-12", "chars:12-14",
        ]
        store = TextUnitStore()
        result = await store.materialize(units, document_length=length, source_bytes=raw)
        assert result.trace.truncation_without_receipt is False
        assert result.trace.result["decoded_length"] == 14
        assert textunit_pipeline_check(result.trace) == []
        assert [item.quote for item in await store.query(["u0", "u1", "u2", "u3"])] == [
            "Åsa f", "år ", "äta ", "öl",
        ]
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
        raw_text = "xx Åsa"
        raw = raw_text.encode("utf-8")
        content = hashlib.sha256(raw).hexdigest()

        def make(uid, start, end, quote, normalized_locator):
            normalized = _normalized(quote)
            return TextUnitRecord(
                uid, "svc", "v1", content, f"chars:{start}-{end}",
                _sha_text(quote), quote=quote,
                normalization_version="n1", parser_version="p1",
                normalized_locator=normalized_locator,
                coverage_sha256=_sha_text(normalized),
            )

        u0 = make("u0", 0, 3, "xx ", "chars:0-2")
        u1 = make("u1", 3, 6, "Åsa", "chars:0-3")
        store = TextUnitStore()
        await store.materialize([u0, u1], document_length=len(raw_text), source_bytes=raw)
        assert (await store.query(["u1"]))[0].normalized_locator == "chars:0-3"
    asyncio.run(run())


def test_all_ops_write_runstore_journal():
    async def run():
        store = TextUnitStore()
        await store.open()
        units, raw, length = pack([("u1", "alpha")])
        await store.materialize(units, document_length=length, source_bytes=raw)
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


def _assert_journal_has_no_textunit_payload(events):
    """Host-journal events may carry ids/hashes/digests, never quote/tasks/properties."""

    def walk(obj, path=""):
        if isinstance(obj, dict):
            assert "quote" not in obj, path
            assert "tasks" not in obj, path
            if "properties" in obj:
                raise AssertionError(f"journal node properties at {path}")
            for key, value in obj.items():
                walk(value, f"{path}.{key}" if path else key)
        elif isinstance(obj, list):
            for index, item in enumerate(obj):
                walk(item, f"{path}[{index}]")

    for event in events:
        walk(event)
    blob = repr(events)
    assert "alpha" not in blob
    assert "betas" not in blob


def _assert_all_runstore_journals_hygienic(run_store):
    """Scan every journal run_id, including the shared textunit:graph_operation key."""

    assert run_store.journals, "expected at least one journal key"
    for journal_id, events in run_store.journals.items():
        try:
            _assert_journal_has_no_textunit_payload(events)
        except AssertionError as exc:
            raise AssertionError(f"TextUnit payload in journal {journal_id!r}: {exc}") from exc


def test_rejected_materialize_leaves_boundary_and_runstore():
    async def run():
        store = TextUnitStore()
        before_graph = _adapter_graphs(store)
        before_events = await _ledger_events(store)
        before_journal = store.journal
        units, raw, length = pack([("u1", "alpha")])
        external = replace(units[0], relations=({"type": "NEXT", "target_unit_id": "ext"},))
        with pytest.raises(TextUnitRelationError):
            await store.materialize([external], document_length=length, source_bytes=raw)
        assert store._units == {}
        assert store.journal == before_journal
        assert _adapter_graphs(store) == before_graph
        assert store.boundary.graph_id is None
        assert await _ledger_events(store) == before_events

        opened = TextUnitStore()
        await opened.open()
        await opened.materialize(units, document_length=length, source_bytes=raw)
        graph = _adapter_graphs(opened)
        events = await _ledger_events(opened)
        journal = opened.journal
        cached = dict(opened._units)
        with pytest.raises(TextUnitRelationError):
            await opened.materialize([external], document_length=length, source_bytes=raw)
        assert opened._units == cached
        assert opened.journal == journal
        assert _adapter_graphs(opened) == graph
        assert await _ledger_events(opened) == events
    asyncio.run(run())


def test_ops_replay_from_one_ledger_without_new_reserve_settle_or_mutation():
    async def run():
        store = TextUnitStore()
        units, raw, length = pack([("u1", "alpha")])
        first = await store.materialize(
            units, document_length=length, source_bytes=raw, run_id="caller-run", invocation_id="mat-1",
        )
        assert first.replayed is False
        version = (await store.boundary.snapshot()).version
        spent = store._ledger.spent
        events = await _ledger_events(store)
        assert spent > 0
        assert events and events[0]["run_id"] == "caller-run" and events[0]["invocation_id"] == "mat-1"

        second = await store.materialize(
            units, document_length=length, source_bytes=raw, run_id="caller-run", invocation_id="mat-1",
        )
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
        _assert_all_runstore_journals_hygienic(store._run_store)
        _assert_journal_has_no_textunit_payload(recorded)
        assert all(event["result"]["kind"] == "swe.textunit.receipt.v1" for event in recorded)

        spent = store._ledger.spent
        await store.query(["u1"], run_id="caller-run", invocation_id="q-1")
        await store.traverse(["u1"], run_id="caller-run", invocation_id="t-1")
        await store.assess(["u1"], run_id="caller-run", invocation_id="a-1")
        assert store._ledger.spent == spent
        assert (await store.boundary.snapshot()).version == version
        assert await _ledger_events(store) == recorded

        same = TextUnitStore(
            boundary=store.boundary,
            graph_id=store.graph_id,
            run_store=store._run_store,
        )
        replayed = await same.materialize(
            units, document_length=length, source_bytes=raw, run_id="caller-run", invocation_id="mat-1",
        )
        assert replayed.replayed is True
        assert [u.unit_id for u in replayed.units] == ["u1"]
        assert replayed.units[0].quote == "alpha"
        again = await same.query(["u1"], run_id="caller-run", invocation_id="q-1")
        paths = await same.traverse(["u1"], run_id="caller-run", invocation_id="t-1")
        tasks = await same.assess(["u1"], run_id="caller-run", invocation_id="a-1")
        assert again.replayed is True and again[0].unit_id == "u1" and again[0].quote == "alpha"
        assert paths.replayed is True and paths.items
        assert tasks.replayed is True and tasks[0].unit_id == "u1" and tasks[0].quote == "alpha"
        assert same._ledger.spent == 0
        assert await _ledger_events(same) == recorded
        assert (await store.boundary.snapshot()).version == version

        store2 = TextUnitStore(run_store=store._run_store)
        assert store2.boundary.graph_id is None
        assert store2._ledger.spent == 0
        with pytest.raises(TextUnitReplayError, match="authoritative graph is not open"):
            await store2.materialize(
                units, document_length=length, source_bytes=raw, run_id="caller-run", invocation_id="mat-1",
            )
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
        units, raw, length = pack([("u1", "alpha")])
        result = await store.materialize(
            units,
            document_length=length,
            source_bytes=raw,
            run_id="caller-run",
            invocation_id="mat-1",
        )
        assert result.trace.op == "textunit.materialize.v1"
        assert result.trace.run_id == "caller-run"
        assert result.trace.invocation_id == "mat-1"
        assert result.trace.result["units"][0]["unit_id"] == "u1"
        assert result.trace.result["decoded_length"] == length
        assert result.trace.result["document_length"] == length
        assert result.trace.coverage_gaps == ()
        assert result.trace.truncation_without_receipt is False
        assert result.trace.reader_chunking is False
        assert result.trace.traverse_bypass is False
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


def test_missing_source_does_not_skip_content_hash_or_mutate():
    async def run():
        store = TextUnitStore()
        before_graph = _adapter_graphs(store)
        before_events = await _ledger_events(store)
        units, _raw, length = pack([("u1", "alpha")])
        bare = replace(units[0], content_sha256="a" * 64)
        with pytest.raises(TextUnitCoverageError):
            await store.materialize([bare], document_length=length)
        assert store._units == {}
        assert store.journal == ()
        assert store.boundary.graph_id is None
        assert store._ledger.spent == 0
        assert store.gate_trace == {}
        assert _adapter_graphs(store) == before_graph
        assert await _ledger_events(store) == before_events
    asyncio.run(run())


def test_truncated_unicode_source_is_rejected():
    async def run():
        raw = "Åsa får äta öl".encode("utf-8")
        text = raw.decode("utf-8")
        assert len(raw) == 18 and len(text) == 14
        quote = text[:3]
        assert quote == "Åsa"
        normalized = _normalized(quote)
        record = TextUnitRecord(
            "u1", "svc", "v1", hashlib.sha256(raw).hexdigest(), "chars:0-3",
            _sha_text(quote), quote=quote,
            normalization_version="n1", parser_version="p1",
            normalized_locator=f"chars:0-{len(normalized)}",
            coverage_sha256=_sha_text(normalized),
        )
        store = TextUnitStore()
        with pytest.raises(TextUnitCoverageError):
            await store.materialize([record], document_length=3, source_bytes=raw)
        assert store._units == {}
        assert store.journal == ()
        assert store.boundary.graph_id is None
        assert store.gate_trace == {}
        assert await _ledger_events(store) == []
        assert textunit_pipeline_check(store.gate_trace) != []
    asyncio.run(run())


def test_byte_length_is_not_character_length():
    async def run():
        raw = "Åsa får äta öl".encode("utf-8")
        text = raw.decode("utf-8")
        assert len(raw) == 18 and len(text) == 14
        normalized = _normalized(text)
        record = TextUnitRecord(
            "u1", "svc", "v1", hashlib.sha256(raw).hexdigest(), "chars:0-18",
            _sha_text(text), quote=text,
            normalization_version="n1", parser_version="p1",
            normalized_locator=f"chars:0-{len(normalized)}",
            coverage_sha256=_sha_text(normalized),
        )
        store = TextUnitStore()
        with pytest.raises(TextUnitCoverageError):
            await store.materialize([record], document_length=len(raw), source_bytes=raw)
        assert store._units == {}
        assert store.boundary.graph_id is None
        assert await _ledger_events(store) == []
    asyncio.run(run())


def test_missing_normalization_metadata_rejected():
    async def run():
        raw = b"alpha"
        record = TextUnitRecord(
            "u1", "contract:1", "v1", hashlib.sha256(raw).hexdigest(),
            "chars:0-5", hashlib.sha256(raw).hexdigest(), quote="alpha",
            normalization_version="n1", parser_version="p1",
        )
        store = TextUnitStore()
        with pytest.raises(TextUnitCoverageError):
            await store.materialize([record], document_length=5, source_bytes=raw)
        assert store._units == {}
        assert store.journal == ()
        assert await _ledger_events(store) == []
    asyncio.run(run())


def test_empty_materialize_is_journaled_and_replayable():
    async def run():
        store = TextUnitStore()
        first = await store.materialize([], document_length=0, run_id="caller-run", invocation_id="empty-1")
        assert first.replayed is False
        assert first.units == ()
        assert first.document_version == ""
        assert first.trace is not None
        assert first.trace.op == "textunit.materialize.v1"
        assert first.trace.run_id == "caller-run"
        assert first.trace.invocation_id == "empty-1"
        assert first.trace.truncation_without_receipt is False
        assert first.trace.coverage_gaps == ()
        assert store.boundary.graph_id is None
        assert store._units == {}
        events = await _ledger_events(store)
        assert len(events) == 1
        assert events[0]["op"] == "textunit.materialize.v1"
        assert events[0]["run_id"] == "caller-run"
        assert events[0]["invocation_id"] == "empty-1"
        assert list(store._run_store.journals) == ["textunit:graph_operation"]
        spent = store._ledger.spent
        assert spent > 0

        second = await store.materialize([], document_length=0, run_id="caller-run", invocation_id="empty-1")
        assert second.replayed is True
        assert second.units == ()
        assert store._ledger.spent == spent
        assert store.boundary.graph_id is None
        assert await _ledger_events(store) == events

        store2 = TextUnitStore(run_store=store._run_store)
        replayed = await store2.materialize([], document_length=0, run_id="caller-run", invocation_id="empty-1")
        assert replayed.replayed is True
        assert replayed.units == ()
        assert replayed.trace is not None
        assert store2.boundary.graph_id is None
        assert store2._units == {}
        assert store2._ledger.spent == 0
        assert await _ledger_events(store2) == events

        rejected = TextUnitStore()
        with pytest.raises(TextUnitCoverageError):
            await rejected.materialize([], document_length=0, source_bytes="Åsa får äta öl".encode())
        assert rejected.boundary.graph_id is None
        assert await _ledger_events(rejected) == []
        assert rejected._ledger.spent == 0
    asyncio.run(run())


def test_trace_derives_truncation_and_gaps_from_the_result():
    store = TextUnitStore()
    trace = store._emit(
        op="textunit.materialize.v1",
        run_id="caller-run",
        invocation_id="trunc",
        result={
            "document_version": "v1",
            "document_length": 3,
            "decoded_length": 14,
            "units": [{"raw_locator": "chars:0-3", "unit_id": "u1"}],
        },
    )
    assert trace.truncation_without_receipt is True
    assert trace.coverage_gaps
    violations = textunit_pipeline_check(trace)
    assert "silent truncation without typed gap/next_cursor" in violations
    assert "unreceipted coverage gap" in violations


def test_trace_derives_reader_chunking_and_traverse_bypass_from_the_result():
    store = TextUnitStore()
    chunked = store._emit(
        op="textunit.materialize.v1",
        run_id="caller-run",
        invocation_id="chunk",
        result={
            "document_length": 5,
            "decoded_length": 5,
            "units": [{"raw_locator": "chars:0-5"}],
            "reader_chunks": [{"start": 0, "end": 5}],
        },
    )
    assert chunked.reader_chunking is True
    assert chunked.truncation_without_receipt is False
    assert "reader-owned chunking/windowing in the pipeline" in textunit_pipeline_check(chunked)

    bypass = store._emit(
        op="textunit.traverse.v1",
        run_id="caller-run",
        invocation_id="bypass",
        result={"items": [], "next_cursor": None},
    )
    assert bypass.traverse_bypass is True
    assert "Traverse bypass or direct OverGraph access" in textunit_pipeline_check(bypass)

    covered = store._emit(
        op="textunit.traverse.v1",
        run_id="caller-run",
        invocation_id="boundary",
        result={"items": [], "next_cursor": None, "boundary_traverse": True},
    )
    assert covered.traverse_bypass is False
    assert covered.reader_chunking is False
    assert covered.truncation_without_receipt is False
    assert covered.coverage_gaps == ()


def test_empty_materialize_journal_is_compact_receipt():
    async def run():
        store = TextUnitStore()
        await store.materialize([], document_length=0, run_id="caller-run", invocation_id="empty-1")
        events = await _ledger_events(store)
        _assert_all_runstore_journals_hygienic(store._run_store)
        _assert_journal_has_no_textunit_payload(events)
        assert events[0]["result"]["kind"] == "swe.textunit.receipt.v1"
        assert events[0]["result"]["unit_ids"] == []
        assert events[0]["trace"]["result"]["kind"] == "swe.textunit.receipt.v1"
    asyncio.run(run())


def test_replay_fail_closes_when_graph_node_missing():
    async def run():
        store = TextUnitStore()
        units, raw, length = pack([("u1", "alpha")])
        first = await store.materialize(
            units, document_length=length, source_bytes=raw, run_id="caller-run", invocation_id="mat-1",
        )
        assert first.replayed is False
        await store.boundary.mutate(GraphMutation.delete_node("u1"))
        with pytest.raises(TextUnitReplayError, match="missing TextUnit"):
            await store.materialize(
                units, document_length=length, source_bytes=raw, run_id="caller-run", invocation_id="mat-1",
            )
        assert store._ledger.spent > 0
        events = await _ledger_events(store)
        assert len(events) == 1
        _assert_all_runstore_journals_hygienic(store._run_store)
        _assert_journal_has_no_textunit_payload(events)
    asyncio.run(run())


def test_replay_fail_closes_on_graph_digest_mismatch():
    async def run():
        store = TextUnitStore()
        units, raw, length = pack([("u1", "alpha")])
        await store.materialize(
            units, document_length=length, source_bytes=raw, run_id="caller-run", invocation_id="mat-1",
        )
        tampered = dict(units[0].properties())
        tampered["quote"] = "omega"
        tampered["raw_text_sha256"] = hashlib.sha256(b"omega").hexdigest()
        await store.boundary.mutate(
            GraphMutation.upsert_node(NodeRecord("u1", ("TextUnit",), tampered))
        )
        with pytest.raises(TextUnitReplayError, match="mismatch"):
            await store.materialize(
                units, document_length=length, source_bytes=raw, run_id="caller-run", invocation_id="mat-1",
            )
        events = await _ledger_events(store)
        assert len(events) == 1
        _assert_all_runstore_journals_hygienic(store._run_store)
        _assert_journal_has_no_textunit_payload(events)
    asyncio.run(run())


def test_journal_hygiene_scans_every_runstore_journal_id():
    async def run():
        store = TextUnitStore()
        units, raw, length = pack([("u1", "alpha")])
        await store.materialize(
            units, document_length=length, source_bytes=raw, run_id="run-a", invocation_id="mat-1",
        )
        # Shared host file: another effect_journal.run_id besides textunit:graph_operation.
        await store._run_store.save_journal(
            "other-run:graph_operation",
            [{"op": "graph.read.v1", "result": {"kind": "receipt", "node_ids": ["u1"]}}],
        )
        assert set(store._run_store.journals) == {
            "textunit:graph_operation",
            "other-run:graph_operation",
        }
        _assert_all_runstore_journals_hygienic(store._run_store)

        await store._run_store.save_journal(
            "leaky-run:graph_operation",
            [{"op": "graph.read.v1", "result": {"quote": "alpha", "properties": {"unit_id": "u1"}}}],
        )
        with pytest.raises(AssertionError, match="leaky-run:graph_operation"):
            _assert_all_runstore_journals_hygienic(store._run_store)
    asyncio.run(run())


def test_legacy_journal_payload_is_not_a_knowledge_source():
    async def run():
        units, raw, length = pack([("u1", "alpha")])
        legacy_result = {
            "document_version": "v1",
            "document_length": length,
            "decoded_length": length,
            "units": [units[0].properties()],
        }
        host_store = TextUnitStore()._run_store
        journal = RunStoreOperationJournal(host_store, "textunit")
        await journal.append(
            "legacy-run:materialize-1",
            {
                "op": "textunit.materialize.v1",
                "run_id": "legacy-run",
                "invocation_id": "materialize-1",
                "input_digest": _legacy_input_digest(units, raw),
                "result": legacy_result,
                "trace": {
                    "op": "textunit.materialize.v1",
                    "run_id": "legacy-run",
                    "invocation_id": "materialize-1",
                    "result": legacy_result,
                    "units_materialized": True,
                    "ledgers": ["textunit:graph_operation"],
                },
            },
        )
        empty = TextUnitStore(run_store=host_store)
        with pytest.raises(TextUnitReplayError, match="authoritative graph is not open"):
            await empty.materialize(
                units, document_length=length, source_bytes=raw,
                run_id="legacy-run", invocation_id="materialize-1",
            )
        assert empty.boundary.graph_id is None
        assert empty._units == {}

        seeded = TextUnitStore(run_store=host_store)
        await seeded.open()
        await seeded.boundary.mutate(
            GraphMutation.upsert_node(NodeRecord("u1", ("TextUnit",), units[0].properties()))
        )
        replayed = await seeded.materialize(
            units, document_length=length, source_bytes=raw,
            run_id="legacy-run", invocation_id="materialize-1",
        )
        assert replayed.replayed is True
        assert replayed.units[0].quote == "alpha"
        assert (await seeded.boundary.snapshot()).version == 1
    asyncio.run(run())


def _legacy_input_digest(units, raw):
    from swe.textunit.operations import _digest, _digest_properties

    return _digest({
        "document_length": len(raw.decode()),
        "source_sha256": hashlib.sha256(raw).hexdigest(),
        "units": [_digest_properties(unit) for unit in units],
    })


def test_assess_replay_fail_closes_on_relation_tamper():
    async def run():
        store = TextUnitStore()
        await store.open()
        units, raw, length = pack([("u1", "alpha"), ("u2", "betas")])
        units[0] = replace(
            units[0],
            relations=({"type": "NEXT", "target_unit_id": "u2", "properties": {"x": 1}},),
        )
        await store.materialize(
            units, document_length=length, source_bytes=raw,
            run_id="caller-run", invocation_id="mat-1",
        )
        assessed = await store.assess(["u1"], run_id="caller-run", invocation_id="a-1")
        assert assessed.replayed is False
        assert assessed[0].relations[0]["type"] == "NEXT"
        tampered = dict(units[0].properties())
        tampered["relations"] = [
            {"type": "CONTRADICTS", "target_unit_id": "evil", "properties": {"x": 1}},
        ]
        await store.boundary.mutate(
            GraphMutation.upsert_node(NodeRecord("u1", ("TextUnit",), tampered))
        )
        with pytest.raises(TextUnitReplayError):
            await store.assess(["u1"], run_id="caller-run", invocation_id="a-1")
        events = await _ledger_events(store)
        assert len(events) == 2
        _assert_all_runstore_journals_hygienic(store._run_store)
        _assert_journal_has_no_textunit_payload(events)
    asyncio.run(run())


def test_replay_fail_closes_on_minimal_receipt_against_foreign_graph():
    from swe.textunit.operations import _digest

    async def run():
        units, raw, length = pack([("u1", "alpha")])
        foreign = dict(units[0].properties())
        foreign["quote"] = "ZZZZZ"
        foreign["raw_text_sha256"] = hashlib.sha256(b"ZZZZZ").hexdigest()
        host_store = TextUnitStore()._run_store
        journal = RunStoreOperationJournal(host_store, "textunit")
        receipt = {
            "kind": "swe.textunit.receipt.v1",
            "unit_ids": ["u1"],
            "units": [{"unit_id": "u1"}],
        }
        await journal.append(
            "caller-run:q-1",
            {
                "op": "textunit.query.v1",
                "run_id": "caller-run",
                "invocation_id": "q-1",
                "input_digest": _digest({"unit_ids": ["u1"]}),
                "result": receipt,
                "trace": {
                    "op": "textunit.query.v1",
                    "run_id": "caller-run",
                    "invocation_id": "q-1",
                    "result": receipt,
                    "ledgers": ["textunit:graph_operation"],
                },
            },
        )
        store = TextUnitStore(run_store=host_store)
        await store.open()
        await store.boundary.mutate(
            GraphMutation.upsert_node(NodeRecord("u1", ("TextUnit",), foreign))
        )
        with pytest.raises(TextUnitReplayError):
            await store.query(["u1"], run_id="caller-run", invocation_id="q-1")
        assert store._units == {}
        assert store._ledger.spent == 0
    asyncio.run(run())


def test_traverse_replay_fail_closes_on_truncated_receipt():
    async def run():
        store = TextUnitStore()
        await store.open()
        units, raw, length = pack([("u1", "alpha"), ("u2", "betas")])
        units[0] = replace(units[0], relations=({"type": "NEXT", "target_unit_id": "u2"},))
        await store.materialize(
            units, document_length=length, source_bytes=raw,
            run_id="caller-run", invocation_id="mat-1",
        )
        page = await store.traverse(["u1"], max_depth=1, run_id="caller-run", invocation_id="t-1")
        assert page.replayed is False
        assert page.items
        original = await _ledger_events(store)
        traverse_paths = [
            path
            for event in original
            if event.get("op") == "textunit.traverse.v1"
            for path in event["result"]["paths"]
        ]
        assert any(path.get("edges") for path in traverse_paths)

        def _rewrite_traverse(mutate_path):
            rewritten = []
            for event in original:
                if event.get("op") != "textunit.traverse.v1":
                    rewritten.append(event)
                    continue
                event = dict(event)
                result = dict(event["result"])
                result["paths"] = [mutate_path(dict(path)) for path in result["paths"]]
                event["result"] = result
                rewritten.append(event)
            return rewritten

        await store._run_store.save_journal(
            "textunit:graph_operation",
            _rewrite_traverse(lambda path: {**path, "node_digests": []}),
        )
        with pytest.raises(TextUnitReplayError, match="node_digests"):
            await store.traverse(["u1"], max_depth=1, run_id="caller-run", invocation_id="t-1")

        def _drop_edge_digest(path):
            edges = []
            for edge in path.get("edges") or ():
                edge = dict(edge)
                edge.pop("properties_digest", None)
                edges.append(edge)
            return {**path, "edges": edges}

        await store._run_store.save_journal(
            "textunit:graph_operation",
            _rewrite_traverse(_drop_edge_digest),
        )
        with pytest.raises(TextUnitReplayError, match="properties_digest"):
            await store.traverse(["u1"], max_depth=1, run_id="caller-run", invocation_id="t-1")
        assert store._ledger.spent > 0
    asyncio.run(run())


def test_replay_finds_textunit_when_node_id_differs_from_unit_id():
    async def run():
        store = TextUnitStore()
        units, raw, length = pack([("u1", "alpha")])
        await store.materialize(
            units, document_length=length, source_bytes=raw,
            run_id="caller-run", invocation_id="mat-1",
        )
        queried = await store.query(["u1"], run_id="caller-run", invocation_id="q-1")
        assessed = await store.assess(["u1"], run_id="caller-run", invocation_id="a-1")
        assert queried[0].unit_id == "u1"
        assert assessed[0].unit_id == "u1"
        await store.boundary.mutate(GraphMutation.delete_node("u1"))
        await store.boundary.mutate(
            GraphMutation.upsert_node(
                NodeRecord("durable:key:u1", ("TextUnit",), units[0].properties())
            )
        )
        fresh = TextUnitStore(
            boundary=store.boundary,
            graph_id=store.graph_id,
            run_store=store._run_store,
        )
        live = await fresh.query(["u1"], run_id="caller-run", invocation_id="live-q")
        assert live.replayed is False
        assert live[0].unit_id == "u1"
        assert live[0].quote == "alpha"
        replayed = await fresh.query(["u1"], run_id="caller-run", invocation_id="q-1")
        assert replayed.replayed is True
        assert replayed[0].unit_id == "u1"
        assert replayed[0].quote == "alpha"
        replayed_assess = await fresh.assess(["u1"], run_id="caller-run", invocation_id="a-1")
        assert replayed_assess.replayed is True
        assert replayed_assess[0].unit_id == "u1"
        replayed_mat = await fresh.materialize(
            units, document_length=length, source_bytes=raw,
            run_id="caller-run", invocation_id="mat-1",
        )
        assert replayed_mat.replayed is True
        assert replayed_mat.units[0].unit_id == "u1"
        assert replayed_mat.units[0].quote == "alpha"
        assert fresh._ledger.spent > 0
        _assert_all_runstore_journals_hygienic(fresh._run_store)
    asyncio.run(run())


def test_replay_fail_closes_on_duplicate_unit_id_nodes():
    async def run():
        store = TextUnitStore()
        units, raw, length = pack([("u1", "alpha")])
        await store.materialize(
            units, document_length=length, source_bytes=raw,
            run_id="caller-run", invocation_id="mat-1",
        )
        await store.query(["u1"], run_id="caller-run", invocation_id="q-1")
        await store.boundary.mutate(
            GraphMutation.upsert_node(
                NodeRecord("durable:key:u1", ("TextUnit",), units[0].properties())
            )
        )
        fresh = TextUnitStore(
            boundary=store.boundary,
            graph_id=store.graph_id,
            run_store=store._run_store,
        )
        with pytest.raises(TextUnitReplayError, match="multiple TextUnit"):
            await fresh.query(["u1"], run_id="caller-run", invocation_id="q-1")
        assert fresh._units == {}
        assert fresh._ledger.spent == 0
    asyncio.run(run())
