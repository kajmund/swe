"""USDI source_matrix: registry, fail-closed lookups, per-version hash ledger."""

from __future__ import annotations

import json

import pytest

from swe.graph_boundary import UnsupportedCapabilityError
from swe.usdi.source_contract import (
    SourceContract,
    SourceVersion,
    UnknownCapabilityError,
    load_contract_text,
)
from swe.usdi.source_matrix import (
    CapabilityEvidenceRow,
    DuplicateSourceError,
    SourceMatrixEntry,
    SourceMatrixRegistry,
    UnknownSourceError,
    UnknownVersionError,
    VersionConflictError,
    VersionLedger,
    intersect_capabilities,
)
from usdi_helpers import contract_json


def _contract(**kwargs) -> SourceContract:
    return load_contract_text(contract_json(**kwargs))


def _entry(**kwargs) -> SourceMatrixEntry:
    observed = kwargs.pop("observed", None)
    return SourceMatrixEntry.from_contract(_contract(**kwargs), observed=observed)


def test_entry_intersects_declared_and_observed_with_evidence_gate() -> None:
    entry = _entry(observed={"artifact_listing", "raw_fetch", "rumored_extra"})
    assert entry.declared == {
        "artifact_listing",
        "raw_fetch",
        "span_normalization",
        "version_hashing",
        "translation",
    }
    assert entry.observed == {"artifact_listing", "raw_fetch", "rumored_extra"}
    # Declared without evidence never counts as supported, and an observed
    # capability outside the declaration never enters the effective set.
    assert entry.supported == {"artifact_listing", "raw_fetch"}
    assert entry.unsupported == {"translation"}
    assert entry.rows["translation"].unsupported_reason is not None
    assert entry.rows["artifact_listing"].evidence == ("out/discovery.json",)
    assert entry.rights is not None
    assert entry.rights.restrictions == ("local artifacts only",)


def test_declared_without_evidence_becomes_unsupported() -> None:
    """Matrix-level fail-closed rule: a declared capability whose row carries
    no evidence never lands in the effective supported set."""

    entry = SourceMatrixEntry(
        source_id="demo",
        declared=frozenset({"synthesis", "listing"}),
        observed=frozenset({"synthesis", "listing"}),
        unsupported=frozenset(),
        rows={
            "synthesis": CapabilityEvidenceRow(
                "synthesis", evidence=(), unsupported_reason="no artifact evidence"
            ),
            "listing": CapabilityEvidenceRow("listing", evidence=("out/a.json",)),
        },
    )
    assert entry.supported == frozenset({"listing"})
    with pytest.raises(UnsupportedCapabilityError):
        entry.require_capability("synthesis")


def test_require_capability_gate_on_entry() -> None:
    entry = _entry()
    row = entry.require_capability("artifact_listing")
    assert isinstance(row, CapabilityEvidenceRow)
    with pytest.raises(UnsupportedCapabilityError):
        entry.require_capability("translation")
    with pytest.raises(UnsupportedCapabilityError):
        entry.require_capability("teleportation")
    with pytest.raises(UnknownCapabilityError):
        entry.row("teleportation")


def test_registry_lookup_fails_closed_for_unknown_sources() -> None:
    registry = SourceMatrixRegistry()
    registry.register_contract(_contract())
    assert registry.lookup("demo-source").source_id == "demo-source"
    with pytest.raises(UnknownSourceError):
        registry.lookup("unknown-source")
    with pytest.raises(UnknownSourceError):
        registry.require_capability("unknown-source", "artifact_listing")
    assert registry.sources() == ("demo-source",)
    assert len(registry) == 1
    assert "demo-source" in registry


def test_registry_rejects_duplicate_sources() -> None:
    registry = SourceMatrixRegistry()
    registry.register_contract(_contract())
    with pytest.raises(DuplicateSourceError):
        registry.register_contract(_contract())
    registry.register_contract(_contract(contract_id="other-source"))
    assert len(registry) == 2


def test_registry_require_capability_uses_the_engine_typed_error() -> None:
    registry = SourceMatrixRegistry()
    registry.register_contract(_contract())
    row = registry.require_capability("demo-source", "artifact_listing")
    assert row.capability == "artifact_listing"
    with pytest.raises(UnsupportedCapabilityError) as error:
        registry.require_capability("demo-source", "translation")
    assert error.value.capability == "translation"
    assert error.value.adapter == "demo-source"


def test_intersect_capabilities_plain() -> None:
    assert intersect_capabilities({"a", "b"}, {"b", "c"}) == frozenset({"b"})


def test_version_ledger_is_append_only_and_never_overwrites() -> None:
    ledger = VersionLedger()
    assert ledger.latest is None
    assert len(ledger) == 0
    ledger = ledger.append(SourceVersion("v1", "a" * 64))
    ledger = ledger.append(SourceVersion("v2", "b" * 64))
    assert len(ledger) == 2
    assert ledger.latest == SourceVersion("v2", "b" * 64)
    assert ledger.require("v1").content_sha256 == "a" * 64
    assert ledger.by_id("missing") is None
    assert [version.version_id for version in ledger] == ["v1", "v2"]
    assert ledger.to_dict()["versions"][0]["version_id"] == "v1"
    with pytest.raises(UnknownVersionError):
        ledger.require("missing")


def test_version_ledger_rejects_conflicting_reappend_and_accepts_identical() -> None:
    ledger = VersionLedger((SourceVersion("v1", "a" * 64),))
    same = ledger.append(SourceVersion("v1", "a" * 64))
    assert same is ledger  # idempotent, no overwrite
    with pytest.raises(VersionConflictError) as error:
        ledger.append(SourceVersion("v1", "b" * 64))
    assert error.value.version_id == "v1"


def test_entry_to_dict_roundtrip_is_json_ready() -> None:
    entry = _entry()
    data = entry.to_dict()
    assert data["source_id"] == "demo-source"
    assert data["supported"] == sorted(entry.supported)
    json.dumps(data)  # must serialize without adaptation
