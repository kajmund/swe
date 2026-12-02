"""USDI source_contract: schema validation, typed model, fail-closed loading."""

from __future__ import annotations

import json

import pytest
from jsonschema import Draft202012Validator

import swe.usdi.source_contract as module
from swe.graph_boundary import UnsupportedCapabilityError
from swe.usdi.source_contract import (
    CONTRACT_FORMAT,
    SCHEMA_PATH,
    BlockAttempt,
    SourceBlocker,
    SourceContract,
    SourceContractLoadError,
    SourceContractValidationError,
    SourceVersion,
    Trust,
    UnknownCapabilityError,
    UnknownPhaseError,
    UnsupportedPhaseError,
    load_contract_file,
    load_contract_text,
    load_schema,
    validate_document,
)
from usdi_helpers import contract_document, contract_json


def _load(**kwargs) -> SourceContract:
    return load_contract_text(contract_json(**kwargs))


def _validation_error(text: str) -> SourceContractValidationError:
    with pytest.raises(SourceContractValidationError) as error:
        load_contract_text(text)
    return error.value


def test_shipped_schema_is_valid_draft_2020_12() -> None:
    schema = load_schema()
    assert schema["$id"] == module.SCHEMA_ID
    assert schema["properties"]["format"]["const"] == CONTRACT_FORMAT
    assert SCHEMA_PATH.is_file()
    # The bundled metaschema check is fully offline.
    Draft202012Validator.check_schema(schema)
    assert load_schema() is schema  # cached


def test_valid_contract_builds_the_typed_model() -> None:
    contract = _load()
    assert contract.format == CONTRACT_FORMAT
    assert contract.contract_id == "demo-source"
    assert contract.status == "experiment_discovery_only"
    assert {capability.name for capability in contract.capabilities} == {
        "artifact_listing",
        "raw_fetch",
        "span_normalization",
        "version_hashing",
        "translation",
    }
    assert contract.supported_capabilities == {
        "artifact_listing",
        "raw_fetch",
        "span_normalization",
        "version_hashing",
    }
    assert [phase.name for phase in contract.phases] == [
        "discovery",
        "fetch",
        "normalize",
        "version",
        "subscribe",
    ]
    assert contract.phase("subscribe").status == "unsupported"
    assert contract.identity.artifact_id == "demo-1"
    assert contract.versions.source_versions[0].version_id == "v1"
    assert contract.subscribe.supported is True
    assert contract.subscribe.policy is not None
    assert contract.subscribe.policy.ttl_ms == 60000
    assert contract.rights.redistribution_allowed is False
    assert contract.rights.rights_status == "not_reviewed_discovery_only"
    assert contract.trust.verification == "UNVERIFIED"
    assert dict(contract.document)["format"] == CONTRACT_FORMAT


def test_require_capability_gate_is_fail_closed() -> None:
    contract = _load()
    assert contract.require_capability("artifact_listing").name == "artifact_listing"
    with pytest.raises(UnsupportedCapabilityError):
        contract.require_capability("translation")
    with pytest.raises(UnknownCapabilityError):
        contract.require_capability("teleportation")
    with pytest.raises(UnknownCapabilityError):
        contract.capability("teleportation")


def test_require_phase_gate_is_fail_closed() -> None:
    contract = _load()
    assert contract.require_phase("discovery").name == "discovery"
    with pytest.raises(UnsupportedPhaseError):
        contract.require_phase("subscribe")
    with pytest.raises(UnknownPhaseError):
        contract.require_phase("teleportation")


def test_unknown_top_level_field_fails_closed() -> None:
    error = _validation_error(contract_json(bogus_field=1))
    assert any(path == "$.bogus_field" for path, _ in error.violations)
    assert "bogus_field" in str(error)


def test_unknown_nested_field_fails_closed() -> None:
    document = contract_document()
    document["capabilities"][0]["evidence_paths"] = ["x"]
    error = _validation_error(json.dumps(document))
    assert any(
        path == "$.capabilities[0].evidence_paths" for path, _ in error.violations
    )


def test_unknown_field_in_every_section_fails_closed() -> None:
    document = contract_document()
    document["rights"]["transferable"] = False
    document["versions"]["source_versions"][0]["checksum"] = "x"
    error = _validation_error(json.dumps(document))
    paths = {path for path, _ in error.violations}
    assert "$.rights.transferable" in paths
    assert "$.versions.source_versions[0].checksum" in paths


def test_media_unit_properties_bag_is_open_but_unit_vocabulary_is_not() -> None:
    document = contract_document(
        media_units=[
            {
                "unit_id": "u1",
                "kind": "subtitle_cue",
                "start_ms": 0,
                "end_ms": 100,
                "char_start": 0,
                "char_end": 1,
                "locator": "chars:0-1",
                "properties": {"settings": "align:left", "anything": "goes"},
            }
        ]
    )
    assert _load(media_units=document["media_units"]).media_units  # open bag accepted
    document["media_units"][0]["bogus"] = 1
    error = _validation_error(json.dumps(document))
    assert any(path == "$.media_units[0].bogus" for path, _ in error.violations)


def test_missing_required_field_is_reported_with_path() -> None:
    document = contract_document()
    del document["contract_id"]
    error = _validation_error(json.dumps(document))
    assert any("contract_id" in message for _, message in error.violations)


def test_invalid_json_raises_load_error() -> None:
    with pytest.raises(SourceContractLoadError):
        load_contract_text("{not json")


@pytest.mark.parametrize(
    ("overrides", "needle"),
    [
        ({"trust": {**contract_document()["trust"], "verification": "VERIFIED"}}, "VERIFIED"),
        (
            {"blockers": [{"code": "x/v1", "stage": "fetch", "fabricated": True}]},
            "fabricated",
        ),
        (
            {
                "cost": {
                    "incurred_usd": 0,
                    "reference_rows": [
                        {"label": "asr", "amount_usd": 0.029, "executed": True}
                    ],
                }
            },
            "executed",
        ),
        (
            {
                "rights": {
                    **contract_document()["rights"],
                    "asr_opt_in": {"enabled": True, "documented_in": "x.md"},
                }
            },
            "enabled",
        ),
        ({"status": "production"}, "experiment_discovery_only"),
        ({"format": "usdi.source_contract/v1"}, "usdi.source_contract/v2"),
        (
            {
                "versions": {
                    **contract_document()["versions"],
                    "fetch_time_independent": False,
                }
            },
            "fetch_time_independent",
        ),
    ],
)
def test_schema_const_violations_are_rejected(overrides: dict, needle: str) -> None:
    document = contract_document()
    document.update(overrides)
    error = _validation_error(json.dumps(document))
    assert any(
        needle in path or needle in message for path, message in error.violations
    )


def test_supported_capability_without_evidence_is_rejected() -> None:
    document = contract_document()
    document["capabilities"][0]["evidence"] = []
    error = _validation_error(json.dumps(document))
    assert any("requires evidence" in message for _, message in error.violations)


def test_unsupported_phase_without_reason_is_rejected() -> None:
    document = contract_document()
    document["phases"][4] = {"name": "subscribe", "status": "unsupported"}
    error = _validation_error(json.dumps(document))
    assert any(
        "reason" in path or "reason" in message for path, message in error.violations
    )


def test_unsupported_subscribe_without_reason_is_rejected() -> None:
    document = contract_document(
        subscribe={"supported": False, "mechanism": "host-paced re-drive"}
    )
    error = _validation_error(json.dumps(document))
    assert any(
        "unsupported_reason" in path or "unsupported_reason" in message
        for path, message in error.violations
    )


def test_duplicate_capability_names_are_rejected() -> None:
    document = contract_document()
    document["capabilities"].append(dict(document["capabilities"][0]))
    error = _validation_error(json.dumps(document))
    assert any("duplicate capability names" in message for _, message in error.violations)


def test_duplicate_version_ids_are_rejected() -> None:
    document = contract_document()
    document["versions"]["source_versions"].append(
        dict(document["versions"]["source_versions"][0])
    )
    error = _validation_error(json.dumps(document))
    assert any("duplicate version ids" in message for _, message in error.violations)


def test_trust_constructor_enforces_frozen_labels() -> None:
    with pytest.raises(SourceContractValidationError):
        Trust(
            experiment="experiment_discovery_only",
            trust="untrusted_discovery",
            claim_role="discovery_hint",
            verification="VERIFIED",
        )


def test_source_version_validation_and_serialization() -> None:
    with pytest.raises(SourceContractValidationError):
        SourceVersion("v1", "not-a-sha")
    with pytest.raises(SourceContractValidationError):
        SourceVersion("", "a" * 64)
    version = SourceVersion("v2", "b" * 64, valid_from="2026-01-01", signals=("etag:x",))
    assert version.to_dict()["content_sha256"] == "b" * 64
    assert version.to_dict()["signals"] == ["etag:x"]


def test_blocker_model_is_typed_and_never_fabricated() -> None:
    blocker = SourceBlocker(
        code="demo.blocker/v1",
        stage="fetch",
        http_status=429,
        message="rate limited",
        attempts=(BlockAttempt(1, code="429", message="too many"),),
    )
    data = blocker.to_dict()
    assert data["http_status"] == 429
    assert data["fabricated"] is False
    assert data["attempts"][0]["attempt"] == 1
    with pytest.raises(SourceContractValidationError):
        SourceBlocker(code="x/v1", stage="fetch", fabricated=True)


def test_contract_file_loading(tmp_path) -> None:
    path = tmp_path / "contract.json"
    path.write_text(contract_json(), encoding="utf-8")
    contract = load_contract_file(path)
    assert contract.contract_id == "demo-source"
    with pytest.raises(SourceContractLoadError):
        load_contract_file(tmp_path / "missing.json")


def test_validate_document_accepts_and_rejects() -> None:
    validate_document(contract_document())
    with pytest.raises(SourceContractValidationError):
        validate_document({"format": CONTRACT_FORMAT})


def test_strict_vocabulary_matches_the_shipped_schema() -> None:
    """The fail-closed vocabulary must mirror schema v2's property sets."""

    schema = load_schema()
    paths = {
        "": ("properties",),
        "source": ("properties", "source", "properties"),
        "phases": ("properties", "phases", "items", "properties"),
        "capabilities": ("properties", "capabilities", "items", "properties"),
        "identity": ("properties", "identity", "properties"),
        "versions": ("properties", "versions", "properties"),
        "versions.source_versions": (
            "properties",
            "versions",
            "properties",
            "source_versions",
            "items",
            "properties",
        ),
        "versions.has_version": (
            "properties",
            "versions",
            "properties",
            "has_version",
            "properties",
        ),
        "subscribe": ("properties", "subscribe", "properties"),
        "subscribe.policy": ("properties", "subscribe", "properties", "policy", "properties"),
        "rights": ("properties", "rights", "properties"),
        "rights.asr_opt_in": ("properties", "rights", "properties", "asr_opt_in", "properties"),
        "media_units": ("properties", "media_units", "items", "properties"),
        "text_units": ("properties", "text_units", "items", "properties"),
        "exact_provenance": ("properties", "exact_provenance", "properties"),
        "blockers": ("properties", "blockers", "items", "properties"),
        "blockers.attempts": (
            "properties",
            "blockers",
            "items",
            "properties",
            "attempts",
            "items",
            "properties",
        ),
        "cost": ("properties", "cost", "properties"),
        "cost.reference_rows": (
            "properties",
            "cost",
            "properties",
            "reference_rows",
            "items",
            "properties",
        ),
        "trust": ("properties", "trust", "properties"),
        "boundary": ("properties", "boundary", "properties"),
    }
    assert set(module._STRICT_VOCABULARY) == set(paths)
    for section, vocab in module._STRICT_VOCABULARY.items():
        node = schema
        for step in paths[section]:
            node = node[step]
        assert vocab == set(node), f"vocabulary drift in {section or 'root'}"
