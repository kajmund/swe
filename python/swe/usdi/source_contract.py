"""Load, validate and type the common capability-aware source contract (v2).

This module owns the *mechanism* side of the source contract: it ships the
machine-readable contract schema (``usdi_source_contract.schema_v2.json``),
validates documents against it, and maps them onto a frozen typed model for
capabilities, phases, identity, versions, subscribe policy, rights, blockers,
cost and trust.  The domain side (source-specific vocabulary, tables and
policy) is host configuration: source names never appear in this module.

Validation is fail-closed in two layers:

1. JSON Schema (draft 2020-12) for structure: required fields, ``const``
   values (trust labels, ``fabricated=false``, ``executed=false``,
   ``asr_opt_in.enabled=false``, ``fetch_time_independent=true``), enums,
   patterns and types.
2. A strict vocabulary walk over the *declared field sets* of schema v2.
   The schema itself is the permissive wire form (``additionalProperties``
   is largely true), but the typed loader never silently accepts an unknown
   field: it raises :class:`SourceContractValidationError` with the exact
   JSON path.  The one intentional open bag is ``media_units[*].properties``,
   a data container whose keys are source data, not contract vocabulary.

The typed model is frozen and fail-closed as well: a capability without
evidence is never treated as supported, an unsupported phase must say why, a
blocker can never claim ``fabricated=true``, and capability lookups raise
instead of degrading silently.  ``require_capability`` reuses the generic
``UnsupportedCapabilityError`` from :mod:`swe.graph_boundary` so the engine
capability gate and the source capability gate are the same typed error.

Source versions follow the schema v2 ledger: one :class:`SourceVersion` per
observed version, identified by ``version_id`` + ``content_sha256``, with
optional validity window and observed signals.  A new signal means a new
version entry -- never a silent overwrite (see :mod:`swe.usdi.source_matrix`
for the append-only ledger and :mod:`swe.usdi.source_subscription` for the
host-paced re-drive decision).
"""

from __future__ import annotations

import json
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from functools import cache
from pathlib import Path
from types import MappingProxyType
from typing import Any, Literal

from jsonschema import Draft202012Validator

from swe.graph_boundary import UnsupportedCapabilityError

CONTRACT_FORMAT = "usdi.source_contract/v2"
SCHEMA_ID = "https://usdi.integration.local/schemas/usdi_source_contract.schema_v2.json"
SCHEMA_PATH = Path(__file__).with_name("usdi_source_contract.schema_v2.json")

#: Frozen trust labels (schema v2 ``trust`` section; never promoted).
TRUST_LABELS = frozenset(
    {"experiment_discovery_only", "untrusted_discovery", "discovery_hint", "UNVERIFIED"}
)

PHASE_NAMES = ("discovery", "fetch", "normalize", "version", "subscribe")
PHASE_STATUSES = ("supported", "unsupported", "blocked", "not_exercised")
CAPABILITY_STATUSES = ("supported", "unsupported", "blocked", "proposal")

_SUPPORTED = "supported"
_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")


class SourceContractError(Exception):
    """Base error for source-contract mechanics."""


class SourceContractLoadError(SourceContractError):
    """The contract file cannot be read or parsed as JSON."""


class SourceContractValidationError(SourceContractError):
    """The document violates schema v2 or the strict vocabulary.

    ``violations`` is a sequence of ``(json_path, message)`` pairs; the loader
    reports every violation it can find instead of stopping at the first.
    """

    def __init__(self, violations: Sequence[tuple[str, str]]) -> None:
        listing = "; ".join(f"{path}: {message}" for path, message in violations)
        super().__init__(f"source contract validation failed ({len(violations)}): {listing}")
        self.violations = tuple(violations)


class UnknownCapabilityError(SourceContractError):
    """A capability name is not part of the contract at all."""

    def __init__(self, capability: str, *, contract_id: str) -> None:
        super().__init__(f"contract {contract_id!r} declares no capability {capability!r}")
        self.capability = capability
        self.contract_id = contract_id


class UnknownPhaseError(SourceContractError):
    """A phase name is outside the frozen phase model."""

    def __init__(self, phase: str) -> None:
        super().__init__(f"unknown phase {phase!r}; expected one of {PHASE_NAMES}")
        self.phase = phase


class UnsupportedPhaseError(SourceContractError):
    """The contract declares the phase unsupported, blocked or absent."""

    def __init__(self, phase: str, *, contract_id: str, reason: str | None = None) -> None:
        detail = f": {reason}" if reason else ""
        super().__init__(f"contract {contract_id!r} does not support phase {phase!r}{detail}")
        self.phase = phase
        self.contract_id = contract_id


@cache
def load_schema() -> dict[str, Any]:
    """The bundled schema v2 document (parsed once, shared)."""

    return json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))


#: Strict field vocabulary per schema v2 node.  Key ``""`` is the document
#: root; ``"capabilities"`` governs each item of ``capabilities[]`` and so on.
#: This mirrors the ``properties`` sets of the shipped schema and is enforced
#: fail-closed by the loader; extending it requires a schema version bump.
_STRICT_VOCABULARY: Mapping[str, frozenset[str]] = {
    "": frozenset(
        {
            "format",
            "contract_id",
            "source",
            "status",
            "phases",
            "capabilities",
            "identity",
            "versions",
            "subscribe",
            "rights",
            "media_units",
            "text_units",
            "exact_provenance",
            "blockers",
            "cost",
            "trust",
            "boundary",
        }
    ),
    "source": frozenset(
        {"name", "canonical_url", "parser_primary", "reference_client", "notes"}
    ),
    "phases": frozenset({"name", "status", "reason", "evidence", "owner"}),
    "capabilities": frozenset(
        {"name", "status", "evidence", "reason", "fields", "fail_closed"}
    ),
    "identity": frozenset({"artifact_id", "source_url", "fields"}),
    "versions": frozenset(
        {
            "artifact_sha256",
            "content_hash",
            "fetch_time_independent",
            "source_versions",
            "has_version",
        }
    ),
    "versions.source_versions": frozenset(
        {"version_id", "valid_from", "valid_to", "content_sha256", "signals", "evidence"}
    ),
    "versions.has_version": frozenset({"from", "edge", "to", "projection_target"}),
    "subscribe": frozenset({"supported", "mechanism", "signals", "policy", "unsupported_reason"}),
    "subscribe.policy": frozenset(
        {"ttl_ms", "conditional_request", "etag_never_alone_as_version", "unchanged_rule"}
    ),
    "rights": frozenset(
        {
            "redistribution_allowed",
            "restrictions",
            "license",
            "license_source",
            "terms_url",
            "rights_status",
            "ai_training",
            "robots_signals",
            "asr_opt_in",
        }
    ),
    "rights.asr_opt_in": frozenset({"allowed_scope", "enabled", "documented_in"}),
    "media_units": frozenset(
        {
            "unit_id",
            "kind",
            "start_ms",
            "end_ms",
            "start",
            "end",
            "text",
            "char_start",
            "char_end",
            "cue_hash",
            "locator",
            "language",
            "properties",
        }
    ),
    "text_units": frozenset(
        {"unit_id", "span_id", "start", "end", "quote", "text_hash", "parent_id", "locator"}
    ),
    "exact_provenance": frozenset(
        {
            "artifact_hash_matches_bytes",
            "span_slice_matches_quote",
            "hash_matches_quote",
            "units_inside_span",
            "units_cover_span_without_gap",
            "verifier",
            "verification_claim",
        }
    ),
    "blockers": frozenset(
        {
            "code",
            "stage",
            "message",
            "http_status",
            "attempts",
            "fabricated",
            "reconstructed_from_report",
            "reconstruction_note",
        }
    ),
    "blockers.attempts": frozenset({"attempt", "code", "message"}),
    "cost": frozenset({"incurred_usd", "reference_rows", "note"}),
    "cost.reference_rows": frozenset({"label", "amount_usd", "source", "executed"}),
    "trust": frozenset({"experiment", "trust", "claim_role", "verification"}),
    "boundary": frozenset(
        {"swe_generic_reused", "swe_generic_new", "research_domain", "graph_seam", "evidence_seam"}
    ),
}

#: Object containers whose keys are source data, not contract vocabulary.
_OPEN_BAGS = frozenset({"media_units.properties"})


def _freeze(value: Any) -> Any:
    """Deep-freeze a JSON-like value so the model cannot be mutated in place."""

    if isinstance(value, Mapping):
        return MappingProxyType({key: _freeze(item) for key, item in value.items()})
    if isinstance(value, (list, tuple)):
        return tuple(_freeze(item) for item in value)
    if isinstance(value, (set, frozenset)):
        return frozenset(_freeze(item) for item in value)
    return value


def _vocabulary_violations(document: Any) -> list[tuple[str, str]]:
    """Fail-closed walk over schema v2's declared field sets.

    Returns ``(json_path, message)`` for every unknown object key.  Values are
    not inspected here; JSON Schema already validates types, enums and
    patterns.  The walk is tolerant of schema violations: it only reports
    unknown keys, so a structurally broken document still yields one combined
    error listing from :func:`validate_document`.
    """

    violations: list[tuple[str, str]] = []

    def walk(value: Any, section: str, segments: list[Any]) -> None:
        if isinstance(value, Mapping):
            if section in _STRICT_VOCABULARY and section not in _OPEN_BAGS:
                allowed = _STRICT_VOCABULARY[section]
                for key in value:
                    if key not in allowed:
                        json_path = "$" + "".join(f"[{s}]" if isinstance(s, int) else f".{s}" for s in segments) + f".{key}"
                        violations.append(
                            (
                                json_path,
                                f"unknown field {key!r} in {section or 'root'} "
                                "(fail-closed: the vocabulary is fixed by schema v2)",
                            )
                        )
            for key, item in value.items():
                nested = f"{section}.{key}" if section else key
                walk(item, nested, segments + [key])
        elif isinstance(value, list):
            for index, item in enumerate(value):
                walk(item, section, segments + [index])

    walk(document, "", [])
    return violations


def validate_document(document: Any) -> None:
    """Schema-validate and fail-closed-vocabulary-check ``document``.

    Raises :class:`SourceContractValidationError` listing every violation.
    Unknown fields are never silently accepted.  Validation is fully offline:
    the bundled schema has no external references.
    """

    violations: list[tuple[str, str]] = []
    if isinstance(document, Mapping):
        validator = Draft202012Validator(load_schema())
        for error in validator.iter_errors(document):
            violations.append((error.json_path, error.message))
    else:
        violations.append(("$", "document must be a JSON object"))
    violations.extend(_vocabulary_violations(document))
    if violations:
        raise SourceContractValidationError(violations)


def _require_text(value: Any, field_name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise SourceContractValidationError([(field_name, "must be a non-empty string")])
    return value


def _require_sha256(value: Any, field_name: str) -> str:
    text = _require_text(value, field_name)
    if not _SHA256_RE.fullmatch(text):
        raise SourceContractValidationError([(field_name, "must be 64 lowercase hex characters")])
    return text


@dataclass(frozen=True, slots=True)
class Capability:
    """One declared capability with artifact evidence (fail-closed).

    A capability whose status is not ``supported`` or whose evidence list is
    empty is never treated as delivered, whatever the declaration claims.
    """

    name: str
    status: Literal["supported", "unsupported", "blocked", "proposal"]
    evidence: tuple[str, ...] = ()
    reason: str | None = None
    fields: tuple[str, ...] = ()
    fail_closed: str | None = None

    def __post_init__(self) -> None:
        _require_text(self.name, "capability.name")
        if self.status not in CAPABILITY_STATUSES:
            raise SourceContractValidationError(
                [("capability.status", f"must be one of {CAPABILITY_STATUSES}")]
            )
        object.__setattr__(self, "evidence", tuple(self.evidence))
        object.__setattr__(self, "fields", tuple(self.fields))
        if self.status != _SUPPORTED and self.reason is None:
            raise SourceContractValidationError(
                [(f"capabilities[{self.name}].reason", "required when status != 'supported'")]
            )
        if self.status == _SUPPORTED and not self.evidence:
            raise SourceContractValidationError(
                [
                    (
                        f"capabilities[{self.name}].evidence",
                        "a supported capability requires evidence; without evidence it "
                        "counts as unsupported (fail-closed)",
                    )
                ]
            )

    @property
    def is_supported(self) -> bool:
        """True only with status ``supported`` and non-empty evidence."""

        return self.status == _SUPPORTED and bool(self.evidence)


@dataclass(frozen=True, slots=True)
class Phase:
    """One frozen phase of the capability-driven phase model.

    An unsupported phase must be declared explicitly with a reason; the
    contract never leaves a phase silently undecided.
    """

    name: Literal["discovery", "fetch", "normalize", "version", "subscribe"]
    status: Literal["supported", "unsupported", "blocked", "not_exercised"]
    reason: str | None = None
    evidence: tuple[str, ...] = ()
    owner: Literal["swe_mechanism", "research_policy"] | None = None

    def __post_init__(self) -> None:
        if self.name not in PHASE_NAMES:
            raise SourceContractValidationError(
                [("phase.name", f"must be one of {PHASE_NAMES}")]
            )
        if self.status not in PHASE_STATUSES:
            raise SourceContractValidationError(
                [("phase.status", f"must be one of {PHASE_STATUSES}")]
            )
        object.__setattr__(self, "evidence", tuple(self.evidence))
        if self.status != _SUPPORTED and self.reason is None:
            raise SourceContractValidationError(
                [(f"phases[{self.name}].reason", "required when status != 'supported'")]
            )


@dataclass(frozen=True, slots=True)
class Identity:
    """Source identity: a stable artifact id plus optional source-specific ids."""

    artifact_id: str
    source_url: str | None = None
    fields: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        _require_text(self.artifact_id, "identity.artifact_id")
        object.__setattr__(self, "fields", tuple(self.fields))


@dataclass(frozen=True, slots=True)
class SourceVersion:
    """One observed source version (schema v2 ledger row).

    ``version_id`` + ``content_sha256`` identify the version; ``valid_from`` /
    ``valid_to`` bound its rights window and ``signals`` records the version
    signals that were observed (etag, last-modified, feed-updated, ...).  A
    new signal means a new :class:`SourceVersion` -- never a silent overwrite.
    """

    version_id: str
    content_sha256: str
    valid_from: str | None = None
    valid_to: str | None = None
    signals: tuple[str, ...] = ()
    evidence: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        _require_text(self.version_id, "version_id")
        _require_sha256(self.content_sha256, "content_sha256")
        if self.valid_from is not None:
            _require_text(self.valid_from, "valid_from")
        if self.valid_to is not None:
            _require_text(self.valid_to, "valid_to")
        object.__setattr__(self, "signals", tuple(self.signals))
        object.__setattr__(self, "evidence", tuple(self.evidence))

    def to_dict(self) -> dict[str, Any]:
        """JSON-ready mapping; the content hash is always included."""

        result: dict[str, Any] = {"version_id": self.version_id, "content_sha256": self.content_sha256}
        if self.valid_from is not None:
            result["valid_from"] = self.valid_from
        if self.valid_to is not None:
            result["valid_to"] = self.valid_to
        if self.signals:
            result["signals"] = list(self.signals)
        if self.evidence:
            result["evidence"] = list(self.evidence)
        return result


@dataclass(frozen=True, slots=True)
class Versions:
    """Versioning section: the fetch-time-independent hash pair plus the ledger."""

    fetch_time_independent: bool
    source_versions: tuple[SourceVersion, ...]
    artifact_sha256: str | None = None
    content_hash: str | None = None

    def __post_init__(self) -> None:
        if self.fetch_time_independent is not True:
            raise SourceContractValidationError(
                [("versions.fetch_time_independent", "must be true (schema v2 const)")]
            )
        object.__setattr__(self, "source_versions", tuple(self.source_versions))


@dataclass(frozen=True, slots=True)
class SubscribePolicy:
    """Host-paced re-drive policy data (mechanism stays in the host).

    ``ttl_ms=None`` means no polling.  ``etag_never_alone_as_version`` is
    schema v2 const true: an etag may confirm, never alone create, a version.
    """

    ttl_ms: int | None = None
    conditional_request: bool | None = None
    etag_never_alone_as_version: bool | None = None
    unchanged_rule: str | None = None

    def __post_init__(self) -> None:
        if self.ttl_ms is not None and (
            not isinstance(self.ttl_ms, int) or isinstance(self.ttl_ms, bool) or self.ttl_ms < 0
        ):
            raise SourceContractValidationError(
                [("subscribe.policy.ttl_ms", "must be a non-negative integer or null")]
            )
        if self.etag_never_alone_as_version is False:
            raise SourceContractValidationError(
                [
                    (
                        "subscribe.policy.etag_never_alone_as_version",
                        "must be true (schema v2 const); an etag is never alone a version",
                    )
                ]
            )


@dataclass(frozen=True, slots=True)
class Subscription:
    """Subscribe section: mechanism + signals; policy is host configuration."""

    supported: bool
    mechanism: str
    signals: tuple[str, ...] = ()
    policy: SubscribePolicy | None = None
    unsupported_reason: str | None = None

    def __post_init__(self) -> None:
        _require_text(self.mechanism, "subscribe.mechanism")
        object.__setattr__(self, "signals", tuple(self.signals))
        if self.supported is False and self.unsupported_reason is None:
            raise SourceContractValidationError(
                [
                    (
                        "subscribe.unsupported_reason",
                        "required when subscribe is unsupported (explicit, never silent)",
                    )
                ]
            )


@dataclass(frozen=True, slots=True)
class AsrOptIn:
    """Paid calls are never in the code: ASR is opt-in and documented only."""

    enabled: bool = False
    allowed_scope: str | None = None
    documented_in: str | None = None

    def __post_init__(self) -> None:
        if self.enabled is not False:
            raise SourceContractValidationError(
                [("rights.asr_opt_in.enabled", "must be false (schema v2 const); no paid calls")]
            )


@dataclass(frozen=True, slots=True)
class Rights:
    """Rights section: a technical boundary, never a legal assessment."""

    redistribution_allowed: bool | None
    restrictions: tuple[str, ...]
    rights_status: str
    license: str | None = None
    license_source: str | None = None
    terms_url: str | None = None
    ai_training: str | None = None
    robots_signals: tuple[str, ...] = ()
    asr_opt_in: AsrOptIn | None = None

    def __post_init__(self) -> None:
        if self.rights_status != "not_reviewed_discovery_only":
            raise SourceContractValidationError(
                [
                    (
                        "rights.rights_status",
                        "must be 'not_reviewed_discovery_only' (schema v2 const)",
                    )
                ]
            )
        object.__setattr__(self, "restrictions", tuple(self.restrictions))
        object.__setattr__(self, "robots_signals", tuple(self.robots_signals))


@dataclass(frozen=True, slots=True)
class BlockAttempt:
    """One observed attempt recorded by a typed blocker (no retry loop here)."""

    attempt: int
    code: str | None = None
    message: str | None = None

    def __post_init__(self) -> None:
        if isinstance(self.attempt, bool) or not isinstance(self.attempt, int) or self.attempt < 1:
            raise SourceContractValidationError(
                [("blockers.attempts[].attempt", "must be a positive integer")]
            )


@dataclass(frozen=True, slots=True)
class SourceBlocker:
    """Typed blocker: an observed condition, never fabricated or bypassed."""

    code: str
    stage: str
    fabricated: bool = False
    message: str | None = None
    http_status: int | None = None
    attempts: tuple[BlockAttempt, ...] = ()
    reconstructed_from_report: bool | None = None
    reconstruction_note: str | None = None

    def __post_init__(self) -> None:
        _require_text(self.code, "blocker.code")
        _require_text(self.stage, "blocker.stage")
        if self.fabricated is not False:
            raise SourceContractValidationError(
                [("blocker.fabricated", "must be false (schema v2 const)")]
            )
        object.__setattr__(self, "attempts", tuple(self.attempts))

    def to_dict(self) -> dict[str, Any]:
        """JSON-ready mapping for metrics and host reporting."""

        result: dict[str, Any] = {
            "code": self.code,
            "stage": self.stage,
            "fabricated": self.fabricated,
        }
        if self.message is not None:
            result["message"] = self.message
        if self.http_status is not None:
            result["http_status"] = self.http_status
        if self.attempts:
            result["attempts"] = [
                {"attempt": a.attempt, **({"code": a.code} if a.code else {}),
                 **({"message": a.message} if a.message else {})}
                for a in self.attempts
            ]
        if self.reconstructed_from_report is not None:
            result["reconstructed_from_report"] = self.reconstructed_from_report
        if self.reconstruction_note is not None:
            result["reconstruction_note"] = self.reconstruction_note
        return result


@dataclass(frozen=True, slots=True)
class CostRow:
    """A reference price row; executed calls are never allowed (const false)."""

    label: str
    amount_usd: float
    source: str | None = None
    executed: bool = False

    def __post_init__(self) -> None:
        _require_text(self.label, "cost.reference_rows[].label")
        if self.executed is not False:
            raise SourceContractValidationError(
                [("cost.reference_rows[].executed", "must be false (schema v2 const)")]
            )


@dataclass(frozen=True, slots=True)
class Cost:
    """Honest cost accounting: incurred is always zero in the tracks."""

    incurred_usd: float = 0.0
    reference_rows: tuple[CostRow, ...] = ()
    note: str | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "reference_rows", tuple(self.reference_rows))


@dataclass(frozen=True, slots=True)
class Trust:
    """Frozen trust labels; never promoted to a verification claim."""

    experiment: str
    trust: str
    claim_role: str
    verification: str

    def __post_init__(self) -> None:
        for name in ("experiment", "trust", "claim_role", "verification"):
            if getattr(self, name) not in TRUST_LABELS:
                raise SourceContractValidationError(
                    [(f"trust.{name}", f"must be one of the frozen trust labels {sorted(TRUST_LABELS)}")]
                )


@dataclass(frozen=True, slots=True)
class SourceContract:
    """The typed, validated source contract (fail-closed lookups included).

    ``media_units``, ``text_units``, ``exact_provenance`` and ``boundary`` are
    validated against schema v2 but stay opaque frozen JSON: the domain types
    they describe are not defined in the engine.  ``document`` is the frozen
    original so hosts can project the raw form when they need it.
    """

    format: str
    contract_id: str
    source: Mapping[str, Any]
    status: str
    phases: tuple[Phase, ...]
    capabilities: tuple[Capability, ...]
    identity: Identity
    versions: Versions
    subscribe: Subscription
    rights: Rights
    blockers: tuple[SourceBlocker, ...]
    cost: Cost
    trust: Trust
    media_units: tuple[Mapping[str, Any], ...]
    text_units: tuple[Mapping[str, Any], ...]
    exact_provenance: Mapping[str, Any]
    boundary: Mapping[str, Any]
    document: Mapping[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        _require_text(self.contract_id, "contract_id")
        object.__setattr__(self, "source", _freeze(self.source))
        object.__setattr__(self, "phases", tuple(self.phases))
        object.__setattr__(self, "capabilities", tuple(self.capabilities))
        object.__setattr__(self, "blockers", tuple(self.blockers))
        object.__setattr__(self, "media_units", _freeze(self.media_units))
        object.__setattr__(self, "text_units", _freeze(self.text_units))
        object.__setattr__(self, "exact_provenance", _freeze(self.exact_provenance))
        object.__setattr__(self, "boundary", _freeze(self.boundary))
        object.__setattr__(self, "document", _freeze(self.document))
        if self.format != CONTRACT_FORMAT:
            raise SourceContractValidationError(
                [("format", f"must be {CONTRACT_FORMAT!r} (schema v2 const)")]
            )
        if self.status != "experiment_discovery_only":
            raise SourceContractValidationError(
                [("status", "must be 'experiment_discovery_only' (schema v2 const)")]
            )
        names = [capability.name for capability in self.capabilities]
        duplicates = sorted({name for name in names if names.count(name) > 1})
        if duplicates:
            raise SourceContractValidationError(
                [("capabilities", f"duplicate capability names: {duplicates}")]
            )
        phase_names = [phase.name for phase in self.phases]
        phase_duplicates = sorted({name for name in phase_names if phase_names.count(name) > 1})
        if phase_duplicates:
            raise SourceContractValidationError(
                [("phases", f"duplicate phase names: {phase_duplicates}")]
            )
        version_ids = [version.version_id for version in self.versions.source_versions]
        version_duplicates = sorted({vid for vid in version_ids if version_ids.count(vid) > 1})
        if version_duplicates:
            raise SourceContractValidationError(
                [("versions.source_versions", f"duplicate version ids: {version_duplicates}")]
            )

    @property
    def capabilities_by_name(self) -> Mapping[str, Capability]:
        return MappingProxyType({capability.name: capability for capability in self.capabilities})

    @property
    def supported_capabilities(self) -> frozenset[str]:
        return frozenset(
            capability.name for capability in self.capabilities if capability.is_supported
        )

    def capability(self, name: str) -> Capability:
        """Fail-closed lookup: an unknown capability name raises."""

        capability = self.capabilities_by_name.get(name)
        if capability is None:
            raise UnknownCapabilityError(name, contract_id=self.contract_id)
        return capability

    def require_capability(self, name: str, *, adapter: str | None = None) -> Capability:
        """Fail-closed gate: raise unless the capability is supported with evidence.

        Reuses the generic engine error so the source capability gate and the
        graph capability gate are the same typed exception.
        """

        capability = self.capability(name)
        if not capability.is_supported:
            raise UnsupportedCapabilityError(name, adapter=adapter or self.contract_id)
        return capability

    def phase(self, name: str) -> Phase:
        if name not in PHASE_NAMES:
            raise UnknownPhaseError(name)
        for phase in self.phases:
            if phase.name == name:
                return phase
        raise UnknownPhaseError(name)

    def require_phase(self, name: str) -> Phase:
        """Fail-closed phase gate: absent or unsupported phases raise."""

        phase = self.phase(name)
        if phase.status != _SUPPORTED:
            raise UnsupportedPhaseError(
                name, contract_id=self.contract_id, reason=phase.reason
            )
        return phase


def _build_contract(document: Mapping[str, Any]) -> SourceContract:
    """Map a validated document onto the typed model (defense in depth)."""

    versions = document["versions"]
    subscribe = document["subscribe"]
    policy_data = subscribe.get("policy") or {}
    rights = document["rights"]
    asr_data = rights.get("asr_opt_in") or {}
    cost = document.get("cost") or {}
    reference_rows = cost.get("reference_rows") or []
    blockers = document.get("blockers") or []
    return SourceContract(
        format=document["format"],
        contract_id=document["contract_id"],
        source=document.get("source") or {},
        status=document["status"],
        phases=tuple(Phase(**phase) for phase in document.get("phases") or []),
        capabilities=tuple(Capability(**capability) for capability in document.get("capabilities") or []),
        identity=Identity(
            artifact_id=document["identity"]["artifact_id"],
            source_url=document["identity"].get("source_url"),
            fields=tuple(document["identity"].get("fields") or []),
        ),
        versions=Versions(
            fetch_time_independent=versions["fetch_time_independent"],
            source_versions=tuple(
                SourceVersion(
                    version_id=version["version_id"],
                    content_sha256=version["content_sha256"],
                    valid_from=version.get("valid_from"),
                    valid_to=version.get("valid_to"),
                    signals=tuple(version.get("signals") or []),
                    evidence=tuple(version.get("evidence") or []),
                )
                for version in versions.get("source_versions") or []
            ),
            artifact_sha256=versions.get("artifact_sha256"),
            content_hash=versions.get("content_hash"),
        ),
        subscribe=Subscription(
            supported=subscribe["supported"],
            mechanism=subscribe["mechanism"],
            signals=tuple(subscribe.get("signals") or []),
            policy=SubscribePolicy(**policy_data) if policy_data else None,
            unsupported_reason=subscribe.get("unsupported_reason"),
        ),
        rights=Rights(
            redistribution_allowed=rights.get("redistribution_allowed"),
            restrictions=tuple(rights.get("restrictions") or []),
            rights_status=rights["rights_status"],
            license=rights.get("license"),
            license_source=rights.get("license_source"),
            terms_url=rights.get("terms_url"),
            ai_training=rights.get("ai_training"),
            robots_signals=tuple(rights.get("robots_signals") or []),
            asr_opt_in=AsrOptIn(
                enabled=asr_data.get("enabled", False),
                allowed_scope=asr_data.get("allowed_scope"),
                documented_in=asr_data.get("documented_in"),
            )
            if "asr_opt_in" in rights
            else None,
        ),
        blockers=tuple(
            SourceBlocker(
                code=blocker["code"],
                stage=blocker["stage"],
                fabricated=blocker.get("fabricated", False),
                message=blocker.get("message"),
                http_status=blocker.get("http_status"),
                attempts=tuple(
                    BlockAttempt(**attempt) for attempt in blocker.get("attempts") or []
                ),
                reconstructed_from_report=blocker.get("reconstructed_from_report"),
                reconstruction_note=blocker.get("reconstruction_note"),
            )
            for blocker in blockers
        ),
        cost=Cost(
            incurred_usd=cost.get("incurred_usd", 0.0),
            reference_rows=tuple(
                CostRow(
                    label=row["label"],
                    amount_usd=row["amount_usd"],
                    source=row.get("source"),
                    executed=row.get("executed", False),
                )
                for row in reference_rows
            ),
            note=cost.get("note"),
        ),
        trust=Trust(
            experiment=document["trust"]["experiment"],
            trust=document["trust"]["trust"],
            claim_role=document["trust"]["claim_role"],
            verification=document["trust"]["verification"],
        ),
        media_units=tuple(document.get("media_units") or []),
        text_units=tuple(document.get("text_units") or []),
        exact_provenance=document.get("exact_provenance") or {},
        boundary=document.get("boundary") or {},
        document=document,
    )


def load_contract_text(text: str, *, label: str = "<text>") -> SourceContract:
    """Parse, validate and type a contract document (offline, deterministic)."""

    try:
        document = json.loads(text)
    except json.JSONDecodeError as error:
        raise SourceContractLoadError(
            f"contract {label!r} is not valid JSON: {error.msg} at line {error.lineno} "
            f"column {error.colno}"
        ) from error
    validate_document(document)
    return _build_contract(document)


def load_contract_file(path: str | Path) -> SourceContract:
    """Load a contract from a JSON file on disk."""

    source_path = Path(path)
    try:
        text = source_path.read_text(encoding="utf-8")
    except OSError as error:
        raise SourceContractLoadError(f"cannot read contract {source_path!s}: {error}") from error
    return load_contract_text(text, label=str(source_path))
