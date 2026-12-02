"""Per-source capability matrix registry with fail-closed lookup.

The matrix records, per source: the *declared* capabilities from the source
contract, the *observed* capabilities the adapter actually demonstrated, the
explicit unsupported set, evidence pointers per capability and the source's
rights restrictions.  The effective supported set is the intersection
``declared ∩ observed`` where each surviving capability has artifact
evidence; a declared capability without evidence counts as unsupported,
never the other way around (fail-closed).

Lookups are fail-closed: an unknown source raises, an absent or unsupported
capability raises the generic engine
:class:`swe.graph_boundary.UnsupportedCapabilityError` (adapter=source id),
so the source gate and the graph gate are the same typed error.

:class:`VersionLedger` is the append-only per-version sha256 ledger: one
:class:`~swe.usdi.source_contract.SourceVersion` per observed version.  A
duplicate version id with a different hash raises instead of overwriting
(never a silent overwrite); an identical re-append is idempotent.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from types import MappingProxyType

from swe.graph_boundary import UnsupportedCapabilityError
from swe.usdi.source_contract import (
    Capability,
    Rights,
    SourceContract,
    SourceVersion,
    UnknownCapabilityError,
)


class SourceMatrixError(Exception):
    """Base error for the source matrix registry."""


class UnknownSourceError(SourceMatrixError):
    """A source id is not registered (fail-closed lookup)."""

    def __init__(self, source_id: str) -> None:
        super().__init__(f"unknown source {source_id!r}")
        self.source_id = source_id


class DuplicateSourceError(SourceMatrixError):
    """The same source id is registered twice."""

    def __init__(self, source_id: str) -> None:
        super().__init__(f"source {source_id!r} is already registered")
        self.source_id = source_id


class VersionConflictError(SourceMatrixError):
    """A version id reappears with a different content hash."""

    def __init__(self, version_id: str, existing: str, incoming: str) -> None:
        super().__init__(
            f"version {version_id!r} already exists with content sha256 {existing!r}; "
            f"incoming {incoming!r} is never silently overwritten"
        )
        self.version_id = version_id


class UnknownVersionError(SourceMatrixError):
    """A version id is not in the ledger."""

    def __init__(self, version_id: str) -> None:
        super().__init__(f"unknown version {version_id!r}")
        self.version_id = version_id


@dataclass(frozen=True, slots=True)
class CapabilityEvidenceRow:
    """One matrix cell: the evidence and restrictions behind a capability."""

    capability: str
    evidence: tuple[str, ...] = ()
    rights_restrictions: tuple[str, ...] = ()
    unsupported_reason: str | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.capability, str) or not self.capability.strip():
            raise SourceMatrixError("capability must be a non-empty string")
        object.__setattr__(self, "evidence", tuple(self.evidence))
        object.__setattr__(self, "rights_restrictions", tuple(self.rights_restrictions))

    @property
    def is_supported(self) -> bool:
        return bool(self.evidence)

    def to_dict(self) -> dict[str, object]:
        result: dict[str, object] = {
            "capability": self.capability,
            "evidence": list(self.evidence),
            "rights_restrictions": list(self.rights_restrictions),
        }
        if self.unsupported_reason is not None:
            result["unsupported_reason"] = self.unsupported_reason
        return result


@dataclass(frozen=True, slots=True)
class SourceMatrixEntry:
    """The declared∩observed capability matrix for one source."""

    source_id: str
    declared: frozenset[str]
    observed: frozenset[str]
    unsupported: frozenset[str]
    rows: Mapping[str, CapabilityEvidenceRow]
    rights: Rights | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.source_id, str) or not self.source_id.strip():
            raise SourceMatrixError("source_id must be a non-empty string")
        object.__setattr__(self, "declared", frozenset(self.declared))
        object.__setattr__(self, "observed", frozenset(self.observed))
        object.__setattr__(self, "unsupported", frozenset(self.unsupported))
        frozen_rows = {name: row for name, row in self.rows.items()}
        for name, row in frozen_rows.items():
            if row.capability != name:
                raise SourceMatrixError(
                    f"matrix row key {name!r} does not match capability {row.capability!r}"
                )
        object.__setattr__(self, "rows", MappingProxyType(frozen_rows))

    @classmethod
    def from_contract(
        cls, contract: SourceContract, *, observed: Iterable[str] | None = None
    ) -> SourceMatrixEntry:
        """Build the matrix row from a typed contract.

        ``observed`` is the adapter's demonstrated capability set; it defaults
        to the contract's supported-with-evidence set (the contract's own
        declaration is the strongest evidence available before a run).
        """

        declared = frozenset(capability.name for capability in contract.capabilities)
        observed_set = (
            frozenset(observed)
            if observed is not None
            else contract.supported_capabilities
        )
        unsupported = frozenset(
            capability.name
            for capability in contract.capabilities
            if not capability.is_supported
        )
        rows: dict[str, CapabilityEvidenceRow] = {}
        for capability in contract.capabilities:
            rows[capability.name] = CapabilityEvidenceRow(
                capability=capability.name,
                evidence=capability.evidence if capability.is_supported else (),
                rights_restrictions=contract.rights.restrictions,
                unsupported_reason=capability.reason if not capability.is_supported else None,
            )
        return cls(
            source_id=contract.contract_id,
            declared=declared,
            observed=observed_set,
            unsupported=unsupported,
            rows=rows,
            rights=contract.rights,
        )

    @property
    def supported(self) -> frozenset[str]:
        """declared ∩ observed, evidence required (fail-closed)."""

        return frozenset(
            name
            for name in self.declared.intersection(self.observed)
            if name in self.rows and self.rows[name].is_supported
        )

    def row(self, name: str) -> CapabilityEvidenceRow:
        if name not in self.rows:
            raise UnknownCapabilityError(name, contract_id=self.source_id)
        return self.rows[name]

    def require_capability(self, name: str) -> CapabilityEvidenceRow:
        """Fail-closed gate: raise unless the capability is in the effective set."""

        if name not in self.supported:
            raise UnsupportedCapabilityError(name, adapter=self.source_id)
        return self.rows[name]

    def to_dict(self) -> dict[str, object]:
        return {
            "source_id": self.source_id,
            "declared": sorted(self.declared),
            "observed": sorted(self.observed),
            "supported": sorted(self.supported),
            "unsupported": sorted(self.unsupported),
            "rows": {name: row.to_dict() for name, row in sorted(self.rows.items())},
        }


class SourceMatrixRegistry:
    """The per-source matrix register; lookups fail closed."""

    def __init__(self) -> None:
        self._entries: dict[str, SourceMatrixEntry] = {}

    def register(self, entry: SourceMatrixEntry) -> None:
        if entry.source_id in self._entries:
            raise DuplicateSourceError(entry.source_id)
        self._entries[entry.source_id] = entry

    def register_contract(
        self, contract: SourceContract, *, observed: Iterable[str] | None = None
    ) -> SourceMatrixEntry:
        """Register a matrix entry built from a typed contract."""

        entry = SourceMatrixEntry.from_contract(contract, observed=observed)
        self.register(entry)
        return entry

    def lookup(self, source_id: str) -> SourceMatrixEntry:
        entry = self._entries.get(source_id)
        if entry is None:
            raise UnknownSourceError(source_id)
        return entry

    def require_capability(self, source_id: str, capability: str) -> CapabilityEvidenceRow:
        """Fail-closed capability gate per source (unknown source also raises)."""

        return self.lookup(source_id).require_capability(capability)

    def sources(self) -> tuple[str, ...]:
        return tuple(sorted(self._entries))

    def __len__(self) -> int:
        return len(self._entries)

    def __contains__(self, source_id: str) -> bool:
        return source_id in self._entries


@dataclass(frozen=True, slots=True)
class VersionLedger:
    """Append-only per-version sha256 ledger (never a silent overwrite)."""

    versions: tuple[SourceVersion, ...] = ()

    def __post_init__(self) -> None:
        object.__setattr__(self, "versions", tuple(self.versions))

    def append(self, version: SourceVersion) -> VersionLedger:
        """Append a version; identical re-append is idempotent."""

        existing = self.by_id(version.version_id)
        if existing is not None:
            if existing.content_sha256 != version.content_sha256:
                raise VersionConflictError(
                    version.version_id, existing.content_sha256, version.content_sha256
                )
            return self
        return VersionLedger(self.versions + (version,))

    def by_id(self, version_id: str) -> SourceVersion | None:
        for version in self.versions:
            if version.version_id == version_id:
                return version
        return None

    def require(self, version_id: str) -> SourceVersion:
        version = self.by_id(version_id)
        if version is None:
            raise UnknownVersionError(version_id)
        return version

    @property
    def latest(self) -> SourceVersion | None:
        """The most recently appended version (last entry wins)."""

        return self.versions[-1] if self.versions else None

    def to_dict(self) -> dict[str, object]:
        return {"versions": [version.to_dict() for version in self.versions]}

    def __len__(self) -> int:
        return len(self.versions)

    def __iter__(self):
        return iter(self.versions)


def intersect_capabilities(declared: Iterable[str], observed: Iterable[str]) -> frozenset[str]:
    """Plain declared∩observed intersection (evidence gating lives in the entry)."""

    return frozenset(declared).intersection(frozenset(observed))
