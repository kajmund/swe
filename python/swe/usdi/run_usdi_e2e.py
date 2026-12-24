"""Minimal offline e2e harness: adapter → projection → §5 verification → metrics.json.

The harness drives one source adapter through the phase model -- discover,
fetch, normalize -- verifies every span mechanically against the preserved
bytes (re-slice == quote, sha256(quote) == text_hash, artifact hash ==
sha256(bytes)), projects the spans onto source-neutral
``ProvenanceEnvelope`` records and writes one ``metrics.json``.  The harness
itself performs no network I/O and makes no paid calls: only the supplied
adapter may touch a source, and only through the adapter protocol.

Fail-closed behavior:

* a missing adapter capability raises
  :class:`swe.graph_boundary.UnsupportedCapabilityError` before any call;
* a source blocker becomes a typed blocker record with exit code 2 -- no
  retry loop, no bypass;
* a §5 verification breach is recorded as ``status="error"`` and never
  silently passed.

Adapters register statically (no dynamic import machinery in the engine);
a track wires its adapter class into the ``ADAPTERS`` registry below and
runs::

    python3 -m swe.usdi.run_usdi_e2e --adapter <name> --out out/

Metric files are named ``<source_id>.metrics.json`` in ``--out``.
The harness calls ``discover()`` with no query (adapter default lookup).
Cursor paging is adapter-API only (``DiscoveryQuery.fields``); this CLI does
not re-drive pages.  Adapter ``DiscoveryResult.metadata`` is copied into
``phases.discovery.metadata`` when present.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import re
import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from types import MappingProxyType
from typing import Any, Literal

from swe.graph_boundary import UnsupportedCapabilityError
from swe.usdi.adapter import (
    DiscoveryResult,
    FetchedArtifact,
    NormalizedDocument,
    SourceAdapter,
    SourceBlockedError,
    require_capability,
)
from swe.usdi.source_contract import SourceBlocker
from swe.usdi.span_projection import (
    project_span,
    verify_document,
)

E2E_FORMAT = "usdi.e2e_metrics/v1"
EXIT_OK = 0
EXIT_ERROR = 1
EXIT_BLOCKED = 2

DEFAULT_REQUIRE = frozenset({"discovery", "fetch", "normalize"})
_SAFE_ID = re.compile(r"[^A-Za-z0-9._-]")


def _freeze(value: Any) -> Any:
    if isinstance(value, Mapping):
        return MappingProxyType({key: _freeze(item) for key, item in value.items()})
    if isinstance(value, (list, tuple)):
        return tuple(_freeze(item) for item in value)
    return value


def _plain(value: Any) -> Any:
    """Deep-unwrap frozen values back into JSON-ready plain containers."""

    if isinstance(value, Mapping):
        return {key: _plain(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_plain(item) for item in value]
    return value


@dataclass(frozen=True, slots=True)
class E2EMetrics:
    """The deterministic metrics record written as ``metrics.json``."""

    format: str = E2E_FORMAT
    source_id: str = ""
    artifact_id: str | None = None
    capabilities: tuple[str, ...] = ()
    phases: Mapping[str, Any] = MappingProxyType({})
    spans_total: int = 0
    spans_verified: int = 0
    verification: Mapping[str, Any] = MappingProxyType({})
    projected_envelopes: int = 0
    blockers: tuple[Mapping[str, Any], ...] = ()
    status: Literal["ok", "blocked", "error"] = "ok"
    error: str | None = None
    elapsed_ms: int | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "capabilities", tuple(self.capabilities))
        object.__setattr__(self, "phases", _freeze(self.phases))
        object.__setattr__(self, "verification", _freeze(self.verification))
        object.__setattr__(self, "blockers", tuple(self.blockers))

    def to_dict(self) -> dict[str, Any]:
        return {
            "format": self.format,
            "source_id": self.source_id,
            "artifact_id": self.artifact_id,
            "capabilities": list(self.capabilities),
            "phases": _plain(self.phases),
            "spans_total": self.spans_total,
            "spans_verified": self.spans_verified,
            "verification": _plain(self.verification),
            "projected_envelopes": self.projected_envelopes,
            "blockers": [_plain(blocker) for blocker in self.blockers],
            "status": self.status,
            "error": self.error,
            "elapsed_ms": self.elapsed_ms,
        }

    def write(self, out_dir: str | Path) -> Path:
        """Write ``<source_id>.metrics.json`` under ``out_dir`` and return the path."""

        directory = Path(out_dir)
        directory.mkdir(parents=True, exist_ok=True)
        safe_id = _SAFE_ID.sub("_", self.source_id)
        path = directory / f"{safe_id}.metrics.json"
        path.write_text(
            json.dumps(self.to_dict(), ensure_ascii=False, indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )
        return path


def exit_code(metrics: E2EMetrics) -> int:
    """Process exit code: ok=0, blocked=2, error=1."""

    if metrics.status == "blocked":
        return EXIT_BLOCKED
    if metrics.status == "error":
        return EXIT_ERROR
    return EXIT_OK


async def run_e2e(
    adapter: SourceAdapter,
    *,
    require: frozenset[str] = DEFAULT_REQUIRE,
    artifact_id: str | None = None,
    out_dir: str | Path | None = None,
) -> E2EMetrics:
    """Drive one adapter through discovery → fetch → normalize → verify.

    Raises :class:`UnsupportedCapabilityError` when the adapter lacks a
    required phase (fail-closed, before any call).  A source blocker becomes
    a ``status="blocked"`` metric record.  The metric file is written when
    ``out_dir`` is given, for every outcome except the capability gate.
    """

    started = time.monotonic()
    for capability in sorted(require):
        require_capability(adapter, capability)
    capabilities = tuple(sorted(adapter.capabilities()))
    phases: dict[str, Any] = {
        "discovery": {"artifacts": 0, "unsupported": []},
        "fetch": {},
        "normalize": {},
    }

    def finish(metrics: E2EMetrics) -> E2EMetrics:
        object.__setattr__(metrics, "elapsed_ms", int((time.monotonic() - started) * 1000))
        if out_dir is not None:
            metrics.write(out_dir)
        return metrics

    discovery: DiscoveryResult
    try:
        discovery = await adapter.discover()
    except SourceBlockedError as error:
        return finish(_blocked(adapter, artifact_id=None, blocker=error.blocker, capabilities=capabilities, phases=phases))
    except Exception as error:
        return finish(
            E2EMetrics(
                source_id=adapter.source_id,
                capabilities=capabilities,
                phases=phases,
                status="error",
                error=f"{type(error).__name__}: {error}",
            )
        )
    phases["discovery"] = {
        "artifacts": len(discovery.artifacts),
        "unsupported": list(discovery.unsupported),
        "truncated": discovery.truncated,
        "metadata": _plain(discovery.metadata),
    }

    chosen = None
    if artifact_id is not None:
        chosen = next(
            (artifact for artifact in discovery.artifacts if artifact.artifact_id == artifact_id),
            None,
        )
    elif discovery.artifacts:
        chosen = discovery.artifacts[0]
    if chosen is None:
        return finish(
            E2EMetrics(
                source_id=adapter.source_id,
                capabilities=capabilities,
                phases=phases,
                status="error",
                error="discovery returned no artifact"
                + (f" matching {artifact_id!r}" if artifact_id else ""),
            )
        )

    fetched: FetchedArtifact
    try:
        fetched = await adapter.fetch(chosen.artifact_id)
    except SourceBlockedError as error:
        return finish(
            _blocked(
                adapter,
                artifact_id=chosen.artifact_id,
                blocker=error.blocker,
                capabilities=capabilities,
                phases=phases,
            )
        )
    except Exception as error:
        return finish(
            E2EMetrics(
                source_id=adapter.source_id,
                artifact_id=chosen.artifact_id,
                capabilities=capabilities,
                phases=phases,
                status="error",
                error=f"{type(error).__name__}: {error}",
            )
        )
    phases["fetch"] = {
        "artifact_id": fetched.artifact_id,
        "bytes": len(fetched.content),
        "media_type": fetched.media_type,
        "retrieved_at": fetched.retrieved_at,
        "content_sha256": fetched.content_sha256,
        "signals": [signal.key for signal in fetched.signals],
    }

    try:
        normalized = await adapter.normalize(fetched)
    except SourceBlockedError as error:
        return finish(
            _blocked(
                adapter,
                artifact_id=fetched.artifact_id,
                blocker=error.blocker,
                capabilities=capabilities,
                phases=phases,
            )
        )
    except Exception as error:
        return finish(
            E2EMetrics(
                source_id=adapter.source_id,
                artifact_id=fetched.artifact_id,
                capabilities=capabilities,
                phases=phases,
                status="error",
                error=f"{type(error).__name__}: {error}",
            )
        )
    phases["normalize"] = {
        "artifact_id": normalized.artifact_id,
        "characters": len(normalized.document),
        "spans": len(normalized.spans),
        "unsupported": list(normalized.unsupported),
    }

    verification = verify_document(
        document=normalized.document,
        spans=normalized.spans,
        artifact_bytes=fetched.content,
        artifact_sha256=normalized.content_sha256,
    )
    envelopes = [
        project_span(
            source_uri=f"{adapter.source_id}:{normalized.artifact_id}",
            span=item.span,
            time_range=item.time_range,
            media_type=fetched.media_type,
            observed_at=fetched.retrieved_at,
        )
        for item in normalized.spans
    ]
    status: Literal["ok", "error"] = "ok" if verification.all_verified else "error"
    return finish(
        E2EMetrics(
            source_id=adapter.source_id,
            artifact_id=normalized.artifact_id,
            capabilities=capabilities,
            phases=phases,
            spans_total=verification.spans_total,
            spans_verified=verification.spans_verified,
            verification=verification.to_dict(),
            projected_envelopes=len(envelopes),
            status=status,
            error=(
                f"§5 verification failed: {', '.join(verification.violations)}"
                if status == "error"
                else None
            ),
        )
    )


def _blocked(
    adapter: SourceAdapter,
    *,
    artifact_id: str | None,
    blocker: SourceBlocker,
    capabilities: Sequence[str],
    phases: Mapping[str, Any],
) -> E2EMetrics:
    return E2EMetrics(
        source_id=adapter.source_id,
        artifact_id=artifact_id,
        capabilities=tuple(capabilities),
        phases=phases,
        blockers=(blocker.to_dict(),),
        status="blocked",
        error=f"blocked at stage {blocker.stage!r}: {blocker.code}",
    )


#: Static adapter registry.  A track wires its adapter in by importing it at
#: module scope (no dynamic import machinery in the engine) and calling
#: :func:`register_adapter` with its class.
ADAPTERS: dict[str, type[SourceAdapter]] = {}


class UnknownAdapterError(Exception):
    """The requested adapter name is not registered."""


def register_adapter(name: str, adapter_cls: type[SourceAdapter]) -> type[SourceAdapter]:
    """Register an adapter class under a CLI name (returns the class)."""

    ADAPTERS[name] = adapter_cls
    return adapter_cls


def get_adapter(name: str) -> type[SourceAdapter]:
    try:
        return ADAPTERS[name]
    except KeyError:
        raise UnknownAdapterError(
            f"unknown adapter {name!r}; registered: {sorted(ADAPTERS) or 'none'}"
        ) from None


def _parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="run_usdi_e2e", description=__doc__)
    parser.add_argument("--adapter", required=True, help="registered adapter name")
    parser.add_argument("--artifact", help="artifact id filter (default: first discovered)")
    parser.add_argument(
        "--require",
        default=",".join(sorted(DEFAULT_REQUIRE)),
        help="comma-separated required phases (default: discovery,fetch,normalize)",
    )
    parser.add_argument("--out", help="directory for <source_id>.metrics.json")
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entry point: run one registered adapter and return the exit code."""

    args = _parse_args(argv)
    try:
        adapter_cls = get_adapter(args.adapter)
        adapter = adapter_cls()
    except UnknownAdapterError as error:
        print(f"run_usdi_e2e: {error}")
        return EXIT_ERROR
    require = frozenset(part.strip() for part in args.require.split(",") if part.strip())
    try:
        metrics = asyncio.run(
            run_e2e(adapter, require=require, artifact_id=args.artifact, out_dir=args.out)
        )
    except UnsupportedCapabilityError as error:
        print(f"run_usdi_e2e: fail-closed capability gate: {error}")
        return EXIT_ERROR
    print(
        f"run_usdi_e2e: {metrics.source_id} status={metrics.status} "
        f"spans={metrics.spans_verified}/{metrics.spans_total}"
    )
    if metrics.error:
        print(f"run_usdi_e2e: {metrics.error}")
    return exit_code(metrics)


if __name__ == "__main__":
    raise SystemExit(main())
