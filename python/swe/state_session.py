"""Verifiable execution-state session contract for stateful SWE operations.

Contract version: ``swe.execution-session.v1``.

A stateful graph backend exposes a backend-resident session marker per
``(graph_id, state_key)``.  The marker is created only by a controlled host
bootstrap call, read without writes during operations, invalidated by the
public clear/restart path, and filtered from all SWE user surfaces.  Missing
markers fail closed.  A session change during an in-flight effect yields an
unknown/pending outcome, never a successful receipt.

SWE owns replay/budget scoping and stateful-node rehydration dispatch; domain
code supplies only a pure ephemeral rehydrator callback and a stable result
projection where needed.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from typing import Any

from swe.runtime_errors import SweRuntimeError

STATE_SESSION_CONTRACT_VERSION = "swe.execution-session.v1"


class StateSessionError(SweRuntimeError):
    """A state session marker/hold/rehydration invariant failed closed."""

    def __init__(
        self,
        message: str,
        *,
        reason: str = "state_session_error",
        path: str = "state_session",
    ) -> None:
        super().__init__(message, kind="state_session", path=path)
        self.reason = reason


@dataclass(frozen=True, slots=True)
class StateSession:
    graph_id: str
    state_key: str
    session_id: str

    def __post_init__(self) -> None:
        for field_name in ("graph_id", "state_key", "session_id"):
            value = getattr(self, field_name)
            if not isinstance(value, str) or not value.strip():
                raise StateSessionError(
                    f"{field_name} must be a non-empty string",
                    reason="invalid_state_session",
                    path=field_name,
                )


@dataclass(frozen=True, slots=True)
class StatefulNodePolicy:
    """Explicit pure/ephemeral rehydration callback for one completed task node."""

    rehydrate: Callable[[Mapping[str, Any]], Awaitable[Any]]
    stable_result: Callable[[Any], Any] | None = None
    name: str = "stateful"

    def __post_init__(self) -> None:
        if not callable(self.rehydrate):
            raise TypeError("stateful node rehydrate must be callable")
        if self.stable_result is not None and not callable(self.stable_result):
            raise TypeError("stateful node stable_result must be callable or None")
        if not isinstance(self.name, str) or not self.name.strip():
            raise TypeError("stateful node name must be a non-empty string")


def _require_text(value: object, field_name: str) -> str:
    if not isinstance(value, str) or not value:
        raise StateSessionError(
            f"{field_name} must be a non-empty string",
            reason="invalid_state_session",
            path=field_name,
        )
    return value


def scoped_identity(identity: str, *, purpose: str, session_id: str) -> str:
    """Scope an operation identity to a verified backend session marker.

    Lossless structured JSON is hashed without NFC/CRLF normalization.  An
    empty session preserves the legacy unscoped identity.
    """

    identity = _require_text(identity, "identity")
    purpose = _require_text(purpose, "purpose")
    if not isinstance(session_id, str):
        raise TypeError("session_id must be a string")
    if not session_id:
        return identity
    payload = json.dumps(
        [STATE_SESSION_CONTRACT_VERSION, purpose, identity, session_id],
        ensure_ascii=False,
        separators=(",", ":"),
    ).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def ensure_no_pending_state_holds(
    budget: Any | None,
    *,
    run_id: str,
    logical_invocation_id: str,
    state_session: str,
    invocation_id: str,
) -> None:
    """Fail closed on unresolved holds that cannot be proven unrelated.

    An active ``RESERVED`` hold created or admitted by this live
    ``RuntimeBudget`` instance is allowed even without typed session metadata,
    because it belongs to a concurrent normal workflow handler/provider in the
    same process (for example the parent handler of a stateful operation). A
    restored or pending untyped hold is never assumed active: it fails closed
    because it cannot be proven unrelated to the new session operation; the
    host must reconcile it through the existing RuntimeBudget API. A typed
    prior-session unresolved hold for the same logical delivery also fails
    closed even when locally owned and active. Same-session active holds from
    other concurrent invocations and typed unrelated logical deliveries are
    allowed. Same-session pending retry/idempotence remains RuntimeBudget's
    existing behavior.
    """

    if budget is None:
        return
    unresolved = getattr(budget, "unresolved", None)
    if not callable(unresolved):
        return
    for reservation in unresolved():
        request = getattr(reservation, "request", None)
        if getattr(request, "run_id", None) != run_id:
            continue
        request_state = str(getattr(request, "state_session", "") or "")
        request_logical = str(
            getattr(request, "logical_invocation_id", "")
            or getattr(request, "invocation_id", "")
        )
        if not request_state:
            state = getattr(reservation, "state", None)
            state_value = getattr(state, "value", state)
            live_local_reserved = (
                state_value == "reserved"
                and getattr(reservation, "locally_owned", False) is True
            )
            if live_local_reserved:
                continue
            # Restored, pending, or unknown untyped holds cannot be proven
            # active or unrelated; reconcile explicitly, never silently pass.
            raise StateSessionError(
                "run has an unresolved legacy/unknown budget hold; reconcile "
                "it before starting a stateful session operation",
                reason="state_session_pending_hold",
                path="budget",
            )
        if request_state != state_session and request_logical == logical_invocation_id:
            raise StateSessionError(
                "run has an unresolved budget hold from a prior session for "
                "this logical delivery; reconcile it before starting a new "
                "session operation",
                reason="state_session_pending_hold",
                path="budget",
            )


__all__ = [
    "STATE_SESSION_CONTRACT_VERSION",
    "StateSession",
    "StateSessionError",
    "StatefulNodePolicy",
    "ensure_no_pending_state_holds",
    "scoped_identity",
]
