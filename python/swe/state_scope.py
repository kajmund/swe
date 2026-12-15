"""Execution-state generation scoping for stateful SWE operations.

Contract version: ``swe.execution-state-scope.v1``.

A graph adapter may expose an opaque ``state_generation`` for the execution
state instance behind its boundary.  A new instance (for example a new
in-memory Traverse server process) uses a new generation; a durable adapter may
use a stable generation for its durable state.  When the generation is
non-empty, operation journals and host budget identities are scoped to it so a
historical receipt from an old/absent execution state is never treated as the
result of an operation on the new state.  An empty generation preserves the
existing legacy replay contract.
"""

from __future__ import annotations

import hashlib
import json

STATE_SCOPE_VERSION = "swe.execution-state-scope.v1"


def _require_identity(value: object, field_name: str) -> str:
    if not isinstance(value, str) or not value:
        raise ValueError(f"{field_name} must be a non-empty string")
    return value


def scoped_identity(identity: str, *, purpose: str, state_generation: str) -> str:
    """Return the journal/budget identity scoped to one state generation.

    Lossless structured JSON (no NFC/CRLF normalization) is hashed, so the
    generation and identity are preserved exactly.  An empty generation is the
    legacy unscoped identity.
    """

    identity = _require_identity(identity, "identity")
    purpose = _require_identity(purpose, "purpose")
    if not isinstance(state_generation, str):
        raise TypeError("state_generation must be a string")
    if not state_generation:
        return identity
    payload = json.dumps(
        [STATE_SCOPE_VERSION, purpose, identity, state_generation],
        ensure_ascii=False,
        separators=(",", ":"),
    ).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


__all__ = ["STATE_SCOPE_VERSION", "scoped_identity"]
