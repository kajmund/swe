"""Managed private run-backend lifecycle and revocable owner grants.

This module is the generic SWE host contract for an isolated private backend
instance owned by one run workspace and one process. A concrete backend starts
its actual private server first and only then issues a grant bound to that
instance. The grant is revocable, non-serializable, tied to the owner process
and verifies by object identity against the lifecycle's active grant.

All SWE writes for the owner backend acquire the lifecycle's exclusive owner
write ownership. There is no backend lease marker or distributed fencing here:
the host explicitly guarantees that the private endpoint/credential is not
shared, that only one owner/run writes the instance, and that an old instance
cannot reach a new instance after close/restart.
"""

from __future__ import annotations

import asyncio
import os
import secrets
import threading
from contextlib import asynccontextmanager
from typing import Any

from swe.graph_boundary import GraphMutationConflictError, PrivateBackendGrantError

_GRANT_ISSUE = object()


class PrivateBackendGrant:
    """Opaque revocable owner grant issued by an actually started backend.

    Callers cannot construct a usable grant: construction requires the private
    issuance sentinel and lifecycle verification additionally requires identity
    with the grant object registered by the active started backend.
    """

    __slots__ = ("_backend_id", "_instance_id", "_lifecycle_id", "_owner_pid")

    def __init__(
        self,
        *,
        _issued: object = None,
        instance_id: str = "",
        owner_pid: int = -1,
        lifecycle_id: str = "",
        backend_id: str = "",
    ) -> None:
        if _issued is not _GRANT_ISSUE:
            raise TypeError(
                "PrivateBackendGrant cannot be constructed directly; "
                "use a managed private backend lifecycle"
            )
        object.__setattr__(self, "_instance_id", instance_id)
        object.__setattr__(self, "_owner_pid", owner_pid)
        object.__setattr__(self, "_lifecycle_id", lifecycle_id)
        object.__setattr__(self, "_backend_id", backend_id)

    @property
    def instance_id(self) -> str:
        return self._instance_id

    @property
    def owner_pid(self) -> int:
        return self._owner_pid

    def __repr__(self) -> str:
        return (
            "PrivateBackendGrant("
            f"instance_id={self._instance_id!r}, owner_pid={self._owner_pid})"
        )

    def _not_serializable(self, *_args: Any, **_kwargs: Any) -> Any:
        raise TypeError("PrivateBackendGrant is not serializable or copyable")

    __reduce__ = _not_serializable
    __reduce_ex__ = _not_serializable
    __getstate__ = _not_serializable
    __copy__ = _not_serializable
    __deepcopy__ = _not_serializable


class ManagedPrivateBackend:
    """Lifecycle base: grant issuance, owner process and exclusive owner writes.

    Concrete host backends must start their actual isolated instance first and
    then call :meth:`_activate_instance`; close/revoke must call
    :meth:`_deactivate_instance` before stopping the instance.
    """

    def __init__(self) -> None:
        self._owner_pid = os.getpid()
        self._state_lock = threading.RLock()
        self._active = False
        self._instance_id = ""
        self._lifecycle_id = ""
        self._backend_id = ""
        self._grant: PrivateBackendGrant | None = None
        self._write_owner: tuple[Any, str] | None = None
        self._write_depth = 0

    @property
    def active(self) -> bool:
        with self._state_lock:
            return self._active

    @property
    def instance_id(self) -> str:
        with self._state_lock:
            return self._instance_id

    @property
    def owner_pid(self) -> int:
        return self._owner_pid

    @property
    def grant(self) -> PrivateBackendGrant | None:
        with self._state_lock:
            return self._grant

    @property
    def write_active(self) -> bool:
        with self._state_lock:
            return self._write_owner is not None

    def _activate_instance(self, instance_id: str) -> PrivateBackendGrant:
        if not isinstance(instance_id, str) or not instance_id.strip():
            raise PrivateBackendGrantError("private backend instance id is invalid")
        with self._state_lock:
            if self._write_owner is not None:
                raise GraphMutationConflictError(
                    "cannot activate a private backend instance while an owner write is active"
                )
            lifecycle_id = secrets.token_hex(16)
            backend_id = secrets.token_hex(16)
            grant = PrivateBackendGrant(
                _issued=_GRANT_ISSUE,
                instance_id=instance_id,
                owner_pid=self._owner_pid,
                lifecycle_id=lifecycle_id,
                backend_id=backend_id,
            )
            self._instance_id = instance_id
            self._lifecycle_id = lifecycle_id
            self._backend_id = backend_id
            self._grant = grant
            self._active = True
            self._write_depth = 0
            return grant

    def _deactivate_instance(self) -> None:
        with self._state_lock:
            self._active = False

    def _verify_grant_locked(self, grant: object) -> PrivateBackendGrant:
        if not isinstance(grant, PrivateBackendGrant):
            raise PrivateBackendGrantError("invalid private backend grant")
        if not self._active or self._grant is None:
            raise PrivateBackendGrantError(
                "private run backend is not active or its grant was revoked"
            )
        if os.getpid() != self._owner_pid or grant._owner_pid != self._owner_pid:
            raise PrivateBackendGrantError(
                "private run backend grant belongs to another owner process"
            )
        if (
            grant is not self._grant
            or grant._instance_id != self._instance_id
            or grant._lifecycle_id != self._lifecycle_id
            or grant._backend_id != self._backend_id
        ):
            raise PrivateBackendGrantError(
                "private run backend grant is stale, revoked or not issued by this instance"
            )
        if not isinstance(grant._instance_id, str) or not grant._instance_id:
            raise PrivateBackendGrantError("private run backend grant is malformed")
        return grant

    def verify_grant(self, grant: object) -> None:
        with self._state_lock:
            self._verify_grant_locked(grant)

    async def verify_private_backend(self) -> None:
        with self._state_lock:
            self._verify_grant_locked(self._grant)

    @staticmethod
    def _owner_key() -> tuple[Any, int]:
        return (asyncio.current_task(), threading.get_ident())

    async def acquire_private_write(self, grant: object) -> str:
        key = self._owner_key()
        with self._state_lock:
            self._verify_grant_locked(grant)
            if self._write_owner is not None:
                if self._write_owner[0] != key:
                    raise GraphMutationConflictError(
                        "private run backend already has an active SWE writer"
                    )
                self._write_depth += 1
                return self._write_owner[1]
            token = "owner_" + secrets.token_hex(16)
            self._write_owner = (key, token)
            self._write_depth = 1
            return token

    async def release_private_write(self, grant: object, token: str) -> None:
        del grant
        key = self._owner_key()
        with self._state_lock:
            if (
                self._write_owner is None
                or self._write_owner[0] != key
                or self._write_owner[1] != token
            ):
                raise GraphMutationConflictError(
                    "private run backend write ownership is not held by this operation"
                )
            self._write_depth -= 1
            if self._write_depth <= 0:
                self._write_owner = None
                self._write_depth = 0

    @asynccontextmanager
    async def private_write_guard(self, grant: object | None = None):
        target = self._grant if grant is None else grant
        token = await self.acquire_private_write(target)
        try:
            yield token
        finally:
            await self.release_private_write(target, token)


__all__ = ["ManagedPrivateBackend", "PrivateBackendGrant"]
