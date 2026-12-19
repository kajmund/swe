"""Optional Traverse 0.9.2 host: in-memory process lifecycle and graph adapter.

Traverse is a vendor binary, not a dependency of the engine.  This module is
inert until a host starts a local server.  It launches the server without
``--data`` (the vendor's in-memory mode), speaks the documented HTTP API with
the standard library, and maps the generic :mod:`swe.graph_boundary` records to
Cypher.  No Research schema, OverGraph client, database directory, or paid
service is involved.

The adapter advertises only the capabilities it maps: query, mutation,
pagination, snapshots, and native fulltext index ensure/inspect/search
(``fulltext_index``).  Traversal/path/subgraph planning and provenance storage
are absent and fail closed through the boundary's capability gate. Graphs are
namespaced inside one server with reserved node/edge properties, so an ephemeral
server can hold more than one working graph without a directory. Traverse 0.9.2
fulltext indexes are per database + label + property and do not index labels
added after node creation, so new nodes are created with their labels in the
MERGE pattern.
"""

from __future__ import annotations

import asyncio
import base64
import binascii
import hashlib
import json
import math
import os
import re
import secrets
import shutil
import socket
import subprocess
import tempfile
import time
import urllib.error
import urllib.request
from collections.abc import Iterable, Mapping, Sequence
from pathlib import Path
from typing import Any

from swe.private_backend import (
    ManagedPrivateBackend,
    PrivateBackendGrant,
    PrivateBackendGrantError,
)
from swe.state_session import StateSession, StateSessionError
from swe.graph_boundary import (
    MAX_FULLTEXT_READBACK_CHARS,
    MAX_LIMIT,
    EdgePattern,
    EdgeRecord,
    FulltextHit,
    FulltextIndexInfo,
    FulltextIndexSpec,
    GraphBoundaryError,
    GraphFulltextReadbackError,
    GraphCapabilities,
    GraphCursorError,
    GraphLimitError,
    GraphMutation,
    GraphNotFoundError,
    GraphPath,
    GraphSession,
    GraphSnapshot,
    MutationResult,
    NodePattern,
    NodeRecord,
    Page,
    PropertyFilter,
    ProvenanceEnvelope,
    Subgraph,
    UnsupportedCapabilityError,
)

SERVER_VERSION = "0.9.2"
DEFAULT_MEMORY_LIMIT = "1GB"
DEFAULT_READINESS_TIMEOUT = 15.0
DEFAULT_STOP_TIMEOUT = 5.0
DEFAULT_LOG_LEVEL = "warn"

# Reserved properties keep generic records from colliding with a caller value.
_GRAPH_KEY = "__swe_graph"
_ID_KEY = "__swe_id"
_RESERVED_KEYS = frozenset({_GRAPH_KEY, _ID_KEY})

_CURSOR_VERSION = 1
_CURSOR_MAX_LENGTH = 4_096
_STATE_SESSION_DATABASE = "__swe_state_sessions__"
_STATE_SESSION_LABEL = "SweStateSession"
_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_BINARY_CANDIDATES = (
    "/tmp/traverse-0.9.2-aarch64-macos/traverse-server",
    "/tmp/traverse-pilot/traverse-0.9.2-aarch64-macos/traverse-server",
)


class TraverseHostError(Exception):
    """Base class for failures raised by this optional host."""


class TraverseBinaryNotFound(TraverseHostError):
    """No usable ``traverse-server`` binary was found."""


class TraverseStartupError(TraverseHostError):
    """The vendor server did not start or become ready."""


class TraverseHTTPError(TraverseHostError):
    """The HTTP API was unreachable, returned an error, or returned bad JSON."""

    def __init__(
        self,
        message: str,
        *,
        status: int | None = None,
        body: str | None = None,
    ) -> None:
        super().__init__(message)
        self.status = status
        self.body = body


class TraverseQueryError(TraverseHTTPError):
    """Traverse rejected a query or returned an error object."""


class TraverseAdapterError(TraverseHostError, GraphBoundaryError):
    """A generic graph record cannot be mapped to Traverse safely."""


def find_traverse_server() -> str | None:
    """Return the first usable vendor binary, or ``None`` when absent.

    ``TRAVERSE_SERVER`` wins, then ``PATH``, then the documented local pilot
    locations.  Downloading and installing the vendor binary are host actions,
    not engine behavior.
    """

    candidates: list[str] = []
    environment = os.environ.get("TRAVERSE_SERVER")
    if environment:
        candidates.append(environment)
    on_path = shutil.which("traverse-server")
    if on_path:
        candidates.append(on_path)
    candidates.extend(_BINARY_CANDIDATES)
    seen: set[Path] = set()
    for candidate in candidates:
        path = Path(candidate).expanduser()
        try:
            resolved = path.resolve()
        except OSError:
            continue
        if resolved in seen:
            continue
        seen.add(resolved)
        if resolved.is_file() and os.access(resolved, os.X_OK):
            return str(resolved)
    return None


def _new_api_key() -> str:
    return "tvs_" + secrets.token_hex(16)


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _choose_ports(
    http_port: int | None,
    bolt_port: int | None,
    grpc_port: int | None,
) -> tuple[int, int, int]:
    requested = (http_port, bolt_port, grpc_port)
    chosen: list[int] = []
    for value in requested:
        if value is None:
            continue
        if isinstance(value, bool) or not isinstance(value, int) or not 1 <= value <= 65_535:
            raise TraverseStartupError(f"port={value!r} is outside 1..65535")
        if value in chosen:
            raise TraverseStartupError("Traverse ports must be distinct")
        chosen.append(value)
    while len(chosen) < 3:
        candidate = _free_port()
        if candidate not in chosen:
            chosen.append(candidate)
    return chosen[0], chosen[1], chosen[2]


def _require_text(value: object, field_name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise TraverseAdapterError(f"{field_name} must be a non-empty string")
    return value


def _require_identifier(value: object, field_name: str) -> str:
    text = _require_text(value, field_name)
    if not _IDENTIFIER.fullmatch(text):
        raise TraverseAdapterError(
            f"{field_name}={text!r} must match [A-Za-z_][A-Za-z0-9_]*"
        )
    return text


def _identifier(value: str) -> str:
    return "`" + value.replace("`", "``") + "`"


def _property(alias: str, key: str) -> str:
    _require_text(key, "property key")
    return f"{alias}.{_identifier(key)}"


def _json_properties(properties: Mapping[str, Any], field_name: str) -> dict[str, Any]:
    if not isinstance(properties, Mapping):
        raise TraverseAdapterError(f"{field_name} must be a mapping")
    cleaned: dict[str, Any] = {}
    for key, value in properties.items():
        if not isinstance(key, str) or not key:
            raise TraverseAdapterError(f"{field_name} keys must be non-empty strings")
        if key in _RESERVED_KEYS:
            raise TraverseAdapterError(f"{field_name} key {key!r} is reserved")
        cleaned[key] = _json_value(value, f"{field_name}.{key}")
    return cleaned


def _json_value(value: Any, field_name: str) -> Any:
    if value is None:
        raise TraverseAdapterError(
            f"{field_name} is null; Traverse stores an absent property instead"
        )
    if isinstance(value, bool) or isinstance(value, str):
        return value
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        if not math.isfinite(value):
            raise TraverseAdapterError(f"{field_name} must be finite")
        return value
    if isinstance(value, Mapping):
        return {
            _require_text(key, f"{field_name} key"): _json_value(
                item, f"{field_name}.{key}"
            )
            for key, item in value.items()
        }
    if isinstance(value, (list, tuple)):
        return [_json_value(item, f"{field_name}[]") for item in value]
    if isinstance(value, (set, frozenset)):
        return [
            _json_value(item, f"{field_name}[]")
            for item in sorted(value, key=repr)
        ]
    raise TraverseAdapterError(
        f"{field_name} has unsupported type {type(value).__name__}"
    )


def _user_properties(raw: Mapping[str, Any]) -> dict[str, Any]:
    return _json_properties(raw, "properties")


def _validate_node_record(node: NodeRecord) -> None:
    for kind in node.kinds:
        _require_identifier(kind, "kind")
    _user_properties(node.properties)


def _validate_edge_record(edge: EdgeRecord) -> None:
    _require_identifier(edge.kind, "edge kind")
    _user_properties(edge.properties)


def _strip_properties(raw: Mapping[str, Any]) -> dict[str, Any]:
    return {key: value for key, value in raw.items() if key not in _RESERVED_KEYS}


def _readback_chars(value: Any) -> int:
    if isinstance(value, str):
        return len(value)
    if isinstance(value, Mapping):
        return sum(
            len(str(key)) + _readback_chars(item) for key, item in value.items()
        )
    if isinstance(value, (list, tuple, set, frozenset)):
        return sum(_readback_chars(item) for item in value)
    return 0


def _canonical(value: Any) -> Any:
    if isinstance(value, Mapping):
        return {str(key): _canonical(item) for key, item in value.items()}
    if isinstance(value, (set, frozenset)):
        return [_canonical(item) for item in sorted(value, key=repr)]
    if isinstance(value, (list, tuple)):
        return [_canonical(item) for item in value]
    return value


def _node_pattern_key(pattern: NodePattern) -> dict[str, Any]:
    key: dict[str, Any] = {
        "kinds": sorted(pattern.kinds),
        "properties": [
            {"key": item.key, "op": item.op, "value": _canonical(item.value)}
            for item in pattern.properties
        ],
    }
    if pattern.ids:
        key["ids"] = sorted(pattern.ids)
    return key


def _edge_pattern_key(pattern: EdgePattern) -> dict[str, Any]:
    return {
        "kinds": sorted(pattern.kinds),
        "source_id": pattern.source_id,
        "target_id": pattern.target_id,
        "properties": [
            {"key": item.key, "op": item.op, "value": _canonical(item.value)}
            for item in pattern.properties
        ],
    }


def _signature(operation: str, **parts: Any) -> str:
    payload = {"operation": operation, **parts}
    try:
        raw = json.dumps(
            _canonical(payload), sort_keys=True, separators=(",", ":")
        ).encode()
    except (TypeError, ValueError) as error:
        raise TraverseAdapterError("query values must be JSON-like") from error
    return hashlib.sha256(raw).hexdigest()


def _encode_cursor(signature: str, after: Sequence[Any]) -> str:
    payload = {"v": _CURSOR_VERSION, "q": signature, "a": list(after)}
    raw = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()
    return base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=")


def _decode_cursor(cursor: str, signature: str) -> tuple[Any, ...]:
    if not isinstance(cursor, str) or not cursor or len(cursor) > _CURSOR_MAX_LENGTH:
        raise GraphCursorError("cursor is not a bounded opaque string")
    try:
        padded = cursor + "=" * (-len(cursor) % 4)
        raw = base64.b64decode(padded.encode("ascii"), altchars=b"-_", validate=True)
        payload = json.loads(raw)
    except (UnicodeEncodeError, binascii.Error, ValueError) as exc:
        raise GraphCursorError("cursor is malformed") from exc
    if not isinstance(payload, dict) or payload.get("v") != _CURSOR_VERSION:
        raise GraphCursorError("cursor version is unsupported")
    if payload.get("q") != signature:
        raise GraphCursorError("cursor does not belong to this query")
    after = payload.get("a")
    if not isinstance(after, list):
        raise GraphCursorError("cursor payload is malformed")
    return tuple(after)


def _check_limit(limit: int) -> int:
    if isinstance(limit, bool) or not isinstance(limit, int) or not 1 <= limit <= MAX_LIMIT:
        raise GraphLimitError("limit", limit, MAX_LIMIT)
    return limit


def _filter_clause(
    alias: str,
    item: PropertyFilter,
    parameters: dict[str, Any],
    stem: str,
) -> str:
    reference = _property(alias, item.key)
    parameter = f"${stem}"
    if item.op == "exists":
        return f"{reference} IS {'NOT ' if item.value else ''}NULL"
    if item.op == "eq":
        if item.value is None:
            return "false"
        parameters[stem] = _canonical(item.value)
        return f"{reference} = {parameter}"
    if item.op == "ne":
        if item.value is None:
            return f"{reference} IS NOT NULL"
        parameters[stem] = _canonical(item.value)
        return f"{reference} <> {parameter}"
    if item.op in {"in", "nin"}:
        if not isinstance(item.value, (list, tuple, set, frozenset)):
            raise TraverseAdapterError(
                f"property filter {item.op!r} requires a collection"
            )
        parameters[stem] = [_canonical(value) for value in item.value]
        if item.op == "in":
            return f"{reference} IN {parameter}"
        return f"NOT ({reference} IN {parameter})"
    if item.op == "contains":
        parameters[stem] = _canonical(item.value)
        string_branch = (
            f"WHEN {reference} IS :: STRING THEN {reference} CONTAINS {parameter} "
            if isinstance(item.value, str)
            else ""
        )
        return (
            "CASE "
            f"{string_branch}"
            f"WHEN {reference} IS :: LIST THEN {parameter} IN {reference} "
            f"WHEN {reference} IS :: MAP THEN {parameter} IN keys({reference}) "
            "ELSE false END"
        )
    if item.op in {"prefix", "suffix"}:
        if not isinstance(item.value, str):
            raise TraverseAdapterError(
                f"property filter {item.op!r} requires a string"
            )
        parameters[stem] = item.value
        operator = "STARTS WITH" if item.op == "prefix" else "ENDS WITH"
        return f"{reference} {operator} {parameter}"
    if item.op in {"gt", "gte", "lt", "lte"}:
        parameters[stem] = _canonical(item.value)
        operator = {"gt": ">", "gte": ">=", "lt": "<", "lte": "<="}[item.op]
        return f"{reference} {operator} {parameter}"
    raise TraverseAdapterError(f"unsupported property filter op {item.op!r}")


def _label_predicate(alias: str, kinds: Iterable[str]) -> str | None:
    labels = [_identifier(_require_identifier(kind, "kind")) for kind in sorted(kinds)]
    if not labels:
        return None
    return "(" + " OR ".join(f"{alias}:{label}" for label in labels) + ")"


class TraverseClient:
    """Thin standard-library HTTP client for one Traverse server.

    It intentionally exposes the vendor's Cypher query surface plus small
    create/upsert/delete/count helpers.  It owns no schema and no state.
    """

    def __init__(
        self,
        base_url: str = "http://127.0.0.1:7691",
        api_key: str = "",
        *,
        database: str = "traverse",
        timeout: float = 30.0,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.api_key = api_key
        self.database = database
        self.timeout = float(timeout)

    def _request(
        self,
        method: str,
        path: str,
        payload: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        try:
            data = None if payload is None else json.dumps(payload).encode("utf-8")
        except (TypeError, ValueError) as error:
            raise TraverseAdapterError("query payload must be JSON-like") from error
        headers = {"Authorization": f"Bearer {self.api_key}"}
        if data is not None:
            headers["Content-Type"] = "application/json"
        request = urllib.request.Request(
            self.base_url + path,
            data=data,
            headers=headers,
            method=method,
        )
        try:
            with urllib.request.urlopen(request, timeout=self.timeout) as response:
                raw = response.read()
        except urllib.error.HTTPError as error:
            body = error.read().decode("utf-8", errors="replace")
            raise TraverseHTTPError(
                f"{method} {path} -> HTTP {error.code}: {body.strip()}",
                status=error.code,
                body=body,
            ) from error
        except urllib.error.URLError as error:
            raise TraverseHTTPError(
                f"{method} {path} -> {error.reason}",
            ) from error
        try:
            result = json.loads(raw)
        except ValueError as error:
            raise TraverseHTTPError(
                f"{method} {path} returned invalid JSON",
                body=raw.decode("utf-8", errors="replace"),
            ) from error
        if not isinstance(result, dict):
            raise TraverseHTTPError(f"{method} {path} returned a non-object")
        return result

    def health(self) -> dict[str, Any]:
        raw = self._request("GET", "/api/health")
        result = dict(raw)
        databases = raw.get("databases")
        if isinstance(databases, list):
            filtered: list[Any] = []
            removed_memory = 0
            for entry in databases:
                if isinstance(entry, Mapping) and entry.get("name") == _STATE_SESSION_DATABASE:
                    memory = entry.get("memory_bytes")
                    if isinstance(memory, int) and not isinstance(memory, bool):
                        removed_memory += memory
                    continue
                filtered.append(entry)
            result["databases"] = filtered
            total_memory = raw.get("memory_bytes")
            if (
                isinstance(total_memory, int)
                and not isinstance(total_memory, bool)
                and removed_memory
            ):
                result["memory_bytes"] = max(0, total_memory - removed_memory)
        return result

    def _internal_state_session_query(
        self, cypher: str, parameters: Mapping[str, Any] | None = None
    ) -> dict[str, Any]:
        body: dict[str, Any] = {
            "query": cypher,
            "database": _STATE_SESSION_DATABASE,
        }
        if parameters is not None:
            body["parameters"] = dict(parameters)
        result = self._request("POST", "/api/query", body)
        error = result.get("error")
        if error:
            raise TraverseQueryError(str(error))
        return result

    @staticmethod
    def _state_session_marker_key(graph_id: str, state_key: str) -> str:
        payload = json.dumps(
            [graph_id, state_key],
            ensure_ascii=False,
            separators=(",", ":"),
        ).encode("utf-8")
        return hashlib.sha256(payload).hexdigest()

    def bootstrap_state_session(
        self,
        graph_id: str,
        state_key: str,
        *,
        session_id: str | None = None,
    ) -> StateSession:
        """Controlled host bootstrap: create the backend marker if absent.

        No operation lazily creates a marker; this method is the explicit
        host/bootstrap path.  Re-bootstrap returns the existing marker token.
        """

        graph_id = _require_text(graph_id, "graph_id")
        state_key = _require_text(state_key, "state_key")
        if session_id is not None:
            session_id = _require_text(session_id, "session_id")
        key = self._state_session_marker_key(graph_id, state_key)
        try:
            self._request("POST", "/api/databases", {"name": _STATE_SESSION_DATABASE})
        except TraverseHTTPError as error:
            if error.status != 409:
                raise
        candidate = session_id or ("sess_" + secrets.token_hex(16))
        # Single backend MERGE ... ON CREATE is the atomic create-if-absent
        # operation; concurrent bootstraps converge on one stored token and
        # never overwrite an existing marker.
        result = self._internal_state_session_query(
            f"MERGE (m:{_STATE_SESSION_LABEL} {{key: $key}}) "
            "ON CREATE SET m.graph_id = $graph_id, m.state_key = $state_key, "
            "m.session_id = $session_id "
            "RETURN m.session_id AS session_id",
            {
                "key": key,
                "graph_id": graph_id,
                "state_key": state_key,
                "session_id": candidate,
            },
        )
        rows = result.get("rows") or []
        if (
            not rows
            or not isinstance(rows[0], list)
            or not rows[0]
            or not isinstance(rows[0][0], str)
            or not rows[0][0].strip()
        ):
            raise TraverseAdapterError("state session marker bootstrap failed")
        stored = rows[0][0]
        if session_id is not None and stored != session_id:
            raise TraverseAdapterError(
                "state session marker already exists with a different session_id"
            )
        return StateSession(graph_id=graph_id, state_key=state_key, session_id=stored)

    def _resolve_marker(self, graph_id: str, state_key: str) -> str | None:
        key = self._state_session_marker_key(graph_id, state_key)
        try:
            result = self._internal_state_session_query(
                f"MATCH (m:{_STATE_SESSION_LABEL} {{key: $key}}) "
                "RETURN m.session_id AS session_id",
                {"key": key},
            )
        except TraverseHTTPError as error:
            if error.status == 404:
                return None
            raise
        rows = result.get("rows") or []
        if not rows:
            return None
        value = rows[0][0] if rows[0] else None
        if not isinstance(value, str) or not value.strip():
            raise TraverseAdapterError("state session marker is malformed")
        return value

    def resolve_state_session(self, graph_id: str, state_key: str) -> StateSession:
        """Read-only backend marker resolution; missing marker fails closed."""

        graph_id = _require_text(graph_id, "graph_id")
        state_key = _require_text(state_key, "state_key")
        try:
            session_id = self._resolve_marker(graph_id, state_key)
        except StateSessionError:
            raise
        except Exception as exc:  # noqa: BLE001 - backend failure fails closed
            raise StateSessionError(
                f"state session marker read failed: {exc}",
                reason="state_session_unavailable",
            ) from exc
        if session_id is None:
            raise StateSessionError(
                "state session marker is absent; controlled host bootstrap is required",
                reason="state_session_unavailable",
            )
        return StateSession(graph_id=graph_id, state_key=state_key, session_id=session_id)

    def _clear_state_sessions(self, graph_id: str | None) -> None:
        try:
            if graph_id is None:
                self._internal_state_session_query(
                    f"MATCH (m:{_STATE_SESSION_LABEL}) DETACH DELETE m"
                )
            else:
                self._internal_state_session_query(
                    f"MATCH (m:{_STATE_SESSION_LABEL}) WHERE m.graph_id = $graph_id "
                    "DETACH DELETE m",
                    {"graph_id": graph_id},
                )
        except TraverseHTTPError as error:
            if error.status == 404:
                return
            raise TraverseAdapterError(
                f"state session markers could not be invalidated: {error}"
            ) from error

    def query(
        self,
        cypher: str,
        parameters: Mapping[str, Any] | None = None,
        *,
        database: str | None = None,
    ) -> dict[str, Any]:
        selected_database = database or self.database
        if selected_database == _STATE_SESSION_DATABASE:
            raise TraverseAdapterError("reserved internal database is not a user surface")
        body: dict[str, Any] = {
            "query": cypher,
            "database": selected_database,
        }
        if parameters is not None:
            body["parameters"] = dict(parameters)
        try:
            result = self._request("POST", "/api/query", body)
        except TraverseHTTPError as error:
            if error.status == 400:
                raise TraverseQueryError(
                    str(error),
                    status=error.status,
                    body=error.body,
                ) from error
            raise
        error = result.get("error")
        if error:
            raise TraverseQueryError(str(error))
        return result

    def rows(
        self,
        cypher: str,
        parameters: Mapping[str, Any] | None = None,
        *,
        database: str | None = None,
    ) -> list[dict[str, Any]]:
        result = self.query(cypher, parameters, database=database)
        columns = result.get("columns") or []
        rows = result.get("rows") or []
        if not isinstance(columns, list) or not isinstance(rows, list):
            raise TraverseQueryError("Traverse returned a malformed result")
        mapped: list[dict[str, Any]] = []
        for row in rows:
            if not isinstance(row, list):
                raise TraverseQueryError("Traverse returned a malformed result row")
            mapped.append(dict(zip(columns, row)))
        return mapped

    def count_nodes(
        self,
        label: str | None = None,
        *,
        graph_id: str | None = None,
    ) -> int:
        match = "MATCH (n"
        if label is not None:
            match += f":{_identifier(_require_identifier(label, 'label'))}"
        match += ")"
        where: list[str] = []
        parameters: dict[str, Any] = {}
        if graph_id is not None:
            where.append(f"{_property('n', _GRAPH_KEY)} = $graph")
            parameters["graph"] = graph_id
        suffix = "" if not where else " WHERE " + " AND ".join(where)
        rows = self.rows(f"{match}{suffix} RETURN count(n) AS n", parameters)
        return int(rows[0]["n"]) if rows else 0

    def count_edges(
        self,
        kind: str | None = None,
        *,
        graph_id: str | None = None,
    ) -> int:
        if kind is None:
            match = "MATCH ()-[r]->()"
        else:
            match = f"MATCH ()-[r:{_identifier(_require_identifier(kind, 'kind'))}]->()"
        where: list[str] = []
        parameters: dict[str, Any] = {}
        if graph_id is not None:
            where.append(f"{_property('r', _GRAPH_KEY)} = $graph")
            parameters["graph"] = graph_id
        suffix = "" if not where else " WHERE " + " AND ".join(where)
        rows = self.rows(f"{match}{suffix} RETURN count(r) AS n", parameters)
        return int(rows[0]["n"]) if rows else 0

    def counts(self, graph_id: str | None = None) -> dict[str, int]:
        return {
            "nodes": self.count_nodes(graph_id=graph_id),
            "edges": self.count_edges(graph_id=graph_id),
        }

    def node_counts(self, graph_id: str | None = None) -> dict[str, int]:
        where = ""
        parameters: dict[str, Any] = {}
        if graph_id is not None:
            where = f" WHERE {_property('n', _GRAPH_KEY)} = $graph"
            parameters["graph"] = graph_id
        rows = self.rows(
            "MATCH (n){} UNWIND labels(n) AS label "
            "RETURN label AS label, count(*) AS n ORDER BY label".format(where),
            parameters,
        )
        return {str(row["label"]): int(row["n"]) for row in rows}

    def edge_counts(self, graph_id: str | None = None) -> dict[str, int]:
        where = ""
        parameters: dict[str, Any] = {}
        if graph_id is not None:
            where = f" WHERE {_property('r', _GRAPH_KEY)} = $graph"
            parameters["graph"] = graph_id
        rows = self.rows(
            "MATCH ()-[r]->(){} RETURN type(r) AS kind, count(r) AS n "
            "ORDER BY kind".format(where),
            parameters,
        )
        return {str(row["kind"]): int(row["n"]) for row in rows}

    def _labels_for(self, graph_id: str, node_ids: Sequence[str]) -> dict[str, tuple[str, ...]]:
        if not node_ids:
            return {}
        rows = self.rows(
            f"MATCH (n) WHERE {_property('n', _GRAPH_KEY)} = $graph "
            f"AND {_property('n', _ID_KEY)} IN $ids "
            f"RETURN {_property('n', _ID_KEY)} AS id, labels(n) AS labels",
            {"graph": graph_id, "ids": list(node_ids)},
        )
        return {
            str(row["id"]): tuple(str(label) for label in (row.get("labels") or ()))
            for row in rows
        }

    def upsert_node(self, node: NodeRecord, graph_id: str) -> int:
        properties = _user_properties(node.properties)
        wanted = [_require_identifier(kind, "kind") for kind in node.kinds]
        existing = self._labels_for(graph_id, [node.node_id])
        old = set(existing.get(node.node_id, ()))
        set_labels = "".join(f" SET n:{_identifier(label)}" for label in wanted)
        remove_labels = "".join(
            f" REMOVE n:{_identifier(label)}" for label in sorted(old - set(wanted))
        )
        if node.node_id in existing:
            query = (
                f"MATCH (n {{{_GRAPH_KEY}: $graph, {_ID_KEY}: $id}})"
                " SET n = $properties"
                f" SET {_property('n', _GRAPH_KEY)} = $graph, {_property('n', _ID_KEY)} = $id"
                f"{set_labels}{remove_labels}"
            )
        else:
            # Create new nodes with their labels in the MERGE pattern: Traverse
            # 0.9.2 native fulltext indexes do not index labels that are added
            # after node creation in the same statement.
            label_expr = "".join(
                f":{_identifier(label)}" for label in wanted
            )
            query = (
                f"MERGE (n{label_expr} {{{_GRAPH_KEY}: $graph, {_ID_KEY}: $id}})"
                " SET n = $properties"
                f" SET {_property('n', _GRAPH_KEY)} = $graph, {_property('n', _ID_KEY)} = $id"
            )
        self.query(
            query,
            {"graph": graph_id, "id": node.node_id, "properties": properties},
        )
        return 1

    def upsert_nodes(self, nodes: Iterable[NodeRecord], graph_id: str) -> int:
        count = 0
        for node in nodes:
            count += self.upsert_node(node, graph_id=graph_id)
        return count

    def _edge_endpoints_exist(self, graph_id: str, source_id: str, target_id: str) -> bool:
        rows = self.rows(
            "MATCH (a), (b) WHERE "
            f"{_property('a', _GRAPH_KEY)} = $graph AND {_property('a', _ID_KEY)} = $source "
            f"AND {_property('b', _GRAPH_KEY)} = $graph AND {_property('b', _ID_KEY)} = $target "
            "RETURN 1 AS found LIMIT 1",
            {"graph": graph_id, "source": source_id, "target": target_id},
        )
        return bool(rows)

    def upsert_edge(self, edge: EdgeRecord, graph_id: str) -> int:
        kind = _require_identifier(edge.kind, "edge kind")
        properties = _user_properties(edge.properties)
        if not self._edge_endpoints_exist(graph_id, edge.source_id, edge.target_id):
            raise GraphNotFoundError(
                f"edge {edge.edge_id!r} has an unknown endpoint"
            )
        self.query(
            "MATCH ()-[r]->() WHERE "
            f"{_property('r', _GRAPH_KEY)} = $graph AND {_property('r', _ID_KEY)} = $id "
            "DELETE r",
            {"graph": graph_id, "id": edge.edge_id},
        )
        result = self.query(
            "MATCH (a), (b) WHERE "
            f"{_property('a', _GRAPH_KEY)} = $graph AND {_property('a', _ID_KEY)} = $source "
            f"AND {_property('b', _GRAPH_KEY)} = $graph AND {_property('b', _ID_KEY)} = $target "
            f"CREATE (a)-[r:{_identifier(kind)}]->(b)"
            " SET r = $properties"
            f" SET {_property('r', _GRAPH_KEY)} = $graph, {_property('r', _ID_KEY)} = $id",
            {
                "graph": graph_id,
                "source": edge.source_id,
                "target": edge.target_id,
                "id": edge.edge_id,
                "properties": properties,
            },
        )
        created = int((result.get("stats") or {}).get("relationships_created", 0))
        if created != 1:
            raise GraphNotFoundError(
                f"edge {edge.edge_id!r} has an unknown endpoint"
            )
        return 1

    def upsert_edges(self, edges: Iterable[EdgeRecord], graph_id: str) -> int:
        count = 0
        for edge in edges:
            count += self.upsert_edge(edge, graph_id=graph_id)
        return count

    def delete_node(self, node_id: str, graph_id: str) -> int:
        _require_text(node_id, "node_id")
        result = self.query(
            "MATCH (n) WHERE "
            f"{_property('n', _GRAPH_KEY)} = $graph AND {_property('n', _ID_KEY)} = $id "
            "DETACH DELETE n",
            {"graph": graph_id, "id": node_id},
        )
        deleted = int((result.get("stats") or {}).get("nodes_deleted", 0))
        if deleted < 1:
            raise GraphNotFoundError(f"unknown node {node_id!r}")
        return deleted

    def delete_edge(self, edge_id: str, graph_id: str) -> int:
        _require_text(edge_id, "edge_id")
        result = self.query(
            "MATCH ()-[r]->() WHERE "
            f"{_property('r', _GRAPH_KEY)} = $graph AND {_property('r', _ID_KEY)} = $id "
            "DELETE r",
            {"graph": graph_id, "id": edge_id},
        )
        deleted = int((result.get("stats") or {}).get("relationships_deleted", 0))
        if deleted < 1:
            raise GraphNotFoundError(f"unknown edge {edge_id!r}")
        return deleted

    def clear(self, graph_id: str | None = None) -> int:
        """Delete one graph, or every graph when ``graph_id`` is ``None``."""

        if graph_id is None:
            result = self.query("MATCH (n) DETACH DELETE n")
        else:
            result = self.query(
                "MATCH (n) WHERE "
                f"{_property('n', _GRAPH_KEY)} = $graph DETACH DELETE n",
                {"graph": graph_id},
            )
        deleted = int((result.get("stats") or {}).get("nodes_deleted", 0))
        self._clear_state_sessions(graph_id)
        return deleted

    create_node = upsert_node
    create_nodes = upsert_nodes
    create_edge = upsert_edge
    create_edges = upsert_edges


class TraverseGraphAdapter:
    """Map generic graph records to a running Traverse HTTP server.

    Capabilities are deliberately narrow: query, mutate, pagination, and
    snapshot.  Traverse's planner is not exposed through the generic traversal
    methods; those capabilities fail closed.

    ``coherent_edge_snapshot`` is never advertised.  Traverse 0.9.2 has no
    database-wide version, no multi-database transaction, and no enforced
    single-owner mutation guard, so ``graph.read_edges.v1`` fail-closes on
    this adapter.  Local ``_versions`` is an adapter-instance mutate counter
    for ``GraphSession.version``, not a multi-client snapshot proof.
    """

    def __init__(
        self,
        client: TraverseClient,
        *,
        capabilities: GraphCapabilities | None = None,
        name: str = "traverse",
        require_state_session: bool = False,
    ) -> None:
        self._client = client
        private_backend = getattr(client, "_managed_private_backend", None)
        private_grant = getattr(client, "_managed_private_grant", None)
        if private_backend is not None and (
            not isinstance(private_backend, ManagedPrivateBackend)
            or not isinstance(private_grant, PrivateBackendGrant)
        ):
            raise PrivateBackendGrantError(
                "managed private backend client has no valid issued grant"
            )
        self._private_backend: ManagedPrivateBackend | None = private_backend
        self._private_grant: PrivateBackendGrant | None = private_grant
        advertised = capabilities or GraphCapabilities(
            query=True,
            mutate=True,
            snapshot=True,
            pagination=True,
            fulltext_index=True,
        )
        # The descriptor is always truthful: this thin adapter has no generic
        # traversal planner and stores no provenance. A managed private client
        # forces the private capability on regardless of a caller descriptor,
        # so a descriptor cannot bypass grant/write-owner enforcement.
        # ``coherent_edge_snapshot`` stays false even if the caller passed
        # ``GraphCapabilities.full()``: Traverse 0.9.2 cannot honour it.
        self._capabilities = GraphCapabilities(
            query=advertised.query,
            mutate=advertised.mutate,
            snapshot=advertised.snapshot,
            pagination=advertised.pagination,
            fulltext_index=advertised.fulltext_index,
            private_run_backend=(
                advertised.private_run_backend or self._private_backend is not None
            ),
            coherent_edge_snapshot=False,
        )
        self._name = name
        self._graph_id: str | None = None
        self._versions: dict[str, int] = {}
        self._require_state_session = bool(require_state_session)

    @property
    def name(self) -> str:
        return self._name

    @property
    def capabilities(self) -> GraphCapabilities:
        return self._capabilities

    @property
    def client(self) -> TraverseClient:
        if self._private_backend is not None:
            raise PrivateBackendGrantError(
                "managed private backend client is not exposed"
            )
        return self._client

    @property
    def graph_id(self) -> str | None:
        return self._graph_id

    @property
    def state_session_required(self) -> bool:
        return self._require_state_session

    def _require_private_grant(self) -> None:
        if self._private_backend is None or self._private_grant is None:
            raise PrivateBackendGrantError(
                "adapter is not bound to a managed private run backend"
            )
        self._private_backend.verify_grant(self._private_grant)

    def _require_private_grant_if_claimed(self) -> None:
        if self._private_backend is not None:
            self._require_private_grant()
        elif self.capabilities.private_run_backend:
            raise PrivateBackendGrantError(
                "private_run_backend capability requires an issued managed grant"
            )

    async def verify_private_backend(self) -> None:
        self._require_private_grant()

    async def acquire_private_write(self) -> str:
        self._require_private_grant()
        assert self._private_backend is not None
        assert self._private_grant is not None
        return await self._private_backend.acquire_private_write(self._private_grant)

    async def release_private_write(self, token: str) -> None:
        if self._private_backend is None or self._private_grant is None:
            raise PrivateBackendGrantError(
                "adapter is not bound to a managed private run backend"
            )
        await self._private_backend.release_private_write(self._private_grant, token)

    async def resolve_state_session(self, graph_id: str, state_key: str) -> StateSession:
        self._require_private_grant_if_claimed()
        return self._client.resolve_state_session(graph_id, state_key)

    async def bootstrap_state_session(
        self,
        graph_id: str,
        state_key: str,
        *,
        session_id: str | None = None,
    ) -> StateSession:
        self._require_private_grant_if_claimed()
        return self._client.bootstrap_state_session(
            graph_id, state_key, session_id=session_id
        )

    @property
    def version(self) -> int:
        if self._graph_id is None:
            return 0
        return self._versions.get(self._graph_id, 0)

    async def open(self, graph_id: str) -> GraphSession:
        self._require_private_grant_if_claimed()
        self._graph_id = _require_text(graph_id, "graph_id")
        version = self._versions.setdefault(self._graph_id, 0)
        return GraphSession(
            graph_id=self._graph_id,
            version=version,
            capabilities=self._capabilities,
        )

    async def query_nodes(
        self,
        pattern: NodePattern,
        *,
        limit: int = 100,
        cursor: str | None = None,
    ) -> Page[NodeRecord]:
        self._require("query")
        self._require_private_grant_if_claimed()
        graph_id = self._open_graph()
        _check_limit(limit)
        signature = _signature(
            "query_nodes",
            graph=graph_id,
            pattern=_node_pattern_key(pattern),
        )
        where: list[str] = []
        parameters: dict[str, Any] = {"graph": graph_id, "limit": limit + 1}
        where.append(f"{_property('n', _GRAPH_KEY)} = $graph")
        labels = _label_predicate("n", pattern.kinds)
        if labels is not None:
            where.append(labels)
        if pattern.ids:
            parameters["ids"] = sorted(pattern.ids)
            where.append(f"{_property('n', _ID_KEY)} IN $ids")
        for index, item in enumerate(pattern.properties):
            where.append(_filter_clause("n", item, parameters, f"f{index}"))
        if cursor is not None:
            self._require("pagination")
            after = _decode_cursor(cursor, signature)
            if len(after) != 1 or not isinstance(after[0], str):
                raise GraphCursorError("cursor payload is malformed")
            parameters["after"] = after[0]
            where.append(f"{_property('n', _ID_KEY)} > $after")
        rows = self._client.rows(
            "MATCH (n) WHERE "
            + " AND ".join(where)
            + f" RETURN {_property('n', _ID_KEY)} AS id, labels(n) AS kinds, "
            "properties(n) AS properties "
            f"ORDER BY {_property('n', _ID_KEY)} LIMIT $limit",
            parameters,
        )
        next_cursor = None
        if len(rows) > limit:
            rows = rows[:limit]
            next_cursor = _encode_cursor(signature, (str(rows[-1]["id"]),))
        items = tuple(
            NodeRecord(
                node_id=str(row["id"]),
                kinds=tuple(str(kind) for kind in (row.get("kinds") or ())),
                properties=_strip_properties(row.get("properties") or {}),
            )
            for row in rows
        )
        return Page(items=items, next_cursor=next_cursor)

    async def query_edges(
        self,
        pattern: EdgePattern,
        *,
        limit: int = 100,
        cursor: str | None = None,
    ) -> Page[EdgeRecord]:
        self._require("query")
        self._require_private_grant_if_claimed()
        graph_id = self._open_graph()
        _check_limit(limit)
        signature = _signature(
            "query_edges",
            graph=graph_id,
            pattern=_edge_pattern_key(pattern),
        )
        where: list[str] = [
            f"{_property('a', _GRAPH_KEY)} = $graph",
            f"{_property('b', _GRAPH_KEY)} = $graph",
            f"{_property('r', _GRAPH_KEY)} = $graph",
        ]
        parameters: dict[str, Any] = {"graph": graph_id, "limit": limit + 1}
        kinds = [_require_identifier(kind, "kind") for kind in sorted(pattern.kinds)]
        if kinds:
            parameters["kinds"] = kinds
            where.append("type(r) IN $kinds")
        if pattern.source_id is not None:
            parameters["source"] = pattern.source_id
            where.append(f"{_property('a', _ID_KEY)} = $source")
        if pattern.target_id is not None:
            parameters["target"] = pattern.target_id
            where.append(f"{_property('b', _ID_KEY)} = $target")
        for index, item in enumerate(pattern.properties):
            where.append(_filter_clause("r", item, parameters, f"f{index}"))
        if cursor is not None:
            self._require("pagination")
            after = _decode_cursor(cursor, signature)
            if len(after) != 4 or not all(isinstance(value, str) for value in after):
                raise GraphCursorError("cursor payload is malformed")
            source, target, kind, edge_id = after
            parameters.update(
                {
                    "after_source": source,
                    "after_target": target,
                    "after_kind": kind,
                    "after_id": edge_id,
                }
            )
            where.append(
                "("
                f"{_property('a', _ID_KEY)} > $after_source OR "
                f"({_property('a', _ID_KEY)} = $after_source AND "
                f"{_property('b', _ID_KEY)} > $after_target) OR "
                f"({_property('a', _ID_KEY)} = $after_source AND "
                f"{_property('b', _ID_KEY)} = $after_target AND type(r) > $after_kind) OR "
                f"({_property('a', _ID_KEY)} = $after_source AND "
                f"{_property('b', _ID_KEY)} = $after_target AND type(r) = $after_kind AND "
                f"{_property('r', _ID_KEY)} > $after_id)"
                ")"
            )
        rows = self._client.rows(
            "MATCH (a)-[r]->(b) WHERE "
            + " AND ".join(where)
            + f" RETURN {_property('a', _ID_KEY)} AS source, "
            f"{_property('b', _ID_KEY)} AS target, type(r) AS kind, "
            f"{_property('r', _ID_KEY)} AS id, properties(r) AS properties "
            "ORDER BY source, target, kind, id LIMIT $limit",
            parameters,
        )
        next_cursor = None
        if len(rows) > limit:
            rows = rows[:limit]
            last = rows[-1]
            next_cursor = _encode_cursor(
                signature,
                (
                    str(last["source"]),
                    str(last["target"]),
                    str(last["kind"]),
                    str(last["id"]),
                ),
            )
        items = tuple(
            EdgeRecord(
                edge_id=str(row["id"]),
                source_id=str(row["source"]),
                target_id=str(row["target"]),
                kind=str(row["kind"]),
                properties=_strip_properties(row.get("properties") or {}),
            )
            for row in rows
        )
        return Page(items=items, next_cursor=next_cursor)

    async def traverse(
        self,
        start_ids: Sequence[str],
        edge_pattern: EdgePattern,
        node_pattern: NodePattern,
        *,
        max_depth: int = 1,
        limit: int = 100,
        cursor: str | None = None,
    ) -> Page[GraphPath]:
        raise UnsupportedCapabilityError("traverse", adapter=self.name)

    async def paths(
        self,
        source_id: str,
        target_id: str,
        edge_pattern: EdgePattern,
        node_pattern: NodePattern,
        *,
        max_depth: int = 32,
        limit: int = 100,
        cursor: str | None = None,
    ) -> Page[GraphPath]:
        raise UnsupportedCapabilityError("paths", adapter=self.name)

    async def subgraph(
        self,
        seed_ids: Sequence[str],
        edge_pattern: EdgePattern,
        node_pattern: NodePattern,
        *,
        max_depth: int = 1,
        limit: int = 100,
        cursor: str | None = None,
    ) -> Subgraph:
        raise UnsupportedCapabilityError("subgraph", adapter=self.name)

    async def mutate(
        self,
        mutations: Sequence[GraphMutation],
        *,
        provenance: ProvenanceEnvelope | None = None,
    ) -> MutationResult:
        self._require("mutate")
        if provenance is not None:
            raise UnsupportedCapabilityError("provenance", adapter=self.name)
        self._require_private_grant_if_claimed()
        if self._private_backend is not None:
            token = await self._private_backend.acquire_private_write(
                self._private_grant
            )
            try:
                return await self._mutate_locked(
                    mutations, provenance=provenance
                )
            finally:
                await self._private_backend.release_private_write(
                    self._private_grant, token
                )
        return await self._mutate_locked(mutations, provenance=provenance)

    async def _mutate_locked(
        self,
        mutations: Sequence[GraphMutation],
        *,
        provenance: ProvenanceEnvelope | None = None,
    ) -> MutationResult:
        del provenance
        self._require_private_grant_if_claimed()
        graph_id = self._open_graph()
        pending = tuple(mutations)
        if not pending:
            return MutationResult(
                applied=0,
                version=self._versions.get(graph_id, 0),
            )
        node_ids = {
            str(row["id"])
            for row in self._client.rows(
                f"MATCH (n) WHERE {_property('n', _GRAPH_KEY)} = $graph "
                f"RETURN {_property('n', _ID_KEY)} AS id",
                {"graph": graph_id},
            )
        }
        edge_rows = self._client.rows(
            "MATCH (a)-[r]->(b) WHERE "
            f"{_property('r', _GRAPH_KEY)} = $graph "
            f"RETURN {_property('r', _ID_KEY)} AS id, "
            f"{_property('a', _ID_KEY)} AS source, "
            f"{_property('b', _ID_KEY)} AS target",
            {"graph": graph_id},
        )
        edges = {
            str(row["id"]): (str(row["source"]), str(row["target"]))
            for row in edge_rows
        }
        for mutation in pending:
            if mutation.op == "upsert_node":
                _validate_node_record(mutation.node)
                node_ids.add(mutation.node.node_id)
            elif mutation.op == "delete_node":
                if mutation.record_id not in node_ids:
                    raise GraphNotFoundError(f"unknown node {mutation.record_id!r}")
                node_ids.remove(mutation.record_id)
                edges = {
                    edge_id: endpoints
                    for edge_id, endpoints in edges.items()
                    if mutation.record_id not in endpoints
                }
            elif mutation.op == "upsert_edge":
                edge = mutation.edge
                _validate_edge_record(edge)
                if edge.source_id not in node_ids or edge.target_id not in node_ids:
                    raise GraphNotFoundError(
                        f"edge {edge.edge_id!r} has an unknown endpoint"
                    )
                edges[edge.edge_id] = (edge.source_id, edge.target_id)
            elif mutation.record_id not in edges:
                raise GraphNotFoundError(f"unknown edge {mutation.record_id!r}")
            else:
                edges.pop(mutation.record_id)
        for mutation in pending:
            self._require_private_grant_if_claimed()
            if mutation.op == "upsert_node":
                self._client.upsert_node(mutation.node, graph_id=graph_id)
            elif mutation.op == "delete_node":
                self._client.delete_node(mutation.record_id, graph_id=graph_id)
            elif mutation.op == "upsert_edge":
                self._client.upsert_edge(mutation.edge, graph_id=graph_id)
            else:
                self._client.delete_edge(mutation.record_id, graph_id=graph_id)
        version = self._versions.get(graph_id, 0) + 1
        self._versions[graph_id] = version
        return MutationResult(applied=len(pending), version=version)

    async def snapshot(self) -> GraphSnapshot:
        self._require("snapshot")
        self._require_private_grant_if_claimed()
        graph_id = self._open_graph()
        nodes: list[NodeRecord] = []
        cursor: str | None = None
        while True:
            page = await self.query_nodes(NodePattern(), limit=MAX_LIMIT, cursor=cursor)
            nodes.extend(page.items)
            cursor = page.next_cursor
            if cursor is None:
                break
        edges: list[EdgeRecord] = []
        cursor = None
        while True:
            page = await self.query_edges(EdgePattern(), limit=MAX_LIMIT, cursor=cursor)
            edges.extend(page.items)
            cursor = page.next_cursor
            if cursor is None:
                break
        nodes.sort(key=lambda node: node.node_id)
        edges.sort(
            key=lambda edge: (
                edge.source_id,
                edge.target_id,
                edge.kind,
                edge.edge_id,
            )
        )
        return GraphSnapshot(
            graph_id=graph_id,
            version=self._versions.get(graph_id, 0),
            nodes=tuple(nodes),
            edges=tuple(edges),
        )

    def counts(self) -> dict[str, int]:
        self._require("query")
        self._require_private_grant_if_claimed()
        graph_id = self._open_graph()
        return self._client.counts(graph_id=graph_id)

    def node_counts(self) -> dict[str, int]:
        self._require("query")
        self._require_private_grant_if_claimed()
        return self._client.node_counts(graph_id=self._open_graph())

    def edge_counts(self) -> dict[str, int]:
        self._require("query")
        self._require_private_grant_if_claimed()
        return self._client.edge_counts(graph_id=self._open_graph())

    def _inspect_fulltext_index_sync(self, index_name: str) -> FulltextIndexInfo | None:
        rows = self._client.rows("SHOW INDEXES")
        matches = [row for row in rows if row.get("name") == index_name]
        if not matches:
            return None
        if len(matches) > 1:
            raise TraverseAdapterError(
                f"duplicate index definitions for {index_name!r} in SHOW INDEXES"
            )
        row = matches[0]
        index_type = row.get("type")
        label = row.get("labelsOrTypes")
        properties = row.get("properties")
        if isinstance(label, list):
            if len(label) != 1:
                raise TraverseAdapterError(
                    f"fulltext index {index_name!r} has an unexpected label list"
                )
            label = label[0]
        if isinstance(properties, list):
            if len(properties) != 1:
                raise TraverseAdapterError(
                    f"fulltext index {index_name!r} has an unexpected property list"
                )
            properties = properties[0]
        if not all(
            isinstance(value, str) and value.strip()
            for value in (index_type, label, properties)
        ):
            raise TraverseAdapterError(
                f"malformed SHOW INDEXES metadata for {index_name!r}"
            )
        try:
            return FulltextIndexInfo(
                index_name=str(index_name),
                label=str(label),
                property=str(properties),
                index_type=str(index_type).upper(),
            )
        except GraphBoundaryError as exc:
            raise TraverseAdapterError(
                f"malformed SHOW INDEXES row for {index_name!r}: {exc}"
            ) from exc

    async def _acquire_fulltext_write(self) -> str | None:
        self._require_private_grant_if_claimed()
        if self._private_backend is None:
            return None
        if self._private_grant is None:
            raise PrivateBackendGrantError(
                "adapter is not bound to a managed private run backend"
            )
        return await self._private_backend.acquire_private_write(
            self._private_grant
        )

    async def _release_fulltext_write(self, token: str | None) -> None:
        if (
            token is None
            or self._private_backend is None
            or self._private_grant is None
        ):
            return
        await self._private_backend.release_private_write(
            self._private_grant, token
        )

    async def inspect_fulltext_index(self, index_name: str) -> FulltextIndexInfo | None:
        self._require("fulltext_index")
        self._require_private_grant_if_claimed()
        self._open_graph()
        _require_identifier(index_name, "index_name")
        return self._inspect_fulltext_index_sync(index_name)

    async def create_fulltext_index(
        self, spec: FulltextIndexSpec
    ) -> FulltextIndexInfo:
        self._require("fulltext_index")
        self._require_private_grant_if_claimed()
        self._open_graph()
        if not isinstance(spec, FulltextIndexSpec):
            raise TraverseAdapterError("spec must be a FulltextIndexSpec")
        _require_identifier(spec.index_name, "index_name")
        _require_identifier(spec.label, "label")
        _require_identifier(spec.property, "property")
        _require_identifier(spec.analyzer, "analyzer")
        token = await self._acquire_fulltext_write()
        try:
            cypher = (
                f"CREATE FULLTEXT INDEX {spec.index_name} FOR (n:{spec.label}) "
                f"ON EACH [n.{spec.property}] OPTIONS "
                "{ indexConfig: {`fulltext.analyzer`: '" + spec.analyzer + "'} }"
            )
            self._client.query(cypher)
            self._client.query("CALL db.awaitIndexes()")
            info = self._inspect_fulltext_index_sync(spec.index_name)
            if info is None:
                raise TraverseAdapterError(
                    f"native fulltext index {spec.index_name!r} was not created"
                )
            if (
                info.index_type != "FULLTEXT"
                or info.label != spec.label
                or info.property != spec.property
            ):
                raise TraverseAdapterError(
                    f"native fulltext index {spec.index_name!r} does not match the declared definition"
                )
            return info
        finally:
            await self._release_fulltext_write(token)

    async def drop_fulltext_index(self, index_name: str) -> None:
        self._require("fulltext_index")
        self._require_private_grant_if_claimed()
        self._open_graph()
        _require_identifier(index_name, "index_name")
        token = await self._acquire_fulltext_write()
        try:
            self._client.query(f"DROP INDEX {index_name}")
            self._client.query("CALL db.awaitIndexes()")
            if self._inspect_fulltext_index_sync(index_name) is not None:
                raise TraverseAdapterError(
                    f"native fulltext index {index_name!r} still exists after drop"
                )
        finally:
            await self._release_fulltext_write(token)

    async def search_fulltext_index(
        self, index_name: str, query: str, *, limit: int = 100
    ) -> tuple[FulltextHit, ...]:
        self._require("fulltext_index")
        self._require_private_grant_if_claimed()
        self._open_graph()
        _require_identifier(index_name, "index_name")
        if not isinstance(query, str) or not query.strip():
            raise TraverseAdapterError("query must be a non-empty string")
        if (
            isinstance(limit, bool)
            or not isinstance(limit, int)
            or not 1 <= limit <= MAX_LIMIT
        ):
            raise TraverseAdapterError("fulltext search limit is out of bounds")
        rows = self._client.rows(
            "CALL db.index.fulltext.queryNodes($index_name, $query, $limit) "
            "YIELD node, score RETURN node.__swe_id AS node_id, "
            "node.__swe_graph AS graph_id, labels(node) AS labels, "
            "properties(node) AS properties, score",
            {"index_name": index_name, "query": query, "limit": limit},
        )
        hits: list[FulltextHit] = []
        readback_chars = 0
        for row in rows:
            node_id = row.get("node_id")
            graph_id = row.get("graph_id")
            if not isinstance(node_id, str) or not node_id.strip():
                raise TraverseAdapterError(
                    "fulltext hit node has no SWE node identity"
                )
            if not isinstance(graph_id, str) or not graph_id.strip():
                raise TraverseAdapterError(
                    "fulltext hit node has no SWE graph scope"
                )
            raw_labels = row.get("labels") or ()
            if isinstance(raw_labels, str) or not isinstance(raw_labels, Sequence):
                raise TraverseAdapterError("fulltext hit labels are malformed")
            properties = row.get("properties")
            if not isinstance(properties, Mapping):
                raise TraverseAdapterError(
                    "fulltext hit properties are malformed"
                )
            stripped = _strip_properties(properties)
            readback_chars += _readback_chars(stripped)
            if readback_chars > MAX_FULLTEXT_READBACK_CHARS:
                raise GraphFulltextReadbackError(
                    "fulltext search readback exceeds the bounded payload size"
                )
            hits.append(
                FulltextHit(
                    node_id=node_id,
                    graph_id=graph_id,
                    score=row.get("score"),
                    properties=stripped,
                    labels=tuple(str(label) for label in raw_labels),
                )
            )
        return tuple(hits)

    def _open_graph(self) -> str:
        if self._graph_id is None:
            raise GraphBoundaryError("no graph is open")
        return self._graph_id

    def _require(self, capability: str) -> None:
        if not self._capabilities.supports(capability):
            raise UnsupportedCapabilityError(capability, adapter=self.name)


class TraverseServer:
    """Own one in-memory Traverse 0.9.2 process for its whole lifetime.

    Starting is bounded: on an early exit or readiness timeout the child is
    terminated, reaped, and its output is attached to the typed startup error.
    ``stop`` is idempotent, and the context manager never leaves a child behind.
    """

    def __init__(
        self,
        binary: str | os.PathLike[str] | None = None,
        *,
        http_port: int | None = None,
        bolt_port: int | None = None,
        grpc_port: int | None = None,
        api_key: str | None = None,
        memory_limit: str = DEFAULT_MEMORY_LIMIT,
        database: str = "traverse",
        readiness_timeout: float = DEFAULT_READINESS_TIMEOUT,
        stop_timeout: float = DEFAULT_STOP_TIMEOUT,
        log_level: str = DEFAULT_LOG_LEVEL,
    ) -> None:
        self._binary = binary
        self._requested_http_port = http_port
        self._requested_bolt_port = bolt_port
        self._requested_grpc_port = grpc_port
        self._api_key = api_key
        self._memory_limit = memory_limit
        self._database = database
        self._readiness_timeout = float(readiness_timeout)
        self._stop_timeout = float(stop_timeout)
        self._log_level = log_level
        self._process: subprocess.Popen[str] | None = None
        self._client: TraverseClient | None = None
        self._output_file: Any = None
        self._http_port: int | None = None
        self._bolt_port: int | None = None
        self._grpc_port: int | None = None
        self._last_output = ""

    @property
    def process(self) -> subprocess.Popen[str] | None:
        return self._process

    @property
    def client(self) -> TraverseClient:
        if self._client is None:
            raise TraverseStartupError("traverse-server is not running")
        return self._client

    @property
    def http_port(self) -> int:
        if self._http_port is None:
            raise TraverseStartupError("traverse-server is not running")
        return self._http_port

    @property
    def bolt_port(self) -> int:
        if self._bolt_port is None:
            raise TraverseStartupError("traverse-server is not running")
        return self._bolt_port

    @property
    def grpc_port(self) -> int:
        if self._grpc_port is None:
            raise TraverseStartupError("traverse-server is not running")
        return self._grpc_port

    @property
    def api_key(self) -> str:
        if self._client is None:
            raise TraverseStartupError("traverse-server is not running")
        return self._client.api_key

    @property
    def base_url(self) -> str:
        return f"http://127.0.0.1:{self.http_port}"

    @property
    def url(self) -> str:
        return self.base_url

    @property
    def port(self) -> int:
        return self.http_port

    @property
    def last_output(self) -> str:
        return self._last_output

    def health(self) -> dict[str, Any]:
        return self.client.health()

    def start(self) -> TraverseServer:
        if self._process is not None:
            raise TraverseStartupError("traverse-server is already running")
        binary = self._resolve_binary()
        http_port, bolt_port, grpc_port = _choose_ports(
            self._requested_http_port,
            self._requested_bolt_port,
            self._requested_grpc_port,
        )
        api_key = self._api_key or _new_api_key()
        args = [
            str(binary),
            "--listen",
            f"127.0.0.1:{bolt_port}",
            "--http-listen",
            f"127.0.0.1:{http_port}",
            "--grpc-listen",
            f"127.0.0.1:{grpc_port}",
            "--api-key",
            api_key,
            "--memory-limit",
            self._memory_limit,
            "--log-level",
            self._log_level,
        ]
        try:
            output_file = tempfile.TemporaryFile(
                mode="w+",
                encoding="utf-8",
                errors="replace",
            )
        except OSError as error:
            raise TraverseStartupError(
                f"could not create traverse-server output capture: {error}"
            ) from error
        try:
            process = subprocess.Popen(
                args,
                stdin=subprocess.DEVNULL,
                stdout=output_file,
                stderr=subprocess.STDOUT,
                text=True,
                encoding="utf-8",
                errors="replace",
            )
        except OSError as error:
            output_file.close()
            raise TraverseStartupError(f"could not start traverse-server: {error}") from error
        self._output_file = output_file
        self._process = process
        self._http_port = http_port
        self._bolt_port = bolt_port
        self._grpc_port = grpc_port
        self._client = TraverseClient(
            f"http://127.0.0.1:{http_port}",
            api_key,
            database=self._database,
        )
        try:
            self._wait_until_ready(process)
        except BaseException as error:
            self.stop()
            if isinstance(error, TraverseStartupError) and self._last_output.strip():
                message = str(error)
                if self._last_output.strip() not in message:
                    raise TraverseStartupError(
                        f"{message}\n{self._last_output}"
                    ) from error
            raise
        return self

    def stop(self) -> None:
        process = self._process
        self._process = None
        self._client = None
        if process is None:
            output_file = self._output_file
            self._output_file = None
            if output_file is not None:
                try:
                    output_file.close()
                except (OSError, ValueError):
                    pass
            return
        try:
            if process.poll() is None:
                try:
                    process.terminate()
                except OSError:
                    pass
                try:
                    process.wait(timeout=self._stop_timeout)
                except subprocess.TimeoutExpired:
                    try:
                        process.kill()
                    except OSError:
                        pass
                    try:
                        process.wait(timeout=self._stop_timeout)
                    except subprocess.TimeoutExpired:
                        process.wait()
        finally:
            self._capture_output()
            output_file = self._output_file
            self._output_file = None
            if output_file is not None:
                try:
                    output_file.close()
                except (OSError, ValueError):
                    pass

    def __enter__(self) -> TraverseServer:
        return self.start()

    def __exit__(self, exc_type: object, exc: object, traceback: object) -> None:
        self.stop()

    def __del__(self) -> None:
        try:
            self.stop()
        except Exception:
            pass

    def _resolve_binary(self) -> Path:
        candidate: str | os.PathLike[str] | None = self._binary
        if candidate is None:
            candidate = find_traverse_server()
        elif not Path(candidate).expanduser().is_file():
            candidate = shutil.which(str(candidate)) or candidate
        if candidate is None:
            raise TraverseBinaryNotFound(
                "traverse-server not found; install the vendor binary or set TRAVERSE_SERVER"
            )
        path = Path(candidate).expanduser()
        if not path.is_file():
            raise TraverseBinaryNotFound(f"traverse-server not found: {path}")
        if not os.access(path, os.X_OK):
            raise TraverseBinaryNotFound(f"traverse-server is not executable: {path}")
        return path

    def _wait_until_ready(self, process: subprocess.Popen[str]) -> None:
        deadline = time.monotonic() + self._readiness_timeout
        last_error: TraverseHostError | None = None
        while time.monotonic() < deadline:
            if process.poll() is not None:
                code = process.returncode
                output = self._capture_output()
                raise TraverseStartupError(
                    f"traverse-server exited with {code} before becoming ready:\n{output}"
                )
            try:
                result = self.client.health()
            except TraverseHostError as error:
                last_error = error
            else:
                if result.get("status") == "ok":
                    return
                last_error = TraverseStartupError(
                    f"traverse-server health was not ok: {result.get('status')!r}"
                )
            remaining = deadline - time.monotonic()
            if remaining > 0:
                time.sleep(min(0.05, remaining))
        raise TraverseStartupError(
            f"traverse-server did not become ready within {self._readiness_timeout:g}s"
            + (f": {last_error}" if last_error is not None else "")
        )

    def _capture_output(self) -> str:
        output_file = self._output_file
        if output_file is None:
            return self._last_output
        try:
            output_file.seek(0)
            self._last_output = output_file.read() or ""
        except (OSError, ValueError):
            pass
        return self._last_output


TraverseError = TraverseHostError
TraverseAdapter = TraverseGraphAdapter
TraverseHost = TraverseServer


class ManagedPrivateTraverseBackend(ManagedPrivateBackend):
    """Public SWE lifecycle for one isolated private Traverse run backend.

    The lifecycle starts an actual local Traverse server with fresh random
    loopback ports and a fresh API key, then issues its revocable
    non-serializable grant. It never exposes the raw server, client or
    credential; adapters are created through :meth:`adapter`. Closing or
    restarting revokes the old grant before stopping/reaping the old server,
    and every new instance has a fresh instance id and credential.
    """

    def __init__(
        self,
        *,
        binary: str | os.PathLike[str] | None = None,
        memory_limit: str = DEFAULT_MEMORY_LIMIT,
        database: str = "traverse",
        readiness_timeout: float = DEFAULT_READINESS_TIMEOUT,
        stop_timeout: float = DEFAULT_STOP_TIMEOUT,
    ) -> None:
        super().__init__()
        self._binary = binary
        self._memory_limit = memory_limit
        self._database = database
        self._readiness_timeout = readiness_timeout
        self._stop_timeout = stop_timeout
        self._server: TraverseServer | None = None
        self._client: TraverseClient | None = None
        self._credential_fingerprint = ""

    @classmethod
    def start(cls, **kwargs: Any) -> ManagedPrivateTraverseBackend:
        backend = cls(**kwargs)
        backend._start_instance()
        return backend

    @property
    def credential_fingerprint(self) -> str:
        return self._credential_fingerprint

    def _start_instance(
        self,
        *,
        ports: tuple[int, int, int] | None = None,
    ) -> None:
        if self._server is not None or self.active:
            raise TraverseStartupError(
                "managed private backend already has a started instance"
            )
        http_port, bolt_port, grpc_port = (
            ports if ports is not None else (None, None, None)
        )
        server = TraverseServer(
            binary=self._binary,
            http_port=http_port,
            bolt_port=bolt_port,
            grpc_port=grpc_port,
            api_key=None,
            memory_limit=self._memory_limit,
            database=self._database,
            readiness_timeout=self._readiness_timeout,
            stop_timeout=self._stop_timeout,
        )
        server.start()
        try:
            client = server.client
            instance_id = "pvt_" + secrets.token_hex(16)
            grant = self._activate_instance(instance_id)
            client._managed_private_backend = self
            client._managed_private_grant = grant
            self._server = server
            self._client = client
            self._credential_fingerprint = hashlib.sha256(
                client.api_key.encode("utf-8")
            ).hexdigest()
        except BaseException:
            self._deactivate_instance()
            server.stop()
            self._server = None
            self._client = None
            self._credential_fingerprint = ""
            raise

    def adapter(
        self,
        *,
        require_state_session: bool = False,
        name: str = "traverse",
    ) -> TraverseGraphAdapter:
        if not self.active or self._client is None or self.grant is None:
            raise PrivateBackendGrantError(
                "managed private backend is not active"
            )
        return TraverseGraphAdapter(
            self._client,
            name=name,
            require_state_session=require_state_session,
        )

    def revoke(self) -> None:
        """Revoke the grant first, then safely stop and reap the server."""

        self._deactivate_instance()
        server = self._server
        self._server = None
        self._client = None
        self._credential_fingerprint = ""
        if server is not None:
            server.stop()

    def close(self) -> None:
        self.revoke()

    def restart(self, *, reuse_ports: bool = False) -> None:
        """Stop the old instance safely and start a fresh one with new credentials."""

        if self.write_active:
            raise PrivateBackendGrantError(
                "cannot restart a managed private backend while an owner write is active"
            )
        old_ports: tuple[int, int, int] | None = None
        if reuse_ports and self._server is not None:
            old_ports = (
                self._server.http_port,
                self._server.bolt_port,
                self._server.grpc_port,
            )
        self.revoke()
        self._start_instance(ports=old_ports)

    def __enter__(self) -> ManagedPrivateTraverseBackend:
        return self

    def __exit__(
        self, exc_type: object, exc: object, traceback: object
    ) -> None:
        del exc_type, exc, traceback
        self.close()


__all__ = [
    "DEFAULT_MEMORY_LIMIT",
    "DEFAULT_READINESS_TIMEOUT",
    "ManagedPrivateTraverseBackend",
    "SERVER_VERSION",
    "TraverseAdapter",
    "TraverseAdapterError",
    "TraverseBinaryNotFound",
    "TraverseClient",
    "TraverseError",
    "TraverseGraphAdapter",
    "TraverseHost",
    "TraverseHostError",
    "TraverseHTTPError",
    "TraverseQueryError",
    "TraverseServer",
    "TraverseStartupError",
    "find_traverse_server",
]
