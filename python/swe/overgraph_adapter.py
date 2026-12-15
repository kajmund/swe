"""Production neutral OverGraph binding for ``graph.publish_records.v1``.

SWE core does not import OverGraph.  A host opens its OverGraph handle inside
the active SWE invocation and passes it here; this module owns only the generic
one-transaction compare-and-insert/readback contract, without any Research or
domain labels.  There is no fallback to ``mutate``/``snapshot`` or separate
reads and writes.
"""

from __future__ import annotations

import asyncio
from collections.abc import Mapping
from typing import Any

from swe.graph_boundary import (
    GraphBoundaryError,
    GraphCapabilities,
    GraphPublishConflictError,
    GraphPublishPartialError,
    GraphSession,
    PublishEdgeRecord,
    PublishNodeRecord,
    PublishRecordsReceipt,
    PublishRecordsRequest,
    publish_properties_equal,
    publish_records_digest,
)

OVERGRAPH_PUBLISH_ADAPTER_NAME = "overgraph"
_CAPABILITIES = GraphCapabilities(publish_records=True)


class OverGraphPublishAdapter:
    """SWE ``GraphAdapter`` publication binding over a host-owned OverGraph handle.

    ``database`` is an already-open OverGraph handle supplied by the host under
    its invocation guard.  One ``begin_write_txn()`` performs all existing
    record reads, conflict checks, missing-record inserts and in-transaction
    readback before commit; committed readback is verified before the bounded
    receipt is returned.
    """

    def __init__(
        self,
        database: Any,
        *,
        graph_id: str = "overgraph",
        close_database: bool = False,
        name: str = OVERGRAPH_PUBLISH_ADAPTER_NAME,
    ) -> None:
        if not isinstance(graph_id, str) or not graph_id.strip():
            raise GraphBoundaryError("graph_id must be a non-empty string")
        if not isinstance(name, str) or not name.strip():
            raise GraphBoundaryError("name must be a non-empty string")
        for method in (
            "begin_write_txn",
            "get_node_by_key",
            "get_edge_by_triple",
        ):
            if not callable(getattr(database, method, None)):
                raise GraphBoundaryError(
                    f"OverGraph handle is missing callable {method}"
                )
        self._database = database
        self._graph_id = graph_id
        self._close_database = bool(close_database)
        self._name = name

    @property
    def name(self) -> str:
        return self._name

    @property
    def capabilities(self) -> GraphCapabilities:
        return _CAPABILITIES

    async def open(self, graph_id: str) -> GraphSession:
        if graph_id != self._graph_id:
            raise GraphBoundaryError("wrong graph id")
        if self._database is None:
            raise GraphBoundaryError("OverGraph handle is closed")
        return GraphSession(
            graph_id=graph_id, version=0, capabilities=_CAPABILITIES
        )

    def close(self) -> None:
        database = self._database
        self._database = None
        if self._close_database and database is not None:
            database.close()

    async def publish_records(
        self, request: PublishRecordsRequest
    ) -> PublishRecordsReceipt:
        return await asyncio.to_thread(self._publish_sync, request)

    # Protected observation seams: no-ops in production, overridden by tests to
    # place a concurrency barrier or inject a real staged-readback failure.
    def _after_compare(
        self, transaction: Any, request: PublishRecordsRequest
    ) -> None:
        del transaction, request

    def _before_readback(
        self, transaction: Any, request: PublishRecordsRequest
    ) -> None:
        del transaction, request

    def _after_commit(
        self, transaction: Any, request: PublishRecordsRequest
    ) -> None:
        del transaction, request

    def _publish_sync(self, request: PublishRecordsRequest) -> PublishRecordsReceipt:
        if request.graph_id != self._graph_id:
            raise GraphPublishConflictError("publication graph does not match adapter")
        database = self._database
        if database is None:
            raise GraphPublishPartialError("OverGraph adapter is not open")
        tx = database.begin_write_txn()
        committed = False
        try:
            missing_node_ids: set[tuple[str, str]] = set()
            inserted_nodes = 0
            reused_nodes = 0
            for node in request.nodes:
                view = tx.get_node_by_key(node.label, node.key)
                if view is None:
                    missing_node_ids.add((node.label, node.key))
                    inserted_nodes += 1
                else:
                    labels = sorted(str(label) for label in view.get("labels") or ())
                    props = dict(view.get("props") or {})
                    if labels != [node.label] or not publish_properties_equal(
                        props, node.to_json()["properties"]
                    ):
                        raise GraphPublishConflictError(
                            f"existing node {node.label}:{node.key} differs"
                        )
                    reused_nodes += 1
            inserted_edges = 0
            reused_edges = 0
            missing_edges: list[PublishEdgeRecord] = []
            for edge in request.edges:
                if (
                    (edge.from_label, edge.from_key) in missing_node_ids
                    or (edge.to_label, edge.to_key) in missing_node_ids
                ):
                    missing_edges.append(edge)
                    inserted_edges += 1
                    continue
                view = tx.get_edge_by_triple(
                    {"labels": [edge.from_label], "key": edge.from_key},
                    {"labels": [edge.to_label], "key": edge.to_key},
                    edge.label,
                )
                if view is None:
                    missing_edges.append(edge)
                    inserted_edges += 1
                elif not publish_properties_equal(
                    dict(view.get("props") or {}), edge.to_json()["properties"]
                ):
                    raise GraphPublishConflictError(
                        f"existing edge {edge.from_key}->{edge.to_key}:{edge.label} differs"
                    )
                else:
                    reused_edges += 1
            self._after_compare(tx, request)
            for node in request.nodes:
                if (node.label, node.key) in missing_node_ids:
                    tx.upsert_node(
                        [node.label], node.key, props=node.to_json()["properties"]
                    )
            for edge in missing_edges:
                tx.upsert_edge(
                    {"labels": [edge.from_label], "key": edge.from_key},
                    {"labels": [edge.to_label], "key": edge.to_key},
                    edge.label,
                    props=edge.to_json()["properties"],
                )
            self._before_readback(tx, request)
            # Reconstruct readback records from the actual transaction views.
            readback_nodes: list[PublishNodeRecord] = []
            readback_labels: dict[tuple[str, str], str] = {}
            for node in request.nodes:
                view = tx.get_node_by_key(node.label, node.key)
                if view is None:
                    raise GraphPublishPartialError(
                        "in-transaction node readback missing"
                    )
                labels = sorted(str(label) for label in view.get("labels") or ())
                props = dict(view.get("props") or {})
                if labels != [node.label] or not publish_properties_equal(
                    props, node.to_json()["properties"]
                ):
                    raise GraphPublishPartialError(
                        "in-transaction node readback mismatch"
                    )
                readback_nodes.append(PublishNodeRecord(labels[0], node.key, props))
                readback_labels[(node.label, node.key)] = labels[0]
            readback_edges: list[PublishEdgeRecord] = []
            for edge in request.edges:
                view = tx.get_edge_by_triple(
                    {"labels": [edge.from_label], "key": edge.from_key},
                    {"labels": [edge.to_label], "key": edge.to_key},
                    edge.label,
                )
                if view is None:
                    raise GraphPublishPartialError(
                        "in-transaction edge readback missing"
                    )
                props = dict(view.get("props") or {})
                if not publish_properties_equal(
                    props, edge.to_json()["properties"]
                ):
                    raise GraphPublishPartialError(
                        "in-transaction edge readback mismatch"
                    )
                readback_edges.append(
                    PublishEdgeRecord(
                        readback_labels[(edge.from_label, edge.from_key)],
                        edge.from_key,
                        readback_labels[(edge.to_label, edge.to_key)],
                        edge.to_key,
                        edge.label,
                        props,
                    )
                )
            readback = publish_records_digest(
                request.graph_id, readback_nodes, readback_edges
            )
            if readback != request.content_digest:
                raise GraphPublishPartialError(
                    "in-transaction readback digest mismatch"
                )
            try:
                tx.commit()
                committed = True
            except Exception as exc:
                if "transaction conflict" in str(exc).lower():
                    raise GraphPublishConflictError(str(exc)) from exc
                raise GraphPublishPartialError(str(exc)) from exc
            self._after_commit(tx, request)
            # Post-commit readback reconstructed from actual committed views.
            committed_nodes: list[PublishNodeRecord] = []
            committed_labels: dict[tuple[str, str], str] = {}
            for node in request.nodes:
                view = database.get_node_by_key(node.label, node.key)
                if view is None:
                    raise GraphPublishPartialError(
                        "post-commit node readback missing"
                    )
                labels = sorted(str(label) for label in view.labels)
                props = dict(view.props)
                if labels != [node.label] or not publish_properties_equal(
                    props, node.to_json()["properties"]
                ):
                    raise GraphPublishPartialError(
                        "post-commit node readback mismatch"
                    )
                committed_nodes.append(PublishNodeRecord(labels[0], node.key, props))
                committed_labels[(node.label, node.key)] = labels[0]
            committed_edges: list[PublishEdgeRecord] = []
            for edge in request.edges:
                from_node = database.get_node_by_key(
                    edge.from_label, edge.from_key
                )
                to_node = database.get_node_by_key(edge.to_label, edge.to_key)
                if from_node is None or to_node is None:
                    raise GraphPublishPartialError("post-commit endpoint missing")
                view = database.get_edge_by_triple(
                    from_node.id, to_node.id, edge.label
                )
                if view is None:
                    raise GraphPublishPartialError(
                        "post-commit edge readback missing"
                    )
                props = dict(view.props)
                if not publish_properties_equal(
                    props, edge.to_json()["properties"]
                ):
                    raise GraphPublishPartialError(
                        "post-commit edge readback mismatch"
                    )
                committed_edges.append(
                    PublishEdgeRecord(
                        committed_labels[(edge.from_label, edge.from_key)],
                        edge.from_key,
                        committed_labels[(edge.to_label, edge.to_key)],
                        edge.to_key,
                        edge.label,
                        props,
                    )
                )
            committed_readback = publish_records_digest(
                request.graph_id, committed_nodes, committed_edges
            )
            if committed_readback != request.content_digest:
                raise GraphPublishPartialError(
                    "post-commit readback digest mismatch"
                )
            return PublishRecordsReceipt(
                graph_id=request.graph_id,
                content_digest=request.content_digest,
                readback_digest=committed_readback,
                inserted_node_count=inserted_nodes,
                inserted_edge_count=inserted_edges,
                reused_node_count=reused_nodes,
                reused_edge_count=reused_edges,
            )
        except (GraphPublishConflictError, GraphPublishPartialError):
            if not committed:
                try:
                    tx.rollback()
                except Exception:
                    pass
            raise
        except Exception as exc:  # noqa: BLE001 - failure after possible write
            if not committed:
                try:
                    tx.rollback()
                except Exception:
                    pass
            raise GraphPublishPartialError(str(exc)) from exc
