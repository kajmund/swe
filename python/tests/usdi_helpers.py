"""Shared offline fixtures for the USDI core tests (no network, no paid calls).

The document and hashes are real: ``ARTIFACT_SHA256`` is sha256 of the exact
``DOCUMENT_TEXT`` bytes and the quote hashes are sha256 of the exact UTF-8
quotes, so the re-slice verifier runs against genuine fixture hashes.
"""

from __future__ import annotations

import json
from typing import Any

DOCUMENT_TEXT = "Hello Oslo!\nSecond line here.\n"
ARTIFACT_BYTES = DOCUMENT_TEXT.encode("utf-8")
ARTIFACT_SHA256 = "c74e8a5cb3210ce3f2810b665d106147c52477a619ba6d38aa15b1872a0b38df"

QUOTE_HELLO = "Hello Oslo!"
QUOTE_HELLO_SHA256 = "e4cdf919f948ea217761f62216409bf6b8b5b990c22d0cc844dffc3804dee61f"
QUOTE_SECOND = "Second line here."
QUOTE_SECOND_SHA256 = "cbd09a3dce28d49c4b7d625341d73ab611dff89b747d328f157489397cc5a81a"


def contract_document(
    *,
    contract_id: str = "demo-source",
    capabilities: list[dict[str, Any]] | None = None,
    phases: list[dict[str, Any]] | None = None,
    subscribe: dict[str, Any] | None = None,
    **overrides: Any,
) -> dict[str, Any]:
    """A complete, schema-v2-valid source-neutral contract document."""

    document: dict[str, Any] = {
        "format": "usdi.source_contract/v2",
        "contract_id": contract_id,
        "source": {
            "name": "Demo Source",
            "canonical_url": "https://demo.invalid/",
            "notes": ["synthetic fixture, never a real source"],
        },
        "status": "experiment_discovery_only",
        "phases": phases
        if phases is not None
        else [
            {"name": "discovery", "status": "supported", "evidence": ["out/discovery.json"]},
            {"name": "fetch", "status": "supported", "evidence": ["out/artifact.bin"]},
            {"name": "normalize", "status": "supported", "evidence": ["out/spans.json"]},
            {"name": "version", "status": "supported", "evidence": ["out/versions.json"]},
            {"name": "subscribe", "status": "unsupported", "reason": "fixture: no history"},
        ],
        "capabilities": capabilities
        if capabilities is not None
        else [
            {
                "name": "artifact_listing",
                "status": "supported",
                "evidence": ["out/discovery.json"],
            },
            {"name": "raw_fetch", "status": "supported", "evidence": ["out/artifact.bin"]},
            {
                "name": "span_normalization",
                "status": "supported",
                "evidence": ["out/spans.json"],
            },
            {
                "name": "version_hashing",
                "status": "supported",
                "evidence": ["out/versions.json"],
            },
            {
                "name": "translation",
                "status": "unsupported",
                "reason": "fixture: not available",
                "evidence": [],
            },
        ],
        "identity": {"artifact_id": "demo-1"},
        "versions": {
            "fetch_time_independent": True,
            "artifact_sha256": ARTIFACT_SHA256,
            "content_hash": QUOTE_HELLO_SHA256,
            "source_versions": [
                {
                    "version_id": "v1",
                    "content_sha256": ARTIFACT_SHA256,
                    "signals": ['etag:"a"'],
                    "evidence": ["out/artifact.bin"],
                }
            ],
        },
        "subscribe": subscribe
        if subscribe is not None
        else {
            "supported": True,
            "mechanism": "host-paced re-drive of the SWE runtime",
            "signals": ["etag", "last_modified"],
            "policy": {
                "ttl_ms": 60000,
                "conditional_request": True,
                "etag_never_alone_as_version": True,
                "unchanged_rule": "a SourceVersion is never silently overwritten",
            },
        },
        "rights": {
            "redistribution_allowed": False,
            "restrictions": ["local artifacts only"],
            "rights_status": "not_reviewed_discovery_only",
        },
        "trust": {
            "experiment": "experiment_discovery_only",
            "trust": "untrusted_discovery",
            "claim_role": "discovery_hint",
            "verification": "UNVERIFIED",
        },
    }
    document.update(overrides)
    return document


def contract_json(**kwargs: Any) -> str:
    return json.dumps(contract_document(**kwargs), indent=2)
