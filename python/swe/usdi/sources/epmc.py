"""Public Europe PMC source entrypoint.

Re-exports the 568d35a ``EpmcAdapter`` (no parallel implementation).  Importing
this module registers ``epmc`` with :mod:`swe.usdi.run_usdi_e2e`.

Research consumes::

    from swe.usdi.sources.epmc import EpmcAdapter, load_epmc_contract, EPMC_IDENTITY
    from swe.usdi.adapter import DiscoveryQuery, MappingByteTransport
    from swe.usdi.span_projection import project_span

    adapter = EpmcAdapter(out_dir=tmpdir, offline=True, transport=transport)
    # discover() with no query is PMCID lookup. Need-search is DiscoveryQuery.text.
    # Next page: fields.cursor_mark (adapter API; search cache keys include cursor).
    discovery = await adapter.discover(DiscoveryQuery(text="urban heat"))
    fetched = await adapter.fetch(discovery.artifacts[0].artifact_id)
    normalized = await adapter.normalize(fetched)
    envelopes = [project_span(source_uri=..., span=item.span) for item in normalized.spans]

    python -m swe.usdi.sources.epmc --out /tmp/epmc --offline --pmcid PMC5751017

``EPMC_IDENTITY`` maps SWE ``epmc`` / ``usdi.arxiv_pmc.epmc`` to host
``europe_pmc`` / ``europepmc.org``.  Trust stays ``UNVERIFIED``.  No new SWE
kernel node; frozen SWD SHAs are unchanged.
"""

from __future__ import annotations

from collections.abc import Sequence

from swe.usdi.sources.arxiv_pmc import (
    ADAPTER_TO_CONTRACT_ID,
    EPMC_IDENTITY,
    EpmcAdapter,
    get_source,
    load_committed_contracts,
    load_epmc_contract,
    main as track_main,
    register_source_matrix,
)


def main(argv: Sequence[str] | None = None) -> int:
    """CLI defaulting to ``--adapter epmc``."""

    forwarded = list(argv) if argv is not None else None
    if forwarded is None:
        import sys

        forwarded = sys.argv[1:]
    if "--adapter" not in forwarded:
        forwarded = ["--adapter", "epmc", *forwarded]
    return track_main(forwarded)


__all__ = [
    "ADAPTER_TO_CONTRACT_ID",
    "EPMC_IDENTITY",
    "EpmcAdapter",
    "get_source",
    "load_committed_contracts",
    "load_epmc_contract",
    "main",
    "register_source_matrix",
]


if __name__ == "__main__":
    raise SystemExit(main())
