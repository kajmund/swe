"""USDI source adapters (track layer).

The engine package ``swe.usdi`` is source-neutral and must not name sources.
Research consumes a source by importing the track module, which registers
the adapter with ``swe.usdi.run_usdi_e2e``::

    from swe.usdi.sources.epmc import EpmcAdapter, load_epmc_contract
    import swe.usdi.sources.arxiv_pmc  # registers arxiv, medrxiv, epmc
    from swe.usdi.run_usdi_e2e import get_adapter
    adapter = get_adapter("epmc")()

    python -m swe.usdi.sources.epmc --out out/ --offline --pmcid PMC5751017
    python -m swe.usdi.sources.arxiv_pmc --adapter epmc --out out/ --offline

``python -m swe.usdi.run_usdi_e2e --adapter epmc`` fails until a track
module is imported: the harness never imports ``swe.usdi.sources``.

This ``__init__`` stays import-free so ``import swe.usdi.sources`` does not
pull track network code or vendored parsers.
"""
