# USDI implementation and ownership migration

**Current code, not target architecture.** The distributed `swe-engine`
package still includes `swe.usdi` and named adapters under
`swe.usdi.sources`. That is a known deviation. Do not add sources there or
treat the examples below as a design for new code.

**Target:** SWE provides generic workflow execution and the handler seam.
Research owns concrete source clients and source-facing contracts used only
by Research. See the [Research integration boundary](https://github.com/kajmund/research/blob/main/docs/architecture/swe-research-execution-boundary.md#source-integration)
and the [SWE runtime spec](docs/specs/swe-runtime.md#ownership).

Shipped on SWE main with the USDI engine package. Spec: schema v2
`usdi_source_contract.schema_v2.json` (bundled verbatim).

This change set delivers the four source-neutral mechanisms plus the adapter seam
that the four track adapters (SVT Play VTT, podd-RSS, YouTube captions,
arXiv/medRxiv/EPMC) build against. It reuses the existing engine **unchanged**
(`graph_boundary` capability gate + `ProvenanceEnvelope`, `graph_operation`
envelope, `runtime` host-paced re-drive). No engine file outside
`python/swe/usdi/` was modified.

## What each module is

| Module | What it does |
|---|---|
| `python/swe/usdi/source_contract.py` | Loads + validates schema v2 (bundled as `usdi_source_contract.schema_v2.json`, byte-identical to the lead-report copy). Typed, frozen model: `Capability`, `Phase`, `Identity`, `SourceVersion`, `Versions`, `SubscribePolicy`, `Subscription`, `Rights`, `SourceBlocker`, `Cost`, `Trust`, `SourceContract`. Fail-closed: schema validation **plus** a strict vocabulary walk — an unknown field anywhere (except the open data bag `media_units[*].properties`) raises `SourceContractValidationError` with the JSON path, never silently accepted. `require_capability` reuses `swe.graph_boundary.UnsupportedCapabilityError`; supported capabilities require evidence; unsupported phases/subscriptions require a reason; `blocker.fabricated`, `cost.*.executed`, `asr_opt_in.enabled` are const-false. |
| `python/swe/usdi/span_projection.py` | `SpanRef` (char window + quote + `text_hash`), `TimeRange` (`start_ms`/`end_ms`), `TimedSpan`, locator format/parse (`chars:a-b`, colon form too), exact `HH:MM:SS.mmm` ⇄ ms. `project_span()` → `ProvenanceEnvelope` with `locator="chars:start-end"`, `content_sha256=text_hash` and content-agnostic `properties` keys `span_start`, `span_end`, `start_ms`, `end_ms`, `text_sha256`, `time_range_ms`. §5 verifier as pure bytes mechanics: `verify_artifact_hash` (rule 1), `verify_span_quote` (re-slice == quote, sha256(quote) == text_hash, rules 2–3), `verify_document` (aggregate report, `verification_claim="UNVERIFIED"`), `verify_unit_coverage` (rules 4–5 as generic span geometry). No domain unit types anywhere. |
| `python/swe/usdi/source_subscription.py` | Subscription as **policy data**: `SubscriptionPolicy` (`source_id`, `signals`, explicit `unsupported` list, `ttl_suggestion_ms`), `VersionSignal`, `VersionPrecedence`, `SubscriptionDecision` (`new_version`/`unchanged`/`unsupported`), `evaluate_subscription` (deterministic rules: changed content hash → new version; precedence-ordered signal change → new version; etag never alone; never a silent overwrite), `build_version`, `subscription_from_contract`. **No poller/thread/timer/background job** — the mechanism is the existing host-paced re-drive: `swe.runtime.WorkflowRunner.run` / `.resume` / `resume_run` (`python/swe/runtime.py:195` / `:290` / `:427`), re-invoked by the host on its own schedule. |
| `python/swe/usdi/source_matrix.py` | Per-source capability matrix: `SourceMatrixEntry` (declared ∩ observed, evidence-gated — a declared capability without evidence counts unsupported, never the reverse), `SourceMatrixRegistry` with fail-closed lookup (`UnknownSourceError`; capability gate raises the engine `UnsupportedCapabilityError`), append-only `VersionLedger` (per-version sha256; duplicate id with a different hash raises `VersionConflictError`). |
| `python/swe/usdi/adapter.py` | The **SourceAdapter protocol**: `source_id`, `capabilities()`, `async discover(query: DiscoveryQuery \| None = None)`, `async fetch()`, `async normalize()`, plus transport records (`SourceArtifactRef`, `DiscoveryResult`, `FetchedArtifact`, `NormalizedDocument.document_sha256`), injected `ByteTransport` / `MappingByteTransport`, `content_addressed_id`, and the typed blocker transport `SourceBlockedError` carrying a `SourceBlocker`. No fetch code here — the tracks own it. |
| `python/swe/usdi/run_usdi_e2e.py` | Minimal offline e2e harness: capability gate → `discover()` → `fetch()` → `normalize()` → §5 verification → span projection → `metrics.json` (`usdi.e2e_metrics/v1`). Exit codes: 0 ok, 2 typed blocker, 1 error. Adapters register statically (`register_adapter`) — no dynamic import machinery in the engine. |

## What the current tests check

The top-level USDI modules have checks for source names and network imports.
Those checks use a non-recursive glob and do not cover the packaged
`sources/` subdirectory. A passing test is not evidence that the built wheel
is free of concrete source adapters. Migration acceptance requires checking
the installed package and running a non-Research workflow.

## Existing adapter harness (historical examples)

```python
# track worktree, e.g. python/tools/yt_adapter.py
from swe.usdi.adapter import (
    SourceAdapter, SourceArtifactRef, DiscoveryResult,
    FetchedArtifact, NormalizedDocument, SourceBlockedError,
)
from swe.usdi.source_contract import SourceBlocker
from swe.usdi.span_projection import SpanRef, TimeRange, TimedSpan, sha256_text
from swe.usdi.run_usdi_e2e import register_adapter, run_e2e, exit_code

class MyAdapter:  # satisfies swe.usdi.adapter.SourceAdapter
    @property
    def source_id(self) -> str:
        return "my-source"

    def capabilities(self) -> frozenset[str]:
        return frozenset({"discovery", "fetch", "normalize"})

    async def discover(self, query=None) -> DiscoveryResult: ...
    async def fetch(self, artifact_id: str) -> FetchedArtifact:
        # track-owned network code; on refusal:
        raise SourceBlockedError(SourceBlocker(code="edg.my.blocker/v1", stage="fetch",
                                               http_status=429, message="rate limited"))
    async def normalize(self, fetched: FetchedArtifact) -> NormalizedDocument:
        text = fetched.content.decode("utf-8")
        quote = text[0:47]
        span = SpanRef(0, 47, sha256_text(quote), quote=quote)
        return NormalizedDocument(
            artifact_id=fetched.artifact_id,
            document=text,
            content_sha256=fetched.content_sha256,   # rule 1, required
            spans=(TimedSpan(span, TimeRange(5480, 10280)),),
        )

register_adapter("my-source", MyAdapter)

# python3 -m swe.usdi.run_usdi_e2e --adapter my-source --out out/   (or call run_e2e directly)
```

Landed tracks live under `python/swe/usdi/sources/` and register themselves
on import. Europe PMC (adapter name `epmc`, contract id `usdi.arxiv_pmc.epmc`):

```python
from swe.usdi.sources.epmc import EpmcAdapter, load_epmc_contract, EPMC_IDENTITY
from swe.usdi.adapter import DiscoveryQuery
from swe.usdi.span_projection import project_span

adapter = EpmcAdapter(out_dir=tmpdir, offline=True)
discovery = await adapter.discover(DiscoveryQuery(text="urban heat"))
contract = load_epmc_contract()  # per-source document; do not load_contract_file the aggregate
```

```bash
python -m swe.usdi.sources.epmc --out out/ --offline --pmcid PMC5751017
python -m swe.usdi.sources.arxiv_pmc --adapter epmc --out out/ --offline
```

See `ADAPTER_ARXIV_PMC.md`. The engine modules above stay source-neutral and
must not import `swe.usdi.sources`.

A track also validates its `contract.json` with:

```python
from swe.usdi.source_contract import load_contract_file
contract = load_contract_file("out/contract.json")
contract.require_capability("caption_fetch")   # fail-closed
```

## Test commands and results (run in `python/` with the project venv)

The repo's runner is pytest (see `python/pyproject.toml`; `make test` uses `uv run --no-sync pytest`).

```bash
cd python

# 1. New USDI core tests (5 files, deterministic, offline, no skips)
uv run --no-sync pytest -q tests/test_usdi_source_contract.py tests/test_usdi_span_projection.py \
  tests/test_usdi_source_subscription.py tests/test_usdi_source_matrix.py tests/test_usdi_adapter_e2e.py
# -> 94 passed in 1.61s

# 2. Existing suites this change must not break
uv run --no-sync pytest -q tests/test_swe_graph_boundary.py tests/test_swe_graph_operation.py \
  tests/test_swe_import_boundary.py
# -> 50 passed in 0.43s

# 3. Full python suite
uv run --no-sync pytest -q
# -> 8 failed, 288 passed, 55 skipped in 2.49s
#    All 8 failures are in tests/test_swe_ready_map.py and are environmental:
#    ModuleNotFoundError: No module named 'swe_native' (the optional PyO3 extension
#    is not built in this worktree; no cargo/maturin available). The failure occurs
#    in swe.runtime's native-extension loader, before any code this branch adds.
#    Everything else, including every new USDI test, is green.

# 4. The literal unittest command requested in the assignment
python3 -m unittest python/tests/test_swe_graph_boundary.py python/tests/test_swe_graph_operation.py
#    The repo's test files are pytest-style (plain test functions, no TestCase
#    classes), so unittest imports them cleanly but collects 0 tests:
#    system python3 -> ImportError (swe is not installed for the system interpreter)
#    python/.venv/bin/python3 -> "Ran 0 tests ... NO TESTS RAN" (exit 5, imports clean)
#    The meaningful proof of non-breakage is command 2 above (50 passed).
```

## Extending the contract

`_STRICT_VOCABULARY` in `source_contract.py` mirrors schema v2's property sets and is
kept in sync by `test_strict_vocabulary_matches_the_shipped_schema`. A new contract
field requires a schema version bump and updating the vocabulary together — a track
hitting an unknown-field error must fix its contract, not weaken the loader.
