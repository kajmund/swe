# SWE

SWE is a deterministic workflow engine for SWD 1.0 documents. The repository
contains a Rust execution kernel, an installable Python host package, a generic
budget ledger, frozen wire contracts, and an offline reference application.

The engine owns workflow semantics: canonical definitions, task/provider
effects, expression decisions, fork/join/map scheduling, information needs,
evidence status, operation gates, and append-only recovery journals. Storage,
providers, prompts, networking, and domain policy belong to the embedding host.

## Using SWE in an application

SWE runs the workflow; the application supplies the work. For an order flow,
the host supplies handlers such as `order.validate` and `order.reserve_stock`.
SWE dispatches registered handlers and controls routing, budgets, cancellation,
journaling and resume. It does not need to know about orders or inventory.

Research is another host, not a dependency of SWE. Its source selection,
retrieval, parsers and evidence policy belong to Research. See the
[Research integration boundary](https://github.com/kajmund/research/blob/main/docs/architecture/swe-research-execution-boundary.md#source-integration).
The [USDI migration note](README_USDI_CORE.md) documents source code still
packaged in SWE as a deviation from this boundary, not a pattern to copy.

## Repository layout

| Path | Purpose |
| --- | --- |
| `crates/swe-native` | Rust kernel and optional `swe_native` PyO3 module |
| `crates/swe-budget` | Reserve/settle/release/replay budget ledger |
| `crates/swe-reference` | Fully offline supplier-selection reference app |
| `python/swe` | Python compiler, host runtime, and adapter protocols |
| `contracts` | Frozen SWD and journal v1 fixtures |
| `scripts` | Contract, mutation, and licensing gates |

## Development

Prerequisites are Rust 1.83, Python 3.12+, and
[`uv`](https://docs.astral.sh/uv/). The lockfiles are committed.

```sh
make test
make contract-gate
make mutation-gate
make package
```

`make test` runs Rust formatting, Clippy, the complete workspace, the reference
application, and the Python suite against a locally built native wheel. The
mutation gate uses an isolated Git worktree and never mutates the checkout.

## Contracts and compatibility

SWD, journal, and public Rust contract changes are fail-closed. A change to a
frozen surface requires its owning version to change and a documented contract
decision. See [`contracts/README.md`](contracts/README.md) and
[`docs/swe-standalone/09-contract-decision.md`](docs/swe-standalone/09-contract-decision.md).

The SWD v1 schema retains its original `$id` URI for wire compatibility; the
URI is an identifier, not a network location or a runtime dependency.

## Microtask batches

`swe.microtasks` compiles a static dependency DAG into ordinary SWD 1.0 `map`
stages. It reuses the existing bounded scheduler, cancellation, events, and
`RunStore` replay path; it does not introduce another workflow format or wire
contract.

```python
from swe.microtasks import Microtask, compile_microtasks

batch = compile_microtasks(
    [
        Microtask("fetch"),
        Microtask("validate", depends_on=("fetch",)),
    ],
    handler="job.execute",
    concurrency=16,
)
result = await batch.run(handler)
```

Run the 10,000-operation synthetic gate with:

```sh
uv run swe-microtasks-benchmark --tasks 10000 --concurrency 64
```

## Runtime budget

`swe.budget.RuntimeBudget` makes spend a first-class run resource. It composes
a host policy with the existing Rust `swe-budget` ledger, exposed as
`swe_budget.Ledger`; there is no second ledger. When
`WorkflowResources(budget=...)` is present, dispatch reserves atomically before
each handler/provider call, settles once, and keeps a cancelled, timed-out, or
abandoned reservation pending so already-billed funds are not reused early.
Host reconciliation may release a pending hold.

The Python package needs both native wheels: `swe-native` (the kernel) and
`swe-budget-native` (the ledger binding). `make python` and CI build/install
both.

```python
from swe.budget import NativeBudgetLedger, RuntimeBudget
from swe.run_store import WorkflowResources

ledger = NativeBudgetLedger()
ledger.allocate(
    run_id="run-1", account="demo", amount_milli=1_000, key="demo:alloc"
)

class Tariff:
    def reserve(self, request):
        return 100  # conservative ceiling, or 0 for a known-free call

    def settle(self, request, outcome):
        return 100 if outcome.ok else 0

budget = RuntimeBudget(ledger, Tariff(), account="demo")
result = await batch.run(
    handler,
    resources=WorkflowResources(budget=budget),
    run_id="run-1",
)
```

The policy owns prices and provider identity; SWE only moves integer
milli-units. Unknown cost fails closed before dispatch. The full contract is in
[`docs/specs/swe-budget-runtime.md`](docs/specs/swe-budget-runtime.md).

## ActionOffer and exact cache

`swe.offers` is a host-layer proposal type: create/surface is pure,
approve/reject/revoke are explicit, and a accepted offer runs through the
existing SWE runner. `swe.cache.InMemoryDecisionCache` is the reference exact
L1. Durable storage stays a host adapter. The frozen v1 cache key is unchanged;
`auth_scope`, `policy_version`, and `model` belong in `cache_params` and are
required for exact resolves.

```python
from swe.offers import ActionOfferHost, OfferProvenance, propose_action

offer = propose_action(
    action_ref="demo.publish",
    handler="demo.publish",
    input={"doc": "a"},
    policy_version="pol-1",
    context_version="ctx-1",
    auth_scope="tenant-a",
    summary="Publish document a",
    provenance=OfferProvenance("host", "alice", 0),
)
result = await host.approve(offer, auth_scope="tenant-a")
```

Run the 10,000-operation synthetic gate with:

```sh
uv run swe-offer-cache-benchmark --operations 10000 --concurrency 64
```

## Releases

The workspace version is `0.1.0`. `swe-native` and `swe-budget` are prepared
for crates.io, and the Python distribution is named `swe-engine` while its
import package remains `swe`. No package or tag is published automatically by
this repository setup.

## USDI source adapters

Track adapters live in `python/swe/usdi/sources/` and implement
`swe.usdi.adapter.SourceAdapter`. The engine package `swe.usdi` stays
source-neutral (`DiscoveryQuery`, `ByteTransport`, span projection). Tracks
register on import; `python -m swe.usdi.run_usdi_e2e` does not import them.

Research consumes Europe PMC through the public module (adapter id `epmc`,
contract id `usdi.arxiv_pmc.epmc`; host maps `europe_pmc` / `europepmc.org`):

```python
from swe.usdi.sources.epmc import EpmcAdapter, load_epmc_contract, EPMC_IDENTITY
from swe.usdi.adapter import DiscoveryQuery
from swe.usdi.span_projection import project_span
```

```sh
python -m swe.usdi.sources.epmc --out out/ --offline --pmcid PMC5751017
python -m swe.usdi.sources.arxiv_pmc --adapter epmc --out out/ --offline
```

`--offline` is cache/transport-only; a cache miss is a typed blocker, never a
socket. `DiscoveryQuery.text` is single-page need-search (`pageSize=limit`,
`fields.cursor_mark` for the next page; search cache keys include page size
and cursor so default `cache=True` does not replay page 1; unknown fields
fail closed). Cursor paging is adapter-API, not the `run_e2e` CLI. Trust
remains `UNVERIFIED`. See
[`ADAPTER_ARXIV_PMC.md`](ADAPTER_ARXIV_PMC.md) and
[`README_USDI_CORE.md`](README_USDI_CORE.md).

## License and provenance

Copyright (c) 2026 Erik Fremred.

Licensed under either Apache-2.0 or MIT, at your option. Third-party licenses
and attributions are in [`THIRD-PARTY-NOTICES`](THIRD-PARTY-NOTICES).
The extraction and AI-agent contribution provenance is recorded in
[`docs/swe-standalone/06-extraction-plan.md`](docs/swe-standalone/06-extraction-plan.md).
