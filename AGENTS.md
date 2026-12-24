# SWE agent delivery

This file is the delivery gate. An unmerged diagnostic branch does not use it
between iterations.

SWE is the upstream generic runtime. Research must never downgrade SWE or add a
compatibility path for an old pin. A generic mechanism or contract change lands
in SWE first, with review and tests, and Research then updates its pin. Do not
maintain a parallel implementation or backport for an older SWE contract.

## Host code does not belong in the engine package

Keep SWE usable as a standalone workflow engine for unrelated applications.
The rule applies to the whole distributed package, not just the Rust kernel
or the top-level Python modules. Host applications own concrete task handlers,
external-source clients, source parsers, and evidence policy. A Research-only
source contract or helper is Research-owned unless an independent host use
demonstrates a generic workflow requirement. Do not add adapters under
`swe.usdi.sources`; that package is removed. Concrete USDI clients live in
Research `research_engine.usdi_sources`.

For changes touching a host integration, record the owner of the handler and
the SWE operation that dispatches it. A green engine test or a change outside
the kernel does not exempt the package boundary from review.

## Merge candidate

Delivery is one clean commit. The reviewed tree is that commit and nothing
else. Record the receipt in the PR body before merge and leave it there. The
field list matches the Research delivery receipt in
[AGENTS.md](https://github.com/kajmund/research/blob/1ef337ad8356bd830d85df703340e5e3bea14ed1/AGENTS.md)
at Research `1ef337ad8356bd830d85df703340e5e3bea14ed1`:

- base SHA and head SHA
- whether the tree is clean
- runtime and dependency versions
- every test and lint command with its exit code
- architecture-gate results
- review terminal, verdict, and where the report text is stored

After a normal merge, add verification of the merged SHA to the same receipt.

## Normative sources

- [README.md](README.md) — development commands and contract compatibility.
- [docs/specs/swe-runtime.md](docs/specs/swe-runtime.md) — kernel and host ownership.
- [docs/specs/swe-state-and-knowledge-boundary.md](docs/specs/swe-state-and-knowledge-boundary.md) — normative boundary: host stores (including SQLite) hold operational/execution state, replay and run-local audit snapshots only; persistent reusable knowledge must have its authoritative source in the graph store through SWE public graph operations.
- [docs/specs/swe-budget-runtime.md](docs/specs/swe-budget-runtime.md) — reserve, settle, and the runtime ledger.
- [docs/specs/swe-swd-1.1.md](docs/specs/swe-swd-1.1.md) — SWD 1.1 ready-map contract.
- [docs/specs/swe-run-progress.md](docs/specs/swe-run-progress.md) — generic, storage-neutral run progress contract (`swe.run-progress.v1`); owned by SWE, no RunStore extension or host storage dependency.
- [docs/architecture/textunit-operations.md](docs/architecture/textunit-operations.md) — design for the SWE-owned TextUnit / Traverse / map operation family used as long-document working memory. SWE owns execution, budget, journal and replay; Research/OverGraph owns the TextUnit schema, structural segmentation, ranking and admission. No reader-owned chunker, scheduler or ledger.
- [SWE–Research execution boundary](https://github.com/kajmund/research/blob/1ef337ad8356bd830d85df703340e5e3bea14ed1/docs/architecture/swe-research-execution-boundary.md#mandatory-overgraph-execution-boundary-normative-2026-11-22) — Research `1ef337ad8356bd830d85df703340e5e3bea14ed1`. SWE owns dispatch, budget, journal, and replay. Research owns evidence. The boundary document lives in the Research repository.

## Architecture-first (generic engine)

A new SWE primitive starts as an RCA, not a parallel helper. Ask: is the
function needed; is it already in this repository (inventory first); would
the change keep an old contract alive without a versioned reason. Research
owns evidence and graph semantics; SWE owns scheduling, journal, replay,
budget, generic graph operations and host-injected stores.

`ArtifactStore` is a host protocol (`put_if_absent`/`get`), not a SQLite
schema and not a document archive. Graph nodes carry references and
knowledge records; they do not store original document bytes. Add a file or
object backend only under that same protocol. Do not duplicate Research
publication or legal-domain rules here.

## Local CI

Run the jobs in [`.github/workflows/ci.yml`](.github/workflows/ci.yml) on that
exact SHA. `make test` is the fast local suite and does not replace the
workflow.

Always run the workflow's always-on jobs: Rust format, Clippy, `cargo test
--workspace --locked`, the reference app, the Python wheel and
`pytest -m "not smoke"`, the out-of-checkout install, license check, and
package dry runs. Run contract freeze when the selector's contract surface
changed. Run the mutation gate when the selector's core surface changed. A
job the selector skips is a completed outcome.

A failed test, lint, or selected gate blocks delivery.

## Review

Delivery also requires an independent DeepSeek harness review of that same
SHA, including when GitHub CI is green. The implementer and the local test
run stay separate from the review. The review runs in its own HerDr terminal.
Invoke the harness as `deepseek` on `PATH`. An absolute install path is
operator configuration, not part of this contract. If Herdr visibility is
unavailable, the review does not start and delivery stops.

## GitHub

Read branch protection and the required checks GitHub actually returns. A
rule or check that GitHub enforces still blocks a normal merge. Only when
Actions finishes with no job steps because billing is blocked does the
receipt stand in for that CI result. The receipt does not authorize spend, a
force-push, or an admin merge.
