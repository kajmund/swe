# ADAPTER_ARXIV_PMC — USDI-källadapter arXiv / medRxiv / Europe PMC

**Branch:** `agent/europepmc-integration-20261224` · Bas: SWE `origin/main` `581ee31a`.
**Status på allt material:** `experiment_discovery_only` / trust `untrusted_discovery` /
claim role `discovery_hint` / verification **UNVERIFIED**. Ingen store, ingen
produktionsändring, inga betalda API-/modellanrop (alla tre källorna är gratis;
kostnad 0 i varje fas).

## Attribution

All kod i `python/swe/usdi/sources/` och `python/tests/test_usdi_source_arxiv_pmc.py`
är **porterad med attribution** från det verifierade USDI-spåret (read-only källa):

- Spår: `worktrees/arxiv-pmc/expansive_discovery/workstreams/arxiv_pmc/` (branch `exp-src/arxiv-pmc`)
- Rapport: `ARXIV_PMC.md` · Kontrakt: `contract.json` (`usdi.source_boundary/v1`) + `CONTRACT.md`
- Porterade moduler (mappning, spår → här):
  - `src/usdi_arxiv_pmc/http.py` + `hashes.py` + `blockers.py` + `sources/__init__.py` → `swe/usdi/sources/arxiv_pmc_common.py`
  - `src/usdi_arxiv_pmc/parsers.py` → `swe/usdi/sources/arxiv_pmc_parsers.py`
  - `src/usdi_arxiv_pmc/normalizer.py` → `swe/usdi/sources/arxiv_pmc_normalize.py`
  - `src/usdi_arxiv_pmc/sources/arxiv.py` → `swe/usdi/sources/arxiv_pmc_arxiv.py`
  - `src/usdi_arxiv_pmc/sources/medrxiv.py` → `swe/usdi/sources/arxiv_pmc_medrxiv.py`
  - `src/usdi_arxiv_pmc/sources/epmc.py` → `swe/usdi/sources/arxiv_pmc_epmc.py`
  - `tests/{test_parsers,test_arxiv_abs,test_normalizer}.py` + fixtures + `out/arxiv/1810.04805/v1/pdf_v1.bin` → `tests/test_usdi_source_arxiv_pmc.py` + `tests/fixtures/`
- Vendorer (workspace-lokalt `_vendor`, per pyproject.toml-policyn — SWE-paketet deklarerar bara jsonschema+pyyaml):
  - `feedparser` 6.0.14 (+`feedparser_sgmllib` 2.1.0) — från spårets `.vendor/` (teamledarinstruktion), licenser medkopierade
  - `pypdf` 6.10.2 (BSD-3) — för PDF-textextraktion; licens i `_vendor/pypdf-6.10.2.dist-info/licenses/`

Anpassning till SWE-sömmen: spårets lokala `BlockedError`+JSON-blocker-artefakt blir
motorns typade blockertransport `swe.usdi.adapter.SourceBlockedError` med
`swe.usdi.source_contract.SourceBlocker` (code/stage/numerisk `http_status`/attempts,
`fabricated=false` konst). Spårets domäntyper (`TextUnit` etc.) stannar i Research
(spec v2 §7) — adaptern emitterar källneutrala `SpanRef`-fönster via
`swe.usdi.span_projection` (§5-verifiering: `verify_document` regler 1–3 +
`verify_unit_coverage` regler 4–5, `verification_claim="UNVERIFIED"`).

## Layout

| Väg | Vad |
|---|---|
| `python/swe/usdi/sources/arxiv_pmc*.py` + `arxiv_pmc.py` | tre `SourceAdapter`-implementeringar + paraply (registrering, kontraktbyggare) |
| `python/swe/usdi/sources/_vendor/` | vendored feedparser + pypdf (licenser med) |
| `python/tests/test_usdi_source_arxiv_pmc.py` | offline-tester (deterministiska, inga skips, ingen nätverksaccess) |
| `python/tests/fixtures/` | committed formatprover + en riktig arXiv-PDF (ur spåret) |
| `python/tools/run_arxiv_pmc_e2e.py` | live E2E-driver (harness + ledger/delta + kontrakt) |
| `contract.json` | SWE-teknisk vy av spårkontraktet: tre schema-v2-dokument + spårattribution — committat som `python/swe/usdi/sources/arxiv_pmc/contract.json` |
| `out/` (lokalt, ej committat) | bevarade bytes, units-JSONL, metrics, per-käll-kontrakt (`python/out/contracts/`); ignorerat via `python/.gitignore` |

## Källadapter per källa

| Källa | discovery | fetch | normalize | Unsupported (explicit) |
|---|---|---|---|---|
| **arxiv** | Atom-API `export.arxiv.org/api/query` (id_list) + abs-sida med versionshistorik (regex, ömtålig → typed blocker vid parsefel) | PDF per version `arxiv.org/pdf/{id}{v}` + sha256 | pypdf-extraktion (lossy=partial) → segmentering → §5 | `xml_fulltext` (ingen artikel-XML), `source_archive` |
| **medrxiv** | `api.biorxiv.org/pubs/medrxiv/{begin}/{end}` (datumfönster) + `api.medrxiv.org/details/medrxiv/{doi}` (alla versioner) | JATS via `jatsxml`-fält (`.full`-HTML-fallback) | JATS-struktur → segmentering → §5 | `search_discovery`, `feed_discovery`, `pdf`, `source_archive` |
| **epmc** | REST-sökning: default `PMCID:{pmcid}`; fri text via `DiscoveryQuery.text` (samma `parse_epmc_search`) | `fullTextXML` (OA-subset; icke-OA 200 utan XML → typed `unsupported`; HTTP 404 → `http_status`) | JATS-struktur → segmentering → §5 | `versions` (ingen historik i REST), `feed_discovery`, `pdf`, `source_archive` |

- Artighet: arXiv ~1 req/3 s (backoff + Retry-After vid 429); medRxiv/EPMC 2 s.
  Färska bevarade bytes på disk återanvänds istället för omhämtning (cache-hits
  redovisas ärligt i artefakt-JSON:en).
- Typed blockers: `usdi.arxiv_pmc.blocker/v1/{http_status,network_timeout,
  budget_exceeded,parse_failure,empty_result,unsupported}` med numerisk
  `http_status` när observerad; exit 2 via harnessen, aldrig fabricerade data.
- Versioner: per-version sha256 över bevarade bytes (`VersionLedger`,
  append-only, `VersionConflictError` vid kollision) + `version_delta`
  (enhetshash-symmetrisk differens). EPMC: `version_id="published"`, versions
  unsupported. Subscribe: unsupported i alla tre (pull-baserad historik, ingen
  signalkanal utövad) — mekanismen är host-paced re-drive, ingen ny poller.

## Tester (offline)

```bash
cd python
uv run --no-sync pytest -q tests/test_usdi_*.py tests/test_swe_import_boundary.py
```

Offline-harnesskörningar (i testfilen): `run_e2e` per källa med förseedade
disk-cache-artefakter — noll nätverksanrop, status ok, alla spans §5-verifierade.
Blocker-test: budget-exhaustion → typed blocker exit 2; icke-tillgänglig host →
`network_timeout` med attempts; medRxiv-HTML-normalisering → typed `unsupported`.

## Live E2E (2026-12-02)

```bash
python/tools/run_arxiv_pmc_e2e.py   # live; not part of CI/offline tests
```

Alla fem harnesskörningar gröna (status ok, §5 verifierad, `verification_claim=UNVERIFIED`),
**10 nätverksanrop totalt** (cap 12), inga blockers, kostnad 0. Andra körningen är en
cache-replay (0 anrop) — metrics-kopiorna i `python/out/` (lokala, ej commitade)
behåller live-körningens wall_ms.

| Källa (artikel) | Versioner | Units/version | Spans (verifierade) | wall_ms (live) | Anrop |
|---|---|---|---|---|---|
| arXiv 1810.04805 (BERT, DOI 10.48550/arXiv.1810.04805) | v1 (2018-10-11), v2 (2019-05-24), olika PDF-sha256 | v1: 10 · v2: 14 | v1: 11/11 · v2: 15/15 | v1: 12 833 · v2: 3 367 | 4 (atom+abs+2 PDF) |
| medRxiv 10.1101/19004721 (published DOI 10.1080/2326263X.2019.1709260, licens `cc_no`) | v1 (2019-09-23), v2 (2019-11-05), olika JATS-sha256 | v1: 6 · v2: 6 | v1: 7/7 · v2: 7/7 | v1: 248 959 · v2: 242 300 | 4 (pubs+details+2 JATS) |
| Europe PMC PMC5751017 (DOI 10.3390/ijerph14121600, PMID 29257100, licens `cc by`) | `published` (ingen versionshistorik) | 7 | 8/8 | 4 970 | 2 (sökning+fullTextXML) |

Per-version sha256-ledgers (`VersionLedger`, append-only) + `version_delta` +
`identity.json` per artikel i `python/out/`; per-käll-kontrakt i
`python/out/contracts/*.contract.json` validerade fail-closed (se ovan);
`contract.json` committat som
`python/swe/usdi/sources/arxiv_pmc/contract.json` bär live-hasharna.

## Begränsningar

- arXiv abs-sidans versionshistorik tolkas med riktade regexar — ömtåligt; parsefel
  ger typed blocker, aldrig fabricerade versioner.
- PDF-textextraktion (pypdf) är lossy mot layout/figurer/matte — coverage explicit
  partial mot renderad dokument (1.0 mot den extraherade text-artefakten).
- medRxiv: API:t har ingen sökning (bara datumfönster); fulltext kräver
  `jatsxml`-fält (`.full`-HTML-fallback hämtas men normaliseras inte — typed blocker);
  ToS begränsar bulk-/maskinåterbruk (endast 1 liten artikel, inget återpublicerat).
- Europe PMC: ingen artikelversionshistorik i REST; fullTextXML endast för
  OA-subset (icke-OA → metadata-only + typed blocker). Kontrakt med Research
  `3ed7b241`: default `discover()` **är PMCID-lookup**, inte EvidenceNeed-sök.
  Need-search är `DiscoveryQuery.text` (källneutral SWE-yta, **en sida**:
  `pageSize=limit`, `hitCount`/`nextCursorMark` på `DiscoveryResult.metadata`,
  `truncated` när `hitCount > returned`; nästa sida via
  `fields.cursor_mark`). Sökcachen nycklar query + `pageSize` + `cursor_mark`
  så default `cache=True` inte återanvänder sida 1. Adaptern bläddrar inte
  själv; `run_e2e`/CLI anropar `discover()` utan query (PMCID-lookup) och
  re-driver inte sidor — cursor-paging är adapter-API. `fields` tillåter bara
  `pmcid` och `cursor_mark` (övriga nycklar → typed `unsupported`). Research
  kan pensionera EPMC-HTTP för första sidan; inte hävda full paged/filter-
  pensionering. `europe_pmc` förblir unapproved tills Research pin-bump.
- Evidence-gräns: committade `tests/fixtures/epmc_search.json` +
  `jats_sample.xml` är formatprover (PMID 28792448 / DOI 10.3390/ijerph14090941).
  Kontraktets `content_sha256` `847249…` är live 2026-12-02 fullTextXML (sökväg
  `out/epmc/…`, gitignorerad, inte i paketet). Live-tabellen ovan bär PMID
  29257100 / DOI 10.3390/ijerph14121600 — inte fixturens identitet. Se
  `python/tests/fixtures/epmc_fixtures_manifest.json`.
- `redistribution_allowed=false` är SWE:s tekniska gräns
  (`not_reviewed_discovery_only`), inte en CC BY-dom.
- Naiv rubrikdetektor för PDF-text är en heuristik, inte grundsanning.
- Subscribe: inte utövad i någon källa (ingen poller; host-paced re-drive återstår
  för Research-policylagret).

## Rättigheter (teknisk gräns, `not_reviewed_discovery_only`)

- **arXiv:** icke-exklusiv distributionslicens till arXiv
  (`http://arxiv.org/licenses/nonexclusive-distrib/1.0/`); innehållsåterbruk styrs
  av papperets egen licens. Endast små prover hämtas, inget omdistribuerat.
- **medRxiv:** ToS/FAQ — "terms selected by the author determine the parameters for
  reuse…" Vald artikel `cc_no` (all rights reserved); text används endast som
  experimentdata.
- **Europe PMC:** OA-subset; PMC5751017 CC BY (REST-`license` + JATS `<permissions>`,
  bevarade men inte VERIFIERADE).

## Återanvändning (SWE-main / Research)

Offentlig yta: `swe.usdi.sources.epmc` (tunn re-export av 568d35a `EpmcAdapter`;
ingen parallell adapter). `swe.usdi` förblir källneutral och importerar inte
`swe.usdi.sources`. Identitet: SWE `epmc` / `usdi.arxiv_pmc.epmc`; host mappar
`europe_pmc` / `europepmc.org` (`EPMC_IDENTITY`). Ingen ny SWE-kärnnod; frysta
SWD-SHA är oförändrade. `source_version_id="published"` är källans etikett;
host-dokumentversion är `sha256:<digest>` av den bundna entiteten
(`FetchedArtifact.content` för rå JATS, `NormalizedDocument.document` för
locators).

```python
from swe.usdi.sources.epmc import (
    EpmcAdapter, load_epmc_contract, EPMC_IDENTITY, register_source_matrix,
)
from swe.usdi.adapter import DiscoveryQuery, MappingByteTransport
from swe.usdi.span_projection import project_span

adapter = EpmcAdapter(out_dir=tmpdir, offline=True, transport=transport)
discovery = await adapter.discover(DiscoveryQuery(text="urban heat"))
fetched = await adapter.fetch(discovery.artifacts[0].artifact_id)
normalized = await adapter.normalize(fetched)
envelopes = [
    project_span(source_uri=f"epmc:{normalized.artifact_id}", span=item.span)
    for item in normalized.spans
]
contract = load_epmc_contract()  # aggregat-contract.json kan inte load_contract_file:as
registry = register_source_matrix()  # nycklar: epmc och usdi.arxiv_pmc.epmc
```

```bash
python -m swe.usdi.sources.epmc --out out/ --offline --pmcid PMC5751017
python -m swe.usdi.sources.arxiv_pmc --adapter epmc --out out/ --offline --query "urban heat"
```

`--offline` spärrar socket: cache-träff eller injicerad `ByteTransport`; cachemiss
är typed `offline_cache_miss`. Trust / `verification_claim` förblir `UNVERIFIED`.
Inga Research-domäntyper (`TextUnit`/`MediaUnit`) i SWE.

- `python3 -m swe.usdi.run_usdi_e2e --adapter epmc` fungerar **efter**
  `import swe.usdi.sources.epmc` (motorn importerar inte källor).
- Kontrakt: per-källdokument via `load_epmc_contract()` /
  `load_committed_contracts()`. Committat aggregat:
  `python/swe/usdi/sources/arxiv_pmc/contract.json`.
