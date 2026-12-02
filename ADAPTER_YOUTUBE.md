# ADAPTER_YOUTUBE — USDI YouTube captions track adapter (SWE worktree `usdi/youtube`)

Branch `usdi/youtube` · base SWE main `158db3d` + USDI core `3c19b45` (merged).
Spec: `USDI_SPEC_v2.md` §2–§5, §8–§9 · schema `usdi_source_contract.schema_v2.json`.
Status: `experiment_discovery_only` · trust `untrusted_discovery` · claim role
`discovery_hint` · verification `UNVERIFIED`. Never SUPPORTED_BY or VERIFIED.

## Attribution (krav enligt spårpolicyn)

Adaptern `python/swe/usdi/sources/youtube_captions.py` är **porterad med
attribution** från det verifierade YouTube-captions-spåret
`worktrees/youtube-captions/expansive_discovery/workstreams/youtube_captions/`
(medlem YouTube Transcript, EDG, 2026-12-01/02):

| Portad del | Ursprung |
|---|---|
| deterministisk kanonisering (video-id/URL, språk, track-val, cue `start_ms`/`end_ms`, char-offsets, coverage `full`/`partial`/`rejected`, fetchtids-oberoende `transcript_sha256`) | `yt_core.py` |
| artiga publika klienter, en-försökspolicy, typed blocker med numerisk HTTP-status när observerbar, `_ObservingSession` | `yt_fetch.py`, `live_probe.py` |
| cue → MediaUnit/TextUnit-projektion, §5-regler 1–5 kontrollerade före utskrift | `yt_normalize.py` |
| capability/rights/cost-innehåll omskrivet i schema-v2-vokabulär (frysta trust-labels, Data API v3-listpris dokumenterad-ej-anropad) | `yt_contract.py`, `CONTRACT.md` |

25-kontraktets invarianttester portas **inte** verbatim; i stället finns täta
deterministiska tester för adaptern (`tests/test_usdi_source_youtube.py`), med
den syntetiska 3-cue-fixturen (märkt "fixture, not a YouTube capture") och
frysta ground-truth-hashar. Fixturerna är ur spårets `out/` + `normalize_fixture.py`.

## Levererade filer

| Fil | Roll |
|---|---|
| `python/swe/usdi/sources/__init__.py` | kanoniskt track-lager-paket (minimal docstring, inga imports — identisk på alla fyra adapterbrancher) |
| `python/swe/usdi/sources/youtube_captions.py` | `YouTubeCaptionsAdapter` (SourceAdapter), kontraktsbyggare (schema v2), CLI-wrapper |
| `python/usdi_vendor/youtube_transcript_api_chain/` | vendored `youtube-transcript-api` 1.2.5 + runtime-beroenden (requests/urllib3/idna/certifi/charset-normalizer/defusedxml), committade utanför `python/swe` (engine-boundary-skanningen förbjuder importlib i swe) — se `VENDOR.md` |
| `python/tests/test_usdi_source_youtube.py` | 56 offline-tester (deterministiska, inga skips, ingen nätverks-I/O) |
| `python/swe/usdi/sources/youtube_captions/contract.json` | schema-v2-kontrakt, genererat av adaptern och validerat av `source_contract` (committat) |
| `python/.gitignore` | `/out/` — e2e-runtimeartefakter (metrics/normalized/bevarade bytes) förblir lokala, ej commitade |

## Klientbibliotek

`youtube-transcript-api` 1.2.5 (listing + caption-fetch, MIT) är vendored som
en **riktig committad kopia** under `python/usdi_vendor/youtube_transcript_api_chain/`
— utanför `python/swe`, eftersom `test_swe_import_boundary.py` skannar alla
`*.py` i engine-paketet och förbjuder importlib/`__import__`/exec/eval där —
tillsammans med dess runtime-beroenden `requests` (Apache-2.0), `urllib3`
(MIT), `idna` (BSD-3-Clause), `certifi` (MPL-2.0), `charset-normalizer`
(MIT) och `defusedxml` (PSF) — var och en med sin licenstext i respektive
`dist-info/`. Licensnotiser: `python/usdi_vendor/youtube_transcript_api_chain/VENDOR.md`.
Importen är lazy (endast i nätverksfälten); modulen och alla offline-tester
importerar utan vendor-katalogen.
`yt-dlp` är **medvetet inte vendored** och anropas aldrig av adaptern: det
hängde i denna miljö (spåret `out/blocker_ytdlp_metadata.json`, två försök,
>15 min) — metadata tas enbart via oEmbed (titel+kanal; licens `undetermined`,
duration `null`). Inga betalda anrop; `pyproject.toml` orört.

## Adapterkontrakt (fail-closed)

- `capabilities()`: `discovery`, `fetch`, `normalize`, `caption_listing`,
  `caption_fetch`, `cue_media_units`, `text_unit_projection`, `hashing`,
  `coverage`, `metadata_oembed_limited`, `transcript_hash_fetch_time_independent`.
- Explicit unsupported (aldrig tyst, aldrig syntes): `asr_fallback` (alltid
  false — inga captions = `rejected`), `license_determination` (oEmbed saknar
  licensfält → `undetermined`), `duration_metadata`, `subscribe` (publika
  timedtext-klienter exponerar inga versionssignaler), IP-throttling-känslighet.
- Blockad (IpBlocked/HTTP 429/403): **en** försök, typed
  `SourceBlockedError` med `SourceBlocker` (numerisk HTTP-status när observerbar,
  `fabricated=false`, `attempts=[1]`) → harness exit 2, inga retry-loopar,
  proxys, cookies eller innertube-scrapes.
- `transcript_sha256` = sha256 över kanonisk innehålls-JSON
  (`video_id`, `language_code`, `is_generated`, cues `{start_ms,end_ms,text}`);
  `retrieved_at`/`fetched_at`/etag ingår aldrig. Ommatchas och verifieras vid
  normalize (brott ⇒ `SourceAdapterError`, inget skrivs).
- §5: `normalize` projicerar 1 helspann + 1 MediaUnit-spann per cue
  (cue-text, ms-tid) + 1 TextUnit-spann per cue (tiling med radbyten, union
  täcker spannet exakt), verifierar regler 1–3 via `verify_document` och
  regler 4–5 via `verify_unit_coverage` före utskrift.
- Nätverksbudget per E2E: ≤5 HTTP-anrop (1 listing, 1 caption-fetch,
  1 oEmbed) — räknas i `observed.network_requests`.

## Testkommandon och resultat

Kördes i `python/` med projekt-venv (Python 3.13.6):

```bash
cd python
export UV_CACHE_DIR=/Users/erikfremred/research-swe-experiments/usdi-integration/.uv-cache

# 1. Ny adaptertestsvit (offline, deterministisk, inga skips)
uv run --no-sync pytest -q tests/test_usdi_source_youtube.py
# -> 56 passed

# 2. Hela USDI-sviten (core 94 + adapter 56)
uv run --no-sync pytest -q tests/test_usdi_*.py
# -> 150 passed

# 3. Boundary-suiter som denna ändring inte får bryta
uv run --no-sync pytest -q tests/test_swe_graph_boundary.py tests/test_swe_graph_operation.py \
  tests/test_swe_import_boundary.py
# -> 50 passed

# 4. Full python-svit
uv run --no-sync pytest -q
# -> 8 failed, 344 passed, 55 skipped
#    Alla 8 failure i tests/test_swe_ready_map.py, miljömässiga
#    (ModuleNotFoundError: swe_native — PyO3-extensionen är inte byggd i
#    denna worktree), identiskt med README_USDI_CORE.md-baslinjen.
#    Alla nya/ändrade tester är gröna.
```

## E2E (live, en publik video)

```bash
cd python
uv run --no-sync python -m swe.usdi.sources.youtube_captions \
  --video ipVxxxqwBQw --language en --out out/e2e
```

**Livekörning 2026-12-02 (denna worktree): status ok, exit 0.**

- discovery: 48 caption-tracks listade, vald track `en`/manual (exakt match)
- fetch: 123 cues, 8 767 tecken, coverage `full`, `artifact_sha256 21ac935c…`,
  metadata via oEmbed (titel+kanal; licens `undetermined`, duration `null`)
- normalize: 123 MediaUnit-spann + 123 TextUnit-spann + 1 helspann = 247
  spann, **247/247 §5-verifierade**, envelope-projektion 247,
  `verification_claim=UNVERIFIED`
- `transcript_sha256 2bdcbcdda96976d3fd1612ac770949428dd21e1aa6801dddc6bc817505a86a2a`
  — **byte-identiskt** med spårets live-prob (`out/transcript.json`,
  2026-12-02): oberoende korsvalidering av den portade kanoniseringen.
- nätverksanrop: 4 (≤5), wall totalt 288 s (listing långsam i miljön, som
  spåret observerade); inga retry-loopar, inga betalda anrop.
- `contract.json` committat som
  `python/swe/usdi/sources/youtube_captions/contract.json` (validerat mot
  schema v2; MediaUnit/TextUnit-raderna utelämnade enligt
  ingen-återdistribution-regeln och ersatta av en rights-not; radernas
  schemaformer testas offline med den märkta fixturen).

## Bevarade bytes (F8-notis)

Den kanoniska live-fetchartefakten är bevarad **lokalt** (untracked, ej
committad p.g.a. ingen-återdistribution) som `python/out/transcript.json`:

- storlek: 79 770 bytes · `sha256 = 456d36974f9ce783c11a870e3973a218665797c3c97b006c6ec3c9ed21241de9`
- 123 cues, 2026-12-02, video `ipVxxxqwBQw`; byte-identisk med spårets
  live-prob; `transcript_sha256`-kedjan (ovan) rekomputeras ur dessa bytes.
- Den **råa 67 386 B**-httpartefakten (`artifact_sha256 21ac935c…`) fanns
  inte bevarad någonstans i trädet och är därför inte oberoende
  re-verifierbar post hoc; `artifact_hash_matches_bytes=true` i kontraktet
  är en självkontroll från körningen, ej en bevarad-bytes-kontroll.
- PR:n bär bara fixturer; `python/out/` rörs inte i git (ignorerat via
  `python/.gitignore`).

Vid blockad (IpBlocked/429): typed blocker-artefakt
`out/e2e/youtube_captions.blocker.json` med numerisk HTTP-status när
observerbar + exit 2 — blockaden är ett giltigt resultat, aldrig fabricerat.

Artifakter (workspace-lokala, ej commitade):
`out/e2e/youtube_captions.metrics.json`, `out/e2e/contract.json`,
`out/e2e/normalized.json` (vid ok) resp.
`out/e2e/youtube_captions.blocker.json` (vid blockad; fullständig rå-feltext).

## Kostnad / Data API v3

`incurred_usd=0` (inga betalda anrop). Officiellt listpris dokumenterat som
referensrader med `executed=false` i `contract.json`: Data API v3
`captions.download` USD 0.00 (kvot 50 enheter), `captions.list` 50 enheter,
10 000 enheter/dag standard; `captions.download` kräver OAuth. Källa:
https://developers.google.com/youtube/v3/guides/implementation/captions

## Rights (teknisk gräns, ej juridisk bedömning)

Standardlicens: ingen heltranskripts-återdistribution — artefakter förblir
lokala (live-`normalized.json`/transcript commitas inte; endast det
enhets-fria `contract.json` commitas, som
`python/swe/usdi/sources/youtube_captions/contract.json`). Korta citat med
attribution är enda tillåtna externa användningen. CC-video: caption-texten
ärver videons CC-licens (kontrolleras per video). Detta spår fastställer inte
licensen för `ipVxxxqwBQw` (`license=undetermined`).
