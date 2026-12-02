# ADAPTER_SVT.md — SVT Play VTT adapter (`usdi/svt-play-vtt`)

SVT-källadaptern mot SWE:s USDI-söm (`swe.usdi.adapter.SourceAdapter`).
Branch: `usdi/svt-play-vtt` · Bas: SWE main `158db3d` + core `3c19b45`.
Status: `experiment_discovery_only` · Trust: `untrusted_discovery` ·
Claim: `discovery_hint` · Verification: `UNVERIFIED`.

## Vad som portades (attribution)

Portat med attribution från det verifierade experimentspåret
`worktrees/svt-play-vtt/expansive_discovery/workstreams/svt_play_vtt/`
(branch `exp-src/svt-play-vtt`, verifierat live 2026-12-02: Rapport
`8DvvA9g` 329/329 cues, Politikbyrån `Kz7vL6z` 187/187 cues, alla §5-exakta):

| Portad komponent | Källa i spåret | Destination |
|---|---|---|
| Polite stdlib-klient (IPv4-pin, per-origin-fördröjning ≥2 s, en försök per URL, budgetcap, robots-gate fail-closed, Content-Signal `ai-train=no`) | `svt_fetch.py` | `swe/usdi/sources/svt_play.py` `PoliteClient` |
| Typade blockers (`geo_403`/`http_429_rate_limited`/`http_5xx`/`robots_forbidden`/`content_type_not_vtt`/`not_webvtt`/…) + blocker-artefakt `edg.svt_play_vtt.blocker/v1`, `fabricated=false` | `svt_fetch.py`/`run_probe.py` | `SourceBlockedError(SourceBlocker(...))` + `write_blocker_artifact` |
| WebVTT-parser: stdlib positionell scan (exakta char-offsets, explicita per-cue-rejections, NOTE/STYLE-noter, `line_unit_bounds`) | `svt_core.py` tunna lager | `parse_webvtt` (verbatim-port) |
| Discovery-kedja: program-sida → URQL_DATA → `api.svt.se/video/{id}` → `subtitleReferences` | `contract.json`/`SVT_PLAY_VTT.md` (dokumenterad; URQL-kollektorn anpassad till dagens sidstruktur, se nedan) | `discover()` + `extract_urql_data`/`collect_episodes` |
| Normalisering: cue → SpanRef med char-offsets + `start_ms/end_ms` + hashar + dokument-span; `stable_transcript_sha256` (fetchtids-oberoende) | `svt_core.py` | `normalize()` (via `swe.usdi.span_projection`) |
| Kontrakt (capabilities/rights/version/subscribe/unsupported) | `contract.json`/`CONTRACT.md` | `python/swe/usdi/sources/svt_play/contract.json` (schema v2, byggd av `swe/usdi/sources/svt_play_contract.py`) |

**Beroendeval (dokumenterat):** spårets primärparser var vendored `webvtt-py`.
`python/pyproject.toml` dokumenterar att engine-paketet bara importerar
`jsonschema`+`pyyaml`; att lägga `webvtt-py` som dependency skulle bryta den
policyn. Adaptern återanvänder därför spårets **stdlib-scanner** (tunna
lagret — exakt den del som kompenserade webvtt-pys tysta cue-dropp) och
parsar tidsstämplar med engines egen stdlib-mekanik
`span_projection.timestamp_to_ms` (exakt `HH:MM:SS.mmm` → ms). Inga nya
beroenden; fail-closed "explicit rejection, aldrig tyst drop" bevarad.

## Testkommandon och resultat

```bash
cd python
UV_CACHE_DIR=/Users/erikfremred/research-swe-experiments/usdi-integration/.uv-cache \
  uv run --no-sync pytest -q tests/test_usdi_*.py
# -> 118 passed in 0.36s   (94 core + 24 svt, inga skips)
```

Offline och deterministiska: fixturerna `tests/fixtures/svt/rapport_8DvvA9g.sv.vtt`
+ `api_rapport_8DvvA9g.json` är **byte-identiska** kopior av spårets bevarade
artefakter (VTT-sha256 `7554f04b…` == spårkontraktets `artifact_sha256`).
`tests/test_usdi_source_svt.py` (24 tester) verifierar bl.a.:

- exakt paritet med spåret: 329 cues, första cue `chars:628-686`,
  `start_ms/end_ms` 5480/10280, cue-hash `df03ab1a…`, transcript-sha
  `b857acbb…`, 2234 text-unit-bounds;
- §5-regler 1–3 via `verify_document` mot bevarade bytes (330 spans exact);
- §5-regler 4–5 via `verify_unit_coverage` (linje-enheter i varje cue-span,
  union utan lucka/överlappning);
- fail-closed blockers: `geo_403`, `http_429`, `robots_forbidden`,
  `content_type_not_vtt`, `not_webvtt`, `decode_error`, `no_parseable_cues`,
  `no_subtitles`, `bad_url`, `budget_exceeded` — alla typade, exit 2,
  blocker-artefakt skriven, aldrig fabricerat;
- discovery-metadata (titel, `contentDuration`, rights-fönster,
  `geoBlockedSweden`, `programVersionId`) + version-signaler vid fetch
  (ETag/Last-Modified/programVersionId);
- URQL_DATA-extraktion (inkl. dagens JSON-i-sträng-struktur) och att inga
  video-URL:er någonsin begärs.

## E2E-resultat (live, 2026-12-02)

```bash
cd python
UV_CACHE_DIR=… uv run --no-sync python -m swe.usdi.sources.svt_play \
  --program rapport --out out --max-calls 8 --delay 2.0
# -> svt-play-vtt status=ok spans=60/60 calls=6  EXIT=0
```

Kördes via `swe.usdi.run_usdi_e2e` (`register_adapter("svt-play-vtt", …)` vid
import): capability-gate → discover → fetch → normalize → §5-verify →
`out/svt-play-vtt.metrics.json`.

- **Discovery:** program-sida `svtplay.se/rapport` → URQL_DATA →
  aktuellt avsnitt "Senaste – Ikväll 23:00" (`videoSvtId=KwqqzNn`) →
  `api.svt.se/video/KwqqzNn` → 1 `subtitleReference` (sv, caption-sdh).
- **Fetch:** WebVTT `text/vtt`, 9 792 bytes, anon (login_used=false);
  signaler: ETag, Last-Modified, `programVersionId=1415171-336A`.
- **Normalize + §5:** 59 cues → 60 spans (59 cue + 1 dokument),
  **60/60 verifierade** (artifact-hash mot bevarade bytes, re-slice == quote,
  sha256(quote) == text_hash), `verification_claim=UNVERIFIED`.
- **Metrics:** `elapsed_ms=10436`, **6 nätverksanrop** (robots ×2, programsida,
  video-API, CDN-robots, VTT), artig ≥2 s/origin, `cost_usd=0`.
- Bevarade bytes: `out/raw_api_KwqqzNn.json`, `out/raw_svt.KwqqzNn.sv.vtt`
  (lokala, ej commitade); kontraktet committas som
  `python/swe/usdi/sources/svt_play/contract.json` (schema v2, validerad via
  `source_contract`).

**Blocker-status (ärligt bokförd):** första live-försöket blockerades typat —
`edg.svt_play_vtt.blocker/v1:program_page_parse` (dagens URQL_DATA-struktur
saknade `videoSvtId` i den gamla formen) → blocker-artefakt
`out/blocker_unknown.json` + exit 2, ingen fabricerad data. Kollektorn
fixades (JSON-i-sträng-dekodning + `smartStart`/avsnittslista), offline-tester
utökades, och andra körningen gick grönt enligt ovan. Blockern sparas som
observerat bevis i `out/` och `contract.json.blockers`.

## Begränsningar

1. **Geo:** `geoBlockedSweden=false` i denna körning. Vid 403/geo-block:
   typad blocker + exit 2, inget VPN/proxy (samma som spåret).
2. **Rate limits:** inga publicerade; 429 → blocker, ingen retry-storm.
3. **ToS:** materialet får inte användas utanför SVT Play —
   `redistribution_allowed=false`, artefakter lokala, `ai_training=no`
   (robots Content-Signal). Fixturerna i `tests/fixtures/svt/` är lokala
   testdata (se README där).
4. **VTT saknar varaktighet** → `media_coverage` kräver API:ets
   `contentDuration`; VTT-only ger explicit null+not (spårbeteende bevarat i
   `unsupported`).
5. **Auto vs uppladdade undertexter** deklareras inte entydigt per fil —
   observerade fält sparas, ingen gissning.
6. **IPv6-vägen** på denna maskin är trasig (timeout) → klienten pinnar
   IPv4 (direktanslutning till källans egen IP, ingen bypass).
7. **n=1 program i denna live-körning** (spåret verifierade n=2) — inte ett
   skalnings-/fullständighetsresultat; 329-cue-fixturen återverifierar
   normaliseringen offline vid varje testkörning.
8. **Normalize-blockers och harnessen:** `run_usdi_e2e` fångar blockers i
   discover/fetch; en normalize-blocker fångas av spårets egen `main()`
   (samma typade blocker-artefakt + metrics, exit 2). Inga engine-ändringar.

## Reproduktion

```bash
cd python
UV_CACHE_DIR=/Users/erikfremred/research-swe-experiments/usdi-integration/.uv-cache uv run --no-sync pytest -q tests/test_usdi_*.py   # 118 passed
UV_CACHE_DIR=… uv run --no-sync python -m swe.usdi.sources.svt_play --program rapport --out out --max-calls 8 --delay 2.0
UV_CACHE_DIR=… uv run --no-sync python -m swe.usdi.sources.svt_play_contract --out out
```
