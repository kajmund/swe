# ADAPTER_PODCASTS — podd-RSS SourceAdapter (USDI podcasts-track)

Branch: `usdi/podcasts` · Bas: SWE main `158db3d` + core `3c19b45` inmergad ·
Spec: `USDI_SPEC_v2.md` (spårrad "Podd-RSS") · Kontrakt: `python/swe/usdi/sources/rss_podcast/contract.json`
(valideras mot schema v2 av `swe.usdi.source_contract`).

## Attribution (portad, ej nyskriven logik)

Adaptern portar det verifierade spåret
`expansive_discovery/workstreams/podcasts_transcripts/` (worktree
`podcasts-transcripts`, commit `a6f55e4`, read-only):

| Här | Portat från | Vad |
|---|---|---|
| `python/swe/usdi/sources/rss_podcast.py` | `pt_core.py` | feed/episod-identitet (`feed:guid:`/`feed:url:sha256[:32]`, `episode:guid:`), content_hash (fetchtids-oberoende), VTT/SRT/JSON-cue-parsning + normalisering, chapters-JSON (Podcastindex 1.2), typed blocker-mönster |
| samma | `pt_fetch.py` | artig urllib-klient (UA, 1 försök, timeout), IPv4-first-resolution (`asr_external/common.py:56-64`), robots-gate, feedparser-projektion |
| `python/swe/usdi/sources/_vendor/` | spårets `.vendor/` | feedparser 6.0.14 (BSD-2-Clause), feedparser_sgmllib 2.1.0 (PSF-2.0), webvtt-py 0.8.0 (MIT), pysrt 1.1.2 (GPLv3) — byte-identiska kopior; licenser i dist-info + `_vendor/README.md` |
| `python/tests/fixtures/podcast/` | spårets `out/raw/` | Podnews-feed (20 första `<item>` + originaltail, byte-identiskt prefix), Changelog-feed (15), Podnews-VTT (7174 B, hel), Changelog-chapters (hel); manifest med original-sha256 i `fixtures_manifest.json` |
| `python/swe/usdi/sources/asr_probe.py` | `asr_external/asr_external.py` + `ASR_EXTERNAL.md` §3–4 | whisper-1-opt-in-mönster (multipart lokalt, key aldrig i artefakt, verbose_json, temperature 0, language sv) |
| `python/swe/usdi/sources/out/` | spårets `out/` | bevarade bytes + metrics + ASR-utfall (live-E2E 2026-12-02, byte-identiska med spårets) |

Anpassningar till SWE-sömmen (dokumenterade i moduldokstringen): hash utan
`sha256:`-prefix (core `_SHA256_RE`), cues → `TimedSpan` (char-fönster +
`TimeRange`), vägranden → `SourceBlockedError` med `SourceBlocker`
(`fabricated=false`, ett artigt försök), JSON-transkript med sekund-float
konverteras till ms (spåret släppte sådana cues som invalid — en uttalad
fix-anpassning).

## Vad adaptern levererar

- `capabilities()`: `discovery, fetch, normalize` (harness-faser) +
  `feed.discovery, podcast.transcript, podcast.chapters, podcast.guid,
  podcast.enclosure, podcast.version`.
- **Explicit unsupported (rapporteras, aldrig syntes):** `podcast.license`
  (0/4 probade flöden bär taggen; rättighetsraden bevaras ordagrant, license
  projiceras null) och `asr_fallback` (ingen syntes; ASR är en separat
  opt-in-probe).
- `discover()`: feed → feedparser-projektion → `SourceArtifactRef` per
  timed-transcript (`text/vtt|srt|json`, aldrig `text/html`) och per
  `podcast:chapters`; versionssignaler (feed-`updated`; etag registreras,
  aldrig ensam version); avsnitt utan guid vägras; `version_source` =
  `feed_updated` eller `content_hash_fallback`.
- `fetch()`: robots-gate → ett artigt GET → bevarade bytes (raw-dir) +
  `FetchedArtifact` med etag/feed-updated-signaler. HTTP-fel, nätverksfel,
  robots-nekande → typed blocker (`edg.podcast.blocker/v1:<kod>`, exit 2).
- `normalize()`: cues/kapitel → `NormalizedDocument` via `span_projection`
  (exakta tidskoder, char-offsets i hela dokumentet, `text_hash`, §5-verifierbar).

## Testkommandon + resultat (python/, Python 3.13.6, uv-venv)

```bash
cd python
UV_CACHE_DIR=/Users/erikfremred/research-swe-experiments/usdi-integration/.uv-cache uv run --no-sync pytest -q tests/test_usdi_*.py
# -> 147 passed in ~1.4s  (94 core + 53 podcasts-track; inga skips)

UV_CACHE_DIR=... uv run --no-sync pytest -q tests/test_swe_import_boundary.py
# -> 21 passed  (engine-gränsen skannar python/swe rekursivt; _vendor klarar den)

UV_CACHE_DIR=... uv run --no-sync pytest -q
# -> 341 passed, 8 failed, 55 skipped
#    De 8 felen är test_swe_ready_map.py, samtliga miljörelaterade
#    (ModuleNotFoundError: swe_native — PyO3-extensionen är inte byggd i
#    worktreen), identiskt med core-README:ns not; inget nytt fel från detta spår.
```

## E2E (live, 1 riktigt flöde)

```
python -m swe.usdi.sources.rss_podcast --feed https://podnews.net/rss \
  --out swe/usdi/sources/out --raw-dir swe/usdi/sources/out
```

- Podnews Daily, 2026-12-02: discovery → 151 avsnitt → 150 transcript-artefakter
  (1 avsnitt utan tagg rapporterat explicit) → fetch 1 VTT (7174 B) →
  normalize 95 cues / 4124 tecken / 95 spans → §5: **95/95 exakta**,
  artifact-hash matchar bevarade bytes → metrics `status=ok`, **exit 0**.
- **3 nätverksanrop** (feed + robots.txt + 1 VTT) — ≤8, artig klient, inga retries.
- Bevarade bytes är **byte-identiska** med spårets fixture: feed
  `1433ab9c…` (2 331 183 B), VTT `7aa9361d…` — cross-verifiering av spåret.
- Utfall: `swe/usdi/sources/out/rss_podcast.metrics.json` +
  `out/raw/{feed_https_podnews_net_rss.xml, https_podnews_net_audio_podnews261202_mp3_vtt}`.

## ASR-opt-in (BETALT, <$5 ägargodkänt)

- `contract.json` dokumenterar `rights.asr_opt_in` (schema-v2-const
  `enabled=false`), scope och `documented_in`; referensrad whisper-1 i `cost`.
- `python/swe/usdi/sources/asr_probe.py`: EN `whisper-1`-transkription av
  `sv-rodeby` (sv, 147.758 s ≤ 4 min, CC BY-SA 3.0, manifest-sha256-gate före
  betalt anrop), kräver `OPENAI_API_KEY` **och** `--execute`; key läses endast
  ur miljön och skrivs aldrig till artefakt.
- **Utfall 2026-12-02:** `OPENAI_API_KEY` saknas i miljön →
  `out/asr_probe.json` = typed blocker
  `edg.podcast.asr_blocker/v1:no_openai_api_key`, `executed=false`,
  `fabricated=false`, exit 2. **Inget betalt anrop utfört, kostnad $0**;
  listpris för den vägrade anropet noterat (~$0.0148), faktiskt = null (API:et
  returnerar inget fakturabelopp). Vid nyckel: omkör
  `python -m swe.usdi.sources.asr_probe --out swe/usdi/sources/out --execute`.

## Begränsningar (ärliga)

- Endast **timed** transcript-artefakter (VTT/SRT/JSON); `text/html`-sidor
  räknas unsupported per flöde. SR-flöden (svenska) saknar transcript-taggar →
  coverage-gap dokumenterad, ingen syntes.
- Sista kapitlet utan `endTime` och utan efterföljare vägras
  (`chapters_missing_end`) — aldrig approximerat.
- Version: feed-`updated` föredras, annars content-hash-fallback; `fetched_at`
  ingår aldrig i hashen; etag registreras men är aldrig ensam version.
- Subscribe deklareras som capability men är **ej utövad** i detta slice
  (mekanism = befintlig host-paced SWE-re-drive; policy = Research).
- `rights_status=not_reviewed_discovery_only`: rights är en teknisk gräns, ej
  juridisk bedömning; transkript är lokala experimentdata, ingen återpublicering.
- Inga betalda anrop i adapterkoden; inga engine-filer utanför
  `python/swe/usdi/` rörda.
