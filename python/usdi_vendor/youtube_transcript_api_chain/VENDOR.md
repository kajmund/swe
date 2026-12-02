# Vendored clients for the YouTube captions adapter (`python/usdi_vendor/youtube_transcript_api_chain`)

This directory is a **real, committed copy** of the runtime dependency chain
of the `youtube-transcript-api` client used by
`python/swe/usdi/sources/youtube_captions.py`. It replaces the previous
workspace-local symlink; the adapter's live fetch/listing path (`_ensure_vendor()`
puts this directory on `sys.path` lazily) now works in the merged state.

**Why it lives outside `python/swe`:** the engine boundary test
(`python/tests/test_swe_import_boundary.py`) scans every `*.py` under
`python/swe` and forbids `importlib`/`__import__`/`exec`/`eval` there. Several
vendored packages (requests, urllib3, certifi, charset-normalizer, defusedxml,
youtube-transcript-api's CLI) legitimately use `importlib`/`__import__`, so the
vendor chain is kept out of the engine package to keep that scan clean.

Copied from the verified YouTube captions track vendor directory:

    worktrees/youtube-captions/expansive_discovery/workstreams/youtube_captions/.vendor/

The module and all offline tests import **without** this directory (vendor
imports are lazy, inside the network seams only).

## Vendored packages (with license notices)

| Package | Version | License | License file |
|---|---|---|---|
| youtube-transcript-api | 1.2.5 | MIT | `youtube_transcript_api-1.2.5.dist-info/licenses/LICENSE` |
| requests | 2.34.2 | Apache-2.0 | `requests-2.34.2.dist-info/licenses/LICENSE` (+ `NOTICE`) |
| urllib3 | 2.8.0 | MIT | `urllib3-2.8.0.dist-info/licenses/LICENSE.txt` |
| idna | 3.20 | BSD-3-Clause | `idna-3.20.dist-info/licenses/LICENSE.md` |
| certifi | 2026.11.20 | MPL-2.0 | `certifi-2026.11.20.dist-info/licenses/LICENSE` |
| charset-normalizer | 3.5.3 | MIT | `charset_normalizer-3.5.3.dist-info/licenses/LICENSE` |
| defusedxml | 0.7.1 | PSF | `defusedxml-0.7.1.dist-info/LICENSE` |

The adapter imports `requests` (observing session) and `youtube_transcript_api`
directly; `urllib3`/`idna`/`certifi`/`charset_normalizer`/`defusedxml` are their
declared runtime dependencies (`youtube-transcript-api 1.2.5` declares
`Requires-Dist: requests, defusedxml`).

## Deliberately NOT vendored

- **yt-dlp** (`yt_dlp/`, `yt_dlp-*.dist-info`): the adapter never calls it.
  In this environment yt-dlp hung (>15 min, two attempts, trace
  `out/blocker_ytdlp_metadata.json` in the track worktree); metadata comes
  only via oEmbed (title + channel; license `undetermined`, duration `null`).
- **`bin/`, `share/`** (CLI entry points and shell completions): not needed by
  the adapter.

## Policy

- No `pyproject.toml` dependency change: vendoring, not external deps (held
  policy for all USDI adapters — see podcasts/arxiv `_vendor`).
- Engine boundary intact: the top-level `swe`/`swe.usdi` packages never import
  anything from here at import time.
