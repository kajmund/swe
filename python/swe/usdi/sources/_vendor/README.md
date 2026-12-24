# _vendor — workspace-local parsers (podcasts + arXiv/medRxiv/Europe PMC)

The podcasts track adapter (`swe.usdi.sources.rss_podcast`) parses RSS 2.0 /
Podcasting 2.0 feeds and timed transcript artifacts. The arXiv/medRxiv/Europe
PMC track (`swe.usdi.sources.arxiv_pmc`) reuses vendored `feedparser` for Atom
and RSS, and vendored `pypdf` for arXiv PDF text. The engine package's
declared dependencies stay `jsonschema` + `pyyaml` (see `python/pyproject.toml`),
so the tracks vendor parser libraries here, the same way the experiment
tracks vendor under `.vendor` (see
`expansive_discovery/workstreams/podcasts_transcripts/.vendor`,
worktree `podcasts-transcripts`).

Copied byte-for-byte from that verified trace vendor directory on 2026-12-02
(machine-readable origin: `python/tests/fixtures/podcast/fixtures_manifest.json`
covers the fixtures; these packages are the trace's exact copies, pycache
removed):

| package | version | license | used for |
|---|---|---|---|
| `feedparser` | 6.0.14 | BSD-2-Clause | RSS/Atom + `podcast:*` namespace parsing |
| `feedparser_sgmllib` | 2.1.0 | PSF-2.0 | feedparser HTML fallback (sgmllib, dropped from stdlib in Python 3.13) |
| `webvtt` | 0.8.0 | MIT | WebVTT cue segmentation/timing (`webvtt.WebVTT.from_string`) |
| `pysrt` | 1.1.2 | GPLv3 | SubRip (SRT) cue segmentation/timing |
| `pypdf` | 6.10.2 | BSD-3-Clause | arXiv PDF text extraction (`arxiv_pmc_normalize.pdf_extract_text`) |

License texts ship in each `*.dist-info/` where the wheel includes them
(MIT in `webvtt_py-0.8.0.dist-info/licenses/`); pysrt's wheel does not, so the
canonical GPLv3 text is stored as `licenses/pysrt-LICENSE-gpl3.txt`
(downloaded 2026-12-03 from https://www.gnu.org/licenses/gpl-3.0.txt).

Deliberately **not** vendored: `chardet` (feedparser imports it optionally;
its own `importlib` usage would trip `test_swe_import_boundary.py`, and all
feed fixtures are UTF-8, so charset detection falls back cleanly), and the
mypyc `.so` binary (cpython-310, not loadable on the 3.12+ engine Python).

`rss_podcast.py` inserts this directory into `sys.path` at import time and
raises a typed blocker (`edg.podcast.blocker/v1:missing_<lib>`) when a library
is absent — it never falls back to a weaker parser silently.
