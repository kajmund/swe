# SVT Play VTT E2E artifacts

- `svt-play-vtt.metrics.json` — `usdi.e2e_metrics/v1` from the live run
  (2026-12-02, Rapport "Ikväll 23:00", `svt.KwqqzNn.sv`, 60/60 spans §5-exact).
- `contract.json` — schema-v2 source contract, built + validated by
  `python -m swe.usdi.sources.svt_play_contract --out out`; the canonical
  committed copy lives at `python/swe/usdi/sources/svt_play/contract.json`.
- `blocker_unknown.json` — the real, observed typed blocker from the first
  live attempt (`program_page_parse`; the URQL_DATA collector was then fixed
  and re-verified).  Kept as honest evidence; never fabricated.

`raw_api_*.json` / `raw_svt.*.vtt` are preserved SVT bytes and stay local
(gitignored): SVT Play terms give no right to use the material outside SVT
Play (`redistribution_allowed=false`, `ai_training=no`).
