# SVT Play VTT test fixtures

Deterministic offline fixtures for `tests/test_usdi_source_svt.py`, copied
**byte-identical** from the verified experiment track's preserved artifacts:

- `rapport_8DvvA9g.sv.vtt` — the raw WebVTT fetched live from
  `https://svt-vod-9d.akamaized.net/.../text/text-auto.vtt` on 2026-12-02
  (Rapport "Ikväll 19:30", `svtId=8DvvA9g`, 329 cues, 54 055 bytes).
  sha256 = `7554f04b3782ce3a0bc42013f96a3d177bc1be700d3ba23593c558adee55ea81`
  (matches the track contract's `artifact_sha256` exactly).
- `api_rapport_8DvvA9g.json` — the raw `https://api.svt.se/video/8DvvA9g`
  JSON response fetched in the same run (subtitleReferences,
  programVersionId `1415170-288A`, rights window, contentDuration 1504 s).

Origin: `worktrees/svt-play-vtt/expansive_discovery/workstreams/svt_play_vtt/out/`
(branch `exp-src/svt-play-vtt`), files
`raw_rapport_ikvall-19-30_8DvvA9g.sv.vtt` and `raw_api_rapport_8DvvA9g.json`.

Rights: SVT Play terms give no right to use the material outside SVT Play
(`redistribution_allowed=false`, `ai_training=no`). These fixtures are local
test data only — they exist to re-run the exact-provenance verification
deterministically and are not redistributed, published or used for training.
