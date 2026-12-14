# Media sources

The stills in `docs/screenshots/` are captured from the running demo
(start the demo first — [DEMO.md](../docs/DEMO.md) — then `make verify`
for the success runs and the `fail=true` path in
[DEMO.md Step 6](../docs/DEMO.md#failure-path-platform_smoke-with-failtrue-then-recover)
for the failed one). `team-demo.gif` is rendered over those screenshots;
`fleet-cli-team-bc.gif` is a recreated terminal scene whose output lines
live in its `src/lib.rs`.

Regenerate both GIFs from the repo root:

```bash
make media
```

| Project | Output | Content |
|---|---|---|
| [fframes/team-demo](fframes/team-demo/README.md) | `docs/media/team-demo.gif` | Walkthrough over `docs/screenshots/` (copied into `media-src/fframes/team-demo/media/` as snake_case `team_*.png` at render time) |
| [fframes/fleet-cli](fframes/fleet-cli/README.md) | `docs/media/fleet-cli-team-bc.gif` | Terminal: team-b filtered by tag, team-c with `platform_smoke` failed, then all teams with no flags (summary only; DAG matrix omitted) |
| — (browser capture) | `docs/screenshots/team-*.png` (1256×493) | Maple dashboard at <http://localhost:4318>: traces, trace detail, failed trace, services, logs — captured after `make verify` plus the DEMO Step 6 `fail=true`/recovery exercise |

How it works (steps in `scripts/render-media.sh`):
screenshots are cleaned and copied into the team-demo project, each
project is built with Cargo, checked with `inspect --fail-on error`,
rendered to a temporary MP4, and converted with ffmpeg palettegen to a
palette GIF (team-demo 15 fps, 128 colors, at 960×480; fleet-cli 20 fps, 256 colors, at 960×256).
Check the first frame of every GIF after rendering — it is fully
composed. To update data, edit scene text in `src/lib.rs` or the
screenshots, then `make media`.

Requirements and the fframes#192 workaround: see the header of
[`scripts/render-media.sh`](../scripts/render-media.sh).

Fonts in the project media contents: Geist in `media-src/fframes/team-demo/media/` and
Geist Mono in `media-src/fframes/fleet-cli/media/` (both SIL Open Font License 1.1,
Vercel Geist project, credited per project). Theme tokens (warm-gray/amber)
follow the dark palette in Maple's
[DESIGN.md](https://github.com/MapleTechLabs/maple/blob/main/DESIGN.md).
