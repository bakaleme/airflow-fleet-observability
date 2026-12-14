# team-demo

Five-shot Maple walkthrough for `docs/media/team-demo.gif` (scenes
`Traces`, `TraceDetail`, `Failure`, `Logs`, `Services` in `src/lib.rs`),
rendered over the screenshots in `docs/screenshots/` (copied into
`media/` as snake_case `team_*.png` at render time by
`scripts/render-media.sh`).

Build and render from the repo root with `make media` (see
[media-src/README.md](../../README.md) for requirements). Local checks (run in this
directory):

```bash
cargo build --release
LD_LIBRARY_PATH=<x264-libdir> ./target/release/team-demo inspect
LD_LIBRARY_PATH=<x264-libdir> ./target/release/team-demo strip -n 12
LD_LIBRARY_PATH=<x264-libdir> ./target/release/team-demo preview  # realtime player
```
