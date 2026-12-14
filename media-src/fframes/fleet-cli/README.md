# fleet-cli

Terminal scene for `docs/media/fleet-cli-team-bc.gif`: three acts of
`scripts/fleet_status.py` — team-b by tag, team-c (failed), then the bare
command for all teams. Output lines are recreated from captured runs in
`src/lib.rs` (`OUT1`–`OUT3`).

Build and render from the repo root with `make media` (see
[media-src/README.md](../../README.md) for requirements). Local checks (run in this
directory):

```bash
cargo build --release
LD_LIBRARY_PATH=<x264-libdir> ./target/release/fleet-cli inspect
LD_LIBRARY_PATH=<x264-libdir> ./target/release/fleet-cli strip -n 12
LD_LIBRARY_PATH=<x264-libdir> ./target/release/fleet-cli preview  # realtime player
```
