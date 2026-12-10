# nanocloud

- Rust 1.97, edition 2024, one binary in `crates/nanocloud` (`migrate`, `serve`, `hand`, `drive`).
- Build like nanocode: no comments, no doc comments, no tests in the crate; asserts for invariants, typed errors, bounded named constants, buffers allocated up front, lock-free state from `nanocode-sync`.
- Dependencies come only from `nanocodexyz/nanocode` at one pinned rev, with `[patch.crates-io]` pointing the rest there. A registry package in `Cargo.lock` must be one nanocode's own `Cargo.lock` at that rev locks with the same version and checksum (`deploy/ci/lockfile.sh`).
- CI (`.github/workflows/ci.yml`) runs every check on each push to master and each pull request; run them locally before pushing straight to master, and keep CI green. Checks: `deploy/ci/lockfile.sh`, `cargo fmt --all --check`, `cargo clippy --locked --release --all-targets -- -D warnings`, `cargo build --locked --release`, `helm lint charts/nanocloud` (also with `--set hands.mode=kata` and with `--set platform.enabled=true`), `deploy/kind/e2e.sh sandboxless`, `deploy/kind/e2e.sh kata` and `bin/nanocloud-dst/sweep.sh 0 10000`. `scripts/tidy.sh` runs the Rust checks and the sweep in one go.
- `bin/nanocloud-dst` runs the replica code under a seeded deterministic scheduler: a new replica guarantee comes with an invariant there and a mutation in `bin/nanocloud-dst/mutations.sh` that a seed catches.
- Durability changes need a drill: run `nanocloud drive` with a hard kill and a SIGTERM and report acked, lost, duplicates, gaps, ops/s, p99 and max stall measured on the current head.
- `parts` is fixed per database. Kata hand manifests mirror Pyramid's hand pods; keep them in step.
- Set `SHIPPY_REMOTE_BUILD=0` for local builds.
