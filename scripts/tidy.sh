#!/usr/bin/env bash
set -euo pipefail

REPO="$(cd "$(dirname "$0")/.." && pwd)"
CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-/var/tmp/nf-builds/nanocloud}"
SIM="$CARGO_TARGET_DIR/release/nanocloud-sim"
export CARGO_TARGET_DIR SHIPPY_REMOTE_BUILD=0

fail() { echo "tidy: FAIL: $*" >&2; exit 1; }
pass() { echo "tidy: ok: $*"; }

cd "$REPO"

registry_count=$(grep -c 'registry+' Cargo.lock 2>/dev/null || true)
[ "$registry_count" -eq 0 ] || fail "Cargo.lock has $registry_count registry+ sources (must be 0)"
pass "Cargo.lock has 0 registry+ sources"

for f in crates/nanocloud/src/*.rs crates/nanocloud-sim/src/*.rs; do
    [ -f "$f" ] || continue

    count=$(grep -cE '^[[:space:]]*//' "$f" 2>/dev/null || true)
    [ "$count" -eq 0 ] || fail "$f has $count comment lines (must be 0)"

    count=$(grep -cE '#\[(cfg\(test\)|test)\]' "$f" 2>/dev/null || true)
    [ "$count" -eq 0 ] || fail "$f has $count #[test] items (must be 0)"

    count=$(grep -cF '.unwrap()' "$f" 2>/dev/null || true)
    [ "$count" -eq 0 ] || fail "$f has $count .unwrap() calls (must be 0)"

    count=$(grep -cE 'HashMap|HashSet' "$f" 2>/dev/null || true)
    [ "$count" -eq 0 ] || fail "$f uses HashMap or HashSet (must use BTreeMap/BTreeSet)"

    count=$(grep -cE '\b(Mutex|RwLock|Condvar)\b' "$f" 2>/dev/null || true)
    [ "$count" -eq 0 ] || fail "$f uses Mutex/RwLock/Condvar (must use lock-free nanocode-sync)"
done
pass "source files: 0 comments, 0 unwrap, 0 HashMap, 0 Mutex"

cargo fmt --all --check || fail "cargo fmt --all --check failed"
pass "cargo fmt --all --check"

cargo clippy --locked --release --all-targets -- -D warnings || fail "cargo clippy failed"
pass "cargo clippy --locked --release --all-targets -- -D warnings"

cargo build --locked --release || fail "cargo build --locked --release failed"
pass "cargo build --locked --release"

if [ -x "$SIM" ]; then
    "$SIM" || fail "nanocloud-sim normal run failed"
    pass "nanocloud-sim normal run (2000 seeds x 128 steps)"

    for canary in gap_accepted rows_counted body_oversized alloc_hot; do
        if "$SIM" --canary "$canary" 2>/dev/null; then
            fail "canary $canary did not panic (exit 0 is wrong)"
        fi
        pass "canary $canary caught (exit non-zero)"
    done
else
    echo "tidy: skip sim canaries (binary not found at $SIM; run cargo build first)"
fi

echo "tidy: all checks passed"
