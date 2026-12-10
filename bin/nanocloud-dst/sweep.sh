#!/usr/bin/env bash
set -euo pipefail
from=${1:-0}
to=${2:-10000}
jobs=${JOBS:-$(nproc)}
chunk=${CHUNK:-100}
root=$(cd "$(dirname "$0")/../.." && pwd)
sim=${NANOCLOUD_DST:-$root/target/release/nanocloud-dst}
if [ -z "${NANOCLOUD_DST:-}" ]; then
    (cd "$root" && cargo build --locked --release -p nanocloud-dst >&2)
fi
export count=$((to - from))
out=$(mktemp -d)
trap 'rm -rf "$out"' EXIT
seq "$from" "$chunk" "$((to - 1))" |
    xargs -P "$jobs" -I{} sh -c 'end=$(( {} + '"$chunk"' )); [ "$end" -gt '"$to"' ] && end='"$to"'; "$0" --seeds {}..$end ${TWICE:+--twice} > "$1/{}.out" || true' "$sim" "$out"
cat "$out"/*.out | grep -E '^FAIL' || true
cat "$out"/*.out | awk -v range="$from..$to" '
    /^NOTE/ { notes++ }
    /^RESULT/ { for (i = 2; i <= NF; i++) { split($i, kv, "="); total[kv[1]] += kv[2] } }
    END {
        printf "SWEEP seeds=%s passed=%d failed=%d noted=%d notes=%d\n", range, total["passed"], total["failed"], total["noted"], notes
        exit !(total["failed"] == 0 && total["passed"] == ENVIRON["count"])
    }'
