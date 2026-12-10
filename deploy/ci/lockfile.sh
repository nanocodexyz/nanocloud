#!/usr/bin/env bash
set -euo pipefail
lock=${1:-Cargo.lock}
revs=$(grep -o 'git+https://github.com/nanocodexyz/nanocode?rev=[0-9a-f]*#[0-9a-f]*' "$lock" | sed 's/.*#//' | sort -u)
if [ "$(printf '%s\n' "$revs" | grep -c .)" -ne 1 ]; then
    echo "::error file=$lock::$lock must take nanocodexyz/nanocode at exactly one rev, found: $(echo $revs)"
    exit 1
fi
registry() {
    awk '
        /^\[\[package\]\]/ { if (source ~ /^"registry\+/) print name, version, checksum; name = version = source = checksum = "" }
        /^name = / { name = $3 }
        /^version = / { version = $3 }
        /^source = / { source = $3 }
        /^checksum = / { checksum = $3 }
        END { if (source ~ /^"registry\+/) print name, version, checksum }
    ' "$1" | tr -d '"' | sort -u
}
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
curl -fsSL --retry 3 "https://raw.githubusercontent.com/nanocodexyz/nanocode/$revs/Cargo.lock" -o "$work/upstream.lock"
registry "$lock" > "$work/ours"
registry "$work/upstream.lock" > "$work/upstream"
extra=$(comm -23 "$work/ours" "$work/upstream")
if [ -n "$extra" ]; then
    echo "::error file=$lock::registry packages not locked identically by nanocodexyz/nanocode at $revs:"
    echo "$extra"
    exit 1
fi
echo "lockfile: $(grep -c . "$work/ours") registry packages, all locked by nanocodexyz/nanocode at $revs"
