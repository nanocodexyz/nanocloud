#!/usr/bin/env bash
set -euo pipefail
lock=${1:-Cargo.lock}
revs=$(grep -o 'git+https://github.com/nanocodexyz/nanocode?rev=[0-9a-f]*#[0-9a-f]*' "$lock" | sed 's/.*#//' | sort -u)
if [ "$(printf '%s\n' "$revs" | grep -c .)" -ne 1 ]; then
    echo "::error file=$lock::$lock must take nanocodexyz/nanocode at exactly one rev, found: $(echo $revs)"
    exit 1
fi
registry=$(awk '
    /^\[\[package\]\]/ { if (source ~ /^"registry\+/) print name, version; name = version = source = "" }
    /^name = / { name = $3 }
    /^version = / { version = $3 }
    /^source = / { source = $3 }
    END { if (source ~ /^"registry\+/) print name, version }
' "$lock" | tr -d '"' | sort -u)
if [ -n "$registry" ]; then
    echo "::error file=$lock::$lock must have no registry packages, found $(printf '%s\n' "$registry" | grep -c .):"
    echo "$registry"
    exit 1
fi
echo "lockfile: no registry packages, nanocodexyz/nanocode at $revs"
