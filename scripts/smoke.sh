#!/usr/bin/env bash
# CLI smoke checks for the BloodCache binary (one-shot engine commands + benchmark).
set -euo pipefail
bin="${1:-./app}"
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT
"$bin" info | grep -q "bloodcache"
out="$("$bin" exec SET demo 1 --data "$tmp")"
[ "$out" = "OK" ] || { echo "unexpected SET reply: $out" >&2; exit 1; }
val="$("$bin" exec GET demo --data "$tmp")"
[ "$val" = "1" ] || { echo "unexpected GET reply: $val" >&2; exit 1; }
"$bin" bench 20000 | grep -q '"ops_per_s"'
echo "CLI smoke checks passed"
