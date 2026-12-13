#!/bin/sh
# Shared entry point for just and the original benchmark:eoa package script.
set -eu
chain="${1:-evm}"
if [ "$#" -gt 0 ]; then shift; fi
dir="$(mktemp -d "${TMPDIR:-/tmp}/engine-benchmark.XXXXXXXX")"
printf 'Benchmark report will be written to %s/report.json\n' "$dir"
exec python3 "$(dirname "$0")/../pool_benchmark.py" \
  --rate-per-member 25 "$@" --chain "$chain" --report "$dir/report.json"
