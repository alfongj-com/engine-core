#!/bin/sh
# Shared entry point for just and the original benchmark:eoa package script.
set -eu
chain="${1:-evm}"
if [ "$#" -gt 0 ]; then shift; fi
# Use the same closed-loop settings as the fixed-work comparisons.
if [ "${1:-}" = --batch ]; then
  set -- --members 1 2 4 8 --drain-seconds 480 "$@"
  if [ "$chain" != evm ]; then
    set -- --workers 256 --poll-seconds 5 --status-batch-ms 25 "$@"
  fi
else
  set -- --rate-per-member 25 "$@"
fi
dir="$(mktemp -d "${TMPDIR:-/tmp}/engine-benchmark.XXXXXXXX")"
printf 'Benchmark report will be written to %s/report.json\n' "$dir"
exec python3 "$(dirname "$0")/../pool_benchmark.py" \
  "$@" --chain "$chain" --report "$dir/report.json"
