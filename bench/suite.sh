#!/usr/bin/env bash
# Runs the standard scenarios against one checkout's src dir.
#   bench/suite.sh [src-dir] [label] > results.jsonl
set -euo pipefail
cd "$(dirname "$0")/.."
SRC="${1:-src}"
LABEL="${2:-$(git rev-parse --short HEAD)}"
run() { npx tsx bench/run.ts "$@" --src "$SRC" --label "$LABEL" || echo "{\"failed\":\"$*\"}"; }

run enqueue --seconds 5 --in-flight 32
run drain --jobs 50000 --kinds 1
run drain --jobs 50000 --kinds 4
run drain --jobs 20000 --kinds 1 --backlog 200000
run drain --jobs 20000 --kinds 1 --handler-ms 5 --concurrency 100
run latency --rate 500 --seconds 10
run latency --rate 2000 --seconds 10
run idle --procs 4 --kinds 4 --workers-per-proc 4 --seconds 10
