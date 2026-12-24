#!/usr/bin/env bash
# Reproducible benchmark harness (A7). See docs/benchmarks.md for
# methodology, workload definition, and what these numbers do NOT claim.
#
# Usage: scripts/bench.sh [N]
#   N overrides the per-stage event count (PGX_BENCH_N). Defaults:
#   200k for local pipeline stages, 2k for sequential webhook delivery.
set -euo pipefail
cd "$(dirname "$0")/.."

if [ "${1:-}" != "" ]; then
  export PGX_BENCH_N="$1"
fi

echo "== host =="
uname -srm
grep -m1 "model name" /proc/cpuinfo 2>/dev/null || true
rustc --version
echo "features: default (webhook stage needs the webhook feature)"
echo
echo "== benchmark stages (release, ignored tests) =="
# --test-threads=1: stages must not compete for CPU with each other.
cargo test --release bench_ -- --ignored --nocapture --test-threads=1
