#!/usr/bin/env bash
# Measure pgx deployment footprint per feature set: binary size,
# startup time (--version, median of 30 runs), peak RSS of those runs,
# and dependency counts. Results feed docs/footprint.md; rerun after
# dependency changes and update the table there.
#
# Idle/loaded RSS of a running `replicate` process needs a live
# PostgreSQL and is intentionally not measured here.
set -euo pipefail
cd "$(dirname "$0")/.."

OUT="${TMPDIR:-/tmp}/pgx-footprint"
mkdir -p "$OUT"

# name|cargo feature args
VARIANTS=(
  "minimal|--no-default-features"
  "core|--no-default-features --features rabbitmq,webhook,elasticsearch,nats"
  "default|"
  "default+mcp|--features mcp"
)

printf '| build | binary (MiB) | startup median (ms) | peak RSS (MiB) | direct deps | total deps |\n'
printf '|---|---:|---:|---:|---:|---:|\n'

for entry in "${VARIANTS[@]}"; do
  name="${entry%%|*}"
  args="${entry#*|}"
  # shellcheck disable=SC2086
  cargo build --release --quiet $args
  bin="$OUT/pgx-$name"
  cp target/release/pgx "$bin"
  size=$(stat -c%s "$bin")

  # shellcheck disable=SC2086
  direct=$(cargo tree --edges normal --depth 1 --prefix none $args 2>/dev/null \
    | sed 's/ v[0-9].*//' | sort -u | grep -vc '^pgx$' || true)
  # shellcheck disable=SC2086
  total=$(cargo tree --edges normal --prefix none $args 2>/dev/null \
    | sed 's/ (\*)$//; s/ v[0-9].*//' | sort -u | grep -vc '^pgx$' || true)

  read -r median_ms peak_mib < <(python3 - "$bin" <<'PY'
import resource, statistics, subprocess, sys, time
bin = sys.argv[1]
times = []
for _ in range(30):
    t0 = time.perf_counter()
    subprocess.run([bin, "--version"], stdout=subprocess.DEVNULL, check=True)
    times.append((time.perf_counter() - t0) * 1000)
peak_kib = resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss
print(f"{statistics.median(times):.1f} {peak_kib / 1024:.1f}")
PY
  )
  awk -v n="$name" -v s="$size" -v t="$median_ms" -v r="$peak_mib" \
      -v d="$direct" -v tot="$total" \
      'BEGIN { printf "| %s | %.1f | %s | %s | %s | %s |\n", n, s/1048576, t, r, d, tot }'
done
