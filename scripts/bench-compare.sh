#!/usr/bin/env bash
# Instruction-count benchmarks with a regression check against a base commit
# (ADR 0015). Counts come from Valgrind/Callgrind and are deterministic, so a
# small limit is meaningful.
#
#   scripts/bench-compare.sh <base-rev> [limit]    (default limit: ir=5%)
#   scripts/bench-compare.sh                       (just run, no comparison)
#
# Only `[[bench]]` targets run (`--bench '*'`); the libtest bench harness of
# libraries and binaries would reject gungraun's options.
#
# Needs Linux, valgrind and gungraun-runner matching the gungraun version in
# Cargo.lock.
set -euo pipefail
cd "$(dirname "$0")/.."
base=${1:-}
limit=${2:-ir=5%}

if [ -z "$base" ]; then
  exec cargo bench --workspace --locked --bench '*'
fi

head=$(git rev-parse HEAD)
git checkout -q "$base"
# The base may predate a benchmark (or all of them); missing baselines are
# simply not compared.
cargo bench --workspace --locked --bench '*' -- --save-baseline=base || echo "::warning::benchmarks failed on base $base"
git checkout -q "$head"
cargo bench --workspace --locked --bench '*' -- --baseline=base --callgrind-limits="$limit"
