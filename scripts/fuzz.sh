#!/usr/bin/env bash
# Runs every cargo-fuzz target for a time budget (ADR 0015).
#
#   scripts/fuzz.sh [seconds-per-target]     (default 60)
#
# Needs nightly and cargo-fuzz. Crashes are written to fuzz/artifacts/<target>/.
set -euo pipefail
cd "$(dirname "$0")/../fuzz"
seconds=${1:-60}
# Build for the host explicitly: a prebuilt cargo-fuzz may default to the
# target it was built for (musl), where the sanitizers do not work.
host=$(rustc +nightly -vV | sed -n 's/^host: //p')
status=0
for target in $(cargo +nightly fuzz list); do
  echo "::group::fuzz $target (${seconds}s)"
  # Seed the corpus directory so runs build on earlier findings.
  mkdir -p "corpus/$target"
  if ! cargo +nightly fuzz run --target "$host" "$target" "corpus/$target" -- -max_total_time="$seconds"; then
    echo "::error::fuzz target $target failed; see fuzz/artifacts/$target"
    status=1
  fi
  echo "::endgroup::"
done
exit $status
