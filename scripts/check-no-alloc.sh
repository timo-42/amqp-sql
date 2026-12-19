#!/usr/bin/env bash
# ADR 0005: hot-path crates are `#![no_std]` without `alloc`.
# Fails if one of them is missing `#![no_std]` or pulls in `alloc`/`std`.
set -euo pipefail
cd "$(dirname "$0")/.."

NO_ALLOC_CRATES=(crates/pool crates/core crates/protocol)

status=0
for crate in "${NO_ALLOC_CRATES[@]}"; do
  lib="$crate/src/lib.rs"
  if ! grep -q '^#!\[no_std\]' "$lib"; then
    echo "::error file=$lib::missing #![no_std] (ADR 0005)"
    status=1
  fi
  if grep -rnE 'extern crate (alloc|std)\b|^\s*use (alloc|std)::' "$crate/src" \
      | grep -v '^\s*//' ; then
    echo "::error::$crate uses alloc/std (ADR 0005); see lines above"
    status=1
  fi
done
exit $status
