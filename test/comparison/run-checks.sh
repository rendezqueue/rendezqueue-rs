#!/bin/sh
set -eu
here=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
cd "$here"
cargo=${CARGO:-cargo}

# Select toolchains and local build/download caches through the environment.
"$cargo" fmt -- --check
"$cargo" test --quiet
"$cargo" clippy --all-targets -- -D warnings
"$cargo" test --release --quiet
"$cargo" build --release --bins
"$cargo" run --release --bin benchmark > benchmark.sxpb
"$cargo" run --release --bin cache-benchmark > cache-benchmark.sxpb
"$cargo" test --release --quiet report::
