#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

echo "==> Compiling Criterion benchmark suite (hot_paths)..."
cargo bench --bench hot_paths --no-run

echo "==> Running Criterion benchmark self-test pass (--test)..."
cargo bench --bench hot_paths -- --test

echo "ALL BENCHMARK CHECKS PASSED"
