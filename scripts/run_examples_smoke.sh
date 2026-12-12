#!/usr/bin/env bash

set -euo pipefail

readonly ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
readonly DEADLINE_SECONDS=20
TEMP_DIR="$(mktemp -d "${TMPDIR:-/tmp}/mpmc-rust-examples-smoke.XXXXXX")"
trap 'rm -rf "$TEMP_DIR"' EXIT

run_with_deadline() {
	local name="$1"
	shift
	local timed_out="$TEMP_DIR/$name.timed-out"

	"$@" &
	local process_id=$!
	(
		sleep "$DEADLINE_SECONDS"
		if kill -0 "$process_id" 2>/dev/null; then
			: >"$timed_out"
			kill -TERM "$process_id" 2>/dev/null || true
			sleep 1
			kill -KILL "$process_id" 2>/dev/null || true
		fi
	) &
	local watchdog_id=$!

	local status=0
	wait "$process_id" || status=$?
	kill "$watchdog_id" 2>/dev/null || true
	wait "$watchdog_id" 2>/dev/null || true
	if [[ -f "$timed_out" ]]; then
		echo "TIMEOUT: $name exceeded ${DEADLINE_SECONDS}s and was killed" >&2
		return 124
	fi
	if ((status != 0)); then
		echo "FAIL: $name exited with status $status" >&2
		return "$status"
	fi
	echo "PASS: $name"
}

if [[ -n "${EXAMPLES_SMOKE_FIXTURE:-}" ]]; then
	run_with_deadline "timeout-fixture" "$EXAMPLES_SMOKE_FIXTURE"
	exit
fi

examples=(
	"basic"
	"advanced"
	"data_pipeline"
	"worker_pool"
	"request_response"
	"metrics_observability"
)

cd "$ROOT_DIR"
cargo build --quiet --examples
for name in "${examples[@]}"; do
	run_with_deadline "$name" "$ROOT_DIR/target/debug/examples/$name" --smoke
done
