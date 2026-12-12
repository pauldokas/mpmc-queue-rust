#!/usr/bin/env bash

set -euo pipefail

readonly ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
readonly DEADLINE_SECONDS=20
TEMP_DIR="$(mktemp -d "${TMPDIR:-/tmp}/mpmc-rust-qctl-smoke.XXXXXX")"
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

if [[ -n "${QCTL_SMOKE_FIXTURE:-}" ]]; then
	run_with_deadline "timeout-fixture" "$QCTL_SMOKE_FIXTURE"
	exit
fi

wait_for_output() {
	local expected="$1"
	local line
	while IFS= read -r line <&4; do
		printf '%s\n' "$line"
		if [[ "$line" == *"$expected"* ]]; then
			return
		fi
	done
	echo "qctl exited before output matched: $expected" >&2
	return 1
}

drive_qctl() {
	local binary="$1"
	local input_fifo="$TEMP_DIR/qctl.in"
	local output_fifo="$TEMP_DIR/qctl.out"
	mkfifo "$input_fifo" "$output_fifo"

	"$binary" <"$input_fifo" >"$output_fifo" 2>&1 &
	local qctl_id=$!
	trap 'kill "$qctl_id" 2>/dev/null || true' EXIT
	exec 3>"$input_fifo"
	exec 4<"$output_fifo"

	printf 'create smoke\n' >&3
	wait_for_output "ACK create"
	printf 'pub smoke hello-from-smoke\n' >&3
	wait_for_output "ACK pub"
	printf 'sub smoke\n' >&3
	wait_for_output "ACK sub"
	wait_for_output "read from smoke]: hello-from-smoke"
	printf 'exit\n' >&3
	wait_for_output "ACK exit"
	exec 3>&-
	wait "$qctl_id"
	trap - EXIT
}

cd "$ROOT_DIR"
cargo build --quiet --bin qctl
run_with_deadline "qctl" drive_qctl "$ROOT_DIR/target/debug/qctl"
