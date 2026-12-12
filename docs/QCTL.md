# `qctl` Interactive CLI Reference

`qctl` (`src/bin/qctl.rs`) is an interactive, line-oriented shell for creating, inspecting, publishing to, and subscribing to in-memory `Queue<String>` instances. It is intended for quick manual experiments, exploratory debugging, and automated smoke tests.

## Overview & Lifecycle

- **Zero CLI flags**: `qctl` accepts no command-line flags or arguments. It reads commands line by line from `stdin` and writes prompts, acknowledgments, and asynchronous consumer output to `stdout`.
- **Thread-safe output**: All writes to `stdout` are serialized through an internal `Mutex<W>` (`SharedOutput`) and flushed immediately, preventing interleaved lines when background `sub` worker threads print alongside the prompt.
- **Ephemeral in-memory state**: All queues (`BTreeMap<String, Queue<String>>`), consumers, and subscriber threads live strictly in process memory for the duration of the `qctl` session. Nothing is persisted to disk.
- **Payload type & default bounds**: Every queue created by `qctl` is a `Queue<String>` constructed via `Queue::<String>::with_ttl(name, ttl)`, which uses the default `MAX_QUEUE_MEMORY` (`1,048,576` bytes / 1 MiB) tracked memory cap, unlimited item count (`max_items = 0`), and `DEFAULT_TTL` (`600s` / 10 minutes) unless overridden.
- **Input tokenization**: Each input line is split on Unicode whitespace (`str::split_whitespace`). Blank or whitespace-only lines are silently ignored (the prompt `> ` is reprinted without emitting an `ACK`).
- **Clean shutdown**: On `exit`, `quit`, `EOF`, or `Controller::drop`, `qctl` closes every active queue (unblocking all `sub` reader threads), joins every spawned worker thread, and clears all queue and consumer handles before exiting.

## Building & Running

Run directly with Cargo:

```bash
cargo run --bin qctl
```

Or build the binary once and invoke it directly:

```bash
cargo build --bin qctl
./target/debug/qctl
```

For an optimized release binary:

```bash
cargo build --release --bin qctl
./target/release/qctl
```

On startup, `qctl` prints its banner and interactive prompt:

```text
mpmc-queue CLI (qctl)
Type 'help' for commands
> 
```

## Command Reference

| Command | Arguments | Behavior |
| :--- | :--- | :--- |
| `create <name> [ttl_sec]` | `<name>`: unique queue name; `[ttl_sec]`: optional `i64` TTL in seconds | Creates a `Queue<String>` with default `1,048,576`-byte tracked memory limit. Omitting `ttl_sec` uses `DEFAULT_TTL` (`600s`). Passing `0` or a negative integer sets `Duration::ZERO` (TTL expiration disabled). Prints `Created queue '<name>' with TTL <ttl>`. |
| `list` | None | Lists all active queues in lexicographical order as `- <name>: <items> items, <consumers> consumers`, or `No queues.` when empty. |
| `stats <name>` | `<name>`: existing queue name | Prints a 6-line operational snapshot (`Items`, `Memory` bytes and percentage, `Consumers`, `TTL`, and queue `Age`). |
| `pub <name> <data...>` | `<name>`: existing queue name; `<data...>`: one or more whitespace-separated tokens | Joins all tokens after `<name>` with single spaces (`" "`) and calls non-blocking `queue.try_enqueue(msg)`. Prints `Message enqueued.` on success or `Enqueue failed: <err>` on error. |
| `sub <name>` | `<name>`: existing queue name | Registers a new independent broadcast consumer via `queue.try_add_consumer()` and spawns a background OS thread looping on blocking `consumer.read()`. Prints each received payload asynchronously as `[Consumer <short_id> read from <name>]: <payload>`. |
| `help` | None | Prints the built-in command summary with the default memory cap (`1048576` bytes) and default TTL (`600s`). |
| `exit` | None | Prints `ACK exit`, prints `Bye!`, closes all queues, joins all subscriber threads, and exits with status `0`. |
| `quit` | None | Alias for `exit` (emits `ACK exit`, then `Bye!`, and runs the same clean shutdown). |

### Exact Command Details & Error Outputs

- **`create <name> [ttl_sec]`**
  - Missing `<name>`: prints `Usage: create <name> [ttl_sec]`.
  - Duplicate queue name: prints `Queue '<name>' already exists`.
  - Non-integer `ttl_sec`: prints `Invalid ttl_sec '<arg>': <parse_err>` (for example, `Invalid ttl_sec 'abc': invalid digit found in string`) and does not create the queue.
  - Negative or zero `ttl_sec`: normalized to `Duration::ZERO` (`0ns`), disabling TTL expiration at construction.
  - Success: prints `Created queue '<name>' with TTL <duration:?>` (for example, `Created queue 'events' with TTL 60s` or `Created queue 'events' with TTL 600s`).
- **`stats <name>`**
  - Missing `<name>`: prints `Usage: stats <name>`.
  - Unknown queue: prints `Queue '<name>' not found`.
  - Success prints exactly six lines:
    ```text
    === Stats: <name> ===
    Items:       <total_items>
    Memory:      <memory_usage> bytes (<memory_percent:.2>%)
    Consumers:   <consumer_count>
    TTL:         <ttl:?>
    Age:         <age:?>
    ```
- **`pub <name> <data...>`**
  - Fewer than two arguments: prints `Usage: pub <name> <message...>`.
  - Unknown queue: prints `Queue '<name>' not found`.
  - Multiple spaces between message tokens are collapsed to a single space because input is tokenized with `split_whitespace()` and rejoined with `" "`.
  - Uses `try_enqueue`, so hitting the tracked memory limit immediately prints `Enqueue failed: memory limit exceeded: ...` instead of blocking.
- **`sub <name>`**
  - Missing `<name>`: prints `Usage: sub <name>`.
  - Unknown queue: prints `Queue '<name>' not found`.
  - Registration failure: prints `Subscribe failed: <err>`.
  - On registration, prints `Started consumer <short_id>. Messages will appear below...`, where `<short_id>` is the first 8 characters of the consumer's UUIDv4 ID.
  - Each item read by the background thread prints:
    ```text
    [Consumer <short_id> read from <name>]: <payload>
    > 
    ```
  - When the queue closes during shutdown, `consumer.read()` returns `None` and the worker prints `[Consumer <short_id>] Queue closed or stopped.` before exiting.
- **Unknown commands**
  - Any unrecognized command prints `Unknown command. Type 'help'.` followed by `ACK <cmd>`.

### `ACK` Synchronization Protocol & Shutdown

To make `qctl` deterministic for scripted pipelines and CI smoke tests, the main loop emits a machine-readable acknowledgment line after every non-empty command:

- All commands except `exit` and `quit` print `ACK <cmd>` right after the handler completes — including `help`, unknown commands, and usage/error paths.
- Both `exit` and `quit` print `ACK exit` followed by `Bye!` and exit the loop immediately (no duplicate `ACK`).
- Closing `stdin` (`EOF`) exits the loop cleanly and runs full `shutdown()` (closing all queues and joining all background consumer threads) without printing `ACK exit` or `Bye!`.

## Example Interactive Session

```text
$ cargo run --quiet --bin qctl
mpmc-queue CLI (qctl)
Type 'help' for commands
> create events 60
Created queue 'events' with TTL 60s
ACK create
> list
- events: 0 items, 0 consumers
ACK list
> pub events hello from qctl
Message enqueued.
ACK pub
> sub events
Started consumer 3f9a1c2d. Messages will appear below...
ACK sub
> [Consumer 3f9a1c2d read from events]: hello from qctl
> stats events
=== Stats: events ===
Items:       1
Memory:      144419 bytes (13.77%)
Consumers:   1
TTL:         60s
Age:         1.428192ms
ACK stats
> exit
ACK exit
Bye!
[Consumer 3f9a1c2d] Queue closed or stopped.
```

> **Note**: Because `mpmc-queue` is a retained-log queue, `Items: 1` remains `1` after the consumer reads the message until the item's 60-second TTL expires. The initial `Memory` footprint includes the structural overhead of the first 1,000-slot chunk plus the item's dynamic bytes.

## Piped & Automated Smoke Testing

You can drive `qctl` non-interactively via `stdin` (piping commands directly or synchronizing on `ACK` lines with named pipes):

```bash
printf 'create demo 30\npub demo first message\nstats demo\nexit\n' | cargo run --quiet --bin qctl
```

The repository includes a deterministic FIFO-based smoke test script (`scripts/qctl_smoke.sh`) with a 20-second watchdog deadline that verifies `create`, `pub`, `sub`, asynchronous consumer delivery, `ACK` framing, and clean `exit`:

```bash
./scripts/qctl_smoke.sh
```

The black-box subprocess integration tests in `tests/qctl_cli.rs` also exercise the full command protocol, the `quit` alias, and `EOF` shutdown:

```bash
cargo test --test qctl_cli
```

## Related Documentation

- [Documentation Index](README.md) — Overview of all project guides and ADRs
- [Rust API Reference](API.md) — Complete public library API (`Queue`, `Consumer`, `ConsumerGroup`, `QueueConfig`, `Metrics`)
- [Operations Guide](OPERATIONS.md) — Memory sizing, capacity planning, and Prometheus monitoring
- [Troubleshooting Guide](TROUBLESHOOTING.md) — Diagnosing capacity rejections, slow consumers, and shutdown behavior
