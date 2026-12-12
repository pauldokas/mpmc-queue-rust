# Examples Catalog

This directory contains 6 runnable Rust examples demonstrating core `mpmc-queue` features and concurrency patterns. Every example supports a `--smoke` (or `-smoke`) flag for fast, deterministic verification in CI and local checks.

## Runnable Examples

| Example | Source | What It Demonstrates | Standard Run | Smoke Run |
| :--- | :--- | :--- | :--- | :--- |
| `basic` | [basic.rs](./basic.rs) | Independent broadcast consumers reading all retained items from their own cursors via `try_enqueue`, `try_add_consumer`, `try_read`, and `get_queue_stats()`. | `cargo run --example basic` | `cargo run --example basic -- --smoke` |
| `advanced` | [advanced.rs](./advanced.rs) | Non-destructive retained-log reads (`total_items` unchanged after consumption), `QueueConfig::max_items` bounds returning `QueueError::QueueFull`, and cooperative `CancelToken` / `CancelContext` cancellation returning `QueueError::Cancelled` on `enqueue_with_context`. | `cargo run --example advanced` | `cargo run --example advanced -- --smoke` |
| `data_pipeline` | [data_pipeline.rs](./data_pipeline.rs) | Custom `PayloadSize` implementation (`LogEntry`) and a multi-stage log ingestion, parsing, filtering, and enrichment pipeline across three chained queues (`raw-logs` -> `parsed-logs` -> `filtered-logs`). | `cargo run --example data_pipeline` | `cargo run --example data_pipeline -- --smoke` |
| `worker_pool` | [worker_pool.rs](./worker_pool.rs) | Competing worker pool using `try_add_consumer_group("workers")` and `group.add_consumer()` across worker threads so each `Job` is processed exactly once and collected in a `results` queue. | `cargo run --example worker_pool` | `cargo run --example worker_pool -- --smoke` |
| `request_response` | [request_response.rs](./request_response.rs) | Correlated request-response exchanges between a client thread and a background processor thread using blocking `read()`, per-request response queues, and bounded `CancelContext::with_timeout` reads (`read_with_context`). | `cargo run --example request_response` | `cargo run --example request_response -- --smoke` |
| `metrics_observability` | [metrics_observability.rs](./metrics_observability.rs) | Reading window counters with `get_metrics()` (`QueueMetricsSnapshot`), resetting interval windows with `reset_metrics()`, and verifying lifetime counters in `get_prometheus_metrics()`. | `cargo run --example metrics_observability` | `cargo run --example metrics_observability -- --smoke` |

## Running All Examples (Smoke Suite)

Use the automated smoke harness to compile all 6 examples and run each one with `--smoke` under a 20-second watchdog deadline:

```bash
./scripts/run_examples_smoke.sh
```

Expected output:

```text
PASS: basic
PASS: advanced
PASS: data_pipeline
PASS: worker_pool
PASS: request_response
PASS: metrics_observability
```

You can also compile and run examples with runtime ADR-0003 lock-hierarchy assertions enabled in release mode:

```bash
cargo run --release --features lock-check --example worker_pool
```

## Interactive Queue CLI (`qctl`)

In addition to the library examples above, this repository includes the interactive `qctl` binary (`src/bin/qctl.rs`) for creating queues, publishing messages, tailing live subscriptions, and inspecting statistics from your terminal:

```bash
cargo run --bin qctl
```

See the [`qctl` CLI Guide](../docs/QCTL.md) for the complete command reference and scripted smoke usage (`./scripts/qctl_smoke.sh`).

## Related Documentation

- [Getting Started](../docs/GETTING_STARTED.md) — step-by-step onboarding tutorial
- [Usage Guide](../docs/USAGE_GUIDE.md) — production patterns and API recipes
- [API Reference](../docs/API.md) — complete Rust API contract
- [Documentation Hub](../docs/README.md) — reading paths by role
