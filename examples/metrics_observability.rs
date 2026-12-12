#![forbid(unsafe_code)]

use std::env;
use std::process::ExitCode;

use mpmc_queue::Queue;

fn is_smoke_mode() -> bool {
    env::args().any(|arg| arg == "--smoke" || arg == "-smoke")
}

fn run(smoke: bool) -> Result<(), String> {
    let operation_count = if smoke { 8usize } else { 100usize };

    let q: Queue<i64> = Queue::new("monitored");
    for index in 0..operation_count {
        q.try_enqueue(index as i64)
            .map_err(|err| format!("enqueue metric item: {err}"))?;
    }

    let consumer = q
        .try_add_consumer()
        .map_err(|err| format!("add metrics consumer: {err}"))?;
    for _ in 0..(operation_count / 2) {
        if consumer.try_read().is_none() {
            return Err("metrics consumer unexpectedly empty".to_owned());
        }
    }

    // Rates are cumulative-average items/elapsed_seconds over [window_start, timestamp]
    // since construction or the last reset_metrics(), not poll rates. Latencies cover
    // at most the 1,000 most recent successful calls in this reset window; P95 uses ceil(0.95*N).
    let snapshot = q.get_metrics();
    if snapshot.enqueued_items != operation_count as i64
        || snapshot.dequeued_items != (operation_count / 2) as i64
    {
        return Err(format!(
            "metric totals enqueue={} dequeue={}",
            snapshot.enqueued_items, snapshot.dequeued_items
        ));
    }
    println!(
        "metrics example complete: enqueued={} dequeued={} retained={}",
        snapshot.enqueued_items, snapshot.dequeued_items, snapshot.total_items
    );

    // Reset clears window counters and latency samples and restarts the monotonic rate
    // interval, while preserving live queue gauges and lifetime Prometheus *_total counters.
    q.reset_metrics();
    let prom = q.get_prometheus_metrics();
    if !prom.contains("mpmc_queue_enqueued_items_total{queue=\"monitored\"}") {
        return Err("missing Prometheus enqueued_items_total metric".to_owned());
    }

    q.close();
    Ok(())
}

fn main() -> ExitCode {
    if let Err(err) = run(is_smoke_mode()) {
        eprintln!("{err}");
        return ExitCode::FAILURE;
    }
    ExitCode::SUCCESS
}
