#![forbid(unsafe_code)]

use std::env;
use std::process::ExitCode;

use mpmc_queue::{
    CancelContext, CancelToken, DEFAULT_MAX_CONSUMER_HISTORY, MAX_QUEUE_MEMORY, Queue, QueueConfig,
    QueueError,
};

fn is_smoke_mode() -> bool {
    env::args().any(|arg| arg == "--smoke" || arg == "-smoke")
}

fn verify_retained_reads(item_count: usize) -> Result<(), String> {
    let q: Queue<String> = Queue::new("retained-log");

    for index in 0..item_count {
        q.try_enqueue(format!("item-{index}"))
            .map_err(|err| format!("enqueue retained item: {err}"))?;
    }

    let consumer = q
        .try_add_consumer()
        .map_err(|err| format!("add consumer: {err}"))?;
    for index in 0..item_count {
        if consumer.try_read().is_none() {
            return Err(format!("read retained item {index}: unexpectedly empty"));
        }
    }

    let stats = q.get_queue_stats();
    if stats.total_items != item_count as i64 {
        return Err(format!(
            "retained item count = {}, want {item_count}",
            stats.total_items
        ));
    }
    let read = consumer.stats().total_items_read;
    if read != item_count as i64 {
        return Err(format!("consumer read count = {read}, want {item_count}"));
    }
    println!(
        "consumer read {item_count} items; queue correctly retains all {}",
        stats.total_items
    );
    q.close();
    Ok(())
}

fn verify_full_queue_contracts() -> Result<(), String> {
    let q: Queue<String> = Queue::with_config(
        "bounded",
        QueueConfig {
            max_memory: MAX_QUEUE_MEMORY,
            max_items: 1,
            max_consumer_history: DEFAULT_MAX_CONSUMER_HISTORY as i64,
            ..QueueConfig::default()
        },
    );

    q.try_enqueue("first".to_owned())
        .map_err(|err| format!("fill bounded queue: {err}"))?;

    match q.try_enqueue("second".to_owned()) {
        Err(QueueError::QueueFull { .. }) => {}
        other => {
            return Err(format!(
                "nonblocking enqueue result = {other:?}, want QueueError::QueueFull"
            ));
        }
    }

    let (source, token) = CancelToken::new();
    source.cancel();
    let ctx = CancelContext::with_token(token);
    match q.enqueue_with_context(&ctx, "second".to_owned()) {
        Err(QueueError::Cancelled) => {}
        other => {
            return Err(format!(
                "bounded blocking enqueue result = {other:?}, want QueueError::Cancelled"
            ));
        }
    }

    println!("full queue: try_enqueue returned immediately; enqueue_with_context honored cancellation");
    q.close();
    Ok(())
}

fn run(smoke: bool) -> Result<(), String> {
    let item_count = if smoke { 2 } else { 5 };
    verify_retained_reads(item_count)?;
    verify_full_queue_contracts()?;
    println!("advanced example complete");
    Ok(())
}

fn main() -> ExitCode {
    if let Err(err) = run(is_smoke_mode()) {
        eprintln!("{err}");
        return ExitCode::FAILURE;
    }
    ExitCode::SUCCESS
}
