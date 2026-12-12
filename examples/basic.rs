#![forbid(unsafe_code)]

use std::env;
use std::process::ExitCode;

use mpmc_queue::Queue;

fn is_smoke_mode() -> bool {
    env::args().any(|arg| arg == "--smoke" || arg == "-smoke")
}

fn run(smoke: bool) -> Result<(), String> {
    let q: Queue<String> = Queue::new("basic-example");

    let mut messages = vec!["hello", "from", "mpmc-queue"];
    if !smoke {
        messages.push("with independent consumers");
    }
    for &message in &messages {
        q.try_enqueue(message.to_owned())
            .map_err(|err| format!("enqueue {message:?}: {err}"))?;
    }

    let first = q
        .try_add_consumer()
        .map_err(|err| format!("add first consumer: {err}"))?;
    let second = q
        .try_add_consumer()
        .map_err(|err| format!("add second consumer: {err}"))?;

    for (index, &message) in messages.iter().enumerate() {
        let first_data = first
            .try_read()
            .ok_or_else(|| format!("read message {index}: first consumer unexpectedly empty"))?;
        let second_data = second
            .try_read()
            .ok_or_else(|| format!("read message {index}: second consumer unexpectedly empty"))?;
        if first_data.payload != message || second_data.payload != message {
            return Err(format!("read message {index}: consumers saw different payloads"));
        }
        println!("message {}: {message}", index + 1);
    }

    println!(
        "basic example complete: {} retained items, 2 consumers",
        q.get_queue_stats().total_items
    );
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
