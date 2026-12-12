#![forbid(unsafe_code)]

use std::env;
use std::process::ExitCode;

use mpmc_queue::{PayloadSize, Queue, QueueError};

#[derive(Clone, Debug)]
struct LogEntry {
    level: String,
    message: String,
    region: String,
}

impl PayloadSize for LogEntry {
    fn payload_size_bytes(&self) -> Result<i64, QueueError> {
        let total = self
            .level
            .payload_size_bytes()?
            .checked_add(self.message.payload_size_bytes()?)
            .and_then(|acc| acc.checked_add(self.region.payload_size_bytes().ok()?))
            .ok_or_else(|| QueueError::invalid_payload_size("log entry size overflow"))?;
        Ok(total)
    }
}

fn is_smoke_mode() -> bool {
    env::args().any(|arg| arg == "--smoke" || arg == "-smoke")
}

fn run(smoke: bool) -> Result<(), String> {
    let input_count = if smoke { 8 } else { 40 };

    let raw: Queue<String> = Queue::new("raw-logs");
    let parsed: Queue<LogEntry> = Queue::new("parsed-logs");
    let filtered: Queue<LogEntry> = Queue::new("filtered-logs");

    let levels = ["INFO", "DEBUG", "ERROR", "WARN"];
    for index in 0..input_count {
        let line = format!("{}|message-{index}", levels[index % levels.len()]);
        raw.try_enqueue(line)
            .map_err(|err| format!("generate log: {err}"))?;
    }

    let raw_consumer = raw
        .try_add_consumer()
        .map_err(|err| format!("add raw consumer: {err}"))?;
    while let Some(data) = raw_consumer.try_read() {
        let (level, message) = data
            .payload
            .split_once('|')
            .ok_or_else(|| format!("malformed log line: {:?}", data.payload))?;
        parsed
            .try_enqueue(LogEntry {
                level: level.to_owned(),
                message: message.to_owned(),
                region: String::new(),
            })
            .map_err(|err| format!("parse log: {err}"))?;
    }

    let parsed_consumer = parsed
        .try_add_consumer()
        .map_err(|err| format!("add parsed consumer: {err}"))?;
    while let Some(data) = parsed_consumer.try_read() {
        let mut entry = data.payload;
        if entry.level == "DEBUG" {
            continue;
        }
        entry.region = "us-east-1".to_owned();
        filtered
            .try_enqueue(entry)
            .map_err(|err| format!("filter log: {err}"))?;
    }

    let mut processed = 0usize;
    let output = filtered
        .try_add_consumer()
        .map_err(|err| format!("add output consumer: {err}"))?;
    while let Some(data) = output.try_read() {
        let entry = data.payload;
        println!("[{}] {} region={}", entry.level, entry.message, entry.region);
        processed += 1;
    }

    let want = input_count - input_count / 4;
    if processed != want {
        return Err(format!("processed {processed} logs, want {want}"));
    }
    println!("data pipeline complete: {processed} logs");

    filtered.close();
    parsed.close();
    raw.close();
    Ok(())
}

fn main() -> ExitCode {
    if let Err(err) = run(is_smoke_mode()) {
        eprintln!("{err}");
        return ExitCode::FAILURE;
    }
    ExitCode::SUCCESS
}
