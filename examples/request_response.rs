#![forbid(unsafe_code)]

use std::env;
use std::process::ExitCode;
use std::thread;
use std::time::Duration;

use mpmc_queue::{CancelContext, PayloadSize, Queue, QueueError};

#[derive(Clone, Copy, Debug)]
struct Request {
    id: usize,
    value: i64,
}

impl PayloadSize for Request {
    fn payload_size_bytes(&self) -> Result<i64, QueueError> {
        Ok(0)
    }
}

#[derive(Clone, Copy, Debug)]
struct Response {
    request_id: usize,
    result: i64,
}

impl PayloadSize for Response {
    fn payload_size_bytes(&self) -> Result<i64, QueueError> {
        Ok(0)
    }
}

fn is_smoke_mode() -> bool {
    env::args().any(|arg| arg == "--smoke" || arg == "-smoke")
}

fn run(smoke: bool) -> Result<(), String> {
    let request_count = if smoke { 3 } else { 12 };

    let requests: Queue<Request> = Queue::new("requests");
    let response_queues: Vec<Queue<Response>> = (0..request_count)
        .map(|index| Queue::new(format!("response-{index}")))
        .collect();

    let request_consumer = requests
        .try_add_consumer()
        .map_err(|err| format!("add request consumer: {err}"))?;

    let worker_queues = response_queues.clone();
    let processor = thread::spawn(move || -> Result<(), String> {
        for _ in 0..request_count {
            let Some(data) = request_consumer.read() else {
                return Err("request queue closed".to_owned());
            };
            let current = data.payload;
            worker_queues[current.id]
                .try_enqueue(Response {
                    request_id: current.id,
                    result: current.value * 2,
                })
                .map_err(|err| format!("publish response: {err}"))?;
        }
        Ok(())
    });

    for (index, response_queue) in response_queues.iter().enumerate() {
        let consumer = response_queue
            .try_add_consumer()
            .map_err(|err| format!("add response consumer {index}: {err}"))?;
        requests
            .try_enqueue(Request {
                id: index,
                value: (index + 1) as i64,
            })
            .map_err(|err| format!("enqueue request {index}: {err}"))?;

        let ctx = CancelContext::with_timeout(Duration::from_secs(5));
        let data = consumer
            .read_with_context(&ctx)
            .map_err(|err| format!("read response {index}: {err}"))?
            .ok_or_else(|| format!("response queue {index} closed unexpectedly"))?;
        let current = data.payload;
        if current.request_id != index || current.result != ((index + 1) * 2) as i64 {
            return Err(format!("invalid response for request {index}"));
        }
        println!("request {} -> {}", current.request_id, current.result);
    }

    processor
        .join()
        .map_err(|_| "processor thread panicked".to_owned())??;

    for queue in &response_queues {
        queue.close();
    }
    requests.close();
    println!("request-response complete: {request_count} exchanges");
    Ok(())
}

fn main() -> ExitCode {
    if let Err(err) = run(is_smoke_mode()) {
        eprintln!("{err}");
        return ExitCode::FAILURE;
    }
    ExitCode::SUCCESS
}
