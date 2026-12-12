#![forbid(unsafe_code)]

use std::collections::HashSet;
use std::env;
use std::process::ExitCode;
use std::thread;

use mpmc_queue::{PayloadSize, Queue, QueueError};

#[derive(Clone, Debug)]
struct Job {
    id: usize,
    payload: String,
}

impl PayloadSize for Job {
    fn payload_size_bytes(&self) -> Result<i64, QueueError> {
        self.payload.payload_size_bytes()
    }
}

#[derive(Clone, Copy, Debug)]
struct JobResult {
    job_id: usize,
    worker: usize,
}

impl PayloadSize for JobResult {
    fn payload_size_bytes(&self) -> Result<i64, QueueError> {
        Ok(0)
    }
}

fn is_smoke_mode() -> bool {
    env::args().any(|arg| arg == "--smoke" || arg == "-smoke")
}

fn run(smoke: bool) -> Result<(), String> {
    let (worker_count, job_count) = if smoke { (2, 6) } else { (4, 20) };

    let jobs: Queue<Job> = Queue::new("jobs");
    let results: Queue<JobResult> = Queue::new("results");

    for index in 0..job_count {
        jobs.try_enqueue(Job {
            id: index,
            payload: format!("data-{index}"),
        })
        .map_err(|err| format!("enqueue job: {err}"))?;
    }

    let group = jobs
        .try_add_consumer_group("workers")
        .map_err(|err| format!("add consumer group: {err}"))?;

    let mut handles = Vec::with_capacity(worker_count);
    for worker_id in 0..worker_count {
        let group_clone = group.clone();
        let results_clone = results.clone();
        handles.push(thread::spawn(move || -> Result<(), String> {
            let Ok(consumer) = group_clone.add_consumer() else {
                return Ok(());
            };
            while let Some(data) = consumer.try_read() {
                let current = data.payload;
                let _ = current.payload;
                results_clone
                    .try_enqueue(JobResult {
                        job_id: current.id,
                        worker: worker_id,
                    })
                    .map_err(|err| format!("worker {worker_id} enqueue result: {err}"))?;
            }
            Ok(())
        }));
    }

    for handle in handles {
        handle
            .join()
            .map_err(|_| "worker thread panicked".to_owned())??;
    }

    let mut seen = HashSet::with_capacity(job_count);
    let consumer = results
        .try_add_consumer()
        .map_err(|err| format!("add results consumer: {err}"))?;
    while let Some(data) = consumer.try_read() {
        let current = data.payload;
        if !seen.insert(current.job_id) {
            return Err(format!("job {} processed more than once", current.job_id));
        }
        println!("job {} processed by worker {}", current.job_id, current.worker);
    }

    if seen.len() != job_count {
        return Err(format!("processed {} jobs, want {job_count}", seen.len()));
    }
    println!("worker pool complete: {} jobs", seen.len());

    results.close();
    jobs.close();
    Ok(())
}

fn main() -> ExitCode {
    if let Err(err) = run(is_smoke_mode()) {
        eprintln!("{err}");
        return ExitCode::FAILURE;
    }
    ExitCode::SUCCESS
}
