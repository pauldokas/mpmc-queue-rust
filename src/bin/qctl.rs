#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::fmt;
use std::io::{self, BufRead, BufReader, Write};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, SystemTime};

use mpmc_queue::{Consumer, DEFAULT_TTL, MAX_QUEUE_MEMORY, Queue};

struct SharedOutput<W: Write + Send> {
    inner: Mutex<W>,
}

impl<W: Write + Send> SharedOutput<W> {
    fn new(writer: W) -> Self {
        Self {
            inner: Mutex::new(writer),
        }
    }

    fn write_fmt(&self, args: fmt::Arguments<'_>) {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let _ = guard.write_fmt(args);
        let _ = guard.flush();
    }

    fn println(&self, text: &str) {
        self.write_fmt(format_args!("{text}\n"));
    }
}

struct Controller<W: Write + Send + 'static> {
    out: Arc<SharedOutput<W>>,
    queues: BTreeMap<String, Queue<String>>,
    consumers: BTreeMap<String, Consumer<String>>,
    workers: Vec<JoinHandle<()>>,
}

impl<W: Write + Send + 'static> Controller<W> {
    fn new(writer: W) -> Self {
        Self {
            out: Arc::new(SharedOutput::new(writer)),
            queues: BTreeMap::new(),
            consumers: BTreeMap::new(),
            workers: Vec::new(),
        }
    }

    fn shutdown(&mut self) {
        for queue in self.queues.values() {
            queue.close();
        }
        for handle in self.workers.drain(..) {
            let _ = handle.join();
        }
        self.consumers.clear();
        self.queues.clear();
    }

    fn handle_help(&self) {
        self.out.write_fmt(format_args!(
            "\nCommands:\n\
             \x20 create <name> [ttl_sec]  Create a new queue (default {MAX_QUEUE_MEMORY}-byte tracked limit, {DEFAULT_TTL:?} TTL)\n\
             \x20 list                     List all active queues\n\
             \x20 stats <name>             Show stats for a queue\n\
             \x20 pub <name> <data...>     Enqueue a string message\n\
             \x20 sub <name>               Create a background consumer that prints messages\n\
             \x20 exit                     Exit the shell\n"
        ));
    }

    fn handle_create(&mut self, args: &[&str]) {
        if args.is_empty() {
            self.out.println("Usage: create <name> [ttl_sec]");
            return;
        }
        let name = args[0];
        if self.queues.contains_key(name) {
            self.out
                .write_fmt(format_args!("Queue '{name}' already exists\n"));
            return;
        }

        let ttl = if args.len() > 1 {
            match args[1].parse::<i64>() {
                Ok(sec) if sec >= 0 => Duration::from_secs(sec as u64),
                Ok(_) => Duration::ZERO,
                Err(err) => {
                    self.out
                        .write_fmt(format_args!("Invalid ttl_sec '{}': {err}\n", args[1]));
                    return;
                }
            }
        } else {
            DEFAULT_TTL
        };

        let queue = Queue::<String>::with_ttl(name, ttl);
        self.queues.insert(name.to_owned(), queue);
        self.out
            .write_fmt(format_args!("Created queue '{name}' with TTL {ttl:?}\n"));
    }

    fn handle_list(&self) {
        if self.queues.is_empty() {
            self.out.println("No queues.");
            return;
        }
        for (name, queue) in &self.queues {
            let stats = queue.get_queue_stats();
            self.out.write_fmt(format_args!(
                "- {name}: {} items, {} consumers\n",
                stats.total_items, stats.consumer_count
            ));
        }
    }

    fn handle_stats(&self, args: &[&str]) {
        if args.is_empty() {
            self.out.println("Usage: stats <name>");
            return;
        }
        let name = args[0];
        let Some(queue) = self.queues.get(name) else {
            self.out
                .write_fmt(format_args!("Queue '{name}' not found\n"));
            return;
        };

        let stats = queue.get_queue_stats();
        let age = SystemTime::now()
            .duration_since(stats.created_at)
            .unwrap_or(Duration::ZERO);
        self.out
            .write_fmt(format_args!("=== Stats: {} ===\n", stats.name));
        self.out
            .write_fmt(format_args!("Items:       {}\n", stats.total_items));
        self.out.write_fmt(format_args!(
            "Memory:      {} bytes ({:.2}%)\n",
            stats.memory_usage, stats.memory_percent
        ));
        self.out
            .write_fmt(format_args!("Consumers:   {}\n", stats.consumer_count));
        self.out
            .write_fmt(format_args!("TTL:         {:?}\n", stats.ttl));
        self.out.write_fmt(format_args!("Age:         {age:?}\n"));
    }

    fn handle_pub(&self, args: &[&str]) {
        if args.len() < 2 {
            self.out.println("Usage: pub <name> <message...>");
            return;
        }
        let name = args[0];
        let msg = args[1..].join(" ");

        let Some(queue) = self.queues.get(name) else {
            self.out
                .write_fmt(format_args!("Queue '{name}' not found\n"));
            return;
        };

        if let Err(err) = queue.try_enqueue(msg) {
            self.out.write_fmt(format_args!("Enqueue failed: {err}\n"));
        } else {
            self.out.println("Message enqueued.");
        }
    }

    fn handle_sub(&mut self, args: &[&str]) {
        if args.is_empty() {
            self.out.println("Usage: sub <name>");
            return;
        }
        let name = args[0];
        let Some(queue) = self.queues.get(name) else {
            self.out
                .write_fmt(format_args!("Queue '{name}' not found\n"));
            return;
        };

        let consumer = match queue.try_add_consumer() {
            Ok(consumer) => consumer,
            Err(err) => {
                self.out
                    .write_fmt(format_args!("Subscribe failed: {err}\n"));
                return;
            }
        };

        let id = consumer.id().to_owned();
        let short_id = id.chars().take(8).collect::<String>();
        self.consumers.insert(id, consumer.clone());
        self.out.write_fmt(format_args!(
            "Started consumer {short_id}. Messages will appear below...\n"
        ));

        let out = Arc::clone(&self.out);
        let queue_name = name.to_owned();
        let worker = thread::spawn(move || {
            loop {
                let Some(data) = consumer.read() else {
                    out.write_fmt(format_args!(
                        "[Consumer {short_id}] Queue closed or stopped.\n"
                    ));
                    return;
                };
                out.write_fmt(format_args!(
                    "[Consumer {short_id} read from {queue_name}]: {}\n> ",
                    data.payload
                ));
            }
        });
        self.workers.push(worker);
    }
}

impl<W: Write + Send + 'static> Drop for Controller<W> {
    fn drop(&mut self) {
        self.shutdown();
    }
}

fn run<R: io::Read, W: Write + Send + 'static>(input: R, output: W) {
    let mut ctrl = Controller::new(output);
    ctrl.out.println("mpmc-queue CLI (qctl)");
    ctrl.out.println("Type 'help' for commands");

    let mut reader = BufReader::new(input);
    let mut line = String::new();
    loop {
        ctrl.out.write_fmt(format_args!("> "));
        line.clear();
        match reader.read_line(&mut line) {
            Ok(0) | Err(_) => break,
            Ok(_) => {}
        }

        let parts: Vec<&str> = line.split_whitespace().collect();
        if parts.is_empty() {
            continue;
        }

        let cmd = parts[0];
        let args = &parts[1..];

        match cmd {
            "create" => ctrl.handle_create(args),
            "list" => ctrl.handle_list(),
            "stats" => ctrl.handle_stats(args),
            "pub" => ctrl.handle_pub(args),
            "sub" => ctrl.handle_sub(args),
            "help" => ctrl.handle_help(),
            "exit" | "quit" => {
                ctrl.out.println("ACK exit");
                ctrl.out.println("Bye!");
                break;
            }
            _ => ctrl.out.println("Unknown command. Type 'help'."),
        }
        ctrl.out.write_fmt(format_args!("ACK {cmd}\n"));
    }

    ctrl.shutdown();
}

fn main() {
    run(io::stdin(), io::stdout());
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Clone, Default)]
    struct SyncBuffer {
        buf: Arc<Mutex<Vec<u8>>>,
    }

    impl SyncBuffer {
        fn contents(&self) -> String {
            let guard = self.buf.lock().unwrap_or_else(|e| e.into_inner());
            String::from_utf8_lossy(&guard).into_owned()
        }
    }

    impl Write for SyncBuffer {
        fn write(&mut self, data: &[u8]) -> io::Result<usize> {
            let mut guard = self.buf.lock().unwrap_or_else(|e| e.into_inner());
            guard.extend_from_slice(data);
            Ok(data.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn shutdown_on_exit_quit_and_eof() {
        let cases = [
            (
                "exit closes queue and waits for subscriber",
                "create q1\npub q1 hello\nsub q1\nexit\n",
                true,
            ),
            (
                "quit closes queue and emits ACK exit",
                "create q1\npub q1 hello\nsub q1\nquit\n",
                true,
            ),
            (
                "EOF closes queue and waits for subscriber",
                "create q2\npub q2 world\nsub q2\n",
                false,
            ),
        ];

        for (label, input, want_exit) in cases {
            let out = SyncBuffer::default();
            run(input.as_bytes(), out.clone());
            let got = out.contents();

            assert!(got.contains("ACK create"), "{label}: missing ACK create:\n{got}");
            assert!(got.contains("ACK pub"), "{label}: missing ACK pub:\n{got}");
            assert!(got.contains("ACK sub"), "{label}: missing ACK sub:\n{got}");
            if want_exit {
                assert!(got.contains("ACK exit"), "{label}: missing ACK exit:\n{got}");
                assert!(got.contains("Bye!"), "{label}: missing Bye!:\n{got}");
            }
            assert!(
                got.contains("Queue closed or stopped."),
                "{label}: subscriber did not observe closure before return:\n{got}"
            );
        }
    }

    #[test]
    fn sub_on_closed_queue_guard() {
        let out = SyncBuffer::default();
        let mut ctrl = Controller::new(out.clone());
        ctrl.handle_create(&["closed-q"]);
        ctrl.queues["closed-q"].close();
        ctrl.handle_sub(&["closed-q"]);
        ctrl.shutdown();

        let got = out.contents();
        assert!(
            got.contains("Subscribe failed:"),
            "expected subscribe failure on closed queue, got:\n{got}"
        );
    }

    #[test]
    fn commands_list_stats_help_and_errors() {
        let input = "\
help
list
create alpha 60
create alpha 60
create bad notanumber
pub alpha hello world
list
stats alpha
stats missing
bogus
exit
";
        let out = SyncBuffer::default();
        run(input.as_bytes(), out.clone());
        let got = out.contents();

        assert!(got.contains("Commands:"));
        assert!(got.contains("No queues."));
        assert!(got.contains("Created queue 'alpha'"));
        assert!(got.contains("Queue 'alpha' already exists"));
        assert!(got.contains("Invalid ttl_sec 'notanumber'"));
        assert!(got.contains("Message enqueued."));
        assert!(got.contains("- alpha: 1 items, 0 consumers"));
        assert!(got.contains("=== Stats: alpha ==="));
        assert!(got.contains("Queue 'missing' not found"));
        assert!(got.contains("Unknown command. Type 'help'."));
        assert!(got.contains("ACK exit"));
    }
}
