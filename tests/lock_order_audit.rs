#![forbid(unsafe_code)]

use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use mpmc_queue::sync_order::held_locks;
use mpmc_queue::{
    ChunkedList, DynamicPayload, MemoryTracker, Queue, QueueConfig, QueueData, Sizeable,
};

#[derive(Clone, Debug)]
struct LockCheckingSizeable {
    saw_empty_locks: Arc<AtomicBool>,
}

impl Sizeable for LockCheckingSizeable {
    fn size(&self) -> i64 {
        if held_locks().is_empty() {
            self.saw_empty_locks.store(true, Ordering::Release);
        }
        64
    }
}

#[test]
fn static_audit_forbids_unsafe_and_raw_core_locks() {
    let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    let src_dir = manifest_dir.join("src");

    // 1. lib.rs must declare #![forbid(unsafe_code)].
    let lib_src = fs::read_to_string(src_dir.join("lib.rs")).expect("read lib.rs");
    assert!(
        lib_src.contains("#![forbid(unsafe_code)]"),
        "src/lib.rs must contain #![forbid(unsafe_code)]"
    );

    // 2. No `unsafe ` tokens in any src/**/*.rs file.
    let mut rs_files = Vec::new();
    collect_rs_files(&src_dir, &mut rs_files);
    assert!(!rs_files.is_empty());

    for path in &rs_files {
        let content = fs::read_to_string(path).expect("read src file");
        for (idx, line) in content.lines().enumerate() {
            let trimmed = line.trim();
            if trimmed.starts_with("//") || trimmed.starts_with("#![forbid(unsafe_code)]") {
                continue;
            }
            assert!(
                !trimmed.contains("unsafe {") && !trimmed.contains("unsafe fn") && !trimmed.contains("unsafe impl"),
                "forbidden unsafe construct in {}:{}: {}",
                path.display(),
                idx + 1,
                trimmed
            );
        }
    }

    // 3. Core queue modules must use OrderedMutex/OrderedRwLock (L0..L5 / MetricsLeaf),
    //    never raw std::sync::Mutex or std::sync::RwLock outside test code.
    let ordered_only_modules = [
        "chunk.rs",
        "consumer.rs",
        "consumer_group.rs",
        "consumer_manager.rs",
        "metrics.rs",
        "queue.rs",
    ];
    for file in ordered_only_modules {
        let content = fs::read_to_string(src_dir.join(file)).expect("read core module");
        let prod_section = content.split("#[cfg(test)]").next().unwrap_or(&content);
        assert!(
            !prod_section.contains("std::sync::Mutex") && !prod_section.contains("std::sync::RwLock"),
            "core module src/{file} uses raw std::sync lock instead of OrderedMutex/OrderedRwLock"
        );
    }

    // 4. ADR 0003 document parity check.
    let adr3 = fs::read_to_string(
        manifest_dir.join("docs/adr/0003-concurrency-and-lock-hierarchy.md"),
    )
    .expect("read ADR 0003");
    let adr3_lower = adr3.to_ascii_lowercase();
    for token in [
        "L0",
        "L1",
        "L2",
        "L3",
        "L4",
        "L5",
        "MetricsLeaf",
        "non-widening",
        "snapshot-before-read",
    ] {
        assert!(
            adr3_lower.contains(&token.to_ascii_lowercase()),
            "ADR 0003 missing required contract term: {token}"
        );
    }
}

#[test]
fn runtime_callbacks_and_metrics_execute_with_zero_locks_held() {
    let q: Queue<DynamicPayload> = Queue::with_config(
        "lock-audit-q",
        QueueConfig {
            ttl: Duration::from_secs(600),
            max_memory: 2 * 1024 * 1024,
            max_items: 0,
            expiration_check_interval: Duration::from_secs(60),
            max_consumer_history: 16,
            consumer_eviction_timeout: Duration::ZERO,
        },
    );
    q.disable_expiration();

    // 1. Sizeable::size() executes strictly outside all L0..L5 locks.
    let saw_size_unlocked = Arc::new(AtomicBool::new(false));
    q.try_enqueue(DynamicPayload::custom(LockCheckingSizeable {
        saw_empty_locks: Arc::clone(&saw_size_unlocked),
    }))
    .unwrap();
    assert!(saw_size_unlocked.load(Ordering::Acquire));

    // 2. Filter predicate executes strictly outside all L0..L5 locks.
    let c = q.try_add_consumer().unwrap();
    let saw_pred_unlocked = Arc::new(AtomicBool::new(false));
    let pred_flag = Arc::clone(&saw_pred_unlocked);
    let item = c
        .try_read_where(move |_| {
            if held_locks().is_empty() {
                pred_flag.store(true, Ordering::Release);
            }
            true
        })
        .unwrap();
    assert!(item.is_some());
    assert!(saw_pred_unlocked.load(Ordering::Acquire));

    // 3. ChunkedList::iterate_from executes callback strictly outside locks.
    let mt = Arc::new(MemoryTracker::new(1024 * 1024));
    let qd = QueueData::new(10u64, "iter-q");
    let sz = mt.estimate_queue_data_size_checked(&qd).unwrap();
    let mut cl: ChunkedList<u64> = ChunkedList::new(mt);
    cl.enqueue_one_validated(qd, sz).unwrap();
    let mut saw_iter_unlocked = false;
    cl.iterate_from(None, 0, |_, _, _| {
        saw_iter_unlocked = held_locks().is_empty();
        true
    });
    assert!(saw_iter_unlocked);

    // 4. Metrics snapshot, reset, Prometheus, and non-widening removal leave zero held locks.
    let _ = q.get_metrics();
    let _ = q.get_prometheus_metrics();
    q.reset_metrics();
    assert!(q.remove_consumer(c.id()));
    let g = q.try_add_consumer_group("audit-grp").unwrap();
    let _gm = g.add_consumer().unwrap();
    assert!(q.remove_consumer_group("audit-grp"));
    assert!(held_locks().is_empty());

    q.close();
    assert!(held_locks().is_empty());
}

fn collect_rs_files(dir: &Path, out: &mut Vec<std::path::PathBuf>) {
    for entry in fs::read_dir(dir).expect("read_dir") {
        let path = entry.expect("dir entry").path();
        if path.is_dir() {
            collect_rs_files(&path, out);
        } else if path.extension().and_then(|s| s.to_str()) == Some("rs") {
            out.push(path);
        }
    }
}
