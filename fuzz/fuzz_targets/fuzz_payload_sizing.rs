#![no_main]
#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use libfuzzer_sys::fuzz_target;
use mpmc_queue::{
    DynamicPayload, MAX_QUEUE_MEMORY, MemoryTracker, Queue, QueueConfig, QueueData, QueueError,
    Sizeable,
};

#[derive(Clone, Debug)]
struct FuzzSizeable(i64);

impl Sizeable for FuzzSizeable {
    fn size(&self) -> i64 {
        self.0
    }
}

#[derive(Clone, Debug)]
struct FuzzPanicSizeable;

impl Sizeable for FuzzPanicSizeable {
    fn size(&self) -> i64 {
        panic!("hostile sizeable panic");
    }
}

fn read_u16(bytes: &[u8], offset: usize) -> u16 {
    let lo = *bytes.get(offset).unwrap_or(&0) as u16;
    let hi = *bytes.get(offset + 1).unwrap_or(&0) as u16;
    lo | (hi << 8)
}

fn read_i64(bytes: &[u8], offset: usize) -> i64 {
    let mut buf = [0u8; 8];
    for (i, slot) in buf.iter_mut().enumerate() {
        *slot = *bytes.get(offset + i).unwrap_or(&0);
    }
    i64::from_le_bytes(buf)
}

fuzz_target!(|data: &[u8]| {
    let kind = *data.first().unwrap_or(&0) % 12;
    let depth = read_u16(data, 1);
    let size_arg = read_i64(data, 3);
    let max_mem_raw = read_i64(data, 11);
    let raw = if data.len() > 19 { &data[19..data.len().min(2067)] } else { &[] };

    let effective_max_mem = if max_mem_raw <= 0 {
        MAX_QUEUE_MEMORY
    } else {
        1 + (max_mem_raw % (2 * MAX_QUEUE_MEMORY))
    };

    let (payload, expect_invalid) = match kind {
        0 => (DynamicPayload::String(String::from_utf8_lossy(raw).into_owned()), false),
        1 => (DynamicPayload::Bytes(raw.to_vec()), false),
        2 => {
            let mut m = BTreeMap::new();
            let count = (size_arg.unsigned_abs() % 24) as usize;
            for i in 0..count {
                m.insert(
                    format!("k-{i}"),
                    DynamicPayload::Bytes(raw[..raw.len().min(32)].to_vec()),
                );
            }
            (DynamicPayload::Map(m), false)
        }
        3 => {
            let leaf = Arc::new(DynamicPayload::Bytes(raw[..raw.len().min(64)].to_vec()));
            (
                DynamicPayload::List(vec![
                    DynamicPayload::Shared(Arc::clone(&leaf)),
                    DynamicPayload::Shared(leaf),
                ]),
                false,
            )
        }
        4 => {
            let clamped = (size_arg.unsigned_abs() % (2 * MAX_QUEUE_MEMORY as u64)) as i64;
            (DynamicPayload::custom(FuzzSizeable(clamped)), false)
        }
        5 => {
            let neg = -((size_arg.unsigned_abs() % 1_000_000) as i64) - 1;
            (DynamicPayload::custom(FuzzSizeable(neg)), true)
        }
        6 => (DynamicPayload::custom(FuzzPanicSizeable), true),
        7 => (DynamicPayload::custom(FuzzSizeable(i64::MAX)), true),
        8 => (DynamicPayload::Unsupported("fuzz-unsupported"), true),
        9 => {
            let d = (depth % 1100) as usize;
            let mut node = DynamicPayload::Null;
            for _ in 0..d {
                node = DynamicPayload::List(vec![node]);
            }
            (node, d > mpmc_queue::MAX_PAYLOAD_DEPTH)
        }
        _ => (DynamicPayload::Null, false),
    };

    let mt = MemoryTracker::new(effective_max_mem);
    let qd = QueueData::new(payload.clone(), "fuzz-payload");
    let est = mt.estimate_queue_data_size_checked(&qd);
    if expect_invalid {
        assert!(matches!(est, Err(QueueError::InvalidPayloadSize { .. })));
    } else if let Ok(bytes) = est {
        assert!(bytes >= 0);
    }

    let q: Queue<DynamicPayload> = Queue::with_config(
        "fuzz-payload",
        QueueConfig {
            ttl: Duration::from_secs(3600),
            max_memory: effective_max_mem,
            max_items: 0,
            expiration_check_interval: Duration::from_secs(3600),
            max_consumer_history: 4,
            consumer_eviction_timeout: Duration::ZERO,
        },
    );
    q.disable_expiration();

    let res = q.try_enqueue(payload);
    if expect_invalid {
        assert!(matches!(res, Err(QueueError::InvalidPayloadSize { .. })));
        assert_eq!(q.get_queue_stats().total_items, 0);
        assert_eq!(q.get_memory_usage(), 0);
    } else if res.is_ok() {
        assert_eq!(q.get_queue_stats().total_items, 1);
        assert!(q.get_memory_usage() <= effective_max_mem);
    } else {
        assert_eq!(q.get_queue_stats().total_items, 0);
        assert_eq!(q.get_memory_usage(), 0);
    }
    q.close();
});
