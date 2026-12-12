#![no_main]
#![forbid(unsafe_code)]

use std::time::Duration;

use libfuzzer_sys::fuzz_target;
use mpmc_queue::{
    CHUNK_SIZE, CancelContext, CancelSource, DynamicPayload, MAX_QUEUE_MEMORY, Queue, QueueConfig,
    QueueError, Sizeable,
};

#[derive(Clone, Debug)]
struct FuzzBatchItem {
    #[allow(dead_code)]
    seq: usize,
    reported_size: i64,
}

impl Sizeable for FuzzBatchItem {
    fn size(&self) -> i64 {
        self.reported_size
    }
}

#[derive(Clone, Debug)]
struct FuzzPanicItem;

impl Sizeable for FuzzPanicItem {
    fn size(&self) -> i64 {
        panic!("fuzz batch panic");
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
    let prefill = (read_u16(data, 0) as usize) % (CHUNK_SIZE + 32);
    let batch_len = (read_u16(data, 2) as usize) % (2 * CHUNK_SIZE + 5);
    let max_items_raw = read_i64(data, 4);
    let max_mem_raw = read_i64(data, 12);
    let item_size = (read_u16(data, 20) as i64) % 2048;
    let inject_mode = *data.get(22).unwrap_or(&0) % 6;
    let inject_pos = read_u16(data, 23) as usize;
    let call_mode = *data.get(25).unwrap_or(&0) % 3;

    let max_items = if max_items_raw <= 0 {
        0
    } else {
        1 + (max_items_raw % (4 * CHUNK_SIZE as i64))
    };
    let max_memory = if max_mem_raw <= 0 {
        MAX_QUEUE_MEMORY
    } else {
        1 + (max_mem_raw % (2 * MAX_QUEUE_MEMORY))
    };

    let q: Queue<DynamicPayload> = Queue::with_config(
        "fuzz-batch",
        QueueConfig {
            ttl: Duration::from_secs(3600),
            max_items,
            max_memory,
            expiration_check_interval: Duration::from_secs(3600),
            max_consumer_history: 8,
            consumer_eviction_timeout: Duration::ZERO,
        },
    );
    q.disable_expiration();

    let consumer = q.try_add_consumer().expect("consumer");

    let mut prefilled = 0usize;
    for i in 0..prefill {
        if q.try_enqueue(DynamicPayload::custom(FuzzBatchItem {
            seq: i,
            reported_size: 16,
        }))
        .is_err()
        {
            break;
        }
        prefilled += 1;
    }

    let before_items = q.get_queue_stats().total_items;
    let before_mem = q.get_memory_usage();
    assert_eq!(before_items, prefilled as i64);

    let mut batch: Vec<DynamicPayload> = (0..batch_len)
        .map(|i| {
            DynamicPayload::custom(FuzzBatchItem {
                seq: prefilled + i,
                reported_size: item_size,
            })
        })
        .collect();

    let has_invalid = if batch_len == 0 {
        false
    } else {
        let pos = inject_pos % batch_len;
        match inject_mode {
            1 => {
                batch[pos] = DynamicPayload::custom(FuzzBatchItem {
                    seq: 0,
                    reported_size: -1024,
                });
                true
            }
            2 => {
                batch[pos] = DynamicPayload::custom(FuzzBatchItem {
                    seq: 0,
                    reported_size: i64::MAX - 8,
                });
                true
            }
            3 => {
                batch[pos] = DynamicPayload::custom(FuzzPanicItem);
                true
            }
            4 => {
                batch[pos] = DynamicPayload::Unsupported("fuzz-fn");
                true
            }
            5 if batch_len >= 2 => {
                let other = (pos + 1) % batch_len;
                let half = (i64::MAX / 2) + 1024;
                batch[pos] = DynamicPayload::custom(FuzzBatchItem {
                    seq: 0,
                    reported_size: half,
                });
                batch[other] = DynamicPayload::custom(FuzzBatchItem {
                    seq: 0,
                    reported_size: half,
                });
                true
            }
            _ => false,
        }
    };

    match call_mode {
        0 => {
            let res = q.try_enqueue_batch(batch);
            if has_invalid {
                assert!(matches!(res, Err(QueueError::InvalidPayloadSize { .. })));
                assert_eq!(q.get_queue_stats().total_items, before_items);
                assert_eq!(q.get_memory_usage(), before_mem);
            } else if res.is_err() {
                assert_eq!(q.get_queue_stats().total_items, before_items);
                assert_eq!(q.get_memory_usage(), before_mem);
            } else {
                let want = before_items + batch_len as i64;
                assert_eq!(q.get_queue_stats().total_items, want);
                assert!(q.get_memory_usage() >= before_mem && q.get_memory_usage() <= max_memory);
                if max_items > 0 {
                    assert!(want <= max_items);
                }
                assert_eq!(consumer.unread_count(), want as usize);
            }
        }
        1 => {
            let (src, tok) = CancelSource::new();
            src.cancel();
            let err = q.enqueue_batch_with_context(&CancelContext::with_token(tok), batch);
            assert!(matches!(err, Err(QueueError::Cancelled)));
            assert_eq!(q.get_queue_stats().total_items, before_items);
            assert_eq!(q.get_memory_usage(), before_mem);
        }
        _ => {
            q.close();
            let err = q.try_enqueue_batch(batch);
            assert!(matches!(err, Err(QueueError::QueueClosed { .. })));
            assert_eq!(q.get_queue_stats().total_items, 0);
            assert_eq!(q.get_memory_usage(), 0);
        }
    }

    q.close();
});
