#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use mpmc_queue::{
    DynamicPayload, MAX_QUEUE_MEMORY, MemoryTracker, Queue, QueueConfig, QueueData, QueueError,
    Sizeable,
};
use proptest::prelude::*;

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
        panic!("fuzz panic sizeable");
    }
}

#[derive(Clone, Debug)]
enum Op {
    Enqueue(u64),
    EnqueueBatch(Vec<u64>),
    ReadSolo,
    ReadBatchSolo(usize),
    ReadGroup(usize),
    SaveCursor,
    RestoreCursor,
    ReadWhereEven,
    ResetMetrics,
}

fn op_strategy() -> impl Strategy<Value = Op> {
    prop_oneof![
        (0u64..10_000).prop_map(Op::Enqueue),
        prop::collection::vec(0u64..10_000, 0..16).prop_map(Op::EnqueueBatch),
        Just(Op::ReadSolo),
        (1usize..12).prop_map(Op::ReadBatchSolo),
        (0usize..2).prop_map(Op::ReadGroup),
        Just(Op::SaveCursor),
        Just(Op::RestoreCursor),
        Just(Op::ReadWhereEven),
        Just(Op::ResetMetrics),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    #[test]
    fn sequential_state_machine_preserves_fifo_partition_and_memory_bounds(
        ops in prop::collection::vec(op_strategy(), 1..80),
        max_items in 0i64..64,
    ) {
        let q: Queue<u64> = Queue::with_config(
            "prop-sm",
            QueueConfig {
                ttl: Duration::from_secs(600),
                max_memory: 4 * 1024 * 1024,
                max_items,
                expiration_check_interval: Duration::from_secs(60),
                max_consumer_history: 32,
                consumer_eviction_timeout: Duration::ZERO,
            },
        );
        q.disable_expiration();

        let solo = q.try_add_consumer().unwrap();
        let group = q.try_add_consumer_group("grp").unwrap();
        let g0 = group.add_consumer().unwrap();
        let g1 = group.add_consumer().unwrap();
        let filter_c = q.try_add_consumer().unwrap();

        let mut log: Vec<u64> = Vec::new();
        let mut solo_idx: usize = 0;
        let mut saved: Option<(mpmc_queue::ConsumerCursor, usize)> = None;
        let mut group_idx: usize = 0;
        let mut filter_idx: usize = 0;

        for op in ops {
            match op {
                Op::Enqueue(v) => {
                    let res = q.try_enqueue(v);
                    if max_items > 0 && log.len() as i64 >= max_items {
                        let is_full = matches!(res, Err(QueueError::QueueFull { .. }));
                        prop_assert!(is_full);
                    } else {
                        prop_assert!(res.is_ok());
                        log.push(v);
                    }
                }
                Op::EnqueueBatch(vs) => {
                    let prev_len = log.len();
                    let prev_mem = q.get_memory_usage();
                    let res = q.try_enqueue_batch(vs.clone());
                    if max_items > 0 && (prev_len + vs.len()) as i64 > max_items {
                        let is_full = matches!(res, Err(QueueError::QueueFull { .. }));
                        prop_assert!(is_full);
                        prop_assert_eq!(q.get_queue_stats().total_items, prev_len as i64);
                        prop_assert_eq!(q.get_memory_usage(), prev_mem);
                    } else {
                        prop_assert!(res.is_ok());
                        log.extend(vs);
                    }
                }
                Op::ReadSolo => {
                    let got = solo.try_read().map(|d| d.payload);
                    if solo_idx < log.len() {
                        prop_assert_eq!(got, Some(log[solo_idx]));
                        solo_idx += 1;
                    } else {
                        prop_assert_eq!(got, None);
                    }
                }
                Op::ReadBatchSolo(n) => {
                    let got: Vec<u64> = solo.try_read_batch(n).into_iter().map(|d| d.payload).collect();
                    let avail = log.len() - solo_idx;
                    let take = n.min(avail);
                    prop_assert_eq!(&got[..], &log[solo_idx..solo_idx + take]);
                    solo_idx += take;
                }
                Op::ReadGroup(member) => {
                    let reader = if member == 0 { &g0 } else { &g1 };
                    let got = reader.try_read().map(|d| d.payload);
                    if group_idx < log.len() {
                        prop_assert_eq!(got, Some(log[group_idx]));
                        group_idx += 1;
                    } else {
                        prop_assert_eq!(got, None);
                    }
                }
                Op::SaveCursor => {
                    if let Ok(cp) = solo.cursor() {
                        saved = Some((cp, solo_idx));
                    }
                }
                Op::RestoreCursor => {
                    if let Some((ref cp, idx)) = saved {
                        prop_assert!(solo.restore_cursor(cp).is_ok());
                        solo_idx = idx;
                    }
                }
                Op::ReadWhereEven => {
                    let got = filter_c
                        .try_read_where(|d| d.payload.is_multiple_of(2))
                        .unwrap()
                        .map(|d| d.payload);
                    let mut expected = None;
                    while filter_idx < log.len() {
                        let v = log[filter_idx];
                        filter_idx += 1;
                        if v.is_multiple_of(2) {
                            expected = Some(v);
                            break;
                        }
                    }
                    prop_assert_eq!(got, expected);
                }
                Op::ResetMetrics => {
                    q.reset_metrics();
                }
            }

            prop_assert_eq!(q.get_queue_stats().total_items, log.len() as i64);
            prop_assert!(q.get_memory_usage() >= 0);
            prop_assert_eq!(solo.unread_count(), log.len() - solo_idx);
            prop_assert_eq!(group.unread_count(), log.len() - group_idx);
        }

        // Fresh consumer always sees the entire retained log.
        let fresh = q.try_add_consumer().unwrap();
        prop_assert_eq!(fresh.unread_count(), log.len());

        q.close();
        prop_assert_eq!(q.get_queue_stats().total_items, 0);
        prop_assert_eq!(q.get_memory_usage(), 0);
    }

    #[test]
    fn dynamic_payload_sizing_and_admission_never_panic_or_exceed_bounds(
        kind in 0u8..12,
        size_arg in any::<i64>(),
        raw in prop::collection::vec(any::<u8>(), 0..512),
        max_mem_raw in 1i64..(2 * MAX_QUEUE_MEMORY),
    ) {
        let (payload, expect_invalid) = match kind {
            0 => (DynamicPayload::String(String::from_utf8_lossy(&raw).into_owned()), false),
            1 => (DynamicPayload::Bytes(raw.clone()), false),
            2 => {
                let mut m = BTreeMap::new();
                m.insert("k".to_owned(), DynamicPayload::Bytes(raw.clone()));
                (DynamicPayload::Map(m), false)
            }
            3 => {
                let shared = Arc::new(DynamicPayload::Bytes(raw.clone()));
                (DynamicPayload::List(vec![
                    DynamicPayload::Shared(Arc::clone(&shared)),
                    DynamicPayload::Shared(shared),
                ]), false)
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
                let mut deep = DynamicPayload::Null;
                for _ in 0..1010 {
                    deep = DynamicPayload::List(vec![deep]);
                }
                (deep, true)
            }
            _ => (DynamicPayload::Null, false),
        };

        let mt = MemoryTracker::new(max_mem_raw);
        let qd = QueueData::new(payload.clone(), "prop-size");
        let est = mt.estimate_queue_data_size_checked(&qd);
        if expect_invalid {
            let is_inv = matches!(est, Err(QueueError::InvalidPayloadSize { .. }));
            prop_assert!(is_inv);
        } else if let Ok(bytes) = est {
            prop_assert!(bytes >= 0);
        }

        let q: Queue<DynamicPayload> = Queue::with_config(
            "prop-size-q",
            QueueConfig {
                ttl: Duration::from_secs(600),
                max_memory: max_mem_raw,
                max_items: 0,
                expiration_check_interval: Duration::from_secs(60),
                max_consumer_history: 4,
                consumer_eviction_timeout: Duration::ZERO,
            },
        );
        q.disable_expiration();

        let admit = q.try_enqueue(payload);
        if expect_invalid {
            let is_inv = matches!(admit, Err(QueueError::InvalidPayloadSize { .. }));
            prop_assert!(is_inv);
            prop_assert_eq!(q.get_queue_stats().total_items, 0);
            prop_assert_eq!(q.get_memory_usage(), 0);
        } else {
            match admit {
                Ok(()) => {
                    prop_assert_eq!(q.get_queue_stats().total_items, 1);
                    prop_assert!(q.get_memory_usage() <= max_mem_raw);
                }
                Err(_) => {
                    prop_assert_eq!(q.get_queue_stats().total_items, 0);
                    prop_assert_eq!(q.get_memory_usage(), 0);
                }
            }
        }
        q.close();
    }
}
