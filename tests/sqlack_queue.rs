//! Port of `persistqueue/tests/test_sqlackqueue.py` — SQLite acknowledgment
//! queues (FIFO, FILO and Unique flavors).
#![cfg(feature = "sqlite")]

use std::sync::{Arc, Barrier, Mutex};
use std::thread;
use std::time::Duration;

use persist_queue::serializers::Json;
use persist_queue::{
    AckStatus, Error, FIFOSQLiteAckQueue, FILOSQLiteAckQueue, RawItem, SQLiteAckQueue, UniqueAckQ,
};

macro_rules! ack_suite {
    ($modname:ident, $queue:ty, $fifo:expr) => {
        mod $modname {
            use super::*;

            fn new_q(path: &std::path::Path) -> $queue {
                <$queue>::new(path).unwrap()
            }

            #[test]
            fn raise_empty() {
                let tmp = tempfile::tempdir().unwrap();
                let q = new_q(tmp.path());
                assert!(q.try_get::<String>().unwrap_err().is_empty());
            }

            #[test]
            fn empty_and_full() {
                let tmp = tempfile::tempdir().unwrap();
                let q = new_q(tmp.path());
                assert!(q.is_empty());
                assert!(!q.is_full());
                q.put("var1").unwrap();
                assert!(!q.is_empty());
                assert!(!q.is_full());
            }

            #[test]
            fn open_close_single() {
                let tmp = tempfile::tempdir().unwrap();
                {
                    let q = new_q(tmp.path());
                    q.put("var1").unwrap();
                    assert_eq!(q.len(), 1);
                    let s: String = q.get().unwrap();
                    assert_eq!(s, "var1");
                    q.ack_value(&s).unwrap();
                    assert_eq!(q.len(), 0);
                }
                let q = new_q(tmp.path());
                assert!(q.is_empty());
                q.put("var2").unwrap();
                let s: String = q.try_get().unwrap();
                assert_eq!(s, "var2");
                assert!(q.try_get::<String>().unwrap_err().is_empty());
            }

            #[test]
            fn open_close_1000() {
                let tmp = tempfile::tempdir().unwrap();
                {
                    let q = new_q(tmp.path());
                    for i in 0..1000 {
                        q.put(&format!("var{i}")).unwrap();
                    }
                    assert_eq!(q.len(), 1000);
                }
                let q = new_q(tmp.path());
                assert_eq!(q.len(), 1000);
                for i in 0..1000 {
                    let expected = if $fifo {
                        format!("var{i}")
                    } else {
                        format!("var{}", 999 - i)
                    };
                    let s: String = q.get().unwrap();
                    assert_eq!(s, expected);
                    q.ack_value(&s).unwrap();
                }
                assert!(q.try_get::<String>().unwrap_err().is_empty());
                q.put("foobar").unwrap();
                let s: String = q.get().unwrap();
                assert_eq!(s, "foobar");
            }

            #[test]
            fn random_read_write() {
                use rand::{Rng, SeedableRng};
                let tmp = tempfile::tempdir().unwrap();
                let q = new_q(tmp.path());
                let mut n: i64 = 0;
                let mut rnd = rand::rngs::StdRng::seed_from_u64(11);
                for _ in 0..1000 {
                    if rnd.gen::<f64>() < 0.5 {
                        if n > 0 {
                            let s: String = q.try_get().unwrap();
                            q.ack_value(&s).unwrap();
                            n -= 1;
                        } else {
                            assert!(q.try_get::<String>().unwrap_err().is_empty());
                        }
                    } else {
                        let v: u16 = rnd.gen();
                        if q.put(&format!("var{v}")).unwrap().is_some() {
                            n += 1;
                        }
                    }
                }
                assert_eq!(q.len() as i64, n);
            }

            #[test]
            fn multi_threaded_parallel() {
                let tmp = tempfile::tempdir().unwrap();
                let q = Arc::new(
                    <$queue>::builder(tmp.path())
                        .multithreading(true)
                        .build()
                        .unwrap(),
                );
                let consumer = {
                    let q = q.clone();
                    thread::spawn(move || {
                        for i in 0..1000 {
                            let x: String = q.get().unwrap();
                            if $fifo {
                                assert_eq!(x, format!("var{i}"));
                            } else {
                                assert!(x.starts_with("var"));
                            }
                            q.ack_value(&x).unwrap();
                        }
                    })
                };
                let producer = {
                    let q = q.clone();
                    thread::spawn(move || {
                        for i in 0..1000 {
                            q.put(&format!("var{i}")).unwrap();
                        }
                    })
                };
                consumer.join().unwrap();
                producer.join().unwrap();
                assert_eq!(q.len(), 0);
                assert!(q.try_get::<String>().unwrap_err().is_empty());
            }

            #[test]
            fn multi_threaded_multi_producer() {
                let tmp = tempfile::tempdir().unwrap();
                let q = Arc::new(
                    <$queue>::builder(tmp.path())
                        .multithreading(true)
                        .build()
                        .unwrap(),
                );
                let consumer = {
                    let q = q.clone();
                    thread::spawn(move || {
                        for _ in 0..100 {
                            let d: String = q.get().unwrap();
                            assert!(d.starts_with("var"));
                            q.ack_value(&d).unwrap();
                        }
                    })
                };
                let barrier = Arc::new(Barrier::new(10));
                let producers: Vec<_> = (0..10)
                    .map(|seq| {
                        let q = q.clone();
                        let barrier = barrier.clone();
                        thread::spawn(move || {
                            barrier.wait();
                            for i in 0..10 {
                                q.put(&format!("var{}", i + seq * 10)).unwrap();
                            }
                        })
                    })
                    .collect();
                for t in producers {
                    t.join().unwrap();
                }
                consumer.join().unwrap();
            }

            #[test]
            fn multiple_consumers() {
                let tmp = tempfile::tempdir().unwrap();
                let q = Arc::new(
                    <$queue>::builder(tmp.path())
                        .multithreading(true)
                        .build()
                        .unwrap(),
                );
                let counter = Arc::new(Mutex::new(vec![String::new(); 1000]));
                let producer = {
                    let q = q.clone();
                    thread::spawn(move || {
                        for x in 0..1000 {
                            q.put(&format!("var{x}")).unwrap();
                        }
                    })
                };
                let consumers: Vec<_> = (0..5)
                    .map(|index| {
                        let q = q.clone();
                        let counter = counter.clone();
                        thread::spawn(move || {
                            for i in 0..200 {
                                let d: String = q.get().unwrap();
                                assert!(d.starts_with("var"));
                                q.ack_value(&d).unwrap();
                                counter.lock().unwrap()[index * 200 + i] = d;
                            }
                        })
                    })
                    .collect();
                producer.join().unwrap();
                for t in consumers {
                    t.join().unwrap();
                }
                assert_eq!(q.len(), 0);
                let mut got = counter.lock().unwrap().clone();
                got.sort();
                let mut expected: Vec<String> = (0..1000).map(|x| format!("var{x}")).collect();
                expected.sort();
                assert_eq!(got, expected);
            }

            #[test]
            fn ack_and_clear() {
                let tmp = tempfile::tempdir().unwrap();
                let q = new_q(tmp.path());
                for i in 0..100 {
                    q.put(&format!("val{i}")).unwrap();
                }
                let mut ret = Vec::new();
                for _ in 0..100 {
                    ret.push(q.get::<String>().unwrap());
                }
                for r in &ret {
                    q.ack_value(r).unwrap();
                }
                assert_eq!(q.acked_count().unwrap(), 100);
                q.clear_acked_data(0, 10, false).unwrap();
                assert_eq!(q.acked_count().unwrap(), 10);
                q.shrink_disk_usage().unwrap();
            }

            #[test]
            fn clear_acked_data_keeps_latest_without_delete_limit() {
                let tmp = tempfile::tempdir().unwrap();
                let q = new_q(tmp.path());
                let mut acked_ids = Vec::new();
                for index in 0..5 {
                    let id = q.put(&format!("acked-{index}")).unwrap().unwrap();
                    q.ack_raw(&q.get_by_id_raw::<String>(id).unwrap()).unwrap();
                    acked_ids.push(id);
                }
                let in_flight_id = q.put("in flight").unwrap().unwrap();
                q.get_by_id_raw::<String>(in_flight_id).unwrap();
                let ready_id = q.put("ready").unwrap().unwrap();

                q.clear_acked_data(0, 2, false).unwrap();
                q.clear_acked_data(0, 2, false).unwrap();

                assert_eq!(q.acked_count().unwrap(), 2);
                assert_eq!(q.unack_count().unwrap(), 1);
                assert_eq!(q.len(), 1);
                let mut ids: Vec<i64> = q
                    .queue::<String>()
                    .unwrap()
                    .into_iter()
                    .map(|r| r.id)
                    .collect();
                ids.sort();
                let mut expected = vec![in_flight_id, ready_id];
                expected.extend(acked_ids[3..].iter().copied());
                expected.sort();
                assert_eq!(ids, expected);
            }

            #[test]
            fn ack_unknown_item() {
                let tmp = tempfile::tempdir().unwrap();
                let q = new_q(tmp.path());
                q.put("val1").unwrap();
                let val1: String = q.get().unwrap();
                q.ack_value(&"val2").unwrap();
                q.nack_value(&"val3").unwrap();
                q.ack_failed_value(&"val4").unwrap();
                assert_eq!(q.len(), 0);
                assert_eq!(q.unack_count().unwrap(), 1);
                q.ack_value(&val1).unwrap();
                assert_eq!(q.unack_count().unwrap(), 0);
            }

            #[test]
            fn resume_unack() {
                let tmp = tempfile::tempdir().unwrap();
                {
                    let q = new_q(tmp.path());
                    q.put("val1").unwrap();
                    let _val1: String = q.get().unwrap();
                    assert!(q.is_empty());
                    assert_eq!(q.len(), 0);
                    assert_eq!(q.unack_count().unwrap(), 1);
                    assert_eq!(q.ready_count().unwrap(), 0);
                }
                {
                    let q = <$queue>::builder(tmp.path())
                        .auto_resume(false)
                        .build()
                        .unwrap();
                    assert!(q.is_empty());
                    assert_eq!(q.len(), 0);
                    assert_eq!(q.unack_count().unwrap(), 1);
                    assert_eq!(q.ready_count().unwrap(), 0);
                    q.resume_unack_tasks().unwrap();
                    assert!(!q.is_empty());
                    assert_eq!(q.len(), 1);
                    assert_eq!(q.unack_count().unwrap(), 0);
                    assert_eq!(q.ready_count().unwrap(), 1);
                    assert_eq!(q.get::<String>().unwrap(), "val1");
                }
                let q = <$queue>::builder(tmp.path())
                    .auto_resume(true)
                    .build()
                    .unwrap();
                assert!(!q.is_empty());
                assert_eq!(q.len(), 1);
                assert_eq!(q.unack_count().unwrap(), 0);
                assert_eq!(q.ready_count().unwrap(), 1);
                assert_eq!(q.get::<String>().unwrap(), "val1");
            }

            #[test]
            fn ack_unack_ack_failed() {
                let tmp = tempfile::tempdir().unwrap();
                let q = new_q(tmp.path());
                q.put("val1").unwrap();
                q.put("val2").unwrap();
                q.put("val3").unwrap();
                let val1: String = q.get().unwrap();
                let val2: String = q.get().unwrap();
                let val3: String = q.get().unwrap();
                assert_eq!(q.len(), 0);
                assert_eq!(q.unack_count().unwrap(), 3);
                assert_eq!(q.active_size(), 3);
                q.nack_value(&val1).unwrap();
                assert_eq!(q.len(), 1);
                assert_eq!(q.ready_count().unwrap(), 1);
                q.ack_failed_value(&val3).unwrap();
                assert_eq!(q.ack_failed_count().unwrap(), 1);
                q.ack_value(&val2).unwrap();
                assert_eq!(q.acked_count().unwrap(), 1);
                assert_eq!(q.len(), 1);
                assert_eq!(q.unack_count().unwrap(), 0);
                let ready: String = q.get().unwrap();
                assert_eq!(ready, val1);
                q.ack_value(&ready).unwrap();
                assert_eq!(q.len(), 0);
                assert_eq!(q.acked_count().unwrap(), 2);
                assert_eq!(q.ready_count().unwrap(), 0);
            }

            #[test]
            fn put_0() {
                let tmp = tempfile::tempdir().unwrap();
                let q = new_q(tmp.path());
                q.put(&0).unwrap();
                assert_eq!(q.try_get::<i32>().unwrap(), 0);
            }

            #[test]
            fn get_id() {
                let tmp = tempfile::tempdir().unwrap();
                let q = new_q(tmp.path());
                q.put("val1").unwrap();
                let val2_id = q.put("val2").unwrap().unwrap();
                q.put("val3").unwrap();
                let item: String = q.get_by_id(val2_id).unwrap();
                assert_eq!(val2_id, 2);
                assert_eq!(item, "val2");
            }

            #[test]
            fn get_next_in_order() {
                let tmp = tempfile::tempdir().unwrap();
                let q = new_q(tmp.path());
                let val1_id = q.put("val1").unwrap().unwrap();
                q.put("val2").unwrap();
                q.put("val3").unwrap();
                let item: String = q.get_next_in_order(val1_id).unwrap();
                assert_eq!(val1_id, 1);
                // FIFO walks forward (val2), FILO walks backwards (val3).
                assert_eq!(item, if $fifo { "val2" } else { "val3" });
                q.nack_value(&item).unwrap();
                // The search wraps around at either end of the queue.
                let (from, expect_pqid) = if $fifo { (3, 1) } else { (1, 3) };
                let item = q.get_next_in_order_raw::<String>(from).unwrap();
                q.nack_raw(&item).unwrap();
                assert_eq!(item.pqid, expect_pqid);
            }

            #[test]
            fn get_raw() {
                let tmp = tempfile::tempdir().unwrap();
                let q = new_q(tmp.path());
                q.put("val1").unwrap();
                let item = q.get_raw::<String>().unwrap();
                q.nack_raw(&item).unwrap();
                assert_eq!(item.data, "val1");
            }

            #[test]
            fn nack_raw() {
                let tmp = tempfile::tempdir().unwrap();
                let q = new_q(tmp.path());
                q.put("val1").unwrap();
                let item = q.get_raw::<String>().unwrap();
                q.nack_raw(&item).unwrap();
                assert_eq!(q.len(), 1);
            }

            #[test]
            fn ack_active_size() {
                let tmp = tempfile::tempdir().unwrap();
                let q = new_q(tmp.path());
                q.put("val1").unwrap();
                let item = q.get_raw::<String>().unwrap();
                assert_eq!(q.active_size(), 1);
                q.ack_raw(&item).unwrap();
                assert_eq!(q.active_size(), 0);
            }

            #[test]
            fn queue_snapshot() {
                let tmp = tempfile::tempdir().unwrap();
                let q = new_q(tmp.path());
                q.put("val1").unwrap();
                q.put("val2").unwrap();
                q.put("val3").unwrap();
                let d = q.queue::<String>().unwrap();
                assert_eq!(d.len(), 3);
                assert_eq!(d[1].data, "val2");
            }

            #[test]
            fn update() {
                let tmp = tempfile::tempdir().unwrap();
                let q = new_q(tmp.path());
                let qid = q.put("val1").unwrap().unwrap();
                q.update(qid, &"val2").unwrap();
                let item: String = q.get_by_id(qid).unwrap();
                q.nack_value(&item).unwrap();
                assert_eq!(item, "val2");
            }

            #[test]
            fn in_memory_database() {
                let q = <$queue>::builder(":memory:").build().unwrap();
                q.put("a").unwrap();
                assert_eq!(q.get::<String>().unwrap(), "a");
            }

            #[test]
            fn json_serializer_and_status_values() {
                let tmp = tempfile::tempdir().unwrap();
                let q = <$queue>::builder(tmp.path())
                    .serializer(Json)
                    .build()
                    .unwrap();
                q.put(&vec!["a", "b"]).unwrap();
                let raw = q.get_raw::<Vec<String>>().unwrap();
                assert_eq!(raw.data, vec!["a", "b"]);
                assert_eq!(
                    q.queue::<Vec<String>>().unwrap()[0].status,
                    AckStatus::Unack.as_i64()
                );
                q.ack_failed_raw(&raw).unwrap();
                assert_eq!(
                    q.queue::<Vec<String>>().unwrap()[0].status,
                    AckStatus::AckFailed.as_i64()
                );
                q.nack(raw.pqid).unwrap();
                assert_eq!(
                    q.queue::<Vec<String>>().unwrap()[0].status,
                    AckStatus::Ready.as_i64()
                );
                q.ack(raw.pqid).unwrap();
                assert_eq!(
                    q.queue::<Vec<String>>().unwrap()[0].status,
                    AckStatus::Acked.as_i64()
                );
            }

            #[test]
            fn get_timeout_and_blocking_wakeup() {
                let tmp = tempfile::tempdir().unwrap();
                let q = Arc::new(new_q(tmp.path()));
                let start = std::time::Instant::now();
                let err = q
                    .get_timeout::<String>(Duration::from_millis(200))
                    .unwrap_err();
                assert!(err.is_empty());
                assert!(start.elapsed() >= Duration::from_millis(200));
                let producer = {
                    let q = q.clone();
                    thread::spawn(move || {
                        thread::sleep(Duration::from_millis(100));
                        q.put("late").unwrap();
                    })
                };
                let s: String = q.get().unwrap();
                assert_eq!(s, "late");
                producer.join().unwrap();
            }

            #[test]
            fn ack_by_unknown_id_is_returned_unchanged() {
                // Python's `_find_item_id` never checks that the row exists:
                // the UPDATE matches nothing and the id is handed back.
                let tmp = tempfile::tempdir().unwrap();
                let q = new_q(tmp.path());
                assert_eq!(q.ack(9999).unwrap(), Some(9999));
                assert_eq!(q.nack(9999).unwrap(), Some(9999));
                assert_eq!(q.ack_failed(9999).unwrap(), Some(9999));
                assert_eq!(q.acked_count().unwrap(), 0);
            }
        }
    };
}

ack_suite!(fifo_ack_queue, SQLiteAckQueue, true);
ack_suite!(filo_ack_queue, FILOSQLiteAckQueue, false);
ack_suite!(unique_ack_queue, UniqueAckQ, true);

#[test]
fn fifo_ack_queue_alias() {
    let tmp = tempfile::tempdir().unwrap();
    let q = FIFOSQLiteAckQueue::new(tmp.path()).unwrap();
    q.put("a").unwrap();
    assert_eq!(q.get::<String>().unwrap(), "a");
}

#[test]
fn unique_ack_queue_rejects_duplicates() {
    let tmp = tempfile::tempdir().unwrap();
    let q = UniqueAckQ::new(tmp.path()).unwrap();
    assert!(q.put(&"dup").unwrap().is_some());
    assert!(q.put(&"dup").unwrap().is_none());
    assert_eq!(q.len(), 1);
    // The UNIQUE(data) constraint spans acked rows as well, so an acked value
    // can never be enqueued again until `clear_acked_data` removes its row.
    let raw = q.get_raw::<String>().unwrap();
    q.ack_raw(&raw).unwrap();
    assert!(q.put(&"dup").unwrap().is_none());
    q.clear_acked_data(0, 0, false).unwrap();
    assert!(q.put(&"dup").unwrap().is_some());
}

#[test]
fn filo_ack_queue_serves_newest_first() {
    let tmp = tempfile::tempdir().unwrap();
    let q = FILOSQLiteAckQueue::new(tmp.path()).unwrap();
    q.put("a").unwrap();
    q.put("b").unwrap();
    assert_eq!(q.get::<String>().unwrap(), "b");
}

#[test]
fn ack_value_must_match_in_flight_item() {
    let tmp = tempfile::tempdir().unwrap();
    let q = SQLiteAckQueue::new(tmp.path()).unwrap();
    q.put("val1").unwrap();
    let _: String = q.get().unwrap();
    // Python compares the serialized bytes against the unack cache.
    assert_eq!(q.ack_value(&"other").unwrap(), None);
    assert_eq!(q.unack_count().unwrap(), 1);
    assert_eq!(q.ack_value(&"val1").unwrap(), Some(1));
}

#[test]
fn raw_item_roundtrip_through_update() {
    let tmp = tempfile::tempdir().unwrap();
    let q = SQLiteAckQueue::new(tmp.path()).unwrap();
    let id = q.put("v1").unwrap().unwrap();
    q.update_raw(&RawItem {
        pqid: id,
        timestamp: 0.0,
        data: "v2".to_string(),
    })
    .unwrap();
    assert_eq!(q.get_by_id::<String>(id).unwrap(), "v2");
    assert!(matches!(q.try_get::<String>().unwrap_err(), Error::Empty));
}
