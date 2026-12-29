//! Port of `persistqueue/tests/test_sqlqueue.py`, `test_priorityqueue.py`
//! and `test_pdict.py` — SQLite-backed queues.
#![cfg(feature = "sqlite")]

#[cfg(all(feature = "bincode", feature = "msgpack", feature = "cbor"))]
use std::collections::BTreeMap;
use std::sync::{Arc, Barrier, Mutex};
use std::thread;
use std::time::Duration;

use persist_queue::serializers::Json;
use persist_queue::{Error, FILOSQLiteQueue, PDict, PriorityQueue, RawItem, SQLiteQueue, UniqueQ};

/// Generates the Python `SQLite3QueueTest` battery for one queue type, run
/// with `auto_commit=true` and `auto_commit=false`.
macro_rules! sql_queue_suite {
    ($modname:ident, $queue:ty, $fifo:expr) => {
        mod $modname {
            use super::*;

            fn new_q(path: &std::path::Path, auto_commit: bool) -> $queue {
                <$queue>::builder(path)
                    .auto_commit(auto_commit)
                    .build()
                    .unwrap()
            }

            #[test]
            fn raise_empty() {
                let tmp = tempfile::tempdir().unwrap();
                for auto_commit in [true, false] {
                    let q = new_q(tmp.path(), auto_commit);
                    assert!(q.try_get::<String>().unwrap_err().is_empty());
                }
            }

            #[test]
            fn empty_and_full() {
                let tmp = tempfile::tempdir().unwrap();
                let q = new_q(tmp.path(), true);
                assert!(q.is_empty());
                assert!(!q.is_full());
                q.put("var1").unwrap();
                assert!(!q.is_empty());
            }

            #[test]
            fn open_close_single() {
                let tmp = tempfile::tempdir().unwrap();
                for auto_commit in [true, false] {
                    let q = new_q(tmp.path(), auto_commit);
                    q.put("var1").unwrap();
                    let s: String = q.get().unwrap();
                    assert_eq!(s, "var1");
                    q.task_done().unwrap();
                    assert_eq!(q.len(), 0);
                }
            }

            #[test]
            fn open_close_1000() {
                let tmp = tempfile::tempdir().unwrap();
                {
                    let q = new_q(tmp.path(), true);
                    for i in 0..1000 {
                        q.put(&format!("var{i}")).unwrap();
                    }
                    assert_eq!(q.len(), 1000);
                }
                let q = new_q(tmp.path(), true);
                assert_eq!(q.len(), 1000);
                for i in 0..1000 {
                    let expected = if $fifo { format!("var{i}") } else { format!("var{}", 999 - i) };
                    assert_eq!(q.get::<String>().unwrap(), expected);
                }
                assert!(q.try_get::<String>().unwrap_err().is_empty());
                q.put("foobar").unwrap();
                assert_eq!(q.get::<String>().unwrap(), "foobar");
            }

            #[test]
            fn random_read_write() {
                use rand::Rng;
                use rand::SeedableRng;
                for auto_commit in [true, false] {
                    let tmp = tempfile::tempdir().unwrap();
                    let q = new_q(tmp.path(), auto_commit);
                    let mut n: i64 = 0;
                    let mut rnd = rand::rngs::StdRng::seed_from_u64(7);
                    for _ in 0..1000 {
                        if rnd.gen::<f64>() < 0.5 {
                            if n > 0 {
                                let _: String = q.try_get().unwrap();
                                q.task_done().unwrap();
                                n -= 1;
                            } else {
                                assert!(q.try_get::<String>().unwrap_err().is_empty());
                            }
                        } else {
                            let v: u16 = rnd.gen();
                            q.put(&format!("var{v}")).unwrap();
                            n += 1;
                        }
                    }
                    assert_eq!(q.len() as i64, n);
                }
            }

            #[test]
            fn multi_threaded_parallel() {
                let tmp = tempfile::tempdir().unwrap();
                for auto_commit in [true, false] {
                    let q = Arc::new(
                        <$queue>::builder(tmp.path())
                            .multithreading(true)
                            .auto_commit(auto_commit)
                            .build()
                            .unwrap(),
                    );
                    // Drain anything left from a previous iteration.
                    while q.try_get::<String>().is_ok() {
                        q.task_done().unwrap();
                    }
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
                    producer.join().unwrap();
                    consumer.join().unwrap();
                    assert_eq!(q.len(), 0);
                    assert!(q.try_get::<String>().unwrap_err().is_empty());
                }
            }

            #[test]
            fn multi_threaded_multi_producer() {
                let tmp = tempfile::tempdir().unwrap();
                let q = Arc::new(
                    <$queue>::builder(tmp.path())
                        .multithreading(true)
                        .auto_commit(true)
                        .build()
                        .unwrap(),
                );
                let consumer = {
                    let q = q.clone();
                    thread::spawn(move || {
                        for _ in 0..100 {
                            let d: String = q.get().unwrap();
                            assert!(d.starts_with("var"));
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
                        .auto_commit(true)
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
                let counter = counter.lock().unwrap();
                let mut sorted = counter.clone();
                sorted.sort();
                let mut expected: Vec<String> = (0..1000).map(|x| format!("var{x}")).collect();
                expected.sort();
                assert_eq!(sorted, expected);
            }

            #[test]
            fn task_done_with_restart() {
                let tmp = tempfile::tempdir().unwrap();
                let q = new_q(tmp.path(), false);
                for i in 1..=10 {
                    q.put(&i).unwrap();
                }
                assert_eq!(q.get::<i32>().unwrap(), 1);
                assert_eq!(q.get::<i32>().unwrap(), 2);
                // size is correct before task_done
                assert_eq!(q.len(), 8);
                q.task_done().unwrap();
                assert_eq!(q.len(), 8);
                assert_eq!(q.get::<i32>().unwrap(), 3);
                // without task_done: the row is still in the table
                drop(q);
                let q = new_q(tmp.path(), false);
                // After restart, the qsize and head item are the same
                assert_eq!(q.len(), 8);
                // Python's FILO class re-initialises the cursor from its DESC
                // head select, so after a restart it serves the newest row.
                let expected = if $fifo { 3 } else { 10 };
                assert_eq!(q.get::<i32>().unwrap(), expected);
                assert_eq!(q.len(), 7);
            }

            #[test]
            fn json_serializer() {
                let tmp = tempfile::tempdir().unwrap();
                let q = <$queue>::builder(tmp.path())
                    .serializer(Json)
                    .build()
                    .unwrap();
                let x = serde_json::json!({
                    "a": 1,
                    "b": 2,
                    "c": {"d": [0, 1, 2, 3, 4], "e": [1]}
                });
                q.put(&x).unwrap();
                let got: serde_json::Value = q.get().unwrap();
                assert_eq!(x, got);
            }

            #[test]
            fn put_0() {
                let tmp = tempfile::tempdir().unwrap();
                let q = new_q(tmp.path(), true);
                q.put(&0).unwrap();
                let d: i32 = q.try_get().unwrap();
                assert_eq!(d, 0);
            }

            #[test]
            fn get_by_id() {
                let tmp = tempfile::tempdir().unwrap();
                let q = new_q(tmp.path(), true);
                q.put("val1").unwrap();
                let val2_id = q.put("val2").unwrap().unwrap();
                q.put("val3").unwrap();
                assert_eq!(val2_id, 2);
                assert_eq!(q.get_by_id::<String>(val2_id).unwrap(), "val2");
                // The row is gone now.
                assert!(q.get_by_id::<String>(val2_id).unwrap_err().is_empty());
                assert_eq!(q.len(), 2);
            }

            #[test]
            fn get_raw() {
                let tmp = tempfile::tempdir().unwrap();
                let q = new_q(tmp.path(), true);
                q.put("val1").unwrap();
                let item = q.get_raw::<String>().unwrap();
                assert_eq!(item.data, "val1");
                assert!(item.pqid > 0);
                assert!(item.timestamp > 0.0);
            }

            #[test]
            fn queue_snapshot() {
                let tmp = tempfile::tempdir().unwrap();
                let q = new_q(tmp.path(), true);
                q.put("val1").unwrap();
                q.put("val2").unwrap();
                q.put("val3").unwrap();
                let d = q.queue::<String>().unwrap();
                assert_eq!(d.len(), 3);
                assert_eq!(d[1].data, "val2");
                assert_eq!(d[1].id, 2);
            }

            #[test]
            fn update() {
                let tmp = tempfile::tempdir().unwrap();
                let q = new_q(tmp.path(), true);
                let qid = q.put("val1").unwrap().unwrap();
                q.update(qid, &"val2").unwrap();
                assert_eq!(q.get_by_id::<String>(qid).unwrap(), "val2");
                // `update` with a raw item (Python `update({'pqid': …, 'data': …})`).
                let qid = q.put("val3").unwrap().unwrap();
                q.update_raw(&RawItem { pqid: qid, timestamp: 0.0, data: "val4".to_string() })
                    .unwrap();
                assert_eq!(q.get_by_id::<String>(qid).unwrap(), "val4");
            }

            #[test]
            fn in_memory_database() {
                let q = <$queue>::builder(":memory:").build().unwrap();
                q.put("a").unwrap();
                assert_eq!(q.get::<String>().unwrap(), "a");
            }

            #[test]
            fn get_timeout_and_blocking_wakeup() {
                let tmp = tempfile::tempdir().unwrap();
                let q = Arc::new(new_q(tmp.path(), true));
                let start = std::time::Instant::now();
                assert!(q.get_timeout::<String>(Duration::from_millis(200)).unwrap_err().is_empty());
                assert!(start.elapsed() >= Duration::from_millis(200));
                // A put from another thread wakes the blocked getter at once.
                let producer = {
                    let q = q.clone();
                    thread::spawn(move || {
                        thread::sleep(Duration::from_millis(100));
                        q.put("late").unwrap();
                    })
                };
                let start = std::time::Instant::now();
                assert_eq!(q.get::<String>().unwrap(), "late");
                assert!(start.elapsed() < Duration::from_secs(5));
                producer.join().unwrap();
            }

            #[test]
            fn custom_table_name_and_file() {
                let tmp = tempfile::tempdir().unwrap();
                let q = <$queue>::builder(tmp.path())
                    .name("jobs")
                    .unwrap()
                    .db_file_name("queue.sqlite3")
                    .build()
                    .unwrap();
                assert!(tmp.path().join("queue.sqlite3").exists());
                assert!(q.table_name().ends_with("_jobs`"), "{}", q.table_name());
                q.put("x").unwrap();
                assert_eq!(q.get::<String>().unwrap(), "x");
            }
        }
    };
}

sql_queue_suite!(fifo_queue, SQLiteQueue, true);
sql_queue_suite!(filo_queue, FILOSQLiteQueue, false);
sql_queue_suite!(unique_queue, UniqueQ, true);

#[test]
fn unique_queue_rejects_duplicates() {
    let tmp = tempfile::tempdir().unwrap();
    let q = UniqueQ::new(tmp.path()).unwrap();
    assert!(q.put(&1111).unwrap().is_some());
    assert_eq!(q.len(), 1);
    // put duplicate item
    assert!(q.put(&1111).unwrap().is_none());
    assert_eq!(q.len(), 1);
    assert!(q.put(&2222).unwrap().is_some());
    assert_eq!(q.len(), 2);
    drop(q);
    let q = UniqueQ::new(tmp.path()).unwrap();
    assert_eq!(q.len(), 2);
}

#[cfg(all(feature = "bincode", feature = "msgpack", feature = "cbor"))]
#[test]
fn unique_queue_dictionary_dedup_across_serializers() {
    use persist_queue::serializers::{Bincode, Cbor, MsgPack};
    let item: BTreeMap<&str, i32> = BTreeMap::from([("first", 1), ("second", 2)]);
    let same_keys_other_order: BTreeMap<&str, i32> = BTreeMap::from([("second", 2), ("first", 1)]);
    // HashMap order is random, so users must rely on ordered maps for
    // deduplication — same as Python's sort_keys=True.
    let mut via_hash: std::collections::HashMap<&str, i32> = std::collections::HashMap::new();
    via_hash.insert("second", 2);
    via_hash.insert("first", 1);
    let _: BTreeMap<&str, i32> = via_hash.into_iter().collect();

    let q = UniqueQ::builder(":memory:")
        .serializer(Bincode)
        .build()
        .unwrap();
    assert!(q.put(&item).unwrap().is_some());
    assert!(q.put(&same_keys_other_order).unwrap().is_none());
    assert_eq!(q.len(), 1);
    assert_eq!(
        q.get::<BTreeMap<String, i32>>().unwrap(),
        BTreeMap::from([("first".to_string(), 1), ("second".to_string(), 2)])
    );

    let q = UniqueQ::builder(":memory:")
        .serializer(Json)
        .build()
        .unwrap();
    assert!(q.put(&item).unwrap().is_some());
    assert!(q.put(&same_keys_other_order).unwrap().is_none());
    assert_eq!(
        q.get::<BTreeMap<String, i32>>().unwrap(),
        BTreeMap::from([("first".to_string(), 1), ("second".to_string(), 2)])
    );

    let q = UniqueQ::builder(":memory:")
        .serializer(MsgPack)
        .build()
        .unwrap();
    assert!(q.put(&item).unwrap().is_some());
    assert!(q.put(&same_keys_other_order).unwrap().is_none());

    let q = UniqueQ::builder(":memory:")
        .serializer(Cbor)
        .build()
        .unwrap();
    assert!(q.put(&item).unwrap().is_some());
    assert!(q.put(&same_keys_other_order).unwrap().is_none());
}

#[test]
fn filo_queue_serves_newest_first() {
    let tmp = tempfile::tempdir().unwrap();
    let q = FILOSQLiteQueue::new(tmp.path()).unwrap();
    for i in 0..5 {
        q.put(&i).unwrap();
    }
    for i in (0..5).rev() {
        assert_eq!(q.get::<i32>().unwrap(), i);
    }
}

#[test]
fn rejects_invalid_table_suffix() {
    let tmp = tempfile::tempdir().unwrap();
    let err = match SQLiteQueue::builder(tmp.path()).name("bad name; drop") {
        Err(e) => e,
        Ok(_) => panic!("invalid table suffix must be rejected"),
    };
    assert!(matches!(err, Error::InvalidInput(_)));
}

// ---------------------------------------------------------------------
// PriorityQueue — port of test_priorityqueue.py
// ---------------------------------------------------------------------

#[test]
fn priority_put_get_priority() {
    let tmp = tempfile::tempdir().unwrap();
    let q = PriorityQueue::new(tmp.path()).unwrap();
    q.put("low", 10).unwrap();
    q.put("high", 1).unwrap();
    q.put("mid", 5).unwrap();
    assert_eq!(q.len(), 3);
    assert_eq!(q.get::<String>().unwrap(), "high");
    assert_eq!(q.get::<String>().unwrap(), "mid");
    assert_eq!(q.get::<String>().unwrap(), "low");
    assert!(q.is_empty());
    assert!(q.try_get::<String>().unwrap_err().is_empty());
}

#[test]
fn priority_put_nowait_and_ties() {
    let tmp = tempfile::tempdir().unwrap();
    let q = PriorityQueue::new(tmp.path()).unwrap();
    q.try_put("a", 2).unwrap();
    assert_eq!(q.get::<String>().unwrap(), "a");
    // Equal priorities are served in insertion order.
    q.put("t1", 1).unwrap();
    q.put("t2", 1).unwrap();
    q.put("t3", 0).unwrap();
    assert_eq!(q.get::<String>().unwrap(), "t3");
    assert_eq!(q.get::<String>().unwrap(), "t1");
    assert_eq!(q.get::<String>().unwrap(), "t2");
}

#[test]
fn priority_qsize_and_queue_snapshot() {
    let tmp = tempfile::tempdir().unwrap();
    let q = PriorityQueue::new(tmp.path()).unwrap();
    assert_eq!(q.len(), 0);
    q.put("a", 1).unwrap();
    q.put("b", 2).unwrap();
    assert_eq!(q.len(), 2);
    let rows = q.queue::<String>().unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].priority, 1);
    assert_eq!(rows[1].data, "b");
    assert_eq!(q.get_raw::<String>().unwrap().data, "a");
    assert_eq!(q.len(), 1);
    assert_eq!(q.get::<String>().unwrap(), "b");
    assert_eq!(q.len(), 0);
}

#[test]
fn priority_no_auto_commit_and_restart() {
    let tmp = tempfile::tempdir().unwrap();
    let q = PriorityQueue::builder(tmp.path())
        .auto_commit(false)
        .build()
        .unwrap();
    q.put("a", 1).unwrap();
    q.put("b", 2).unwrap();
    assert_eq!(q.get::<String>().unwrap(), "a");
    drop(q);
    let q = PriorityQueue::builder(tmp.path())
        .auto_commit(false)
        .build()
        .unwrap();
    // "a" was fetched but not task_done'd: it is delivered again.
    assert_eq!(q.len(), 2);
    assert_eq!(q.get::<String>().unwrap(), "a");
    q.task_done().unwrap();
    assert_eq!(q.get::<String>().unwrap(), "b");
}

// ---------------------------------------------------------------------
// PDict — port of test_pdict.py
// ---------------------------------------------------------------------

#[test]
fn pdict_add_set_get_delete() {
    let tmp = tempfile::tempdir().unwrap();
    let pd = PDict::new(tmp.path(), "pd").unwrap();
    pd.insert("key_a", &"value_a").unwrap();
    assert_eq!(pd.get::<String>("key_a").unwrap(), Some("value_a".into()));
    assert!(pd.contains_key("key_a").unwrap());
    assert!(!pd.contains_key("key_b").unwrap());
    assert_eq!(pd.get::<String>("key_b").unwrap(), None);
    assert_eq!(pd.get_or("key_b", "absent".to_string()).unwrap(), "absent");
    pd.insert("key_b", &"value_b").unwrap();
    assert_eq!(pd.get::<String>("key_a").unwrap(), Some("value_a".into()));
    assert_eq!(pd.get::<String>("key_b").unwrap(), Some("value_b".into()));
    // overwrite
    pd.insert("key_a", &"value_aaaaaa").unwrap();
    assert_eq!(
        pd.get::<String>("key_a").unwrap(),
        Some("value_aaaaaa".into())
    );
    assert_eq!(pd.get::<String>("key_b").unwrap(), Some("value_b".into()));
    assert_eq!(pd.len().unwrap(), 2);

    pd.remove("key_a").unwrap();
    assert_eq!(pd.get::<String>("key_a").unwrap(), None);
    assert_eq!(pd.len().unwrap(), 1);
}

#[test]
fn pdict_struct_values() {
    #[derive(serde::Serialize, serde::Deserialize, PartialEq, Debug)]
    struct Cfg {
        retries: u32,
        name: String,
    }
    let tmp = tempfile::tempdir().unwrap();
    let pd = PDict::new(tmp.path(), "cfg").unwrap();
    let cfg = Cfg {
        retries: 3,
        name: "job".into(),
    };
    pd.insert("job", &cfg).unwrap();
    assert_eq!(pd.get::<Cfg>("job").unwrap(), Some(cfg));
    pd.insert("n", &42u8).unwrap();
    assert_eq!(pd.get::<u8>("n").unwrap(), Some(42));
}

#[test]
fn pdict_pop_setdefault_update_clear() {
    let tmp = tempfile::tempdir().unwrap();
    let pd = PDict::new(tmp.path(), "pd").unwrap();
    pd.insert("a", &1).unwrap();
    assert_eq!(pd.pop::<i32>("a").unwrap(), Some(1));
    assert_eq!(pd.pop::<i32>("a").unwrap(), None);

    assert_eq!(pd.setdefault("s", &5).unwrap(), 5);
    assert_eq!(pd.setdefault("s", &9).unwrap(), 5);
    pd.insert("x", &10).unwrap();
    pd.update([("y", &20), ("z", &30)]).unwrap();
    let keys = pd.keys().unwrap();
    assert_eq!(keys, vec!["s", "x", "y", "z"]);
    assert_eq!(pd.len().unwrap(), 4);
    pd.clear().unwrap();
    assert!(pd.is_empty().unwrap());
}

#[test]
fn pdict_two_dicts_in_one_database() {
    let tmp = tempfile::tempdir().unwrap();
    let a = PDict::new(tmp.path(), "one").unwrap();
    let b = PDict::new(tmp.path(), "two").unwrap();
    a.insert("k", &1).unwrap();
    b.insert("k", &2).unwrap();
    assert_eq!(a.get::<i32>("k").unwrap(), Some(1));
    assert_eq!(b.get::<i32>("k").unwrap(), Some(2));
    assert_eq!(a.table_name(), "`dict_one`");
    assert_eq!(b.table_name(), "`dict_two`");
}

#[test]
fn pdict_invalid_name_is_rejected() {
    let tmp = tempfile::tempdir().unwrap();
    assert!(PDict::new(tmp.path(), "bad name").is_err());
}
