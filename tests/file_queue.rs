//! Port of `persistqueue/tests/test_queue.py` — file-based queue.
//!
//! The same battery of tests is run against every built-in serializer, which
//! mirrors the `@pytest.mark.parametrize("serializer", ...)` in Python.

use std::io::Write;
use rand::{Rng, SeedableRng};
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::Duration;

#[cfg(feature = "bincode")]
use persist_queue::serializers::Bincode;
#[cfg(feature = "cbor")]
use persist_queue::serializers::Cbor;
use persist_queue::serializers::Json;
#[cfg(feature = "msgpack")]
use persist_queue::serializers::MsgPack;
use persist_queue::{Error, Queue};

macro_rules! serializer_suite {
    ($modname:ident, $ser:ty) => {
        mod $modname {
            use super::*;

            fn new_q(dir: &std::path::Path) -> Queue<$ser> {
                Queue::with_serializer(dir, <$ser>::default()).unwrap()
            }

            #[test]
            fn open_close_single() {
                let tmp = tempfile::tempdir().unwrap();
                let q = new_q(tmp.path());
                assert!(q.is_empty());
                q.put("var1").unwrap();
                assert_eq!(q.len(), 1);
                let s: String = q.get().unwrap();
                assert_eq!(s, "var1");
                q.task_done().unwrap();
                assert_eq!(q.len(), 0);
                drop(q);

                let q = new_q(tmp.path());
                assert!(q.is_empty());
                q.put("var2").unwrap();
                let s: String = q.try_get().unwrap();
                assert_eq!(s, "var2");
                assert!(q.try_get::<String>().unwrap_err().is_empty());
            }

            #[test]
            fn empty() {
                let tmp = tempfile::tempdir().unwrap();
                let q = new_q(tmp.path());
                assert!(q.is_empty());
                assert!(q.try_get::<String>().unwrap_err().is_empty());
                q.put("var1").unwrap();
                assert!(!q.is_empty());
            }

            #[test]
            fn full() {
                let tmp = tempfile::tempdir().unwrap();
                let q = Queue::builder_with(tmp.path(), <$ser>::default())
                    .maxsize(3)
                    .build()
                    .unwrap();
                assert!(!q.is_full());
                for i in 0..3 {
                    q.put(&i).unwrap();
                }
                assert!(q.is_full());
            }

            #[test]
            fn full_without_max_size() {
                let tmp = tempfile::tempdir().unwrap();
                let q = new_q(tmp.path());
                assert!(!q.is_full());
                for i in 0..100 {
                    q.put(&i).unwrap();
                }
                assert!(!q.is_full());
            }

            #[test]
            fn open_close_1000() {
                let tmp = tempfile::tempdir().unwrap();
                let q = new_q(tmp.path());
                for i in 0..1000 {
                    q.put(&format!("var{i}")).unwrap();
                }
                assert_eq!(q.len(), 1000);
                drop(q);
                let q = new_q(tmp.path());
                assert_eq!(q.len(), 1000);
                for i in 0..1000 {
                    let s: String = q.get().unwrap();
                    assert_eq!(s, format!("var{i}"));
                    q.task_done().unwrap();
                }
                assert!(q.try_get::<String>().unwrap_err().is_empty());
                q.put("foobar").unwrap();
                let s: String = q.get().unwrap();
                assert_eq!(s, "foobar");
            }

            #[test]
            fn partial_write() {
                let tmp = tempfile::tempdir().unwrap();
                let q = new_q(tmp.path());
                for i in 0..100 {
                    q.put(&format!("var{i}")).unwrap();
                }
                drop(q);
                // Simulate a crash that left a partially written frame behind.
                let mut f = std::fs::OpenOptions::new()
                    .append(true)
                    .open(tmp.path().join("q00000"))
                    .unwrap();
                f.write_all(b"garbage that is not a valid frame").unwrap();
                drop(f);
                let q = new_q(tmp.path());
                assert_eq!(q.len(), 100);
                for i in 0..100 {
                    let s: String = q.get().unwrap();
                    assert_eq!(s, format!("var{i}"));
                    q.task_done().unwrap();
                }
                assert!(q.try_get::<String>().unwrap_err().is_empty());
            }

            #[test]
            fn random_read_write() {
                let tmp = tempfile::tempdir().unwrap();
                let q = new_q(tmp.path());
                let mut n: i64 = 0;
                let mut rnd = rand::rngs::StdRng::seed_from_u64(42);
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

            #[test]
            fn multi_threaded() {

                let tmp = tempfile::tempdir().unwrap();
                let q = Arc::new(new_q(tmp.path()));
                let consumer = {
                    let q = q.clone();
                    thread::spawn(move || {
                        for _ in 0..1000 {
                            let _: String = q.get().unwrap();
                            q.task_done().unwrap();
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
                q.join();
                assert!(q.try_get::<String>().unwrap_err().is_empty());
            }

            #[test]
            fn garbage_on_head() {
                let tmp = tempfile::tempdir().unwrap();
                let q = new_q(tmp.path());
                q.put("var1").unwrap();
                drop(q);
                let mut f = std::fs::OpenOptions::new()
                    .append(true)
                    .open(tmp.path().join("q00000"))
                    .unwrap();
                f.write_all(b"garbage").unwrap();
                drop(f);
                let q = new_q(tmp.path());
                q.put("var2").unwrap();
                assert_eq!(q.len(), 2);
                let s: String = q.get().unwrap();
                assert_eq!(s, "var1");
                q.task_done().unwrap();
                let s: String = q.get().unwrap();
                assert_eq!(s, "var2");
            }

            #[test]
            fn task_done_too_many_times() {
                let tmp = tempfile::tempdir().unwrap();
                let q = new_q(tmp.path());
                q.put("var1").unwrap();
                let _: String = q.get().unwrap();
                q.task_done().unwrap();
                assert!(matches!(
                    q.task_done().unwrap_err(),
                    Error::TaskDoneTooMany
                ));
            }

            #[test]
            fn get_timeout() {
                let tmp = tempfile::tempdir().unwrap();
                let q = new_q(tmp.path());
                q.put("var1").unwrap();
                let _: String = q.get().unwrap();
                let start = std::time::Instant::now();
                assert!(q
                    .get_timeout::<String>(Duration::from_millis(300))
                    .unwrap_err()
                    .is_empty());
                assert!(start.elapsed() >= Duration::from_millis(300));
            }

            #[test]
            fn put_nowait() {
                let tmp = tempfile::tempdir().unwrap();
                let q = new_q(tmp.path());
                q.try_put("var1").unwrap();
                let s: String = q.get().unwrap();
                assert_eq!(s, "var1");
                q.task_done().unwrap();
            }

            #[test]
            fn put_maxsize_reached() {
                let tmp = tempfile::tempdir().unwrap();
                let q = Queue::builder_with(tmp.path(), <$ser>::default())
                    .maxsize(10)
                    .build()
                    .unwrap();
                for x in 0..10 {
                    q.put(&x).unwrap();
                }
                assert!(q.try_put("full_now").unwrap_err().is_full());
            }

            #[test]
            fn put_timeout_reached() {
                let tmp = tempfile::tempdir().unwrap();
                let q = Queue::builder_with(tmp.path(), <$ser>::default())
                    .maxsize(2)
                    .build()
                    .unwrap();
                for x in 0..2 {
                    q.put(&x).unwrap();
                }
                assert!(q
                    .put_timeout("full_and_timeout", Duration::from_millis(200))
                    .unwrap_err()
                    .is_full());
            }

            #[test]
            fn put_block_and_wait() {
                let tmp = tempfile::tempdir().unwrap();
                let q = Arc::new(
                    Queue::builder_with(tmp.path(), <$ser>::default())
                        .maxsize(10)
                        .build()
                        .unwrap(),
                );
                let barrier = Arc::new(Barrier::new(2));
                let consumer = {
                    let q = q.clone();
                    let barrier = barrier.clone();
                    thread::spawn(move || {
                        barrier.wait();
                        for _ in 0..5 {
                            let _: String = q.get().unwrap();
                            q.task_done().unwrap();
                        }
                    })
                };
                let producer = {
                    let q = q.clone();
                    let barrier = barrier.clone();
                    thread::spawn(move || {
                        barrier.wait();
                        for j in 0..16 {
                            q.put(&format!("var{j}")).unwrap();
                        }
                    })
                };
                consumer.join().unwrap();
                // Producer may still be blocked here; drain one more item.
                let val: String = q.get_timeout(Duration::from_secs(5)).unwrap();
                producer.join().unwrap();
                assert_eq!(val, "var5");
            }

            #[test]
            fn clear_tail_file() {
                let tmp = tempfile::tempdir().unwrap();
                {
                    let q = Queue::builder_with(tmp.path(), <$ser>::default())
                        .chunksize(10)
                        .build()
                        .unwrap();
                    for i in 0..35 {
                        q.put(&format!("var{i}")).unwrap();
                    }
                    // Consume without task_done: tail files are kept until
                    // the position is persisted.
                    for _ in 0..15 {
                        let _: String = q.get().unwrap();
                    }
                    assert!(tmp.path().join("q00000").exists());
                    assert!(tmp.path().join("q00001").exists());
                }
                let q = Queue::builder_with(tmp.path(), <$ser>::default())
                    .chunksize(10)
                    .build()
                    .unwrap();
                // Nothing was task_done'd: all 35 items are still there.
                assert_eq!(q.len(), 35);
                for _ in 0..15 {
                    let _: String = q.get().unwrap();
                }
                q.task_done().unwrap();
                for _ in 0..16 {
                    let _: String = q.get().unwrap();
                }
                q.task_done().unwrap();
                assert_eq!(q.len(), 4);
                // Python's `_clear_tail_file` removes every chunk *before*
                // the one holding the tail position.
                assert!(!tmp.path().join("q00000").exists());
                assert!(!tmp.path().join("q00001").exists());
                assert!(!tmp.path().join("q00002").exists());
                assert!(tmp.path().join("q00003").exists());
            }

            #[test]
            fn close_closes_files() {
                let tmp = tempfile::tempdir().unwrap();
                let q = new_q(tmp.path());
                q.put("var1").unwrap();
                q.close();
                assert!(matches!(q.put("var2").unwrap_err(), Error::NotOpen));
                assert!(matches!(
                    q.get::<String>().unwrap_err(),
                    Error::NotOpen | Error::Corrupted(_)
                ));
            }

            #[test]
            fn autosave_get() {
                let tmp = tempfile::tempdir().unwrap();
                let q = Queue::builder_with(tmp.path(), <$ser>::default())
                    .autosave(true)
                    .build()
                    .unwrap();
                q.put("var1").unwrap();
                q.put("var2").unwrap();
                let s: String = q.get().unwrap();
                assert_eq!(s, "var1");
                drop(q);
                let q = Queue::builder_with(tmp.path(), <$ser>::default())
                    .autosave(true)
                    .build()
                    .unwrap();
                assert_eq!(q.len(), 1);
                let s: String = q.get().unwrap();
                assert_eq!(s, "var2");
            }

            #[test]
            fn autosave_join() {
                let tmp = tempfile::tempdir().unwrap();
                let q = Arc::new(
                    Queue::builder_with(tmp.path(), <$ser>::default())
                        .autosave(true)
                        .build()
                        .unwrap(),
                );
                for i in 0..10 {
                    q.put(&format!("var{i}")).unwrap();
                }
                let c = {
                    let q = q.clone();
                    thread::spawn(move || {
                        for _ in 0..10 {
                            let _: String = q.get().unwrap();
                            q.task_done().unwrap();
                        }
                    })
                };
                q.join();
                assert!(q.try_get::<String>().unwrap_err().is_empty());
                c.join().unwrap();
            }

            #[test]
            fn heterogeneous_items_roundtrip_like_pickle() {
                let tmp = tempfile::tempdir().unwrap();
                let q = new_q(tmp.path());
                q.put("a string").unwrap();
                q.put(&42u64).unwrap();
                q.put(&vec![1, 2, 3]).unwrap();
                let s: String = q.get().unwrap();
                let n: u64 = q.get().unwrap();
                let v: Vec<i32> = q.get().unwrap();
                assert_eq!(s, "a string");
                assert_eq!(n, 42);
                assert_eq!(v, vec![1, 2, 3]);
            }
        }
    };
}

#[cfg(feature = "bincode")]
serializer_suite!(bincode_queue, Bincode);
serializer_suite!(json_queue, Json);
#[cfg(feature = "msgpack")]
serializer_suite!(msgpack_queue, MsgPack);
#[cfg(feature = "cbor")]
serializer_suite!(cbor_queue, Cbor);

#[cfg(feature = "bincode")]
#[test]
fn default_queue_uses_bincode() {
    let tmp = tempfile::tempdir().unwrap();
    let q = Queue::new(tmp.path()).unwrap();
    q.put("hello").unwrap();
    let s: String = q.get().unwrap();
    assert_eq!(s, "hello");
    // `Queue` without a type parameter is `Queue<DefaultSerializer>`.
    let _: &Queue = &q;
}

#[test]
fn tempdir_on_other_filesystem_is_rejected() {
    // `/dev/null` is a different device than the temp dir on macOS/Linux.
    let tmp = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(tmp.path().join("q")).unwrap();
    let err = match Queue::builder(tmp.path().join("q")).tempdir("/dev/null").build() {
        Err(e) => e,
        Ok(_) => panic!("tempdir on another filesystem must be rejected"),
    };
    assert!(matches!(err, Error::InvalidInput(_)));
}

#[test]
fn info_file_layout_is_readable_by_python_json() {
    let tmp = tempfile::tempdir().unwrap();
    let q = Queue::with_serializer(tmp.path(), Json).unwrap();
    q.put("a").unwrap();
    q.put("b").unwrap();
    let s: String = q.get().unwrap();
    assert_eq!(s, "a");
    drop(q);
    // Python writes `json.dumps(info) + "\n"` with its default separators.
    let info = std::fs::read_to_string(tmp.path().join("info")).unwrap();
    assert_eq!(
        info,
        "{\"chunksize\": 100, \"size\": 2, \"tail\": [0, 0, 0], \"head\": [0, 2, 8]}\n"
    );
    // Chunk file is NDJSON.
    let chunk = std::fs::read(tmp.path().join("q00000")).unwrap();
    assert_eq!(chunk, b"\"a\"\n\"b\"\n");
}
