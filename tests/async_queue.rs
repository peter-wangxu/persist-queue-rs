//! Port of `persistqueue/tests/test_async_queue.py` and `test_async_sqlqueue.py`.

#![cfg(feature = "async")]

use std::sync::Arc;
use std::time::Duration;

use persist_queue::serializers::Json;
use persist_queue::{
    AsyncFIFOSQLiteQueue, AsyncFILOSQLiteQueue, AsyncQueue, AsyncSQLiteQueue, AsyncUniqueQ, Error,
};

async fn new_q(dir: &std::path::Path) -> AsyncQueue {
    AsyncQueue::new(dir).await.unwrap()
}

#[tokio::test]
async fn basic_operations_and_multiple_items() {
    let tmp = tempfile::tempdir().unwrap();
    let q = new_q(tmp.path()).await;
    assert!(q.is_empty().await);
    q.put("var1").await.unwrap();
    q.put("var2").await.unwrap();
    q.put("var3").await.unwrap();
    assert_eq!(q.len().await, 3);
    assert_eq!(q.get::<String>().await.unwrap(), "var1");
    assert_eq!(q.get::<String>().await.unwrap(), "var2");
    assert_eq!(q.get::<String>().await.unwrap(), "var3");
    assert!(q.is_empty().await);
}

#[tokio::test]
async fn reopen_preserves_items() {
    let tmp = tempfile::tempdir().unwrap();
    {
        let q = new_q(tmp.path()).await;
        for i in 0..1000 {
            q.put(&format!("var{i}")).await.unwrap();
        }
    }
    let q = new_q(tmp.path()).await;
    assert_eq!(q.len().await, 1000);
    for i in 0..1000 {
        assert_eq!(q.get::<String>().await.unwrap(), format!("var{i}"));
        q.task_done().await.unwrap();
    }
}

#[tokio::test]
async fn empty_queue_behavior() {
    let tmp = tempfile::tempdir().unwrap();
    let q = new_q(tmp.path()).await;
    assert!(q.try_get::<String>().await.unwrap_err().is_empty());
    let start = std::time::Instant::now();
    assert!(q
        .get_timeout::<String>(Duration::from_millis(100))
        .await
        .unwrap_err()
        .is_empty());
    assert!(start.elapsed() >= Duration::from_millis(100));
}

#[tokio::test]
async fn maxsize_and_full_queue() {
    let tmp = tempfile::tempdir().unwrap();
    let q = AsyncQueue::builder(tmp.path())
        .maxsize(2)
        .build()
        .await
        .unwrap();
    assert!(!q.is_full().await);
    q.put(&1).await.unwrap();
    q.put(&2).await.unwrap();
    assert!(q.is_full().await);
    assert!(q.try_put(&3).await.unwrap_err().is_full());
    assert!(q
        .put_timeout(&3, Duration::from_millis(50))
        .await
        .unwrap_err()
        .is_full());
    assert_eq!(q.get::<i32>().await.unwrap(), 1);
    q.put(&3).await.unwrap();
    assert_eq!(q.len().await, 2);
}

#[tokio::test]
async fn full_without_maxsize() {
    let tmp = tempfile::tempdir().unwrap();
    let q = new_q(tmp.path()).await;
    for i in 0..100 {
        q.put(&i).await.unwrap();
    }
    assert!(!q.is_full().await);
}

#[tokio::test]
async fn put_blocks_until_space() {
    let tmp = tempfile::tempdir().unwrap();
    let q = Arc::new(
        AsyncQueue::builder(tmp.path())
            .maxsize(1)
            .build()
            .await
            .unwrap(),
    );
    q.put("a").await.unwrap();
    let producer = {
        let q = q.clone();
        tokio::spawn(async move { q.put("b").await.unwrap() })
    };
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!producer.is_finished());
    assert_eq!(q.get::<String>().await.unwrap(), "a");
    producer.await.unwrap();
    assert_eq!(q.len().await, 1);
}

#[tokio::test]
async fn task_done_and_join() {
    let tmp = tempfile::tempdir().unwrap();
    let q = Arc::new(new_q(tmp.path()).await);
    for i in 0..5 {
        q.put(&i).await.unwrap();
    }
    let joiner = {
        let q = q.clone();
        tokio::spawn(async move { q.join().await })
    };
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!joiner.is_finished());
    for _ in 0..5 {
        q.get::<i32>().await.unwrap();
        q.task_done().await.unwrap();
    }
    joiner.await.unwrap();
    assert!(matches!(q.task_done().await, Err(Error::TaskDoneTooMany)));
}

#[tokio::test]
async fn chunk_rotation() {
    let tmp = tempfile::tempdir().unwrap();
    let q = AsyncQueue::builder(tmp.path())
        .chunksize(10)
        .build()
        .await
        .unwrap();
    for i in 0..35 {
        q.put(&format!("var{i}")).await.unwrap();
    }
    assert!(tmp.path().join("q00003").exists());
    for i in 0..35 {
        assert_eq!(q.get::<String>().await.unwrap(), format!("var{i}"));
        q.task_done().await.unwrap();
    }
    assert!(q.is_empty().await);
}

#[tokio::test]
async fn producer_consumer() {
    let tmp = tempfile::tempdir().unwrap();
    let q = Arc::new(new_q(tmp.path()).await);
    let consumer = {
        let q = q.clone();
        tokio::spawn(async move {
            for i in 0..200 {
                assert_eq!(q.get::<String>().await.unwrap(), format!("var{i}"));
                q.task_done().await.unwrap();
            }
        })
    };
    let producer = {
        let q = q.clone();
        tokio::spawn(async move {
            for i in 0..200 {
                q.put(&format!("var{i}")).await.unwrap();
            }
        })
    };
    consumer.await.unwrap();
    producer.await.unwrap();
    q.join().await;
    assert!(q.is_empty().await);
}

#[tokio::test]
async fn concurrent_access() {
    let tmp = tempfile::tempdir().unwrap();
    let q = Arc::new(new_q(tmp.path()).await);
    let mut handles = Vec::new();
    for t in 0..10 {
        let q = q.clone();
        handles.push(tokio::spawn(async move {
            for i in 0..50 {
                q.put(&format!("t{t}-i{i}")).await.unwrap();
            }
        }));
    }
    for h in handles {
        h.await.unwrap();
    }
    assert_eq!(q.len().await, 500);
    let mut got = Vec::new();
    for _ in 0..500 {
        got.push(q.get::<String>().await.unwrap());
    }
    got.sort();
    got.dedup();
    assert_eq!(got.len(), 500);
}

#[tokio::test]
async fn json_serializer_is_shared_with_sync_queue() {
    let tmp = tempfile::tempdir().unwrap();
    {
        let q = AsyncQueue::builder_with(tmp.path(), Json)
            .build()
            .await
            .unwrap();
        q.put("a").await.unwrap();
        q.put("b").await.unwrap();
    }
    // The sync implementation reads what the async one wrote.
    let q = persist_queue::Queue::with_serializer(tmp.path(), Json).unwrap();
    assert_eq!(q.get::<String>().unwrap(), "a");
    assert_eq!(q.get::<String>().unwrap(), "b");
    q.task_done().unwrap();
    q.task_done().unwrap();
    drop(q);
    let q = AsyncQueue::builder_with(tmp.path(), Json)
        .build()
        .await
        .unwrap();
    assert!(q.is_empty().await);
}

#[tokio::test]
async fn tempdir_on_other_filesystem_is_rejected() {
    let tmp = tempfile::tempdir().unwrap();
    let err = AsyncQueue::builder(tmp.path())
        .tempdir("/dev/null")
        .build()
        .await
        .err()
        .unwrap();
    assert!(matches!(err, Error::InvalidInput(_)));
}

#[tokio::test]
async fn close_then_use_fails() {
    let tmp = tempfile::tempdir().unwrap();
    let q = new_q(tmp.path()).await;
    q.close().await;
    assert!(matches!(q.put("x").await, Err(Error::NotOpen)));
}

// ---------------------------------------------------------------------
// Async SQLite queues
// ---------------------------------------------------------------------

#[tokio::test]
async fn sql_basic_operations() {
    let tmp = tempfile::tempdir().unwrap();
    let q = AsyncSQLiteQueue::new(tmp.path().join("a.db"))
        .await
        .unwrap();
    assert!(q.is_empty().await.unwrap());
    let id1 = q.put("val1").await.unwrap().unwrap();
    let id2 = q.put("val2").await.unwrap().unwrap();
    assert_eq!((id1, id2), (1, 2));
    assert_eq!(q.len().await.unwrap(), 2);
    assert_eq!(q.get::<String>().await.unwrap(), "val1");
    assert_eq!(q.get::<String>().await.unwrap(), "val2");
    assert!(q.try_get::<String>().await.unwrap_err().is_empty());
    assert!(!q.is_full().await);
}

#[tokio::test]
async fn sql_persists_across_reopen() {
    let tmp = tempfile::tempdir().unwrap();
    let db = tmp.path().join("p.db");
    {
        let q = AsyncSQLiteQueue::new(&db).await.unwrap();
        for i in 0..100 {
            q.put(&format!("var{i}")).await.unwrap();
        }
    }
    let q = AsyncSQLiteQueue::new(&db).await.unwrap();
    assert_eq!(q.len().await.unwrap(), 100);
    for i in 0..100 {
        assert_eq!(q.get::<String>().await.unwrap(), format!("var{i}"));
    }
}

#[tokio::test]
async fn sql_get_by_id_raw_update() {
    let tmp = tempfile::tempdir().unwrap();
    let q = AsyncSQLiteQueue::new(tmp.path().join("b.db"))
        .await
        .unwrap();
    q.put("val1").await.unwrap();
    let id = q.put("val2").await.unwrap().unwrap();
    q.put("val3").await.unwrap();
    assert_eq!(q.get_by_id::<String>(id).await.unwrap(), "val2");
    assert!(q.get_by_id::<String>(id).await.unwrap_err().is_empty());
    let raw = q.get_raw::<String>().await.unwrap();
    assert_eq!(raw.data, "val1");
    q.update_raw(&persist_queue::RawItem {
        pqid: raw.pqid,
        timestamp: 0.0,
        data: "new".to_string(),
    })
    .await
    .unwrap();
    assert!(
        q.get_by_id::<String>(raw.pqid)
            .await
            .unwrap_err()
            .is_empty(),
        "raw was already removed"
    );
    let id = q.put("x").await.unwrap().unwrap();
    q.update(id, &"y").await.unwrap();
    assert_eq!(q.get_by_id::<String>(id).await.unwrap(), "y");
}

#[tokio::test]
async fn sql_timeout_and_wakeup() {
    let tmp = tempfile::tempdir().unwrap();
    let q = Arc::new(
        AsyncSQLiteQueue::new(tmp.path().join("c.db"))
            .await
            .unwrap(),
    );
    let start = std::time::Instant::now();
    assert!(q
        .get_timeout::<String>(Duration::from_millis(100))
        .await
        .unwrap_err()
        .is_empty());
    assert!(start.elapsed() >= Duration::from_millis(100));
    let producer = {
        let q = q.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(50)).await;
            q.put("late").await.unwrap();
        })
    };
    assert_eq!(q.get::<String>().await.unwrap(), "late");
    producer.await.unwrap();
}

#[tokio::test]
async fn sql_auto_commit_false() {
    let tmp = tempfile::tempdir().unwrap();
    let db = tmp.path().join("d.db");
    {
        let q = AsyncSQLiteQueue::builder(&db)
            .auto_commit(false)
            .build()
            .await
            .unwrap();
        q.put("a").await.unwrap();
        q.put("b").await.unwrap();
        assert_eq!(q.get::<String>().await.unwrap(), "a");
        q.task_done().await.unwrap();
        assert_eq!(q.get::<String>().await.unwrap(), "b");
        // Nothing was committed: closing the connection rolls the
        // transaction back, exactly like Python's aiosqlite connection.
    }
    let q = AsyncSQLiteQueue::builder(&db)
        .auto_commit(false)
        .build()
        .await
        .unwrap();
    assert_eq!(q.len().await.unwrap(), 0);
    assert!(q.try_get::<String>().await.unwrap_err().is_empty());

    // With task_done the writes survive a reopen.
    let db = tmp.path().join("d2.db");
    {
        let q = AsyncSQLiteQueue::builder(&db)
            .auto_commit(false)
            .build()
            .await
            .unwrap();
        q.put("a").await.unwrap();
        q.put("b").await.unwrap();
        q.task_done().await.unwrap();
    }
    let q = AsyncSQLiteQueue::builder(&db)
        .auto_commit(false)
        .build()
        .await
        .unwrap();
    assert_eq!(q.len().await.unwrap(), 2);
    assert_eq!(q.get::<String>().await.unwrap(), "a");
}

#[tokio::test]
async fn sql_filo_and_unique_flavors() {
    let tmp = tempfile::tempdir().unwrap();
    let filo = AsyncFILOSQLiteQueue::new(tmp.path().join("filo.db"))
        .await
        .unwrap();
    filo.put("a").await.unwrap();
    filo.put("b").await.unwrap();
    assert_eq!(filo.get::<String>().await.unwrap(), "b");

    let unique = AsyncUniqueQ::new(tmp.path().join("unique.db"))
        .await
        .unwrap();
    assert!(unique.put(&"dup").await.unwrap().is_some());
    assert!(unique.put(&"dup").await.unwrap().is_none());
    assert_eq!(unique.len().await.unwrap(), 1);

    let fifo = AsyncFIFOSQLiteQueue::new(tmp.path().join("fifo.db"))
        .await
        .unwrap();
    fifo.put("a").await.unwrap();
    assert_eq!(fifo.get::<String>().await.unwrap(), "a");
}

#[tokio::test]
async fn sql_producer_consumer() {
    let tmp = tempfile::tempdir().unwrap();
    let q = Arc::new(
        AsyncSQLiteQueue::new(tmp.path().join("e.db"))
            .await
            .unwrap(),
    );
    let consumer = {
        let q = q.clone();
        tokio::spawn(async move {
            for _ in 0..300 {
                let s: String = q.get().await.unwrap();
                assert!(s.starts_with("var"));
            }
        })
    };
    let producer = {
        let q = q.clone();
        tokio::spawn(async move {
            for i in 0..300 {
                q.put(&format!("var{i}")).await.unwrap();
            }
        })
    };
    consumer.await.unwrap();
    producer.await.unwrap();
    assert_eq!(q.len().await.unwrap(), 0);
}
