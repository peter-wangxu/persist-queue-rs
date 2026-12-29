//! Async queues: a Tokio producer/consumer pipeline over the file queue and
//! the SQLite queue.
use std::sync::Arc;

use persist_queue::{AsyncQueue, AsyncSQLiteQueue};

#[tokio::main]
async fn main() -> Result<(), persist_queue::Error> {
    let dir = std::env::temp_dir().join("persist-queue-example-async");
    let _ = std::fs::remove_dir_all(&dir);

    // File queue shared between a producer and a consumer task.
    let q = Arc::new(AsyncQueue::new(dir.join("files")).await?);
    let consumer = {
        let q = q.clone();
        tokio::spawn(async move {
            for i in 0..50 {
                let item: String = q.get().await.unwrap();
                assert_eq!(item, format!("job-{i}"));
                q.task_done().await.unwrap();
            }
        })
    };
    for i in 0..50 {
        q.put(&format!("job-{i}")).await?;
    }
    consumer.await.unwrap();
    q.join().await;
    println!("file queue drained, {} left", q.len().await);

    // SQLite queue with a timeout and a row-id fetch.
    let db = q.path().parent().unwrap().join("async.db");
    let q = AsyncSQLiteQueue::new(&db).await?;
    let late_id = q.put("late").await?.unwrap();
    q.put("early").await?;
    assert_eq!(q.get_by_id::<String>(late_id).await?, "late");
    assert_eq!(q.get::<String>().await?, "early");
    assert!(q
        .get_timeout::<String>(std::time::Duration::from_millis(50))
        .await
        .is_err());
    q.close().await;

    std::fs::remove_dir_all(&dir).ok();
    Ok(())
}
