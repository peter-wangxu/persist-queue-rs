//! SQLite queues: FIFO / FILO / Unique flavors, raw items, `update`, and
//! `auto_commit=false` with `task_done`.
use persist_queue::{FILOSQLiteQueue, RawItem, SQLiteQueue, UniqueQ};

fn main() -> Result<(), persist_queue::Error> {
    let dir = std::env::temp_dir().join("persist-queue-example-sqlite");
    let _ = std::fs::remove_dir_all(&dir);

    let q = SQLiteQueue::builder(&dir).name("jobs").unwrap().build()?;
    let id = q.put("send-email")?;
    q.put("resize-image")?;
    println!("qsize = {}, first row id = {id:?}", q.len());

    let raw: RawItem<String> = q.get_raw()?;
    println!("get_raw -> pqid={} data={}", raw.pqid, raw.data);
    q.update(raw.pqid, &"send-email-retry")?;
    println!("queue snapshot = {:?}", q.queue::<String>()?);

    // Deferred deletion: rows stay until task_done.
    let q = SQLiteQueue::builder(&dir)
        .name("deferred")
        .unwrap()
        .auto_commit(false)
        .build()?;
    q.put(&1)?;
    q.put(&2)?;
    assert_eq!(q.get::<i32>()?, 1);
    assert_eq!(q.len(), 1);
    q.task_done()?;
    drop(q);

    // FILO serves the newest row first.
    let filo = FILOSQLiteQueue::new(&dir)?;
    filo.put("old")?;
    filo.put("new")?;
    assert_eq!(filo.get::<String>()?, "new");

    // UniqueQ silently drops duplicates.
    let unique = UniqueQ::new(&dir)?;
    assert!(unique.put("once")?.is_some());
    assert!(unique.put("once")?.is_none());
    assert_eq!(unique.len(), 1);

    std::fs::remove_dir_all(&dir).ok();
    Ok(())
}
