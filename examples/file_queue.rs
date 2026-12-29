//! File-based queue: put, blocking get, `task_done`/`join`, and reopening.
use std::time::Duration;

use persist_queue::{Error, Queue};

fn main() -> Result<(), Error> {
    let dir = std::env::temp_dir().join("persist-queue-example-file");
    let _ = std::fs::remove_dir_all(&dir);

    let q = Queue::builder(&dir).chunksize(10).build()?;
    for i in 0..25 {
        q.put(&format!("item-{i}"))?;
    }
    println!("queued {} items", q.len());

    // Blocking get with a timeout.
    match q.get_timeout::<String>(Duration::from_secs(1)) {
        Ok(item) => {
            println!("got {item}");
            q.task_done()?;
        }
        Err(Error::Empty) => println!("queue stayed empty for 1s"),
        Err(e) => return Err(e),
    }

    // Non-blocking get.
    match q.try_get::<String>() {
        Ok(item) => {
            println!("try_get -> {item}");
            q.task_done()?;
        }
        Err(Error::Empty) => println!("try_get -> Empty"),
        Err(e) => return Err(e),
    }
    drop(q);

    // Reopen: the items that were not task_done'd are still there.
    let q = Queue::new(&dir)?;
    println!(
        "after reopen: {} items, head = {:?}",
        q.len(),
        q.info().head
    );
    while let Ok(item) = q.try_get::<String>() {
        q.task_done()?;
        println!("drained {item}");
    }
    q.join();
    std::fs::remove_dir_all(&dir).ok();
    Ok(())
}
