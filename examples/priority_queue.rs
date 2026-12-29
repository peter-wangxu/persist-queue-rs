//! Priority queue: lower `priority` values are served first.
use persist_queue::PriorityQueue;

fn main() -> Result<(), persist_queue::Error> {
    let dir = std::env::temp_dir().join("persist-queue-example-priority");
    let _ = std::fs::remove_dir_all(&dir);

    let q = PriorityQueue::new(&dir)?;
    q.put("background-index", 10)?;
    q.put("user-click", 1)?;
    q.put("flush-logs", 5)?;
    for row in q.queue::<String>()? {
        println!("pending: {:?} priority={}", row.data, row.priority);
    }
    while !q.is_empty() {
        println!("serving {}", q.get::<String>()?);
    }
    std::fs::remove_dir_all(&dir).ok();
    Ok(())
}
