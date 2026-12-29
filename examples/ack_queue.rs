//! Acknowledgment queue: get → ack / nack / ack_failed, resume, and cleanup.
use persist_queue::{AckStatus, SQLiteAckQueue};

fn main() -> Result<(), persist_queue::Error> {
    let dir = std::env::temp_dir().join("persist-queue-example-ack");
    let _ = std::fs::remove_dir_all(&dir);

    let q = SQLiteAckQueue::new(&dir)?;
    for job in ["resize", "thumbnail", "upload"] {
        q.put(job)?;
    }

    // Process each job and settle it.
    let item = q.get_raw::<String>()?;
    q.ack(item.pqid)?; // done

    let item = q.get_raw::<String>()?;
    q.nack(item.pqid)?; // retry later: back to Ready

    let item = q.get_raw::<String>()?;
    q.ack_failed(item.pqid)?; // give up: parked as AckFailed

    println!(
        "ready={} unack={} acked={} ack_failed={}",
        q.ready_count()?,
        q.unack_count()?,
        q.acked_count()?,
        q.ack_failed_count()?
    );
    for row in q.queue::<String>()? {
        println!("  row {} {:?} status={}", row.id, row.data, row.status);
    }

    // The nacked job is served again.
    let again = q.get::<String>()?;
    println!("requeued job = {again}");
    q.ack_value(&again)?;

    // Rows fetched but never settled are re-queued on the next open.
    q.put("orphan")?;
    let _ = q.get_raw::<String>()?;
    drop(q);
    let q = SQLiteAckQueue::builder(&dir).auto_resume(true).build()?;
    assert_eq!(q.get::<String>()?, "orphan");

    // Keep only the most recent acked rows; AckFailed rows go too.
    q.clear_acked_data(0, 1, true)?;
    let statuses: Vec<i64> = q.queue::<String>()?.iter().map(|r| r.status).collect();
    println!("after clear_acked_data: {statuses:?}");
    assert!(!statuses.contains(&AckStatus::AckFailed.as_i64()));
    assert_eq!(
        statuses
            .iter()
            .filter(|s| **s == AckStatus::Acked.as_i64())
            .count(),
        1
    );
    std::fs::remove_dir_all(&dir).ok();
    Ok(())
}
