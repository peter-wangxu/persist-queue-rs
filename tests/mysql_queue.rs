//! Port of `persistqueue/tests/test_mysqlqueue.py`.
//!
//! The tests need a MySQL server. Set `PERSIST_QUEUE_MYSQL_URL` to a
//! `mysql://user:pass@host:port/db` URL; without it every test is skipped.

#![cfg(feature = "mysql")]

use std::sync::{Arc, Barrier};
use std::thread;
use std::time::Duration;

use persist_queue::serializers::Json;
use persist_queue::{Error, MySQLQueue, RawItem};

fn env() -> Option<(String, String, String, String, u16)> {
    let url = std::env::var("PERSIST_QUEUE_MYSQL_URL").ok()?;
    // mysql://user:pass@host:port/db
    let rest = url.strip_prefix("mysql://")?;
    let (creds, host_db) = rest.split_once('@')?;
    let (user, pass) = creds.split_once(':')?;
    let (host, db) = host_db.rsplit_once('/')?;
    let (host, port) = host.rsplit_once(':').unwrap_or((host, "3306"));
    Some((
        host.to_string(),
        user.to_string(),
        pass.to_string(),
        db.to_string(),
        port.parse().ok()?,
    ))
}

fn drop_table(name: &str) -> Option<()> {
    use mysql::prelude::Queryable;
    let (host, user, pass, db, port) = env()?;
    let opts = mysql::OptsBuilder::new()
        .ip_or_hostname(Some(host))
        .tcp_port(port)
        .user(Some(user))
        .pass(Some(pass))
        .db_name(Some(db));
    let mut conn = mysql::Pool::new(opts).ok()?.get_conn().ok()?;
    conn.query_drop(format!("DROP TABLE IF EXISTS `queue_{name}`"))
        .ok()?;
    Some(())
}

/// Reopen a table without dropping it (for the restart tests).
fn reopen_q(name: &str) -> Option<MySQLQueue> {
    let (host, user, pass, db, port) = env()?;
    Some(
        MySQLQueue::builder(host, user, pass, db)
            .port(port)
            .name(name)
            .ok()?
            .build()
            .expect("connect to MySQL"),
    )
}

fn new_q(name: &str) -> Option<MySQLQueue> {
    let (host, user, pass, db, port) = env()?;
    drop_table(name)?;
    let q = MySQLQueue::builder(host, user, pass, db)
        .port(port)
        .name(name)
        .ok()?
        .build()
        .expect("connect to MySQL");
    Some(q)
}

/// Open a queue on a table dedicated to one test. Rust runs tests in
/// parallel, so every test must own its table.
macro_rules! require_mysql {
    ($q:ident, $table:literal) => {
        let Some($q) = new_q($table) else {
            eprintln!("skipping: PERSIST_QUEUE_MYSQL_URL not set");
            return;
        };
    };
}

#[test]
fn raise_empty_and_full() {
    require_mysql!(q, "raise_empty_and_full");
    assert!(q.try_get::<String>().unwrap_err().is_empty());
    assert!(!q.is_full());
    assert!(q.is_empty());
}

#[test]
fn open_close_single() {
    require_mysql!(q, "open_close_single");
    q.put("var1").unwrap();
    assert_eq!(q.len(), 1);
    assert_eq!(q.get::<String>().unwrap(), "var1");
    assert_eq!(q.len(), 0);
    q.put("var2").unwrap();
    drop(q);
    let q = reopen_q("open_close_single").unwrap();
    assert_eq!(q.get::<String>().unwrap(), "var2");
}

#[test]
fn open_close_1000() {
    require_mysql!(q, "open_close_1000");
    for i in 0..1000 {
        q.put(&format!("var{i}")).unwrap();
    }
    assert_eq!(q.len(), 1000);
    drop(q);
    let q = reopen_q("open_close_1000").unwrap();
    assert_eq!(q.len(), 1000);
    for i in 0..1000 {
        assert_eq!(q.get::<String>().unwrap(), format!("var{i}"));
    }
    assert!(q.try_get::<String>().unwrap_err().is_empty());
}

#[test]
fn get_by_id_raw_update_queue() {
    require_mysql!(q, "get_by_id_raw_update_queue");
    q.put("val1").unwrap();
    let id = q.put("val2").unwrap();
    q.put("val3").unwrap();
    assert_eq!(q.get_by_id::<String>(id).unwrap(), "val2");
    let raw = q.get_raw::<String>().unwrap();
    assert_eq!(raw.data, "val1");
    q.update_raw(&RawItem {
        pqid: raw.pqid,
        timestamp: 0.0,
        data: "ignored".to_string(),
    })
    .unwrap();
    let id = q.put("val4").unwrap();
    q.update(id, &"val5").unwrap();
    let snapshot = q.queue::<String>().unwrap();
    assert_eq!(snapshot.len(), 2);
    assert_eq!(snapshot[1].data, "val5");
}

#[test]
fn task_done_with_restart_no_auto_commit() {
    let Some((host, user, pass, db, port)) = env() else {
        eprintln!("skipping: PERSIST_QUEUE_MYSQL_URL not set");
        return;
    };
    drop_table("nocommit");
    let q = MySQLQueue::builder(host.clone(), user.clone(), pass.clone(), db.clone())
        .port(port)
        .name("nocommit")
        .unwrap()
        .auto_commit(false)
        .build()
        .unwrap();
    for i in 1..=10 {
        q.put(&i).unwrap();
    }
    assert_eq!(q.get::<i32>().unwrap(), 1);
    assert_eq!(q.get::<i32>().unwrap(), 2);
    assert_eq!(q.len(), 8);
    q.task_done().unwrap();
    assert_eq!(q.len(), 8);
    drop(q);
    let q = MySQLQueue::builder(host, user, pass, db)
        .port(port)
        .name("nocommit")
        .unwrap()
        .auto_commit(false)
        .build()
        .unwrap();
    assert_eq!(q.len(), 8);
    assert_eq!(q.get::<i32>().unwrap(), 3);
}

#[test]
fn json_serializer() {
    let Some((host, user, pass, db, port)) = env() else {
        eprintln!("skipping: PERSIST_QUEUE_MYSQL_URL not set");
        return;
    };
    drop_table("jsonq");
    let q = MySQLQueue::builder_with(host, user, pass, db, Json)
        .port(port)
        .name("jsonq")
        .unwrap()
        .build()
        .unwrap();
    let v = serde_json::json!({"a": [1, 2, 3], "b": "x"});
    q.put(&v).unwrap();
    assert_eq!(q.get::<serde_json::Value>().unwrap(), v);
}

#[test]
fn multi_threaded() {
    require_mysql!(q, "multi_threaded");
    let q = Arc::new(q);
    let consumer = {
        let q = q.clone();
        thread::spawn(move || {
            for _ in 0..200 {
                let s: String = q.get().unwrap();
                assert!(s.starts_with("var"));
            }
        })
    };
    let barrier = Arc::new(Barrier::new(4));
    let producers: Vec<_> = (0..4)
        .map(|t| {
            let q = q.clone();
            let barrier = barrier.clone();
            thread::spawn(move || {
                barrier.wait();
                for i in 0..50 {
                    q.put(&format!("var{t}-{i}")).unwrap();
                }
            })
        })
        .collect();
    for p in producers {
        p.join().unwrap();
    }
    consumer.join().unwrap();
    assert_eq!(q.len(), 0);
}

#[test]
fn get_timeout() {
    require_mysql!(q, "get_timeout");
    let start = std::time::Instant::now();
    let err = q
        .get_timeout::<String>(Duration::from_millis(200))
        .unwrap_err();
    assert!(matches!(err, Error::Empty));
    assert!(start.elapsed() >= Duration::from_millis(200));
}

#[test]
fn rejects_invalid_name() {
    let err = MySQLQueue::builder("h", "u", "p", "d")
        .name("bad`name")
        .unwrap_err();
    assert!(matches!(err, Error::InvalidInput(_)));
}
