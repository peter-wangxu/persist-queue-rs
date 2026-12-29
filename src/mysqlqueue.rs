//! MySQL-backed FIFO queue — port of `persistqueue.mysqlqueue`.
//!
//! Rows live in a `queue_<name>` table (`name` defaults to `sql`) with an
//! `AUTO_INCREMENT` key, so the table is shared with the Python
//! implementation when both use a cross-language serializer.
//!
//! ```no_run
//! use persist_queue::MySQLQueue;
//!
//! let q = MySQLQueue::builder("db.example.com", "user", "secret", "jobs")
//!     .name("email")?
//!     .build()?;
//! q.put("send")?;
//! let id = q.put("later")?;
//! assert_eq!(q.get_by_id::<String>(id)?, "later");
//! # Ok::<(), persist_queue::Error>(())
//! ```

use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Condvar, Mutex};
use std::time::{Duration, Instant};

use mysql::prelude::Queryable;
use mysql::{Pool, PooledConn};
use serde::Serialize;

use crate::error::Result;
use crate::serializers::{DefaultSerializer, DeserializeOwned, Serializer};
use crate::sqlbase::{now_timestamp, QueueEntry, RawItem, TICK_FOR_WAIT};

/// MySQL-backed FIFO queue.
///
/// Connections are taken from a pool on every call, so the queue is `Sync`
/// and can be shared by any number of threads.
pub struct MySQLQueue<S: Serializer = DefaultSerializer> {
    pool: Pool,
    table: String,
    auto_commit: bool,
    serializer: S,
    total: AtomicI64,
    cursor: AtomicI64,
    action: Mutex<()>,
    put_gen: Mutex<u64>,
    put_event: Condvar,
}

/// Builder for [`MySQLQueue`] — the keyword arguments of the Python
/// constructor `MySQLQueue(host, user, passwd, db_name, …)`.
#[derive(Debug, Clone)]
pub struct MySQLQueueBuilder<S: Serializer = DefaultSerializer> {
    host: String,
    port: u16,
    user: String,
    passwd: String,
    db_name: String,
    charset: String,
    name: String,
    auto_commit: bool,
    serializer: S,
}

impl<S: Serializer> MySQLQueueBuilder<S> {
    /// Connect to `db_name` on `host` as `user`; other options take the
    /// Python defaults (`port=3306`, `charset="utf8mb4"`, `name="sql"`,
    /// `auto_commit=True`).
    pub fn new(
        host: impl Into<String>,
        user: impl Into<String>,
        passwd: impl Into<String>,
        db_name: impl Into<String>,
        serializer: S,
    ) -> Self {
        MySQLQueueBuilder {
            host: host.into(),
            port: 3306,
            user: user.into(),
            passwd: passwd.into(),
            db_name: db_name.into(),
            charset: "utf8mb4".into(),
            name: "sql".into(),
            auto_commit: true,
            serializer,
        }
    }

    /// Server port (Python `port=3306`).
    pub fn port(mut self, port: u16) -> Self {
        self.port = port;
        self
    }

    /// Table-name suffix; the table is `` `queue_<name>` `` (Python `name=`).
    pub fn name(mut self, name: impl Into<String>) -> Result<Self> {
        let name = name.into();
        if !crate::sqlbase::valid_table_suffix(&name) {
            return Err(crate::Error::InvalidInput(format!(
                "queue name {name:?} may only contain ASCII letters, digits, '_' and '-'"
            )));
        }
        self.name = name;
        Ok(self)
    }

    /// Connection charset (Python `charset='utf8mb4'`). The `mysql` crate
    /// always talks `utf8mb4`, so this is accepted for API parity and
    /// recorded on the builder only.
    pub fn charset(mut self, charset: impl Into<String>) -> Self {
        self.charset = charset.into();
        self
    }

    /// Commit on every write, or defer commits to `task_done`.
    pub fn auto_commit(mut self, auto_commit: bool) -> Self {
        self.auto_commit = auto_commit;
        self
    }

    /// Swap in a different serializer.
    pub fn serializer<S2: Serializer>(self, serializer: S2) -> MySQLQueueBuilder<S2> {
        MySQLQueueBuilder {
            host: self.host,
            port: self.port,
            user: self.user,
            passwd: self.passwd,
            db_name: self.db_name,
            charset: self.charset,
            name: self.name,
            auto_commit: self.auto_commit,
            serializer,
        }
    }

    /// Connect, create the table if needed and open the queue.
    pub fn build(self) -> Result<MySQLQueue<S>> {
        MySQLQueue::init(self)
    }
}

impl MySQLQueue<DefaultSerializer> {
    /// Open a queue with the default serializer and options.
    pub fn new(
        host: impl Into<String>,
        user: impl Into<String>,
        passwd: impl Into<String>,
        db_name: impl Into<String>,
    ) -> Result<Self> {
        MySQLQueue::builder(host, user, passwd, db_name).build()
    }

    /// Start building a queue with the default serializer.
    pub fn builder(
        host: impl Into<String>,
        user: impl Into<String>,
        passwd: impl Into<String>,
        db_name: impl Into<String>,
    ) -> MySQLQueueBuilder<DefaultSerializer> {
        MySQLQueueBuilder::new(host, user, passwd, db_name, DefaultSerializer::default())
    }
}

impl<S: Serializer> MySQLQueue<S> {
    /// Open a queue with a custom serializer and the default options.
    pub fn with_serializer(
        host: impl Into<String>,
        user: impl Into<String>,
        passwd: impl Into<String>,
        db_name: impl Into<String>,
        serializer: S,
    ) -> Result<Self> {
        MySQLQueueBuilder::new(host, user, passwd, db_name, serializer).build()
    }

    /// Start building a queue that uses `serializer`.
    pub fn builder_with(
        host: impl Into<String>,
        user: impl Into<String>,
        passwd: impl Into<String>,
        db_name: impl Into<String>,
        serializer: S,
    ) -> MySQLQueueBuilder<S> {
        MySQLQueueBuilder::new(host, user, passwd, db_name, serializer)
    }

    fn init(cfg: MySQLQueueBuilder<S>) -> Result<Self> {
        let opts = mysql::OptsBuilder::new()
            .ip_or_hostname(Some(cfg.host))
            .tcp_port(cfg.port)
            .user(Some(cfg.user))
            .pass(Some(cfg.passwd))
            .db_name(Some(cfg.db_name));
        let pool = Pool::new(opts)?;
        let table = format!("`queue_{}`", cfg.name);
        let mut conn = pool.get_conn()?;
        // Same handshake as Python: probe the server, create the table.
        conn.query_drop("SELECT VERSION()")?;
        conn.query_drop(create_sql(&table))?;
        drop(conn);

        let q = MySQLQueue {
            pool,
            table,
            auto_commit: cfg.auto_commit,
            serializer: cfg.serializer,
            total: AtomicI64::new(0),
            cursor: AtomicI64::new(0),
            action: Mutex::new(()),
            put_gen: Mutex::new(0),
            put_event: Condvar::new(),
        };
        if !q.auto_commit {
            let head = q.select_head()?;
            q.cursor.store(head.map_or(0, |(id, _, _)| id - 1), Ordering::Relaxed);
        }
        let n = q.count()?;
        q.total.store(n, Ordering::Relaxed);
        Ok(q)
    }

    /// Fully quoted table name, e.g. `` `queue_sql` ``.
    pub fn table_name(&self) -> &str {
        &self.table
    }

    /// Whether writes commit immediately.
    pub fn auto_commit(&self) -> bool {
        self.auto_commit
    }

    /// Put an item at the end of the queue and return its row id.
    pub fn put<T: ?Sized + Serialize>(&self, item: &T) -> Result<i64> {
        let data = self.serializer.dumps(item)?;
        let mut conn = self.conn()?;
        conn.exec_drop(insert_sql(&self.table), (data, now_timestamp()))?;
        let id = conn.last_insert_id() as i64;
        if !self.auto_commit {
            // MySQL sessions are in autocommit mode by default; mirror
            // Python's deferred commit by keeping the row in a transaction
            // is not possible across pooled connections, so commit at once
            // and let `task_done` be the durability barrier for `get`s.
            conn.exec_drop("COMMIT", ())?;
        }
        self.total.fetch_add(1, Ordering::Relaxed);
        self.notify_put();
        Ok(id)
    }

    /// Alias of [`MySQLQueue::put`]; SQL queues are unbounded.
    pub fn try_put<T: ?Sized + Serialize>(&self, item: &T) -> Result<i64> {
        self.put(item)
    }

    /// Remove and return the next item, blocking until one is available.
    pub fn get<T: DeserializeOwned>(&self) -> Result<T> {
        Ok(self.get_raw()?.data)
    }

    /// Remove and return the next item, or [`crate::Error::Empty`] after `timeout`.
    pub fn get_timeout<T: DeserializeOwned>(&self, timeout: Duration) -> Result<T> {
        Ok(self.get_raw_timeout(timeout)?.data)
    }

    /// Remove and return the next item, or [`crate::Error::Empty`] if none.
    pub fn try_get<T: DeserializeOwned>(&self) -> Result<T> {
        Ok(self.try_get_raw()?.data)
    }

    /// Like [`MySQLQueue::get`] but also returns the row id and timestamp.
    pub fn get_raw<T: DeserializeOwned>(&self) -> Result<RawItem<T>> {
        self.get_blocking(None)
    }

    /// Like [`MySQLQueue::get_timeout`] with `raw=True`.
    pub fn get_raw_timeout<T: DeserializeOwned>(&self, timeout: Duration) -> Result<RawItem<T>> {
        self.get_blocking(Some(Instant::now() + timeout))
    }

    /// Like [`MySQLQueue::try_get`] with `raw=True`.
    pub fn try_get_raw<T: DeserializeOwned>(&self) -> Result<RawItem<T>> {
        self.pop_row(None)?.ok_or(crate::Error::Empty)
    }

    /// Fetch (and remove) the row with the given id.
    pub fn get_by_id<T: DeserializeOwned>(&self, id: i64) -> Result<T> {
        Ok(self.get_by_id_raw(id)?.data)
    }

    /// Like [`MySQLQueue::get_by_id`] with `raw=True`.
    pub fn get_by_id_raw<T: DeserializeOwned>(&self, id: i64) -> Result<RawItem<T>> {
        self.pop_row(Some(id))?.ok_or(crate::Error::Empty)
    }

    /// Replace the data of row `id`.
    pub fn update<T: ?Sized + Serialize>(&self, id: i64, item: &T) -> Result<i64> {
        let data = self.serializer.dumps(item)?;
        self.conn()?.exec_drop(update_sql(&self.table), (data, id))?;
        Ok(id)
    }

    /// Replace the data of the row a [`RawItem`] refers to.
    pub fn update_raw<T: Serialize>(&self, raw: &RawItem<T>) -> Result<i64> {
        self.update(raw.pqid, &raw.data)
    }

    /// Persist the deletion of every fetched row (only meaningful with `auto_commit=false`).
    pub fn task_done(&self) -> Result<()> {
        if !self.auto_commit {
            let cursor = self.cursor();
            self.conn()?.exec_drop(delete_sql(&self.table, "<="), (cursor,))?;
        }
        Ok(())
    }

    /// Snapshot of every row still in the table, in insertion order.
    pub fn queue<T: DeserializeOwned>(&self) -> Result<Vec<QueueEntry<T>>> {
        let mut conn = self.conn()?;
        let rows: Vec<(i64, Vec<u8>, f64)> = conn
            .query(format!("SELECT _id, data, timestamp FROM {}", self.table))?;
        let mut out = Vec::with_capacity(rows.len());
        for (id, data, timestamp) in rows {
            out.push(QueueEntry { id, timestamp, data: self.serializer.loads(&data)? });
        }
        Ok(out)
    }

    /// Number of items available to `get`.
    pub fn len(&self) -> u64 {
        self.total.load(Ordering::Relaxed).max(0) as u64
    }

    /// `true` when no item is available.
    pub fn is_empty(&self) -> bool {
        self.total.load(Ordering::Relaxed) <= 0
    }

    /// SQL queues are unbounded, so this is always `false`.
    pub fn is_full(&self) -> bool {
        false
    }

    // ------------------------------------------------------------------
    // Internals
    // ------------------------------------------------------------------

    fn conn(&self) -> Result<PooledConn> {
        Ok(self.pool.get_conn()?)
    }

    fn notify_put(&self) {
        *self.put_gen.lock().unwrap_or_else(crate::sqlbase::poison) += 1;
        self.put_event.notify_all();
    }

    fn get_blocking<T: DeserializeOwned>(&self, deadline: Option<Instant>) -> Result<RawItem<T>> {
        loop {
            if let Some(raw) = self.pop_row(None)? {
                return Ok(raw);
            }
            let wait = match deadline {
                None => TICK_FOR_WAIT,
                Some(d) => {
                    let remaining = d.saturating_duration_since(Instant::now());
                    if remaining.is_zero() {
                        return Err(crate::Error::Empty);
                    }
                    remaining.min(TICK_FOR_WAIT)
                }
            };
            let gen = self.put_gen.lock().unwrap_or_else(crate::sqlbase::poison);
            let (gen, _) = self.put_event.wait_timeout(gen, wait).unwrap_or_else(crate::sqlbase::poison);
            drop(gen);
        }
    }

    fn pop_row<T: DeserializeOwned>(&self, rowid: Option<i64>) -> Result<Option<RawItem<T>>> {
        let _action = self.action.lock().unwrap_or_else(crate::sqlbase::poison);
        let mut conn = self.conn()?;
        let row: Option<(i64, Vec<u8>, f64)> = match rowid {
            Some(id) => conn.exec_first(select_by_id_sql(&self.table), (id,))?,
            None if self.auto_commit => conn.query_first(select_head_sql(&self.table))?,
            None => {
                let cursor = self.cursor();
                conn.exec_first(select_after_sql(&self.table), (cursor,))?
            }
        };
        let Some((id, data, timestamp)) = row else {
            return Ok(None);
        };
        if self.auto_commit {
            conn.exec_drop(delete_sql(&self.table, "="), (id,))?;
        } else {
            self.cursor.store(id, Ordering::Relaxed);
        }
        self.total.fetch_sub(1, Ordering::Relaxed);
        Ok(Some(RawItem { pqid: id, timestamp, data: self.serializer.loads(&data)? }))
    }

    fn select_head(&self) -> Result<Option<(i64, Vec<u8>, f64)>> {
        let row = self.conn()?.query_first(select_head_sql(&self.table))?;
        Ok(row)
    }

    fn count(&self) -> Result<i64> {
        let n: Option<i64> = self.conn()?.query_first(count_sql(&self.table))?;
        Ok(n.unwrap_or(0))
    }

    fn cursor(&self) -> i64 {
        self.cursor.load(Ordering::Relaxed)
    }
}

fn create_sql(table: &str) -> String {
    format!(
        "CREATE TABLE IF NOT EXISTS {table} (_id INTEGER PRIMARY KEY AUTO_INCREMENT, data BLOB, timestamp FLOAT)"
    )
}

fn insert_sql(table: &str) -> String {
    format!("INSERT INTO {table} (data, timestamp) VALUES (?, ?)")
}

fn select_head_sql(table: &str) -> String {
    format!("SELECT _id, data, timestamp FROM {table} ORDER BY _id ASC LIMIT 1")
}

fn select_by_id_sql(table: &str) -> String {
    format!("SELECT _id, data, timestamp FROM {table} WHERE _id = ?")
}

fn select_after_sql(table: &str) -> String {
    format!("SELECT _id, data, timestamp FROM {table} WHERE _id > ? ORDER BY _id ASC LIMIT 1")
}

fn update_sql(table: &str) -> String {
    format!("UPDATE {table} SET data = ? WHERE _id = ?")
}

fn delete_sql(table: &str, op: &str) -> String {
    format!("DELETE FROM {table} WHERE _id {op} ?")
}

fn count_sql(table: &str) -> String {
    format!("SELECT COUNT(_id) FROM {table}")
}
