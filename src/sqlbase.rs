//! Shared plumbing for every SQLite-backed queue — port of `persistqueue.sqlbase`.
//!
//! Python factors the SQL queues through an `SQLBase`/`SQLiteBase` class
//! hierarchy where each subclass overrides `_TABLE_NAME` and `_SQL_*` class
//! attributes. Rust has no inheritance, so the same shape is expressed with
//! composition (`SqlCore` owns the connections and locks) plus a
//! zero-sized [`SqlFlavor`] tag type per table layout.
//!
//! The SQL text, table names (`queue_<name>`, `filo_queue_<name>`, …),
//! column names, `WAL` journal mode and `data.db` file name are all
//! identical to the Python implementation, so both languages can operate on
//! the same database file.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use rusqlite::Connection;
use serde::{Deserialize, Serialize};

use crate::error::{Error, Result};

/// Python's `TICK_FOR_WAIT`: a blocking `get` re-checks the table at least
/// this often, so rows inserted by *other processes* (which cannot wake the
/// in-process condvar) are still picked up.
pub const TICK_FOR_WAIT: Duration = Duration::from_secs(10);

/// Table layout selector — the Rust analog of the `_TABLE_NAME` / `_SQL_*`
/// class attributes a Python subclass overrides.
pub trait SqlFlavor: Send + Sync + 'static {
    /// Table name prefix; the full table is `` `{TABLE}_{name}` ``.
    const TABLE: &'static str;
    /// Counterpart of [`SqlFlavor::TABLE`] for the acknowledgment queues.
    const ACK_TABLE: &'static str;
    /// Newest rows are served first (FILO).
    const REVERSE: bool = false;
    /// Table carries a `UNIQUE (data)` constraint.
    const UNIQUE: bool = false;
}

/// Plain FIFO queue (`queue_<name>` / `ack_queue_<name>`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Fifo;
impl SqlFlavor for Fifo {
    const TABLE: &'static str = "queue";
    const ACK_TABLE: &'static str = "ack_queue";
}

/// Last-in-first-out queue (`filo_queue_<name>` / `ack_filo_queue_<name>`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Filo;
impl SqlFlavor for Filo {
    const TABLE: &'static str = "filo_queue";
    const ACK_TABLE: &'static str = "ack_filo_queue";
    const REVERSE: bool = true;
}

/// Queue that silently drops duplicates (`unique_queue_<name>` /
/// `ack_unique_queue_<name>`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Unique;
impl SqlFlavor for Unique {
    const TABLE: &'static str = "unique_queue";
    const ACK_TABLE: &'static str = "ack_unique_queue";
    const UNIQUE: bool = true;
}

/// Item together with its row id and timestamp — what Python's
/// `get(raw=True)` returns as `{'pqid': …, 'data': …, 'timestamp': …}`.
///
/// Pass `raw.pqid` to `ack`/`nack`/`update`, or `update_raw(&raw)` directly.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RawItem<T> {
    /// Row id (`_id` column). Python calls it `pqid`.
    pub pqid: i64,
    /// Wall-clock time the row was inserted (seconds since the epoch).
    pub timestamp: f64,
    /// The deserialized item.
    pub data: T,
}

/// Row returned by [`crate::SQLiteQueue::queue`]
/// (Python `{'id': …, 'data': …, 'timestamp': …}`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct QueueEntry<T> {
    /// Row id.
    pub id: i64,
    /// Wall-clock time the row was inserted.
    pub timestamp: f64,
    /// The deserialized item.
    pub data: T,
}

/// Row returned by [`crate::PriorityQueue::queue`], which also carries the
/// priority column.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PriorityEntry<T> {
    /// Row id.
    pub id: i64,
    /// Wall-clock time the row was inserted.
    pub timestamp: f64,
    /// The deserialized item.
    pub data: T,
    /// Lower values are served first.
    pub priority: i64,
}

/// Connection + lock state shared by all SQL queue families.
///
/// Python keeps `_getter` and `_putter` connections, a `tran_lock`, an
/// `action_lock`, a `put_event` and the `total`/`cursor` counters; this is
/// the same set expressed with Rust synchronisation primitives.
pub(crate) struct SqlCore {
    getter: Arc<Mutex<Connection>>,
    putter: Arc<Mutex<Connection>>,
    auto_commit: bool,
    total: AtomicI64,
    cursor: AtomicI64,
    /// Serialises multi-step read/modify/write sequences (`_pop`).
    action_lock: Mutex<()>,
    /// Incremented on every `put`; paired with `put_event`.
    put_gen: Mutex<u64>,
    put_event: Condvar,
}

impl SqlCore {
    /// Open the database described by `base` and create `table` with `create_sql`.
    pub(crate) fn open(base: &SQLiteBase, create_sql: &str) -> Result<Self> {
        let getter = Arc::new(Mutex::new(new_connection(base)?));
        {
            let conn = getter.lock().unwrap_or_else(poison);
            conn.execute_batch(create_sql)?;
        }
        let putter = if base.multithreading && !base.is_memory() {
            Arc::new(Mutex::new(new_connection(base)?))
        } else {
            getter.clone()
        };
        Ok(SqlCore {
            getter,
            putter,
            auto_commit: base.auto_commit(),
            total: AtomicI64::new(0),
            cursor: AtomicI64::new(0),
            action_lock: Mutex::new(()),
            put_gen: Mutex::new(0),
            put_event: Condvar::new(),
        })
    }

    pub(crate) fn auto_commit(&self) -> bool {
        self.auto_commit
    }

    pub(crate) fn getter(&self) -> MutexGuard<'_, Connection> {
        self.getter.lock().unwrap_or_else(poison)
    }

    /// Lock the writer connection. Never call while holding the getter guard
    /// — both may be the same underlying mutex.
    pub(crate) fn putter(&self) -> MutexGuard<'_, Connection> {
        self.putter.lock().unwrap_or_else(poison)
    }

    pub(crate) fn action(&self) -> MutexGuard<'_, ()> {
        self.action_lock.lock().unwrap_or_else(poison)
    }

    pub(crate) fn total(&self) -> i64 {
        self.total.load(Ordering::Relaxed)
    }

    pub(crate) fn set_total(&self, v: i64) {
        self.total.store(v, Ordering::Relaxed)
    }

    pub(crate) fn add_total(&self, delta: i64) {
        self.total.fetch_add(delta, Ordering::Relaxed);
    }

    pub(crate) fn cursor(&self) -> i64 {
        self.cursor.load(Ordering::Relaxed)
    }

    pub(crate) fn set_cursor(&self, v: i64) {
        self.cursor.store(v, Ordering::Relaxed)
    }

    /// Signal waiting consumers that a row was inserted (Python `put_event.set()`).
    pub(crate) fn notify_put(&self) {
        *self.put_gen.lock().unwrap_or_else(poison) += 1;
        self.put_event.notify_all();
    }

    /// Block until a `put` happens or `timeout` elapses.
    fn wait_put(&self, timeout: Duration) {
        let gen = self.put_gen.lock().unwrap_or_else(poison);
        let (gen, _) = self
            .put_event
            .wait_timeout(gen, timeout)
            .unwrap_or_else(poison);
        drop(gen);
    }

    /// Run `pop` until it yields a row, the optional deadline passes, or
    /// `should_stop` says there is nothing worth waiting for.
    pub(crate) fn get_blocking<T>(
        &self,
        deadline: Option<Instant>,
        mut pop: impl FnMut() -> Result<Option<T>>,
    ) -> Result<T> {
        loop {
            if let Some(v) = pop()? {
                return Ok(v);
            }
            let wait = match deadline {
                None => TICK_FOR_WAIT,
                Some(d) => {
                    let remaining = d.saturating_duration_since(Instant::now());
                    if remaining.is_zero() {
                        return Err(Error::Empty);
                    }
                    remaining.min(TICK_FOR_WAIT)
                }
            };
            self.wait_put(wait);
        }
    }

    /// `SELECT COUNT(key_column) FROM table` — Python's `_count`.
    pub(crate) fn count(&self, sql: &str) -> Result<i64> {
        let conn = self.getter();
        let n: i64 = conn.query_row(sql, [], |r| r.get(0))?;
        Ok(n)
    }

    /// `VACUUM` (Python `shrink_disk_usage`).
    pub(crate) fn vacuum(&self) -> Result<()> {
        self.putter().execute_batch("VACUUM")?;
        Ok(())
    }

    pub(crate) fn close(&self) {
        // Connections close when the last `Arc` is dropped; nothing to do
        // here beyond keeping the API parity with Python's `close()`.
    }
}

/// Connection options shared by every SQLite-backed queue — the keyword
/// arguments of Python's `SQLiteBase.__init__`.
///
/// Every setter consumes and returns `self`, so it doubles as the builder
/// you get from `…Queue::builder(path)`.
#[derive(Debug, Clone)]
pub struct SQLiteBase {
    path: PathBuf,
    name: String,
    multithreading: bool,
    timeout: Duration,
    auto_commit: bool,
    db_file_name: String,
}

impl SQLiteBase {
    /// Options with the Python defaults: `name="default"`,
    /// `multithreading=False`, `timeout=10.0`, `auto_commit=True`,
    /// `db_file_name="data.db"`.
    pub fn new(path: impl Into<PathBuf>) -> Self {
        SQLiteBase {
            path: path.into(),
            name: "default".to_string(),
            multithreading: false,
            timeout: Duration::from_secs(10),
            auto_commit: true,
            db_file_name: "data.db".to_string(),
        }
    }

    /// Directory holding the database file (created if missing). The special
    /// path `:memory:` opens an in-memory database instead.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Suffix of the table name: the table is `` `{TABLE}_{name}` ``.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Whether a second connection is dedicated to writes.
    pub fn multithreading(&self) -> bool {
        self.multithreading
    }

    /// How long SQLite waits for a lock before returning `SQLITE_BUSY`.
    pub fn timeout(&self) -> Duration {
        self.timeout
    }

    /// Whether every `INSERT`/`DELETE` is committed immediately.
    pub fn auto_commit(&self) -> bool {
        self.auto_commit
    }

    /// File name of the SQLite database inside [`SQLiteBase::path`].
    pub fn db_file_name(&self) -> &str {
        &self.db_file_name
    }

    /// `true` for the `:memory:` pseudo-path.
    pub fn is_memory(&self) -> bool {
        self.path == Path::new(":memory:")
    }

    /// Full path of the database file (meaningless for in-memory databases).
    pub fn db_path(&self) -> PathBuf {
        self.path.join(&self.db_file_name)
    }

    /// Set the table-name suffix (Python `name=`).
    pub fn with_name(mut self, name: impl Into<String>) -> Result<Self> {
        let name = name.into();
        if !valid_table_suffix(&name) {
            return Err(Error::InvalidInput(format!(
                "queue name {name:?} may only contain ASCII letters, digits, '_' and '-'"
            )));
        }
        self.name = name;
        Ok(self)
    }

    /// Use a dedicated writer connection (Python `multithreading=True`).
    pub fn with_multithreading(mut self, multithreading: bool) -> Self {
        self.multithreading = multithreading;
        self
    }

    /// Lock wait timeout (Python `timeout=10.0`).
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// Commit on every write (Python `auto_commit=True`), or defer the
    /// deletion of fetched rows to `task_done`.
    pub fn with_auto_commit(mut self, auto_commit: bool) -> Self {
        self.auto_commit = auto_commit;
        self
    }

    /// Database file name (Python `db_file_name=`).
    pub fn with_db_file_name(mut self, db_file_name: impl Into<String>) -> Self {
        self.db_file_name = db_file_name.into();
        self
    }

    /// `` `{table}_{name}` `` — exactly how Python quotes table names.
    pub(crate) fn table_name(&self, table: &str) -> String {
        format!("`{table}_{}`", self.name)
    }
}

fn new_connection(base: &SQLiteBase) -> Result<Connection> {
    let conn = if base.is_memory() {
        Connection::open_in_memory()?
    } else {
        std::fs::create_dir_all(&base.path)?;
        Connection::open(base.db_path())?
    };
    conn.busy_timeout(base.timeout)?;
    conn.pragma_update(None, "journal_mode", "WAL")?;
    Ok(conn)
}

/// `true` when the error is a `UNIQUE`/`PRIMARY KEY` constraint violation
/// (Python `sqlite3.IntegrityError`).
pub(crate) fn is_unique_violation(err: &rusqlite::Error) -> bool {
    matches!(
        err,
        rusqlite::Error::SqliteFailure(e, _)
            if e.code == rusqlite::ffi::ErrorCode::ConstraintViolation
    )
}

pub(crate) fn valid_table_suffix(name: &str) -> bool {
    !name.is_empty()
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
}

pub(crate) fn poison<T>(e: PoisonError<T>) -> T {
    e.into_inner()
}

/// Seconds since the Unix epoch as `f64` (Python `time.time()`).
pub(crate) fn now_timestamp() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}

/// Maps `QueryReturnedNoRows` to `None`.
pub(crate) fn optional<T>(r: std::result::Result<T, rusqlite::Error>) -> Result<Option<T>> {
    match r {
        Ok(v) => Ok(Some(v)),
        Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
        Err(e) => Err(e.into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn table_name_matches_python_quoting() {
        let base = SQLiteBase::new("/tmp/x").with_name("myq").unwrap();
        assert_eq!(base.table_name("queue"), "`queue_myq`");
        assert_eq!(base.db_path(), PathBuf::from("/tmp/x/data.db"));
        assert!(!base.is_memory());
        assert!(SQLiteBase::new(":memory:").is_memory());
    }

    #[test]
    fn rejects_injectable_names() {
        assert!(SQLiteBase::new("/tmp/x").with_name("ok-name_1").is_ok());
        assert!(SQLiteBase::new("/tmp/x").with_name("bad`name").is_err());
        assert!(SQLiteBase::new("/tmp/x")
            .with_name("a; DROP TABLE t")
            .is_err());
        assert!(SQLiteBase::new("/tmp/x").with_name("").is_err());
    }
}
