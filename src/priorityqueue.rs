//! SQLite-backed priority queue — port of `persistqueue.priorityqueue`.
//!
//! Items are served lowest `priority` first; ties are broken by insertion
//! time, exactly like the Python `ORDER BY priority ASC, timestamp ASC`.

use std::path::Path;
use std::time::{Duration, Instant};

use rusqlite::params;
use serde::Serialize;

use crate::error::Result;
use crate::serializers::{DefaultSerializer, DeserializeOwned, Serializer};
use crate::sqlbase::{now_timestamp, optional, PriorityEntry, RawItem, SQLiteBase, SqlCore};

type Row = (i64, Vec<u8>, f64);

/// SQLite3-based priority queue (table `priority_queue_<name>`).
pub struct PriorityQueue<S: Serializer = DefaultSerializer> {
    core: SqlCore,
    base: SQLiteBase,
    serializer: S,
}

/// Builder for [`PriorityQueue`].
pub struct PriorityQueueBuilder<S: Serializer = DefaultSerializer> {
    base: SQLiteBase,
    serializer: S,
}

impl<S: Serializer> PriorityQueueBuilder<S> {
    /// Start from `path` with the Python defaults and `serializer`.
    pub fn with_serializer(path: impl Into<std::path::PathBuf>, serializer: S) -> Self {
        PriorityQueueBuilder {
            base: SQLiteBase::new(path),
            serializer,
        }
    }

    /// Table-name suffix (Python `name='default'`).
    pub fn name(mut self, name: impl Into<String>) -> Result<Self> {
        self.base = self.base.with_name(name)?;
        Ok(self)
    }

    /// Dedicate a second connection to writes (Python `multithreading=True`).
    pub fn multithreading(mut self, on: bool) -> Self {
        self.base = self.base.with_multithreading(on);
        self
    }

    /// SQLite lock wait timeout (Python `timeout=10.0`).
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.base = self.base.with_timeout(timeout);
        self
    }

    /// Commit on every write (Python `auto_commit=True`).
    pub fn auto_commit(mut self, on: bool) -> Self {
        self.base = self.base.with_auto_commit(on);
        self
    }

    /// Database file name (Python `db_file_name='data.db'`).
    pub fn db_file_name(mut self, name: impl Into<String>) -> Self {
        self.base = self.base.with_db_file_name(name);
        self
    }

    /// Use a different serializer.
    pub fn serializer<S2: Serializer>(self, serializer: S2) -> PriorityQueueBuilder<S2> {
        PriorityQueueBuilder {
            base: self.base,
            serializer,
        }
    }

    /// Open (or create) the database and the queue table.
    pub fn build(self) -> Result<PriorityQueue<S>> {
        PriorityQueue::init(self)
    }
}

impl PriorityQueue<DefaultSerializer> {
    /// Open (or create) a priority queue with the default serializer.
    pub fn new(path: impl Into<std::path::PathBuf>) -> Result<Self> {
        PriorityQueue::with_serializer(path, DefaultSerializer::default())
    }

    /// Start building a priority queue with the default serializer.
    pub fn builder(path: impl Into<std::path::PathBuf>) -> PriorityQueueBuilder<DefaultSerializer> {
        PriorityQueueBuilder::with_serializer(path, DefaultSerializer::default())
    }
}

impl<S: Serializer> PriorityQueue<S> {
    /// Open (or create) a priority queue with a custom serializer.
    pub fn with_serializer(path: impl Into<std::path::PathBuf>, serializer: S) -> Result<Self> {
        PriorityQueueBuilder::with_serializer(path, serializer).build()
    }

    /// Start building a priority queue that uses `serializer`.
    pub fn builder_with(
        path: impl Into<std::path::PathBuf>,
        serializer: S,
    ) -> PriorityQueueBuilder<S> {
        PriorityQueueBuilder::with_serializer(path, serializer)
    }

    pub(crate) fn init(builder: PriorityQueueBuilder<S>) -> Result<Self> {
        let PriorityQueueBuilder { base, serializer } = builder;
        let create = format!(
            "CREATE TABLE IF NOT EXISTS {} (_id INTEGER PRIMARY KEY AUTOINCREMENT, \
             data BLOB, timestamp FLOAT, priority INTEGER)",
            base.table_name(Self::TABLE)
        );
        let q = PriorityQueue {
            core: SqlCore::open(&base, &create)?,
            base,
            serializer,
        };
        if !q.base.auto_commit() {
            let head = q.select_head()?;
            q.core.set_cursor(head.map_or(0, |(id, _, _)| id - 1));
        }
        q.core.set_total(q.core.count(&q.count_sql())?);
        Ok(q)
    }

    /// Connection options (path, name, timeouts, …).
    pub fn base(&self) -> &SQLiteBase {
        &self.base
    }

    /// Directory holding `data.db`.
    pub fn path(&self) -> &Path {
        self.base.path()
    }

    /// Fully quoted table name, e.g. `` `priority_queue_default` ``.
    pub fn table_name(&self) -> String {
        self.base.table_name(Self::TABLE)
    }

    const TABLE: &'static str = "priority_queue";

    /// Put an item with the given priority (lower = served earlier) and
    /// return its row id.
    pub fn put<T: ?Sized + Serialize>(&self, item: &T, priority: i64) -> Result<i64> {
        let data = self.serializer.dumps(item)?;
        let sql = format!(
            "INSERT INTO {} (data, timestamp, priority) VALUES (?, ?, ?)",
            self.table_name()
        );
        let conn = self.core.putter();
        conn.execute(&sql, params![data, now_timestamp(), priority])?;
        let id = conn.last_insert_rowid();
        drop(conn);
        self.core.add_total(1);
        self.core.notify_put();
        Ok(id)
    }

    /// Alias kept for parity with Python's `put_nowait(item, priority=0)`.
    pub fn try_put<T: ?Sized + Serialize>(&self, item: &T, priority: i64) -> Result<i64> {
        self.put(item, priority)
    }

    /// Remove and return the highest-priority item, blocking until available.
    pub fn get<T: DeserializeOwned>(&self) -> Result<T> {
        let row = self.core.get_blocking(None, || self.pop_row(None))?;
        self.serializer.loads(&row.1)
    }

    /// Remove and return the highest-priority item, or [`crate::Error::Empty`] after `timeout`.
    pub fn get_timeout<T: DeserializeOwned>(&self, timeout: Duration) -> Result<T> {
        let row = self
            .core
            .get_blocking(Some(Instant::now() + timeout), || self.pop_row(None))?;
        self.serializer.loads(&row.1)
    }

    /// Remove and return the highest-priority item, or [`crate::Error::Empty`] if none.
    pub fn try_get<T: DeserializeOwned>(&self) -> Result<T> {
        let row = self.pop_row(None)?.ok_or(crate::Error::Empty)?;
        self.serializer.loads(&row.1)
    }

    /// Like [`PriorityQueue::get`] with `raw=True`.
    pub fn get_raw<T: DeserializeOwned>(&self) -> Result<RawItem<T>> {
        let row = self.core.get_blocking(None, || self.pop_row(None))?;
        self.to_raw(row)
    }

    /// Like [`PriorityQueue::try_get`] with `raw=True`.
    pub fn try_get_raw<T: DeserializeOwned>(&self) -> Result<RawItem<T>> {
        let row = self.pop_row(None)?.ok_or(crate::Error::Empty)?;
        self.to_raw(row)
    }

    /// Fetch (and remove) the row with the given id.
    pub fn get_by_id<T: DeserializeOwned>(&self, id: i64) -> Result<T> {
        let row = self.pop_row(Some(id))?.ok_or(crate::Error::Empty)?;
        self.serializer.loads(&row.1)
    }

    /// Replace the data of row `id`.
    pub fn update<T: ?Sized + Serialize>(&self, id: i64, item: &T) -> Result<i64> {
        let data = self.serializer.dumps(item)?;
        let sql = format!("UPDATE {} SET data = ? WHERE _id = ?", self.table_name());
        self.core.putter().execute(&sql, params![data, id])?;
        Ok(id)
    }

    /// Replace the data of the row a [`RawItem`] refers to.
    pub fn update_raw<T: Serialize>(&self, raw: &RawItem<T>) -> Result<i64> {
        self.update(raw.pqid, &raw.data)
    }

    /// Persist the deletion of every fetched row (only meaningful with
    /// `auto_commit=false`).
    pub fn task_done(&self) -> Result<()> {
        if !self.core.auto_commit() {
            let cursor = self.core.cursor();
            let sql = format!("DELETE FROM {} WHERE _id <= ?", self.table_name());
            self.core.putter().execute(&sql, params![cursor])?;
        }
        Ok(())
    }

    /// Snapshot of every row still in the table, priority order.
    pub fn queue<T: DeserializeOwned>(&self) -> Result<Vec<PriorityEntry<T>>> {
        let conn = self.core.getter();
        let mut stmt = conn.prepare(&format!("SELECT * FROM {}", self.table_name()))?;
        let rows = stmt.query_map([], |r| {
            Ok(PriorityEntry::<Vec<u8>> {
                id: r.get(0)?,
                timestamp: r.get(2)?,
                data: r.get(1)?,
                priority: r.get(3)?,
            })
        })?;
        let mut out = Vec::new();
        for row in rows {
            let e = row?;
            out.push(PriorityEntry {
                id: e.id,
                timestamp: e.timestamp,
                data: self.serializer.loads(&e.data)?,
                priority: e.priority,
            });
        }
        Ok(out)
    }

    /// Run `VACUUM`.
    pub fn shrink_disk_usage(&self) -> Result<()> {
        self.core.vacuum()
    }

    /// Number of items available to `get`.
    pub fn len(&self) -> u64 {
        self.core.total().max(0) as u64
    }

    /// `true` when no item is available.
    pub fn is_empty(&self) -> bool {
        self.core.total() <= 0
    }

    /// Priority queues are unbounded, so this is always `false`.
    pub fn is_full(&self) -> bool {
        false
    }

    /// Close the database connections when the last reference goes away.
    pub fn close(&self) {
        self.core.close()
    }

    fn to_raw<T: DeserializeOwned>(&self, row: Row) -> Result<RawItem<T>> {
        Ok(RawItem {
            pqid: row.0,
            timestamp: row.2,
            data: self.serializer.loads(&row.1)?,
        })
    }

    fn pop_row(&self, rowid: Option<i64>) -> Result<Option<Row>> {
        let _action = self.core.action();
        if self.core.auto_commit() {
            let row = match rowid {
                Some(id) if id != 0 => self.select_by_id(id)?,
                _ => self.select_head()?,
            };
            match row {
                Some((id, data, ts)) => {
                    let sql = format!("DELETE FROM {} WHERE _id = ?", self.table_name());
                    self.core.putter().execute(&sql, params![id])?;
                    self.core.add_total(-1);
                    Ok(Some((id, data, ts)))
                }
                None => Ok(None),
            }
        } else {
            let row = match rowid {
                Some(id) if id != 0 => self.select_by_id(id)?,
                _ => self.select_after(self.core.cursor())?,
            };
            match row {
                Some((id, data, ts)) => {
                    self.core.set_cursor(id);
                    self.core.add_total(-1);
                    Ok(Some((id, data, ts)))
                }
                None => Ok(None),
            }
        }
    }

    fn select_head(&self) -> Result<Option<Row>> {
        let conn = self.core.getter();
        let sql = format!(
            "SELECT _id, data, timestamp FROM {} ORDER BY priority ASC, timestamp ASC LIMIT 1",
            self.table_name()
        );
        optional(conn.query_row(&sql, [], row_to_tuple))
    }

    fn select_by_id(&self, id: i64) -> Result<Option<Row>> {
        let conn = self.core.getter();
        let sql = format!(
            "SELECT _id, data, timestamp FROM {} WHERE _id = ?",
            self.table_name()
        );
        optional(conn.query_row(&sql, params![id], row_to_tuple))
    }

    fn select_after(&self, cursor: i64) -> Result<Option<Row>> {
        let conn = self.core.getter();
        let sql = format!(
            "SELECT _id, data, timestamp FROM {} WHERE _id > ? ORDER BY priority ASC, timestamp ASC LIMIT 1",
            self.table_name()
        );
        optional(conn.query_row(&sql, params![cursor], row_to_tuple))
    }

    fn count_sql(&self) -> String {
        format!("SELECT COUNT(_id) FROM {}", self.table_name())
    }
}

fn row_to_tuple(r: &rusqlite::Row<'_>) -> rusqlite::Result<Row> {
    Ok((r.get(0)?, r.get(1)?, r.get(2)?))
}
