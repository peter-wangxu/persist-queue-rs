//! Persistent dictionary backed by SQLite — port of `persistqueue.pdict`.
//!
//! Keys are strings, values are any `serde` type. The table is
//! `dict_<name>` with a `TEXT PRIMARY KEY` column, exactly as in Python.
//!
//! ```no_run
//! use persist_queue::PDict;
//!
//! let pd = PDict::new("testpath", "testname")?;
//! pd.insert("key1", &123)?;
//! let v: Option<i32> = pd.get("key1")?;
//! assert_eq!(v, Some(123));
//! # Ok::<(), persist_queue::Error>(())
//! ```

use std::path::Path;
use std::time::Duration;

use rusqlite::{params, OptionalExtension};
use serde::Serialize;

use crate::error::Result;
use crate::serializers::{DefaultSerializer, DeserializeOwned, Serializer};
use crate::sqlbase::{is_unique_violation, SQLiteBase, SqlCore};

/// Persistent string-keyed dictionary stored in a SQLite table.
pub struct PDict<S: Serializer = DefaultSerializer> {
    core: SqlCore,
    base: SQLiteBase,
    serializer: S,
}

/// Builder for [`PDict`].
pub struct PDictBuilder<S: Serializer = DefaultSerializer> {
    base: SQLiteBase,
    serializer: S,
}

impl<S: Serializer> PDictBuilder<S> {
    /// Start from `path` and the mandatory table suffix `name`.
    pub fn with_serializer(
        path: impl Into<std::path::PathBuf>,
        name: &str,
        serializer: S,
    ) -> Result<Self> {
        Ok(PDictBuilder {
            base: SQLiteBase::new(path).with_name(name)?,
            serializer,
        })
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

    /// Database file name (Python `db_file_name='data.db'`).
    pub fn db_file_name(mut self, name: impl Into<String>) -> Self {
        self.base = self.base.with_db_file_name(name);
        self
    }

    /// Use a different serializer.
    pub fn serializer<S2: Serializer>(self, serializer: S2) -> PDictBuilder<S2> {
        PDictBuilder {
            base: self.base,
            serializer,
        }
    }

    /// Open (or create) the database and the dictionary table.
    pub fn build(self) -> Result<PDict<S>> {
        PDict::init(self)
    }
}

impl PDict<DefaultSerializer> {
    /// Open (or create) a dictionary with the default serializer.
    pub fn new(path: impl Into<std::path::PathBuf>, name: &str) -> Result<Self> {
        PDict::with_serializer(path, name, DefaultSerializer::default())
    }

    /// Start building a dictionary with the default serializer.
    pub fn builder(
        path: impl Into<std::path::PathBuf>,
        name: &str,
    ) -> Result<PDictBuilder<DefaultSerializer>> {
        PDictBuilder::with_serializer(path, name, DefaultSerializer::default())
    }
}

impl<S: Serializer> PDict<S> {
    /// Open (or create) a dictionary with a custom serializer.
    pub fn with_serializer(
        path: impl Into<std::path::PathBuf>,
        name: &str,
        serializer: S,
    ) -> Result<Self> {
        PDictBuilder::with_serializer(path, name, serializer)?.build()
    }

    /// Start building a dictionary that uses `serializer`.
    pub fn builder_with(
        path: impl Into<std::path::PathBuf>,
        name: &str,
        serializer: S,
    ) -> Result<PDictBuilder<S>> {
        PDictBuilder::with_serializer(path, name, serializer)
    }

    pub(crate) fn init(builder: PDictBuilder<S>) -> Result<Self> {
        let PDictBuilder { base, serializer } = builder;
        let create = format!(
            "CREATE TABLE IF NOT EXISTS {} (key TEXT PRIMARY KEY, data BLOB)",
            base.table_name("dict")
        );
        // PDict is always auto_commit=True (Python hard-codes it).
        let base = base.with_auto_commit(true);
        Ok(PDict {
            core: SqlCore::open(&base, &create)?,
            base,
            serializer,
        })
    }

    /// Connection options (path, name, timeouts, …).
    pub fn base(&self) -> &SQLiteBase {
        &self.base
    }

    /// Directory holding `data.db`.
    pub fn path(&self) -> &Path {
        self.base.path()
    }

    /// Fully quoted table name, e.g. `` `dict_testname` ``.
    pub fn table_name(&self) -> String {
        self.base.table_name("dict")
    }

    /// Store `value` under `key`, replacing any previous value
    /// (Python `pd[key] = value`).
    pub fn insert<T: ?Sized + Serialize>(&self, key: &str, value: &T) -> Result<()> {
        let data = self.serializer.dumps(value)?;
        let conn = self.core.putter();
        let inserted = conn.execute(
            &format!(
                "INSERT INTO {} (key, data) VALUES (?, ?)",
                self.table_name()
            ),
            params![key, data],
        );
        match inserted {
            Ok(_) => Ok(()),
            // Python catches sqlite3.IntegrityError and falls back to UPDATE.
            Err(e) if is_unique_violation(&e) => {
                conn.execute(
                    &format!("UPDATE {} SET data = ? WHERE key = ?", self.table_name()),
                    params![data, key],
                )?;
                Ok(())
            }
            Err(e) => Err(e.into()),
        }
    }

    /// Value stored under `key`, or `None` (Python `pd.get(key)`).
    pub fn get<T: DeserializeOwned>(&self, key: &str) -> Result<Option<T>> {
        match self.select(key)? {
            Some(data) => Ok(Some(self.serializer.loads(&data)?)),
            None => Ok(None),
        }
    }

    /// Value stored under `key`, or `default` (Python `pd.get(key, default)`).
    pub fn get_or<T: DeserializeOwned>(&self, key: &str, default: T) -> Result<T> {
        match self.get(key)? {
            Some(v) => Ok(v),
            None => Ok(default),
        }
    }

    /// `true` when `key` is present (Python `key in pd`).
    pub fn contains_key(&self, key: &str) -> Result<bool> {
        Ok(self.select(key)?.is_some())
    }

    /// Remove `key`; missing keys are ignored (Python `del pd[key]` raises,
    /// but the DELETE is the same statement).
    pub fn remove(&self, key: &str) -> Result<()> {
        self.core.putter().execute(
            &format!("DELETE FROM {} WHERE key = ?", self.table_name()),
            params![key],
        )?;
        Ok(())
    }

    /// Remove `key` and return its value, or `None` when missing
    /// (Python `pd.pop(key)`).
    pub fn pop<T: DeserializeOwned>(&self, key: &str) -> Result<Option<T>> {
        let _action = self.core.action();
        let value = self.get(key)?;
        if value.is_some() {
            self.remove(key)?;
        }
        Ok(value)
    }

    /// Return the value stored under `key`, inserting `default` first when
    /// the key is missing (Python `pd.setdefault(key, default)`).
    pub fn setdefault<T: Serialize + DeserializeOwned + Clone>(
        &self,
        key: &str,
        default: &T,
    ) -> Result<T> {
        let _action = self.core.action();
        match self.get(key)? {
            Some(v) => Ok(v),
            None => {
                self.insert(key, default)?;
                Ok(default.clone())
            }
        }
    }

    /// Store every `(key, value)` pair (Python `pd.update({...})`).
    pub fn update<'a, K, I, T>(&self, pairs: I) -> Result<()>
    where
        K: AsRef<str> + 'a,
        I: IntoIterator<Item = (K, &'a T)>,
        T: Serialize + 'a,
    {
        for (key, value) in pairs {
            self.insert(key.as_ref(), value)?;
        }
        Ok(())
    }

    /// Delete every entry (Python `pd.clear()`).
    pub fn clear(&self) -> Result<()> {
        self.core
            .putter()
            .execute(&format!("DELETE FROM {}", self.table_name()), [])?;
        Ok(())
    }

    /// Number of entries (Python `len(pd)`).
    pub fn len(&self) -> Result<u64> {
        let n = self
            .core
            .count(&format!("SELECT COUNT(key) FROM {}", self.table_name()))?;
        Ok(n.max(0) as u64)
    }

    /// `true` when the dictionary holds no entries.
    pub fn is_empty(&self) -> Result<bool> {
        Ok(self.len()? == 0)
    }

    /// All keys. (Python leaves `keys()` unimplemented; it is trivial here.)
    pub fn keys(&self) -> Result<Vec<String>> {
        let conn = self.core.getter();
        let mut stmt = conn.prepare(&format!("SELECT key FROM {}", self.table_name()))?;
        let rows = stmt.query_map([], |r| r.get::<_, String>(0))?;
        let mut out = Vec::new();
        for k in rows {
            out.push(k?);
        }
        Ok(out)
    }

    /// Close the database connections when the last reference goes away.
    pub fn close(&self) {
        self.core.close()
    }

    fn select(&self, key: &str) -> Result<Option<Vec<u8>>> {
        let conn = self.core.getter();
        let data: Option<Vec<u8>> = conn
            .query_row(
                &format!("SELECT key, data FROM {} WHERE key = ?", self.table_name()),
                params![key],
                |r| r.get(1),
            )
            .optional()?;
        Ok(data)
    }
}
