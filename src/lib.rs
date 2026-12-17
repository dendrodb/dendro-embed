//! `dendro-embed` — the embedded database entry point for dendro
//! (parallel to `dendro-gateway` as the server/wire entry point).
//!
//! Two SQL backends are available through [`Backend`]:
//! - [`Backend::Sqlite`] — SQLite-compatible SQL frontend
//! - [`Backend::Duckdb`] — DuckDB SQL frontend (SQLite superset + DuckDB extensions)
//!
//! Both run in-process on the pure-Rust `dendro-session` runtime, use the
//! IR-aligned Statement AST in `dendro-parse` and `dendro-ir` values/columns,
//! and support optional JSON snapshot persistence via [`Database::open`] /
//! [`Connection::open`].  Unsupported SQL constructs fail closed with
//! SQLSTATE `0A000` instead of silently degrading.

use std::fs;
use std::path::{Path, PathBuf};

pub use dendro_ir::wire::{
    ColType, ColumnMeta, Output, OutputSink, PrepareMeta, RecordSet, SqlError, SqlValue,
    WireResult, WireSession,
};
pub use dendro_ir::feedback::{FeedbackKey, FeedbackObservation, StatsFreshness};
pub use dendro_ir::meta::{
    InMemoryMetadataCatalog, MetadataProvider, MetadataSnapshot, ObjectName,
};
pub use dendro_ir::observe::{
    ExecutionProfile, IndexObservation, InMemoryObservability, ObservabilityCapabilities,
    ObservabilityProvider, OperatorStats, QueryObservation, RelationObservation, RewriteContext,
};
pub use dendro_parse::statement::Dialect;
mod runtime;
pub use runtime::{
    ColumnSnapshot, DatabaseSnapshot, SnapshotType, SnapshotValue, TableSnapshot,
};
use runtime::{MemoryDatabase, MemorySession};

/// Embedded execution backend (SQL dialect profile).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Backend {
    /// SQLite-compatible SQL frontend.
    Sqlite,
    /// DuckDB SQL frontend (SQLite superset + DuckDB extensions).
    Duckdb,
}

impl Default for Backend {
    fn default() -> Self {
        Backend::Duckdb
    }
}

impl Backend {
    pub fn name(self) -> &'static str {
        match self {
            Backend::Sqlite => "sqlite",
            Backend::Duckdb => "duckdb",
        }
    }

    pub fn dialect(self) -> Dialect {
        match self {
            Backend::Sqlite => Dialect::Sqlite,
            Backend::Duckdb => Dialect::Duckdb,
        }
    }

    pub fn from_name(name: &str) -> Option<Self> {
        match name.to_ascii_lowercase().as_str() {
            "sqlite" | "sqlite3" => Some(Backend::Sqlite),
            "duckdb" | "duck" => Some(Backend::Duckdb),
            _ => None,
        }
    }
}

/// Convenience value alias (IR value vocabulary).
pub type Value = SqlValue;

/// Owned query result with lightweight accessors.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct QueryResult {
    pub columns: Vec<ColumnMeta>,
    pub rows: Vec<Vec<SqlValue>>,
}

impl From<RecordSet> for QueryResult {
    fn from(rs: RecordSet) -> Self {
        Self {
            columns: rs.columns,
            rows: rs.rows,
        }
    }
}

impl QueryResult {
    pub fn into_recordset(self) -> RecordSet {
        RecordSet {
            columns: self.columns,
            rows: self.rows,
        }
    }

    pub fn column_count(&self) -> usize {
        self.columns.len()
    }

    pub fn row_count(&self) -> usize {
        self.rows.len()
    }

    pub fn column_name(&self, idx: usize) -> &str {
        self.columns
            .get(idx)
            .map(|c| c.name.as_str())
            .unwrap_or("")
    }

    pub fn row(&self, idx: usize) -> Option<&Vec<SqlValue>> {
        self.rows.get(idx)
    }

    pub fn rows(&self) -> &[Vec<SqlValue>] {
        &self.rows
    }

    pub fn is_null(&self, row: usize, col: usize) -> bool {
        self.rows
            .get(row)
            .and_then(|r| r.get(col))
            .is_none_or(|v| matches!(v, SqlValue::Null))
    }

    pub fn get_i64(&self, row: usize, col: usize) -> Option<i64> {
        match self.rows.get(row)?.get(col)? {
            SqlValue::Int64(v) => Some(*v),
            SqlValue::Int32(v) => Some(*v as i64),
            _ => None,
        }
    }

    pub fn get_f64(&self, row: usize, col: usize) -> Option<f64> {
        match self.rows.get(row)?.get(col)? {
            SqlValue::Float64(v) => Some(*v),
            SqlValue::Int64(v) => Some(*v as f64),
            SqlValue::Int32(v) => Some(*v as f64),
            _ => None,
        }
    }

    pub fn get_string(&self, row: usize, col: usize) -> Option<String> {
        match self.rows.get(row)?.get(col)? {
            SqlValue::Utf8(v) => Some(v.clone()),
            _ => None,
        }
    }

    pub fn get_bytes(&self, row: usize, col: usize) -> Option<Vec<u8>> {
        match self.rows.get(row)?.get(col)? {
            SqlValue::Bytes(v) => Some(v.clone()),
            _ => None,
        }
    }
}

/// Shared embedded database handle (catalog shared across connections).
#[derive(Clone)]
pub struct Database {
    inner: MemoryDatabase,
    backend: Backend,
    snapshot_path: Option<PathBuf>,
}

impl Database {
    /// Create an in-memory embedded database for `backend`.
    pub fn memory(backend: Backend) -> WireResult<Self> {
        Ok(Self {
            inner: MemoryDatabase::new(),
            backend,
            snapshot_path: None,
        })
    }

    /// Open a persistent embedded database snapshot at `path` (or create it if
    /// absent). If `path` is an existing directory (or ends with a path
    /// separator), the snapshot file is `dendro.snapshot.json` inside it.
    pub fn open(path: impl AsRef<Path>, backend: Backend) -> WireResult<Self> {
        let raw = path.as_ref();
        let snapshot_path = if raw.is_dir()
            || raw.to_string_lossy().ends_with(std::path::MAIN_SEPARATOR)
        {
            fs::create_dir_all(raw)
                .map_err(|e| SqlError::io(format!("create {}: {e}", raw.display())))?;
            raw.join("dendro.snapshot.json")
        } else {
            raw.to_path_buf()
        };
        let db = Self {
            inner: MemoryDatabase::new(),
            backend,
            snapshot_path: Some(snapshot_path.clone()),
        };
        if snapshot_path.exists() {
            let bytes = fs::read(&snapshot_path).map_err(|e| {
                SqlError::io(format!("read snapshot {}: {e}", snapshot_path.display()))
            })?;
            if !bytes.is_empty() {
                let snapshot: DatabaseSnapshot = serde_json::from_slice(&bytes).map_err(|e| {
                    SqlError::internal(format!(
                        "invalid dendro-embed snapshot {}: {e}",
                        snapshot_path.display()
                    ))
                })?;
                db.inner.load_snapshot(&snapshot)?;
            }
        }
        Ok(db)
    }

    pub fn backend(&self) -> Backend {
        self.backend
    }

    pub fn dialect(&self) -> Dialect {
        self.backend.dialect()
    }

    pub fn path(&self) -> Option<&Path> {
        self.snapshot_path.as_deref()
    }

    pub fn table_names(&self) -> Vec<String> {
        self.inner.table_names()
    }

    /// Open a connection using this backend's SQL dialect.
    pub fn connect(&self) -> Connection {
        Connection {
            db: self.clone(),
            session: self.inner.connect_with_dialect(self.backend.dialect()),
            backend: self.backend,
        }
    }

    /// Capture the current database state.
    pub fn snapshot(&self) -> DatabaseSnapshot {
        self.inner.snapshot()
    }

    /// Unified metadata snapshot (schema, columns, constraints, statistics)
    /// for validation, rewriting and optimization.
    pub fn metadata_snapshot(&self) -> MetadataSnapshot {
        self.inner.metadata_snapshot(self.backend.dialect())
    }

    /// Runtime observability snapshot (relation row counts/freshness).
    pub fn observability_snapshot(&self) -> InMemoryObservability {
        self.inner.observability_snapshot(self.backend.dialect())
    }

    /// Replace the database state and persist it if this database has a path.
    pub fn restore(&self, snapshot: &DatabaseSnapshot) -> WireResult<()> {
        self.inner.load_snapshot(snapshot)?;
        self.persist()
    }

    /// Persist the current snapshot (no-op for in-memory databases).
    pub fn flush(&self) -> WireResult<()> {
        self.persist()
    }

    fn persist(&self) -> WireResult<()> {
        let Some(path) = &self.snapshot_path else {
            return Ok(());
        };
        let snapshot = self.inner.snapshot();
        let bytes = serde_json::to_vec_pretty(&snapshot)
            .map_err(|e| SqlError::internal(format!("encode snapshot: {e}")))?;
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                fs::create_dir_all(parent).map_err(|e| {
                    SqlError::io(format!("create directory {}: {e}", parent.display()))
                })?;
            }
        }
        fs::write(path, bytes)
            .map_err(|e| SqlError::io(format!("write snapshot {}: {e}", path.display())))
    }
}

/// Embedded connection bound to a [`Database`] and one backend dialect.
pub struct Connection {
    db: Database,
    session: MemorySession,
    backend: Backend,
}

impl Connection {
    /// Open a transient in-memory connection.
    pub fn memory(backend: Backend) -> WireResult<Self> {
        Ok(Database::memory(backend)?.connect())
    }

    /// Open a connection to a persistent snapshot path.
    pub fn open(path: impl AsRef<Path>, backend: Backend) -> WireResult<Self> {
        Ok(Database::open(path, backend)?.connect())
    }

    pub fn backend(&self) -> Backend {
        self.backend
    }

    pub fn dialect(&self) -> Dialect {
        self.session.parse_dialect()
    }

    pub fn db(&self) -> &Database {
        &self.db
    }

    /// Execute SQL, returning all outputs (rows/commands).
    pub fn exec(&mut self, sql: &str) -> WireResult<Vec<Output>> {
        let outs = self.session.exec(sql)?;
        self.db.persist()?;
        Ok(outs)
    }

    /// Execute SQL (DDL/DML), returning the total affected row count.
    pub fn execute(&mut self, sql: &str) -> WireResult<u64> {
        let outs = self.session.exec(sql)?;
        let affected = outs
            .iter()
            .map(|out| match out {
                Output::Command { affected, .. } => *affected,
                Output::Rows(_) => 0,
            })
            .sum();
        self.db.persist()?;
        Ok(affected)
    }

    /// Execute a query and return the first result set (or an empty result if
    /// the statement produced no rows).
    pub fn query(&mut self, sql: &str) -> WireResult<QueryResult> {
        let outs = self.session.exec(sql)?;
        let rs = outs
            .into_iter()
            .find_map(|out| match out {
                Output::Rows(rs) => Some(rs),
                Output::Command { .. } => None,
            })
            .unwrap_or_default();
        self.db.persist()?;
        Ok(QueryResult::from(rs))
    }

    /// Execute a query and return the first row, if any.
    pub fn query_row(&mut self, sql: &str) -> WireResult<Option<Vec<SqlValue>>> {
        Ok(self.query(sql)?.rows.into_iter().next())
    }

    /// Execute SQL with a streaming [`OutputSink`] (rows delivered row by row).
    pub fn stream(&mut self, sql: &str, sink: &mut dyn OutputSink) -> WireResult<usize> {
        let count = self.session.exec_stream(sql, sink)?;
        self.db.persist()?;
        Ok(count)
    }

    /// Prepare a statement (empty parameter type hint).
    pub fn prepare(&mut self, name: &str, sql: &str) -> WireResult<PrepareMeta> {
        self.session.prepare(name, sql, &[])
    }

    /// Prepare a statement with parameter type hints.
    pub fn prepare_with_types(
        &mut self,
        name: &str,
        sql: &str,
        hint: &[ColType],
    ) -> WireResult<PrepareMeta> {
        self.session.prepare(name, sql, hint)
    }

    /// Execute a prepared statement.
    pub fn execute_prepared(&mut self, name: &str, params: &[SqlValue]) -> WireResult<Output> {
        let out = self.session.exec_prepared(name, params)?;
        self.db.persist()?;
        Ok(out)
    }

    /// Execute a prepared statement with streaming output.
    pub fn execute_prepared_stream(
        &mut self,
        name: &str,
        params: &[SqlValue],
        sink: &mut dyn OutputSink,
    ) -> WireResult<()> {
        self.session.exec_prepared_stream(name, params, sink)?;
        self.db.persist()?;
        Ok(())
    }

    pub fn close_prepared(&mut self, name: &str) {
        self.session.close_prepared(name);
    }

    pub fn begin(&mut self) -> WireResult<()> {
        self.session.exec("BEGIN")?;
        Ok(())
    }

    pub fn commit(&mut self) -> WireResult<()> {
        self.session.exec("COMMIT")?;
        self.db.persist()?;
        Ok(())
    }

    pub fn rollback(&mut self) -> WireResult<()> {
        self.session.exec("ROLLBACK")?;
        Ok(())
    }

    pub fn txn_status(&self) -> u8 {
        self.session.txn_status()
    }

    pub fn flush(&self) -> WireResult<()> {
        self.db.persist()
    }

    pub fn snapshot(&self) -> DatabaseSnapshot {
        self.db.snapshot()
    }

    /// Unified metadata snapshot (schema, columns, constraints, statistics)
    /// for validation, rewriting and optimization.
    pub fn metadata_snapshot(&self) -> MetadataSnapshot {
        self.db.metadata_snapshot()
    }

    pub fn metadata_catalog(&self) -> InMemoryMetadataCatalog {
        InMemoryMetadataCatalog::from_snapshot(self.metadata_snapshot())
    }

    /// Runtime observability snapshot (relation row counts/freshness).
    pub fn observability_snapshot(&self) -> InMemoryObservability {
        self.db.observability_snapshot()
    }

    pub fn table_names(&self) -> Vec<String> {
        self.db.table_names()
    }
}
