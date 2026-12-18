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
    ExecutionProfile,
    IndexObservation,
    InMemoryObservability,
    ObservabilityCapabilities,
    ObservabilityProvider,
    OperatorStats,
    QueryObservation,
    RelationObservation,
};
pub use dendro_aef::RewriteContext;
pub use dendro_aef::semantic::{
    PinnedRecordVersion, RecordVersionCarrier, RecordVersioning, SemanticCatalogSnapshot,
    SemanticProvider,
};
pub use dendro_parse::statement::Dialect;
mod runtime;
mod semantic;
mod ffi_dynamic;
mod native_adapter;
pub mod postgres_adapter;
pub mod mysql_adapter;
pub mod duckdb_adapter;
pub mod sqlite_adapter;
pub use semantic::PinnedVersionStore;
pub use sqlite_adapter::{SqliteDatabase, SqliteSession};
pub use postgres_adapter::{PostgresConfig, PostgresDatabase, PostgresSession};
pub use mysql_adapter::{MysqlConfig, MysqlDatabase, MysqlSession};
pub use duckdb_adapter::{DuckdbConfig, DuckdbDatabase, DuckdbSession};
pub use runtime::{
    ColumnSnapshot, DatabaseSnapshot, SnapshotType, SnapshotValue, TableSnapshot,
};
use runtime::{MemoryDatabase, MemorySession};

/// Embedded execution backend (SQL dialect profile).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[derive(Default)]
pub enum Backend {
    /// SQLite-compatible SQL frontend.
    Sqlite,
    /// DuckDB SQL frontend (SQLite superset + DuckDB extensions).
    #[default]
    Duckdb,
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

    /// Inject the database-default semantic provider used for logical
    /// entity/view resolution (physical tables always resolve first).
    pub fn set_semantic_provider(&self, provider: std::sync::Arc<dyn SemanticProvider>) {
        self.inner.set_semantic_provider(provider);
    }

    /// Alias for [`Database::set_semantic_provider`].
    pub fn inject_semantic_provider(&self, provider: std::sync::Arc<dyn SemanticProvider>) {
        self.set_semantic_provider(provider);
    }

    /// Builder-style semantic provider injection.
    pub fn with_semantic_provider(
        self,
        provider: std::sync::Arc<dyn SemanticProvider>,
    ) -> Self {
        self.set_semantic_provider(provider);
        self
    }

    pub fn clear_semantic_provider(&self) {
        self.inner.clear_semantic_provider();
    }

    pub fn semantic_provider(&self) -> Option<std::sync::Arc<dyn SemanticProvider>> {
        self.inner.semantic_provider()
    }

    /// Shared sidecar pinned record/aggregate version carrier.
    pub fn pinned_versions(&self) -> PinnedVersionStore {
        self.inner.pinned_versions()
    }

    /// Pin a fresh record/aggregate instance to the active semantic snapshot.
    pub fn pin_current_snapshot(
        &self,
        object_id: &str,
        record_key: &str,
    ) -> WireResult<PinnedRecordVersion> {
        let version = self.inner.pin_current_snapshot(object_id, record_key)?;
        self.persist()?;
        Ok(version)
    }

    pub fn record_version(
        &self,
        object_id: &str,
        record_key: &str,
    ) -> WireResult<Option<PinnedRecordVersion>> {
        self.inner
            .pinned_versions()
            .record_version(object_id, record_key)
            .map_err(|error| SqlError::new("55000", format!("pinned version carrier: {}", error.message)))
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

    /// Inject a connection-local semantic provider override (takes precedence
    /// over the database default; physical tables still resolve first).
    pub fn set_semantic_provider(&mut self, provider: std::sync::Arc<dyn SemanticProvider>) {
        self.session.set_semantic_provider(provider);
    }

    /// Alias for [`Connection::set_semantic_provider`].
    pub fn inject_semantic_provider(&mut self, provider: std::sync::Arc<dyn SemanticProvider>) {
        self.set_semantic_provider(provider);
    }

    /// Builder-style connection-local semantic provider injection.
    pub fn with_semantic_provider(
        mut self,
        provider: std::sync::Arc<dyn SemanticProvider>,
    ) -> Self {
        self.set_semantic_provider(provider);
        self
    }

    pub fn clear_semantic_provider(&mut self) {
        self.session.clear_semantic_provider();
    }

    pub fn semantic_provider(&self) -> Option<std::sync::Arc<dyn SemanticProvider>> {
        self.session.semantic_provider()
    }

    /// Shared sidecar pinned record/aggregate version carrier.
    pub fn pinned_versions(&self) -> PinnedVersionStore {
        self.session.pinned_versions()
    }

    /// Pin a fresh record/aggregate instance to the connection's active
    /// semantic snapshot and persist the sidecar carrier.
    pub fn pin_current_snapshot(
        &self,
        object_id: &str,
        record_key: &str,
    ) -> WireResult<PinnedRecordVersion> {
        let version = self.session.pin_current_snapshot(object_id, record_key)?;
        self.db.persist()?;
        Ok(version)
    }

    pub fn record_version(
        &self,
        object_id: &str,
        record_key: &str,
    ) -> WireResult<Option<PinnedRecordVersion>> {
        self.session
            .pinned_versions()
            .record_version(object_id, record_key)
            .map_err(|error| SqlError::new("55000", format!("pinned version carrier: {}", error.message)))
    }

    pub fn unpin_record(&self, object_id: &str, record_key: &str) -> WireResult<bool> {
        let removed = self
            .session
            .pinned_versions()
            .unpin_record(object_id, record_key)
            .map_err(|error| SqlError::new("55000", format!("pinned version carrier: {}", error.message)))?;
        if removed {
            self.db.persist()?;
        }
        Ok(removed)
    }

    /// Emitted physical SQL after semantic resolution (returns `sql`
    /// unchanged when no semantic expansion is needed or no provider is set).
    pub fn semantic_rewrite_sql(&self, sql: &str) -> WireResult<String> {
        self.session.semantic_sql_text(sql)
    }

    /// Execute a SELECT query using the pinned version carried for
    /// `(object_id, record_key)`: structure/bindings come from its immutable
    /// snapshot, policies from the current active snapshot.
    pub fn query_pinned(
        &mut self,
        object_id: &str,
        record_key: &str,
        sql: &str,
    ) -> WireResult<QueryResult> {
        let version = self
            .session
            .pinned_versions()
            .record_version(object_id, record_key)
            .map_err(|error| SqlError::new("55000", format!("pinned version carrier: {}", error.message)))?
            .ok_or_else(|| {
                SqlError::new(
                    "42704",
                    format!("no pinned record version for `{object_id}` key `{record_key}`"),
                )
            })?;
        let provider = semantic::pinned_provider_for_version(
            self.session.semantic_provider(),
            &version,
        )?;
        let outs = self.session.exec_with_semantic_provider(sql, provider)?;
        let rs = outs
            .into_iter()
            .find_map(|out| match out {
                Output::Rows(rs) => Some(rs),
                Output::Command { .. } => None,
            })
            .unwrap_or_default();
        Ok(QueryResult::from(rs))
    }

    pub fn table_names(&self) -> Vec<String> {
        self.db.table_names()
    }
}
