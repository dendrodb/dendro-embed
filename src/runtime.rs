#![allow(dead_code)]
//! Embedded in-memory SQL runtime for `dendro-embed` (SQLite/DuckDB dialect backends).
//!
//! This crate is intentionally not named `dendro-engine` (too broad for a
//! database system) or `dendro-frontend` (reserved for parsing/normalization
//! in `dendro-parse`): it owns one session-scoped execution runtime — an
//! in-memory catalog, DDL/DML/query evaluation, transaction snapshots,
//! prepared statements and cancellation polling — implementing the wire
//! `WireSession` contract over the IR-aligned Statement AST.

use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};
use std::sync::{Arc, Mutex, RwLock};

use dendro_parse::parse_to_ssa;
use dendro_parse::statement::{
    parse_statements, Attr, CreateTable, Delete, Dialect, Expr, Insert, JoinKind, Module,
    Operation, OrderItem, Query, Script, SelectItem, Stmt, TableRef, Type, Update, ValueDef,
};
use dendro_ir::feedback::StatsFreshness;
use dendro_ir::meta::{
    ColumnDialectAttrs, ColumnMetadata, ConstraintDialectAttrs, ConstraintKind, InMemoryMetadataCatalog,
    ConstraintMetadata, DuckdbColumnAttrs, DuckdbConstraintAttrs, DuckdbRelationAttrs,
    DuckdbSchemaAttrs, MetadataSnapshot, MysqlColumnAttrs, MysqlConstraintAttrs,
    MysqlRelationAttrs, MysqlSchemaAttrs, Nullable, ObjectName, PgColumnAttrs,
    PgConstraintAttrs, PgRelationAttrs, PgSchemaAttrs, RelationDialectAttrs, RelationKind,
    RelationMeta, RelationMetadata, RelationStatistics, SchemaDialectAttrs, SchemaMeta, SqlType,
    SqliteColumnAttrs, SqliteConstraintAttrs, SqliteRelationAttrs, SqliteSchemaAttrs,
};
use dendro_ir::observe::{
    InMemoryObservability,
    ObservabilityCapabilities,
    RelationObservation,
};
use dendro_aef::RewriteContext;
use dendro_aef::semantic::{PinnedRecordVersion, SemanticProvider};
use dendro_ir::wire::{
    days_from_civil, to_text, ColType, ColumnMeta, Output, PrepareMeta,
    RecordSet, SqlValue, WireResult, WireSession,
};
use dendro_ir::wire::{SqlDialect, SqlError};
use serde::{Deserialize, Serialize};

use crate::semantic::{
    pin_current_snapshot, transaction_provider_for_snapshot, PinnedVersionStore,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum UnaryOp {
    Neg,
    Pos,
    Not,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum BinOp {
    Add,
    Sub,
    Mul,
    Div,
    Mod,
    Concat,
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    NullSafeEq,
    And,
    Or,
}

// ---------------------------------------------------------------------------
// Public database / session handles
// ---------------------------------------------------------------------------

type Catalog = BTreeMap<String, Table>;

/// Shared in-memory database handle used to create per-connection sessions.
#[derive(Clone, Default)]
pub struct MemoryDatabase {
    catalog: Arc<Mutex<Catalog>>,
    /// Database-default semantic provider; connection-level overrides are
    /// session-local.  Shared so a `Database::set_semantic_provider` call is
    /// visible to existing connections that have no override.
    semantic_provider: Arc<RwLock<Option<Arc<dyn SemanticProvider>>>>,
    /// Sidecar pinned record/aggregate version carrier shared by connections.
    pinned_versions: PinnedVersionStore,
}

impl MemoryDatabase {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn connect(&self) -> MemorySession {
        self.connect_with_dialect(Dialect::Pg)
    }

    /// Connect a session using an explicit statement dialect (used by the
    /// embedded entry: Sqlite / Duckdb as well as wire Pg / Mysql).
    pub fn connect_with_dialect(&self, dialect: Dialect) -> MemorySession {
        MemorySession {
            catalog: self.catalog.clone(),
            dialect,
            user: "dendro".to_string(),
            cancel: Arc::new(AtomicBool::new(false)),
            prepared: HashMap::new(),
            txn: None,
            txn_failed: false,
            vars: BTreeMap::new(),
            semantic_provider: self.semantic_provider.clone(),
            semantic_override: None,
            pinned_versions: self.pinned_versions.clone(),
            txn_semantic_snapshot: None,
        }
    }

    /// Session factory for `dendro-pgwire` / `dendro-mywire`.
    pub fn factory(&self) -> Arc<dyn Fn() -> Box<dyn WireSession> + Send + Sync> {
        let db = self.clone();
        Arc::new(move || Box::new(db.connect()) as Box<dyn WireSession>)
    }

    pub fn table_names(&self) -> Vec<String> {
        let guard = lock_catalog(&self.catalog);
        guard.values().map(|table| table.name.clone()).collect()
    }

    pub fn set_semantic_provider(&self, provider: Arc<dyn SemanticProvider>) {
        let mut guard = self
            .semantic_provider
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *guard = Some(provider);
    }

    pub fn clear_semantic_provider(&self) {
        let mut guard = self
            .semantic_provider
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *guard = None;
    }

    pub fn semantic_provider(&self) -> Option<Arc<dyn SemanticProvider>> {
        self.semantic_provider
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    pub fn pinned_versions(&self) -> PinnedVersionStore {
        self.pinned_versions.clone()
    }

    pub fn pin_current_snapshot(
        &self,
        object_id: &str,
        record_key: &str,
    ) -> WireResult<PinnedRecordVersion> {
        pin_current_snapshot(
            self.semantic_provider(),
            &self.pinned_versions,
            object_id,
            record_key,
        )
    }

    /// Unified rich metadata snapshot for the embedded catalog
    /// (`dendro_ir::meta::MetadataSnapshot`) consumed by validation/rewrite/
    /// optimizer and `InMemoryMetadataCatalog`.
    pub fn metadata_snapshot(&self, dialect: Dialect) -> MetadataSnapshot {
        let guard = lock_catalog(&self.catalog);
        metadata_snapshot_from_catalog(&guard, dialect)
    }

    /// Runtime observability snapshot (relation row counts/freshness) for
    /// rewrite/adaptive consumers.
    pub fn observability_snapshot(&self, dialect: Dialect) -> InMemoryObservability {
        let guard = lock_catalog(&self.catalog);
        observability_snapshot_from_catalog(&guard, dialect)
    }
}

fn metadata_snapshot_from_catalog(catalog: &Catalog, dialect: Dialect) -> MetadataSnapshot {
    let mut relations = Vec::new();
    for table in catalog.values() {
        let columns: Vec<ColumnMetadata> = table
            .columns
            .iter()
            .enumerate()
            .map(|(ordinal, column)| ColumnMetadata {
                name: column.name.clone(),
                ordinal: ordinal as u32,
                data_type: snapshot_type_to_sql(column.ty),
                raw_type: String::new(),
                nullable: if column.nullable {
                    Nullable::Yes
                } else {
                    Nullable::No
                },
                default: column.default.as_ref().and_then(default_sql_text),
                generated: false,
                generation_expression: None,
                identity: None,
                auto_increment: column.auto_increment,
                collation: None,
                charset: None,
                comment: None,
                hidden: false,
                primary_key: table.primary_key.contains(&ordinal),
                dialect: Some(column_dialect_attrs(dialect)),
                extra: BTreeMap::new(),
            })
            .collect();
        let mut constraints = Vec::new();
        if !table.primary_key.is_empty() {
            constraints.push(ConstraintMetadata {
                name: Some(format!("{}_pkey", table.name)),
                kind: ConstraintKind::PrimaryKey,
                columns: table
                    .primary_key
                    .iter()
                    .filter_map(|&i| table.columns.get(i).map(|c| c.name.clone()))
                    .collect(),
                referenced: None,
                expression: None,
                deferrable: false,
                initially_deferred: false,
                enforced: Some(true),
                validated: Some(true),
                comment: None,
                dialect: Some(constraint_dialect_attrs(dialect)),
                options: BTreeMap::new(),
            });
        }
        for (index, key) in table.unique_keys.iter().enumerate() {
            constraints.push(ConstraintMetadata {
                name: Some(format!("{}_key_{}", table.name, index + 1)),
                kind: ConstraintKind::Unique,
                columns: key
                    .iter()
                    .filter_map(|&i| table.columns.get(i).map(|c| c.name.clone()))
                    .collect(),
                referenced: None,
                expression: None,
                deferrable: false,
                initially_deferred: false,
                enforced: Some(true),
                validated: Some(true),
                comment: None,
                dialect: Some(constraint_dialect_attrs(dialect)),
                options: BTreeMap::new(),
            });
        }
        let row_count = table.rows.len() as u64;
        relations.push(RelationMetadata {
            relation: RelationMeta {
                name: ObjectName::qualified("main", table.name.clone()),
                kind: RelationKind::Table,
                row_count_estimate: Some(row_count),
                dialect: Some(relation_dialect_attrs(dialect)),
                ..Default::default()
            },
            columns,
            constraints,
            indexes: Vec::new(),
            triggers: Vec::new(),
            statistics: Some(RelationStatistics {
                row_count: Some(row_count),
                ..Default::default()
            }),
            sources: vec![format!("introspect:{}", dialect.name())],
            options: BTreeMap::new(),
        });
    }
    let mut snapshot = MetadataSnapshot::new(dialect);
    snapshot.schemas.push(SchemaMeta {
        name: "main".to_string(),
        dialect: Some(schema_dialect_attrs(dialect)),
        ..Default::default()
    });
    snapshot.relations = relations;
    snapshot
}

fn observability_snapshot_from_catalog(
    catalog: &Catalog,
    dialect: Dialect,
) -> InMemoryObservability {
    let mut obs =
        InMemoryObservability::new().with_capabilities(ObservabilityCapabilities {
            server_version: Some(format!("dendro-embed-{}", dialect.name())),
            runtime_relation_stats: true,
            ..Default::default()
        });
    for table in catalog.values() {
        let rows = table.rows.len() as u64;
        obs.record_relation(RelationObservation {
            relation: ObjectName::qualified("main", table.name.clone()),
            estimated_rows: Some(rows),
            live_rows: Some(rows),
            stats_freshness: Some(StatsFreshness::new(rows, rows, 0.1)),
            ..Default::default()
        });
    }
    obs
}

fn schema_dialect_attrs(dialect: Dialect) -> SchemaDialectAttrs {
    match dialect {
        Dialect::Pg => SchemaDialectAttrs::Pg(PgSchemaAttrs::default()),
        Dialect::Mysql => SchemaDialectAttrs::Mysql(MysqlSchemaAttrs::default()),
        Dialect::Sqlite => SchemaDialectAttrs::Sqlite(SqliteSchemaAttrs::default()),
        Dialect::Duckdb => SchemaDialectAttrs::Duckdb(DuckdbSchemaAttrs::default()),
    }
}

fn relation_dialect_attrs(dialect: Dialect) -> RelationDialectAttrs {
    match dialect {
        Dialect::Pg => RelationDialectAttrs::Pg(PgRelationAttrs::default()),
        Dialect::Mysql => RelationDialectAttrs::Mysql(MysqlRelationAttrs::default()),
        Dialect::Sqlite => RelationDialectAttrs::Sqlite(SqliteRelationAttrs::default()),
        Dialect::Duckdb => RelationDialectAttrs::Duckdb(DuckdbRelationAttrs::default()),
    }
}

fn column_dialect_attrs(dialect: Dialect) -> ColumnDialectAttrs {
    match dialect {
        Dialect::Pg => ColumnDialectAttrs::Pg(PgColumnAttrs::default()),
        Dialect::Mysql => ColumnDialectAttrs::Mysql(MysqlColumnAttrs::default()),
        Dialect::Sqlite => ColumnDialectAttrs::Sqlite(SqliteColumnAttrs::default()),
        Dialect::Duckdb => ColumnDialectAttrs::Duckdb(DuckdbColumnAttrs::default()),
    }
}

fn constraint_dialect_attrs(dialect: Dialect) -> ConstraintDialectAttrs {
    match dialect {
        Dialect::Pg => ConstraintDialectAttrs::Pg(PgConstraintAttrs::default()),
        Dialect::Mysql => ConstraintDialectAttrs::Mysql(MysqlConstraintAttrs::default()),
        Dialect::Sqlite => ConstraintDialectAttrs::Sqlite(SqliteConstraintAttrs::default()),
        Dialect::Duckdb => ConstraintDialectAttrs::Duckdb(DuckdbConstraintAttrs::default()),
    }
}

fn snapshot_type_to_sql(ty: ColType) -> SqlType {
    match ty {
        ColType::Bool => SqlType::Bool,
        ColType::Int32 => SqlType::Int {
            bits: 32,
            signed: true,
        },
        ColType::Int64 => SqlType::Int {
            bits: 64,
            signed: true,
        },
        ColType::Float64 => SqlType::Float { bits: 64 },
        ColType::Utf8 => SqlType::Text {
            max: None,
            padded: false,
        },
        ColType::Bytes => SqlType::Bytes { max: None },
        ColType::Date32 => SqlType::Date,
        ColType::TimestampMs => SqlType::Timestamp {
            instant: true,
            precision: Some(3),
        },
    }
}

fn default_sql_text(value: &SqlValue) -> Option<String> {
    match value {
        SqlValue::Null => None,
        SqlValue::Bool(v) => Some(if *v { "TRUE" } else { "FALSE" }.to_string()),
        SqlValue::Int32(v) => Some(v.to_string()),
        SqlValue::Int64(v) => Some(v.to_string()),
        SqlValue::Float64(v) => Some(v.to_string()),
        SqlValue::Utf8(v) => Some(format!("'{}'", v.replace('\'', "''"))),
        SqlValue::Bytes(v) => {
            let mut out = String::from("X'");
            for byte in v {
                use std::fmt::Write as _;
                let _ = write!(out, "{byte:02X}");
            }
            out.push('\'');
            Some(out)
        }
        SqlValue::Date32(v) => Some(v.to_string()),
        SqlValue::TimestampMs(v) => Some(v.to_string()),
    }
}

/// Serializable in-memory database snapshot (used by the embedded entry for
/// file persistence and diagnostics).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum SnapshotType {
    Bool,
    Int32,
    Int64,
    Float64,
    Utf8,
    Bytes,
    Date32,
    TimestampMs,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "kind", content = "value")]
pub enum SnapshotValue {
    Null,
    Bool(bool),
    Int32(i32),
    Int64(i64),
    Float64(f64),
    Utf8(String),
    Bytes(Vec<u8>),
    Date32(i32),
    TimestampMs(i64),
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ColumnSnapshot {
    pub name: String,
    pub ty: SnapshotType,
    pub nullable: bool,
    pub default: Option<SnapshotValue>,
    pub auto_increment: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TableSnapshot {
    pub name: String,
    pub columns: Vec<ColumnSnapshot>,
    pub rows: Vec<Vec<SnapshotValue>>,
    pub primary_key: Vec<usize>,
    pub unique_keys: Vec<Vec<usize>>,
    pub next_auto: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
pub struct DatabaseSnapshot {
    pub tables: Vec<TableSnapshot>,
    /// Sidecar pinned record/aggregate version carrier (independent of table
    /// columns/schema); absent in legacy snapshots decodes as empty.
    #[serde(default)]
    pub pinned_versions: Vec<PinnedRecordVersion>,
}

fn snapshot_type(ty: ColType) -> SnapshotType {
    match ty {
        ColType::Bool => SnapshotType::Bool,
        ColType::Int32 => SnapshotType::Int32,
        ColType::Int64 => SnapshotType::Int64,
        ColType::Float64 => SnapshotType::Float64,
        ColType::Utf8 => SnapshotType::Utf8,
        ColType::Bytes => SnapshotType::Bytes,
        ColType::Date32 => SnapshotType::Date32,
        ColType::TimestampMs => SnapshotType::TimestampMs,
    }
}

fn col_type_from_snapshot(ty: &SnapshotType) -> ColType {
    match ty {
        SnapshotType::Bool => ColType::Bool,
        SnapshotType::Int32 => ColType::Int32,
        SnapshotType::Int64 => ColType::Int64,
        SnapshotType::Float64 => ColType::Float64,
        SnapshotType::Utf8 => ColType::Utf8,
        SnapshotType::Bytes => ColType::Bytes,
        SnapshotType::Date32 => ColType::Date32,
        SnapshotType::TimestampMs => ColType::TimestampMs,
    }
}

fn snapshot_value(value: &SqlValue) -> SnapshotValue {
    match value {
        SqlValue::Null => SnapshotValue::Null,
        SqlValue::Bool(v) => SnapshotValue::Bool(*v),
        SqlValue::Int32(v) => SnapshotValue::Int32(*v),
        SqlValue::Int64(v) => SnapshotValue::Int64(*v),
        SqlValue::Float64(v) => SnapshotValue::Float64(*v),
        SqlValue::Utf8(v) => SnapshotValue::Utf8(v.clone()),
        SqlValue::Bytes(v) => SnapshotValue::Bytes(v.clone()),
        SqlValue::Date32(v) => SnapshotValue::Date32(*v),
        SqlValue::TimestampMs(v) => SnapshotValue::TimestampMs(*v),
    }
}

fn value_from_snapshot(value: &SnapshotValue) -> SqlValue {
    match value {
        SnapshotValue::Null => SqlValue::Null,
        SnapshotValue::Bool(v) => SqlValue::Bool(*v),
        SnapshotValue::Int32(v) => SqlValue::Int32(*v),
        SnapshotValue::Int64(v) => SqlValue::Int64(*v),
        SnapshotValue::Float64(v) => SqlValue::Float64(*v),
        SnapshotValue::Utf8(v) => SqlValue::Utf8(v.clone()),
        SnapshotValue::Bytes(v) => SqlValue::Bytes(v.clone()),
        SnapshotValue::Date32(v) => SqlValue::Date32(*v),
        SnapshotValue::TimestampMs(v) => SqlValue::TimestampMs(*v),
    }
}

impl MemoryDatabase {
    /// Capture a deep snapshot of tables/columns/rows/constraints.
    pub fn snapshot(&self) -> DatabaseSnapshot {
        let guard = lock_catalog(&self.catalog);
        let tables = guard
            .values()
            .map(|table| TableSnapshot {
                name: table.name.clone(),
                columns: table
                    .columns
                    .iter()
                    .map(|column| ColumnSnapshot {
                        name: column.name.clone(),
                        ty: snapshot_type(column.ty),
                        nullable: column.nullable,
                        default: column.default.as_ref().map(snapshot_value),
                        auto_increment: column.auto_increment,
                    })
                    .collect(),
                rows: table
                    .rows
                    .iter()
                    .map(|row| row.iter().map(snapshot_value).collect())
                    .collect(),
                primary_key: table.primary_key.clone(),
                unique_keys: table.unique_keys.clone(),
                next_auto: table.next_auto,
            })
            .collect();
        DatabaseSnapshot {
            tables,
            pinned_versions: self.pinned_versions.all_versions(),
        }
    }

    /// Replace the catalog contents with a snapshot.
    pub fn load_snapshot(&self, snapshot: &DatabaseSnapshot) -> WireResult<()> {
        let mut new_catalog = Catalog::new();
        for table_snapshot in &snapshot.tables {
            let key = table_snapshot.name.to_ascii_lowercase();
            if new_catalog.contains_key(&key) {
                return Err(SqlError::internal(format!(
                    "duplicate table in snapshot: {}",
                    table_snapshot.name
                )));
            }
            let columns: Vec<Column> = table_snapshot
                .columns
                .iter()
                .map(|column| Column {
                    name: column.name.clone(),
                    ty: col_type_from_snapshot(&column.ty),
                    nullable: column.nullable,
                    default: column.default.as_ref().map(value_from_snapshot),
                    auto_increment: column.auto_increment,
                })
                .collect();
            let rows: Vec<Vec<SqlValue>> = table_snapshot
                .rows
                .iter()
                .map(|row| row.iter().map(value_from_snapshot).collect())
                .collect();
            let table = Table {
                name: table_snapshot.name.clone(),
                columns,
                rows: rows.clone(),
                primary_key: table_snapshot.primary_key.clone(),
                unique_keys: table_snapshot.unique_keys.clone(),
                next_auto: table_snapshot.next_auto,
            };
            validate_table(&table, &rows)?;
            new_catalog.insert(key, table);
        }
        self.pinned_versions
            .replace_all(snapshot.pinned_versions.iter().cloned())
            .map_err(|error| {
                SqlError::internal(format!("invalid pinned version carrier in snapshot: {}", error.message))
            })?;
        *lock_catalog(&self.catalog) = new_catalog;
        Ok(())
    }
}

fn lock_catalog(catalog: &Mutex<Catalog>) -> std::sync::MutexGuard<'_, Catalog> {
    catalog.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

// ---------------------------------------------------------------------------
// Catalog types
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
struct Column {
    name: String,
    ty: ColType,
    nullable: bool,
    default: Option<SqlValue>,
    auto_increment: bool,
}

#[derive(Clone, Debug)]
struct Table {
    name: String,
    columns: Vec<Column>,
    rows: Vec<Vec<SqlValue>>,
    primary_key: Vec<usize>,
    unique_keys: Vec<Vec<usize>>,
    next_auto: i64,
}

impl Table {
    fn column_index(&self, name: &str) -> WireResult<usize> {
        self.columns
            .iter()
            .position(|column| column.name.eq_ignore_ascii_case(name))
            .ok_or_else(|| {
                SqlError::undefined_column(format!(
                    "column \"{name}\" does not exist in table \"{}\"",
                    self.name
                ))
            })
    }

    fn schema(&self, qualifier: Option<&str>) -> Vec<ColBinding> {
        let table = qualifier
            .unwrap_or(&self.name)
            .to_ascii_lowercase();
        self.columns
            .iter()
            .map(|column| ColBinding {
                table: Some(table.clone()),
                name: column.name.clone(),
                ty: column.ty,
            })
            .collect()
    }
}

#[derive(Clone, Debug)]
struct ColBinding {
    table: Option<String>,
    name: String,
    ty: ColType,
}

#[derive(Clone, Debug)]
struct Relation {
    schema: Vec<ColBinding>,
    rows: Vec<Vec<SqlValue>>,
}

#[derive(Clone, Debug)]
struct Prepared {
    script: Script,
    meta: PrepareMeta,
}

/// One connection's wire session (`WireSession` implementation).
pub struct MemorySession {
    catalog: Arc<Mutex<Catalog>>,
    dialect: Dialect,
    user: String,
    cancel: Arc<AtomicBool>,
    prepared: HashMap<String, Prepared>,
    txn: Option<Catalog>,
    txn_failed: bool,
    vars: BTreeMap<String, String>,
    semantic_provider: Arc<RwLock<Option<Arc<dyn SemanticProvider>>>>,
    semantic_override: Option<Arc<dyn SemanticProvider>>,
    pinned_versions: PinnedVersionStore,
    txn_semantic_snapshot: Option<String>,
}

impl MemorySession {
    pub fn memory() -> Self {
        MemoryDatabase::new().connect()
    }

    fn wire_dialect(&self) -> Dialect {
        self.dialect
    }

    /// Explicit parse dialect for embedded (Sqlite/Duckdb) sessions.
    pub fn parse_dialect(&self) -> Dialect {
        self.dialect
    }

    pub fn set_parse_dialect(&mut self, dialect: Dialect) {
        self.dialect = dialect;
    }

    pub fn set_semantic_provider(&mut self, provider: Arc<dyn SemanticProvider>) {
        self.semantic_override = Some(provider);
    }

    pub fn clear_semantic_provider(&mut self) {
        self.semantic_override = None;
    }

    pub fn semantic_provider(&self) -> Option<Arc<dyn SemanticProvider>> {
        if let Some(provider) = &self.semantic_override {
            return Some(provider.clone());
        }
        self.semantic_provider
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    pub fn pinned_versions(&self) -> PinnedVersionStore {
        self.pinned_versions.clone()
    }

    pub fn pin_current_snapshot(
        &self,
        object_id: &str,
        record_key: &str,
    ) -> WireResult<PinnedRecordVersion> {
        pin_current_snapshot(
            self.semantic_provider(),
            &self.pinned_versions,
            object_id,
            record_key,
        )
    }

    fn effective_semantic_provider(
        &self,
        base: Option<Arc<dyn SemanticProvider>>,
    ) -> WireResult<Option<Arc<dyn SemanticProvider>>> {
        let Some(base) = base else {
            return Ok(None);
        };
        if let Some(snapshot_id) = &self.txn_semantic_snapshot {
            return Ok(Some(transaction_provider_for_snapshot(base, snapshot_id)?));
        }
        Ok(Some(base))
    }

    fn script_missing_physical(catalog: &Catalog, script: &Script) -> bool {
        script
            .statements
            .iter()
            .any(|statement| statement_missing_physical(statement, catalog))
    }

    fn current_script_missing_physical(&self, script: &Script) -> WireResult<bool> {
        self.with_catalog_ref(|catalog| Ok(Self::script_missing_physical(catalog, script)))
    }

    fn rewrite_semantic_sql_with_provider(
        &self,
        sql: &str,
        provider: Arc<dyn SemanticProvider>,
    ) -> WireResult<(Script, String)> {
        let physical = parse_statements(sql, self.dialect).map_err(parse_error_to_sql)?;
        if physical.statements.len() != 1 || !matches!(physical.statements[0], Stmt::Query(_)) {
            return Err(SqlError::not_supported(
                "semantic resolution in the embedded runtime requires a single SELECT statement",
            ));
        }
        let (metadata, observability) = self.with_catalog_ref(|catalog| {
            Ok((
                metadata_snapshot_from_catalog(catalog, self.dialect),
                observability_snapshot_from_catalog(catalog, self.dialect),
            ))
        })?;
        let meta = InMemoryMetadataCatalog::from_snapshot(metadata);
        let ctx =
            RewriteContext::with_observability_and_semantic(&meta, &observability, provider.as_ref());
        let parsed = parse_to_ssa(sql, self.dialect, self.dialect, Some(&ctx)).map_err(|error| {
            SqlError::not_supported(format!("semantic lowering failed: {error}"))
        })?;
        let emitted = parsed.emit_sql().map_err(|error| {
            SqlError::not_supported(format!("semantic emit failed: {error}"))
        })?;
        let script = parse_statements(&emitted, self.dialect).map_err(|error| {
            SqlError::not_supported(format!(
                "semantic emitted SQL is not executable in the embedded runtime: {error}"
            ))
        })?;
        Ok((script, emitted))
    }

    pub(crate) fn semantic_sql_text(&self, sql: &str) -> WireResult<String> {
        let physical = parse_statements(sql, self.dialect).map_err(parse_error_to_sql)?;
        let Some(base) = self.semantic_provider() else {
            return Ok(sql.to_string());
        };
        let provider = self
            .effective_semantic_provider(Some(base))?
            .expect("effective provider");
        if !self.current_script_missing_physical(&physical)? {
            return Ok(sql.to_string());
        }
        let (_, emitted) = self.rewrite_semantic_sql_with_provider(sql, provider)?;
        Ok(emitted)
    }

    fn compile_script(
        &self,
        sql: &str,
        forced_provider: Option<Arc<dyn SemanticProvider>>,
    ) -> WireResult<Script> {
        let mut script = match parse_statements(sql, self.dialect) {
            Ok(script) => script,
            Err(error) => return Err(parse_error_to_sql(error)),
        };
        let provider = match forced_provider {
            Some(provider) => Some(provider),
            None => self.effective_semantic_provider(self.semantic_provider())?,
        };
        if let Some(provider) = provider {
            if self.current_script_missing_physical(&script)? {
                let (rewritten, _) = self.rewrite_semantic_sql_with_provider(sql, provider)?;
                script = rewritten;
            }
        }
        Ok(script)
    }

    pub(crate) fn exec_with_semantic_provider(
        &mut self,
        sql: &str,
        provider: Arc<dyn SemanticProvider>,
    ) -> WireResult<Vec<Output>> {
        self.exec_inner(sql, Some(provider))
    }

    fn exec_inner(
        &mut self,
        sql: &str,
        forced_provider: Option<Arc<dyn SemanticProvider>>,
    ) -> WireResult<Vec<Output>> {
        self.check_cancel()?;
        let script = match self.compile_script(sql, forced_provider) {
            Ok(script) => script,
            Err(error) => {
                if self.txn.is_some() {
                    self.txn_failed = true;
                }
                return Err(error);
            }
        };
        self.execute_script(&script, &[], &[])
    }

    fn check_cancel(&self) -> WireResult<()> {
        if self.cancel.load(AtomicOrdering::Acquire) {
            return Err(SqlError::new(
                "57014",
                "canceling statement due to user request",
            ));
        }
        Ok(())
    }

    fn with_catalog<R>(&mut self, f: impl FnOnce(&mut Catalog) -> WireResult<R>) -> WireResult<R> {
        if let Some(txn) = &mut self.txn {
            f(txn)
        } else {
            let mut guard = lock_catalog(&self.catalog);
            f(&mut guard)
        }
    }

    fn with_catalog_ref<R>(&self, f: impl FnOnce(&Catalog) -> WireResult<R>) -> WireResult<R> {
        if let Some(txn) = &self.txn {
            f(txn)
        } else {
            let guard = lock_catalog(&self.catalog);
            f(&guard)
        }
    }

    fn execute_script(
        &mut self,
        script: &Script,
        params: &[SqlValue],
        param_types: &[ColType],
    ) -> WireResult<Vec<Output>> {
        if params.len() < script.params {
            return Err(SqlError::new(
                "08P01",
                format!(
                    "bind message supplies {} parameter(s), but statement requires {}",
                    params.len(),
                    script.params
                ),
            ));
        }
        let mut outputs = Vec::with_capacity(script.statements.len());
        for stmt in &script.statements {
            self.check_cancel()?;
            let result = if self.txn_failed && !matches!(stmt, Stmt::Rollback | Stmt::Commit) {
                Err(SqlError::new(
                    "25P02",
                    "current transaction is aborted, commands ignored until end of transaction block",
                ))
            } else {
                self.execute_stmt(stmt, &script.module, params, param_types)
            };
            match result {
                Ok(output) => outputs.push(output),
                Err(err) => {
                    if self.txn.is_some() && !matches!(stmt, Stmt::Rollback | Stmt::Commit) {
                        self.txn_failed = true;
                    }
                    return Err(err);
                }
            }
        }
        Ok(outputs)
    }

    fn execute_stmt(
        &mut self,
        stmt: &Stmt,
        module: &Module,
        params: &[SqlValue],
        param_types: &[ColType],
    ) -> WireResult<Output> {
        match stmt {
            Stmt::Query(query) => {
                let (columns, rows) = self.with_catalog_ref(|catalog| {
                    execute_query(
                        query,
                        module,
                        catalog,
                        params,
                        param_types,
                        self.dialect,
                        Some(&self.cancel),
                    )
                })?;
                Ok(Output::Rows(RecordSet { columns, rows }))
            }
            Stmt::Insert(insert) => self.exec_insert(insert, module, params, param_types),
            Stmt::Update(update) => self.exec_update(update, module, params, param_types),
            Stmt::Delete(delete) => self.exec_delete(delete, module, params, param_types),
            Stmt::CreateTable(create) => self.exec_create_table(create, module),
            Stmt::DropTable { if_exists, names } => {
                self.with_catalog(|catalog| {
                    for name in names {
                        let key = name.to_ascii_lowercase();
                        if catalog.remove(&key).is_none() && !*if_exists {
                            return Err(SqlError::undefined_table(format!(
                                "table \"{name}\" does not exist"
                            )));
                        }
                    }
                    Ok(())
                })?;
                Ok(command("DROP TABLE", 0))
            }
            Stmt::Truncate { names } => {
                self.with_catalog(|catalog| {
                    for name in names {
                        let key = name.to_ascii_lowercase();
                        let table = catalog.get_mut(&key).ok_or_else(|| {
                            SqlError::undefined_table(format!("table \"{name}\" does not exist"))
                        })?;
                        table.rows.clear();
                    }
                    Ok(())
                })?;
                Ok(command("TRUNCATE TABLE", 0))
            }
            Stmt::Begin => {
                if self.txn.is_none() {
                    let snapshot = lock_catalog(&self.catalog).clone();
                    self.txn = Some(snapshot);
                    self.txn_failed = false;
                    self.txn_semantic_snapshot = self
                        .semantic_provider()
                        .and_then(|provider| provider.active_snapshot().ok().flatten())
                        .map(|snapshot| snapshot.snapshot_id.clone());
                }
                Ok(command("BEGIN", 0))
            }
            Stmt::Commit => {
                if let Some(txn) = self.txn.take() {
                    if self.txn_failed {
                        self.txn_failed = false;
                        self.txn_semantic_snapshot = None;
                        return Ok(command("ROLLBACK", 0));
                    }
                    *lock_catalog(&self.catalog) = txn;
                    self.txn_failed = false;
                }
                self.txn_semantic_snapshot = None;
                Ok(command("COMMIT", 0))
            }
            Stmt::Rollback => {
                self.txn.take();
                self.txn_failed = false;
                self.txn_semantic_snapshot = None;
                Ok(command("ROLLBACK", 0))
            }
            Stmt::Set { name, value } => {
                let rendered = match value {
                    Some(expr) => {
                        let v = eval_expr(module, *expr, &[], &[], params, &self.cancel)?;
                        value_text(&v)
                    }
                    None => String::new(),
                };
                self.vars
                    .insert(name.to_ascii_lowercase(), rendered.clone());
                Ok(Output::Command {
                    tag: "SET".to_string(),
                    affected: 0,
                })
            }
            Stmt::Show { name } => {
                let key = name.to_ascii_lowercase();
                let value = self
                    .vars
                    .get(&key)
                    .cloned()
                    .or_else(|| default_show_value(&key, self.dialect))
                    .unwrap_or_default();
                Ok(Output::Rows(RecordSet {
                    columns: vec![ColumnMeta {
                        name: key,
                        ty: ColType::Utf8,
                    }],
                    rows: vec![vec![SqlValue::Utf8(value)]],
                }))
            }
            Stmt::Command(command) => Err(SqlError::not_supported(format!(
                "statement family {} is parsed as a structured command but is not executable in the reference wire session",
                command.kind
            ))),
        }
    }

    fn exec_create_table(&mut self, create: &CreateTable, module: &Module) -> WireResult<Output> {
        let key = create.name.to_ascii_lowercase();
        self.with_catalog(|catalog| {
            if catalog.contains_key(&key) {
                if create.if_not_exists {
                    return Ok(());
                }
                return Err(SqlError::duplicate_table(format!(
                    "relation \"{}\" already exists",
                    create.name
                )));
            }
            let mut columns = Vec::with_capacity(create.columns.len());
            let mut seen = HashSet::new();
            for def in create.columns.iter() {
                if !seen.insert(def.name.to_ascii_lowercase()) {
                    return Err(SqlError::new("42701", format!(
                        "column \"{}\" specified more than once",
                        def.name
                    )));
                }
                let default = match &def.default {
                    None => None,
                    Some(expr) => {
                        let value = eval_expr(module, *expr, &[], &[], &[], &AtomicBool::new(false))?;
                        Some(coerce_value(value, coltype_from_ir_type(&def.ty)?, &def.name)?)
                    }
                };
                columns.push(Column {
                    name: def.name.clone(),
                    ty: coltype_from_ir_type(&def.ty)?,
                    nullable: def.nullable,
                    default,
                    auto_increment: def.auto_increment,
                });
            }
            if columns.is_empty() {
                return Err(SqlError::new(
                    "42P16",
                    "table must have at least one column",
                ));
            }
            let mut primary_key = Vec::new();
            for name in &create.primary_key {
                let idx = find_column_def(&columns, name)?;
                primary_key.push(idx);
            }
            let mut unique_keys = Vec::new();
            for key_cols in &create.unique_keys {
                let mut indexes = Vec::new();
                for name in key_cols {
                    indexes.push(find_column_def(&columns, name)?);
                }
                unique_keys.push(indexes);
            }
            for &idx in &primary_key {
                columns[idx].nullable = false;
            }
            for key_cols in &unique_keys {
                for &idx in key_cols {
                    columns[idx].nullable = false;
                }
            }
            catalog.insert(
                key,
                Table {
                    name: create.name.clone(),
                    columns,
                    rows: Vec::new(),
                    primary_key,
                    unique_keys,
                    next_auto: 1,
                },
            );
            Ok(())
        })?;
        Ok(command("CREATE TABLE", 0))
    }

    fn exec_insert(
        &mut self,
        insert: &Insert,
        module: &Module,
        params: &[SqlValue],
        param_types: &[ColType],
    ) -> WireResult<Output> {
        if insert.by_name || insert.or_replace || insert.or_ignore || insert.on_conflict.is_some() {
            return Err(SqlError::not_supported(
                "INSERT BY NAME / OR REPLACE / OR IGNORE / ON CONFLICT is not executable in the reference wire session",
            ));
        }
        let dialect = self.dialect;
        let key = insert.table.to_ascii_lowercase();
        let (output, affected) = self.with_catalog(|catalog| {
            let column_defs = catalog
                .get(&key)
                .ok_or_else(|| {
                    SqlError::undefined_table(format!(
                        "relation \"{}\" does not exist",
                        insert.table
                    ))
                })?
                .columns
                .clone();
            let target_columns: Vec<usize> = match &insert.columns {
                None => (0..column_defs.len()).collect(),
                Some(names) => {
                    let mut out = Vec::with_capacity(names.len());
                    for name in names {
                        out.push(
                            column_defs
                                .iter()
                                .position(|column| column.name.eq_ignore_ascii_case(name))
                                .ok_or_else(|| {
                                    SqlError::undefined_column(format!(
                                        "column \"{name}\" does not exist in table \"{}\"",
                                        insert.table
                                    ))
                                })?,
                        );
                    }
                    out
                }
            };
            let mut source_rows: Vec<Vec<SqlValue>> = Vec::new();
            if insert.default_values {
                source_rows.push(Vec::new());
            } else if let Some(query) = &insert.source {
                let (_, rows) = execute_query(
                    query,
                    module,
                    catalog,
                    params,
                    param_types,
                    dialect,
                    Some(&AtomicBool::new(false)),
                )?;
                source_rows = rows;
            } else {
                for row in &insert.rows {
                    if row.len() != target_columns.len() {
                        return Err(SqlError::new(
                            "42601",
                            format!(
                                "INSERT has {} expressions but {} target columns",
                                row.len(),
                                target_columns.len()
                            ),
                        ));
                    }
                    let mut evaluated = Vec::with_capacity(row.len());
                    for (value_expr, &col_idx) in row.iter().zip(&target_columns) {
                        let value = if is_default_literal(module, *value_expr) {
                            column_defs[col_idx]
                                .default
                                .clone()
                                .unwrap_or(SqlValue::Null)
                        } else {
                            eval_expr(
                                module,
                                *value_expr,
                                &[],
                                &[],
                                params,
                                &AtomicBool::new(false),
                            )?
                        };
                        evaluated.push(value);
                    }
                    source_rows.push(evaluated);
                }
            }
            let table = catalog.get_mut(&key).ok_or_else(|| {
                SqlError::undefined_table(format!("relation \"{}\" does not exist", insert.table))
            })?;

            let mut new_rows = Vec::with_capacity(source_rows.len());
            let mut next_auto = table.next_auto;
            for source in source_rows {
                let mut row: Vec<SqlValue> = table
                    .columns
                    .iter()
                    .map(|column| column.default.clone().unwrap_or(SqlValue::Null))
                    .collect();
                for (pos, &col_idx) in target_columns.iter().enumerate() {
                    row[col_idx] = source.get(pos).cloned().unwrap_or(SqlValue::Null);
                }
                for (col_idx, column) in table.columns.iter().enumerate() {
                    if column.auto_increment
                        && (row[col_idx].is_null() || !target_columns.contains(&col_idx))
                    {
                        row[col_idx] = SqlValue::Int64(next_auto);
                        next_auto += 1;
                    } else if column.auto_increment {
                        if let Some(v) = int_value(&row[col_idx]) {
                            next_auto = next_auto.max(v + 1);
                        }
                    }
                    row[col_idx] = coerce_value(row[col_idx].clone(), column.ty, &column.name)?;
                    if !column.nullable && row[col_idx].is_null() {
                        return Err(SqlError::new(
                            "23502",
                            format!(
                                "null value in column \"{}\" violates not-null constraint",
                                column.name
                            ),
                        ));
                    }
                }
                new_rows.push(row);
            }

            let mut candidate = table.rows.clone();
            candidate.extend(new_rows.iter().cloned());
            validate_table(table, &candidate)?;
            let affected = new_rows.len() as u64;
            let output = if insert.returning.is_empty() {
                None
            } else {
                let schema = table.schema(None);
                Some(project_returning(
                    module,
                    &insert.returning,
                    &schema,
                    &new_rows,
                    params,
                    param_types,
                    &AtomicBool::new(false),
                )?)
            };
            table.rows = candidate;
            table.next_auto = next_auto;
            Ok((output, affected))
        })?;
        Ok(match output {
            Some((columns, rows)) => Output::Rows(RecordSet { columns, rows }),
            None => Output::Command {
                tag: format!("INSERT 0 {affected}"),
                affected,
            },
        })
    }

    fn exec_update(
        &mut self,
        update: &Update,
        module: &Module,
        params: &[SqlValue],
        param_types: &[ColType],
    ) -> WireResult<Output> {
        if !update.tuple_assignments.is_empty() || update.from.is_some() {
            return Err(SqlError::not_supported(
                "UPDATE tuple assignment / FROM is not executable in the reference wire session",
            ));
        }
        let key = update.table.to_ascii_lowercase();
        let (output, affected) = self.with_catalog(|catalog| {
            let table = catalog.get_mut(&key).ok_or_else(|| {
                SqlError::undefined_table(format!("relation \"{}\" does not exist", update.table))
            })?;
            let schema = table.schema(update.alias.as_deref());
            let mut assignment_indices = Vec::with_capacity(update.assignments.len());
            for (name, _) in &update.assignments {
                assignment_indices.push(table.column_index(name)?);
            }
            let mut rows = table.rows.clone();
            let mut returned_rows = Vec::new();
            let mut changed = 0u64;
            for row in &mut rows {
                let matched = match &update.filter {
                    None => true,
                    Some(filter) => truthy(&eval_expr(
                        module,
                        *filter,
                        &schema,
                        row,
                        params,
                        &AtomicBool::new(false),
                    )?),
                };
                if !matched {
                    continue;
                }
                let mut new_row = row.clone();
                for ((_, expr), &col_idx) in update.assignments.iter().zip(&assignment_indices) {
                    let value = if is_default_literal(module, *expr) {
                        table.columns[col_idx]
                            .default
                            .clone()
                            .unwrap_or(SqlValue::Null)
                    } else {
                        eval_expr(module, *expr, &schema, row, params, &AtomicBool::new(false))?
                    };
                    let column = &table.columns[col_idx];
                    let value = coerce_value(value, column.ty, &column.name)?;
                    if !column.nullable && value.is_null() {
                        return Err(SqlError::new(
                            "23502",
                            format!(
                                "null value in column \"{}\" violates not-null constraint",
                                column.name
                            ),
                        ));
                    }
                    new_row[col_idx] = value;
                }
                returned_rows.push(new_row.clone());
                *row = new_row;
                changed += 1;
            }
            validate_table(table, &rows)?;
            table.rows = rows;
            let output = if update.returning.is_empty() {
                None
            } else {
                Some(project_returning(
                    module,
                    &update.returning,
                    &schema,
                    &returned_rows,
                    params,
                    param_types,
                    &AtomicBool::new(false),
                )?)
            };
            Ok((output, changed))
        })?;
        Ok(match output {
            Some((columns, rows)) => Output::Rows(RecordSet { columns, rows }),
            None => Output::Command {
                tag: format!("UPDATE {affected}"),
                affected,
            },
        })
    }

    fn exec_delete(
        &mut self,
        delete: &Delete,
        module: &Module,
        params: &[SqlValue],
        param_types: &[ColType],
    ) -> WireResult<Output> {
        if !delete.using.is_empty() {
            return Err(SqlError::not_supported(
                "DELETE USING is not executable in the reference wire session",
            ));
        }
        let key = delete.table.to_ascii_lowercase();
        let (output, affected) = self.with_catalog(|catalog| {
            let table = catalog.get_mut(&key).ok_or_else(|| {
                SqlError::undefined_table(format!("relation \"{}\" does not exist", delete.table))
            })?;
            let schema = table.schema(delete.alias.as_deref());
            let mut kept = Vec::with_capacity(table.rows.len());
            let mut removed = Vec::new();
            for row in &table.rows {
                let matched = match &delete.filter {
                    None => true,
                    Some(filter) => truthy(&eval_expr(
                        module,
                        *filter,
                        &schema,
                        row,
                        params,
                        &AtomicBool::new(false),
                    )?),
                };
                if matched {
                    removed.push(row.clone());
                } else {
                    kept.push(row.clone());
                }
            }
            let affected = removed.len() as u64;
            let output = if delete.returning.is_empty() {
                None
            } else {
                Some(project_returning(
                    module,
                    &delete.returning,
                    &schema,
                    &removed,
                    params,
                    param_types,
                    &AtomicBool::new(false),
                )?)
            };
            table.rows = kept;
            Ok((output, affected))
        })?;
        Ok(match output {
            Some((columns, rows)) => Output::Rows(RecordSet { columns, rows }),
            None => Output::Command {
                tag: format!("DELETE {affected}"),
                affected,
            },
        })
    }
}

fn command(tag: impl Into<String>, affected: u64) -> Output {
    Output::Command {
        tag: tag.into(),
        affected,
    }
}

fn default_show_value(name: &str, dialect: Dialect) -> Option<String> {
    Some(match name {
        "server_version" => match dialect {
            Dialect::Pg => "17.2 (dendro 0.1)".to_string(),
            Dialect::Mysql => "8.0.36-dendro".to_string(),
            Dialect::Sqlite => "3.50.4-dendro".to_string(),
            Dialect::Duckdb => "v2.0.1-dendro".to_string(),
        },
        "server_encoding" | "client_encoding" => "UTF8".to_string(),
        "standard_conforming_strings" | "integer_datetimes" => "on".to_string(),
        "transaction_isolation" => "read committed".to_string(),
        "timezone" => "UTC".to_string(),
        _ => return None,
    })
}

impl WireSession for MemorySession {
    fn exec(&mut self, sql: &str) -> WireResult<Vec<Output>> {
        self.exec_inner(sql, None)
    }

    fn set_dialect(&mut self, dialect: SqlDialect) {
        self.dialect = match dialect {
            SqlDialect::Pg => Dialect::Pg,
            SqlDialect::MySql => Dialect::Mysql,
        };
    }

    fn set_user(&mut self, user: &str) {
        self.user = user.to_string();
    }

    fn cancel_token(&self) -> Arc<AtomicBool> {
        self.cancel.clone()
    }

    fn prepare(&mut self, name: &str, sql: &str, hint: &[ColType]) -> WireResult<PrepareMeta> {
        let script = self.compile_script(sql, None)?;
        if script.statements.is_empty() {
            return Err(SqlError::syntax("empty prepared statement"));
        }
        if script.statements.len() != 1 {
            return Err(SqlError::syntax(
                "prepared statements must contain exactly one SQL statement",
            ));
        }
        let param_types = self.infer_param_types(&script, hint)?;
        let result_columns = self.describe_prepared(&script, &script.statements[0], &param_types)?;
        let meta = PrepareMeta {
            param_types,
            result_columns,
        };
        self.prepared.insert(
            name.to_string(),
            Prepared {
                script,
                meta: meta.clone(),
            },
        );
        Ok(meta)
    }

    fn exec_prepared(&mut self, name: &str, params: &[SqlValue]) -> WireResult<Output> {
        let prepared = self.prepared.get(name).cloned().ok_or_else(|| {
            SqlError::new(
                "26000",
                format!("prepared statement \"{name}\" does not exist"),
            )
        })?;
        self.check_cancel()?;
        let mut outputs = if self.txn_failed {
            return Err(SqlError::new(
                "25P02",
                "current transaction is aborted, commands ignored until end of transaction block",
            ));
        } else {
            self.execute_script(&prepared.script, params, &prepared.meta.param_types)?
        };
        if outputs.len() != 1 {
            return Err(SqlError::internal(format!(
                "prepared statement produced {} outputs",
                outputs.len()
            )));
        }
        Ok(outputs.remove(0))
    }

    fn close_prepared(&mut self, name: &str) {
        self.prepared.remove(name);
    }

    fn reset(&mut self) {
        self.prepared.clear();
        self.vars.clear();
        self.txn.take();
        self.txn_failed = false;
        self.txn_semantic_snapshot = None;
        self.cancel.store(false, AtomicOrdering::Release);
    }

    fn txn_status(&self) -> u8 {
        if self.txn_failed {
            b'E'
        } else if self.txn.is_some() {
            b'T'
        } else {
            b'I'
        }
    }
}

impl MemorySession {
    fn infer_param_types(&self, script: &Script, hint: &[ColType]) -> WireResult<Vec<ColType>> {
        let mut types = vec![ColType::Utf8; script.params];
        let mut from_hint = vec![false; script.params];
        for (i, ty) in hint.iter().take(script.params).enumerate() {
            types[i] = *ty;
            from_hint[i] = true;
        }
        for op in &script.module.ops {
            if op.name != "std.cast" {
                continue;
            }
            let Some(operand) = op.operands.first().copied() else {
                continue;
            };
            let Some(index) = literal_param_index(&script.module, operand) else {
                continue;
            };
            if from_hint.get(index).copied().unwrap_or(false) {
                continue;
            }
            if let Some(slot) = types.get_mut(index) {
                let target = op_string_attr(op, "data_type")
                    .or_else(|| op_string_attr(op, "target_type"))
                    .unwrap_or("TEXT");
                if let Ok(ty) = coltype_from_type_name(target) {
                    *slot = ty;
                }
            }
        }
        Ok(types)
    }

    fn describe_prepared(
        &self,
        script: &Script,
        stmt: &Stmt,
        param_types: &[ColType],
    ) -> WireResult<Vec<ColumnMeta>> {
        let module = &script.module;
        self.with_catalog_ref(|catalog| match stmt {
            Stmt::Query(query) => describe_query(module, query, catalog, param_types),
            Stmt::Insert(insert) => {
                let table = catalog.get(&insert.table.to_ascii_lowercase()).ok_or_else(|| {
                    SqlError::undefined_table(format!(
                        "relation \"{}\" does not exist",
                        insert.table
                    ))
                })?;
                if insert.returning.is_empty() {
                    Ok(Vec::new())
                } else {
                    describe_items(
                        module,
                        &insert.returning,
                        &table.schema(None),
                        param_types,
                    )
                }
            }
            Stmt::Update(update) => {
                let table = catalog.get(&update.table.to_ascii_lowercase()).ok_or_else(|| {
                    SqlError::undefined_table(format!(
                        "relation \"{}\" does not exist",
                        update.table
                    ))
                })?;
                if update.returning.is_empty() {
                    Ok(Vec::new())
                } else {
                    describe_items(
                        module,
                        &update.returning,
                        &table.schema(update.alias.as_deref()),
                        param_types,
                    )
                }
            }
            Stmt::Delete(delete) => {
                let table = catalog.get(&delete.table.to_ascii_lowercase()).ok_or_else(|| {
                    SqlError::undefined_table(format!(
                        "relation \"{}\" does not exist",
                        delete.table
                    ))
                })?;
                if delete.returning.is_empty() {
                    Ok(Vec::new())
                } else {
                    describe_items(
                        module,
                        &delete.returning,
                        &table.schema(delete.alias.as_deref()),
                        param_types,
                    )
                }
            }
            _ => Ok(Vec::new()),
        })
    }
}

fn parse_error_to_sql(err: dendro_parse::ParseError) -> SqlError {
    SqlError::new(err.sqlstate(), err.to_string())
}

fn table_ref_missing_physical(table_ref: &TableRef, catalog: &Catalog) -> bool {
    match table_ref {
        TableRef::Table { name, .. } => !catalog.contains_key(&name.to_ascii_lowercase()),
        TableRef::Join { left, right, .. } => {
            table_ref_missing_physical(left, catalog)
                || table_ref_missing_physical(right, catalog)
        }
        _ => false,
    }
}

fn statement_missing_physical(statement: &Stmt, catalog: &Catalog) -> bool {
    match statement {
        Stmt::Query(query) => {
            if !query.with.is_empty() || query.recursive {
                return false;
            }
            query
                .from
                .as_ref()
                .is_some_and(|table_ref| table_ref_missing_physical(table_ref, catalog))
        }
        Stmt::Insert(insert) => !catalog.contains_key(&insert.table.to_ascii_lowercase()),
        Stmt::Update(update) => !catalog.contains_key(&update.table.to_ascii_lowercase()),
        Stmt::Delete(delete) => !catalog.contains_key(&delete.table.to_ascii_lowercase()),
        _ => false,
    }
}

// ---------------------------------------------------------------------------
// Query evaluation
// ---------------------------------------------------------------------------

fn execute_query(
    query: &Query,
    module: &Module,
    catalog: &Catalog,
    params: &[SqlValue],
    param_types: &[ColType],
    _dialect: Dialect,
    cancel: Option<&AtomicBool>,
) -> WireResult<(Vec<ColumnMeta>, Vec<Vec<SqlValue>>)> {
    let cancel_flag = cancel;
    if let Some(flag) = cancel_flag {
        if flag.load(AtomicOrdering::Acquire) {
            return Err(SqlError::new(
                "57014",
                "canceling statement due to user request",
            ));
        }
    }
    if !query.with.is_empty() || query.recursive {
        return Err(SqlError::not_supported(
            "WITH/CTE is not executable in the reference session",
        ));
    }
    if !query.set_ops.is_empty() {
        return Err(SqlError::not_supported(
            "set operations are not executable in the reference session",
        ));
    }
    if !query.distinct_on.is_empty() {
        return Err(SqlError::not_supported(
            "DISTINCT ON is not executable in the reference session",
        ));
    }
    if query.qualify.is_some() {
        return Err(SqlError::not_supported(
            "QUALIFY is not executable in the reference session",
        ));
    }
    if query.group_by_all || query.order_by_all {
        return Err(SqlError::not_supported(
            "GROUP/ORDER BY ALL is not executable in the reference session",
        ));
    }
    if query.limit_percent || query.fetch_with_ties {
        return Err(SqlError::not_supported(
            "LIMIT PERCENT / FETCH WITH TIES is not executable in the reference session",
        ));
    }
    if !query.window_defs.is_empty() {
        return Err(SqlError::not_supported(
            "WINDOW clause is not executable in the reference session",
        ));
    }
    if query.values.is_some() {
        return Err(SqlError::not_supported(
            "VALUES query is not executable in the reference session",
        ));
    }
    let relation = match &query.from {
        None => Relation {
            schema: Vec::new(),
            rows: vec![Vec::new()],
        },
        Some(table_ref) => eval_table_ref(module, table_ref, catalog, params, cancel_flag)?,
    };

    let mut filtered = Vec::with_capacity(relation.rows.len());
    for row in &relation.rows {
        if let Some(flag) = cancel_flag {
            if flag.load(AtomicOrdering::Acquire) {
                return Err(SqlError::new(
                    "57014",
                    "canceling statement due to user request",
                ));
            }
        }
        let keep = match query.filter {
            None => true,
            Some(filter) => truthy(&eval_expr(
                module,
                filter,
                &relation.schema,
                row,
                params,
                &AtomicBool::new(false),
            )?),
        };
        if keep {
            filtered.push(row.clone());
        }
    }

    let output_columns = describe_items(module, &query.items, &relation.schema, param_types)?;
    let projections = expand_items(module, &query.items, &relation.schema, param_types)?;
    let grouped = !query.group_by.is_empty()
        || query.having.is_some()
        || item_has_aggregate(module, &query.items)
        || query
            .having
            .is_some_and(|having| expr_has_aggregate(module, having));

    let mut output: Vec<(Vec<SqlValue>, Vec<SqlValue>)> = Vec::new();

    if grouped {
        let groups = build_groups(module, &query.group_by, &projections, &relation, params)?;
        for group in groups {
            if let Some(having) = query.having {
                let value = eval_expr_group(module, having, &relation.schema, &group, params)?;
                if !truthy(&value) {
                    continue;
                }
            }
            let mut out_row = Vec::with_capacity(projections.len());
            for projection in &projections {
                let value = eval_projection_group(
                    module,
                    projection,
                    &relation.schema,
                    &group,
                    params,
                )?;
                out_row.push(normalize_value(&value, projection.ty));
            }
            let order_keys = eval_order_keys_group(
                module,
                &query.order_by,
                &projections,
                &relation.schema,
                &group,
                params,
                &out_row,
            )?;
            output.push((out_row, order_keys));
        }
    } else {
        for row in filtered {
            let mut out_row = Vec::with_capacity(projections.len());
            for projection in &projections {
                let value = eval_projection_row(
                    module,
                    projection,
                    &relation.schema,
                    &row,
                    params,
                    &AtomicBool::new(false),
                )?;
                out_row.push(normalize_value(&value, projection.ty));
            }
            let order_keys = eval_order_keys_row(
                module,
                &query.order_by,
                &projections,
                &relation.schema,
                &row,
                params,
                &out_row,
            )?;
            output.push((out_row, order_keys));
        }
    }

    if query.distinct {
        let mut seen = HashSet::new();
        output.retain(|(row, _)| seen.insert(row_key(row)));
    }

    if !query.order_by.is_empty() {
        let directions: Vec<(bool, bool)> = query
            .order_by
            .iter()
            .map(|item| {
                let nulls_first = item.nulls_first.unwrap_or(item.desc);
                (item.desc, nulls_first)
            })
            .collect();
        output.sort_by(|(_, keys_a), (_, keys_b)| {
            for (index, (desc, nulls_first)) in directions.iter().enumerate() {
                let a = keys_a.get(index).unwrap_or(&SqlValue::Null);
                let b = keys_b.get(index).unwrap_or(&SqlValue::Null);
                let ord = compare_for_sort(a, b, *nulls_first);
                if ord != Ordering::Equal {
                    return if *desc { ord.reverse() } else { ord };
                }
            }
            Ordering::Equal
        });
    }

    let offset = match query.offset {
        None => 0usize,
        Some(expr) => {
            let value = eval_expr(module, expr, &[], &[], params, &AtomicBool::new(false))?;
            non_negative_usize(&value, "OFFSET")?
        }
    };
    let limit = match query.limit {
        None => None,
        Some(expr) => {
            let value = eval_expr(module, expr, &[], &[], params, &AtomicBool::new(false))?;
            Some(non_negative_usize(&value, "LIMIT")?)
        }
    };
    let rows: Vec<Vec<SqlValue>> = output
        .into_iter()
        .skip(offset)
        .take(limit.unwrap_or(usize::MAX))
        .map(|(row, _)| row)
        .collect();
    Ok((output_columns, rows))
}

#[derive(Clone, Debug)]
enum ProjectionSource {
    Ir(Expr),
    Column { table: Option<String>, name: String },
}

#[derive(Clone, Debug)]
struct Projection {
    name: String,
    source: ProjectionSource,
    ty: ColType,
}

fn expand_items(
    module: &Module,
    items: &[SelectItem],
    schema: &[ColBinding],
    param_types: &[ColType],
) -> WireResult<Vec<Projection>> {
    let mut out = Vec::new();
    for item in items {
        match item {
            SelectItem::Wildcard {
                table,
                exclude,
                replace,
                rename,
            } => {
                let mut matched = false;
                for binding in schema {
                    if let Some(qualifier) = table {
                        if !binding
                            .table
                            .as_deref()
                            .is_some_and(|t| t.eq_ignore_ascii_case(qualifier))
                        {
                            continue;
                        }
                    }
                    matched = true;
                    let excluded = exclude.iter().any(|name| {
                        let name = name.rsplit('.').next().unwrap_or(name);
                        binding.name.eq_ignore_ascii_case(name)
                    });
                    if excluded {
                        continue;
                    }
                    if let Some((expr, _)) = replace
                        .iter()
                        .find(|(_, name)| binding.name.eq_ignore_ascii_case(name))
                    {
                        let ty = infer_expr_type(module, *expr, schema, param_types)?;
                        out.push(Projection {
                            name: binding.name.clone(),
                            source: ProjectionSource::Ir(*expr),
                            ty,
                        });
                        continue;
                    }
                    let name = rename
                        .iter()
                        .find(|(old, _)| binding.name.eq_ignore_ascii_case(old))
                        .map(|(_, new)| new.clone())
                        .unwrap_or_else(|| binding.name.clone());
                    out.push(Projection {
                        name,
                        source: ProjectionSource::Column {
                            table: binding.table.clone(),
                            name: binding.name.clone(),
                        },
                        ty: binding.ty,
                    });
                }
                if !matched {
                    if let Some(qualifier) = table {
                        return Err(SqlError::new(
                            "42P01",
                            format!("missing FROM-clause entry for table \"{qualifier}\""),
                        ));
                    }
                }
            }
            SelectItem::Expr { expr, alias } => {
                let ty = infer_expr_type(module, *expr, schema, param_types)?;
                let name = alias
                    .clone()
                    .unwrap_or_else(|| default_column_name(module, *expr, schema));
                out.push(Projection {
                    name,
                    source: ProjectionSource::Ir(*expr),
                    ty,
                });
            }
        }
    }
    Ok(out)
}

fn describe_items(
    module: &Module,
    items: &[SelectItem],
    schema: &[ColBinding],
    param_types: &[ColType],
) -> WireResult<Vec<ColumnMeta>> {
    let mut out = Vec::new();
    for item in items {
        match item {
            SelectItem::Wildcard {
                table,
                exclude,
                replace,
                rename,
            } => {
                let mut matched = false;
                for binding in schema {
                    if let Some(qualifier) = table {
                        if !binding
                            .table
                            .as_deref()
                            .is_some_and(|t| t.eq_ignore_ascii_case(qualifier))
                        {
                            continue;
                        }
                    }
                    matched = true;
                    let excluded = exclude.iter().any(|name| {
                        let name = name.rsplit('.').next().unwrap_or(name);
                        binding.name.eq_ignore_ascii_case(name)
                    });
                    if excluded {
                        continue;
                    }
                    if let Some((expr, _)) = replace
                        .iter()
                        .find(|(_, name)| binding.name.eq_ignore_ascii_case(name))
                    {
                        let ty = infer_expr_type(module, *expr, schema, param_types)?;
                        out.push(ColumnMeta {
                            name: binding.name.clone(),
                            ty,
                        });
                        continue;
                    }
                    let name = rename
                        .iter()
                        .find(|(old, _)| binding.name.eq_ignore_ascii_case(old))
                        .map(|(_, new)| new.clone())
                        .unwrap_or_else(|| binding.name.clone());
                    out.push(ColumnMeta { name, ty: binding.ty });
                }
                if !matched {
                    if let Some(qualifier) = table {
                        return Err(SqlError::new(
                            "42P01",
                            format!("missing FROM-clause entry for table \"{qualifier}\""),
                        ));
                    }
                }
            }
            SelectItem::Expr { expr, alias } => {
                let ty = infer_expr_type(module, *expr, schema, param_types)?;
                let name = alias
                    .clone()
                    .unwrap_or_else(|| default_column_name(module, *expr, schema));
                out.push(ColumnMeta { name, ty });
            }
        }
    }
    Ok(out)
}

fn describe_query(
    module: &Module,
    query: &Query,
    catalog: &Catalog,
    param_types: &[ColType],
) -> WireResult<Vec<ColumnMeta>> {
    let schema = match &query.from {
        None => Vec::new(),
        Some(table_ref) => table_ref_schema(table_ref, catalog)?,
    };
    describe_items(module, &query.items, &schema, param_types)
}

fn table_ref_schema(table_ref: &TableRef, catalog: &Catalog) -> WireResult<Vec<ColBinding>> {
    match table_ref {
        TableRef::Table { name, alias } => {
            let table = catalog.get(&name.to_ascii_lowercase()).ok_or_else(|| {
                SqlError::undefined_table(format!("relation \"{name}\" does not exist"))
            })?;
            Ok(table.schema(alias.as_deref()))
        }
        TableRef::Join { left, right, .. } => {
            let mut schema = table_ref_schema(left, catalog)?;
            schema.extend(table_ref_schema(right, catalog)?);
            Ok(schema)
        }
        TableRef::Subquery { .. }
        | TableRef::TableFunction { .. }
        | TableRef::Values { .. }
        | TableRef::Pivot { .. }
        | TableRef::Unpivot { .. } => Err(SqlError::not_supported(
            "non-wire Statement AST table reference is not executable in the reference session",
        )),
    }
}

fn eval_table_ref(
    module: &Module,
    table_ref: &TableRef,
    catalog: &Catalog,
    params: &[SqlValue],
    cancel: Option<&AtomicBool>,
) -> WireResult<Relation> {
    let dummy_cancel = AtomicBool::new(false);
    let cancel_ref = cancel.unwrap_or(&dummy_cancel);
    match table_ref {
        TableRef::Table { name, alias } => {
            let table = catalog.get(&name.to_ascii_lowercase()).ok_or_else(|| {
                SqlError::undefined_table(format!("relation \"{name}\" does not exist"))
            })?;
            Ok(Relation {
                schema: table.schema(alias.as_deref()),
                rows: table.rows.clone(),
            })
        }
        TableRef::Join {
            left,
            right,
            kind,
            on,
            ..
        } => {
            if !matches!(
                kind,
                JoinKind::Inner | JoinKind::Left | JoinKind::Right | JoinKind::Full | JoinKind::Cross
            ) {
                return Err(SqlError::not_supported(format!(
                    "join kind {kind:?} is not executable in the reference wire session"
                )));
            }
            let left_relation = eval_table_ref(module, left, catalog, params, cancel)?;
            let right_relation = eval_table_ref(module, right, catalog, params, cancel)?;
            let mut schema = left_relation.schema.clone();
            schema.extend(right_relation.schema.clone());
            let null_left = vec![SqlValue::Null; left_relation.schema.len()];
            let null_right = vec![SqlValue::Null; right_relation.schema.len()];
            let mut rows = Vec::new();
            let mut right_matched = vec![false; right_relation.rows.len()];
            for left_row in &left_relation.rows {
                let mut matched = false;
                for (right_index, right_row) in right_relation.rows.iter().enumerate() {
                    let mut combined = left_row.clone();
                    combined.extend(right_row.iter().cloned());
                    let passes = match on {
                        None => true,
                        Some(expr) => truthy(&eval_expr(
                            module,
                            *expr,
                            &schema,
                            &combined,
                            params,
                            cancel_ref,
                        )?),
                    };
                    if passes {
                        matched = true;
                        right_matched[right_index] = true;
                        rows.push(combined);
                    }
                }
                if !matched && matches!(kind, JoinKind::Left | JoinKind::Full) {
                    let mut combined = left_row.clone();
                    combined.extend(null_right.iter().cloned());
                    rows.push(combined);
                }
            }
            if matches!(kind, JoinKind::Right | JoinKind::Full) {
                for (right_index, right_row) in right_relation.rows.iter().enumerate() {
                    if !right_matched[right_index] {
                        let mut combined = null_left.clone();
                        combined.extend(right_row.iter().cloned());
                        rows.push(combined);
                    }
                }
            }
            Ok(Relation { schema, rows })
        }
        TableRef::Subquery { .. }
        | TableRef::TableFunction { .. }
        | TableRef::Values { .. }
        | TableRef::Pivot { .. }
        | TableRef::Unpivot { .. } => Err(SqlError::not_supported(
            "non-wire Statement AST table reference is not executable in the reference session",
        )),
    }
}

fn project_returning(
    module: &Module,
    items: &[SelectItem],
    schema: &[ColBinding],
    rows: &[Vec<SqlValue>],
    params: &[SqlValue],
    param_types: &[ColType],
    cancel: &AtomicBool,
) -> WireResult<(Vec<ColumnMeta>, Vec<Vec<SqlValue>>)> {
    let columns = describe_items(module, items, schema, param_types)?;
    let projections = expand_items(module, items, schema, param_types)?;
    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        if cancel.load(AtomicOrdering::Acquire) {
            return Err(SqlError::new(
                "57014",
                "canceling statement due to user request",
            ));
        }
        let mut out_row = Vec::with_capacity(projections.len());
        for projection in &projections {
            let value = eval_projection_row(module, projection, schema, row, params, cancel)?;
            out_row.push(normalize_value(&value, projection.ty));
        }
        out.push(out_row);
    }
    Ok((columns, out))
}

fn eval_projection_row(
    module: &Module,
    projection: &Projection,
    schema: &[ColBinding],
    row: &[SqlValue],
    params: &[SqlValue],
    cancel: &AtomicBool,
) -> WireResult<SqlValue> {
    match &projection.source {
        ProjectionSource::Ir(expr) => eval_expr(module, *expr, schema, row, params, cancel),
        ProjectionSource::Column { table, name } => {
            let (idx, _) = resolve_column(schema, table.as_deref(), name)?;
            Ok(row.get(idx).cloned().unwrap_or(SqlValue::Null))
        }
    }
}

fn eval_projection_group(
    module: &Module,
    projection: &Projection,
    schema: &[ColBinding],
    rows: &[Vec<SqlValue>],
    params: &[SqlValue],
) -> WireResult<SqlValue> {
    match &projection.source {
        ProjectionSource::Ir(expr) => eval_expr_group(module, *expr, schema, rows, params),
        ProjectionSource::Column { table, name } => {
            let (idx, _) = resolve_column(schema, table.as_deref(), name)?;
            Ok(rows
                .first()
                .and_then(|row| row.get(idx).cloned())
                .unwrap_or(SqlValue::Null))
        }
    }
}

fn build_groups(
    module: &Module,
    group_by: &[Expr],
    projections: &[Projection],
    relation: &Relation,
    params: &[SqlValue],
) -> WireResult<Vec<Vec<Vec<SqlValue>>>> {
    if group_by.is_empty() {
        return Ok(vec![relation.rows.clone()]);
    }
    let mut keys: Vec<String> = Vec::new();
    let mut groups: Vec<Vec<Vec<SqlValue>>> = Vec::new();
    for row in &relation.rows {
        let mut key_values = Vec::with_capacity(group_by.len());
        for expr in group_by {
            let value = if let Some(pos) = position_literal(module, *expr) {
                let projection = projections
                    .get(pos.saturating_sub(1))
                    .ok_or_else(|| SqlError::new("42P10", "GROUP BY position out of range"))?;
                eval_projection_row(
                    module,
                    projection,
                    &relation.schema,
                    row,
                    params,
                    &AtomicBool::new(false),
                )?
            } else {
                eval_expr(
                    module,
                    *expr,
                    &relation.schema,
                    row,
                    params,
                    &AtomicBool::new(false),
                )?
            };
            key_values.push(value);
        }
        let key = row_key(&key_values);
        if let Some(index) = keys.iter().position(|existing| *existing == key) {
            groups[index].push(row.clone());
        } else {
            keys.push(key);
            groups.push(vec![row.clone()]);
        }
    }
    Ok(groups)
}

fn item_has_aggregate(module: &Module, items: &[SelectItem]) -> bool {
    items.iter().any(|item| match item {
        SelectItem::Wildcard { .. } => false,
        SelectItem::Expr { expr, .. } => expr_has_aggregate(module, *expr),
    })
}

fn expr_has_aggregate(module: &Module, expr: Expr) -> bool {
    let Ok(op) = defining_op(module, expr) else {
        return false;
    };
    if op.name == "std.function"
        && op_string_attr(op, "name").is_some_and(is_aggregate)
    {
        return true;
    }
    op.operands
        .iter()
        .any(|operand| expr_has_aggregate(module, *operand))
}

fn is_aggregate(name: &str) -> bool {
    matches!(
        name.to_ascii_lowercase().as_str(),
        "count" | "sum" | "avg" | "min" | "max"
    )
}

fn eval_expr_group(
    module: &Module,
    expr: Expr,
    schema: &[ColBinding],
    rows: &[Vec<SqlValue>],
    params: &[SqlValue],
) -> WireResult<SqlValue> {
    let op = defining_op(module, expr)?;
    if op.name == "std.function" {
        let name = op_string_attr(op, "name").unwrap_or("");
        if is_aggregate(name) {
            return eval_aggregate(module, op, schema, rows, params);
        }
    }
    if matches!(op.name.as_str(), "std.literal" | "std.bool_literal" | "std.field") {
        let empty = vec![SqlValue::Null; schema.len()];
        let row = rows.first().map(|row| row.as_slice()).unwrap_or(&empty);
        return eval_expr(module, expr, schema, row, params, &AtomicBool::new(false));
    }
    let mut values = Vec::with_capacity(op.operands.len());
    for operand in &op.operands {
        values.push(eval_expr_group(module, *operand, schema, rows, params)?);
    }
    apply_op(module, op, values)
}

fn eval_aggregate(
    module: &Module,
    op: &Operation,
    schema: &[ColBinding],
    rows: &[Vec<SqlValue>],
    params: &[SqlValue],
) -> WireResult<SqlValue> {
    let name = op_string_attr(op, "name").unwrap_or("");
    let lower = name.to_ascii_lowercase();
    let distinct = op_string_attr(op, "duplicate_treatment") == Some("distinct");
    let star = op_string_attr(op, "args.0.kind") == Some("wildcard");
    let args = &op.operands;
    if lower == "count" && (star || args.is_empty()) {
        return Ok(SqlValue::Int64(rows.len() as i64));
    }
    let arg = args
        .first()
        .copied()
        .ok_or_else(|| SqlError::new("42809", format!("{name}() requires an argument")))?;
    let mut values = Vec::new();
    for row in rows {
        let value = eval_expr(module, arg, schema, row, params, &AtomicBool::new(false))?;
        if !value.is_null() {
            values.push(value);
        }
    }
    if distinct {
        let mut seen = HashSet::new();
        values.retain(|value| seen.insert(value_key(value)));
    }
    match lower.as_str() {
        "count" => Ok(SqlValue::Int64(values.len() as i64)),
        "sum" => {
            if values.is_empty() {
                return Ok(SqlValue::Null);
            }
            let float = values
                .iter()
                .any(|v| matches!(v, SqlValue::Float64(_) | SqlValue::Utf8(_)));
            if float {
                let sum: f64 = values
                    .iter()
                    .map(numeric_f64)
                    .collect::<WireResult<Vec<_>>>()?
                    .into_iter()
                    .sum();
                Ok(SqlValue::Float64(sum))
            } else {
                let mut sum = 0i64;
                for value in &values {
                    sum = sum
                        .checked_add(int_value(value).unwrap_or(0))
                        .ok_or_else(|| SqlError::new("22003", "numeric value out of range"))?;
                }
                Ok(SqlValue::Int64(sum))
            }
        }
        "avg" => {
            if values.is_empty() {
                return Ok(SqlValue::Null);
            }
            let mut sum = 0.0f64;
            for value in &values {
                sum += numeric_f64(value)?;
            }
            Ok(SqlValue::Float64(sum / values.len() as f64))
        }
        "min" | "max" => {
            let mut best: Option<SqlValue> = None;
            for value in values {
                match &best {
                    None => best = Some(value),
                    Some(current) => {
                        let ord = compare_values(&value, current)?;
                        let take = if lower == "min" {
                            ord == Ordering::Less
                        } else {
                            ord == Ordering::Greater
                        };
                        if take {
                            best = Some(value);
                        }
                    }
                }
            }
            Ok(best.unwrap_or(SqlValue::Null))
        }
        _ => Err(SqlError::new(
            "42809",
            format!("unknown aggregate function {name}"),
        )),
    }
}

fn eval_order_keys_row(
    module: &Module,
    order_by: &[OrderItem],
    projections: &[Projection],
    schema: &[ColBinding],
    row: &[SqlValue],
    params: &[SqlValue],
    out_row: &[SqlValue],
) -> WireResult<Vec<SqlValue>> {
    let mut keys = Vec::with_capacity(order_by.len());
    for item in order_by {
        let value = if let Some(pos) = position_literal(module, item.expr) {
            out_row
                .get(pos.saturating_sub(1))
                .cloned()
                .ok_or_else(|| SqlError::new("42P10", "ORDER BY position out of range"))?
        } else if let Some(name) = single_field_name(module, item.expr) {
            if let Some(index) = projections
                .iter()
                .position(|projection| projection.name.eq_ignore_ascii_case(&name))
            {
                out_row[index].clone()
            } else {
                eval_expr(
                    module,
                    item.expr,
                    schema,
                    row,
                    params,
                    &AtomicBool::new(false),
                )?
            }
        } else {
            eval_expr(
                module,
                item.expr,
                schema,
                row,
                params,
                &AtomicBool::new(false),
            )?
        };
        keys.push(value);
    }
    Ok(keys)
}

fn eval_order_keys_group(
    module: &Module,
    order_by: &[OrderItem],
    projections: &[Projection],
    schema: &[ColBinding],
    group: &[Vec<SqlValue>],
    params: &[SqlValue],
    out_row: &[SqlValue],
) -> WireResult<Vec<SqlValue>> {
    let mut keys = Vec::with_capacity(order_by.len());
    for item in order_by {
        let value = if let Some(pos) = position_literal(module, item.expr) {
            out_row
                .get(pos.saturating_sub(1))
                .cloned()
                .ok_or_else(|| SqlError::new("42P10", "ORDER BY position out of range"))?
        } else if let Some(name) = single_field_name(module, item.expr) {
            if let Some(index) = projections
                .iter()
                .position(|projection| projection.name.eq_ignore_ascii_case(&name))
            {
                out_row[index].clone()
            } else {
                eval_expr_group(module, item.expr, schema, group, params)?
            }
        } else {
            eval_expr_group(module, item.expr, schema, group, params)?
        };
        keys.push(value);
    }
    Ok(keys)
}

// ---------------------------------------------------------------------------
// Expression evaluation (IR op interpreter)
// ---------------------------------------------------------------------------

fn defining_op(module: &Module, value: Expr) -> WireResult<&Operation> {
    let entry = module
        .values
        .get(value.0 as usize)
        .ok_or_else(|| SqlError::internal("expression value out of range"))?;
    match entry.def {
        ValueDef::Op { op, .. } => module
            .ops
            .get(op.0 as usize)
            .ok_or_else(|| SqlError::internal("expression op out of range")),
        ValueDef::BlockArg { .. } => Err(SqlError::internal(
            "relation block argument is not a scalar expression",
        )),
    }
}

fn op_string_attr<'a>(op: &'a Operation, key: &str) -> Option<&'a str> {
    match op.attrs.get(key) {
        Some(Attr::Str(value)) => Some(value.as_str()),
        _ => None,
    }
}

fn op_bool_attr(op: &Operation, key: &str) -> Option<bool> {
    match op.attrs.get(key) {
        Some(Attr::Bool(value)) => Some(*value),
        _ => None,
    }
}

fn op_int_attr(op: &Operation, key: &str) -> Option<i64> {
    match op.attrs.get(key) {
        Some(Attr::Int(value)) => Some(*value),
        _ => None,
    }
}

fn literal_attrs(module: &Module, value: Expr) -> Option<(String, String)> {
    let op = defining_op(module, value).ok()?;
    if op.name != "std.literal" {
        return None;
    }
    let kind = op_string_attr(op, "kind")?.to_string();
    let value = op_string_attr(op, "value").unwrap_or("").to_string();
    Some((kind, value))
}

fn literal_param_index(module: &Module, value: Expr) -> Option<usize> {
    let (kind, raw) = literal_attrs(module, value)?;
    if kind != "param" {
        return None;
    }
    raw.parse().ok()
}

fn is_default_literal(module: &Module, value: Expr) -> bool {
    literal_attrs(module, value)
        .is_some_and(|(kind, _)| kind == "default")
}

fn position_literal(module: &Module, value: Expr) -> Option<usize> {
    let (kind, raw) = literal_attrs(module, value)?;
    if kind != "position" {
        return None;
    }
    raw.parse().ok()
}

fn field_parts(module: &Module, value: Expr) -> Option<Vec<String>> {
    let op = defining_op(module, value).ok()?;
    if op.name != "std.field" {
        return None;
    }
    let len = op_int_attr(op, "part_len")? as usize;
    let mut parts = Vec::with_capacity(len);
    for index in 0..len {
        parts.push(op_string_attr(op, &format!("part.{index}.value"))?.to_string());
    }
    if parts.is_empty() {
        op_string_attr(op, "name").map(|name| vec![name.to_string()])
    } else {
        Some(parts)
    }
}

fn single_field_name(module: &Module, value: Expr) -> Option<String> {
    let parts = field_parts(module, value)?;
    if parts.len() == 1 {
        Some(parts[0].clone())
    } else {
        None
    }
}

fn decode_hex(hex: &str) -> WireResult<Vec<u8>> {
    if !hex.len().is_multiple_of(2) {
        return Err(SqlError::invalid_text("odd-length hex literal"));
    }
    let bytes = hex.as_bytes();
    let mut out = Vec::with_capacity(bytes.len() / 2);
    for pair in bytes.chunks(2) {
        let s = std::str::from_utf8(pair)
            .map_err(|_| SqlError::invalid_text("invalid hex literal"))?;
        let byte = u8::from_str_radix(s, 16)
            .map_err(|_| SqlError::invalid_text("invalid hex literal"))?;
        out.push(byte);
    }
    Ok(out)
}

fn apply_op(
    _module: &Module,
    op: &Operation,
    values: Vec<SqlValue>,
) -> WireResult<SqlValue> {
    let expect = |count: usize| -> WireResult<()> {
        if values.len() != count {
            return Err(SqlError::internal(format!(
                "IR op {} expected {} operands, got {}",
                op.name,
                count,
                values.len()
            )));
        }
        Ok(())
    };
    match op.name.as_str() {
        "std.compare" => {
            expect(2)?;
            let op_name = op_string_attr(op, "op").unwrap_or("=");
            let bin = match op_name.to_ascii_uppercase().as_str() {
                "=" | "EQ" => BinOp::Eq,
                "<>" | "!=" | "NE" => BinOp::Ne,
                "<" | "LT" => BinOp::Lt,
                "<=" | "LE" => BinOp::Le,
                ">" | "GT" => BinOp::Gt,
                ">=" | "GE" => BinOp::Ge,
                "IS NOT DISTINCT FROM" | "<=>" => BinOp::NullSafeEq,
                other => {
                    return Err(SqlError::not_supported(format!(
                        "comparison operator {other}"
                    )))
                }
            };
            eval_binary(bin, values[0].clone(), values[1].clone())
        }
        "std.logic" => {
            expect(2)?;
            let op_name = op_string_attr(op, "op").unwrap_or("AND");
            let bin = match op_name.to_ascii_uppercase().as_str() {
                "AND" => BinOp::And,
                "OR" => BinOp::Or,
                other => return Err(SqlError::not_supported(format!("logic operator {other}"))),
            };
            eval_binary(bin, values[0].clone(), values[1].clone())
        }
        "std.arith" => {
            expect(2)?;
            let op_name = op_string_attr(op, "op").unwrap_or("+");
            let bin = match op_name {
                "+" => BinOp::Add,
                "-" => BinOp::Sub,
                "*" => BinOp::Mul,
                "/" => BinOp::Div,
                "%" => BinOp::Mod,
                other => return Err(SqlError::not_supported(format!("arithmetic operator {other}"))),
            };
            eval_binary(bin, values[0].clone(), values[1].clone())
        }
        "std.concat" => {
            expect(2)?;
            eval_binary(BinOp::Concat, values[0].clone(), values[1].clone())
        }
        "std.neg" | "std.pos" | "std.not" => {
            expect(1)?;
            let unary = match op.name.as_str() {
                "std.neg" => UnaryOp::Neg,
                "std.pos" => UnaryOp::Pos,
                _ => UnaryOp::Not,
            };
            eval_unary(unary, values[0].clone())
        }
        "std.is_null" => {
            expect(1)?;
            let negated = op_bool_attr(op, "negated").unwrap_or(false);
            Ok(SqlValue::Bool(values[0].is_null() != negated))
        }
        "std.in_list" => {
            if values.is_empty() {
                return Err(SqlError::internal("std.in_list needs an input"));
            }
            let negated = op_bool_attr(op, "negated").unwrap_or(false);
            eval_in_list(values[0].clone(), &values[1..], negated)
        }
        "std.between" => {
            expect(3)?;
            let negated = op_bool_attr(op, "negated").unwrap_or(false);
            eval_between(values[0].clone(), values[1].clone(), values[2].clone(), negated)
        }
        "std.like" => {
            expect(2)?;
            let negated = op_bool_attr(op, "negated").unwrap_or(false);
            let case_insensitive = op_bool_attr(op, "case_insensitive").unwrap_or(false);
            let escape = op_string_attr(op, "escape").and_then(|s| s.chars().next());
            eval_like(
                values[0].clone(),
                values[1].clone(),
                negated,
                escape,
                case_insensitive,
            )
        }
        "std.cast" => {
            expect(1)?;
            let target = op_string_attr(op, "data_type")
                .or_else(|| op_string_attr(op, "target_type"))
                .unwrap_or("TEXT");
            cast_value(values[0].clone(), target)
        }
        "std.case" => {
            let has_operand = op_bool_attr(op, "operand").unwrap_or(false);
            let when_count = op_int_attr(op, "when_count").unwrap_or(0).max(0) as usize;
            let has_else = op_bool_attr(op, "has_else").unwrap_or(false);
            let mut index = 0usize;
            let operand_value = if has_operand {
                index += 1;
                Some(values.first().cloned().unwrap_or(SqlValue::Null))
            } else {
                None
            };
            for _ in 0..when_count {
                let when = values.get(index).cloned().unwrap_or(SqlValue::Null);
                index += 1;
                let then = values.get(index).cloned().unwrap_or(SqlValue::Null);
                index += 1;
                let matched = match &operand_value {
                    Some(value) => matches!(
                        eval_binary(BinOp::Eq, value.clone(), when)?,
                        SqlValue::Bool(true)
                    ),
                    None => truthy(&when),
                };
                if matched {
                    return Ok(then);
                }
            }
            if has_else {
                Ok(values.get(index).cloned().unwrap_or(SqlValue::Null))
            } else {
                Ok(SqlValue::Null)
            }
        }
        "std.function" => {
            let name = op_string_attr(op, "name")
                .ok_or_else(|| SqlError::internal("std.function missing name"))?;
            if name == "__is_truth" {
                expect(1)?;
                let negated = op_bool_attr(op, "negated").unwrap_or(false);
                let result = match op_string_attr(op, "truth").unwrap_or("unknown") {
                    "true" => truthy(&values[0]),
                    "false" => {
                        matches!(values[0], SqlValue::Bool(false))
                            || matches!(values[0], SqlValue::Int32(0))
                            || matches!(values[0], SqlValue::Int64(0))
                    }
                    _ => values[0].is_null(),
                };
                return Ok(SqlValue::Bool(result != negated));
            }
            if is_aggregate(name) {
                return Err(SqlError::new(
                    "42803",
                    format!("aggregate function {name} is not allowed here"),
                ));
            }
            eval_scalar_function(name, values)
        }
        other => Err(SqlError::internal(format!(
            "unsupported statement IR expression op {other}"
        ))),
    }
}

fn eval_expr(
    module: &Module,
    expr: Expr,
    schema: &[ColBinding],
    row: &[SqlValue],
    params: &[SqlValue],
    cancel: &AtomicBool,
) -> WireResult<SqlValue> {
    if cancel.load(AtomicOrdering::Acquire) {
        return Err(SqlError::new(
            "57014",
            "canceling statement due to user request",
        ));
    }
    let op = defining_op(module, expr)?;
    match op.name.as_str() {
        "std.literal" => {
            let kind = op_string_attr(op, "kind").unwrap_or("null");
            let raw = op_string_attr(op, "value").unwrap_or("");
            Ok(match kind {
                "null" => SqlValue::Null,
                "int" => {
                    let value: i64 = raw
                        .parse()
                        .map_err(|_| SqlError::internal(format!("invalid int literal {raw}")))?;
                    if let Ok(value) = i32::try_from(value) {
                        SqlValue::Int32(value)
                    } else {
                        SqlValue::Int64(value)
                    }
                }
                "float" => SqlValue::Float64(
                    raw.parse()
                        .map_err(|_| SqlError::internal(format!("invalid float literal {raw}")))?,
                ),
                "text" => SqlValue::Utf8(raw.to_string()),
                "bytes" => SqlValue::Bytes(decode_hex(raw)?),
                "param" => {
                    let index: usize = raw
                        .parse()
                        .map_err(|_| SqlError::internal(format!("invalid param index {raw}")))?;
                    params.get(index).cloned().unwrap_or(SqlValue::Null)
                }
                "default" => SqlValue::Null,
                "position" => {
                    return Err(SqlError::syntax("positional reference is not valid here"))
                }
                other => {
                    return Err(SqlError::internal(format!(
                        "unsupported IR literal kind {other}"
                    )))
                }
            })
        }
        "std.bool_literal" => Ok(SqlValue::Bool(
            op_bool_attr(op, "value").unwrap_or(false),
        )),
        "std.field" => {
            let parts = field_parts(module, expr)
                .ok_or_else(|| SqlError::internal("std.field without parts"))?;
            let (table, name) = match parts.as_slice() {
                [name] => (None, name.clone()),
                [table, name] => (Some(table.as_str()), name.clone()),
                _ => {
                    return Err(SqlError::undefined_column(
                        "schema-qualified column reference is not supported",
                    ))
                }
            };
            let (idx, _) = resolve_column(schema, table, &name)?;
            Ok(row.get(idx).cloned().unwrap_or(SqlValue::Null))
        }
        _ => {
            if op.name == "std.function" {
                let name = op_string_attr(op, "name").unwrap_or("");
                if is_aggregate(name) {
                    return Err(SqlError::new(
                        "42803",
                        format!("aggregate function {name} is not allowed here"),
                    ));
                }
            }
            let mut values = Vec::with_capacity(op.operands.len());
            for operand in &op.operands {
                values.push(eval_expr(module, *operand, schema, row, params, cancel)?);
            }
            apply_op(module, op, values)
        }
    }
}

fn eval_unary(op: UnaryOp, value: SqlValue) -> WireResult<SqlValue> {
    match op {
        UnaryOp::Neg => match value {
            SqlValue::Int32(v) => Ok(SqlValue::Int32(-v)),
            SqlValue::Int64(v) => Ok(SqlValue::Int64(-v)),
            SqlValue::Float64(v) => Ok(SqlValue::Float64(-v)),
            SqlValue::Null => Ok(SqlValue::Null),
            other => Err(SqlError::datatype_mismatch(format!(
                "cannot negate {}",
                other.type_name()
            ))),
        },
        UnaryOp::Pos => Ok(value),
        UnaryOp::Not => Ok(match truth_value(&value) {
            Some(b) => SqlValue::Bool(!b),
            None => SqlValue::Null,
        }),
    }
}

fn eval_binary(op: BinOp, left: SqlValue, right: SqlValue) -> WireResult<SqlValue> {
    match op {
        BinOp::And => {
            let l = truth_value(&left);
            let r = truth_value(&right);
            return Ok(match (l, r) {
                (Some(false), _) | (_, Some(false)) if l.is_some() || r.is_some() => {
                    if (l == Some(false)) || (r == Some(false)) {
                        SqlValue::Bool(false)
                    } else {
                        SqlValue::Null
                    }
                }
                (Some(true), Some(true)) => SqlValue::Bool(true),
                _ => SqlValue::Null,
            });
        }
        BinOp::Or => {
            let l = truth_value(&left);
            let r = truth_value(&right);
            return Ok(match (l, r) {
                (Some(true), _) | (_, Some(true)) => SqlValue::Bool(true),
                (Some(false), Some(false)) => SqlValue::Bool(false),
                _ => SqlValue::Null,
            });
        }
        _ => {}
    }
    if left.is_null() || right.is_null() {
        return match op {
            BinOp::NullSafeEq => Ok(SqlValue::Bool(left.is_null() && right.is_null())),
            BinOp::Eq | BinOp::Ne | BinOp::Lt | BinOp::Le | BinOp::Gt | BinOp::Ge => {
                Ok(SqlValue::Null)
            }
            _ => Ok(SqlValue::Null),
        };
    }
    let result = match op {
        BinOp::NullSafeEq | BinOp::Eq | BinOp::Ne | BinOp::Lt | BinOp::Le | BinOp::Gt | BinOp::Ge => {
            let ord = compare_values(&left, &right)?;
            let truth = match op {
                BinOp::Eq | BinOp::NullSafeEq => ord == Ordering::Equal,
                BinOp::Ne => ord != Ordering::Equal,
                BinOp::Lt => ord == Ordering::Less,
                BinOp::Le => ord != Ordering::Greater,
                BinOp::Gt => ord == Ordering::Greater,
                BinOp::Ge => ord != Ordering::Less,
                _ => unreachable!(),
            };
            SqlValue::Bool(truth)
        }
        BinOp::Concat => SqlValue::Utf8(format!(
            "{}{}",
            value_text(&left),
            value_text(&right)
        )),
        BinOp::Add | BinOp::Sub | BinOp::Mul | BinOp::Div | BinOp::Mod => {
            arith(op, left, right)?
        }
        BinOp::And | BinOp::Or => unreachable!(),
    };
    Ok(result)
}

fn arith(op: BinOp, left: SqlValue, right: SqlValue) -> WireResult<SqlValue> {
    let float = matches!(left, SqlValue::Float64(_)) || matches!(right, SqlValue::Float64(_));
    if float {
        let l = numeric_f64(&left)?;
        let r = numeric_f64(&right)?;
        return Ok(match op {
            BinOp::Add => SqlValue::Float64(l + r),
            BinOp::Sub => SqlValue::Float64(l - r),
            BinOp::Mul => SqlValue::Float64(l * r),
            BinOp::Div => {
                if r == 0.0 {
                    return Err(SqlError::division_by_zero());
                }
                SqlValue::Float64(l / r)
            }
            BinOp::Mod => {
                if r == 0.0 {
                    return Err(SqlError::division_by_zero());
                }
                SqlValue::Float64(l % r)
            }
            _ => unreachable!(),
        });
    }
    let l = int_value(&left).ok_or_else(|| {
        SqlError::datatype_mismatch(format!("{} is not numeric", left.type_name()))
    })?;
    let r = int_value(&right).ok_or_else(|| {
        SqlError::datatype_mismatch(format!("{} is not numeric", right.type_name()))
    })?;
    let result = match op {
        BinOp::Add => l.checked_add(r),
        BinOp::Sub => l.checked_sub(r),
        BinOp::Mul => l.checked_mul(r),
        BinOp::Div => {
            if r == 0 {
                return Err(SqlError::division_by_zero());
            }
            l.checked_div(r)
        }
        BinOp::Mod => {
            if r == 0 {
                return Err(SqlError::division_by_zero());
            }
            l.checked_rem(r)
        }
        _ => unreachable!(),
    }
    .ok_or_else(|| SqlError::new("22003", "numeric value out of range"))?;
    Ok(if let Ok(v) = i32::try_from(result) {
        SqlValue::Int32(v)
    } else {
        SqlValue::Int64(result)
    })
}

fn eval_between(value: SqlValue, low: SqlValue, high: SqlValue, negated: bool) -> WireResult<SqlValue> {
    if value.is_null() || low.is_null() || high.is_null() {
        return Ok(SqlValue::Null);
    }
    let ge = matches!(eval_binary(BinOp::Ge, value.clone(), low)?, SqlValue::Bool(true));
    let le = matches!(eval_binary(BinOp::Le, value, high)?, SqlValue::Bool(true));
    Ok(SqlValue::Bool((ge && le) != negated))
}

fn eval_in_list(value: SqlValue, items: &[SqlValue], negated: bool) -> WireResult<SqlValue> {
    if items.is_empty() {
        return Ok(SqlValue::Bool(negated));
    }
    if value.is_null() {
        return Ok(SqlValue::Null);
    }
    let mut saw_null = false;
    for item in items {
        if item.is_null() {
            saw_null = true;
            continue;
        }
        if compare_values(&value, item)? == Ordering::Equal {
            return Ok(SqlValue::Bool(!negated));
        }
    }
    if saw_null {
        Ok(SqlValue::Null)
    } else {
        Ok(SqlValue::Bool(negated))
    }
}

fn eval_like(
    value: SqlValue,
    pattern: SqlValue,
    negated: bool,
    escape: Option<char>,
    case_insensitive: bool,
) -> WireResult<SqlValue> {
    if value.is_null() || pattern.is_null() {
        return Ok(SqlValue::Null);
    }
    let mut value = value_text(&value);
    let mut pattern = value_text(&pattern);
    if case_insensitive {
        value = value.to_lowercase();
        pattern = pattern.to_lowercase();
    }
    let matched = like_match(&value, &pattern, escape.unwrap_or('\\'));
    Ok(SqlValue::Bool(matched != negated))
}

fn like_match(value: &str, pattern: &str, escape: char) -> bool {
    let v: Vec<char> = value.chars().collect();
    let p: Vec<char> = pattern.chars().collect();
    // Classic wildcard DP; `%` matches any run, `_` one char.
    let mut dp = vec![false; v.len() + 1];
    dp[0] = true;
    let mut i = 0;
    while i < p.len() {
        let ch = p[i];
        if Some(ch) == Some(escape) && i + 1 < p.len() {
            let literal = p[i + 1];
            let mut next = vec![false; v.len() + 1];
            for j in 0..v.len() {
                if dp[j] && v[j] == literal {
                    next[j + 1] = true;
                }
            }
            dp = next;
            i += 2;
            continue;
        }
        match ch {
            '%' => {
                for j in 1..=v.len() {
                    if dp[j - 1] {
                        dp[j] = true;
                    }
                }
            }
            '_' => {
                let mut next = vec![false; v.len() + 1];
                for j in 0..v.len() {
                    if dp[j] {
                        next[j + 1] = true;
                    }
                }
                dp = next;
            }
            literal => {
                let mut next = vec![false; v.len() + 1];
                for j in 0..v.len() {
                    if dp[j] && v[j] == literal {
                        next[j + 1] = true;
                    }
                }
                dp = next;
            }
        }
        i += 1;
    }
    dp[v.len()]
}

fn eval_scalar_function(name: &str, args: Vec<SqlValue>) -> WireResult<SqlValue> {
    let lower = name.to_ascii_lowercase();
    match lower.as_str() {
        "coalesce" => Ok(args
            .into_iter()
            .find(|value| !value.is_null())
            .unwrap_or(SqlValue::Null)),
        "nullif" => {
            if args.len() != 2 {
                return Err(SqlError::new("42883", "nullif() expects two arguments"));
            }
            if args[0].is_null() {
                return Ok(SqlValue::Null);
            }
            if !args[1].is_null()
                && compare_values(&args[0], &args[1])? == Ordering::Equal
            {
                Ok(SqlValue::Null)
            } else {
                Ok(args[0].clone())
            }
        }
        "greatest" | "least" => {
            let mut best: Option<SqlValue> = None;
            for value in args {
                if value.is_null() {
                    continue;
                }
                match &best {
                    None => best = Some(value),
                    Some(current) => {
                        let ord = compare_values(&value, current)?;
                        let take = if lower == "greatest" {
                            ord == Ordering::Greater
                        } else {
                            ord == Ordering::Less
                        };
                        if take {
                            best = Some(value);
                        }
                    }
                }
            }
            Ok(best.unwrap_or(SqlValue::Null))
        }
        "lower" | "lcase" => Ok(SqlValue::Utf8(
            args.first()
                .map(value_text)
                .unwrap_or_default()
                .to_lowercase(),
        )),
        "upper" | "ucase" => Ok(SqlValue::Utf8(
            args.first()
                .map(value_text)
                .unwrap_or_default()
                .to_uppercase(),
        )),
        "length" | "char_length" | "character_length" => Ok(match args.first() {
            None | Some(SqlValue::Null) => SqlValue::Null,
            Some(value) => SqlValue::Int32(value_text(value).chars().count() as i32),
        }),
        "octet_length" => Ok(match args.first() {
            None | Some(SqlValue::Null) => SqlValue::Null,
            Some(value) => SqlValue::Int32(value_text(value).len() as i32),
        }),
        "concat" => {
            let mut out = String::new();
            for value in args {
                if value.is_null() {
                    return Ok(SqlValue::Null);
                }
                out.push_str(&value_text(&value));
            }
            Ok(SqlValue::Utf8(out))
        }
        "concat_ws" => {
            let Some(sep) = args.first() else {
                return Err(SqlError::new("42883", "concat_ws() requires arguments"));
            };
            if sep.is_null() {
                return Ok(SqlValue::Null);
            }
            let sep = value_text(sep);
            let parts: Vec<String> = args[1..]
                .iter()
                .filter(|v| !v.is_null())
                .map(value_text)
                .collect();
            Ok(SqlValue::Utf8(parts.join(&sep)))
        }
        "abs" => match args.first() {
            None | Some(SqlValue::Null) => Ok(SqlValue::Null),
            Some(SqlValue::Int32(v)) => Ok(SqlValue::Int32(v.abs())),
            Some(SqlValue::Int64(v)) => Ok(SqlValue::Int64(v.abs())),
            Some(SqlValue::Float64(v)) => Ok(SqlValue::Float64(v.abs())),
            Some(other) => Err(SqlError::datatype_mismatch(format!(
                "abs({}) is not defined",
                other.type_name()
            ))),
        },
        "round" => {
            let Some(value) = args.first() else {
                return Err(SqlError::new("42883", "round() requires arguments"));
            };
            if value.is_null() {
                return Ok(SqlValue::Null);
            }
            let digits = args
                .get(1)
                .and_then(int_value)
                .unwrap_or(0)
                .clamp(-15, 15);
            let factor = 10f64.powi(digits as i32);
            let rounded = (numeric_f64(value)? * factor).round() / factor;
            if digits <= 0 {
                Ok(SqlValue::Int64(rounded.round() as i64))
            } else {
                Ok(SqlValue::Float64(rounded))
            }
        }
        "floor" => match args.first() {
            Some(SqlValue::Null) | None => Ok(SqlValue::Null),
            Some(value) => Ok(SqlValue::Int64(numeric_f64(value)?.floor() as i64)),
        },
        "ceil" | "ceiling" => match args.first() {
            Some(SqlValue::Null) | None => Ok(SqlValue::Null),
            Some(value) => Ok(SqlValue::Int64(numeric_f64(value)?.ceil() as i64)),
        },
        "substring" | "substr" => {
            let Some(value) = args.first() else {
                return Err(SqlError::new("42883", "substring() requires arguments"));
            };
            if value.is_null() {
                return Ok(SqlValue::Null);
            }
            let chars: Vec<char> = value_text(value).chars().collect();
            let start = args.get(1).and_then(int_value).unwrap_or(1);
            let len = args.get(2).and_then(int_value);
            let start = if start > 0 { start as usize - 1 } else { 0 };
            let end = match len {
                Some(n) if n >= 0 => (start + n as usize).min(chars.len()),
                Some(_) => start.min(chars.len()),
                None => chars.len(),
            };
            let start = start.min(chars.len());
            Ok(SqlValue::Utf8(chars[start..end].iter().collect()))
        }
        "now" | "current_timestamp" | "localtimestamp" => {
            Ok(SqlValue::TimestampMs(now_millis()))
        }
        "current_date" => {
            let days = now_millis().div_euclid(86_400_000) as i32;
            Ok(SqlValue::Date32(days))
        }
        "version" => Ok(SqlValue::Utf8("PostgreSQL 17.2 (dendro 0.1)".to_string())),
        "current_schema" | "current_database" => Ok(SqlValue::Utf8("dendro".to_string())),
        "if" | "ifnull" => {
            // MySQL IF(cond, then, else) / IFNULL(a, b)
            if lower == "ifnull" {
                if args.len() != 2 {
                    return Err(SqlError::new("42883", "ifnull() expects two arguments"));
                }
                return Ok(if args[0].is_null() {
                    args[1].clone()
                } else {
                    args[0].clone()
                });
            }
            if args.len() != 3 {
                return Err(SqlError::new("42883", "if() expects three arguments"));
            }
            Ok(if truthy(&args[0]) {
                args[1].clone()
            } else {
                args[2].clone()
            })
        }
        other => Err(SqlError::new(
            "42883",
            format!("function {other}() does not exist"),
        )),
    }
}

fn infer_expr_type(
    module: &Module,
    expr: Expr,
    schema: &[ColBinding],
    param_types: &[ColType],
) -> WireResult<ColType> {
    let op = defining_op(module, expr)?;
    Ok(match op.name.as_str() {
        "std.literal" => {
            let kind = op_string_attr(op, "kind").unwrap_or("null");
            let raw = op_string_attr(op, "value").unwrap_or("");
            match kind {
                "int" => {
                    if raw.parse::<i32>().is_ok() {
                        ColType::Int32
                    } else {
                        ColType::Int64
                    }
                }
                "float" => ColType::Float64,
                "text" => ColType::Utf8,
                "bytes" => ColType::Bytes,
                "param" => raw
                    .parse::<usize>()
                    .ok()
                    .and_then(|index| param_types.get(index).copied())
                    .unwrap_or(ColType::Utf8),
                _ => ColType::Utf8,
            }
        }
        "std.bool_literal" => ColType::Bool,
        "std.field" => {
            let parts = field_parts(module, expr)
                .ok_or_else(|| SqlError::internal("std.field without parts"))?;
            let (table, name) = match parts.as_slice() {
                [name] => (None, name.clone()),
                [table, name] => (Some(table.as_str()), name.clone()),
                _ => return Err(SqlError::undefined_column("schema-qualified column")),
            };
            let (_, binding) = resolve_column(schema, table, &name)?;
            binding.ty
        }
        "std.compare" | "std.logic" | "std.is_null" | "std.in_list" | "std.between"
        | "std.like" | "std.not" => ColType::Bool,
        "std.concat" => ColType::Utf8,
        "std.arith" => {
            let l = op
                .operands
                .first()
                .map(|value| infer_expr_type(module, *value, schema, param_types))
                .transpose()?
                .unwrap_or(ColType::Float64);
            let r = op
                .operands
                .get(1)
                .map(|value| infer_expr_type(module, *value, schema, param_types))
                .transpose()?
                .unwrap_or(ColType::Float64);
            promote_numeric(l, r)
        }
        "std.neg" | "std.pos" => op
            .operands
            .first()
            .map(|value| infer_expr_type(module, *value, schema, param_types))
            .transpose()?
            .unwrap_or(ColType::Float64),
        "std.cast" => {
            let target = op_string_attr(op, "data_type")
                .or_else(|| op_string_attr(op, "target_type"))
                .unwrap_or("TEXT");
            coltype_from_type_name(target)?
        }
        "std.function" => {
            let name = op_string_attr(op, "name").unwrap_or("");
            if name == "__is_truth" {
                ColType::Bool
            } else {
                match name.to_ascii_lowercase().as_str() {
                    "count" | "length" | "char_length" | "character_length" | "octet_length" => {
                        ColType::Int64
                    }
                    "avg" => ColType::Float64,
                    "sum" => {
                        let ty = op
                            .operands
                            .first()
                            .map(|value| infer_expr_type(module, *value, schema, param_types))
                            .transpose()?
                            .unwrap_or(ColType::Int64);
                        if matches!(ty, ColType::Float64) {
                            ColType::Float64
                        } else {
                            ColType::Int64
                        }
                    }
                    "min" | "max" | "coalesce" | "greatest" | "least" | "ifnull" | "if" => op
                        .operands
                        .first()
                        .map(|value| infer_expr_type(module, *value, schema, param_types))
                        .transpose()?
                        .unwrap_or(ColType::Utf8),
                    "lower" | "upper" | "lcase" | "ucase" | "concat" | "concat_ws"
                    | "substring" | "substr" | "version" | "current_schema"
                    | "current_database" => ColType::Utf8,
                    "now" | "current_timestamp" | "localtimestamp" => ColType::TimestampMs,
                    "current_date" => ColType::Date32,
                    "abs" | "round" | "floor" | "ceil" | "ceiling" => op
                        .operands
                        .first()
                        .map(|value| infer_expr_type(module, *value, schema, param_types))
                        .transpose()?
                        .unwrap_or(ColType::Float64),
                    _ => ColType::Utf8,
                }
            }
        }
        "std.case" => {
            let has_operand = op_bool_attr(op, "operand").unwrap_or(false);
            let then_index = 1 + usize::from(has_operand);
            op.operands
                .get(then_index)
                .map(|value| infer_expr_type(module, *value, schema, param_types))
                .transpose()?
                .unwrap_or(ColType::Utf8)
        }
        _ => ColType::Utf8,
    })
}

fn promote_numeric(left: ColType, right: ColType) -> ColType {
    use ColType::*;
    if matches!(left, Float64) || matches!(right, Float64) {
        Float64
    } else if matches!(left, Int64) || matches!(right, Int64) {
        Int64
    } else if matches!(left, Int32) || matches!(right, Int32) {
        Int32
    } else {
        Float64
    }
}

fn resolve_column<'a>(
    schema: &'a [ColBinding],
    table: Option<&str>,
    name: &str,
) -> WireResult<(usize, &'a ColBinding)> {
    let mut matches = Vec::new();
    for (index, binding) in schema.iter().enumerate() {
        if !binding.name.eq_ignore_ascii_case(name) {
            continue;
        }
        if let Some(qualifier) = table {
            if !binding
                .table
                .as_deref()
                .is_some_and(|t| t.eq_ignore_ascii_case(qualifier))
            {
                continue;
            }
        }
        matches.push((index, binding));
    }
    match matches.len() {
        0 => Err(SqlError::undefined_column(format!(
            "column \"{name}\" does not exist"
        ))),
        1 => Ok(matches.remove(0)),
        _ => Err(SqlError::new(
            "42702",
            format!("column reference \"{name}\" is ambiguous"),
        )),
    }
}

fn default_column_name(module: &Module, expr: Expr, schema: &[ColBinding]) -> String {
    if let Some(parts) = field_parts(module, expr) {
        if let Some(name) = parts.last() {
            let table = if parts.len() >= 2 {
                Some(parts[parts.len() - 2].as_str())
            } else {
                None
            };
            if let Ok((_, binding)) = resolve_column(schema, table, name) {
                return binding.name.clone();
            }
            return name.clone();
        }
    }
    if let Ok(op) = defining_op(module, expr) {
        if op.name == "std.function" {
            if let Some(name) = op_string_attr(op, "name") {
                return name.to_string();
            }
        }
    }
    "?column?".to_string()
}

fn coltype_from_ir_type(ty: &Type) -> WireResult<ColType> {
    Ok(match ty {
        Type::Bool => ColType::Bool,
        Type::I32 => ColType::Int32,
        Type::I64 => ColType::Int64,
        Type::Text => ColType::Utf8,
        Type::Other(name) => coltype_from_type_name(name)?,
        other => {
            return Err(SqlError::datatype_mismatch(format!(
                "unsupported column type {other:?}"
            )))
        }
    })
}

fn coltype_from_type_name(name: &str) -> WireResult<ColType> {
    let upper = name.trim().to_ascii_uppercase();
    Ok(match upper.as_str() {
        "BOOL" | "BOOLEAN" => ColType::Bool,
        "INT" | "INTEGER" | "INT4" | "INT32" | "SMALLINT" | "SERIAL" => ColType::Int32,
        "BIGINT" | "INT8" | "INT64" => ColType::Int64,
        "FLOAT" | "FLOAT4" | "FLOAT8" | "REAL" | "DOUBLE" | "DOUBLE PRECISION"
        | "NUMERIC" | "DECIMAL" => ColType::Float64,
        "TEXT" | "VARCHAR" | "CHAR" | "CHARACTER VARYING" | "NAME" => ColType::Utf8,
        "BYTEA" | "BYTES" | "BLOB" | "BINARY" | "VARBINARY" => ColType::Bytes,
        "DATE" => ColType::Date32,
        "TIMESTAMP" | "TIMESTAMP WITHOUT TIME ZONE" | "TIMESTAMPTZ"
        | "TIMESTAMP WITH TIME ZONE" | "DATETIME" => ColType::TimestampMs,
        other => {
            return Err(SqlError::datatype_mismatch(format!(
                "unsupported type {other}"
            )))
        }
    })
}

fn coerce_value(value: SqlValue, ty: ColType, column: &str) -> WireResult<SqlValue> {
    if value.is_null() {
        return Ok(SqlValue::Null);
    }
    let result = match ty {
        ColType::Bool => match value {
            SqlValue::Bool(v) => SqlValue::Bool(v),
            SqlValue::Int32(v) => SqlValue::Bool(v != 0),
            SqlValue::Int64(v) => SqlValue::Bool(v != 0),
            SqlValue::Utf8(s) => match s.to_ascii_lowercase().as_str() {
                "t" | "true" | "1" | "yes" | "on" => SqlValue::Bool(true),
                "f" | "false" | "0" | "no" | "off" => SqlValue::Bool(false),
                _ => return Err(SqlError::invalid_text(format!("invalid input syntax for type boolean: \"{s}\""))),
            },
            other => return Err(SqlError::datatype_mismatch(format!("cannot coerce {} to boolean", other.type_name()))),
        },
        ColType::Int32 => match value {
            SqlValue::Int32(v) => SqlValue::Int32(v),
            SqlValue::Int64(v) => SqlValue::Int32(v.try_into().map_err(|_| SqlError::new("22003", "integer out of range"))?),
            SqlValue::Bool(v) => SqlValue::Int32(v as i32),
            SqlValue::Float64(v) => SqlValue::Int32(v.round() as i32),
            SqlValue::Utf8(s) => SqlValue::Int32(
                s.trim()
                    .parse::<i32>()
                    .map_err(|_| SqlError::invalid_text(format!("invalid input syntax for type integer: \"{s}\"")))?,
            ),
            other => return Err(SqlError::datatype_mismatch(format!("cannot coerce {} to integer", other.type_name()))),
        },
        ColType::Int64 => match value {
            SqlValue::Int32(v) => SqlValue::Int64(v as i64),
            SqlValue::Int64(v) => SqlValue::Int64(v),
            SqlValue::Bool(v) => SqlValue::Int64(v as i64),
            SqlValue::Float64(v) => SqlValue::Int64(v.round() as i64),
            SqlValue::Utf8(s) => SqlValue::Int64(
                s.trim()
                    .parse::<i64>()
                    .map_err(|_| SqlError::invalid_text(format!("invalid input syntax for type bigint: \"{s}\"")))?,
            ),
            other => return Err(SqlError::datatype_mismatch(format!("cannot coerce {} to bigint", other.type_name()))),
        },
        ColType::Float64 => SqlValue::Float64(numeric_f64(&value).map_err(|_| {
            SqlError::datatype_mismatch(format!("cannot coerce {} to double precision", value.type_name()))
        })?),
        ColType::Utf8 => match value {
            SqlValue::Utf8(_) => value,
            SqlValue::Bytes(bytes) => SqlValue::Utf8(String::from_utf8_lossy(&bytes).into_owned()),
            other => SqlValue::Utf8(value_text(&other)),
        },
        ColType::Bytes => match value {
            SqlValue::Bytes(_) => value,
            SqlValue::Utf8(s) => SqlValue::Bytes(s.into_bytes()),
            other => SqlValue::Bytes(value_text(&other).into_bytes()),
        },
        ColType::Date32 => match value {
            SqlValue::Date32(d) => SqlValue::Date32(d),
            SqlValue::TimestampMs(ms) => SqlValue::Date32(ms.div_euclid(86_400_000) as i32),
            SqlValue::Utf8(s) => SqlValue::Date32(parse_date(&s)?),
            other => return Err(SqlError::datatype_mismatch(format!("cannot coerce {} to date", other.type_name()))),
        },
        ColType::TimestampMs => match value {
            SqlValue::TimestampMs(ms) => SqlValue::TimestampMs(ms),
            SqlValue::Date32(d) => SqlValue::TimestampMs(d as i64 * 86_400_000),
            SqlValue::Utf8(s) => SqlValue::TimestampMs(parse_timestamp(&s)?),
            other => return Err(SqlError::datatype_mismatch(format!("cannot coerce {} to timestamp", other.type_name()))),
        },
    };
    let _ = column;
    Ok(result)
}

fn normalize_value(value: &SqlValue, ty: ColType) -> SqlValue {
    if value.is_null() {
        return SqlValue::Null;
    }
    let matches = match ty {
        ColType::Bool => matches!(value, SqlValue::Bool(_)),
        ColType::Int32 => matches!(value, SqlValue::Int32(_)),
        ColType::Int64 => matches!(value, SqlValue::Int64(_)),
        ColType::Float64 => matches!(value, SqlValue::Float64(_)),
        ColType::Utf8 => matches!(value, SqlValue::Utf8(_)),
        ColType::Bytes => matches!(value, SqlValue::Bytes(_)),
        ColType::Date32 => matches!(value, SqlValue::Date32(_)),
        ColType::TimestampMs => matches!(value, SqlValue::TimestampMs(_)),
    };
    if matches {
        value.clone()
    } else {
        coerce_value(value.clone(), ty, "").unwrap_or_else(|_| value.clone())
    }
}

fn cast_value(value: SqlValue, target: &str) -> WireResult<SqlValue> {
    if value.is_null() {
        return Ok(SqlValue::Null);
    }
    let ty = coltype_from_type_name(target)?;
    cast_value_inner(&value, ty)
}

fn cast_value_inner(value: &SqlValue, ty: ColType) -> WireResult<SqlValue> {
    let result = match ty {
        ColType::Bool => match value {
            SqlValue::Bool(v) => SqlValue::Bool(*v),
            SqlValue::Int32(v) => SqlValue::Bool(*v != 0),
            SqlValue::Int64(v) => SqlValue::Bool(*v != 0),
            SqlValue::Utf8(s) => match s.to_ascii_lowercase().as_str() {
                "t" | "true" | "1" | "yes" | "on" => SqlValue::Bool(true),
                "f" | "false" | "0" | "no" | "off" => SqlValue::Bool(false),
                _ => return Err(SqlError::invalid_text("bad bool")),
            },
            _ => return Err(SqlError::datatype_mismatch("bad cast")),
        },
        ColType::Int32 => match value {
            SqlValue::Int32(v) => SqlValue::Int32(*v),
            SqlValue::Int64(v) => SqlValue::Int32(
                i32::try_from(*v).map_err(|_| SqlError::new("22003", "out of range"))?,
            ),
            SqlValue::Bool(v) => SqlValue::Int32(*v as i32),
            SqlValue::Float64(v) => SqlValue::Int32(v.round() as i32),
            SqlValue::Utf8(s) => SqlValue::Int32(
                s.trim()
                    .parse()
                    .map_err(|_| SqlError::invalid_text("bad int"))?,
            ),
            _ => return Err(SqlError::datatype_mismatch("bad cast")),
        },
        ColType::Int64 => match value {
            SqlValue::Int32(v) => SqlValue::Int64(*v as i64),
            SqlValue::Int64(v) => SqlValue::Int64(*v),
            SqlValue::Bool(v) => SqlValue::Int64(*v as i64),
            SqlValue::Float64(v) => SqlValue::Int64(v.round() as i64),
            SqlValue::Utf8(s) => SqlValue::Int64(
                s.trim()
                    .parse()
                    .map_err(|_| SqlError::invalid_text("bad bigint"))?,
            ),
            _ => return Err(SqlError::datatype_mismatch("bad cast")),
        },
        ColType::Float64 => SqlValue::Float64(numeric_f64(value)?),
        ColType::Utf8 => SqlValue::Utf8(value_text(value)),
        ColType::Bytes => match value {
            SqlValue::Bytes(b) => SqlValue::Bytes(b.clone()),
            SqlValue::Utf8(s) => SqlValue::Bytes(s.as_bytes().to_vec()),
            other => SqlValue::Bytes(value_text(other).into_bytes()),
        },
        ColType::Date32 => match value {
            SqlValue::Date32(d) => SqlValue::Date32(*d),
            SqlValue::TimestampMs(ms) => SqlValue::Date32(ms.div_euclid(86_400_000) as i32),
            SqlValue::Utf8(s) => SqlValue::Date32(parse_date(s)?),
            _ => return Err(SqlError::datatype_mismatch("bad cast")),
        },
        ColType::TimestampMs => match value {
            SqlValue::TimestampMs(ms) => SqlValue::TimestampMs(*ms),
            SqlValue::Date32(d) => SqlValue::TimestampMs(*d as i64 * 86_400_000),
            SqlValue::Utf8(s) => SqlValue::TimestampMs(parse_timestamp(s)?),
            _ => return Err(SqlError::datatype_mismatch("bad cast")),
        },
    };
    Ok(result)
}

fn parse_date(input: &str) -> WireResult<i32> {
    let s = input.trim();
    let mut parts = s.split('-');
    let y: i64 = parts
        .next()
        .and_then(|p| p.parse().ok())
        .ok_or_else(|| SqlError::invalid_text(format!("invalid date: {input}")))?;
    let m: u32 = parts
        .next()
        .and_then(|p| p.parse().ok())
        .ok_or_else(|| SqlError::invalid_text(format!("invalid date: {input}")))?;
    let d: u32 = parts
        .next()
        .and_then(|p| p.parse().ok())
        .ok_or_else(|| SqlError::invalid_text(format!("invalid date: {input}")))?;
    if parts.next().is_some() || !(1..=12).contains(&m) || !(1..=31).contains(&d) {
        return Err(SqlError::invalid_text(format!("invalid date: {input}")));
    }
    Ok(days_from_civil(y, m, d) as i32)
}

fn parse_timestamp(input: &str) -> WireResult<i64> {
    let s = input.trim();
    let (date_part, time_part) = match s.find(['T', ' ']) {
        Some(idx) => (&s[..idx], &s[idx + 1..]),
        None => (s, "00:00:00"),
    };
    let days = parse_date(date_part)? as i64;
    let mut time = time_part.trim();
    let mut millis = 0i64;
    if let Some((base, frac)) = time.split_once('.') {
        time = base;
        let frac = &frac[..frac.len().min(3)];
        millis = frac.parse::<i64>().unwrap_or(0) * 10i64.pow(3 - frac.len() as u32);
    }
    let mut parts = time.split(':');
    let hh: i64 = parts
        .next()
        .and_then(|p| p.parse().ok())
        .ok_or_else(|| SqlError::invalid_text(format!("invalid timestamp: {input}")))?;
    let mm: i64 = parts
        .next()
        .unwrap_or("0")
        .parse()
        .map_err(|_| SqlError::invalid_text(format!("invalid timestamp: {input}")))?;
    let ss: i64 = parts
        .next()
        .unwrap_or("0")
        .parse()
        .map_err(|_| SqlError::invalid_text(format!("invalid timestamp: {input}")))?;
    if !(0..=23).contains(&hh) || !(0..=59).contains(&mm) || !(0..=59).contains(&ss) {
        return Err(SqlError::invalid_text(format!("invalid timestamp: {input}")));
    }
    Ok(days * 86_400_000 + (hh * 3600 + mm * 60 + ss) * 1000 + millis)
}

fn value_text(value: &SqlValue) -> String {
    match value {
        SqlValue::Bytes(bytes) => format!(
            "\\x{}",
            bytes.iter().map(|b| format!("{b:02x}")).collect::<String>()
        ),
        other => to_text(other.clone()),
    }
}

fn truth_value(value: &SqlValue) -> Option<bool> {
    match value {
        SqlValue::Null => None,
        SqlValue::Bool(v) => Some(*v),
        SqlValue::Int32(v) => Some(*v != 0),
        SqlValue::Int64(v) => Some(*v != 0),
        SqlValue::Utf8(s) => match s.to_ascii_lowercase().as_str() {
            "true" | "t" | "1" | "yes" | "on" => Some(true),
            "false" | "f" | "0" | "no" | "off" => Some(false),
            _ => None,
        },
        _ => Some(true),
    }
}

fn truthy(value: &SqlValue) -> bool {
    matches!(truth_value(value), Some(true))
}

fn int_value(value: &SqlValue) -> Option<i64> {
    match value {
        SqlValue::Int32(v) => Some(*v as i64),
        SqlValue::Int64(v) => Some(*v),
        SqlValue::Bool(v) => Some(*v as i64),
        _ => None,
    }
}

fn numeric_f64(value: &SqlValue) -> WireResult<f64> {
    match value {
        SqlValue::Int32(v) => Ok(*v as f64),
        SqlValue::Int64(v) => Ok(*v as f64),
        SqlValue::Float64(v) => Ok(*v),
        SqlValue::Bool(v) => Ok(*v as i32 as f64),
        SqlValue::Utf8(s) => s
            .trim()
            .parse::<f64>()
            .map_err(|_| SqlError::invalid_text(format!("invalid numeric value: {s}"))),
        other => Err(SqlError::datatype_mismatch(format!(
            "{} is not numeric",
            other.type_name()
        ))),
    }
}

fn compare_values(left: &SqlValue, right: &SqlValue) -> WireResult<Ordering> {
    let ord = match (left, right) {
        (SqlValue::Int32(a), SqlValue::Int32(b)) => a.cmp(b),
        (SqlValue::Int32(a), SqlValue::Int64(b)) => (*a as i64).cmp(b),
        (SqlValue::Int64(a), SqlValue::Int32(b)) => a.cmp(&(*b as i64)),
        (SqlValue::Int64(a), SqlValue::Int64(b)) => a.cmp(b),
        (
            SqlValue::Int32(_) | SqlValue::Int64(_),
            SqlValue::Float64(b),
        ) => numeric_f64(left)?.partial_cmp(b).unwrap_or(Ordering::Equal),
        (
            SqlValue::Float64(a),
            SqlValue::Int32(_) | SqlValue::Int64(_),
        ) => a.partial_cmp(&numeric_f64(right)?).unwrap_or(Ordering::Equal),
        (SqlValue::Float64(a), SqlValue::Float64(b)) => a.partial_cmp(b).unwrap_or(Ordering::Equal),
        (SqlValue::Bool(a), SqlValue::Bool(b)) => a.cmp(b),
        (SqlValue::Utf8(a), SqlValue::Utf8(b)) => a.cmp(b),
        (SqlValue::Bytes(a), SqlValue::Bytes(b)) => a.cmp(b),
        (SqlValue::Date32(a), SqlValue::Date32(b)) => a.cmp(b),
        (SqlValue::TimestampMs(a), SqlValue::TimestampMs(b)) => a.cmp(b),
        (SqlValue::Date32(a), SqlValue::TimestampMs(b)) => {
            (*a as i64 * 86_400_000).cmp(b)
        }
        (SqlValue::TimestampMs(a), SqlValue::Date32(b)) => {
            a.cmp(&(*b as i64 * 86_400_000))
        }
        (SqlValue::Bool(a), SqlValue::Int32(b)) => (*a as i32).cmp(b),
        (SqlValue::Int32(a), SqlValue::Bool(b)) => a.cmp(&(*b as i32)),
        (SqlValue::Bool(a), SqlValue::Int64(b)) => (*a as i64).cmp(b),
        (SqlValue::Int64(a), SqlValue::Bool(b)) => a.cmp(&(*b as i64)),
        (SqlValue::Utf8(_), _) | (_, SqlValue::Utf8(_)) => value_text(left).cmp(&value_text(right)),
        _ => {
            return Err(SqlError::datatype_mismatch(format!(
                "cannot compare {} and {}",
                left.type_name(),
                right.type_name()
            )))
        }
    };
    Ok(ord)
}

fn compare_for_sort(a: &SqlValue, b: &SqlValue, nulls_first: bool) -> Ordering {
    match (a.is_null(), b.is_null()) {
        (true, true) => Ordering::Equal,
        (true, false) => {
            if nulls_first {
                Ordering::Less
            } else {
                Ordering::Greater
            }
        }
        (false, true) => {
            if nulls_first {
                Ordering::Greater
            } else {
                Ordering::Less
            }
        }
        (false, false) => compare_values(a, b).unwrap_or(Ordering::Equal),
    }
}

fn non_negative_usize(value: &SqlValue, what: &str) -> WireResult<usize> {
    match int_value(value) {
        Some(v) if v >= 0 => usize::try_from(v)
            .map_err(|_| SqlError::new("22003", format!("{what} out of range"))),
        _ => Err(SqlError::invalid_text(format!(
            "invalid {what} value: {}",
            value_text(value)
        ))),
    }
}

fn row_key(row: &[SqlValue]) -> String {
    let mut out = String::new();
    for value in row {
        out.push_str(&value_key(value));
        out.push('\u{1f}');
    }
    out
}

fn value_key(value: &SqlValue) -> String {
    match value {
        SqlValue::Null => "N".to_string(),
        SqlValue::Bool(v) => format!("B:{v}"),
        SqlValue::Int32(v) => format!("I:{v}"),
        SqlValue::Int64(v) => format!("I:{v}"),
        SqlValue::Float64(v) => format!("F:{:x}", v.to_bits()),
        SqlValue::Utf8(s) => format!("S:{s}"),
        SqlValue::Bytes(b) => format!("Y:{b:?}"),
        SqlValue::Date32(d) => format!("D:{d}"),
        SqlValue::TimestampMs(ms) => format!("T:{ms}"),
    }
}

fn find_column_def(columns: &[Column], name: &str) -> WireResult<usize> {
    columns
        .iter()
        .position(|col| col.name.eq_ignore_ascii_case(name))
        .ok_or_else(|| {
            SqlError::undefined_column(format!("column \"{name}\" does not exist"))
        })
}

fn validate_table(table: &Table, rows: &[Vec<SqlValue>]) -> WireResult<()> {
    for key in &table.primary_key {
        validate_unique(table, rows, std::slice::from_ref(key))?;
    }
    for key in &table.unique_keys {
        validate_unique(table, rows, key)?;
    }
    Ok(())
}

fn validate_unique(table: &Table, rows: &[Vec<SqlValue>], columns: &[usize]) -> WireResult<()> {
    let mut seen = HashSet::new();
    for row in rows {
        let mut key = String::new();
        let mut has_null = false;
        for &index in columns {
            let value = &row[index];
            if value.is_null() {
                has_null = true;
                break;
            }
            key.push_str(&value_key(value));
            key.push('\u{1f}');
        }
        if has_null {
            continue;
        }
        if !seen.insert(key) {
            let names: Vec<&str> = columns
                .iter()
                .map(|&index| table.columns[index].name.as_str())
                .collect();
            return Err(SqlError::duplicate_key(format!(
                "duplicate key value violates unique constraint ({})",
                names.join(", ")
            )));
        }
    }
    Ok(())
}

fn now_millis() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

// Keep helper used in tests / future type display without dead-code noise.
impl MemorySession {
    pub fn current_user(&self) -> &str {
        &self.user
    }
}
