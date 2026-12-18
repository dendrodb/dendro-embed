//! Real SQLite connection / transaction / session adapter.
//!
//! Unlike the pure-Rust `MemorySession` runtime, this module links the system
//! `libsqlite3` and owns real SQLite connections with genuine transaction,
//! savepoint, rollback and file persistence semantics.  It lives in
//! `dendro-embed` (never in `dendro-gateway`, which stays wire-only).
//!
//! Boundaries preserved:
//! - semantic queries (`query_semantic_oql` / `query_semantic_odata`) and
//!   semantic-rewritten physical SQL must be lowered through `dendro-parse`
//!   into `dendro-ir` IR/SSA and emitted to canonical SQLite SQL; raw SQL
//!   replay of application expressions is never performed;
//! - a physical table always wins over a semantic binding; semantic resolution
//!   runs only when the physical statement references an unknown table;
//! - transaction start pins the active semantic snapshot (provider switch
//!   mid-transaction does not affect the running transaction; missing pinned
//!   history fails closed); commit/rollback releases the pin;
//! - transaction/savepoint methods use explicit SQLite control statements and
//!   fail closed on invalid nesting/unknown savepoints/busy locks.

#![allow(non_camel_case_types)]

use std::ffi::{CStr, CString};
use std::os::raw::{c_char, c_int, c_void};
use std::ptr;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use dendro_ir::meta::MetaError;
use dendro_ir::observe::RewriteContext;
use dendro_ir::semantic::{SemanticAccessContext, SemanticProvider};
use dendro_ir::wire::{
    ColType, ColumnMeta, Output, RecordSet, SqlError, SqlValue, WireResult,
};
use dendro_parse::statement::{parse_statements, Dialect, Stmt};
use dendro_parse::{parse_odata_to_ssa, parse_oql_to_ssa, parse_to_ssa};

use crate::semantic::transaction_provider_for_snapshot;
use crate::QueryResult;

const SQLITE_OK: c_int = 0;
const SQLITE_ROW: c_int = 100;
const SQLITE_DONE: c_int = 101;
const SQLITE_OPEN_READWRITE: c_int = 0x0000_0002;
const SQLITE_OPEN_CREATE: c_int = 0x0000_0004;
const SQLITE_OPEN_URI: c_int = 0x0000_0040;
const SQLITE_OPEN_FULLMUTEX: c_int = 0x0001_0000;
const SQLITE_INTEGER: c_int = 1;
const SQLITE_FLOAT: c_int = 2;
const SQLITE_TEXT: c_int = 3;
const SQLITE_BLOB: c_int = 4;
const SQLITE_NULL: c_int = 5;

#[repr(C)]
struct sqlite3 {
    _private: [u8; 0],
}

#[repr(C)]
struct sqlite3_stmt {
    _private: [u8; 0],
}

type Destructor = Option<unsafe extern "C" fn(*mut c_void)>;

#[link(name = "sqlite3")]
extern "C" {
    fn sqlite3_open_v2(
        filename: *const c_char,
        pp_db: *mut *mut sqlite3,
        flags: c_int,
        z_vfs: *const c_char,
    ) -> c_int;
    fn sqlite3_close_v2(db: *mut sqlite3) -> c_int;
    fn sqlite3_errmsg(db: *mut sqlite3) -> *const c_char;
    fn sqlite3_busy_timeout(db: *mut sqlite3, ms: c_int) -> c_int;
    fn sqlite3_exec(
        db: *mut sqlite3,
        sql: *const c_char,
        callback: Option<
            unsafe extern "C" fn(*mut c_void, c_int, *mut *mut c_char, *mut *mut c_char) -> c_int,
        >,
        arg: *mut c_void,
        errmsg: *mut *mut c_char,
    ) -> c_int;
    fn sqlite3_free(ptr: *mut c_void);
    fn sqlite3_prepare_v2(
        db: *mut sqlite3,
        sql: *const c_char,
        n_byte: c_int,
        stmt: *mut *mut sqlite3_stmt,
        tail: *mut *const c_char,
    ) -> c_int;
    fn sqlite3_finalize(stmt: *mut sqlite3_stmt) -> c_int;
    fn sqlite3_step(stmt: *mut sqlite3_stmt) -> c_int;
    fn sqlite3_bind_null(stmt: *mut sqlite3_stmt, index: c_int) -> c_int;
    fn sqlite3_bind_int64(stmt: *mut sqlite3_stmt, index: c_int, value: i64) -> c_int;
    fn sqlite3_bind_double(stmt: *mut sqlite3_stmt, index: c_int, value: f64) -> c_int;
    fn sqlite3_bind_text(
        stmt: *mut sqlite3_stmt,
        index: c_int,
        text: *const c_char,
        n: c_int,
        destructor: Destructor,
    ) -> c_int;
    fn sqlite3_bind_blob(
        stmt: *mut sqlite3_stmt,
        index: c_int,
        data: *const c_void,
        n: c_int,
        destructor: Destructor,
    ) -> c_int;
    fn sqlite3_column_count(stmt: *mut sqlite3_stmt) -> c_int;
    fn sqlite3_column_name(stmt: *mut sqlite3_stmt, column: c_int) -> *const c_char;
    fn sqlite3_column_decltype(stmt: *mut sqlite3_stmt, column: c_int) -> *const c_char;
    fn sqlite3_column_type(stmt: *mut sqlite3_stmt, column: c_int) -> c_int;
    fn sqlite3_column_int64(stmt: *mut sqlite3_stmt, column: c_int) -> i64;
    fn sqlite3_column_double(stmt: *mut sqlite3_stmt, column: c_int) -> f64;
    fn sqlite3_column_text(stmt: *mut sqlite3_stmt, column: c_int) -> *const u8;
    fn sqlite3_column_blob(stmt: *mut sqlite3_stmt, column: c_int) -> *const c_void;
    fn sqlite3_column_bytes(stmt: *mut sqlite3_stmt, column: c_int) -> c_int;
    fn sqlite3_changes(db: *mut sqlite3) -> c_int;
    fn sqlite3_get_autocommit(db: *mut sqlite3) -> c_int;
}

static MEMORY_COUNTER: AtomicU64 = AtomicU64::new(0);

struct RawConnection {
    db: *mut sqlite3,
}

unsafe impl Send for RawConnection {}

impl RawConnection {
    fn open(path: &str, flags: c_int, busy_timeout_ms: u32) -> WireResult<Self> {
        let path_c = CString::new(path)
            .map_err(|_| SqlError::new("HY000", "SQLite path contains NUL bytes"))?;
        let mut db: *mut sqlite3 = ptr::null_mut();
        let rc = unsafe {
            sqlite3_open_v2(
                path_c.as_ptr(),
                &mut db,
                flags,
                ptr::null(),
            )
        };
        if rc != SQLITE_OK {
            let message = if db.is_null() {
                format!("sqlite3_open_v2 failed with code {rc}")
            } else {
                let text = unsafe {
                    let ptr = sqlite3_errmsg(db);
                    if ptr.is_null() {
                        String::new()
                    } else {
                        CStr::from_ptr(ptr).to_string_lossy().into_owned()
                    }
                };
                unsafe {
                    sqlite3_close_v2(db);
                }
                format!("sqlite3_open_v2 failed: {text}")
            };
            return Err(map_sqlite_error_code(rc, message));
        }
        let conn = Self { db };
        let rc = unsafe { sqlite3_busy_timeout(conn.db, busy_timeout_ms.min(i32::MAX as u32) as c_int) };
        if rc != SQLITE_OK {
            return Err(conn.last_error(rc));
        }
        Ok(conn)
    }

    fn last_error(&self, code: c_int) -> SqlError {
        let message = unsafe {
            let ptr = sqlite3_errmsg(self.db);
            if ptr.is_null() {
                format!("sqlite error code {code}")
            } else {
                CStr::from_ptr(ptr).to_string_lossy().into_owned()
            }
        };
        map_sqlite_error_code(code, message)
    }

    fn exec_simple(&self, sql: &str) -> WireResult<()> {
        let c_sql = CString::new(sql)
            .map_err(|_| SqlError::new("HY000", "SQL contains NUL bytes"))?;
        let mut errmsg: *mut c_char = ptr::null_mut();
        let rc = unsafe {
            sqlite3_exec(
                self.db,
                c_sql.as_ptr(),
                None,
                ptr::null_mut(),
                &mut errmsg,
            )
        };
        if rc != SQLITE_OK {
            let message = if errmsg.is_null() {
                self.last_error(rc).message
            } else {
                let text = unsafe { CStr::from_ptr(errmsg).to_string_lossy().into_owned() };
                unsafe { sqlite3_free(errmsg as *mut c_void) };
                text
            };
            return Err(map_sqlite_error_code(rc, message));
        }
        Ok(())
    }

    fn run_statement(&self, sql: &str, params: &[SqlValue]) -> WireResult<StatementOutcome> {
        let c_sql = CString::new(sql)
            .map_err(|_| SqlError::new("HY000", "SQL contains NUL bytes"))?;
        let mut stmt: *mut sqlite3_stmt = ptr::null_mut();
        let mut tail: *const c_char = ptr::null();
        let rc = unsafe {
            sqlite3_prepare_v2(self.db, c_sql.as_ptr(), -1, &mut stmt, &mut tail)
        };
        if rc != SQLITE_OK || stmt.is_null() {
            return Err(self.last_error(rc));
        }
        let guard = StatementGuard(stmt);
        if !tail.is_null() {
            let remainder = unsafe { CStr::from_ptr(tail).to_string_lossy() };
            if !remainder.trim().is_empty() {
                return Err(SqlError::new(
                    "42601",
                    format!("multiple or trailing SQL statements in one adapter call: `{remainder}`"),
                ));
            }
        }
        // Bind parameters while keeping owned C strings/blobs alive until step
        // and finalize finish.
        let mut text_storage: Vec<CString> = Vec::new();
        let mut blob_storage: Vec<Vec<u8>> = Vec::new();
        for (index, value) in params.iter().enumerate() {
            let bind_index = (index + 1) as c_int;
            let rc = match value {
                SqlValue::Null => unsafe { sqlite3_bind_null(guard.0, bind_index) },
                SqlValue::Bool(flag) => unsafe {
                    sqlite3_bind_int64(guard.0, bind_index, if *flag { 1 } else { 0 })
                },
                SqlValue::Int32(value) => unsafe {
                    sqlite3_bind_int64(guard.0, bind_index, *value as i64)
                },
                SqlValue::Int64(value) => unsafe { sqlite3_bind_int64(guard.0, bind_index, *value) },
                SqlValue::Float64(value) => unsafe {
                    sqlite3_bind_double(guard.0, bind_index, *value)
                },
                SqlValue::Utf8(value) => {
                    let text = CString::new(value.as_str())
                        .map_err(|_| SqlError::new("HY000", "SQL text parameter contains NUL"))?;
                    let rc = unsafe {
                        sqlite3_bind_text(
                            guard.0,
                            bind_index,
                            text.as_ptr(),
                            value.len() as c_int,
                            None,
                        )
                    };
                    text_storage.push(text);
                    rc
                }
                SqlValue::Bytes(value) => {
                    let rc = unsafe {
                        sqlite3_bind_blob(
                            guard.0,
                            bind_index,
                            value.as_ptr() as *const c_void,
                            value.len() as c_int,
                            None,
                        )
                    };
                    blob_storage.push(value.clone());
                    rc
                }
                SqlValue::Date32(value) => unsafe {
                    sqlite3_bind_int64(guard.0, bind_index, *value as i64)
                },
                SqlValue::TimestampMs(value) => unsafe {
                    sqlite3_bind_int64(guard.0, bind_index, *value)
                },
            };
            if rc != SQLITE_OK {
                return Err(self.last_error(rc));
            }
        }
        let column_count = unsafe { sqlite3_column_count(guard.0) };
        if column_count > 0 {
            let mut columns = Vec::with_capacity(column_count as usize);
            for column in 0..column_count {
                let name = unsafe {
                    let ptr = sqlite3_column_name(guard.0, column);
                    if ptr.is_null() {
                        format!("column_{column}")
                    } else {
                        CStr::from_ptr(ptr).to_string_lossy().into_owned()
                    }
                };
                let ty = unsafe {
                    let ptr = sqlite3_column_decltype(guard.0, column);
                    if ptr.is_null() {
                        ColType::Utf8
                    } else {
                        column_type_from_decl(CStr::from_ptr(ptr).to_str().unwrap_or(""))
                    }
                };
                columns.push(ColumnMeta { name, ty });
            }
            let mut rows = Vec::new();
            loop {
                let rc = unsafe { sqlite3_step(guard.0) };
                match rc {
                    SQLITE_ROW => {
                        let mut row = Vec::with_capacity(column_count as usize);
                        for column in 0..column_count {
                            let ty = unsafe { sqlite3_column_type(guard.0, column) };
                            let value = match ty {
                                SQLITE_INTEGER => {
                                    SqlValue::Int64(unsafe { sqlite3_column_int64(guard.0, column) })
                                }
                                SQLITE_FLOAT => {
                                    SqlValue::Float64(unsafe { sqlite3_column_double(guard.0, column) })
                                }
                                SQLITE_TEXT => {
                                    let len = unsafe { sqlite3_column_bytes(guard.0, column) };
                                    let ptr = unsafe { sqlite3_column_text(guard.0, column) };
                                    let bytes = if ptr.is_null() || len <= 0 {
                                        &[][..]
                                    } else {
                                        unsafe { std::slice::from_raw_parts(ptr, len as usize) }
                                    };
                                    SqlValue::Utf8(String::from_utf8_lossy(bytes).into_owned())
                                }
                                SQLITE_BLOB => {
                                    let len = unsafe { sqlite3_column_bytes(guard.0, column) };
                                    let ptr = unsafe { sqlite3_column_blob(guard.0, column) };
                                    let bytes = if ptr.is_null() || len <= 0 {
                                        Vec::new()
                                    } else {
                                        unsafe {
                                            std::slice::from_raw_parts(ptr as *const u8, len as usize)
                                                .to_vec()
                                        }
                                    };
                                    SqlValue::Bytes(bytes)
                                }
                                SQLITE_NULL | _ => SqlValue::Null,
                            };
                            row.push(value);
                        }
                        rows.push(row);
                    }
                    SQLITE_DONE => break,
                    other => return Err(self.last_error(other)),
                }
            }
            drop(guard);
            drop(text_storage);
            drop(blob_storage);
            return Ok(StatementOutcome::Rows(RecordSet { columns, rows }));
        }
        loop {
            let rc = unsafe { sqlite3_step(guard.0) };
            match rc {
                SQLITE_DONE => break,
                SQLITE_ROW => continue,
                other => return Err(self.last_error(other)),
            }
        }
        let affected = unsafe { sqlite3_changes(self.db) }.max(0) as u64;
        drop(guard);
        drop(text_storage);
        drop(blob_storage);
        Ok(StatementOutcome::Command {
            tag: command_tag(sql),
            affected,
        })
    }

    fn in_transaction(&self) -> bool {
        unsafe { sqlite3_get_autocommit(self.db) == 0 }
    }
}

impl Drop for RawConnection {
    fn drop(&mut self) {
        if !self.db.is_null() {
            unsafe {
                sqlite3_close_v2(self.db);
            }
            self.db = ptr::null_mut();
        }
    }
}

struct StatementGuard(*mut sqlite3_stmt);

impl Drop for StatementGuard {
    fn drop(&mut self) {
        if !self.0.is_null() {
            unsafe {
                sqlite3_finalize(self.0);
            }
            self.0 = ptr::null_mut();
        }
    }
}

enum StatementOutcome {
    Rows(RecordSet),
    Command { tag: &'static str, affected: u64 },
}

fn command_tag(sql: &str) -> &'static str {
    let first = sql
        .trim_start()
        .split_whitespace()
        .next()
        .unwrap_or("")
        .to_ascii_uppercase();
    match first.as_str() {
        "CREATE" => "CREATE",
        "DROP" => "DROP",
        "INSERT" => "INSERT",
        "UPDATE" => "UPDATE",
        "DELETE" => "DELETE",
        "BEGIN" => "BEGIN",
        "COMMIT" => "COMMIT",
        "ROLLBACK" => "ROLLBACK",
        _ => "OK",
    }
}

fn column_type_from_decl(decl: &str) -> ColType {
    let upper = decl.to_ascii_uppercase();
    if upper.contains("INT") {
        ColType::Int64
    } else if upper.contains("REAL") || upper.contains("FLOA") || upper.contains("DOUB") {
        ColType::Float64
    } else if upper.contains("BLOB") {
        ColType::Bytes
    } else if upper.contains("BOOL") {
        ColType::Bool
    } else {
        ColType::Utf8
    }
}

fn map_sqlite_error_code(code: c_int, message: String) -> SqlError {
    let lower = message.to_ascii_lowercase();
    let state = match code {
        5 | 6 => "40001",
        19 => "23505",
        1 if lower.contains("no such table") => "42P01",
        1 if lower.contains("no such column") => "42703",
        1 if lower.contains("syntax error") || lower.contains("incomplete input") => "42601",
        1 if lower.contains("cannot start a transaction")
            || lower.contains("cannot commit")
            || lower.contains("cannot rollback") =>
        {
            "25001"
        }
        _ => "HY000",
    };
    SqlError::new(state, format!("sqlite: {message}"))
}

fn parse_error_to_sql(error: impl std::fmt::Display) -> SqlError {
    SqlError::new("42601", format!("SQL parse/lowering failed: {error}"))
}

fn quote_identifier(name: &str) -> WireResult<String> {
    let mut chars = name.chars();
    let Some(first) = chars.next() else {
        return Err(SqlError::new("42601", "savepoint name must be non-empty"));
    };
    if !(first.is_ascii_alphabetic() || first == '_')
        || !chars.all(|ch| ch.is_ascii_alphanumeric() || ch == '_')
    {
        return Err(SqlError::new(
            "42601",
            format!("savepoint name `{name}` is not a safe ASCII identifier"),
        ));
    }
    Ok(format!("\"{name}\""))
}

struct SqliteInner {
    path: String,
    flags: c_int,
    busy_timeout_ms: AtomicU32,
    provider: Arc<RwLock<Option<Arc<dyn SemanticProvider>>>>,
    /// Keeps shared in-memory databases alive for the database handle lifetime.
    _keeper: Mutex<RawConnection>,
}

/// Real SQLite database handle; `connect()` opens a new independent SQLite
/// connection to the same file or shared in-memory URI.
#[derive(Clone)]
pub struct SqliteDatabase {
    inner: Arc<SqliteInner>,
}

impl SqliteDatabase {
    pub fn open(path: impl AsRef<std::path::Path>) -> WireResult<Self> {
        let path = path.as_ref().to_string_lossy().into_owned();
        if path.trim().is_empty() {
            return Err(SqlError::new("42601", "SQLite database path must be non-empty"));
        }
        if let Some(parent) = path_parent(&path) {
            std::fs::create_dir_all(parent)
                .map_err(|error| SqlError::io(format!("create {}: {error}", parent.display())))?;
        }
        let flags = SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_FULLMUTEX;
        let keeper = RawConnection::open(&path, flags, 5_000)?;
        Ok(Self {
            inner: Arc::new(SqliteInner {
                path,
                flags,
                busy_timeout_ms: AtomicU32::new(5_000),
                provider: Arc::new(RwLock::new(None)),
                _keeper: Mutex::new(keeper),
            }),
        })
    }

    pub fn memory() -> WireResult<Self> {
        let id = MEMORY_COUNTER.fetch_add(1, Ordering::Relaxed);
        let path = format!(
            "file:dendro_embed_sqlite_{}_{}?mode=memory&cache=shared",
            std::process::id(),
            id
        );
        let flags = SQLITE_OPEN_READWRITE
            | SQLITE_OPEN_CREATE
            | SQLITE_OPEN_URI
            | SQLITE_OPEN_FULLMUTEX;
        let keeper = RawConnection::open(&path, flags, 5_000)?;
        Ok(Self {
            inner: Arc::new(SqliteInner {
                path,
                flags,
                busy_timeout_ms: AtomicU32::new(5_000),
                provider: Arc::new(RwLock::new(None)),
                _keeper: Mutex::new(keeper),
            }),
        })
    }

    pub fn path(&self) -> &str {
        &self.inner.path
    }

    pub fn set_busy_timeout_ms(&self, timeout_ms: u32) {
        self.inner.busy_timeout_ms.store(timeout_ms, Ordering::SeqCst);
    }

    pub fn busy_timeout_ms(&self) -> u32 {
        self.inner.busy_timeout_ms.load(Ordering::SeqCst)
    }

    pub fn set_semantic_provider(&self, provider: Arc<dyn SemanticProvider>) {
        let mut guard = self
            .inner
            .provider
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *guard = Some(provider);
    }

    pub fn clear_semantic_provider(&self) {
        let mut guard = self
            .inner
            .provider
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *guard = None;
    }

    pub fn semantic_provider(&self) -> Option<Arc<dyn SemanticProvider>> {
        self.inner
            .provider
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    pub fn connect(&self) -> WireResult<SqliteSession> {
        let timeout = self.inner.busy_timeout_ms.load(Ordering::SeqCst);
        let raw = RawConnection::open(&self.inner.path, self.inner.flags, timeout)?;
        Ok(SqliteSession {
            raw,
            provider: self.inner.provider.clone(),
            semantic_override: None,
            txn_active: false,
            txn_failed: false,
            txn_semantic_snapshot: None,
            savepoints: Vec::new(),
        })
    }
}

fn path_parent(path: &str) -> Option<&std::path::Path> {
    if path.starts_with("file:") {
        return None;
    }
    let path = std::path::Path::new(path);
    path.parent().filter(|parent| !parent.as_os_str().is_empty())
}

/// Real SQLite session: independent connection with transaction/savepoint
/// state, fixed semantic snapshot per transaction and IR-lowered semantic
/// queries (`OQL`/`OData`/semantic SQL rewrite).
pub struct SqliteSession {
    raw: RawConnection,
    provider: Arc<RwLock<Option<Arc<dyn SemanticProvider>>>>,
    semantic_override: Option<Arc<dyn SemanticProvider>>,
    txn_active: bool,
    txn_failed: bool,
    txn_semantic_snapshot: Option<String>,
    savepoints: Vec<String>,
}

impl SqliteSession {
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
        self.provider
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    /// Snapshot id pinned at transaction start, when a semantic provider is
    /// attached.
    pub fn transaction_snapshot_id(&self) -> Option<&str> {
        self.txn_semantic_snapshot.as_deref()
    }

    fn effective_semantic_provider(&self) -> WireResult<Option<Arc<dyn SemanticProvider>>> {
        let Some(base) = self.semantic_provider() else {
            return Ok(None);
        };
        if let Some(snapshot_id) = &self.txn_semantic_snapshot {
            return Ok(Some(transaction_provider_for_snapshot(base, snapshot_id)?));
        }
        Ok(Some(base))
    }

    fn txn_error_if_failed(&self) -> WireResult<()> {
        if self.txn_active && self.txn_failed {
            return Err(SqlError::new(
                "25P02",
                "current transaction is aborted, commands ignored until end of transaction block",
            ));
        }
        Ok(())
    }

    fn mark_failed(&mut self) {
        if self.txn_active {
            self.txn_failed = true;
        }
    }

    fn finish_txn_state(&mut self) {
        self.txn_active = false;
        self.txn_failed = false;
        self.txn_semantic_snapshot = None;
        self.savepoints.clear();
    }

    pub fn begin(&mut self) -> WireResult<()> {
        if self.txn_active {
            return Err(SqlError::new(
                "25001",
                "cannot start a transaction within a transaction",
            ));
        }
        let snapshot_id = match self.semantic_provider() {
            Some(provider) => provider
                .active_snapshot()
                .map_err(|error| {
                    SqlError::new(
                        "55000",
                        format!("load active semantic snapshot: {}", error.message),
                    )
                })?
                .map(|snapshot| snapshot.snapshot_id.clone()),
            None => None,
        };
        self.raw.exec_simple("BEGIN IMMEDIATE").map_err(|error| {
            if error.state == "40001" {
                error
            } else {
                SqlError::new(error.state, error.message)
            }
        })?;
        self.txn_active = true;
        self.txn_failed = false;
        self.txn_semantic_snapshot = snapshot_id;
        self.savepoints.clear();
        Ok(())
    }

    pub fn commit(&mut self) -> WireResult<()> {
        if !self.txn_active {
            return Err(SqlError::new("25P01", "no active transaction to commit"));
        }
        if self.txn_failed {
            let _ = self.raw.exec_simple("ROLLBACK");
            self.finish_txn_state();
            return Err(SqlError::new(
                "25P02",
                "transaction is aborted; rolled back instead of committing",
            ));
        }
        self.raw.exec_simple("COMMIT")?;
        self.finish_txn_state();
        Ok(())
    }

    pub fn rollback(&mut self) -> WireResult<()> {
        if !self.txn_active {
            return Err(SqlError::new("25P01", "no active transaction to rollback"));
        }
        self.raw.exec_simple("ROLLBACK")?;
        self.finish_txn_state();
        Ok(())
    }

    pub fn savepoint(&mut self, name: &str) -> WireResult<()> {
        if !self.txn_active {
            return Err(SqlError::new(
                "25P01",
                "SAVEPOINT requires an active transaction",
            ));
        }
        let quoted = quote_identifier(name)?;
        if self
            .savepoints
            .iter()
            .any(|existing| existing.eq_ignore_ascii_case(name))
        {
            return Err(SqlError::new(
                "42710",
                format!("savepoint `{name}` already exists"),
            ));
        }
        self.raw.exec_simple(&format!("SAVEPOINT {quoted}"))?;
        self.savepoints.push(name.to_string());
        Ok(())
    }

    pub fn rollback_to_savepoint(&mut self, name: &str) -> WireResult<()> {
        if !self.txn_active {
            return Err(SqlError::new(
                "25P01",
                "ROLLBACK TO SAVEPOINT requires an active transaction",
            ));
        }
        if !self
            .savepoints
            .iter()
            .any(|existing| existing.eq_ignore_ascii_case(name))
        {
            return Err(SqlError::new(
                "3B001",
                format!("savepoint `{name}` does not exist"),
            ));
        }
        let quoted = quote_identifier(name)?;
        self.raw.exec_simple(&format!("ROLLBACK TO SAVEPOINT {quoted}"))?;
        // Rolling back to a savepoint recovers the transaction from a prior
        // statement error while keeping the savepoint active.
        self.txn_failed = false;
        Ok(())
    }

    pub fn release_savepoint(&mut self, name: &str) -> WireResult<()> {
        if !self.txn_active {
            return Err(SqlError::new(
                "25P01",
                "RELEASE SAVEPOINT requires an active transaction",
            ));
        }
        let Some(position) = self
            .savepoints
            .iter()
            .position(|existing| existing.eq_ignore_ascii_case(name))
        else {
            return Err(SqlError::new(
                "3B001",
                format!("savepoint `{name}` does not exist"),
            ));
        };
        let quoted = quote_identifier(name)?;
        self.raw.exec_simple(&format!("RELEASE SAVEPOINT {quoted}"))?;
        self.savepoints.truncate(position);
        Ok(())
    }

    pub fn txn_status(&self) -> u8 {
        if self.txn_failed {
            b'E'
        } else if self.txn_active {
            b'T'
        } else {
            b'I'
        }
    }

    /// Execute one SQL statement (DDL/DML or semantic-rewritten query) via the
    /// real SQLite connection.  Statements are validated by `dendro-parse`.
    pub fn exec(&mut self, sql: &str) -> WireResult<Vec<Output>> {
        self.txn_error_if_failed()?;
        let script = parse_statements(sql, Dialect::Sqlite).map_err(parse_error_to_sql)?;
        if script.statements.len() != 1 {
            return Err(SqlError::not_supported(
                "SqliteSession adapter requires exactly one statement per call",
            ));
        }
        let statement = script.statements[0].clone();
        match &statement {
            Stmt::Begin => {
                self.begin()?;
                return Ok(vec![Output::Command {
                    tag: "BEGIN".to_string(),
                    affected: 0,
                }]);
            }
            Stmt::Commit => {
                self.commit()?;
                return Ok(vec![Output::Command {
                    tag: "COMMIT".to_string(),
                    affected: 0,
                }]);
            }
            Stmt::Rollback => {
                self.rollback()?;
                return Ok(vec![Output::Command {
                    tag: "ROLLBACK".to_string(),
                    affected: 0,
                }]);
            }
            _ => {}
        }
        let outcome = match self.raw.run_statement(sql, &[]) {
            Ok(outcome) => outcome,
            Err(error)
                if matches!(&statement, Stmt::Query(_))
                    && error.message.to_ascii_lowercase().contains("no such table")
                    && self.effective_semantic_provider()?.is_some() =>
            {
                let provider = self
                    .effective_semantic_provider()?
                    .expect("provider checked");
                let compiled = rewrite_semantic_sql(sql, provider)?;
                match self.raw.run_statement(&compiled, &[]) {
                    Ok(outcome) => outcome,
                    Err(error) => {
                        self.mark_failed();
                        return Err(error);
                    }
                }
            }
            Err(error) => {
                self.mark_failed();
                return Err(error);
            }
        };
        Ok(vec![match outcome {
            StatementOutcome::Rows(rs) => Output::Rows(rs),
            StatementOutcome::Command { tag, affected } => Output::Command {
                tag: tag.to_string(),
                affected,
            },
        }])
    }

    pub fn execute(&mut self, sql: &str) -> WireResult<u64> {
        let outputs = self.exec(sql)?;
        Ok(outputs
            .iter()
            .map(|output| match output {
                Output::Command { affected, .. } => *affected,
                Output::Rows(_) => 0,
            })
            .sum())
    }

    pub fn query(&mut self, sql: &str) -> WireResult<QueryResult> {
        self.txn_error_if_failed()?;
        let script = parse_statements(sql, Dialect::Sqlite).map_err(parse_error_to_sql)?;
        if script.statements.len() != 1 || !matches!(script.statements[0], Stmt::Query(_)) {
            return Err(SqlError::not_supported(
                "SqliteSession::query requires a single SELECT statement",
            ));
        }
        let compiled = match self.raw.run_statement(sql, &[]) {
            Ok(_) => sql.to_string(),
            Err(error)
                if error.message.to_ascii_lowercase().contains("no such table")
                    && self.effective_semantic_provider()?.is_some() =>
            {
                let provider = self
                    .effective_semantic_provider()?
                    .expect("provider checked");
                rewrite_semantic_sql(sql, provider)?
            }
            Err(error) => {
                self.mark_failed();
                return Err(error);
            }
        };
        match self.raw.run_statement(&compiled, &[]) {
            Ok(StatementOutcome::Rows(rs)) => Ok(rs.into()),
            Ok(StatementOutcome::Command { .. }) => Ok(QueryResult::default()),
            Err(error) => {
                self.mark_failed();
                Err(error)
            }
        }
    }

    pub fn query_row(&mut self, sql: &str) -> WireResult<Option<Vec<SqlValue>>> {
        Ok(self.query(sql)?.rows.into_iter().next())
    }

    /// Explicit driver-level execution of emitted/generated SQL (for example
    /// meta-schema DDL or materialization SQL).  Application semantic queries
    /// must use `query_semantic_oql` / `query_semantic_odata` or `query`.
    pub fn execute_generated_sql(&mut self, sql: &str) -> WireResult<u64> {
        self.execute(sql)
    }

    /// Lower OQL through `dendro-parse`/`dendro-ir` and execute the emitted
    /// SQLite SQL on the real connection under the transaction-fixed semantic
    /// snapshot.
    pub fn query_semantic_oql(&mut self, oql: &str, roles: &[&str]) -> WireResult<QueryResult> {
        self.txn_error_if_failed()?;
        let provider = self.effective_semantic_provider()?.ok_or_else(|| {
            SqlError::new(
                "55000",
                "semantic OQL query requires an injected SemanticProvider",
            )
        })?;
        let metadata = dendro_ir::meta::InMemoryCatalog::new(true);
        let access = SemanticAccessContext::with_roles(roles.iter().copied());
        let ctx = RewriteContext::with_semantic(&metadata, provider.as_ref())
            .with_access_context(&access);
        let parsed = parse_oql_to_ssa(oql, Dialect::Sqlite, Some(&ctx)).map_err(|error| {
            SqlError::not_supported(format!("semantic OQL lowering failed: {error}"))
        })?;
        let sql = parsed.emit_sql().map_err(|error| {
            SqlError::not_supported(format!("semantic OQL emit failed: {error}"))
        })?;
        self.run_semantic_query_sql(&sql)
    }

    /// Lower OData target/query options through `dendro-parse`/`dendro-ir` and
    /// execute the emitted SQLite SQL on the real connection.
    pub fn query_semantic_odata(
        &mut self,
        target: &str,
        query: &str,
        roles: &[&str],
    ) -> WireResult<QueryResult> {
        self.txn_error_if_failed()?;
        let provider = self.effective_semantic_provider()?.ok_or_else(|| {
            SqlError::new(
                "55000",
                "semantic OData query requires an injected SemanticProvider",
            )
        })?;
        let metadata = dendro_ir::meta::InMemoryCatalog::new(true);
        let access = SemanticAccessContext::with_roles(roles.iter().copied());
        let ctx = RewriteContext::with_semantic(&metadata, provider.as_ref())
            .with_access_context(&access);
        let parsed = parse_odata_to_ssa(target, query, Dialect::Sqlite, Some(&ctx)).map_err(
            |error| SqlError::not_supported(format!("semantic OData lowering failed: {error}")),
        )?;
        let sql = parsed.emit_sql().map_err(|error| {
            SqlError::not_supported(format!("semantic OData emit failed: {error}"))
        })?;
        self.run_semantic_query_sql(&sql)
    }

    fn run_semantic_query_sql(&mut self, sql: &str) -> WireResult<QueryResult> {
        match self.raw.run_statement(sql, &[]) {
            Ok(StatementOutcome::Rows(rs)) => Ok(rs.into()),
            Ok(StatementOutcome::Command { .. }) => Ok(QueryResult::default()),
            Err(error) => {
                self.mark_failed();
                Err(error)
            }
        }
    }

    pub fn reset(&mut self) -> WireResult<()> {
        if self.txn_active {
            let _ = self.raw.exec_simple("ROLLBACK");
        }
        self.finish_txn_state();
        Ok(())
    }

    pub fn in_transaction(&self) -> bool {
        self.txn_active && self.raw.in_transaction()
    }
}

impl Drop for SqliteSession {
    fn drop(&mut self) {
        if self.txn_active || self.raw.in_transaction() {
            let _ = self.raw.exec_simple("ROLLBACK");
        }
    }
}

fn rewrite_semantic_sql(sql: &str, provider: Arc<dyn SemanticProvider>) -> WireResult<String> {
    let metadata = dendro_ir::meta::InMemoryCatalog::new(true);
    let ctx = RewriteContext::with_semantic(&metadata, provider.as_ref());
    let parsed = parse_to_ssa(sql, Dialect::Sqlite, Dialect::Sqlite, Some(&ctx)).map_err(
        |error| SqlError::not_supported(format!("semantic lowering failed: {error}")),
    )?;
    parsed
        .emit_sql()
        .map_err(|error| SqlError::not_supported(format!("semantic emit failed: {error}")))
}

/// Compatibility helper for callers that map `MetaError` into wire errors.
pub fn meta_error_to_wire(error: MetaError) -> SqlError {
    SqlError::new("55000", format!("semantic provider: {}", error.message))
}
