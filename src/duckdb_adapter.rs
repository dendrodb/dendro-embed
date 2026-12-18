//! Real DuckDB connection / transaction / session adapter backed by
//! `libduckdb` loaded dynamically at runtime.
//!
//! - genuine `BEGIN TRANSACTION` / `COMMIT` / `ROLLBACK` and real file /
//!   in-memory database connections through the DuckDB C API;
//! - transaction-start pinning of the active semantic snapshot, OQL/OData
//!   lowering through `dendro-parse`/`dendro-ir` and physical-first semantic
//!   SQL rewriting;
//! - DuckDB has no `SAVEPOINT` statement: savepoint operations fail closed
//!   with SQLSTATE `0A000` (no emulation or silent downgrade).  Because
//!   DuckDB also aborts a live transaction on a statement error, the adapter
//!   preflights top-level physical relations inside transactions when a
//!   semantic provider is attached so a missing physical table can be lowered
//!   semantically without poisoning the transaction;
//! - the shared library is resolved dynamically (`DENDRO_DUCKDB_LIBRARY`
//!   override or standard system library names); absence fails closed.

#![allow(non_camel_case_types)]

use std::collections::HashSet;
use std::ffi::{CStr, CString};
use std::os::raw::{c_char, c_int, c_void};
use std::ptr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use dendro_ir::channel::Dialect;
use dendro_aef::semantic::SemanticProvider;
use dendro_ir::wire::{
    ColType, ColumnMeta, RecordSet, SqlError, SqlValue, WireResult,
};
use dendro_parse::statement::{parse_statements, Query, Stmt, TableRef};

use crate::ffi_dynamic::{library_candidates, DynamicLibrary};
use crate::native_adapter::{
    command_tag, quote_identifier_with, NativeConnection, NativeSession, ProviderSlot,
    StatementOutcome,
};

const DUCKDB_TYPE_DECIMAL: i32 = 19;

#[repr(C)]
#[derive(Clone, Copy)]
struct DuckdbResult {
    deprecated_column_count: u64,
    deprecated_row_count: u64,
    deprecated_rows_changed: u64,
    deprecated_columns: *mut c_void,
    deprecated_error_message: *mut c_char,
    internal_data: *mut c_void,
}

impl DuckdbResult {
    fn zeroed() -> Self {
        Self {
            deprecated_column_count: 0,
            deprecated_row_count: 0,
            deprecated_rows_changed: 0,
            deprecated_columns: ptr::null_mut(),
            deprecated_error_message: ptr::null_mut(),
            internal_data: ptr::null_mut(),
        }
    }
}

#[repr(C)]
#[derive(Clone, Copy)]
struct DuckdbString {
    length: u32,
    prefix: [u8; 4],
    ptr_or_inline: [u8; 8],
}

type DuckdbOpenExt = unsafe extern "C" fn(
    *const c_char,
    *mut *mut c_void,
    *mut c_void,
    *mut *mut c_char,
) -> c_int;
type DuckdbCreateConfig = unsafe extern "C" fn(*mut *mut c_void) -> c_int;
type DuckdbSetConfig = unsafe extern "C" fn(*mut c_void, *const c_char, *const c_char) -> c_int;
type DuckdbDestroyConfig = unsafe extern "C" fn(*mut *mut c_void);
type DuckdbClose = unsafe extern "C" fn(*mut *mut c_void);
type DuckdbConnect = unsafe extern "C" fn(*mut c_void, *mut *mut c_void) -> c_int;
type DuckdbDisconnect = unsafe extern "C" fn(*mut *mut c_void);
type DuckdbQuery = unsafe extern "C" fn(*mut c_void, *const c_char, *mut DuckdbResult) -> c_int;
type DuckdbDestroyResult = unsafe extern "C" fn(*mut DuckdbResult);
type DuckdbResultError = unsafe extern "C" fn(*mut DuckdbResult) -> *const c_char;
type DuckdbResultReturnType = unsafe extern "C" fn(DuckdbResult) -> c_int;
type DuckdbRowsChanged = unsafe extern "C" fn(*mut DuckdbResult) -> u64;
type DuckdbColumnCount = unsafe extern "C" fn(*mut DuckdbResult) -> u64;
type DuckdbColumnName = unsafe extern "C" fn(*mut DuckdbResult, u64) -> *const c_char;
type DuckdbColumnType = unsafe extern "C" fn(*mut DuckdbResult, u64) -> c_int;
type DuckdbFetchChunk = unsafe extern "C" fn(DuckdbResult) -> *mut c_void;
type DuckdbDestroyDataChunk = unsafe extern "C" fn(*mut *mut c_void);
type DuckdbDataChunkGetSize = unsafe extern "C" fn(*mut c_void) -> u64;
type DuckdbDataChunkGetVector = unsafe extern "C" fn(*mut c_void, u64) -> *mut c_void;
type DuckdbVectorGetData = unsafe extern "C" fn(*mut c_void) -> *mut c_void;
type DuckdbVectorGetValidity = unsafe extern "C" fn(*mut c_void) -> *mut u64;
type DuckdbValidityRowIsValid = unsafe extern "C" fn(*mut u64, u64) -> u8;
type DuckdbVectorGetColumnType = unsafe extern "C" fn(*mut c_void) -> *mut c_void;
type DuckdbDestroyLogicalType = unsafe extern "C" fn(*mut *mut c_void);
type DuckdbDecimalWidth = unsafe extern "C" fn(*mut c_void) -> u8;
type DuckdbDecimalScale = unsafe extern "C" fn(*mut c_void) -> u8;
type DuckdbFree = unsafe extern "C" fn(*mut c_void);

struct DuckdbApi {
    _lib: DynamicLibrary,
    open_ext: DuckdbOpenExt,
    create_config: DuckdbCreateConfig,
    set_config: DuckdbSetConfig,
    destroy_config: DuckdbDestroyConfig,
    close: DuckdbClose,
    connect: DuckdbConnect,
    disconnect: DuckdbDisconnect,
    query: DuckdbQuery,
    destroy_result: DuckdbDestroyResult,
    result_error: DuckdbResultError,
    result_return_type: DuckdbResultReturnType,
    rows_changed: DuckdbRowsChanged,
    column_count: DuckdbColumnCount,
    column_name: DuckdbColumnName,
    column_type: DuckdbColumnType,
    fetch_chunk: DuckdbFetchChunk,
    destroy_data_chunk: DuckdbDestroyDataChunk,
    data_chunk_get_size: DuckdbDataChunkGetSize,
    data_chunk_get_vector: DuckdbDataChunkGetVector,
    vector_get_data: DuckdbVectorGetData,
    vector_get_validity: DuckdbVectorGetValidity,
    validity_row_is_valid: DuckdbValidityRowIsValid,
    vector_get_column_type: DuckdbVectorGetColumnType,
    destroy_logical_type: DuckdbDestroyLogicalType,
    decimal_width: DuckdbDecimalWidth,
    decimal_scale: DuckdbDecimalScale,
    free: DuckdbFree,
}

fn load_error(error: String) -> SqlError {
    SqlError::new("08001", format!("duckdb driver library: {error}"))
}

impl DuckdbApi {
    fn load() -> WireResult<Arc<Self>> {
        let candidates = library_candidates(
            "DENDRO_DUCKDB_LIBRARY",
            &[
                "libduckdb.so",
                "libduckdb.so.1",
                "/usr/local/lib/libduckdb.so",
                "/usr/lib/libduckdb.so",
                "/usr/lib/x86_64-linux-gnu/libduckdb.so",
            ],
        );
        let lib = DynamicLibrary::open(&candidates).map_err(load_error)?;
        let open_ext: DuckdbOpenExt =
            unsafe { lib.symbol("duckdb_open_ext") }.map_err(load_error)?;
        let create_config: DuckdbCreateConfig =
            unsafe { lib.symbol("duckdb_create_config") }.map_err(load_error)?;
        let set_config: DuckdbSetConfig =
            unsafe { lib.symbol("duckdb_set_config") }.map_err(load_error)?;
        let destroy_config: DuckdbDestroyConfig =
            unsafe { lib.symbol("duckdb_destroy_config") }.map_err(load_error)?;
        let close: DuckdbClose = unsafe { lib.symbol("duckdb_close") }.map_err(load_error)?;
        let connect: DuckdbConnect =
            unsafe { lib.symbol("duckdb_connect") }.map_err(load_error)?;
        let disconnect: DuckdbDisconnect =
            unsafe { lib.symbol("duckdb_disconnect") }.map_err(load_error)?;
        let query: DuckdbQuery = unsafe { lib.symbol("duckdb_query") }.map_err(load_error)?;
        let destroy_result: DuckdbDestroyResult =
            unsafe { lib.symbol("duckdb_destroy_result") }.map_err(load_error)?;
        let result_error: DuckdbResultError =
            unsafe { lib.symbol("duckdb_result_error") }.map_err(load_error)?;
        let result_return_type: DuckdbResultReturnType =
            unsafe { lib.symbol("duckdb_result_return_type") }.map_err(load_error)?;
        let rows_changed: DuckdbRowsChanged =
            unsafe { lib.symbol("duckdb_rows_changed") }.map_err(load_error)?;
        let column_count: DuckdbColumnCount =
            unsafe { lib.symbol("duckdb_column_count") }.map_err(load_error)?;
        let column_name: DuckdbColumnName =
            unsafe { lib.symbol("duckdb_column_name") }.map_err(load_error)?;
        let column_type: DuckdbColumnType =
            unsafe { lib.symbol("duckdb_column_type") }.map_err(load_error)?;
        let fetch_chunk: DuckdbFetchChunk =
            unsafe { lib.symbol("duckdb_fetch_chunk") }.map_err(load_error)?;
        let destroy_data_chunk: DuckdbDestroyDataChunk =
            unsafe { lib.symbol("duckdb_destroy_data_chunk") }.map_err(load_error)?;
        let data_chunk_get_size: DuckdbDataChunkGetSize =
            unsafe { lib.symbol("duckdb_data_chunk_get_size") }.map_err(load_error)?;
        let data_chunk_get_vector: DuckdbDataChunkGetVector =
            unsafe { lib.symbol("duckdb_data_chunk_get_vector") }.map_err(load_error)?;
        let vector_get_data: DuckdbVectorGetData =
            unsafe { lib.symbol("duckdb_vector_get_data") }.map_err(load_error)?;
        let vector_get_validity: DuckdbVectorGetValidity =
            unsafe { lib.symbol("duckdb_vector_get_validity") }.map_err(load_error)?;
        let validity_row_is_valid: DuckdbValidityRowIsValid =
            unsafe { lib.symbol("duckdb_validity_row_is_valid") }.map_err(load_error)?;
        let vector_get_column_type: DuckdbVectorGetColumnType =
            unsafe { lib.symbol("duckdb_vector_get_column_type") }.map_err(load_error)?;
        let destroy_logical_type: DuckdbDestroyLogicalType =
            unsafe { lib.symbol("duckdb_destroy_logical_type") }.map_err(load_error)?;
        let decimal_width: DuckdbDecimalWidth =
            unsafe { lib.symbol("duckdb_decimal_width") }.map_err(load_error)?;
        let decimal_scale: DuckdbDecimalScale =
            unsafe { lib.symbol("duckdb_decimal_scale") }.map_err(load_error)?;
        let free: DuckdbFree = unsafe { lib.symbol("duckdb_free") }.map_err(load_error)?;
        Ok(Arc::new(Self {
            _lib: lib,
            open_ext,
            create_config,
            set_config,
            destroy_config,
            close,
            connect,
            disconnect,
            query,
            destroy_result,
            result_error,
            result_return_type,
            rows_changed,
            column_count,
            column_name,
            column_type,
            fetch_chunk,
            destroy_data_chunk,
            data_chunk_get_size,
            data_chunk_get_vector,
            vector_get_data,
            vector_get_validity,
            validity_row_is_valid,
            vector_get_column_type,
            destroy_logical_type,
            decimal_width,
            decimal_scale,
            free,
        }))
    }
}

fn cstr_or_empty(ptr: *const c_char) -> String {
    if ptr.is_null() {
        String::new()
    } else {
        unsafe { CStr::from_ptr(ptr) }.to_string_lossy().into_owned()
    }
}

fn map_duckdb_error(message: String) -> SqlError {
    let lower = message.to_ascii_lowercase();
    let state: &'static str = if lower.contains("transactioncontext error")
        && lower.contains("aborted")
    {
        "25P02"
    } else if lower.contains("constraint error") || lower.contains("duplicate key") {
        if lower.contains("not null") {
            "23502"
        } else if lower.contains("foreign key") {
            "23503"
        } else {
            "23505"
        }
    } else if lower.contains("catalog error") || lower.contains("table with name") {
        if lower.contains("column") && !lower.contains("table") {
            "42703"
        } else if lower.contains("does not exist") || lower.contains("not found") {
            "42P01"
        } else {
            "42P01"
        }
    } else if lower.contains("parser error") {
        "42601"
    } else if lower.contains("binder error") {
        if lower.contains("column") && lower.contains("not found") {
            "42703"
        } else if lower.contains("table") && lower.contains("not found") {
            "42P01"
        } else {
            "42601"
        }
    } else if lower.contains("conflict on tuple")
        || lower.contains("conflict on update")
        || lower.contains("conflict on delete")
        || lower.contains("conflict on insert")
        || lower.contains("write-write conflict")
        || lower.contains("transaction conflict")
        || (lower.contains("transactioncontext error") && lower.contains("conflict"))
        || lower.contains("serialization")
    {
        "40001"
    } else if lower.contains("conversion error") {
        "22P02"
    } else if lower.contains("out of range") {
        "22003"
    } else {
        "HY000"
    };
    SqlError::new(state, format!("duckdb: {}", message.trim()))
}

fn duckdb_col_type(type_id: i32) -> Option<ColType> {
    match type_id {
        1 => Some(ColType::Bool),
        2 | 3 | 4 => Some(ColType::Int32),
        5 | 6 | 7 | 8 | 9 => Some(ColType::Int64),
        10 | 11 => Some(ColType::Float64),
        12 => Some(ColType::TimestampMs),
        13 => Some(ColType::Date32),
        17 => Some(ColType::Utf8),
        18 => Some(ColType::Bytes),
        19 => Some(ColType::Float64),
        _ => None,
    }
}

unsafe fn read_at<T: Copy>(ptr: *const u8, index: usize) -> T {
    unsafe {
        std::ptr::read_unaligned(
            ptr.add(index * std::mem::size_of::<T>()) as *const T,
        )
    }
}

fn duckdb_string_bytes(value: DuckdbString) -> WireResult<Vec<u8>> {
    let len = value.length as usize;
    if len <= 12 {
        let mut raw = [0u8; 12];
        raw[..4].copy_from_slice(&value.prefix);
        raw[4..].copy_from_slice(&value.ptr_or_inline);
        Ok(raw[..len].to_vec())
    } else {
        let ptr = u64::from_ne_bytes(value.ptr_or_inline) as *const u8;
        if ptr.is_null() {
            return Err(SqlError::new(
                "HY000",
                "duckdb: non-inlined string has a null pointer",
            ));
        }
        Ok(unsafe { std::slice::from_raw_parts(ptr, len) }.to_vec())
    }
}

/// Optional DuckDB engine configuration passed to `duckdb_open_ext` (for
/// example deterministic single-threaded test runs or a memory cap).
#[derive(Clone, Debug, Default)]
pub struct DuckdbConfig {
    threads: Option<u32>,
    memory_limit: Option<String>,
    preserve_insertion_order: Option<bool>,
}

impl DuckdbConfig {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_threads(mut self, threads: u32) -> Self {
        self.threads = Some(threads);
        self
    }

    pub fn with_memory_limit(mut self, limit: impl Into<String>) -> Self {
        self.memory_limit = Some(limit.into());
        self
    }

    pub fn with_preserve_insertion_order(mut self, preserve: bool) -> Self {
        self.preserve_insertion_order = Some(preserve);
        self
    }

    pub fn threads(&self) -> Option<u32> {
        self.threads
    }

    pub fn memory_limit(&self) -> Option<&str> {
        self.memory_limit.as_deref()
    }
}

struct DuckdbInner {
    api: Arc<DuckdbApi>,
    db: *mut c_void,
    path: String,
    provider: ProviderSlot,
}

unsafe impl Send for DuckdbInner {}
unsafe impl Sync for DuckdbInner {}

impl Drop for DuckdbInner {
    fn drop(&mut self) {
        if !self.db.is_null() {
            let mut db = self.db;
            unsafe { (self.api.close)(&mut db) };
            self.db = ptr::null_mut();
        }
    }
}

/// Real DuckDB database handle; `connect()` opens an independent DuckDB
/// connection to the same database instance (file or in-memory).
#[derive(Clone)]
pub struct DuckdbDatabase {
    inner: Arc<DuckdbInner>,
}

impl DuckdbDatabase {
    pub fn open(path: impl AsRef<std::path::Path>) -> WireResult<Self> {
        Self::open_with_config(path, DuckdbConfig::default())
    }

    pub fn open_with_config(
        path: impl AsRef<std::path::Path>,
        config: DuckdbConfig,
    ) -> WireResult<Self> {
        let path = path.as_ref().to_string_lossy().into_owned();
        if path.trim().is_empty() {
            return Err(SqlError::new("42601", "DuckDB database path must be non-empty"));
        }
        if let Some(parent) = std::path::Path::new(&path)
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
        {
            std::fs::create_dir_all(parent)
                .map_err(|error| SqlError::io(format!("create {}: {error}", parent.display())))?;
        }
        Self::open_raw(path, config)
    }

    pub fn memory() -> WireResult<Self> {
        Self::memory_with_config(DuckdbConfig::default())
    }

    pub fn memory_with_config(config: DuckdbConfig) -> WireResult<Self> {
        Self::open_raw(":memory:".to_string(), config)
    }

    fn open_raw(path: String, config: DuckdbConfig) -> WireResult<Self> {
        let api = DuckdbApi::load()?;
        let c_path = CString::new(path.as_str())
            .map_err(|_| SqlError::new("08001", "duckdb: path contains NUL bytes"))?;
        let mut raw_config: *mut c_void = ptr::null_mut();
        if unsafe { (api.create_config)(&mut raw_config) } != 0 || raw_config.is_null() {
            return Err(SqlError::new(
                "08001",
                "duckdb: duckdb_create_config failed",
            ));
        }
        let apply = |name: &str, value: String| -> WireResult<()> {
            let c_name = CString::new(name)
                .map_err(|_| SqlError::new("08001", "duckdb config name contains NUL"))?;
            let c_value = CString::new(value)
                .map_err(|_| SqlError::new("08001", "duckdb config value contains NUL"))?;
            if unsafe { (api.set_config)(raw_config, c_name.as_ptr(), c_value.as_ptr()) } != 0 {
                return Err(SqlError::new(
                    "08001",
                    format!("duckdb: invalid configuration value for `{name}`"),
                ));
            }
            Ok(())
        };
        let config_result = (|| -> WireResult<()> {
            if let Some(threads) = config.threads {
                apply("threads", threads.to_string())?;
            }
            if let Some(limit) = &config.memory_limit {
                apply("memory_limit", limit.clone())?;
            }
            if let Some(preserve) = config.preserve_insertion_order {
                apply(
                    "preserve_insertion_order",
                    if preserve { "true" } else { "false" }.to_string(),
                )?;
            }
            Ok(())
        })();
        if let Err(error) = config_result {
            unsafe { (api.destroy_config)(&mut raw_config) };
            return Err(error);
        }
        let mut db: *mut c_void = ptr::null_mut();
        let mut error_ptr: *mut c_char = ptr::null_mut();
        let rc = unsafe {
            (api.open_ext)(
                c_path.as_ptr(),
                &mut db,
                raw_config,
                &mut error_ptr,
            )
        };
        unsafe { (api.destroy_config)(&mut raw_config) };
        if rc != 0 {
            let message = if error_ptr.is_null() {
                "duckdb_open_ext failed".to_string()
            } else {
                let text = cstr_or_empty(error_ptr);
                unsafe { (api.free)(error_ptr.cast::<c_void>()) };
                text
            };
            if !db.is_null() {
                let mut handle = db;
                unsafe { (api.close)(&mut handle) };
            }
            return Err(SqlError::new("08001", format!("duckdb: {message}")));
        }
        if db.is_null() {
            return Err(SqlError::new(
                "08001",
                "duckdb: duckdb_open_ext returned a null database handle",
            ));
        }
        Ok(Self {
            inner: Arc::new(DuckdbInner {
                api,
                db,
                path,
                provider: ProviderSlot::new(),
            }),
        })
    }

    pub fn path(&self) -> &str {
        &self.inner.path
    }

    pub fn set_semantic_provider(&self, provider: Arc<dyn SemanticProvider>) {
        self.inner.provider.set(provider);
    }

    pub fn clear_semantic_provider(&self) {
        self.inner.provider.clear();
    }

    pub fn semantic_provider(&self) -> Option<Arc<dyn SemanticProvider>> {
        self.inner.provider.get()
    }

    pub fn connect(&self) -> WireResult<DuckdbSession> {
        let raw = DuckdbConnection::open(self.inner.clone())?;
        Ok(NativeSession::new(raw, self.inner.provider.slot()))
    }
}

struct ChunkGuard<'a> {
    api: &'a DuckdbApi,
    chunk: *mut c_void,
}

impl Drop for ChunkGuard<'_> {
    fn drop(&mut self) {
        if !self.chunk.is_null() {
            let mut chunk = self.chunk;
            unsafe { (self.api.destroy_data_chunk)(&mut chunk) };
            self.chunk = ptr::null_mut();
        }
    }
}

pub struct DuckdbConnection {
    api: Arc<DuckdbApi>,
    conn: *mut c_void,
    _db: Arc<DuckdbInner>,
    in_tx: AtomicBool,
}

unsafe impl Send for DuckdbConnection {}

impl DuckdbConnection {
    fn open(db: Arc<DuckdbInner>) -> WireResult<Self> {
        let mut conn: *mut c_void = ptr::null_mut();
        let rc = unsafe { (db.api.connect)(db.db, &mut conn) };
        if rc != 0 || conn.is_null() {
            return Err(SqlError::new(
                "08001",
                "duckdb: duckdb_connect failed",
            ));
        }
        Ok(Self {
            api: db.api.clone(),
            conn,
            _db: db,
            in_tx: AtomicBool::new(false),
        })
    }

    fn result_error(&self, result: &mut DuckdbResult) -> SqlError {
        let message = unsafe {
            let ptr = (self.api.result_error)(result);
            cstr_or_empty(ptr)
        };
        map_duckdb_error(message)
    }

    fn decode_rows(&self, result: &mut DuckdbResult) -> WireResult<RecordSet> {
        let column_count = unsafe { (self.api.column_count)(result) } as usize;
        let mut columns = Vec::with_capacity(column_count);
        let mut type_ids = Vec::with_capacity(column_count);
        for col in 0..column_count {
            let name = unsafe {
                let ptr = (self.api.column_name)(result, col as u64);
                cstr_or_empty(ptr)
            };
            let type_id = unsafe { (self.api.column_type)(result, col as u64) } as i32;
            let Some(col_type) = duckdb_col_type(type_id) else {
                return Err(SqlError::not_supported(format!(
                    "duckdb adapter does not decode column type id {type_id} (column `{name}`)"
                )));
            };
            type_ids.push(type_id);
            columns.push(ColumnMeta {
                name,
                ty: col_type,
            });
        }

        let mut rows = Vec::new();
        loop {
            let chunk = unsafe { (self.api.fetch_chunk)(*result) };
            if chunk.is_null() {
                break;
            }
            let guard = ChunkGuard {
                api: &self.api,
                chunk,
            };
            let chunk_size = unsafe { (self.api.data_chunk_get_size)(guard.chunk) } as usize;
            let mut chunk_rows = vec![Vec::with_capacity(column_count); chunk_size];
            for col in 0..column_count {
                let type_id = type_ids[col];
                let vector = unsafe { (self.api.data_chunk_get_vector)(guard.chunk, col as u64) };
                if vector.is_null() {
                    return Err(SqlError::new(
                        "HY000",
                        "duckdb: data chunk vector is null",
                    ));
                }
                let data = unsafe { (self.api.vector_get_data)(vector) };
                if data.is_null() && chunk_size > 0 {
                    return Err(SqlError::new(
                        "HY000",
                        "duckdb: vector data pointer is null",
                    ));
                }
                let validity = unsafe { (self.api.vector_get_validity)(vector) };
                let mut decimal_width = 0u8;
                let mut decimal_scale = 0u8;
                if type_id == DUCKDB_TYPE_DECIMAL {
                    let mut logical =
                        unsafe { (self.api.vector_get_column_type)(vector) };
                    if logical.is_null() {
                        return Err(SqlError::new(
                            "HY000",
                            "duckdb: decimal logical type is null",
                        ));
                    }
                    decimal_width = unsafe { (self.api.decimal_width)(logical) };
                    decimal_scale = unsafe { (self.api.decimal_scale)(logical) };
                    unsafe { (self.api.destroy_logical_type)(&mut logical) };
                }
                for row in 0..chunk_size {
                    let valid = if validity.is_null() {
                        true
                    } else {
                        unsafe {
                            (self.api.validity_row_is_valid)(
                                validity,
                                row as u64,
                            ) != 0
                        }
                    };
                    let value = if !valid {
                        SqlValue::Null
                    } else {
                        decode_value(
                            type_id,
                            data as *const u8,
                            row,
                            decimal_width,
                            decimal_scale,
                        )?
                    };
                    chunk_rows[row].push(value);
                }
            }
            rows.extend(chunk_rows);
        }
        Ok(RecordSet { columns, rows })
    }

    fn query_tables(&self, sql: &str) -> WireResult<Option<bool>> {
        let Ok(script) = parse_statements(sql, Dialect::Duckdb) else {
            return Ok(None);
        };
        let Some(Stmt::Query(query)) = script.statements.first() else {
            return Ok(None);
        };
        let mut tables = Vec::new();
        let mut ctes = Vec::new();
        collect_tables(query, &mut ctes, &mut tables);
        if tables.is_empty() {
            return Ok(Some(false));
        }
        let existing = match self.run_statement(
            "SELECT table_name FROM information_schema.tables",
            &[],
        )? {
            StatementOutcome::Rows(record_set) => {
                let mut names = HashSet::new();
                for row in record_set.rows {
                    if let Some(SqlValue::Utf8(name)) = row.first() {
                        names.insert(name.to_ascii_lowercase());
                    }
                }
                names
            }
            StatementOutcome::Command { .. } => HashSet::new(),
        };
        for table in tables {
            let lower = table.to_ascii_lowercase();
            let last = lower.rsplit('.').next().unwrap_or(&lower).to_string();
            if !existing.contains(&last) && !existing.contains(&lower) {
                return Ok(Some(true));
            }
        }
        Ok(Some(false))
    }
}

fn collect_tables(query: &Query, ctes: &mut Vec<String>, out: &mut Vec<String>) {
    let mut local_ctes = ctes.clone();
    for cte in &query.with {
        local_ctes.push(cte.name.to_ascii_lowercase());
    }
    for cte in &query.with {
        collect_tables(&cte.query, &mut local_ctes, out);
    }
    if let Some(from) = &query.from {
        collect_table_ref(from, &local_ctes, out);
    }
    for branch in &query.set_ops {
        collect_tables(&branch.query, &mut local_ctes, out);
    }
}

fn collect_table_ref(table: &TableRef, ctes: &[String], out: &mut Vec<String>) {
    match table {
        TableRef::Table { name, .. } => {
            let lower = name.to_ascii_lowercase();
            if !ctes.iter().any(|cte| cte == &lower) {
                out.push(name.clone());
            }
        }
        TableRef::Join { left, right, .. } => {
            collect_table_ref(left, ctes, out);
            collect_table_ref(right, ctes, out);
        }
        TableRef::Subquery { query, .. } => {
            let mut local = ctes.to_vec();
            collect_tables(query, &mut local, out);
        }
        TableRef::Pivot { source, .. } | TableRef::Unpivot { source, .. } => {
            collect_table_ref(source, ctes, out);
        }
        TableRef::TableFunction { .. } | TableRef::Values { .. } => {}
    }
}

fn decode_value(
    type_id: i32,
    data: *const u8,
    row: usize,
    decimal_width: u8,
    decimal_scale: u8,
) -> WireResult<SqlValue> {
    let value = unsafe {
        match type_id {
            1 => SqlValue::Bool(read_at::<u8>(data, row) != 0),
            2 => SqlValue::Int32(read_at::<i8>(data, row) as i32),
            3 => SqlValue::Int32(read_at::<i16>(data, row) as i32),
            4 => SqlValue::Int32(read_at::<i32>(data, row)),
            5 => SqlValue::Int64(read_at::<i64>(data, row)),
            6 => SqlValue::Int64(read_at::<u8>(data, row) as i64),
            7 => SqlValue::Int64(read_at::<u16>(data, row) as i64),
            8 => SqlValue::Int64(read_at::<u32>(data, row) as i64),
            9 => SqlValue::Int64(read_at::<u64>(data, row) as i64),
            10 => SqlValue::Float64(read_at::<f32>(data, row) as f64),
            11 => SqlValue::Float64(read_at::<f64>(data, row)),
            12 => SqlValue::TimestampMs(read_at::<i64>(data, row) / 1_000),
            13 => SqlValue::Date32(read_at::<i32>(data, row)),
            17 | 18 => {
                let string = read_at::<DuckdbString>(data, row);
                let bytes = duckdb_string_bytes(string)?;
                if type_id == 18 {
                    SqlValue::Bytes(bytes)
                } else {
                    SqlValue::Utf8(String::from_utf8_lossy(&bytes).into_owned())
                }
            }
            DUCKDB_TYPE_DECIMAL => {
                let raw = match decimal_width {
                    0..=4 => read_at::<i16>(data, row) as i128,
                    5..=9 => read_at::<i32>(data, row) as i128,
                    10..=18 => read_at::<i64>(data, row) as i128,
                    _ => {
                        let mut buf = [0u8; 16];
                        std::ptr::copy_nonoverlapping(
                            data.add(row * 16),
                            buf.as_mut_ptr(),
                            16,
                        );
                        i128::from_le_bytes(buf)
                    }
                };
                let divisor = 10f64.powi(decimal_scale as i32);
                SqlValue::Float64(raw as f64 / divisor)
            }
            other => {
                return Err(SqlError::not_supported(format!(
                    "duckdb adapter does not decode value type id {other}"
                )));
            }
        }
    };
    Ok(value)
}

impl Drop for DuckdbConnection {
    fn drop(&mut self) {
        if !self.conn.is_null() {
            let mut conn = self.conn;
            unsafe { (self.api.disconnect)(&mut conn) };
            self.conn = ptr::null_mut();
        }
    }
}

impl NativeConnection for DuckdbConnection {
    fn dialect(&self) -> Dialect {
        Dialect::Duckdb
    }

    fn backend_name(&self) -> &'static str {
        "duckdb"
    }

    fn quote_identifier(&self, name: &str) -> WireResult<String> {
        quote_identifier_with(name, '"')
    }

    fn begin_sql(&self) -> &'static str {
        "BEGIN TRANSACTION"
    }

    fn exec_control(&self, sql: &str) -> WireResult<()> {
        self.run_statement(sql, &[])?;
        let upper = sql.trim_start().to_ascii_uppercase();
        if upper.starts_with("BEGIN") || upper.starts_with("START TRANSACTION") {
            self.in_tx.store(true, Ordering::SeqCst);
        } else if upper.starts_with("COMMIT")
            || (upper.starts_with("ROLLBACK") && !upper.starts_with("ROLLBACK TO"))
        {
            self.in_tx.store(false, Ordering::SeqCst);
        }
        Ok(())
    }

    fn run_statement(&self, sql: &str, params: &[SqlValue]) -> WireResult<StatementOutcome> {
        if !params.is_empty() {
            return Err(SqlError::new(
                "0A000",
                "duckdb adapter does not enable raw parameter binding; use literal SQL",
            ));
        }
        let c_sql = CString::new(sql.as_bytes())
            .map_err(|_| SqlError::new("HY000", "SQL contains NUL bytes"))?;
        let mut result = DuckdbResult::zeroed();
        let outcome = (|| -> WireResult<StatementOutcome> {
            let rc = unsafe { (self.api.query)(self.conn, c_sql.as_ptr(), &mut result) };
            if rc != 0 {
                return Err(self.result_error(&mut result));
            }
            let return_type = unsafe { (self.api.result_return_type)(result) } as i32;
            match return_type {
                3 => {
                    let record_set = self.decode_rows(&mut result)?;
                    Ok(StatementOutcome::Rows(record_set))
                }
                1 => {
                    let affected = unsafe { (self.api.rows_changed)(&mut result) };
                    Ok(StatementOutcome::Command {
                        tag: command_tag(sql),
                        affected,
                    })
                }
                _ => Ok(StatementOutcome::Command {
                    tag: command_tag(sql),
                    affected: 0,
                }),
            }
        })();
        unsafe { (self.api.destroy_result)(&mut result) };
        outcome
    }

    fn in_transaction(&self) -> bool {
        self.in_tx.load(Ordering::SeqCst)
    }

    fn aborts_transaction_on_error(&self) -> bool {
        true
    }

    fn supports_savepoints(&self) -> bool {
        false
    }

    fn physical_query_missing(&self, sql: &str) -> WireResult<Option<bool>> {
        self.query_tables(sql)
    }
}

/// Real DuckDB session: independent connection with transaction state, fixed
/// semantic snapshot per transaction and IR-lowered semantic queries.
pub type DuckdbSession = NativeSession<DuckdbConnection>;