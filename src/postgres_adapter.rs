//! Real PostgreSQL connection / transaction / session adapter backed by
//! `libpq`.
//!
//! Mirrors the `SqliteSession` contract on a real PostgreSQL server:
//! - genuine `BEGIN` / `COMMIT` / `ROLLBACK`, failed-transaction abort state
//!   and nested `SAVEPOINT` / `ROLLBACK TO SAVEPOINT` / `RELEASE SAVEPOINT`;
//! - transaction-start pinning of the active semantic snapshot;
//! - OQL/OData lowering through `dendro-parse`/`dendro-ir` and physical-first
//!   semantic SQL rewriting (with an internal probe savepoint so PostgreSQL's
//!   abort-on-error rule does not poison a real transaction during fallback);
//! - credentials are held only in memory and redacted from `Debug`; no
//!   credential is read from PostgreSQL system catalogs.

#![allow(non_camel_case_types)]

use std::ffi::{CStr, CString};
use std::os::raw::{c_char, c_int};
use std::ptr;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};

use dendro_ir::channel::Dialect;
use dendro_aef::semantic::SemanticProvider;
use dendro_ir::wire::{
    ColType, ColumnMeta, RecordSet, SqlError, SqlValue, WireResult,
};

use crate::native_adapter::{
    command_tag, quote_identifier_with, NativeConnection, NativeSession, ProviderSlot,
    StatementOutcome,
};

#[repr(C)]
struct PGconn {
    _private: [u8; 0],
}

#[repr(C)]
struct PGresult {
    _private: [u8; 0],
}

const CONNECTION_OK: c_int = 0;
const PGRES_COMMAND_OK: c_int = 1;
const PGRES_TUPLES_OK: c_int = 2;
const PG_DIAG_SQLSTATE: c_int = b'C' as c_int;

#[link(name = "pq")]
extern "C" {
    fn PQconnectdbParams(
        keywords: *const *const c_char,
        values: *const *const c_char,
        expand_dbname: c_int,
    ) -> *mut PGconn;
    fn PQstatus(conn: *const PGconn) -> c_int;
    fn PQerrorMessage(conn: *const PGconn) -> *const c_char;
    fn PQfinish(conn: *mut PGconn);
    fn PQexecParams(
        conn: *mut PGconn,
        command: *const c_char,
        n_params: c_int,
        param_types: *const u32,
        param_values: *const *const c_char,
        param_lengths: *const c_int,
        param_formats: *const c_int,
        result_format: c_int,
    ) -> *mut PGresult;
    fn PQresultStatus(res: *const PGresult) -> c_int;
    fn PQresultErrorMessage(res: *const PGresult) -> *const c_char;
    fn PQresultErrorField(res: *const PGresult, field_code: c_int) -> *const c_char;
    fn PQclear(res: *mut PGresult);
    fn PQntuples(res: *const PGresult) -> c_int;
    fn PQnfields(res: *const PGresult) -> c_int;
    fn PQfname(res: *const PGresult, field_num: c_int) -> *const c_char;
    fn PQftype(res: *const PGresult, field_num: c_int) -> u32;
    fn PQgetisnull(res: *const PGresult, tup_num: c_int, field_num: c_int) -> c_int;
    fn PQgetvalue(res: *const PGresult, tup_num: c_int, field_num: c_int) -> *const c_char;
    fn PQgetlength(res: *const PGresult, tup_num: c_int, field_num: c_int) -> c_int;
    fn PQcmdTuples(res: *const PGresult) -> *const c_char;
    fn PQtransactionStatus(conn: *const PGconn) -> c_int;
}

/// Connection configuration for the real PostgreSQL adapter.
#[derive(Clone)]
pub struct PostgresConfig {
    host: String,
    port: u16,
    user: String,
    password: Option<String>,
    dbname: String,
    connect_timeout_secs: u32,
    application_name: String,
    sslmode: Option<String>,
    lock_timeout_ms: u32,
}

impl std::fmt::Debug for PostgresConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PostgresConfig")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("user", &self.user)
            .field("password", &self.password.as_ref().map(|_| "<redacted>"))
            .field("dbname", &self.dbname)
            .field("connect_timeout_secs", &self.connect_timeout_secs)
            .field("application_name", &self.application_name)
            .field("sslmode", &self.sslmode)
            .field("lock_timeout_ms", &self.lock_timeout_ms)
            .finish()
    }
}

impl PostgresConfig {
    pub fn new(user: impl Into<String>, dbname: impl Into<String>) -> Self {
        Self {
            host: "127.0.0.1".to_string(),
            port: 5432,
            user: user.into(),
            password: None,
            dbname: dbname.into(),
            connect_timeout_secs: 5,
            application_name: "dendro-embed".to_string(),
            sslmode: None,
            lock_timeout_ms: 5_000,
        }
    }

    pub fn with_host(mut self, host: impl Into<String>) -> Self {
        self.host = host.into();
        self
    }

    pub fn with_port(mut self, port: u16) -> Self {
        self.port = port;
        self
    }

    pub fn with_password(mut self, password: impl Into<String>) -> Self {
        self.password = Some(password.into());
        self
    }

    pub fn with_connect_timeout_secs(mut self, secs: u32) -> Self {
        self.connect_timeout_secs = secs;
        self
    }

    pub fn with_application_name(mut self, name: impl Into<String>) -> Self {
        self.application_name = name.into();
        self
    }

    pub fn with_sslmode(mut self, mode: impl Into<String>) -> Self {
        self.sslmode = Some(mode.into());
        self
    }

    pub fn with_lock_timeout_ms(mut self, ms: u32) -> Self {
        self.lock_timeout_ms = ms;
        self
    }

    pub fn host(&self) -> &str {
        &self.host
    }

    pub fn port(&self) -> u16 {
        self.port
    }

    pub fn user(&self) -> &str {
        &self.user
    }

    pub fn dbname(&self) -> &str {
        &self.dbname
    }

    pub fn lock_timeout_ms(&self) -> u32 {
        self.lock_timeout_ms
    }
}

impl Default for PostgresConfig {
    fn default() -> Self {
        Self::new("postgres", "postgres")
    }
}

fn connect_error(message: impl Into<String>) -> SqlError {
    SqlError::new("08001", format!("postgres: {}", message.into()))
}

fn map_pg_state(code: &str, message: String) -> SqlError {
    let state: &'static str = match code {
        "23505" => "23505",
        "23503" => "23503",
        "23502" => "23502",
        "42P01" => "42P01",
        "42703" => "42703",
        "42601" => "42601",
        "42P07" => "42P07",
        "42710" => "42710",
        "42501" => "42501",
        "25P02" => "25P02",
        "25P01" => "25P01",
        "25001" => "25001",
        "3B001" => "3B001",
        "40001" | "40P01" | "55P03" => "40001",
        "57014" => "57014",
        "22012" => "22012",
        "22P02" => "22P02",
        "55000" => "55000",
        "08006" | "08003" | "08001" => "08006",
        _ => "HY000",
    };
    SqlError::new(state, format!("postgres[{code}]: {message}"))
}

fn cstr(ptr: *const c_char) -> String {
    if ptr.is_null() {
        return String::new();
    }
    unsafe { CStr::from_ptr(ptr).to_string_lossy().into_owned() }
}

fn pg_value(oid: u32, raw: &[u8]) -> SqlValue {
    let text = String::from_utf8_lossy(raw);
    match oid {
        16 => match text.trim() {
            "t" | "true" | "1" => SqlValue::Bool(true),
            "f" | "false" | "0" => SqlValue::Bool(false),
            _ => SqlValue::Utf8(text.into_owned()),
        },
        20 | 21 | 23 | 26 => text
            .trim()
            .parse::<i64>()
            .map(SqlValue::Int64)
            .unwrap_or_else(|_| SqlValue::Utf8(text.into_owned())),
        700 | 701 | 1700 => text
            .trim()
            .parse::<f64>()
            .map(SqlValue::Float64)
            .unwrap_or_else(|_| SqlValue::Utf8(text.into_owned())),
        17 => {
            let trimmed = text.strip_prefix("\\x").unwrap_or(&text);
            match decode_hex(trimmed) {
                Some(bytes) => SqlValue::Bytes(bytes),
                None => SqlValue::Bytes(raw.to_vec()),
            }
        }
        _ => SqlValue::Utf8(text.into_owned()),
    }
}

fn decode_hex(text: &str) -> Option<Vec<u8>> {
    if text.len() % 2 != 0 {
        return None;
    }
    let mut bytes = Vec::with_capacity(text.len() / 2);
    let raw = text.as_bytes();
    for pair in raw.chunks(2) {
        let hi = (pair[0] as char).to_digit(16)?;
        let lo = (pair[1] as char).to_digit(16)?;
        bytes.push(((hi << 4) | lo) as u8);
    }
    Some(bytes)
}

fn pg_col_type(oid: u32) -> ColType {
    match oid {
        16 => ColType::Bool,
        21 | 23 => ColType::Int32,
        20 | 26 => ColType::Int64,
        700 | 701 | 1700 => ColType::Float64,
        17 => ColType::Bytes,
        1082 => ColType::Date32,
        1114 | 1184 => ColType::TimestampMs,
        _ => ColType::Utf8,
    }
}

fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (if m <= 2 { y + 1 } else { y }, m, d)
}

fn format_date(days: i32) -> String {
    let (year, month, day) = civil_from_days(days as i64);
    format!("{year:04}-{month:02}-{day:02}")
}

fn format_timestamp(ms: i64) -> String {
    let days = ms.div_euclid(86_400_000);
    let rem = ms.rem_euclid(86_400_000);
    let (year, month, day) = civil_from_days(days);
    let hour = rem / 3_600_000;
    let minute = (rem % 3_600_000) / 60_000;
    let second = (rem % 60_000) / 1_000;
    let milli = rem % 1_000;
    format!("{year:04}-{month:02}-{day:02} {hour:02}:{minute:02}:{second:02}.{milli:03}")
}

fn format_float(value: f64) -> String {
    if value.is_nan() {
        "NaN".to_string()
    } else if value.is_infinite() {
        if value.is_sign_negative() {
            "-Infinity".to_string()
        } else {
            "Infinity".to_string()
        }
    } else {
        value.to_string()
    }
}

fn encode_param(value: &SqlValue) -> WireResult<Option<CString>> {
    let text = match value {
        SqlValue::Null => return Ok(None),
        SqlValue::Bool(flag) => flag.to_string(),
        SqlValue::Int32(v) => v.to_string(),
        SqlValue::Int64(v) => v.to_string(),
        SqlValue::Float64(v) => format_float(*v),
        SqlValue::Utf8(v) => v.clone(),
        SqlValue::Bytes(bytes) => {
            let mut out = String::with_capacity(2 + bytes.len() * 2);
            out.push_str("\\x");
            for byte in bytes {
                out.push_str(&format!("{byte:02x}"));
            }
            out
        }
        SqlValue::Date32(days) => format_date(*days),
        SqlValue::TimestampMs(ms) => format_timestamp(*ms),
    };
    CString::new(text)
        .map(Some)
        .map_err(|_| SqlError::new("HY000", "PostgreSQL parameter contains NUL bytes"))
}

pub struct PostgresConnection {
    conn: *mut PGconn,
}

unsafe impl Send for PostgresConnection {}

impl PostgresConnection {
    fn open(config: &PostgresConfig, lock_timeout_ms: u32) -> WireResult<Self> {
        let mut keys: Vec<CString> = Vec::new();
        let mut vals: Vec<CString> = Vec::new();
        let mut push = |key: &str, value: String| -> WireResult<()> {
            keys.push(
                CString::new(key)
                    .map_err(|_| connect_error("connection key contains NUL"))?,
            );
            vals.push(
                CString::new(value)
                    .map_err(|_| connect_error("connection value contains NUL"))?,
            );
            Ok(())
        };
        push("host", config.host.clone())?;
        push("port", config.port.to_string())?;
        push("user", config.user.clone())?;
        push("dbname", config.dbname.clone())?;
        push("connect_timeout", config.connect_timeout_secs.to_string())?;
        push("application_name", config.application_name.clone())?;
        if let Some(password) = &config.password {
            push("password", password.clone())?;
        }
        if let Some(sslmode) = &config.sslmode {
            push("sslmode", sslmode.clone())?;
        }
        let mut key_ptrs: Vec<*const c_char> = keys.iter().map(|key| key.as_ptr()).collect();
        let mut val_ptrs: Vec<*const c_char> = vals.iter().map(|val| val.as_ptr()).collect();
        key_ptrs.push(ptr::null());
        val_ptrs.push(ptr::null());
        let conn = unsafe { PQconnectdbParams(key_ptrs.as_ptr(), val_ptrs.as_ptr(), 0) };
        if conn.is_null() {
            return Err(connect_error("PQconnectdbParams returned null"));
        }
        if unsafe { PQstatus(conn) } != CONNECTION_OK {
            let message = cstr(unsafe { PQerrorMessage(conn) });
            unsafe { PQfinish(conn) };
            return Err(connect_error(message.trim()));
        }
        let raw = Self { conn };
        raw.run_statement(&format!("SET lock_timeout = {lock_timeout_ms}"), &[])?;
        Ok(raw)
    }

    fn last_conn_error(&self) -> SqlError {
        connect_error(cstr(unsafe { PQerrorMessage(self.conn) }).trim())
    }

    fn result_error(&self, res: *mut PGresult) -> SqlError {
        let code = cstr(unsafe { PQresultErrorField(res, PG_DIAG_SQLSTATE) });
        let message = cstr(unsafe { PQresultErrorMessage(res) });
        if code.is_empty() {
            map_pg_state("HY000", message.trim().to_string())
        } else {
            map_pg_state(code.trim(), message.trim().to_string())
        }
    }
}

impl Drop for PostgresConnection {
    fn drop(&mut self) {
        if !self.conn.is_null() {
            unsafe { PQfinish(self.conn) };
            self.conn = ptr::null_mut();
        }
    }
}

impl NativeConnection for PostgresConnection {
    fn dialect(&self) -> Dialect {
        Dialect::Pg
    }

    fn backend_name(&self) -> &'static str {
        "postgres"
    }

    fn quote_identifier(&self, name: &str) -> WireResult<String> {
        quote_identifier_with(name, '"')
    }

    fn begin_sql(&self) -> &'static str {
        "BEGIN"
    }

    fn exec_control(&self, sql: &str) -> WireResult<()> {
        self.run_statement(sql, &[]).map(|_| ())
    }

    fn run_statement(&self, sql: &str, params: &[SqlValue]) -> WireResult<StatementOutcome> {
        let c_sql = CString::new(sql)
            .map_err(|_| SqlError::new("HY000", "SQL contains NUL bytes"))?;
        let mut encoded: Vec<CString> = Vec::new();
        let mut pointers: Vec<*const c_char> = Vec::new();
        for value in params {
            let item = encode_param(value)?;
            pointers.push(item.as_ref().map_or(ptr::null(), |text| text.as_ptr()));
            if let Some(text) = item {
                encoded.push(text);
            }
        }
        let values_ptr = if pointers.is_empty() {
            ptr::null()
        } else {
            pointers.as_ptr()
        };
        let res = unsafe {
            PQexecParams(
                self.conn,
                c_sql.as_ptr(),
                params.len() as c_int,
                ptr::null(),
                values_ptr,
                ptr::null(),
                ptr::null(),
                0,
            )
        };
        if res.is_null() {
            return Err(self.last_conn_error());
        }
        let status = unsafe { PQresultStatus(res) };
        if status != PGRES_COMMAND_OK && status != PGRES_TUPLES_OK {
            let error = self.result_error(res);
            unsafe { PQclear(res) };
            return Err(error);
        }
        let outcome = if status == PGRES_TUPLES_OK {
            let nfields = unsafe { PQnfields(res) };
            let ntuples = unsafe { PQntuples(res) };
            let mut columns = Vec::with_capacity(nfields.max(0) as usize);
            let mut oids = Vec::with_capacity(nfields.max(0) as usize);
            for column in 0..nfields {
                let name = cstr(unsafe { PQfname(res, column) });
                let oid = unsafe { PQftype(res, column) };
                oids.push(oid);
                columns.push(ColumnMeta {
                    name,
                    ty: pg_col_type(oid),
                });
            }
            let mut rows = Vec::with_capacity(ntuples.max(0) as usize);
            for row in 0..ntuples {
                let mut values = Vec::with_capacity(columns.len());
                for column in 0..nfields {
                    let is_null = unsafe { PQgetisnull(res, row, column) } != 0;
                    if is_null {
                        values.push(SqlValue::Null);
                    } else {
                        let length = unsafe { PQgetlength(res, row, column) };
                        let ptr = unsafe { PQgetvalue(res, row, column) };
                        let bytes = if ptr.is_null() || length <= 0 {
                            &[][..]
                        } else {
                            unsafe { std::slice::from_raw_parts(ptr as *const u8, length as usize) }
                        };
                        values.push(pg_value(oids[column as usize], bytes));
                    }
                }
                rows.push(values);
            }
            StatementOutcome::Rows(RecordSet { columns, rows })
        } else {
            let affected = cstr(unsafe { PQcmdTuples(res) })
                .trim()
                .parse::<u64>()
                .unwrap_or(0);
            StatementOutcome::Command {
                tag: command_tag(sql),
                affected,
            }
        };
        unsafe { PQclear(res) };
        Ok(outcome)
    }

    fn in_transaction(&self) -> bool {
        matches!(unsafe { PQtransactionStatus(self.conn) }, 2 | 3)
    }

    fn aborts_transaction_on_error(&self) -> bool {
        true
    }

    fn supports_savepoints(&self) -> bool {
        true
    }
}

struct PostgresInner {
    config: PostgresConfig,
    provider: ProviderSlot,
    lock_timeout_ms: AtomicU32,
    _keeper: Mutex<PostgresConnection>,
}

/// Real PostgreSQL database handle; `connect()` opens a new independent libpq
/// connection to the configured server.
#[derive(Clone)]
pub struct PostgresDatabase {
    inner: Arc<PostgresInner>,
}

impl PostgresDatabase {
    /// Connect and validate the server connection immediately.
    pub fn open(config: PostgresConfig) -> WireResult<Self> {
        if config.host.trim().is_empty() {
            return Err(connect_error("host must be non-empty"));
        }
        if config.dbname.trim().is_empty() {
            return Err(connect_error("dbname must be non-empty"));
        }
        if config.connect_timeout_secs == 0 {
            return Err(connect_error("connect_timeout_secs must be greater than zero"));
        }
        let timeout = config.lock_timeout_ms;
        let keeper = PostgresConnection::open(&config, timeout)?;
        Ok(Self {
            inner: Arc::new(PostgresInner {
                config,
                provider: ProviderSlot::new(),
                lock_timeout_ms: AtomicU32::new(timeout),
                _keeper: Mutex::new(keeper),
            }),
        })
    }

    /// Alias for [`PostgresDatabase::open`].
    pub fn new(config: PostgresConfig) -> WireResult<Self> {
        Self::open(config)
    }

    pub fn config(&self) -> &PostgresConfig {
        &self.inner.config
    }

    pub fn set_lock_timeout_ms(&self, timeout_ms: u32) {
        self.inner.lock_timeout_ms.store(timeout_ms, Ordering::SeqCst);
    }

    pub fn lock_timeout_ms(&self) -> u32 {
        self.inner.lock_timeout_ms.load(Ordering::SeqCst)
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

    pub fn connect(&self) -> WireResult<PostgresSession> {
        let timeout = self.inner.lock_timeout_ms.load(Ordering::SeqCst);
        let raw = PostgresConnection::open(&self.inner.config, timeout)?;
        Ok(NativeSession::new(raw, self.inner.provider.slot()))
    }
}

/// Real PostgreSQL session: independent connection with transaction/savepoint
/// state, fixed semantic snapshot per transaction and IR-lowered semantic
/// queries.
pub type PostgresSession = NativeSession<PostgresConnection>;
