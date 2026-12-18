//! Real MySQL connection / transaction / session adapter backed by
//! `libmysqlclient` loaded dynamically at runtime.
//!
//! The adapter uses a real MySQL protocol connection with genuine
//! `START TRANSACTION` / `COMMIT` / `ROLLBACK`, nested savepoints, server-side
//! lock waits and real result sets.  Credentials live only in memory and are
//! redacted from `Debug`; no session/account metadata is queried from MySQL
//! system tables.

#![allow(non_camel_case_types)]

use std::cell::Cell;
use std::ffi::{CStr, CString};
use std::os::raw::{c_char, c_int, c_uint, c_ulong, c_void};
use std::ptr;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};

use dendro_ir::channel::Dialect;
use dendro_aef::semantic::SemanticProvider;
use dendro_ir::wire::{
    ColType, ColumnMeta, RecordSet, SqlError, SqlValue, WireResult,
};

use crate::ffi_dynamic::{library_candidates, DynamicLibrary};
use crate::native_adapter::{
    command_tag, quote_identifier_with, NativeConnection, NativeSession, ProviderSlot,
    StatementOutcome,
};

#[repr(C)]
struct MysqlField {
    name: *const c_char,
    org_name: *const c_char,
    table: *const c_char,
    org_table: *const c_char,
    db: *const c_char,
    catalog: *const c_char,
    def: *const c_char,
    length: c_ulong,
    max_length: c_ulong,
    name_length: c_uint,
    org_name_length: c_uint,
    table_length: c_uint,
    org_table_length: c_uint,
    db_length: c_uint,
    catalog_length: c_uint,
    def_length: c_uint,
    flags: c_uint,
    decimals: c_uint,
    charsetnr: c_uint,
    field_type: c_int,
    extension: *mut c_void,
}

type MysqlInit = unsafe extern "C" fn(*mut c_void) -> *mut c_void;
type MysqlRealConnect = unsafe extern "C" fn(
    *mut c_void,
    *const c_char,
    *const c_char,
    *const c_char,
    *const c_char,
    c_uint,
    *const c_char,
    c_ulong,
) -> *mut c_void;
type MysqlOptions = unsafe extern "C" fn(*mut c_void, c_int, *const c_void) -> c_int;
type MysqlRealQuery = unsafe extern "C" fn(*mut c_void, *const c_char, c_ulong) -> c_int;
type MysqlStoreResult = unsafe extern "C" fn(*mut c_void) -> *mut c_void;
type MysqlNumFields = unsafe extern "C" fn(*mut c_void) -> c_uint;
type MysqlFieldCount = unsafe extern "C" fn(*mut c_void) -> c_uint;
type MysqlFetchFields = unsafe extern "C" fn(*mut c_void) -> *mut MysqlField;
type MysqlFetchRow = unsafe extern "C" fn(*mut c_void) -> *mut *mut c_char;
type MysqlFetchLengths = unsafe extern "C" fn(*mut c_void) -> *mut c_ulong;
type MysqlFreeResult = unsafe extern "C" fn(*mut c_void);
type MysqlError = unsafe extern "C" fn(*mut c_void) -> *const c_char;
type MysqlErrno = unsafe extern "C" fn(*mut c_void) -> c_uint;
type MysqlSqlstate = unsafe extern "C" fn(*mut c_void) -> *const c_char;
type MysqlAffectedRows = unsafe extern "C" fn(*mut c_void) -> u64;
type MysqlClose = unsafe extern "C" fn(*mut c_void);
type MysqlThreadInit = unsafe extern "C" fn() -> u8;

struct MysqlApi {
    _lib: DynamicLibrary,
    init: MysqlInit,
    real_connect: MysqlRealConnect,
    options: MysqlOptions,
    real_query: MysqlRealQuery,
    store_result: MysqlStoreResult,
    num_fields: MysqlNumFields,
    field_count: MysqlFieldCount,
    fetch_fields: MysqlFetchFields,
    fetch_row: MysqlFetchRow,
    fetch_lengths: MysqlFetchLengths,
    free_result: MysqlFreeResult,
    error: MysqlError,
    errno: MysqlErrno,
    sqlstate: MysqlSqlstate,
    affected_rows: MysqlAffectedRows,
    close: MysqlClose,
    thread_init: MysqlThreadInit,
}

fn load_error(error: String) -> SqlError {
    SqlError::new("08001", format!("mysql driver library: {error}"))
}

impl MysqlApi {
    fn load() -> WireResult<Arc<Self>> {
        let candidates = library_candidates(
            "DENDRO_MYSQLCLIENT_LIBRARY",
            &[
                "libmysqlclient.so.24",
                "libmysqlclient.so.21",
                "libmysqlclient.so",
                "libmariadb.so.3",
                "libmariadb.so",
            ],
        );
        let lib = DynamicLibrary::open(&candidates).map_err(load_error)?;
        let init: MysqlInit = unsafe { lib.symbol("mysql_init") }.map_err(load_error)?;
        let real_connect: MysqlRealConnect =
            unsafe { lib.symbol("mysql_real_connect") }.map_err(load_error)?;
        let options: MysqlOptions =
            unsafe { lib.symbol("mysql_options") }.map_err(load_error)?;
        let real_query: MysqlRealQuery =
            unsafe { lib.symbol("mysql_real_query") }.map_err(load_error)?;
        let store_result: MysqlStoreResult =
            unsafe { lib.symbol("mysql_store_result") }.map_err(load_error)?;
        let num_fields: MysqlNumFields =
            unsafe { lib.symbol("mysql_num_fields") }.map_err(load_error)?;
        let field_count: MysqlFieldCount =
            unsafe { lib.symbol("mysql_field_count") }.map_err(load_error)?;
        let fetch_fields: MysqlFetchFields =
            unsafe { lib.symbol("mysql_fetch_fields") }.map_err(load_error)?;
        let fetch_row: MysqlFetchRow =
            unsafe { lib.symbol("mysql_fetch_row") }.map_err(load_error)?;
        let fetch_lengths: MysqlFetchLengths =
            unsafe { lib.symbol("mysql_fetch_lengths") }.map_err(load_error)?;
        let free_result: MysqlFreeResult =
            unsafe { lib.symbol("mysql_free_result") }.map_err(load_error)?;
        let error: MysqlError = unsafe { lib.symbol("mysql_error") }.map_err(load_error)?;
        let errno: MysqlErrno = unsafe { lib.symbol("mysql_errno") }.map_err(load_error)?;
        let sqlstate: MysqlSqlstate =
            unsafe { lib.symbol("mysql_sqlstate") }.map_err(load_error)?;
        let affected_rows: MysqlAffectedRows =
            unsafe { lib.symbol("mysql_affected_rows") }.map_err(load_error)?;
        let close: MysqlClose = unsafe { lib.symbol("mysql_close") }.map_err(load_error)?;
        let thread_init: MysqlThreadInit =
            unsafe { lib.symbol("mysql_thread_init") }.map_err(load_error)?;
        Ok(Arc::new(Self {
            _lib: lib,
            init,
            real_connect,
            options,
            real_query,
            store_result,
            num_fields,
            field_count,
            fetch_fields,
            fetch_row,
            fetch_lengths,
            free_result,
            error,
            errno,
            sqlstate,
            affected_rows,
            close,
            thread_init,
        }))
    }
}

thread_local! {
    static MYSQL_THREAD_API: Cell<usize> = const { Cell::new(0) };
}

fn ensure_thread_init(api: &MysqlApi, api_ptr: usize) {
    MYSQL_THREAD_API.with(|cell| {
        if cell.get() != api_ptr {
            unsafe { (api.thread_init)() };
            cell.set(api_ptr);
        }
    });
}

/// Connection configuration for the real MySQL adapter.
#[derive(Clone)]
pub struct MysqlConfig {
    host: String,
    port: u16,
    user: String,
    password: Option<String>,
    database: String,
    unix_socket: Option<String>,
    connect_timeout_secs: u32,
    lock_wait_timeout_secs: u32,
}

impl std::fmt::Debug for MysqlConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MysqlConfig")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("user", &self.user)
            .field("password", &self.password.as_ref().map(|_| "<redacted>"))
            .field("database", &self.database)
            .field("unix_socket", &self.unix_socket)
            .field("connect_timeout_secs", &self.connect_timeout_secs)
            .field("lock_wait_timeout_secs", &self.lock_wait_timeout_secs)
            .finish()
    }
}

impl MysqlConfig {
    pub fn new(user: impl Into<String>, database: impl Into<String>) -> Self {
        Self {
            host: "127.0.0.1".to_string(),
            port: 3306,
            user: user.into(),
            password: None,
            database: database.into(),
            unix_socket: None,
            connect_timeout_secs: 5,
            lock_wait_timeout_secs: 5,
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

    pub fn with_database(mut self, database: impl Into<String>) -> Self {
        self.database = database.into();
        self
    }

    pub fn with_unix_socket(mut self, socket: impl Into<String>) -> Self {
        self.unix_socket = Some(socket.into());
        self
    }

    pub fn with_connect_timeout_secs(mut self, secs: u32) -> Self {
        self.connect_timeout_secs = secs;
        self
    }

    pub fn with_lock_wait_timeout_secs(mut self, secs: u32) -> Self {
        self.lock_wait_timeout_secs = secs;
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

    pub fn database(&self) -> &str {
        &self.database
    }
}

impl Default for MysqlConfig {
    fn default() -> Self {
        Self::new("root", "")
    }
}

fn map_mysql_error(errno: u32, sqlstate: &str, message: String) -> SqlError {
    let state: &'static str = match errno {
        1062 => "23505",
        1451 | 1452 => "23503",
        1048 => "23502",
        1146 => "42P01",
        1054 | 1055 => "42703",
        1064 | 1065 => "42601",
        1205 | 1213 => "40001",
        1317 => "57014",
        1044 | 1142 | 1227 => "42501",
        1045 => "28000",
        1049 => "3D000",
        2002 | 2003 | 2005 => "08001",
        2006 | 2013 => "08006",
        _ => match sqlstate {
            "42S02" => "42P01",
            "42S22" => "42703",
            "42000" => "42601",
            "40001" => "40001",
            _ => "HY000",
        },
    };
    SqlError::new(
        state,
        format!("mysql[{errno}/{sqlstate}]: {message}"),
    )
}

fn cstr_or_empty(ptr: *const c_char) -> String {
    if ptr.is_null() {
        String::new()
    } else {
        unsafe { CStr::from_ptr(ptr).to_string_lossy().into_owned() }
    }
}

fn mysql_col_type(field_type: c_int, charsetnr: u32) -> ColType {
    match field_type {
        1 | 2 | 3 | 8 | 9 | 13 => ColType::Int64,
        0 | 4 | 5 | 246 => ColType::Float64,
        249 | 250 | 251 | 252 if charsetnr == 63 => ColType::Bytes,
        15 | 253 | 254 if charsetnr == 63 => ColType::Bytes,
        _ => ColType::Utf8,
    }
}

fn mysql_value(ty: ColType, bytes: &[u8]) -> SqlValue {
    match ty {
        ColType::Bytes => SqlValue::Bytes(bytes.to_vec()),
        ColType::Int64 => {
            let text = String::from_utf8_lossy(bytes);
            text.trim()
                .parse::<i64>()
                .map(SqlValue::Int64)
                .unwrap_or_else(|_| SqlValue::Utf8(text.into_owned()))
        }
        ColType::Int32 => {
            let text = String::from_utf8_lossy(bytes);
            text.trim()
                .parse::<i32>()
                .map(SqlValue::Int32)
                .unwrap_or_else(|_| SqlValue::Utf8(text.into_owned()))
        }
        ColType::Float64 => {
            let text = String::from_utf8_lossy(bytes);
            text.trim()
                .parse::<f64>()
                .map(SqlValue::Float64)
                .unwrap_or_else(|_| SqlValue::Utf8(text.into_owned()))
        }
        _ => SqlValue::Utf8(String::from_utf8_lossy(bytes).into_owned()),
    }
}

pub struct MysqlConnection {
    api: Arc<MysqlApi>,
    api_ptr: usize,
    mysql: *mut c_void,
    in_tx: AtomicBool,
}

unsafe impl Send for MysqlConnection {}

struct MysqlResultGuard<'a> {
    api: &'a MysqlApi,
    res: *mut c_void,
}

impl Drop for MysqlResultGuard<'_> {
    fn drop(&mut self) {
        if !self.res.is_null() {
            unsafe { (self.api.free_result)(self.res) };
            self.res = ptr::null_mut();
        }
    }
}

impl MysqlConnection {
    fn open(
        api: Arc<MysqlApi>,
        config: &MysqlConfig,
        lock_wait_timeout_secs: u32,
    ) -> WireResult<Self> {
        let api_ptr = Arc::as_ptr(&api) as usize;
        ensure_thread_init(&api, api_ptr);
        let mysql = unsafe { (api.init)(ptr::null_mut()) };
        if mysql.is_null() {
            return Err(SqlError::new(
                "08001",
                "mysql: mysql_init failed (out of memory or driver not initialized)",
            ));
        }
        let timeout = config.connect_timeout_secs.max(1);
        let timeout_value: c_uint = timeout;
        let rc = unsafe {
            (api.options)(
                mysql,
                0, // MYSQL_OPT_CONNECT_TIMEOUT
                (&timeout_value as *const c_uint).cast::<c_void>(),
            )
        };
        if rc != 0 {
            let errno = unsafe { (api.errno)(mysql) };
            let state = cstr_or_empty(unsafe { (api.sqlstate)(mysql) });
            let message = cstr_or_empty(unsafe { (api.error)(mysql) });
            unsafe { (api.close)(mysql) };
            return Err(map_mysql_error(errno, &state, message));
        }
        let charset = b"utf8mb4\0";
        let rc = unsafe {
            (api.options)(
                mysql,
                7, // MYSQL_SET_CHARSET_NAME
                charset.as_ptr().cast::<c_void>(),
            )
        };
        if rc != 0 {
            let errno = unsafe { (api.errno)(mysql) };
            let state = cstr_or_empty(unsafe { (api.sqlstate)(mysql) });
            let message = cstr_or_empty(unsafe { (api.error)(mysql) });
            unsafe { (api.close)(mysql) };
            return Err(map_mysql_error(errno, &state, message));
        }
        let host = CString::new(config.host.as_str())
            .map_err(|_| SqlError::new("08001", "mysql: host contains NUL bytes"))?;
        let user = CString::new(config.user.as_str())
            .map_err(|_| SqlError::new("08001", "mysql: user contains NUL bytes"))?;
        let password = match &config.password {
            Some(password) => Some(
                CString::new(password.as_str())
                    .map_err(|_| SqlError::new("08001", "mysql: password contains NUL bytes"))?,
            ),
            None => None,
        };
        let database = if config.database.is_empty() {
            None
        } else {
            Some(
                CString::new(config.database.as_str())
                    .map_err(|_| SqlError::new("08001", "mysql: database contains NUL bytes"))?,
            )
        };
        let unix_socket = match &config.unix_socket {
            Some(socket) => Some(
                CString::new(socket.as_str())
                    .map_err(|_| SqlError::new("08001", "mysql: socket contains NUL bytes"))?,
            ),
            None => None,
        };
        let connected = unsafe {
            (api.real_connect)(
                mysql,
                host.as_ptr(),
                user.as_ptr(),
                password.as_ref().map_or(ptr::null(), |value| value.as_ptr()),
                database.as_ref().map_or(ptr::null(), |value| value.as_ptr()),
                config.port as c_uint,
                unix_socket.as_ref().map_or(ptr::null(), |value| value.as_ptr()),
                0,
            )
        };
        if connected.is_null() {
            let errno = unsafe { (api.errno)(mysql) };
            let state = cstr_or_empty(unsafe { (api.sqlstate)(mysql) });
            let message = cstr_or_empty(unsafe { (api.error)(mysql) });
            unsafe { (api.close)(mysql) };
            return Err(map_mysql_error(errno, &state, message));
        }
        let raw = Self {
            api,
            api_ptr,
            mysql,
            in_tx: AtomicBool::new(false),
        };
        raw.run_statement(
            &format!(
                "SET SESSION innodb_lock_wait_timeout = {}",
                lock_wait_timeout_secs.max(1)
            ),
            &[],
        )?;
        Ok(raw)
    }

    fn last_error(&self) -> SqlError {
        ensure_thread_init(&self.api, self.api_ptr);
        let errno = unsafe { (self.api.errno)(self.mysql) };
        let state = cstr_or_empty(unsafe { (self.api.sqlstate)(self.mysql) });
        let message = cstr_or_empty(unsafe { (self.api.error)(self.mysql) });
        map_mysql_error(errno, &state, message)
    }
}

impl Drop for MysqlConnection {
    fn drop(&mut self) {
        if !self.mysql.is_null() {
            ensure_thread_init(&self.api, self.api_ptr);
            unsafe { (self.api.close)(self.mysql) };
            self.mysql = ptr::null_mut();
        }
    }
}

impl NativeConnection for MysqlConnection {
    fn dialect(&self) -> Dialect {
        Dialect::Mysql
    }

    fn backend_name(&self) -> &'static str {
        "mysql"
    }

    fn quote_identifier(&self, name: &str) -> WireResult<String> {
        quote_identifier_with(name, '`')
    }

    fn begin_sql(&self) -> &'static str {
        "START TRANSACTION"
    }

    fn exec_control(&self, sql: &str) -> WireResult<()> {
        self.run_statement(sql, &[])?;
        let upper = sql.trim_start().to_ascii_uppercase();
        if upper.starts_with("START TRANSACTION") || upper.starts_with("BEGIN") {
            self.in_tx.store(true, Ordering::SeqCst);
        } else if upper.starts_with("COMMIT")
            || (upper.starts_with("ROLLBACK") && !upper.starts_with("ROLLBACK TO"))
        {
            self.in_tx.store(false, Ordering::SeqCst);
        }
        Ok(())
    }

    fn run_statement(&self, sql: &str, params: &[SqlValue]) -> WireResult<StatementOutcome> {
        ensure_thread_init(&self.api, self.api_ptr);
        if !params.is_empty() {
            // libmysqlclient's text protocol needs either a prepared-statement
            // API or driver escaping; fail closed rather than interpolating
            // unchecked parameter text.
            return Err(SqlError::new(
                "0A000",
                "mysql adapter does not enable raw parameter binding; use literal SQL",
            ));
        }
        let c_sql = CString::new(sql.as_bytes())
            .map_err(|_| SqlError::new("HY000", "SQL contains NUL bytes"))?;
        let rc = unsafe {
            (self.api.real_query)(self.mysql, c_sql.as_ptr(), sql.len() as c_ulong)
        };
        if rc != 0 {
            return Err(self.last_error());
        }
        let res = unsafe { (self.api.store_result)(self.mysql) };
        if res.is_null() {
            let field_count = unsafe { (self.api.field_count)(self.mysql) };
            if field_count != 0 {
                return Err(self.last_error());
            }
            let affected = unsafe { (self.api.affected_rows)(self.mysql) };
            if affected == u64::MAX {
                let errno = unsafe { (self.api.errno)(self.mysql) };
                if errno != 0 {
                    return Err(self.last_error());
                }
                return Ok(StatementOutcome::Command {
                    tag: command_tag(sql),
                    affected: 0,
                });
            }
            return Ok(StatementOutcome::Command {
                tag: command_tag(sql),
                affected,
            });
        }
        let guard = MysqlResultGuard {
            api: &self.api,
            res,
        };
        let num_fields = unsafe { (self.api.num_fields)(guard.res) } as usize;
        let fields_ptr = unsafe { (self.api.fetch_fields)(guard.res) };
        if num_fields > 0 && fields_ptr.is_null() {
            return Err(SqlError::new(
                "HY000",
                "mysql: mysql_fetch_fields returned null",
            ));
        }
        let mut columns = Vec::with_capacity(num_fields);
        let mut field_types = Vec::with_capacity(num_fields);
        for index in 0..num_fields {
            let field = unsafe { &*fields_ptr.add(index) };
            let name = cstr_or_empty(field.name);
            let col_type = mysql_col_type(field.field_type, field.charsetnr);
            field_types.push(col_type);
            columns.push(ColumnMeta { name, ty: col_type });
        }
        let mut rows = Vec::new();
        loop {
            let row = unsafe { (self.api.fetch_row)(guard.res) };
            if row.is_null() {
                break;
            }
            let lengths = unsafe { (self.api.fetch_lengths)(guard.res) };
            let mut values = Vec::with_capacity(num_fields);
            for index in 0..num_fields {
                let cell = unsafe { *row.add(index) };
                if cell.is_null() {
                    values.push(SqlValue::Null);
                    continue;
                }
                let length = if lengths.is_null() {
                    0
                } else {
                    unsafe { *lengths.add(index) as usize }
                };
                let bytes = if length == 0 {
                    &[][..]
                } else {
                    unsafe { std::slice::from_raw_parts(cell as *const u8, length) }
                };
                values.push(mysql_value(field_types[index], bytes));
            }
            rows.push(values);
        }
        let errno = unsafe { (self.api.errno)(self.mysql) };
        if errno != 0 {
            return Err(self.last_error());
        }
        Ok(StatementOutcome::Rows(RecordSet { columns, rows }))
    }

    fn in_transaction(&self) -> bool {
        self.in_tx.load(Ordering::SeqCst)
    }

    fn aborts_transaction_on_error(&self) -> bool {
        false
    }

    fn supports_savepoints(&self) -> bool {
        true
    }
}

struct MysqlInner {
    api: Arc<MysqlApi>,
    config: MysqlConfig,
    provider: ProviderSlot,
    lock_wait_timeout_secs: AtomicU32,
    _keeper: Mutex<MysqlConnection>,
}

/// Real MySQL database handle; `connect()` opens a new independent
/// libmysqlclient connection to the configured server.
#[derive(Clone)]
pub struct MysqlDatabase {
    inner: Arc<MysqlInner>,
}

impl MysqlDatabase {
    pub fn open(config: MysqlConfig) -> WireResult<Self> {
        if config.connect_timeout_secs == 0 {
            return Err(SqlError::new(
                "08001",
                "mysql: connect_timeout_secs must be greater than zero",
            ));
        }
        let api = MysqlApi::load()?;
        let timeout = config.lock_wait_timeout_secs;
        let keeper = MysqlConnection::open(api.clone(), &config, timeout)?;
        Ok(Self {
            inner: Arc::new(MysqlInner {
                api,
                config,
                provider: ProviderSlot::new(),
                lock_wait_timeout_secs: AtomicU32::new(timeout),
                _keeper: Mutex::new(keeper),
            }),
        })
    }

    pub fn new(config: MysqlConfig) -> WireResult<Self> {
        Self::open(config)
    }

    pub fn config(&self) -> &MysqlConfig {
        &self.inner.config
    }

    pub fn set_lock_wait_timeout_secs(&self, secs: u32) {
        self.inner
            .lock_wait_timeout_secs
            .store(secs.max(1), Ordering::SeqCst);
    }

    pub fn lock_wait_timeout_secs(&self) -> u32 {
        self.inner.lock_wait_timeout_secs.load(Ordering::SeqCst)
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

    pub fn connect(&self) -> WireResult<MysqlSession> {
        let timeout = self.inner.lock_wait_timeout_secs.load(Ordering::SeqCst);
        let raw = MysqlConnection::open(self.inner.api.clone(), &self.inner.config, timeout)?;
        Ok(NativeSession::new(raw, self.inner.provider.slot()))
    }
}

/// Real MySQL session: independent connection with transaction/savepoint state,
/// fixed semantic snapshot per transaction and IR-lowered semantic queries.
pub type MysqlSession = NativeSession<MysqlConnection>;