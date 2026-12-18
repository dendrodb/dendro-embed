//! Shared transaction/session orchestration for the real external database
//! adapters (PostgreSQL, MySQL, DuckDB).
//!
//! Each driver supplies a raw connection implementing [`NativeConnection`];
//! this module provides the common, tested semantics on top of it:
//! - explicit begin/commit/rollback plus abort state and savepoint stack;
//! - transaction-start pinning of the active semantic snapshot;
//! - semantic OQL/OData lowering through `dendro-parse`/`dendro-ir` and
//!   physical-first semantic SQL rewriting;
//! - internal probe savepoints when the engine aborts a transaction on a
//!   statement error (PostgreSQL), so physical-first fallback does not poison
//!   the real transaction;
//! - explicit fail-closed behavior for unsupported features (DuckDB
//!   savepoints).

use std::sync::{Arc, RwLock};

use dendro_ir::channel::Dialect;
use dendro_ir::meta::{InMemoryCatalog, MetaError};
use dendro_ir::observe::RewriteContext;
use dendro_ir::semantic::{SemanticAccessContext, SemanticProvider};
use dendro_ir::wire::{Output, RecordSet, SqlError, SqlValue, WireResult};
use dendro_parse::statement::{parse_statements, Stmt};
use dendro_parse::{parse_odata_to_ssa, parse_oql_to_ssa, parse_to_ssa};

use crate::semantic::transaction_provider_for_snapshot;
use crate::QueryResult;

/// Outcome of one driver statement.
#[doc(hidden)]
pub enum StatementOutcome {
    Rows(RecordSet),
    Command { tag: &'static str, affected: u64 },
}

/// Sealed raw connection contract implemented by each backend module.
#[doc(hidden)]
pub trait NativeConnection: Send {
    /// Backend SQL dialect used for parsing/emission and semantic rewriting.
    fn dialect(&self) -> Dialect;

    /// Human-readable backend name for diagnostics.
    fn backend_name(&self) -> &'static str;

    /// Quote a validated savepoint identifier for this backend.
    fn quote_identifier(&self, name: &str) -> WireResult<String>;

    /// SQL statement used to start a transaction.
    fn begin_sql(&self) -> &'static str {
        "BEGIN"
    }

    /// Execute a driver control statement (transaction/savepoint control)
    /// without semantic rewriting.
    fn exec_control(&self, sql: &str) -> WireResult<()>;

    /// Execute one physical SQL statement with optional positional bind
    /// parameters.
    fn run_statement(&self, sql: &str, params: &[SqlValue]) -> WireResult<StatementOutcome>;

    /// Whether the driver is currently inside an open transaction.
    fn in_transaction(&self) -> bool;

    /// Whether a statement error aborts the whole transaction server-side.
    fn aborts_transaction_on_error(&self) -> bool {
        false
    }

    /// Whether the backend supports real nested savepoints.
    fn supports_savepoints(&self) -> bool {
        true
    }

    /// Optional preflight used by engines that abort a transaction on any
    /// error and lack savepoints (DuckDB): return `Some(true)` when the
    /// top-level physical rel(s) of a query are absent, so the session can
    /// lower semantically without poisoning the live transaction.
    fn physical_query_missing(&self, _sql: &str) -> WireResult<Option<bool>> {
        Ok(None)
    }

    /// Whether an error indicates an unknown physical table (eligible for
    /// semantic rewriting).
    fn is_missing_table(&self, error: &SqlError) -> bool {
        let lower = error.message.to_ascii_lowercase();
        error.state == "42P01"
            || lower.contains("no such table")
            || lower.contains("doesn't exist")
            || lower.contains("does not exist")
            || lower.contains("unknown table")
            || lower.contains("table with name")
    }
}

/// Shared semantic provider slot held by each database handle.
#[derive(Clone, Default)]
pub(crate) struct ProviderSlot {
    inner: Arc<RwLock<Option<Arc<dyn SemanticProvider>>>>,
}

impl ProviderSlot {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn set(&self, provider: Arc<dyn SemanticProvider>) {
        let mut guard = self
            .inner
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *guard = Some(provider);
    }

    pub(crate) fn clear(&self) {
        let mut guard = self
            .inner
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *guard = None;
    }

    pub(crate) fn get(&self) -> Option<Arc<dyn SemanticProvider>> {
        self.inner
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    pub(crate) fn slot(&self) -> Arc<RwLock<Option<Arc<dyn SemanticProvider>>>> {
        self.inner.clone()
    }
}

pub(crate) fn command_tag(sql: &str) -> &'static str {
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
        "SAVEPOINT" => "SAVEPOINT",
        "RELEASE" => "RELEASE",
        _ => "OK",
    }
}

pub(crate) fn parse_error_to_sql(error: impl std::fmt::Display) -> SqlError {
    SqlError::new("42601", format!("SQL parse/lowering failed: {error}"))
}

pub(crate) fn validate_identifier(name: &str) -> WireResult<()> {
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
    Ok(())
}

pub(crate) fn quote_identifier_with(name: &str, quote: char) -> WireResult<String> {
    validate_identifier(name)?;
    Ok(format!("{quote}{name}{quote}"))
}

pub(crate) fn meta_error_to_wire(error: MetaError) -> SqlError {
    SqlError::new("55000", format!("semantic provider: {}", error.message))
}

pub(crate) fn rewrite_semantic_sql(
    sql: &str,
    dialect: Dialect,
    provider: Arc<dyn SemanticProvider>,
) -> WireResult<String> {
    let metadata = InMemoryCatalog::new(true);
    let ctx = RewriteContext::with_semantic(&metadata, provider.as_ref());
    let parsed = parse_to_ssa(sql, dialect, dialect, Some(&ctx)).map_err(|error| {
        SqlError::not_supported(format!("semantic lowering failed: {error}"))
    })?;
    parsed
        .emit_sql()
        .map_err(|error| SqlError::not_supported(format!("semantic emit failed: {error}")))
}

fn lower_semantic_query(
    parsed: Result<String, String>,
    label: &str,
) -> WireResult<String> {
    parsed.map_err(|error| {
        SqlError::not_supported(format!("semantic {label} lowering/emit failed: {error}"))
    })
}

/// Real external-database session with transaction/savepoint state, fixed
/// semantic snapshot and IR-lowered semantic query execution.
pub struct NativeSession<C: NativeConnection> {
    raw: C,
    provider: Arc<RwLock<Option<Arc<dyn SemanticProvider>>>>,
    semantic_override: Option<Arc<dyn SemanticProvider>>,
    txn_active: bool,
    txn_failed: bool,
    txn_semantic_snapshot: Option<String>,
    savepoints: Vec<String>,
    probe_counter: u64,
}

impl<C: NativeConnection> NativeSession<C> {
    pub(crate) fn new(raw: C, provider: Arc<RwLock<Option<Arc<dyn SemanticProvider>>>>) -> Self {
        Self {
            raw,
            provider,
            semantic_override: None,
            txn_active: false,
            txn_failed: false,
            txn_semantic_snapshot: None,
            savepoints: Vec::new(),
            probe_counter: 0,
        }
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

    fn allocate_probe_name(&mut self) -> String {
        loop {
            self.probe_counter = self.probe_counter.wrapping_add(1);
            let candidate = format!("__dendro_probe_{}", self.probe_counter);
            if !self
                .savepoints
                .iter()
                .any(|existing| existing.eq_ignore_ascii_case(&candidate))
            {
                return candidate;
            }
        }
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
                .map_err(meta_error_to_wire)?
                .map(|snapshot| snapshot.snapshot_id.clone()),
            None => None,
        };
        let begin_sql = self.raw.begin_sql();
        self.raw.exec_control(begin_sql)?;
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
            let _ = self.raw.exec_control("ROLLBACK");
            self.finish_txn_state();
            return Err(SqlError::new(
                "25P02",
                "transaction is aborted; rolled back instead of committing",
            ));
        }
        self.raw.exec_control("COMMIT")?;
        self.finish_txn_state();
        Ok(())
    }

    pub fn rollback(&mut self) -> WireResult<()> {
        if !self.txn_active {
            return Err(SqlError::new("25P01", "no active transaction to rollback"));
        }
        self.raw.exec_control("ROLLBACK")?;
        self.finish_txn_state();
        Ok(())
    }

    fn savepoints_unsupported(&self) -> Option<SqlError> {
        if self.raw.supports_savepoints() {
            None
        } else {
            Some(SqlError::not_supported(format!(
                "{} adapter does not support savepoints (engine capability is absent; no emulation/downgrade)",
                self.raw.backend_name()
            )))
        }
    }

    pub fn savepoint(&mut self, name: &str) -> WireResult<()> {
        if !self.txn_active {
            return Err(SqlError::new(
                "25P01",
                "SAVEPOINT requires an active transaction",
            ));
        }
        if let Some(error) = self.savepoints_unsupported() {
            return Err(error);
        }
        let quoted = self.raw.quote_identifier(name)?;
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
        self.raw.exec_control(&format!("SAVEPOINT {quoted}"))?;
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
        if let Some(error) = self.savepoints_unsupported() {
            return Err(error);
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
        let quoted = self.raw.quote_identifier(name)?;
        self.raw
            .exec_control(&format!("ROLLBACK TO SAVEPOINT {quoted}"))?;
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
        if let Some(error) = self.savepoints_unsupported() {
            return Err(error);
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
        let quoted = self.raw.quote_identifier(name)?;
        self.raw
            .exec_control(&format!("RELEASE SAVEPOINT {quoted}"))?;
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

    fn execute_physical_or_semantic(
        &mut self,
        sql: &str,
        is_query: bool,
    ) -> WireResult<StatementOutcome> {
        let provider = self.effective_semantic_provider()?;
        let Some(provider) = provider.filter(|_| is_query) else {
            return match self.raw.run_statement(sql, &[]) {
                Ok(outcome) => Ok(outcome),
                Err(error) => {
                    self.mark_failed();
                    Err(error)
                }
            };
        };

        // DuckDB aborts any transaction on a statement error and has no
        // savepoints; preflight physical relation existence so a missing
        // physical table can be rewritten semantically before execution.
        if self.txn_active
            && self.raw.aborts_transaction_on_error()
            && !self.raw.supports_savepoints()
        {
            match self.raw.physical_query_missing(sql) {
                Ok(Some(true)) => {
                    let rewritten = rewrite_semantic_sql(sql, self.raw.dialect(), provider)?;
                    return match self.raw.run_statement(&rewritten, &[]) {
                        Ok(outcome) => Ok(outcome),
                        Err(error) => {
                            self.mark_failed();
                            Err(error)
                        }
                    };
                }
                Ok(_) => {}
                Err(error) => {
                    self.mark_failed();
                    return Err(error);
                }
            }
        }

        // Engines that abort the whole transaction on any statement error
        // (PostgreSQL) need an internal probe savepoint so a physical missing
        // table can be rolled back and retried semantically without poisoning
        // the user's transaction.
        if self.txn_active
            && self.raw.aborts_transaction_on_error()
            && self.raw.supports_savepoints()
        {
            let probe = self.allocate_probe_name();
            let quoted = self.raw.quote_identifier(&probe)?;
            self.raw.exec_control(&format!("SAVEPOINT {quoted}"))?;
            match self.raw.run_statement(sql, &[]) {
                Ok(outcome) => {
                    self.raw.exec_control(&format!("RELEASE SAVEPOINT {quoted}"))?;
                    return Ok(outcome);
                }
                Err(error) if self.raw.is_missing_table(&error) => {
                    self.raw
                        .exec_control(&format!("ROLLBACK TO SAVEPOINT {quoted}"))?;
                    let _ = self.raw.exec_control(&format!("RELEASE SAVEPOINT {quoted}"));
                    let rewritten =
                        rewrite_semantic_sql(sql, self.raw.dialect(), provider)?;
                    return match self.raw.run_statement(&rewritten, &[]) {
                        Ok(outcome) => Ok(outcome),
                        Err(error) => {
                            self.mark_failed();
                            Err(error)
                        }
                    };
                }
                Err(error) => {
                    self.mark_failed();
                    return Err(error);
                }
            }
        }

        match self.raw.run_statement(sql, &[]) {
            Ok(outcome) => Ok(outcome),
            Err(error) if self.raw.is_missing_table(&error) => {
                let rewritten = rewrite_semantic_sql(sql, self.raw.dialect(), provider)?;
                match self.raw.run_statement(&rewritten, &[]) {
                    Ok(outcome) => Ok(outcome),
                    Err(error) => {
                        self.mark_failed();
                        Err(error)
                    }
                }
            }
            Err(error) => {
                self.mark_failed();
                Err(error)
            }
        }
    }

    /// Execute one SQL statement (DDL/DML or semantic-rewritten query) via the
    /// real connection.  Statements are validated by `dendro-parse`.
    pub fn exec(&mut self, sql: &str) -> WireResult<Vec<Output>> {
        self.txn_error_if_failed()?;
        let script = parse_statements(sql, self.raw.dialect()).map_err(parse_error_to_sql)?;
        if script.statements.len() != 1 {
            return Err(SqlError::not_supported(format!(
                "{}Session adapter requires exactly one statement per call",
                self.raw.backend_name()
            )));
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
        let is_query = matches!(statement, Stmt::Query(_));
        let outcome = self.execute_physical_or_semantic(sql, is_query)?;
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
        let script = parse_statements(sql, self.raw.dialect()).map_err(parse_error_to_sql)?;
        if script.statements.len() != 1 || !matches!(script.statements[0], Stmt::Query(_)) {
            return Err(SqlError::not_supported(format!(
                "{}Session::query requires a single SELECT statement",
                self.raw.backend_name()
            )));
        }
        match self.execute_physical_or_semantic(sql, true)? {
            StatementOutcome::Rows(rs) => Ok(rs.into()),
            StatementOutcome::Command { .. } => Ok(QueryResult::default()),
        }
    }

    pub fn query_row(&mut self, sql: &str) -> WireResult<Option<Vec<SqlValue>>> {
        Ok(self.query(sql)?.rows.into_iter().next())
    }

    /// Explicit driver-level execution of emitted/generated SQL (for example
    /// meta-schema DDL or materialization SQL).
    pub fn execute_generated_sql(&mut self, sql: &str) -> WireResult<u64> {
        self.execute(sql)
    }

    /// Lower OQL through `dendro-parse`/`dendro-ir` and execute the emitted
    /// SQL under the transaction-fixed semantic snapshot.
    pub fn query_semantic_oql(&mut self, oql: &str, roles: &[&str]) -> WireResult<QueryResult> {
        self.txn_error_if_failed()?;
        let provider = self.effective_semantic_provider()?.ok_or_else(|| {
            SqlError::new(
                "55000",
                "semantic OQL query requires an injected SemanticProvider",
            )
        })?;
        let metadata = InMemoryCatalog::new(true);
        let access = SemanticAccessContext::with_roles(roles.iter().copied());
        let ctx = RewriteContext::with_semantic(&metadata, provider.as_ref())
            .with_access_context(&access);
        let parsed = parse_oql_to_ssa(oql, self.raw.dialect(), Some(&ctx))
            .and_then(|parsed| parsed.emit_sql());
        let sql = lower_semantic_query(parsed, "OQL")?;
        self.run_semantic_query_sql(&sql)
    }

    /// Lower OData target/query options through `dendro-parse`/`dendro-ir` and
    /// execute the emitted SQL on the real connection.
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
        let metadata = InMemoryCatalog::new(true);
        let access = SemanticAccessContext::with_roles(roles.iter().copied());
        let ctx = RewriteContext::with_semantic(&metadata, provider.as_ref())
            .with_access_context(&access);
        let parsed = parse_odata_to_ssa(target, query, self.raw.dialect(), Some(&ctx))
            .and_then(|parsed| parsed.emit_sql());
        let sql = lower_semantic_query(parsed, "OData")?;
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
            let _ = self.raw.exec_control("ROLLBACK");
        }
        self.finish_txn_state();
        Ok(())
    }

    pub fn in_transaction(&self) -> bool {
        self.txn_active && self.raw.in_transaction()
    }

    /// Human-readable backend name (`postgres`, `mysql`, `duckdb`).
    pub fn backend_name(&self) -> &'static str {
        self.raw.backend_name()
    }

    /// Whether this backend supports real savepoints.
    pub fn savepoints_supported(&self) -> bool {
        self.raw.supports_savepoints()
    }
}

impl<C: NativeConnection> Drop for NativeSession<C> {
    fn drop(&mut self) {
        if self.txn_active || self.raw.in_transaction() {
            let _ = self.raw.exec_control("ROLLBACK");
        }
    }
}
