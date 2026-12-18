//! Real libduckdb adapter tests: transactions/rollback, fail-closed savepoint
//! capability, file persistence/recovery, optimistic concurrency and fixed
//! semantic snapshots with OQL/OData lowering.  Tests skip only when the
//! libduckdb shared library is unavailable.

mod common;

use std::fs;
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use dendro_embed::{DuckdbConfig, DuckdbDatabase, QueryResult, SqlValue};

use common::{snapshot, MapProvider};

static DUCKDB_TEST_LOCK: Mutex<()> = Mutex::new(());

fn test_config() -> DuckdbConfig {
    DuckdbConfig::new()
        .with_threads(1)
        .with_memory_limit("128MB")
        .with_preserve_insertion_order(true)
}

fn open_memory() -> Option<DuckdbDatabase> {
    match DuckdbDatabase::memory_with_config(test_config()) {
        Ok(db) => Some(db),
        Err(error)
            if error.state == "08001"
                && (error.message.contains("dynamic library")
                    || error.message.contains("driver library")) =>
        {
            eprintln!("skipping real DuckDB test: {}", error.message);
            None
        }
        Err(error) => panic!("open in-memory DuckDB failed: {error}"),
    }
}

fn temp_dir(label: &str) -> std::path::PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!(
        "dendro_embed_duckdb_{label}_{}_{nanos}",
        std::process::id()
    ));
    fs::create_dir_all(&dir).expect("temp dir");
    dir
}

fn int_column(result: &QueryResult, column: usize) -> Vec<i64> {
    result
        .rows
        .iter()
        .map(|row| match row.get(column) {
            Some(SqlValue::Int32(value)) => *value as i64,
            Some(SqlValue::Int64(value)) => *value,
            other => panic!("expected integer, got {other:?}"),
        })
        .collect()
}

fn text_column(result: &QueryResult, column: usize) -> Vec<String> {
    result
        .rows
        .iter()
        .map(|row| match row.get(column) {
            Some(SqlValue::Utf8(value)) => value.clone(),
            other => panic!("expected text, got {other:?}"),
        })
        .collect()
}

#[test]
fn real_duckdb_transactions_rollback_unsupported_savepoints_and_recovery() {
    let _guard = DUCKDB_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let Some(db) = open_memory() else {
        return;
    };
    let mut conn1 = db.connect().expect("conn1");
    let mut conn2 = db.connect().expect("conn2");
    assert_eq!(conn1.backend_name(), "duckdb");
    assert!(!conn1.savepoints_supported());
    conn1
        .execute("CREATE TABLE duck_txn_test (id INTEGER PRIMARY KEY, name TEXT)")
        .expect("create table");
    conn1
        .execute("INSERT INTO duck_txn_test (id, name) VALUES (1, 'one')")
        .expect("insert baseline");
    assert_eq!(conn1.txn_status(), b'I');
    assert!(!conn1.in_transaction());

    // Real snapshot isolation: uncommitted work is invisible on another real
    // connection until commit.
    conn1.begin().expect("begin");
    assert_eq!(conn1.txn_status(), b'T');
    assert!(conn1.in_transaction());
    conn1
        .execute("INSERT INTO duck_txn_test (id, name) VALUES (2, 'two')")
        .expect("insert in txn");
    let other = conn2
        .query("SELECT id FROM duck_txn_test ORDER BY id")
        .expect("conn2 read");
    assert_eq!(int_column(&other, 0), vec![1]);

    // DuckDB has no SAVEPOINT statement: all savepoint APIs fail closed with
    // 0A000 and do not emulate/downgrade; the live transaction stays usable.
    let error = conn1.savepoint("sp1").expect_err("savepoints unsupported");
    assert_eq!(error.state, "0A000", "{error}");
    let error = conn1
        .rollback_to_savepoint("sp1")
        .expect_err("rollback to savepoint unsupported");
    assert_eq!(error.state, "0A000", "{error}");
    let error = conn1
        .release_savepoint("sp1")
        .expect_err("release savepoint unsupported");
    assert_eq!(error.state, "0A000", "{error}");
    assert_eq!(conn1.txn_status(), b'T');
    conn1
        .execute("INSERT INTO duck_txn_test (id, name) VALUES (3, 'three')")
        .expect("insert after unsupported savepoint calls");
    conn1.commit().expect("commit");
    assert_eq!(conn1.txn_status(), b'I');
    let committed = conn2
        .query("SELECT id FROM duck_txn_test ORDER BY id")
        .expect("conn2 after commit");
    assert_eq!(int_column(&committed, 0), vec![1, 2, 3]);

    // Rollback discards uncommitted work; statement errors abort the
    // transaction and subsequent commands are rejected with 25P02.
    conn1.begin().expect("begin rollback txn");
    conn1
        .execute("INSERT INTO duck_txn_test (id, name) VALUES (9, 'rolled-back')")
        .expect("insert to rollback");
    conn1.rollback().expect("rollback");
    let after_rollback = conn1
        .query("SELECT id FROM duck_txn_test ORDER BY id")
        .expect("query after rollback");
    assert_eq!(int_column(&after_rollback, 0), vec![1, 2, 3]);

    conn1.begin().expect("begin failing txn");
    conn1
        .execute("INSERT INTO duck_txn_test (id, name) VALUES (4, 'four')")
        .expect("insert 4");
    let error = conn1
        .execute("INSERT INTO duck_txn_test (id, name) VALUES (1, 'duplicate')")
        .expect_err("duplicate key");
    assert_eq!(error.state, "23505", "{error}");
    assert_eq!(conn1.txn_status(), b'E');
    let error = conn1
        .execute("INSERT INTO duck_txn_test (id, name) VALUES (5, 'blocked')")
        .expect_err("aborted txn blocks statements");
    assert_eq!(error.state, "25P02", "{error}");
    conn1.rollback().expect("rollback aborted txn");
    let after_abort = conn1
        .query("SELECT id FROM duck_txn_test ORDER BY id")
        .expect("query after abort rollback");
    assert_eq!(int_column(&after_abort, 0), vec![1, 2, 3]);

    // Invalid control operations fail closed.
    let error = conn1.rollback().expect_err("rollback without txn");
    assert_eq!(error.state, "25P01");
    let error = conn1.commit().expect_err("commit without txn");
    assert_eq!(error.state, "25P01");
    drop(conn1);
    drop(conn2);
    drop(db);

    // File persistence / crash recovery: committed data survives close/reopen,
    // dropped uncommitted transactions are rolled back.
    let dir = temp_dir("persist");
    let path = dir.join("real.duckdb");
    {
        let db = DuckdbDatabase::open_with_config(&path, test_config()).expect("open file duckdb");
        let mut conn = db.connect().expect("connect writer");
        conn.execute("CREATE TABLE persisted (id INTEGER PRIMARY KEY, v TEXT)")
            .expect("create persisted");
        conn.execute("INSERT INTO persisted (id, v) VALUES (1, 'committed')")
            .expect("insert committed");
        {
            let mut dropped = db.connect().expect("connect dropped");
            dropped.begin().expect("begin dropped txn");
            dropped
                .execute("INSERT INTO persisted (id, v) VALUES (2, 'uncommitted')")
                .expect("insert uncommitted");
        }
        assert!(conn.in_transaction() == false);
    }
    {
        let reopened = DuckdbDatabase::open_with_config(&path, test_config()).expect("reopen file duckdb");
        let mut conn = reopened.connect().expect("connect reopened");
        let rows = conn
            .query("SELECT id FROM persisted ORDER BY id")
            .expect("query persisted");
        assert_eq!(int_column(&rows, 0), vec![1]);
    }
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn real_duckdb_concurrency_and_conflict() {
    let _guard = DUCKDB_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let Some(db) = open_memory() else {
        return;
    };
    let mut conn1 = db.connect().expect("conn1");
    let mut conn2 = db.connect().expect("conn2");
    conn1
        .execute("CREATE TABLE duck_lock_test (id INTEGER PRIMARY KEY, v TEXT)")
        .expect("create");
    conn1
        .execute("INSERT INTO duck_lock_test (id, v) VALUES (1, 'a')")
        .expect("seed");

    // Snapshot isolation + optimistic write conflict on the same row.
    conn1.begin().expect("conn1 begin");
    conn1
        .execute("UPDATE duck_lock_test SET v = 'one' WHERE id = 1")
        .expect("conn1 update");
    let seen = conn2
        .query("SELECT v FROM duck_lock_test WHERE id = 1")
        .expect("conn2 read");
    assert_eq!(text_column(&seen, 0), vec!["a"]);

    conn2.begin().expect("conn2 begin");
    let error = conn2
        .execute("UPDATE duck_lock_test SET v = 'two' WHERE id = 1")
        .expect_err("write-write conflict");
    assert_eq!(error.state, "40001", "{error}");
    assert_eq!(conn2.txn_status(), b'E');
    conn2.rollback().expect("rollback conflicted txn");
    conn1.commit().expect("conn1 commit");

    let after = conn2
        .query("SELECT v FROM duck_lock_test WHERE id = 1")
        .expect("after commit");
    assert_eq!(text_column(&after, 0), vec!["one"]);

    // Cross-thread retry after the conflict window closes.
    let handle = std::thread::spawn(move || {
        let result = (|| -> dendro_embed::WireResult<()> {
            conn2.begin()?;
            conn2.execute("UPDATE duck_lock_test SET v = 'retried' WHERE id = 1")?;
            conn2.commit()?;
            Ok(())
        })();
        (conn2, result)
    });
    let (conn2, result) = handle.join().expect("thread join");
    result.expect("retry succeeds");
    let final_row = conn1
        .query("SELECT v FROM duck_lock_test WHERE id = 1")
        .expect("final query");
    assert_eq!(text_column(&final_row, 0), vec!["retried"]);
    drop(conn1);
    drop(conn2);
}

#[test]
fn real_duckdb_pins_semantic_snapshot_and_lowers_queries() {
    let _guard = DUCKDB_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let Some(db) = open_memory() else {
        return;
    };
    let v1 = snapshot("snap_v1", "hash_v1", "order_number_old");
    let v2 = snapshot("snap_v2", "hash_v2", "order_number_new");
    db.set_semantic_provider(Arc::new(MapProvider::new(v2.clone(), vec![v1.clone()])));
    let mut conn1 = db.connect().expect("conn1");
    let mut conn2 = db.connect().expect("conn2");
    conn1
        .execute(
            "CREATE TABLE orders (id INTEGER PRIMARY KEY, order_number_old TEXT, order_number_new TEXT)",
        )
        .expect("create orders");
    conn1
        .execute(
            "INSERT INTO orders (id, order_number_old, order_number_new) VALUES (1, 'OLD-1', 'NEW-1')",
        )
        .expect("seed 1");
    conn1
        .execute(
            "INSERT INTO orders (id, order_number_old, order_number_new) VALUES (2, 'OLD-2', 'NEW-2')",
        )
        .expect("seed 2");

    let via_sql = conn1
        .query("SELECT order_no FROM sales_order ORDER BY id")
        .expect("semantic rewritten SQL query");
    assert_eq!(text_column(&via_sql, 0), vec!["NEW-1", "NEW-2"]);
    let via_oql = conn1
        .query_semantic_oql("SELECT order_no FROM sales.order ORDER BY id", &[])
        .expect("OQL semantic query");
    assert_eq!(text_column(&via_oql, 0), vec!["NEW-1", "NEW-2"]);
    let via_odata = conn1
        .query_semantic_odata("sales.order", "$select=order_no&$orderby=id", &[])
        .expect("OData semantic query");
    assert_eq!(text_column(&via_odata, 0), vec!["NEW-1", "NEW-2"]);

    // Inside a transaction DuckDB aborts on statement errors and has no
    // savepoints; the adapter preflights missing physical relations and lowers
    // semantically so the live transaction remains healthy while keeping v2.
    conn1.begin().expect("begin");
    assert_eq!(conn1.transaction_snapshot_id(), Some("snap_v2"));
    db.set_semantic_provider(Arc::new(MapProvider::new(v1.clone(), vec![v2.clone()])));
    let inside_sql = conn1
        .query("SELECT order_no FROM sales_order ORDER BY id")
        .expect("inside txn semantic SQL");
    assert_eq!(text_column(&inside_sql, 0), vec!["NEW-1", "NEW-2"]);
    assert_eq!(conn1.txn_status(), b'T');
    let inside_oql = conn1
        .query_semantic_oql("SELECT order_no FROM sales.order ORDER BY id", &[])
        .expect("inside txn OQL");
    assert_eq!(text_column(&inside_oql, 0), vec!["NEW-1", "NEW-2"]);
    let inside_odata = conn1
        .query_semantic_odata("sales.order", "$select=order_no&$filter=id%20eq%201", &[])
        .expect("inside txn OData");
    assert_eq!(text_column(&inside_odata, 0), vec!["NEW-1"]);
    let new_tx = conn2
        .query_semantic_oql("SELECT order_no FROM sales.order ORDER BY id", &[])
        .expect("new connection sees v1");
    assert_eq!(text_column(&new_tx, 0), vec!["OLD-1", "OLD-2"]);
    conn1.commit().expect("commit");
    assert_eq!(conn1.transaction_snapshot_id(), None);
    let after = conn1
        .query_semantic_oql("SELECT order_no FROM sales.order ORDER BY id", &[])
        .expect("after commit sees v1");
    assert_eq!(text_column(&after, 0), vec!["OLD-1", "OLD-2"]);

    // Missing pinned snapshot history fails closed inside the transaction.
    let mut conn3 = db.connect().expect("conn3");
    db.set_semantic_provider(Arc::new(MapProvider::new(v1.clone(), Vec::new())));
    conn1.begin().expect("begin v1 pin");
    db.set_semantic_provider(Arc::new(MapProvider::new(v2.clone(), Vec::new())));
    let error = conn1
        .query_semantic_oql("SELECT order_no FROM sales.order ORDER BY id", &[])
        .expect_err("missing pinned snapshot history");
    assert_eq!(error.state, "55000", "{error}");
    conn1.rollback().expect("rollback");
    let current = conn3
        .query_semantic_oql("SELECT order_no FROM sales.order ORDER BY id", &[])
        .expect("new query uses active v2");
    assert_eq!(text_column(&current, 0), vec!["NEW-1", "NEW-2"]);

    // Physical table still wins over semantic resolution.
    conn1
        .execute("CREATE TABLE sales_order (id INTEGER PRIMARY KEY, order_no TEXT)")
        .expect("create physical table");
    conn1
        .execute("INSERT INTO sales_order (id, order_no) VALUES (1, 'PHYS-1')")
        .expect("seed physical");
    let physical = conn1
        .query("SELECT order_no FROM sales_order ORDER BY id")
        .expect("physical query");
    assert_eq!(text_column(&physical, 0), vec!["PHYS-1"]);
}
