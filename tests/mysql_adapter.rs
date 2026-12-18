//! Real libmysqlclient MySQL adapter tests.  Live server tests are env-gated
//! (`DENDRO_MYSQL_TEST_HOST`, `DENDRO_MYSQL_TEST_USER`, optional
//! `DENDRO_MYSQL_TEST_PORT`, `DENDRO_MYSQL_TEST_PASSWORD`,
//! `DENDRO_MYSQL_TEST_DATABASE`) and never commit or log credentials.

mod common;

use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use dendro_embed::{MysqlConfig, MysqlDatabase, QueryResult, SqlValue};

use common::{snapshot_relation, MapProvider};

fn mysql_live_config() -> Option<MysqlConfig> {
    let host = std::env::var("DENDRO_MYSQL_TEST_HOST").ok()?;
    let user = std::env::var("DENDRO_MYSQL_TEST_USER").ok()?;
    if host.trim().is_empty() || user.trim().is_empty() {
        return None;
    }
    let port = std::env::var("DENDRO_MYSQL_TEST_PORT")
        .ok()
        .and_then(|value| value.parse::<u16>().ok())
        .unwrap_or(3306);
    let database = std::env::var("DENDRO_MYSQL_TEST_DATABASE").unwrap_or_default();
    let mut config = MysqlConfig::new(user, database)
        .with_host(host)
        .with_port(port)
        .with_connect_timeout_secs(5)
        .with_lock_wait_timeout_secs(1);
    if let Ok(password) = std::env::var("DENDRO_MYSQL_TEST_PASSWORD") {
        if !password.is_empty() {
            config = config.with_password(password);
        }
    }
    Some(config)
}

fn open_live(label: &str) -> Option<(MysqlDatabase, MysqlConfig)> {
    let config = mysql_live_config()?;
    match MysqlDatabase::open(config.clone()) {
        Ok(db) => Some((db, config)),
        Err(error)
            if error.message.contains("driver library")
                || error.message.contains("dynamic library") =>
        {
            eprintln!("skipping real MySQL test ({label}): {}", error.message);
            None
        }
        Err(error) => panic!("open real MySQL failed ({label}): {error}"),
    }
}

static MYSQL_LIVE_TEST_LOCK: Mutex<()> = Mutex::new(());

fn unique_suffix() -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("{}_{}", std::process::id(), nanos)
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
fn config_debug_redacts_passwords_and_validation_fails_closed() {
    let pg = dendro_embed::PostgresConfig::new("user", "db")
        .with_password("pg-super-secret-value");
    let pg_debug = format!("{pg:?}");
    assert!(!pg_debug.contains("pg-super-secret-value"), "{pg_debug}");
    assert!(pg_debug.contains("<redacted>"), "{pg_debug}");
    let error = dendro_embed::PostgresDatabase::open(
        dendro_embed::PostgresConfig::new("user", "db").with_host(""),
    )
    .err()
    .expect("empty host rejected");
    assert_eq!(error.state, "08001", "{error}");

    let my = MysqlConfig::new("user", "db").with_password("mysql-super-secret-value");
    let my_debug = format!("{my:?}");
    assert!(!my_debug.contains("mysql-super-secret-value"), "{my_debug}");
    assert!(my_debug.contains("<redacted>"), "{my_debug}");
    let error = MysqlDatabase::open(
        MysqlConfig::new("user", "db").with_connect_timeout_secs(0),
    )
    .err()
    .expect("zero timeout rejected");
    assert_eq!(error.state, "08001", "{error}");
}

#[test]
fn mysql_unreachable_server_fails_closed() {
    let config = MysqlConfig::new("dendro_no_user", "dendro_no_db")
        .with_host("127.0.0.1")
        .with_port(1)
        .with_connect_timeout_secs(1);
    match MysqlDatabase::open(config) {
        Ok(_) => panic!("connecting to unused port must fail"),
        Err(error) => {
            assert!(
                matches!(error.state, "08001" | "08006" | "HY000"),
                "{error}"
            );
            assert!(!error.message.contains("secret"), "{error}");
        }
    }
}

#[test]
fn real_mysql_transactions_savepoints_rollback_and_recovery() {
    let _guard = MYSQL_LIVE_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let Some((db, config)) = open_live("txn") else {
        return;
    };
    let table = format!("dendro_mysql_txn_{}", unique_suffix());
    let mut conn1 = db.connect().expect("conn1");
    let mut conn2 = db.connect().expect("conn2");
    assert_eq!(conn1.backend_name(), "mysql");
    conn1
        .execute(&format!(
            "CREATE TABLE {table} (id INTEGER PRIMARY KEY, name VARCHAR(64))"
        ))
        .expect("create table");
    conn1
        .execute(&format!("INSERT INTO {table} (id, name) VALUES (1, 'one')"))
        .expect("insert baseline");
    assert_eq!(conn1.txn_status(), b'I');
    assert!(!conn1.in_transaction());

    conn1.begin().expect("begin");
    assert_eq!(conn1.txn_status(), b'T');
    assert!(conn1.in_transaction());
    conn1
        .execute(&format!("INSERT INTO {table} (id, name) VALUES (2, 'two')"))
        .expect("insert in txn");
    let other = conn2
        .query(&format!("SELECT id FROM {table} ORDER BY id"))
        .expect("conn2 read");
    assert_eq!(int_column(&other, 0), vec![1]);

    conn1.savepoint("sp1").expect("savepoint");
    conn1
        .execute(&format!("INSERT INTO {table} (id, name) VALUES (3, 'three')"))
        .expect("insert nested");
    conn1
        .rollback_to_savepoint("sp1")
        .expect("rollback to sp1");
    let inside = conn1
        .query(&format!("SELECT id FROM {table} ORDER BY id"))
        .expect("query inside");
    assert_eq!(int_column(&inside, 0), vec![1, 2]);
    conn1.release_savepoint("sp1").expect("release sp1");
    conn1.commit().expect("commit");
    assert_eq!(conn1.txn_status(), b'I');
    let committed = conn2
        .query(&format!("SELECT id FROM {table} ORDER BY id"))
        .expect("conn2 after commit");
    assert_eq!(int_column(&committed, 0), vec![1, 2]);

    conn1.begin().expect("begin recovery txn");
    conn1
        .execute(&format!("INSERT INTO {table} (id, name) VALUES (4, 'four')"))
        .expect("insert 4");
    conn1.savepoint("sp2").expect("sp2");
    let error = conn1
        .execute(&format!(
            "INSERT INTO {table} (id, name) VALUES (1, 'duplicate')"
        ))
        .expect_err("uniqueness violation");
    assert_eq!(error.state, "23505", "{error}");
    assert_eq!(conn1.txn_status(), b'E');
    let error = conn1
        .execute(&format!("INSERT INTO {table} (id, name) VALUES (5, 'blocked')"))
        .expect_err("aborted txn blocks statements");
    assert_eq!(error.state, "25P02", "{error}");
    conn1
        .rollback_to_savepoint("sp2")
        .expect("recover to sp2");
    assert_eq!(conn1.txn_status(), b'T');
    conn1
        .execute(&format!("INSERT INTO {table} (id, name) VALUES (5, 'five')"))
        .expect("insert after savepoint recovery");
    conn1.commit().expect("commit recovered txn");
    let all = conn1
        .query(&format!("SELECT id FROM {table} ORDER BY id"))
        .expect("query all");
    assert_eq!(int_column(&all, 0), vec![1, 2, 4, 5]);

    {
        let mut conn3 = db.connect().expect("connect 3");
        conn3.begin().expect("begin dropped txn");
        conn3
            .execute(&format!(
                "INSERT INTO {table} (id, name) VALUES (6, 'uncommitted')"
            ))
            .expect("insert uncommitted");
    }
    let after_drop = conn1
        .query(&format!("SELECT id FROM {table} ORDER BY id"))
        .expect("read after drop");
    assert_eq!(int_column(&after_drop, 0), vec![1, 2, 4, 5]);

    drop(conn1);
    drop(conn2);
    drop(db);
    let reopened = MysqlDatabase::open(config).expect("reopen MySQL");
    let mut conn = reopened.connect().expect("reopen connection");
    let rows = conn
        .query(&format!("SELECT id FROM {table} ORDER BY id"))
        .expect("read after reopen");
    assert_eq!(int_column(&rows, 0), vec![1, 2, 4, 5]);

    let error = conn.rollback().expect_err("rollback without txn");
    assert_eq!(error.state, "25P01");
    let error = conn.commit().expect_err("commit without txn");
    assert_eq!(error.state, "25P01");
    conn.begin().unwrap();
    let error = conn.savepoint("bad-name").expect_err("invalid savepoint name");
    assert_eq!(error.state, "42601");
    let error = conn.rollback_to_savepoint("missing").expect_err("unknown savepoint");
    assert_eq!(error.state, "3B001");
    conn.savepoint("a").unwrap();
    let error = conn.savepoint("A").expect_err("duplicate savepoint");
    assert_eq!(error.state, "42710");
    conn.savepoint("b").unwrap();
    conn.release_savepoint("a").unwrap();
    let error = conn.rollback_to_savepoint("b").expect_err("nested savepoint released");
    assert_eq!(error.state, "3B001");
    conn.rollback().unwrap();
    let _ = conn.execute(&format!("DROP TABLE {table}"));
}

#[test]
fn real_mysql_concurrency_lock_and_retry() {
    let _guard = MYSQL_LIVE_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let Some((db, _config)) = open_live("lock") else {
        return;
    };
    let table = format!("dendro_mysql_lock_{}", unique_suffix());
    let mut conn1 = db.connect().expect("conn1");
    let mut conn2 = db.connect().expect("conn2");
    conn1
        .execute(&format!(
            "CREATE TABLE {table} (id INTEGER PRIMARY KEY, v VARCHAR(64))"
        ))
        .expect("create");
    conn1
        .execute(&format!("INSERT INTO {table} (id, v) VALUES (1, 'a')"))
        .expect("seed");

    conn1.begin().expect("conn1 begin");
    conn1
        .execute(&format!("UPDATE {table} SET v = 'locked' WHERE id = 1"))
        .expect("conn1 lock row");
    let seen = conn2
        .query(&format!("SELECT v FROM {table} WHERE id = 1"))
        .expect("conn2 read");
    assert_eq!(text_column(&seen, 0), vec!["a"]);

    let table_for_thread = table.clone();
    let handle = std::thread::spawn(move || {
        let result = (|| -> dendro_embed::WireResult<()> {
            conn2.begin()?;
            conn2.execute(&format!(
                "UPDATE {table_for_thread} SET v = 'blocked' WHERE id = 1"
            ))?;
            conn2.commit()?;
            Ok(())
        })();
        (conn2, result)
    });
    let (mut conn2, result) = handle.join().expect("thread join");
    let error = result.expect_err("second writer times out on row lock");
    assert_eq!(error.state, "40001", "{error}");
    assert_eq!(conn2.txn_status(), b'E');
    conn2.rollback().expect("rollback blocked txn");

    conn1.commit().expect("conn1 commit releases lock");
    let table_for_thread = table.clone();
    let handle = std::thread::spawn(move || {
        let result = (|| -> dendro_embed::WireResult<()> {
            conn2.begin()?;
            conn2.execute(&format!(
                "UPDATE {table_for_thread} SET v = 'retried' WHERE id = 1"
            ))?;
            conn2.commit()?;
            Ok(())
        })();
        (conn2, result)
    });
    let (conn2, result) = handle.join().expect("thread join 2");
    result.expect("retry succeeds after commit");
    let after = conn1
        .query(&format!("SELECT v FROM {table} WHERE id = 1"))
        .expect("final query");
    assert_eq!(text_column(&after, 0), vec!["retried"]);
    let _ = conn1.execute(&format!("DROP TABLE {table}"));
    drop(conn1);
    drop(conn2);
}

#[test]
fn real_mysql_pins_semantic_snapshot_and_lowers_queries() {
    let _guard = MYSQL_LIVE_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let Some((db, _config)) = open_live("semantic") else {
        return;
    };
    let relation = format!("dendro_mysql_orders_{}", unique_suffix());
    let v1 = snapshot_relation(
        "snap_v1",
        "hash_v1",
        "order_number_old",
        &relation,
    );
    let v2 = snapshot_relation(
        "snap_v2",
        "hash_v2",
        "order_number_new",
        &relation,
    );
    db.set_semantic_provider(Arc::new(MapProvider::new(v2.clone(), vec![v1.clone()])));
    let mut conn1 = db.connect().expect("conn1");
    let mut conn2 = db.connect().expect("conn2");
    conn1
        .execute(&format!(
            "CREATE TABLE {relation} (id INTEGER PRIMARY KEY, order_number_old VARCHAR(64), order_number_new VARCHAR(64))"
        ))
        .expect("create orders");
    conn1
        .execute(&format!(
            "INSERT INTO {relation} (id, order_number_old, order_number_new) VALUES (1, 'OLD-1', 'NEW-1')"
        ))
        .expect("seed 1");
    conn1
        .execute(&format!(
            "INSERT INTO {relation} (id, order_number_old, order_number_new) VALUES (2, 'OLD-2', 'NEW-2')"
        ))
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

    conn1.begin().expect("begin");
    assert_eq!(conn1.transaction_snapshot_id(), Some("snap_v2"));
    db.set_semantic_provider(Arc::new(MapProvider::new(v1.clone(), vec![v2.clone()])));
    let inside_sql = conn1
        .query("SELECT order_no FROM sales_order ORDER BY id")
        .expect("inside txn semantic SQL");
    assert_eq!(text_column(&inside_sql, 0), vec!["NEW-1", "NEW-2"]);
    let inside_oql = conn1
        .query_semantic_oql("SELECT order_no FROM sales.order ORDER BY id", &[])
        .expect("inside txn OQL");
    assert_eq!(text_column(&inside_oql, 0), vec!["NEW-1", "NEW-2"]);
    conn1.savepoint("sp").expect("savepoint");
    conn1.rollback_to_savepoint("sp").expect("rollback to sp");
    assert_eq!(conn1.transaction_snapshot_id(), Some("snap_v2"));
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

    let physical = conn1
        .query(&format!(
            "SELECT order_number_new FROM {relation} ORDER BY id"
        ))
        .expect("physical table query");
    assert_eq!(text_column(&physical, 0), vec!["NEW-1", "NEW-2"]);
    let _ = conn1.execute(&format!("DROP TABLE {relation}"));
}
