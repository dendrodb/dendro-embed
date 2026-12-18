//! Real libpq PostgreSQL adapter tests against an ephemeral local PostgreSQL
//! cluster (trust authentication, no credentials): transactions, savepoints,
//! abort recovery, lock contention, persistence and fixed semantic snapshots.

mod common;

use std::fs;
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use dendro_embed::{PostgresConfig, PostgresDatabase, QueryResult, SqlValue};

use common::{snapshot, MapProvider};

fn find_pg_bin_dir() -> Option<PathBuf> {
    if let Ok(dir) = std::env::var("DENDRO_PG_BIN_DIR") {
        let path = PathBuf::from(dir);
        if path.join("initdb").is_file() && path.join("postgres").is_file() {
            return Some(path);
        }
    }
    let mut candidates = Vec::new();
    if let Ok(home) = std::env::var("HOME") {
        let mise = PathBuf::from(home)
            .join(".local/share/mise/installs/postgres");
        if let Ok(entries) = fs::read_dir(mise) {
            let mut vers: Vec<PathBuf> = entries.flatten().map(|entry| entry.path()).collect();
            vers.sort();
            vers.reverse();
            for version in vers {
                candidates.push(version.join("bin"));
            }
        }
    }
    if let Ok(entries) = fs::read_dir("/usr/lib/postgresql") {
        let mut vers: Vec<PathBuf> = entries.flatten().map(|entry| entry.path()).collect();
        vers.sort();
        vers.reverse();
        for version in vers {
            candidates.push(version.join("bin"));
        }
    }
    candidates
        .into_iter()
        .find(|dir| dir.join("initdb").is_file() && dir.join("postgres").is_file())
}

fn free_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    listener.local_addr().expect("local addr").port()
}

struct PgCluster {
    child: Child,
    root: PathBuf,
    sock_dir: PathBuf,
    bin: PathBuf,
    port: u16,
}

impl PgCluster {
    fn start(label: &str) -> Option<Self> {
        let Some(bin) = find_pg_bin_dir() else {
            eprintln!("skipping real PostgreSQL test ({label}): initdb/postgres binaries not found");
            return None;
        };
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let root = std::env::temp_dir().join(format!(
            "dendro_embed_pg_{label}_{}_{nanos}",
            std::process::id()
        ));
        let data = root.join("data");
        // PostgreSQL Unix-domain socket paths have a short OS limit; keep this
        // directory outside deep TMPDIR paths.
        let sock_base = if cfg!(unix) && std::path::Path::new("/tmp").is_dir() {
            PathBuf::from("/tmp")
        } else {
            root.clone()
        };
        let sock = sock_base.join(format!(
            "dendro_pg_sock_{label}_{}_{}",
            std::process::id(),
            nanos
        ));
        fs::create_dir_all(&sock).expect("create socket dir");
        let init = Command::new(bin.join("initdb"))
            .arg("-D")
            .arg(&data)
            .args(["-U", "postgres", "-A", "trust", "--no-sync"])
            .args(["--encoding=UTF8", "--locale=C"])
            .env("LC_ALL", "C")
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .output()
            .expect("run initdb");
        if !init.status.success() {
            let _ = fs::remove_dir_all(&root);
            let _ = fs::remove_dir_all(&sock);
            panic!(
                "initdb failed: {}",
                String::from_utf8_lossy(&init.stderr)
            );
        }
        let mut last_error = None;
        let mut started = None;
        for _ in 0..5 {
            let port = free_port();
            let log = fs::File::create(root.join("postgres.log")).expect("create postgres log");
            let log_err = log.try_clone().expect("clone log");
            let mut child = Command::new(bin.join("postgres"))
                .arg("-D")
                .arg(&data)
                .arg("-p")
                .arg(port.to_string())
                .args(["-h", "127.0.0.1"])
                .arg("-k")
                .arg(&sock)
                .env("LC_ALL", "C")
                .stdin(Stdio::null())
                .stdout(Stdio::from(log))
                .stderr(Stdio::from(log_err))
                .spawn()
                .expect("spawn postgres");
            let addr: SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
            let mut ready = false;
            for _ in 0..250 {
                let tcp_ok =
                    TcpStream::connect_timeout(&addr, Duration::from_millis(30)).is_ok();
                let log_ready = fs::read_to_string(root.join("postgres.log"))
                    .map(|text| text.contains("database system is ready to accept connections"))
                    .unwrap_or(false);
                if tcp_ok && log_ready {
                    ready = true;
                    break;
                }
                if let Ok(Some(status)) = child.try_wait() {
                    last_error = Some(format!("postgres exited early: {status}"));
                    break;
                }
                std::thread::sleep(Duration::from_millis(20));
            }
            if ready {
                started = Some((child, port));
                break;
            }
            let _ = child.kill();
            let _ = child.wait();
        }
        let Some((child, port)) = started else {
            let log = fs::read_to_string(root.join("postgres.log")).unwrap_or_default();
            let _ = fs::remove_dir_all(&root);
            let _ = fs::remove_dir_all(&sock);
            panic!(
                "unable to start ephemeral PostgreSQL: {}; log: {log}",
                last_error.unwrap_or_else(|| "timeout".to_string())
            );
        };
        Some(Self {
            child,
            root,
            sock_dir: sock,
            bin,
            port,
        })
    }

    fn config(&self) -> PostgresConfig {
        PostgresConfig::new("postgres", "postgres")
            .with_host("127.0.0.1")
            .with_port(self.port)
            .with_connect_timeout_secs(5)
    }
}

impl Drop for PgCluster {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = fs::remove_dir_all(&self.root);
        let _ = fs::remove_dir_all(&self.sock_dir);
        let _ = &self.bin;
    }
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
fn real_postgres_transactions_savepoints_rollback_and_recovery() {
    let Some(cluster) = PgCluster::start("txn") else {
        return;
    };
    let db = PostgresDatabase::open(cluster.config()).expect("open real PostgreSQL");
    let mut conn1 = db.connect().expect("connect 1");
    let mut conn2 = db.connect().expect("connect 2");
    conn1
        .execute("CREATE TABLE pg_txn_test (id INTEGER PRIMARY KEY, name TEXT)")
        .expect("create table");
    conn1
        .execute("INSERT INTO pg_txn_test (id, name) VALUES (1, 'one')")
        .expect("insert baseline");
    assert_eq!(conn1.txn_status(), b'I');
    assert!(!conn1.in_transaction());
    assert_eq!(conn1.backend_name(), "postgres");

    // Real transaction isolation: uncommitted work is invisible to another
    // real connection until commit.
    conn1.begin().expect("begin");
    assert_eq!(conn1.txn_status(), b'T');
    assert!(conn1.in_transaction());
    conn1
        .execute("INSERT INTO pg_txn_test (id, name) VALUES (2, 'two')")
        .expect("insert in txn");
    let other = conn2
        .query("SELECT id FROM pg_txn_test ORDER BY id")
        .expect("conn2 read");
    assert_eq!(int_column(&other, 0), vec![1]);

    conn1.savepoint("sp1").expect("savepoint");
    conn1
        .execute("INSERT INTO pg_txn_test (id, name) VALUES (3, 'three')")
        .expect("insert nested");
    conn1
        .rollback_to_savepoint("sp1")
        .expect("rollback to sp1");
    let inside = conn1
        .query("SELECT id FROM pg_txn_test ORDER BY id")
        .expect("query inside");
    assert_eq!(int_column(&inside, 0), vec![1, 2]);
    conn1.release_savepoint("sp1").expect("release sp1");
    conn1.commit().expect("commit");
    assert_eq!(conn1.txn_status(), b'I');
    let committed = conn2
        .query("SELECT id FROM pg_txn_test ORDER BY id")
        .expect("conn2 after commit");
    assert_eq!(int_column(&committed, 0), vec![1, 2]);

    // Failed statement aborts the real PostgreSQL transaction; rollback to a
    // savepoint restores it and clears the session aborted state.
    conn1.begin().expect("begin recovery txn");
    conn1
        .execute("INSERT INTO pg_txn_test (id, name) VALUES (4, 'four')")
        .expect("insert 4");
    conn1.savepoint("sp2").expect("sp2");
    let error = conn1
        .execute("INSERT INTO pg_txn_test (id, name) VALUES (1, 'duplicate')")
        .expect_err("uniqueness violation");
    assert_eq!(error.state, "23505", "{error}");
    assert_eq!(conn1.txn_status(), b'E');
    let error = conn1
        .execute("INSERT INTO pg_txn_test (id, name) VALUES (5, 'blocked')")
        .expect_err("aborted txn blocks statements");
    assert_eq!(error.state, "25P02", "{error}");
    conn1
        .rollback_to_savepoint("sp2")
        .expect("recover to sp2");
    assert_eq!(conn1.txn_status(), b'T');
    conn1
        .execute("INSERT INTO pg_txn_test (id, name) VALUES (5, 'five')")
        .expect("insert after savepoint recovery");
    conn1.commit().expect("commit recovered txn");
    let all = conn1
        .query("SELECT id FROM pg_txn_test ORDER BY id")
        .expect("query all");
    assert_eq!(int_column(&all, 0), vec![1, 2, 4, 5]);

    // Dropping a connection with an open transaction rolls it back.
    {
        let mut conn3 = db.connect().expect("connect 3");
        conn3.begin().expect("begin dropped txn");
        conn3
            .execute("INSERT INTO pg_txn_test (id, name) VALUES (6, 'uncommitted')")
            .expect("insert uncommitted");
    }
    let after_drop = conn1
        .query("SELECT id FROM pg_txn_test ORDER BY id")
        .expect("read after drop");
    assert_eq!(int_column(&after_drop, 0), vec![1, 2, 4, 5]);

    // Close database/connections and reopen through a new real connection:
    // committed rows persist on the PostgreSQL server.
    drop(conn1);
    drop(conn2);
    drop(db);
    let reopened =
        PostgresDatabase::open(cluster.config()).expect("reopen real PostgreSQL database");
    let mut conn = reopened.connect().expect("reopen connection");
    let rows = conn
        .query("SELECT id FROM pg_txn_test ORDER BY id")
        .expect("read after reopen");
    assert_eq!(int_column(&rows, 0), vec![1, 2, 4, 5]);

    // Invalid control operations fail closed.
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
}

#[test]
fn real_postgres_concurrency_lock_and_retry() {
    let Some(cluster) = PgCluster::start("lock") else {
        return;
    };
    let db = PostgresDatabase::open(
        cluster
            .config()
            .with_lock_timeout_ms(50),
    )
    .expect("open PostgreSQL");
    let mut conn1 = db.connect().expect("conn1");
    let mut conn2 = db.connect().expect("conn2");
    conn1
        .execute("CREATE TABLE pg_lock_test (id INTEGER PRIMARY KEY, v TEXT)")
        .expect("create");
    conn1
        .execute("INSERT INTO pg_lock_test (id, v) VALUES (1, 'a')")
        .expect("seed");

    conn1.begin().expect("conn1 begin");
    conn1
        .execute("UPDATE pg_lock_test SET v = 'locked' WHERE id = 1")
        .expect("conn1 lock row");
    // Uncommitted update invisible on conn2.
    let seen = conn2
        .query("SELECT v FROM pg_lock_test WHERE id = 1")
        .expect("conn2 read");
    assert_eq!(text_column(&seen, 0), vec!["a"]);

    let handle = std::thread::spawn(move || {
        let result = (|| -> dendro_embed::WireResult<()> {
            conn2.begin()?;
            conn2.execute("UPDATE pg_lock_test SET v = 'blocked' WHERE id = 1")?;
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
    let handle = std::thread::spawn(move || {
        let result = (|| -> dendro_embed::WireResult<()> {
            conn2.begin()?;
            conn2.execute("UPDATE pg_lock_test SET v = 'retried' WHERE id = 1")?;
            conn2.commit()?;
            Ok(())
        })();
        (conn2, result)
    });
    let (conn2, result) = handle.join().expect("thread join 2");
    result.expect("retry succeeds after commit");
    let after = conn1
        .query("SELECT v FROM pg_lock_test WHERE id = 1")
        .expect("final query");
    assert_eq!(text_column(&after, 0), vec!["retried"]);
    drop(conn1);
    drop(conn2);
}

#[test]
fn real_postgres_pins_semantic_snapshot_and_lowers_queries() {
    let Some(cluster) = PgCluster::start("semantic") else {
        return;
    };
    let db = PostgresDatabase::open(cluster.config()).expect("open PostgreSQL");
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

    // Physical missing sales_order triggers semantic IR lowering on the real
    // libpq connection.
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

    // Transaction pins v2; active switch to v1 does not affect the running
    // transaction (including physical-first fallback with PostgreSQL's abort
    // semantics handled by an internal probe savepoint).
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
