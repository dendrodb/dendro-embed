//! Real libsqlite3 connection/session adapter tests: transactions, savepoints,
//! rollback, busy concurrency, recovery and transaction-fixed semantic snapshot.

use std::collections::BTreeMap;
use std::fs;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use dendro_embed::{SqliteDatabase, SemanticCatalogSnapshot, SemanticProvider};
use dendro_aef::semantic::{
    AggregateDef, AggregateDeletePolicy, BindingDef, BindingFieldDef, BindingScope, EntityDef,
    RecordVersioning, SemanticFieldDef,
};

fn temp_path(name: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!(
        "dendro_embed_sqlite_{name}_{}_{nanos}",
        std::process::id()
    ));
    fs::create_dir_all(&dir).expect("temp dir");
    dir.join("real.sqlite")
}

#[test]
fn real_sqlite_transactions_savepoints_rollback_and_recovery() {
    let path = temp_path("txn");
    let db = SqliteDatabase::open(&path).expect("open real sqlite");
    let mut conn1 = db.connect().expect("connect 1");
    let mut conn2 = db.connect().expect("connect 2");
    conn1
        .execute("CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT)")
        .expect("create table");
    conn1
        .execute("INSERT INTO t (id, name) VALUES (1, 'one')")
        .expect("insert committed baseline");
    assert_eq!(conn1.txn_status(), b'I');
    assert!(!conn1.in_transaction());

    // Real transaction isolation: uncommitted work is invisible on another
    // connection until commit.
    conn1.begin().expect("begin");
    assert_eq!(conn1.txn_status(), b'T');
    assert!(conn1.in_transaction());
    conn1
        .execute("INSERT INTO t (id, name) VALUES (2, 'two')")
        .expect("insert in txn");
    let other = conn2.query("SELECT id FROM t ORDER BY id").expect("conn2 read");
    assert_eq!(other.row_count(), 1, "uncommitted row must not be visible");
    // Savepoint rollback only reverts work after the savepoint.
    conn1.savepoint("sp1").expect("savepoint");
    conn1
        .execute("INSERT INTO t (id, name) VALUES (3, 'three')")
        .expect("insert nested");
    conn1.rollback_to_savepoint("sp1").expect("rollback to sp1");
    let inside = conn1.query("SELECT id FROM t ORDER BY id").expect("query inside");
    assert_eq!(
        inside.rows().iter().map(|row| row[0].clone()).collect::<Vec<_>>(),
        vec![
            dendro_embed::SqlValue::Int64(1),
            dendro_embed::SqlValue::Int64(2)
        ]
    );
    conn1.release_savepoint("sp1").expect("release sp1");
    conn1.commit().expect("commit");
    assert_eq!(conn1.txn_status(), b'I');
    let committed = conn2.query("SELECT id FROM t ORDER BY id").expect("conn2 after commit");
    assert_eq!(committed.row_count(), 2);

    // Failed statement marks transaction aborted; rollback-to-savepoint
    // recovers the real transaction.
    conn1.begin().expect("begin recovery txn");
    conn1
        .execute("INSERT INTO t (id, name) VALUES (4, 'four')")
        .expect("insert 4");
    conn1.savepoint("sp2").expect("sp2");
    let error = conn1
        .execute("INSERT INTO t (id, name) VALUES (1, 'duplicate')")
        .expect_err("uniqueness violation");
    assert_eq!(error.state, "23505", "{error}");
    assert_eq!(conn1.txn_status(), b'E');
    let error = conn1
        .execute("INSERT INTO t (id, name) VALUES (5, 'blocked')")
        .expect_err("aborted txn blocks statements");
    assert_eq!(error.state, "25P02", "{error}");
    conn1.rollback_to_savepoint("sp2").expect("recover to sp2");
    assert_eq!(conn1.txn_status(), b'T');
    conn1
        .execute("INSERT INTO t (id, name) VALUES (5, 'five')")
        .expect("insert after savepoint recovery");
    conn1.commit().expect("commit recovered txn");
    let all = conn1.query("SELECT id FROM t ORDER BY id").expect("query all");
    assert_eq!(
        all.rows().iter().map(|row| match row[0] {
            dendro_embed::SqlValue::Int64(v) => v,
            _ => panic!("expected int"),
        }).collect::<Vec<_>>(),
        vec![1, 2, 4, 5]
    );

    // Uncommitted work is rolled back on connection drop; committed data
    // survives database close/reopen (recovery/persistence).
    {
        let mut conn3 = db.connect().expect("connect 3");
        conn3.begin().expect("begin dropped txn");
        conn3
            .execute("INSERT INTO t (id, name) VALUES (6, 'uncommitted')")
            .expect("insert uncommitted");
    }
    drop(conn1);
    drop(conn2);
    drop(db);
    let reopened = SqliteDatabase::open(&path).expect("reopen file database");
    let mut conn = reopened.connect().expect("reopen connection");
    let rows = conn.query("SELECT id FROM t ORDER BY id").expect("read after reopen");
    assert_eq!(
        rows.rows().iter().map(|row| match row[0] {
            dendro_embed::SqlValue::Int64(v) => v,
            _ => panic!("expected int"),
        }).collect::<Vec<_>>(),
        vec![1, 2, 4, 5],
        "committed rows persist, dropped uncommitted row rolls back"
    );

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
    let _ = fs::remove_file(&path);
}

#[test]
fn real_sqlite_busy_lock_concurrency_and_thread_safety() {
    let path = temp_path("busy");
    let db = SqliteDatabase::open(&path).expect("open");
    db.set_busy_timeout_ms(40);
    let mut conn1 = db.connect().expect("conn1");
    let mut conn2 = db.connect().expect("conn2");
    conn1
        .execute("CREATE TABLE lock_t (id INTEGER PRIMARY KEY, v TEXT)")
        .expect("create");
    conn1.begin().expect("conn1 begin immediate");
    conn1
        .execute("INSERT INTO lock_t (id, v) VALUES (1, 'a')")
        .expect("conn1 write");
    let error = conn2.begin().expect_err("second writer is busy");
    assert_eq!(error.state, "40001", "{error}");
    assert!(
        error.message.contains("locked") || error.message.contains("busy"),
        "{error}"
    );
    conn1.commit().expect("conn1 commit");
    conn2.begin().expect("conn2 can begin after release");
    conn2
        .execute("INSERT INTO lock_t (id, v) VALUES (2, 'b')")
        .expect("conn2 write");
    conn2.rollback().expect("conn2 rollback");

    // Cross-thread session: one connection holds the write lock while another
    // thread observes busy, then succeeds after commit.
    let mut thread_conn = db.connect().expect("thread conn");
    conn1.begin().expect("main lock");
    conn1
        .execute("INSERT INTO lock_t (id, v) VALUES (3, 'c')")
        .expect("main write");
    let handle = std::thread::spawn(move || {
        let result = thread_conn.begin().map(|_| ());
        (thread_conn, result)
    });
    let (mut thread_conn, result) = handle.join().expect("thread join");
    let error = result.expect_err("thread writer busy");
    assert_eq!(error.state, "40001", "{error}");
    conn1.commit().expect("main commit");
    let handle = std::thread::spawn(move || {
        let result = (|| -> dendro_embed::WireResult<()> {
            thread_conn.begin()?;
            thread_conn.execute("INSERT INTO lock_t (id, v) VALUES (4, 'd')")?;
            thread_conn.commit()?;
            Ok(())
        })();
        (thread_conn, result)
    });
    let (thread_conn, result) = handle.join().expect("thread join 2");
    result.expect("thread writer after commit");
    drop(thread_conn);
    let rows = conn1
        .query("SELECT id FROM lock_t ORDER BY id")
        .expect("final query");
    assert_eq!(
        rows.rows().iter().map(|row| match row[0] {
            dendro_embed::SqlValue::Int64(v) => v,
            _ => panic!("expected int"),
        }).collect::<Vec<_>>(),
        vec![1, 3, 4]
    );
    drop(conn1);
    drop(conn2);
    drop(db);
    let _ = fs::remove_file(&path);
}

struct MapProvider {
    active: Arc<SemanticCatalogSnapshot>,
    snapshots: BTreeMap<String, Arc<SemanticCatalogSnapshot>>,
}

impl MapProvider {
    fn new(active: SemanticCatalogSnapshot, history: Vec<SemanticCatalogSnapshot>) -> Self {
        let mut snapshots = BTreeMap::new();
        snapshots.insert(active.snapshot_id.clone(), Arc::new(active.clone()));
        for snapshot in history {
            snapshots.insert(snapshot.snapshot_id.clone(), Arc::new(snapshot));
        }
        Self {
            active: Arc::new(active),
            snapshots,
        }
    }
}

impl SemanticProvider for MapProvider {
    fn active_snapshot(
        &self,
    ) -> dendro_ir::meta::MetaResult<Option<Arc<SemanticCatalogSnapshot>>> {
        Ok(Some(self.active.clone()))
    }

    fn snapshot(
        &self,
        snapshot_id: &str,
    ) -> dendro_ir::meta::MetaResult<Option<Arc<SemanticCatalogSnapshot>>> {
        Ok(self.snapshots.get(snapshot_id).cloned())
    }
}

fn field(id: &str) -> SemanticFieldDef {
    SemanticFieldDef {
        id: id.into(),
        name: None,
        labels: BTreeMap::new(),
        aliases: Vec::new(),
        type_name: "string(16)".into(),
        nullable: true,
        writable: false,
        sensitive: false,
        unique: false,
        default: None,
        derived: None,
        constraints: Vec::new(),
        binding: None,
        index_hints: Vec::new(),
        annotations: BTreeMap::new(),
        extension_id: None,
    }
}

fn binding_field(column: &str) -> BindingFieldDef {
    BindingFieldDef {
        column: Some(column.into()),
        expr: None,
        json_path: None,
        join: None,
        members: BTreeMap::new(),
    }
}

fn snapshot(snapshot_id: &str, content_hash: &str, order_column: &str) -> SemanticCatalogSnapshot {
    let mut snapshot = SemanticCatalogSnapshot::default();
    snapshot.scope = "default".into();
    snapshot.snapshot_id = snapshot_id.into();
    snapshot.content_hash = content_hash.into();
    snapshot.entities.insert(
        "sales.order".into(),
        EntityDef {
            id: "sales.order".into(),
            label: None,
            labels: BTreeMap::new(),
            versioning: RecordVersioning::Latest,
            extensible: Default::default(),
            keys: Vec::new(),
            fields: vec![field("id"), field("order_no")],
            constraints: Vec::new(),
            provenance: Vec::new(),
        },
    );
    snapshot.aggregates.insert(
        "sales.order".into(),
        AggregateDef {
            id: "sales.order".into(),
            label: None,
            root: "entity:sales.order".into(),
            extensible: Default::default(),
            delete_policy: AggregateDeletePolicy::Cascade,
            soft_delete_field: None,
            soft_delete_value: None,
            members: Vec::new(),
            provenance: Vec::new(),
        },
    );
    snapshot.bindings.insert(
        "b.order".into(),
        BindingDef {
            id: "b.order".into(),
            target: "entity:sales.order".into(),
            scope: BindingScope::default(),
            relation: "orders".into(),
            joins: BTreeMap::new(),
            fields: BTreeMap::from([
                ("id".into(), binding_field("id")),
                ("order_no".into(), binding_field(order_column)),
            ]),
            field_groups: Vec::new(),
            write: None,
            annotations: BTreeMap::new(),
            provenance: Vec::new(),
        },
    );
    snapshot
}

#[test]
fn real_sqlite_pins_semantic_snapshot_per_transaction_and_lowers_queries() {
    let path = temp_path("semantic");
    let db = SqliteDatabase::open(&path).expect("open");
    let v1 = snapshot("snap_v1", "hash_v1", "order_number_old");
    let v2 = snapshot("snap_v2", "hash_v2", "order_number_new");
    db.set_semantic_provider(Arc::new(MapProvider::new(v2.clone(), vec![v1.clone()])));
    let mut conn1 = db.connect().expect("conn1");
    let mut conn2 = db.connect().expect("conn2");
    conn1
        .execute("CREATE TABLE orders (id INTEGER PRIMARY KEY, order_number_old TEXT, order_number_new TEXT)")
        .expect("create orders");
    conn1
        .execute("INSERT INTO orders (id, order_number_old, order_number_new) VALUES (1, 'OLD-1', 'NEW-1'), (2, 'OLD-2', 'NEW-2')")
        .expect("seed orders");

    // Physical missing `sales_order` triggers semantic IR lowering on the real
    // SQLite connection; OQL and OData each emit canonical SQLite SQL.
    let via_sql = conn1
        .query("SELECT order_no FROM sales_order ORDER BY id")
        .expect("semantic rewritten SQL query");
    assert_eq!(via_sql.get_string(0, 0).as_deref(), Some("NEW-1"));
    let via_oql = conn1
        .query_semantic_oql("SELECT order_no FROM sales.order ORDER BY id", &[])
        .expect("OQL semantic query");
    assert_eq!(via_oql.get_string(1, 0).as_deref(), Some("NEW-2"));
    let via_odata = conn1
        .query_semantic_odata("sales.order", "$select=order_no&$orderby=id", &[])
        .expect("OData semantic query");
    assert_eq!(via_odata.get_string(0, 0).as_deref(), Some("NEW-1"));

    // Start transaction under v2; active snapshot switches to v1 while v2
    // remains in provider history. The running transaction keeps v2.
    conn1.begin().expect("begin");
    assert_eq!(conn1.transaction_snapshot_id(), Some("snap_v2"));
    db.set_semantic_provider(Arc::new(MapProvider::new(v1.clone(), vec![v2.clone()])));
    let inside_sql = conn1
        .query("SELECT order_no FROM sales_order ORDER BY id")
        .expect("inside txn semantic SQL");
    assert_eq!(inside_sql.get_string(0, 0).as_deref(), Some("NEW-1"));
    let inside_oql = conn1
        .query_semantic_oql("SELECT order_no FROM sales.order ORDER BY id", &[])
        .expect("inside txn OQL");
    assert_eq!(inside_oql.get_string(1, 0).as_deref(), Some("NEW-2"));
    // Savepoint does not change the transaction snapshot pin.
    conn1.savepoint("sp").expect("savepoint");
    conn1.rollback_to_savepoint("sp").expect("rollback to sp");
    assert_eq!(conn1.transaction_snapshot_id(), Some("snap_v2"));
    let inside_odata = conn1
        .query_semantic_odata("sales.order", "$select=order_no&$filter=id%20eq%201", &[])
        .expect("inside txn OData");
    assert_eq!(inside_odata.get_string(0, 0).as_deref(), Some("NEW-1"));
    // A new connection/transaction sees the newly active v1 snapshot.
    let new_tx = conn2
        .query_semantic_oql("SELECT order_no FROM sales.order ORDER BY id", &[])
        .expect("new txn sees v1");
    assert_eq!(new_tx.get_string(0, 0).as_deref(), Some("OLD-1"));
    conn1.commit().expect("commit");
    assert_eq!(conn1.transaction_snapshot_id(), None);
    let after = conn1
        .query_semantic_oql("SELECT order_no FROM sales.order ORDER BY id", &[])
        .expect("after commit sees v1");
    assert_eq!(after.get_string(0, 0).as_deref(), Some("OLD-1"));

    // Missing pinned snapshot history fails closed inside the transaction.
    let mut conn3 = db.connect().expect("conn3");
    // Switch active back to v2 with no v1 history? Start under v1 then replace
    // provider with v2-only while transaction pinned to v1.
    db.set_semantic_provider(Arc::new(MapProvider::new(v1.clone(), Vec::new())));
    // conn3 starts under v1 (pinned); switch active provider to v2-only, which
    // no longer has v1 history.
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
    assert_eq!(current.get_string(0, 0).as_deref(), Some("NEW-1"));
    let _ = fs::remove_file(&path);
}
