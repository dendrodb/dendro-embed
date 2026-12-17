use std::sync::atomic::{AtomicUsize, Ordering};

use dendro_embed::{
    Backend, ColumnMeta, Connection, Database, OutputSink, SqlValue, WireResult,
};

#[test]
fn backend_names_and_dialects() {
    assert_eq!(Backend::Sqlite.name(), "sqlite");
    assert_eq!(Backend::Duckdb.name(), "duckdb");
    assert_eq!(Backend::from_name("DUCKDB"), Some(Backend::Duckdb));
    assert_eq!(Backend::Sqlite.dialect(), dendro_embed::Dialect::Sqlite);
    assert_eq!(Backend::Duckdb.dialect(), dendro_embed::Dialect::Duckdb);
    assert_eq!(Backend::default(), Backend::Duckdb);
}

#[test]
fn sqlite_and_duckdb_memory_crud_query_and_prepared() {
    for backend in [Backend::Sqlite, Backend::Duckdb] {
        let mut conn = Connection::memory(backend).unwrap_or_else(|e| panic!("{backend:?}: {e}"));
        assert_eq!(conn.backend(), backend);
        conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT NOT NULL)")
            .unwrap_or_else(|e| panic!("{backend:?} create: {e}"));
        let affected = conn
            .execute("INSERT INTO t (id, name) VALUES (1, 'one'), (2, 'two')")
            .unwrap();
        assert_eq!(affected, 2);

        let rs = conn
            .query("SELECT id, name FROM t ORDER BY id")
            .unwrap_or_else(|e| panic!("{backend:?} query: {e}"));
        assert_eq!(rs.row_count(), 2);
        assert_eq!(rs.column_count(), 2);
        assert_eq!(rs.column_name(1), "name");
        assert_eq!(rs.get_i64(0, 0), Some(1));
        assert_eq!(rs.get_string(1, 1).as_deref(), Some("two"));
        assert!(!rs.is_null(0, 1));

        let meta = conn
            .prepare("q", "SELECT name FROM t WHERE id = ?")
            .unwrap();
        assert_eq!(meta.result_columns.len(), 1);
        let out = conn
            .execute_prepared("q", &[SqlValue::Int64(2)])
            .unwrap();
        match out {
            dendro_embed::Output::Rows(rows) => {
                assert_eq!(rows.rows, vec![vec![SqlValue::Utf8("two".into())]]);
            }
            other => panic!("expected rows, got {other:?}"),
        }
        conn.close_prepared("q");

        // Transactions commit/rollback.
        conn.begin().unwrap();
        conn.execute("INSERT INTO t (id, name) VALUES (3, 'three')")
            .unwrap();
        assert_eq!(conn.txn_status(), b'T');
        conn.rollback().unwrap();
        eprintln!("{backend:?} after rollback status={} ", conn.txn_status() as char);
        assert_eq!(conn.query("SELECT id FROM t").unwrap().row_count(), 2, "{backend:?}");
        conn.begin().unwrap();
        conn.execute("INSERT INTO t (id, name) VALUES (3, 'three')")
            .unwrap();
        conn.commit().unwrap();
        assert_eq!(conn.query("SELECT id FROM t").unwrap().row_count(), 3);
    }
}

#[test]
fn duckdb_backend_supports_star_modifiers_and_rejects_unsupported_queries() {
    let mut conn = Connection::memory(Backend::Duckdb).unwrap();
    conn.execute("CREATE TABLE t (id INTEGER, name TEXT, age INTEGER)")
        .unwrap();
    conn.execute("INSERT INTO t VALUES (1, 'one', 10)")
        .unwrap();
    let rs = conn
        .query("SELECT * EXCLUDE (age) FROM t")
        .unwrap();
    assert_eq!(rs.column_count(), 2);
    assert_eq!(rs.column_name(1), "name");
    assert!(conn.query("SELECT * FROM t QUALIFY id = 1").unwrap_err().state == "0A000");
    assert!(conn.query("WITH x AS (SELECT 1) SELECT * FROM x").unwrap_err().state == "0A000");
    assert!(conn.query("SELECT 1 UNION SELECT 2").unwrap_err().state == "0A000");
}

struct CountingSink {
    rows: Vec<Vec<SqlValue>>,
    columns: Vec<ColumnMeta>,
    rows_seen: AtomicUsize,
}

impl OutputSink for CountingSink {
    fn command(&mut self, _tag: &str, _affected: u64) -> WireResult<()> {
        Ok(())
    }
    fn begin_rows(&mut self, columns: &[ColumnMeta]) -> WireResult<()> {
        self.columns = columns.to_vec();
        Ok(())
    }
    fn row(&mut self, row: &[SqlValue]) -> WireResult<()> {
        self.rows_seen.fetch_add(1, Ordering::SeqCst);
        self.rows.push(row.to_vec());
        Ok(())
    }
    fn end_rows(&mut self) -> WireResult<()> {
        Ok(())
    }
}

#[test]
fn streaming_sink_receives_rows_for_both_backends() {
    for backend in [Backend::Sqlite, Backend::Duckdb] {
        let mut conn = Connection::memory(backend).unwrap();
        conn.execute("CREATE TABLE s (id INTEGER, v TEXT)").unwrap();
        conn.execute("INSERT INTO s VALUES (1, 'a'), (2, 'b')").unwrap();
        let mut sink = CountingSink {
            rows: Vec::new(),
            columns: Vec::new(),
            rows_seen: AtomicUsize::new(0),
        };
        let count = conn
            .stream("SELECT id, v FROM s ORDER BY id", &mut sink)
            .unwrap();
        assert_eq!(count, 1);
        assert_eq!(sink.columns.len(), 2);
        assert_eq!(sink.rows.len(), 2);
        assert_eq!(sink.rows_seen.load(Ordering::SeqCst), 2);
        assert_eq!(sink.rows[1][1], SqlValue::Utf8("b".into()));
    }
}

#[test]
fn persistent_snapshot_roundtrip_file_and_directory() {
    let base = std::env::temp_dir().join(format!(
        "dendro_embed_test_{}_{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let file = base.join("db.json");
    {
        let mut conn = Connection::open(&file, Backend::Duckdb).unwrap();
        conn.execute("CREATE TABLE p (id INTEGER PRIMARY KEY, v TEXT)")
            .unwrap();
        conn.execute("INSERT INTO p VALUES (1, 'persisted')").unwrap();
        conn.flush().unwrap();
    }
    {
        let mut conn = Connection::open(&file, Backend::Duckdb).unwrap();
        let rs = conn.query("SELECT v FROM p WHERE id = 1").unwrap();
        assert_eq!(rs.get_string(0, 0).as_deref(), Some("persisted"));
    }
    // Directory path stores dendro.snapshot.json inside it.
    let dir = base.join("dir_db");
    std::fs::create_dir_all(&dir).unwrap();
    {
        let db = Database::open(&dir, Backend::Sqlite).unwrap();
        let mut conn = db.connect();
        conn.execute("CREATE TABLE q (id INTEGER)").unwrap();
        conn.execute("INSERT INTO q VALUES (7)").unwrap();
    }
    {
        let mut conn = Connection::open(&dir, Backend::Sqlite).unwrap();
        assert_eq!(
            conn.query("SELECT id FROM q").unwrap().get_i64(0, 0),
            Some(7)
        );
    }
    let _ = std::fs::remove_dir_all(&base);
}

#[test]
fn metadata_snapshot_and_catalog_for_embedded_backends() {
    for backend in [Backend::Sqlite, Backend::Duckdb] {
        let mut conn = Connection::memory(backend).unwrap();
        conn.execute(
            "CREATE TABLE orders (id INTEGER PRIMARY KEY, name TEXT NOT NULL, amount INTEGER DEFAULT 5)",
        )
        .unwrap_or_else(|e| panic!("{backend:?} create: {e}"));
        conn.execute("INSERT INTO orders (id, name) VALUES (1, 'a'), (2, 'b')")
            .unwrap();
        conn.execute("CREATE TABLE u (a INTEGER, b TEXT, UNIQUE(a, b))")
            .unwrap();

        let snapshot = conn.metadata_snapshot();
        assert_eq!(snapshot.dialect, backend.dialect());
        assert_eq!(snapshot.schemas.len(), 1);
        assert_eq!(snapshot.schemas[0].name, "main");
        assert_eq!(snapshot.relations.len(), 2);
        let orders = snapshot
            .relations
            .iter()
            .find(|r| r.relation.name.name == "orders")
            .unwrap();
        assert_eq!(orders.columns.len(), 3);
        assert!(orders.columns[0].primary_key);
        assert_eq!(
            orders.columns[0].data_type,
            dendro_ir::meta::SqlType::Int {
                bits: 64,
                signed: true
            }
        );
        assert_eq!(orders.columns[1].nullable, dendro_ir::meta::Nullable::No);
        assert_eq!(orders.columns[2].default.as_deref(), Some("5"));
        assert_eq!(orders.primary_key(), vec!["id".to_string()]);
        assert_eq!(
            orders.statistics.as_ref().unwrap().row_count,
            Some(2),
            "{backend:?}"
        );
        assert_eq!(
            orders.sources,
            vec![format!("introspect:{}", backend.name())]
        );
        match backend {
            Backend::Sqlite => assert!(matches!(
                orders.relation.dialect,
                Some(dendro_ir::meta::RelationDialectAttrs::Sqlite(_))
            )),
            Backend::Duckdb => assert!(matches!(
                orders.relation.dialect,
                Some(dendro_ir::meta::RelationDialectAttrs::Duckdb(_))
            )),
        }
        assert!(matches!(
            orders.columns[0].dialect,
            Some(dendro_ir::meta::ColumnDialectAttrs::Sqlite(_))
                | Some(dendro_ir::meta::ColumnDialectAttrs::Duckdb(_))
        ));
        let unique = snapshot
            .relations
            .iter()
            .find(|r| r.relation.name.name == "u")
            .unwrap();
        assert!(unique
            .constraints
            .iter()
            .any(|c| matches!(c.kind, dendro_ir::meta::ConstraintKind::Unique)));
        assert_eq!(unique.primary_key(), Vec::<String>::new());

        let catalog = conn.metadata_catalog();
        let def = dendro_embed::MetadataProvider::table_def(
            &catalog,
            &dendro_embed::ObjectName::qualified("main", "orders"),
        )
        .unwrap()
        .unwrap();
        assert_eq!(def.primary_key, vec!["id".to_string()]);
        assert_eq!(def.columns.len(), 3);

        let obs = conn.observability_snapshot();
        let provider: &dyn dendro_embed::ObservabilityProvider = &obs;
        assert!(provider.capabilities().runtime_relation_stats);
        assert_eq!(
            provider.capabilities().server_version.as_deref(),
            Some(format!("dendro-embed-{}", backend.name()).as_str())
        );
        let orders_key = dendro_embed::ObjectName::qualified("main", "orders");
        let relation = provider.relation(&orders_key).unwrap();
        assert_eq!(relation.live_rows, Some(2));
        assert_eq!(relation.estimated_rows, Some(2));
        assert!(!provider.stats_stale(&orders_key, 2, 0.1));
        assert!(provider.stats_stale(&orders_key, 3, 0.1));
    }
}
