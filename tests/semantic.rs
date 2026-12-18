//! Engine-side SemanticProvider injection and pinned record/aggregate version
//! carrier integration for `dendro-embed`.

use std::collections::BTreeMap;
use std::fs;
use std::sync::Arc;

use dendro_embed::{
    Backend, Connection, Database, PinnedRecordVersion, RecordVersionCarrier, RecordVersioning,
    SemanticCatalogSnapshot, SemanticProvider,
};
use dendro_aef::semantic::{
    AggregateDef, BindingDef, BindingFieldDef, BindingScope, EntityDef, PolicyDef, PolicyEffect,
    SemanticExpr, SemanticFieldDef,
};
use dendro_aef::semantic::AggregateDeletePolicy;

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

fn row_policy(id: &str) -> PolicyDef {
    PolicyDef {
        id: id.into(),
        resource: "entity:sales.order".into(),
        fields: Vec::new(),
        actions: vec!["read".into()],
        effect: PolicyEffect::Allow,
        roles: Vec::new(),
        condition: Some(SemanticExpr(serde_json::json!({
            "op": "eq",
            "args": [
                { "op": "field", "ref": "entity:sales.order#tenant_id" },
                { "op": "literal", "value": 42 }
            ]
        }))),
        mask: None,
        lane: None,
        extension_id: None,
        provenance: Vec::new(),
    }
}

fn snapshot(
    snapshot_id: &str,
    content_hash: &str,
    versioning: RecordVersioning,
    order_column: &str,
    tenant_column: &str,
    policy: Option<PolicyDef>,
) -> SemanticCatalogSnapshot {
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
            versioning,
            extensible: Default::default(),
            keys: Vec::new(),
            fields: vec![field("id"), field("order_no"), field("tenant_id")],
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
        "any.sales_order".into(),
        BindingDef {
            id: "any.sales_order".into(),
            target: "entity:sales.order".into(),
            scope: BindingScope::default(),
            relation: "orders".into(),
            joins: BTreeMap::new(),
            fields: BTreeMap::from([
                ("id".into(), binding_field("id")),
                ("order_no".into(), binding_field(order_column)),
                ("tenant_id".into(), binding_field(tenant_column)),
            ]),
            field_groups: Vec::new(),
            write: None,
            annotations: BTreeMap::new(),
            provenance: Vec::new(),
        },
    );
    if let Some(policy) = policy {
        snapshot.policies.insert(policy.id.clone(), policy);
    }
    snapshot
}

fn setup_orders(conn: &mut Connection) {
    conn.execute(
        "CREATE TABLE orders (id INTEGER PRIMARY KEY, order_number_old TEXT, order_number_new TEXT, tenant_old INTEGER, tenant_new INTEGER)",
    )
    .unwrap();
    conn.execute(
        "INSERT INTO orders (id, order_number_old, order_number_new, tenant_old, tenant_new) VALUES (1, 'OLD-1', 'NEW-1', 42, 99), (2, 'OLD-2', 'NEW-2', 99, 42)",
    )
    .unwrap();
}

#[test]
fn injected_semantic_provider_resolves_logical_entity_and_physical_wins() {
    let latest = snapshot(
        "snap_latest",
        "hash_latest",
        RecordVersioning::Latest,
        "order_number_old",
        "tenant_old",
        None,
    );
    let provider = Arc::new(MapProvider::new(latest, Vec::new()));
    let db = Database::memory(Backend::Sqlite).unwrap();
    let mut conn = db.connect();
    setup_orders(&mut conn);

    // Provider injected on the database after connect is visible to sessions.
    db.set_semantic_provider(provider.clone());
    assert!(conn.semantic_provider().is_some());
    let rewritten = conn
        .semantic_rewrite_sql("SELECT order_no FROM sales_order")
        .expect("semantic rewrite");
    assert!(rewritten.contains("order_number_old"), "{rewritten}");
    assert!(rewritten.contains("FROM orders"), "{rewritten}");

    let rs = conn
        .query("SELECT order_no FROM sales_order ORDER BY id")
        .expect("semantic query resolves logical entity");
    assert_eq!(rs.column_name(0), "order_no");
    assert_eq!(rs.row_count(), 2);
    assert_eq!(rs.get_string(0, 0).as_deref(), Some("OLD-1"));

    // Physical table with same logical name wins over semantic entity.
    conn.execute("CREATE TABLE sales_order (id INTEGER PRIMARY KEY, order_no TEXT)")
        .unwrap();
    conn.execute("INSERT INTO sales_order VALUES (9, 'PHYSICAL')")
        .unwrap();
    let rs = conn
        .query("SELECT order_no FROM sales_order")
        .expect("physical-first query");
    assert_eq!(rs.get_string(0, 0).as_deref(), Some("PHYSICAL"));
    assert_eq!(
        conn.semantic_rewrite_sql("SELECT order_no FROM sales_order")
            .unwrap(),
        "SELECT order_no FROM sales_order"
    );

    // Connection override can replace the database default provider.
    let old_provider = Arc::new(MapProvider::new(
        snapshot(
            "snap_conn",
            "hash_conn",
            RecordVersioning::Latest,
            "order_number_new",
            "tenant_new",
            None,
        ),
        Vec::new(),
    ));
    conn.set_semantic_provider(old_provider);
    conn.execute("DROP TABLE sales_order").unwrap();
    let rs = conn.query("SELECT order_no FROM sales_order").unwrap();
    assert_eq!(rs.get_string(0, 0).as_deref(), Some("NEW-1"));
    conn.clear_semantic_provider();
    let rs = conn.query("SELECT order_no FROM sales_order").unwrap();
    assert_eq!(rs.get_string(0, 0).as_deref(), Some("OLD-1"));

    // Clearing the database default makes logical reference undefined again.
    db.clear_semantic_provider();
    let err = conn
        .query("SELECT order_no FROM sales_order")
        .expect_err("no provider means no semantic resolution");
    assert_eq!(err.state, "42P01");

    // Latest entities cannot be pinned.
    db.set_semantic_provider(provider);
    let err = conn
        .pin_current_snapshot("entity:sales.order", "id=1")
        .expect_err("latest entity must not be pinned");
    assert_eq!(err.state, "55000");
}

#[test]
fn pinned_carrier_uses_historical_binding_and_current_policy() {
    let v1 = snapshot(
        "snap_v1",
        "hash_v1",
        RecordVersioning::Pinned,
        "order_number_old",
        "tenant_old",
        None,
    );
    let mut legacy_policy_snapshot = v1.clone();
    legacy_policy_snapshot.policies.insert(
        "legacy.allow_all".into(),
        PolicyDef {
            id: "legacy.allow_all".into(),
            resource: "entity:sales.order".into(),
            fields: Vec::new(),
            actions: vec!["read".into()],
            effect: PolicyEffect::Allow,
            roles: Vec::new(),
            condition: None,
            mask: None,
            lane: None,
            extension_id: None,
            provenance: Vec::new(),
        },
    );
    let v2 = snapshot(
        "snap_v2",
        "hash_v2",
        RecordVersioning::Pinned,
        "order_number_new",
        "tenant_new",
        Some(row_policy("current.tenant_filter")),
    );

    let provider = Arc::new(MapProvider::new(v2.clone(), vec![legacy_policy_snapshot.clone()]));
    let db = Database::memory(Backend::Sqlite).unwrap();
    db.set_semantic_provider(provider.clone());
    let mut conn = db.connect();
    setup_orders(&mut conn);

    // Active latest-style query uses v2 binding + current policy on tenant_new.
    let active = conn
        .query("SELECT order_no FROM sales_order ORDER BY id")
        .expect("active query");
    assert_eq!(active.row_count(), 1);
    assert_eq!(active.get_string(0, 0).as_deref(), Some("NEW-2"));

    // Explicit pin to historical v1 snapshot resolves v1 binding; policy is
    // still the active v2 policy, mapped through v1 binding (tenant_old=42).
    let historical = PinnedRecordVersion::new(
        "entity:sales.order",
        "id=1",
        "snap_v1",
        "hash_v1",
    );
    conn.pinned_versions()
        .pin_record(&historical)
        .expect("pin historical version");
    let pinned = conn
        .query_pinned("entity:sales.order", "id=1", "SELECT order_no FROM sales_order ORDER BY id")
        .expect("pinned query");
    assert_eq!(pinned.row_count(), 1);
    assert_eq!(pinned.get_string(0, 0).as_deref(), Some("OLD-1"));
    assert_eq!(pinned.column_name(0), "order_no");

    // Pinned carrier conflict is rejected; missing pin fails closed.
    let conflicting = PinnedRecordVersion::new(
        "entity:sales.order",
        "id=1",
        "snap_v2",
        "hash_v2",
    );
    assert!(conn
        .pinned_versions()
        .pin_record(&conflicting)
        .is_err());
    let err = conn
        .query_pinned("entity:sales.order", "missing", "SELECT order_no FROM sales_order")
        .expect_err("missing pin fails closed");
    assert_eq!(err.state, "42704");

    // Aggregate instance pin uses the root entity's pinned version policy and
    // the current active snapshot.
    let agg_pin = conn
        .pin_current_snapshot("aggregate:sales.order", "root=1")
        .expect("pin aggregate");
    assert_eq!(agg_pin.snapshot_id, "snap_v2");
    let agg_rows = conn
        .query_pinned("aggregate:sales.order", "root=1", "SELECT order_no FROM sales_order ORDER BY id")
        .expect("aggregate pinned query");
    assert_eq!(agg_rows.get_string(0, 0).as_deref(), Some("NEW-2"));

    // Wrong hash and missing historical snapshot fail closed.
    let mut bad = historical.clone();
    bad.record_key = "id=2".into();
    bad.content_hash = "wrong".into();
    conn.pinned_versions().pin_record(&bad).expect("pin bad hash");
    let err = conn
        .query_pinned("entity:sales.order", "id=2", "SELECT order_no FROM sales_order")
        .expect_err("wrong hash fails closed");
    assert_eq!(err.state, "55000");
    let mut missing = historical;
    missing.record_key = "id=3".into();
    missing.snapshot_id = "snap_missing".into();
    conn.pinned_versions().pin_record(&missing).expect("pin missing snapshot");
    let err = conn
        .query_pinned("entity:sales.order", "id=3", "SELECT order_no FROM sales_order")
        .expect_err("missing snapshot fails closed");
    assert_eq!(err.state, "55000");
}

#[test]
fn pinned_carrier_persists_and_transaction_fixes_semantic_snapshot() {
    let path = std::env::temp_dir().join(format!(
        "dendro_embed_semantic_{}_{}.json",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let v1 = snapshot(
        "snap_v1",
        "hash_v1",
        RecordVersioning::Pinned,
        "order_number_old",
        "tenant_old",
        Some(row_policy("current.tenant_filter")),
    );
    let v2 = snapshot(
        "snap_v2",
        "hash_v2",
        RecordVersioning::Pinned,
        "order_number_new",
        "tenant_new",
        Some(row_policy("current.tenant_filter")),
    );
    let provider = Arc::new(MapProvider::new(v2.clone(), vec![v1.clone()]));
    {
        let mut conn = Connection::open(&path, Backend::Sqlite).unwrap();
        conn.set_semantic_provider(provider.clone());
        setup_orders(&mut conn);
        let version = conn
            .pin_current_snapshot("entity:sales.order", "id=1")
            .expect("pin current snapshot");
        assert_eq!(version.snapshot_id, "snap_v2");
        conn.flush().unwrap();
    }
    {
        let mut conn = Connection::open(&path, Backend::Sqlite).unwrap();
        conn.set_semantic_provider(provider.clone());
        let version = conn
            .record_version("entity:sales.order", "id=1")
            .unwrap()
            .expect("pinned carrier persisted in sidecar snapshot");
        assert_eq!(version.snapshot_id, "snap_v2");
        assert_eq!(version.content_hash, "hash_v2");
        let rows = conn
            .query_pinned("entity:sales.order", "id=1", "SELECT order_no FROM sales_order ORDER BY id")
            .unwrap();
        assert_eq!(rows.get_string(0, 0).as_deref(), Some("NEW-2"));
        assert!(conn.unpin_record("entity:sales.order", "id=1").unwrap());
        assert!(conn.record_version("entity:sales.order", "id=1").unwrap().is_none());
    }

    // Transaction resolves semantics against its start snapshot even if the
    // active provider changes mid-transaction.
    let db = Database::memory(Backend::Sqlite).unwrap();
    db.set_semantic_provider(provider.clone());
    let mut conn = db.connect();
    setup_orders(&mut conn);
    conn.begin().unwrap();
    let before = conn.query("SELECT order_no FROM sales_order ORDER BY id").unwrap();
    assert_eq!(before.get_string(0, 0).as_deref(), Some("NEW-2"));

    // New active snapshot v1, but history retains v2 so the running
    // transaction can keep its fixed start snapshot.
    let switched = Arc::new(MapProvider::new(v1.clone(), vec![v2.clone()]));
    db.set_semantic_provider(switched);
    let inside = conn.query("SELECT order_no FROM sales_order ORDER BY id").unwrap();
    assert_eq!(inside.get_string(0, 0).as_deref(), Some("NEW-2"));
    conn.commit().unwrap();
    let after = conn.query("SELECT order_no FROM sales_order ORDER BY id").unwrap();
    assert_eq!(after.get_string(0, 0).as_deref(), Some("OLD-1"));

    let _ = fs::remove_file(&path);
}

#[test]
fn semantic_provider_injection_works_for_both_embedded_backends() {
    for backend in [Backend::Sqlite, Backend::Duckdb] {
        let latest = snapshot(
            "snap_backend",
            "hash_backend",
            RecordVersioning::Latest,
            "order_number_old",
            "tenant_old",
            None,
        );
        let provider = Arc::new(MapProvider::new(latest, Vec::new()));
        let mut conn = Connection::memory(backend).unwrap();
        conn.set_semantic_provider(provider);
        setup_orders(&mut conn);
        let rows = conn
            .query("SELECT order_no FROM sales_order ORDER BY id")
            .unwrap_or_else(|error| panic!("{backend:?}: {error}"));
        assert_eq!(rows.row_count(), 2, "{backend:?}");
        assert_eq!(rows.column_name(0), "order_no", "{backend:?}");
        assert_eq!(rows.get_string(0, 0).as_deref(), Some("OLD-1"), "{backend:?}");
        assert_eq!(rows.get_string(1, 0).as_deref(), Some("OLD-2"), "{backend:?}");
    }
}

fn two_entity_cost_snapshot() -> SemanticCatalogSnapshot {
    let entity = |id: &str, fields: Vec<SemanticFieldDef>| EntityDef {
        id: id.into(),
        label: None,
        labels: BTreeMap::new(),
        versioning: RecordVersioning::Latest,
        extensible: Default::default(),
        keys: Vec::new(),
        fields,
        constraints: Vec::new(),
        provenance: Vec::new(),
    };
    let binding = |id: &str, target: &str, relation: &str, fields: &[(&str, &str)]| BindingDef {
        id: id.into(),
        target: target.into(),
        scope: BindingScope::default(),
        relation: relation.into(),
        joins: BTreeMap::new(),
        fields: fields
            .iter()
            .map(|(field, column)| ((*field).to_string(), binding_field(column)))
            .collect(),
        field_groups: Vec::new(),
        write: None,
        annotations: BTreeMap::new(),
        provenance: Vec::new(),
    };
    let mut snapshot = SemanticCatalogSnapshot::default();
    snapshot.scope = "default".into();
    snapshot.snapshot_id = "snap_cost".into();
    snapshot.content_hash = "hash_cost".into();
    snapshot.entities.insert(
        "sales.big".into(),
        entity(
            "sales.big",
            vec![field("id"), {
                let mut f = field("small_id");
                f.type_name = "integer".into();
                f
            }],
        ),
    );
    snapshot.entities.insert(
        "sales.small".into(),
        entity("sales.small", vec![field("id"), field("name")]),
    );
    snapshot.bindings.insert(
        "b.big".into(),
        binding(
            "b.big",
            "entity:sales.big",
            "big_orders",
            &[("id", "id"), ("small_id", "small_id")],
        ),
    );
    snapshot.bindings.insert(
        "b.small".into(),
        binding(
            "b.small",
            "entity:sales.small",
            "small_orders",
            &[("id", "id"), ("name", "name")],
        ),
    );
    snapshot
}

#[test]
fn embed_observability_stats_drive_entity_join_cost_rewrite() {
    for backend in [Backend::Sqlite, Backend::Duckdb] {
        let provider = Arc::new(MapProvider::new(two_entity_cost_snapshot(), Vec::new()));
        let db = Database::memory(backend).unwrap();
        db.set_semantic_provider(provider);
        let mut conn = db.connect();
        conn.execute("CREATE TABLE big_orders (id INTEGER PRIMARY KEY, small_id INTEGER)")
            .unwrap();
        conn.execute("CREATE TABLE small_orders (id INTEGER PRIMARY KEY, name TEXT)")
            .unwrap();
        conn.execute("INSERT INTO small_orders VALUES (1, 'one')")
            .unwrap();
        conn.execute(
            "INSERT INTO big_orders VALUES (1, 1), (2, 1), (3, 1)",
        )
        .unwrap();

        let sql = "SELECT sales_big.id, sales_small.id FROM sales_big JOIN sales_small ON sales_big.small_id = sales_small.id ORDER BY sales_big.id";
        let rewritten = conn
            .semantic_rewrite_sql(sql)
            .unwrap_or_else(|error| panic!("{backend:?} rewrite: {error}"));
        let small_pos = rewritten
            .find("small_orders")
            .expect("small relation emitted");
        let big_pos = rewritten.find("big_orders").expect("big relation emitted");
        assert!(
            small_pos < big_pos,
            "{backend:?}: embedded observability stats should swap smaller entity left: {rewritten}"
        );

        let rows = conn
            .query(sql)
            .unwrap_or_else(|error| panic!("{backend:?} query: {error}"));
        assert_eq!(rows.row_count(), 3, "{backend:?}");
        assert_eq!(rows.column_count(), 2, "{backend:?}");
        assert_eq!(rows.get_i64(0, 0), Some(1), "{backend:?}");
        assert_eq!(rows.get_i64(2, 0), Some(3), "{backend:?}");
    }
}
