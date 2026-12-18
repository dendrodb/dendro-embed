#![allow(dead_code)]

use std::collections::BTreeMap;
use std::sync::Arc;

use dendro_embed::{SemanticCatalogSnapshot, SemanticProvider};
use dendro_aef::semantic::{
    AggregateDef, AggregateDeletePolicy, BindingDef, BindingFieldDef, BindingScope, EntityDef,
    RecordVersioning, SemanticFieldDef,
};

pub struct MapProvider {
    pub active: Arc<SemanticCatalogSnapshot>,
    pub snapshots: BTreeMap<String, Arc<SemanticCatalogSnapshot>>,
}

impl MapProvider {
    pub fn new(active: SemanticCatalogSnapshot, history: Vec<SemanticCatalogSnapshot>) -> Self {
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

pub fn field(id: &str) -> SemanticFieldDef {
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

pub fn binding_field(column: &str) -> BindingFieldDef {
    BindingFieldDef {
        column: Some(column.into()),
        expr: None,
        json_path: None,
        join: None,
        members: BTreeMap::new(),
    }
}

pub fn snapshot(snapshot_id: &str, content_hash: &str, order_column: &str) -> SemanticCatalogSnapshot {
    snapshot_relation(snapshot_id, content_hash, order_column, "orders")
}

pub fn snapshot_relation(
    snapshot_id: &str,
    content_hash: &str,
    order_column: &str,
    relation: &str,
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
            relation: relation.into(),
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
