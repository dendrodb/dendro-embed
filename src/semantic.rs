//! Semantic provider injection and pinned record version carrier for the
//! embedded runtime.
//!
//! `dendro-embed` stays independent from any concrete semantic storage:
//! callers inject any `dendro_aef::semantic::SemanticProvider` (storage-loaded,
//! in-memory or remote).  Pinned record/aggregate versions use the
//! `dendro_aef::semantic::RecordVersionCarrier` contract backed by a sidecar
//! store persisted in the embedded snapshot; business tables are never
//! altered to carry version columns.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use dendro_ir::channel::Dialect;
use dendro_ir::meta::{MetaError, MetaResult};
use dendro_aef::semantic::{
    PinnedRecordVersion, RecordVersionCarrier, RecordVersioning, ResolvedSemanticRelation,
    SemanticCatalogSnapshot, SemanticProvider,
};
use dendro_ir::wire::{SqlError, WireResult};

/// Sidecar carrier for pinned record/aggregate versions.
///
/// Clones share the same underlying map (used by `Database` and all its
/// connections).  Conflicts on the same `(object_id, record_key)` are rejected
/// unless the pin is exactly identical (idempotent retry).
#[derive(Clone, Debug, Default)]
pub struct PinnedVersionStore {
    inner: Arc<Mutex<BTreeMap<String, BTreeMap<String, PinnedRecordVersion>>>>,
}

impl PinnedVersionStore {
    pub fn new() -> Self {
        Self::default()
    }

    fn lock(
        &self,
    ) -> std::sync::MutexGuard<'_, BTreeMap<String, BTreeMap<String, PinnedRecordVersion>>> {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// All versions sorted by `(object_id, record_key)`.
    pub fn all_versions(&self) -> Vec<PinnedRecordVersion> {
        self.lock()
            .values()
            .flat_map(|records| records.values().cloned())
            .collect()
    }

    /// Replace the carrier contents (used by snapshot restore).  Validation or
    /// duplicate conflicts fail before any change is applied.
    pub fn replace_all(
        &self,
        versions: impl IntoIterator<Item = PinnedRecordVersion>,
    ) -> MetaResult<()> {
        let mut next: BTreeMap<String, BTreeMap<String, PinnedRecordVersion>> = BTreeMap::new();
        for version in versions {
            version.validate()?;
            let records = next.entry(version.object_id.clone()).or_default();
            if let Some(existing) = records.get(&version.record_key) {
                if existing.snapshot_id != version.snapshot_id
                    || existing.content_hash != version.content_hash
                {
                    return Err(MetaError::new(format!(
                        "conflicting pinned versions for `{}` key `{}`",
                        version.object_id, version.record_key
                    )));
                }
                continue;
            }
            records.insert(version.record_key.clone(), version);
        }
        *self.lock() = next;
        Ok(())
    }

    pub fn clear(&self) {
        self.lock().clear();
    }

    pub fn is_empty(&self) -> bool {
        self.lock().is_empty()
    }

    pub fn len(&self) -> usize {
        self.lock().values().map(BTreeMap::len).sum()
    }
}

impl RecordVersionCarrier for PinnedVersionStore {
    fn pin_record(&self, version: &PinnedRecordVersion) -> MetaResult<()> {
        version.validate()?;
        let mut guard = self.lock();
        let records = guard.entry(version.object_id.clone()).or_default();
        if let Some(existing) = records.get(&version.record_key) {
            if existing.snapshot_id == version.snapshot_id
                && existing.content_hash == version.content_hash
            {
                return Ok(());
            }
            return Err(MetaError::new(format!(
                "record `{}` key `{}` is already pinned to snapshot `{}` (cannot silently repin to `{}`)",
                version.object_id,
                version.record_key,
                existing.snapshot_id,
                version.snapshot_id
            )));
        }
        records.insert(version.record_key.clone(), version.clone());
        Ok(())
    }

    fn record_version(
        &self,
        object_id: &str,
        record_key: &str,
    ) -> MetaResult<Option<PinnedRecordVersion>> {
        Ok(self
            .lock()
            .get(object_id)
            .and_then(|records| records.get(record_key))
            .cloned())
    }

    fn record_versions(&self, object_id: &str) -> MetaResult<Vec<PinnedRecordVersion>> {
        Ok(self
            .lock()
            .get(object_id)
            .map(|records| records.values().cloned().collect())
            .unwrap_or_default())
    }

    fn unpin_record(&self, object_id: &str, record_key: &str) -> MetaResult<bool> {
        let mut guard = self.lock();
        let removed = guard
            .get_mut(object_id)
            .and_then(|records| records.remove(record_key))
            .is_some();
        if guard
            .get(object_id)
            .is_some_and(|records| records.is_empty())
        {
            guard.remove(object_id);
        }
        Ok(removed)
    }
}

pub(crate) fn meta_error_to_wire(error: MetaError) -> SqlError {
    SqlError::new("55000", format!("semantic provider: {}", error.message))
}

/// Provider boundary bound to one immutable snapshot (used both for pinned
/// record reads and transaction-fixed semantic snapshots).
pub(crate) struct SnapshotBoundProvider {
    base: Arc<dyn SemanticProvider>,
    bound: Arc<SemanticCatalogSnapshot>,
    policy: Arc<SemanticCatalogSnapshot>,
}

impl std::fmt::Debug for SnapshotBoundProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SnapshotBoundProvider")
            .field("bound_snapshot_id", &self.bound.snapshot_id)
            .field("policy_snapshot_id", &self.policy.snapshot_id)
            .finish()
    }
}

impl SemanticProvider for SnapshotBoundProvider {
    fn epoch(&self) -> u64 {
        self.base.epoch()
    }

    fn active_snapshot(&self) -> MetaResult<Option<Arc<SemanticCatalogSnapshot>>> {
        Ok(Some(self.bound.clone()))
    }

    fn snapshot(
        &self,
        snapshot_id: &str,
    ) -> MetaResult<Option<Arc<SemanticCatalogSnapshot>>> {
        if snapshot_id == self.bound.snapshot_id {
            return Ok(Some(self.bound.clone()));
        }
        if snapshot_id == self.policy.snapshot_id {
            return Ok(Some(self.policy.clone()));
        }
        self.base.snapshot(snapshot_id)
    }

    fn resolve_relation(
        &self,
        name: &str,
        dialect: Dialect,
    ) -> MetaResult<Option<ResolvedSemanticRelation>> {
        self.resolve_relation_in_scope(
            name,
            &dendro_aef::semantic::SemanticScopeContext::new(dialect),
        )
    }

    fn resolve_relation_in_scope(
        &self,
        name: &str,
        scope: &dendro_aef::semantic::SemanticScopeContext,
    ) -> MetaResult<Option<ResolvedSemanticRelation>> {
        if self.bound.snapshot_id == self.policy.snapshot_id {
            self.bound.resolve_relation_in_scope(name, scope)
        } else {
            self.bound
                .resolve_relation_in_scope_with_policy_snapshot(name, scope, &self.policy)
        }
    }
}

/// Build a provider view for a pinned record: structure/binding from the
/// write-time snapshot, policies always from the current active snapshot.
pub(crate) fn pinned_provider_for_version(
    base: Option<Arc<dyn SemanticProvider>>,
    version: &PinnedRecordVersion,
) -> WireResult<Arc<dyn SemanticProvider>> {
    version
        .validate()
        .map_err(|error| SqlError::new("55000", format!("invalid pinned record version: {}", error.message)))?;
    let base = base.ok_or_else(|| {
        SqlError::new(
            "55000",
            "pinned semantic query requires an injected SemanticProvider",
        )
    })?;
    let pinned = base
        .snapshot(&version.snapshot_id)
        .map_err(meta_error_to_wire)?
        .ok_or_else(|| {
            SqlError::new(
                "55000",
                format!(
                    "pinned snapshot `{}` is not available from the semantic provider",
                    version.snapshot_id
                ),
            )
        })?;
    if pinned.content_hash != version.content_hash {
        return Err(SqlError::new(
            "55000",
            format!(
                "pinned snapshot `{}` content hash mismatch: expected `{}`, got `{}`",
                version.snapshot_id, version.content_hash, pinned.content_hash
            ),
        ));
    }
    if pinned.record_versioning(&version.object_id) != Some(RecordVersioning::Pinned) {
        return Err(SqlError::new(
            "55000",
            format!(
                "object `{}` in pinned snapshot `{}` is not declared versioning: pinned",
                version.object_id, version.snapshot_id
            ),
        ));
    }
    let active = base
        .active_snapshot()
        .map_err(meta_error_to_wire)?
        .ok_or_else(|| {
            SqlError::new(
                "55000",
                "active semantic snapshot is unavailable for current-policy evaluation",
            )
        })?;
    Ok(Arc::new(SnapshotBoundProvider {
        base,
        bound: pinned,
        policy: active,
    }))
}

/// Build a provider view fixed to the transaction-start active snapshot.
pub(crate) fn transaction_provider_for_snapshot(
    base: Arc<dyn SemanticProvider>,
    snapshot_id: &str,
) -> WireResult<Arc<dyn SemanticProvider>> {
    let snapshot = base
        .snapshot(snapshot_id)
        .map_err(meta_error_to_wire)?
        .ok_or_else(|| {
            SqlError::new(
                "55000",
                format!(
                    "transaction semantic snapshot `{snapshot_id}` is no longer available"
                ),
            )
        })?;
    Ok(Arc::new(SnapshotBoundProvider {
        base,
        bound: snapshot.clone(),
        policy: snapshot,
    }))
}

/// Pin a fresh record/aggregate instance to the provider's active snapshot.
pub(crate) fn pin_current_snapshot(
    provider: Option<Arc<dyn SemanticProvider>>,
    store: &PinnedVersionStore,
    object_id: &str,
    record_key: &str,
) -> WireResult<PinnedRecordVersion> {
    let provider = provider.ok_or_else(|| {
        SqlError::new(
            "55000",
            "pinning a record requires an injected SemanticProvider",
        )
    })?;
    let snapshot = provider
        .active_snapshot()
        .map_err(meta_error_to_wire)?
        .ok_or_else(|| SqlError::new("55000", "semantic provider has no active snapshot"))?;
    let versioning = snapshot.record_versioning(object_id).ok_or_else(|| {
        SqlError::new(
            "42704",
            format!("semantic object `{object_id}` does not exist in the active snapshot"),
        )
    })?;
    if versioning != RecordVersioning::Pinned {
        return Err(SqlError::new(
            "55000",
            format!("semantic object `{object_id}` is not declared versioning: pinned"),
        ));
    }
    let version = PinnedRecordVersion::new(
        object_id,
        record_key,
        snapshot.snapshot_id.clone(),
        snapshot.content_hash.clone(),
    );
    store
        .pin_record(&version)
        .map_err(|error| SqlError::new("55000", format!("pin record version: {}", error.message)))?;
    Ok(version)
}
