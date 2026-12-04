use std::collections::{BTreeMap, BTreeSet};

use rtdb_format::db_log::{ObjectId, ObjectKind, Pin, Record};
use rtdb_types::{Anomaly, Result};
use uuid::Uuid;

use crate::{ObjectKey, ObjectStore, objects::require_kind};

/// The retained storage closure captured by the current writer or leader: the catalog objects under the retained `RootPublish` roots, the objects named by retained `Tx` records, and held objects.
/// Catalog objects are named by the catalog, not by an `ObjectId`, so the caller walks the pages under each retained root and passes their keys in.
pub struct Reachability {
    database: Uuid,
    epoch: u64,
    objects: BTreeSet<ObjectId>,
    catalog: BTreeSet<ObjectKey>,
    rewrite_files: bool,
}

impl Reachability {
    /// Build from already resolved roots.
    pub fn from_roots(
        database: Uuid,
        epoch: u64,
        objects: impl IntoIterator<Item = ObjectId>,
    ) -> Result<Self> {
        let mut reachable = Self {
            database,
            epoch,
            objects: BTreeSet::new(),
            catalog: BTreeSet::new(),
            rewrite_files: false,
        };
        for id in objects {
            reachable.rewrite_files |= id.kind == ObjectKind::File;
            reachable.include(id)?;
        }
        Ok(reachable)
    }

    /// Resolve the records retained from the floor through a committed head after sealing.
    /// `catalog` holds the keys of every page and file under the retained `RootPublish` roots; `held` the objects a hold keeps from before the floor.
    pub fn from_records(
        database: Uuid,
        epoch: u64,
        retained: &[Record],
        catalog: impl IntoIterator<Item = ObjectKey>,
        held: impl IntoIterator<Item = ObjectId>,
    ) -> Result<Self> {
        let mut reachable = Self::from_roots(database, epoch, held)?;
        reachable.catalog.extend(catalog);
        let mut pins = BTreeMap::new();
        for record in retained {
            match record {
                Record::Tx { objects, .. } => {
                    for &id in objects {
                        require_kind(id, ObjectKind::File)?;
                        reachable.include(id)?;
                        reachable.rewrite_files = true;
                    }
                }
                // Export pins are retired with whole-database checkpoints; a pin still in the suffix keeps its object, and no edges below it.
                Record::Pin(pin) => {
                    if pins.insert(pin.id, pin.clone()).is_some() {
                        return Err(Anomaly::fault("rtdb.store/duplicate-pin", format!("Pin {} is already held", pin.id)));
                    }
                }
                Record::Unpin { id } => {
                    pins.remove(id);
                }
                _ => {}
            }
        }
        for Pin { manifest, .. } in pins.into_values() {
            reachable.include(manifest)?;
        }
        Ok(reachable)
    }

    pub fn contains(&self, id: ObjectId) -> bool {
        self.objects.contains(&id)
    }

    pub fn contains_key(&self, key: &ObjectKey) -> bool {
        self.catalog.contains(key)
            || key.as_str().parse::<ObjectId>().is_ok_and(|id| self.contains(id))
    }

    pub fn contains_files(&self) -> bool {
        self.files().next().is_some()
    }

    pub fn files(&self) -> impl Iterator<Item = ObjectId> + '_ {
        self.objects.iter().copied().filter(|id| id.kind == ObjectKind::File)
    }

    pub fn requires_file_rewrite(&self) -> bool {
        self.rewrite_files
    }

    /// Check the full object closure of a proposed publication against the writer's current view.
    /// Current-epoch entries must come from this writer's allocator and have completed upload.
    pub fn validate_publication(&self, objects: impl IntoIterator<Item = ObjectId>) -> Result<()> {
        for id in objects {
            self.validate_scope(id)?;
            if id.epoch < self.epoch && !self.contains(id) {
                return Err(Anomaly::incorrect(
                    "rtdb.store/unreachable-publication",
                    format!("Publication would reintroduce unreachable object {id}"),
                ));
            }
        }
        Ok(())
    }

    /// Plan against an inventory of canonical keys. Incomplete inventory defers orphan cleanup.
    /// Only writer objects of earlier epochs are candidates: catalog objects leave through `Removed`.
    pub fn plan_gc<'a>(&self, listed: impl IntoIterator<Item = &'a ObjectKey>) -> GcPlan {
        let keys: BTreeSet<_> = listed
            .into_iter()
            .filter(|key| !self.catalog.contains(*key))
            .filter_map(|key| {
                let id = key.as_str().parse::<ObjectId>().ok()?;
                (id.database == self.database && id.epoch < self.epoch && !self.contains(id))
                    .then(|| key.clone())
            })
            .collect();
        GcPlan {
            keys: keys.into_iter().collect(),
        }
    }

    fn include(&mut self, id: ObjectId) -> Result<()> {
        self.validate_scope(id)?;
        self.objects.insert(id);
        Ok(())
    }

    fn validate_scope(&self, id: ObjectId) -> Result<()> {
        if id.database != self.database || id.epoch > self.epoch {
            return Err(Anomaly::fault(
                "rtdb.store/reachability-scope",
                format!("Object {id} is outside the collector scope"),
            ));
        }
        Ok(())
    }
}

/// Idempotent exact-key deletes that may complete after writer handoff.
/// Publication after planning must obey `Reachability::validate_publication`.
pub struct GcPlan {
    keys: Vec<ObjectKey>,
}

impl GcPlan {
    pub fn keys(&self) -> &[ObjectKey] {
        &self.keys
    }

    pub async fn execute(&self, store: &dyn ObjectStore) -> Result<usize> {
        let mut settled = 0;
        for key in &self.keys {
            match rtdb_storage::reclaim::of(store).reclaim_unreachable_object(key).await {
                Ok(true) => settled += 1,
                Ok(false) => {}
                Err(error) => return Err(error.into()),
            }
        }
        Ok(settled)
    }
}

#[cfg(test)]
mod tests;
