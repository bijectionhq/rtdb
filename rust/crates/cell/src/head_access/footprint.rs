use rtdb_unit_store::unit_store::UnitStore;
use std::collections::BTreeSet;

use futures::StreamExt;
use logkeeper_contract::{Lsn, RootBasis};
use rtdb_fold_persisted::{catalog, durable_roots::{self, ColdImage, ColdRoot}};
use rtdb_blob::{error::Error as StoreError};
use rtdb_store::ObjectRead;

use super::*;

const MAX_INVENTORY_OBJECTS: usize = 128;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FootprintUnknown {
    WriterQuarantined,
    Awake,
    InventoryUnavailable,
    HeadChanged,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FootprintBound {
    Exact(u64),
    Lower(u64),
    Unknown(FootprintUnknown),
}

pub struct RetainedFootprint {
    pub head_version: u64,
    pub position: u64,
    pub time_micros: Option<i64>,
    pub order_time: Option<rtdb_value::order_time::OrderTime>,
    pub restorable_floor: RestorableFloor,
    pub bytes: FootprintBound,
}

/// Read-only access to the durable objects a head names, and the way to a writer on another node that can mark the time.
pub struct FootprintInventory(pub(super) DatabaseOpener, pub(super) Option<Arc<dyn super::IdleBeacon>>);

impl FootprintInventory {
    pub fn new(opener: DatabaseOpener) -> Self { Self(opener, None) }

    pub fn with_idle_beacon(self, beacon: Arc<dyn super::IdleBeacon>) -> Self { Self(self.0, Some(beacon)) }

    async fn measure(&self, database: Uuid, image: &ColdImage) -> Result<Option<FootprintBound>> {
        let store = self.0.store();
        let cold = image.decode()?;
        let (root_position, catalog) = match &cold {
            ColdRoot::Root(root) => {
                let catalog = catalog::root_ref(database, root.root_publish.through, root.root_publish.root);
                (image.through, Some(catalog))
            }
            ColdRoot::Fork(fork) => (Lsn(0), Some(fork.catalog_root())),
            ColdRoot::Imported(imported) => (Lsn(0), Some(imported.catalog_root())),
            ColdRoot::Empty { .. } => (Lsn(0), None),
        };
        let mut bytes = root_bytes(store.as_ref(), database, root_position, image).await?;
        if matches!((&cold, &image.basis, image.through), (ColdRoot::Empty { lost: None, .. }, RootBasis::Empty, Lsn(0))) {
            return Ok(bytes.map(FootprintBound::Exact));
        }
        if let Some(catalog) = catalog {
            let Ok(names) = self.0.object_names(database).await else { return Ok(bytes.map(FootprintBound::Lower)); };
            let cache = self.0.page_cache();
            let keys = catalog::reachable_index_pages(catalog, store.clone(), names.clone(), cache.clone(), self.0.head_codec());
            let mut keys = std::pin::pin!(keys);
            let mut seen = BTreeSet::new();
            while let Some(key) = keys.next().await {
                let Ok(key) = key else { return Ok(bytes.map(FootprintBound::Lower)); };
                if !seen.insert(key.clone()) { continue; }
                match self.0.units().physical_size(&key).await {
                    Ok(size) => bytes = Some(bytes.unwrap_or_default().saturating_add(size)),
                    Err(_) => return Ok(bytes.map(FootprintBound::Lower)),
                }
                if seen.len() == MAX_INVENTORY_OBJECTS { return Ok(bytes.map(FootprintBound::Lower)); }
            }
            let files = catalog::BoundedCatalog::reachable_files(catalog, store.clone(), names, cache.clone(), self.0.head_codec());
            let mut files = std::pin::pin!(files);
            while let Some(file) = files.next().await {
                let Ok(file) = file else { return Ok(bytes.map(FootprintBound::Lower)); };
                for name in file.object_names() {
                    let key = rtdb_blob::key::ObjectKey::new(rtdb_value::object::published_object_key(name)?)?;
                    if !seen.insert(key.clone()) { continue; }
                    if let Ok(size) = self.0.units().physical_size(&key).await {
                        bytes = Some(bytes.unwrap_or_default().saturating_add(size));
                    }
                    if seen.len() == MAX_INVENTORY_OBJECTS { return Ok(bytes.map(FootprintBound::Lower)); }
                }
            }
        }
        Ok(bytes.map(FootprintBound::Lower))
    }
}

/// The size of the root object at `position` that holds exactly `image`, whichever writer published it.
async fn root_bytes(store: &UnitStore, database: Uuid, position: Lsn, image: &ColdImage) -> Result<Option<u64>> {
    let expected = image.stored_bytes(database)?;
    for key in durable_roots::object_keys_at(store, database, position).await? {
        let size = match store.head_fresh(&key).await {
            Ok(object) => object.size,
            Err(StoreError::MissingObject(_)) => continue,
            Err(error) => return Err(error.into()),
        };
        if size != expected.len() as u64 { continue; }
        match store.read_object(&key, ObjectRead::FreshExact(expected.len())).await {
            Ok(stored) if stored == expected => return Ok(Some(size)),
            Ok(_) | Err(StoreError::MissingObject(_)) => continue,
            Err(error) => return Err(error.into()),
        }
    }
    Ok(None)
}

impl HeadAccess {
    /// Reads the admission floor and durable collection bound from the same head.
    pub async fn retained_floor(&self, pool: &str, database: AdmittedDatabase) -> Result<rtdb_log::restorable_floor::RetainedHistory> {
        let database = database.uuid();
        let here = Pool::new(pool);
        let log = self.logs.of(&here).await?.database(database);
        let observed = log.observe_head().await.map_err(keeper_refusal)?;
        self.ended_or_moved(&here, Db(database), &observed.head).await?;
        log.check_head(&observed.head.value).map_err(keeper_refusal)?;
        rtdb_log::restorable_floor::RetainedHistory::from_head(&observed.head).map_err(keeper_refusal)
    }

    /// Where `database` is bound in the cell, with the route generation that placed it there, for a capability's
    /// footprint and census reads: a chain names no pool, so the caller compares the route's pool with its own. A caller
    /// whom `audience` does not admit hears of no database. One whose grant does not cover the route's pool and
    /// the birth key (`covers`) is `Unauthorized`, whatever state the database is in.
    pub async fn footprint_binding(
        &self, database: Uuid, audience: FootprintAudience<'_>, covers: impl FnOnce(&Pool, &[u8]) -> Result<bool>,
    ) -> Result<std::result::Result<(Binding, rtdb_cell_records::records::RouteGeneration), BindingRefusal>> {
        let admits = |access: &AttachmentAccess| audience.admits(access);
        let told = head_evidence::binding_for(self.registers.directory(), &self.cell, Db(database), admits, |_| Ok(true), covers).await?;
        Ok(self.judged(Db(database), told).await?.map(|binding| {
            let generation = binding.route_generation;
            (Binding::admitted(binding), generation)
        }))
    }

    pub async fn retained_footprint(
        &self, pool: &str, database: AdmittedDatabase, inventory: Option<&FootprintInventory>,
    ) -> Result<RetainedFootprint> {
        use FootprintUnknown::*;

        let database = database.uuid();
        let db = Db(database);
        let here = Pool::new(pool);
        let pool = self.logs.of(&here).await?;
        let log = pool.database(database);
        let quarantine = self.registers.control_records();
        let quarantined = || async {
            Ok::<_, Anomaly>(quarantine.quarantine(&self.cell, db).await?.is_some_and(|record| record.active()))
        };
        let observed = head_evidence::observe(&pool, db).await?;
        let head = &observed.head;
        self.ended_or_moved(&here, db, &head).await?;
        let floor = super::floors::own_floor(&observed, &log)?;
        let bytes = if quarantined().await? {
            FootprintBound::Unknown(WriterQuarantined)
        } else if let Some(image) = ColdImage::of_cold_head(&head.value) {
            let measured = match inventory {
                Some(inventory) => inventory.measure(database, &image).await.ok().flatten(),
                None => None,
            };
            if quarantined().await? {
                FootprintBound::Unknown(WriterQuarantined)
            } else if log.observe_head().await.map_err(keeper_refusal)?.head.version != head.version {
                FootprintBound::Unknown(HeadChanged)
            } else {
                measured.unwrap_or(FootprintBound::Unknown(InventoryUnavailable))
            }
        } else {
            FootprintBound::Unknown(Awake)
        };
        Ok(RetainedFootprint {
            head_version: head.version.0, position: head.value.recorded().0,
            time_micros: observed.cut.time_micros, order_time: observed.order_time(&log.db)?,
            restorable_floor: floor, bytes,
        })
    }
}
