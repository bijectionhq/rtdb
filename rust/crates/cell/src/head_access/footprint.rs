#[path = "footprint_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod footprint_step;

use rtdb_unit_store::unit_store::UnitStore;
use std::collections::BTreeSet;

use futures::StreamExt;
use rtdb_log::RootBasis;
use rtdb_fold_persisted::{catalog, durable_roots::{self, ColdImage, ColdRoot, StoredRoots}};
use rtdb_blob::{error::Error as StoreError};
use rtdb_store::ObjectRead;
use rtdb_blob::key::ObjectKey;
use rtdb_value::object::ObjectRef;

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

/// Read-only access to the durable objects a head names.
pub struct FootprintInventory(pub(super) DatabaseOpener);

impl FootprintInventory {
    pub fn new(opener: DatabaseOpener) -> Self { Self(opener) }

    /// The bytes that the root of a parked `head` retains. `None` where its object cannot be found.
    async fn measure_head(&self, log: &DatabaseLog, head: &Versioned<Head>) -> Result<Option<FootprintBound>> {
        match StoredRoots(self.0.store().as_ref()).image_of_head(&log.db, head).await? {
            Some(image) => self.measure(log.database(), &image).await,
            None => Ok(None),
        }
    }

    async fn measure(&self, database: Uuid, image: &ColdImage) -> Result<Option<FootprintBound>> {
        let cold = image.decode()?;
        let published = matches!(&cold, ColdRoot::Root(_));
        let position = Lsn(footprint_step::root_position(published, image.through.0));
        let bytes = root_bytes(self.0.store().as_ref(), database, position, image).await?;
        let empty = matches!(&cold, ColdRoot::Empty { lost: None, .. });
        if footprint_step::is_exact(empty, matches!(&image.basis, RootBasis::Empty), image.through.0) {
            return Ok(bytes.map(FootprintBound::Exact));
        }
        let mut inventory = Inventory { bytes, seen: BTreeSet::new() };
        if let Some(root) = catalog_of(database, &cold) {
            self.walk(database, root, &mut inventory).await?;
        }
        Ok(inventory.bytes.map(FootprintBound::Lower))
    }

    async fn walk(&self, database: Uuid, root: ObjectRef, inventory: &mut Inventory) -> Result<()> {
        let Ok(names) = self.0.object_names(database).await else { return Ok(()); };
        let store = self.0.store();
        let cache = self.0.page_cache();
        let keys = catalog::reachable_index_pages(root, store.clone(), names.clone(), cache.clone(), self.0.head_codec());
        if !inventory.index_pages(self.0.units(), keys).await { return Ok(()); }
        let files = catalog::BoundedCatalog::reachable_files(root, store.clone(), names, cache.clone(), self.0.head_codec());
        let mut files = std::pin::pin!(files);
        while let Some(file) = files.next().await {
            let Ok(file) = file else { break; };
            for name in file.object_names() {
                let key = ObjectKey::new(rtdb_value::object::published_object_key(name)?)?;
                if !inventory.visit(self.0.units(), key, false).await { return Ok(()); }
            }
        }
        Ok(())
    }
}

fn catalog_of(database: Uuid, cold: &ColdRoot) -> Option<ObjectRef> {
    match cold {
        ColdRoot::Root(root) => Some(rtdb_catalog::page_names::root_ref(database, root.root_publish.through, root.root_publish.root)),
        ColdRoot::Fork(fork) => Some(fork.catalog_root()),
        ColdRoot::Imported(imported) => Some(imported.catalog_root()),
        ColdRoot::Empty { .. } => None,
    }
}

struct Inventory {
    bytes: Option<u64>,
    seen: BTreeSet<ObjectKey>,
}

impl Inventory {
    async fn index_pages(&mut self, store: &UnitStore, keys: impl futures::Stream<Item = Result<ObjectKey>>) -> bool {
        let mut keys = std::pin::pin!(keys);
        while let Some(key) = keys.next().await {
            let Ok(key) = key else { return false; };
            if !self.visit(store, key, true).await { return false; }
        }
        true
    }

    async fn visit(&mut self, store: &UnitStore, key: ObjectKey, index: bool) -> bool {
        if !self.seen.insert(key.clone()) { return true; }
        let size = store.physical_size(&key).await;
        if let Ok(size) = &size {
            self.bytes = footprint_step::counted(self.bytes, *size);
        }
        footprint_step::keep_walking(index, size.is_ok()) && !footprint_step::full(self.seen.len(), MAX_INVENTORY_OBJECTS)
    }
}

/// The size of the root object at `position` that holds exactly `image`, whichever writer published it.
async fn root_bytes(store: &UnitStore, database: Uuid, position: Lsn, image: &ColdImage) -> Result<Option<u64>> {
    let expected = image.stored_bytes(database)?;
    for key in durable_roots::object_keys_at(store, database, position).await? {
        if let Some(size) = matching_root(store, &key, &expected).await? { return Ok(Some(size)); }
    }
    Ok(None)
}

async fn matching_root(store: &UnitStore, key: &ObjectKey, expected: &[u8]) -> Result<Option<u64>> {
    let size = match store.head_fresh(key).await {
        Ok(object) => object.size,
        Err(StoreError::MissingObject(_)) => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    if !footprint_step::same_size(size, expected.len() as u64) { return Ok(None); }
    match store.read_object(key, ObjectRead::FreshExact(expected.len())).await {
        Ok(stored) => Ok(footprint_step::matched_size(size, stored.as_ref() == expected)),
        Err(StoreError::MissingObject(_)) => Ok(None),
        Err(error) => Err(error.into()),
    }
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
    ) -> Result<std::result::Result<(Binding, rtdb_cell_registers::records::RouteGeneration), BindingRefusal>> {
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
        let observed = head_evidence::observe(&pool, db).await?;
        let head = &observed.head;
        self.ended_or_moved(&here, db, head).await?;
        let floor = super::floors::own_floor(&observed, &log, inventory.map(|inventory| inventory.0.store().as_ref())).await?;
        let bytes = if self.footprint_quarantined(db).await? {
            FootprintBound::Unknown(WriterQuarantined)
        } else if matches!(head.value, Head::Sealed { .. }) {
            self.cold_bound(&log, head, inventory).await?
        } else {
            FootprintBound::Unknown(Awake)
        };
        Ok(RetainedFootprint {
            head_version: head.version.0, position: head.value.recorded().0,
            time_micros: observed.cut.time_micros, order_time: observed.order_time(&log.db)?,
            restorable_floor: floor, bytes,
        })
    }

    async fn footprint_quarantined(&self, db: Db) -> Result<bool> {
        let records = self.registers.control_records();
        Ok(records.quarantine(&self.cell, db).await?.is_some_and(|record| record.active()))
    }

    async fn cold_bound(
        &self, log: &DatabaseLog, head: &Versioned<Head>, inventory: Option<&FootprintInventory>,
    ) -> Result<FootprintBound> {
        use FootprintUnknown::*;
        let measured = match inventory {
            Some(inventory) => inventory.measure_head(log, head).await.ok().flatten(),
            None => None,
        };
        if self.footprint_quarantined(Db(log.database())).await? {
            return Ok(FootprintBound::Unknown(WriterQuarantined));
        }
        let observed = log.observe_head().await.map_err(keeper_refusal)?;
        if footprint_step::changed(head.version.0, observed.head.version.0) {
            return Ok(FootprintBound::Unknown(HeadChanged));
        }
        Ok(footprint_step::available(measured, FootprintBound::Unknown(InventoryUnavailable)))
    }
}
