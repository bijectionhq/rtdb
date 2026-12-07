use std::collections::BTreeSet;

use futures::StreamExt;
use logkeeper_contract::{Head, Lsn, RootBasis};
use rtdb_fold_persisted::{pages, placed_roots::{self, ColdImage, ColdRoot}};
use rtdb_blob::{error::Error as StoreError};
use rtdb_store::{ObjectRead, ObjectStore};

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
    pub restorable_floor: RestorableFloor,
    pub bytes: FootprintBound,
}

/// Read-only access to the durable objects a head names.
pub struct FootprintInventory(pub(super) DomainStorage);

impl FootprintInventory {
    pub fn new(storage: DomainStorage) -> Self { Self(storage) }

    async fn measure(&self, database: Uuid, image: &ColdImage) -> Result<Option<FootprintBound>> {
        let store = self.0.store();
        let cold = image.decode()?;
        let (root_position, catalog) = match &cold {
            ColdRoot::Root(root) => {
                let catalog = pages::root_ref(database, root.root_publish.through.0, root.root_publish.root);
                (image.through, Some(catalog))
            }
            ColdRoot::Fork(fork) => (Lsn(0), Some(fork.catalog_root())),
            ColdRoot::Empty { .. } => (Lsn(0), None),
        };
        let mut bytes = root_bytes(store.as_ref(), database, root_position, image).await?;
        if matches!((&cold, &image.basis, image.through), (ColdRoot::Empty { lost: None, .. }, RootBasis::Empty, Lsn(0))) {
            return Ok(bytes.map(FootprintBound::Exact));
        }
        if let Some(catalog) = catalog {
            let Ok(names) = self.0.object_names(database).await else { return Ok(bytes.map(FootprintBound::Lower)); };
            let cache = self.0.page_cache();
            let keys = pages::reachable_index_pages(catalog, store.clone(), names.clone(), cache.clone());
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
            if let Ok(files) = pages::BoundedCatalog::reachable_files(catalog, store.clone(), names, cache).await {
                for name in files.iter().flat_map(|file| file.object_names()) {
                    let key = rtdb_blob::key::ObjectKey::new(rtdb_columnar::object_keys::published_object_key(name)?)?;
                    if !seen.insert(key.clone()) { continue; }
                    if let Ok(size) = self.0.units().physical_size(&key).await {
                        bytes = Some(bytes.unwrap_or_default().saturating_add(size));
                    }
                    if seen.len() == MAX_INVENTORY_OBJECTS { break; }
                }
            }
        }
        Ok(bytes.map(FootprintBound::Lower))
    }
}

async fn root_bytes(store: &dyn ObjectStore, database: Uuid, position: Lsn, image: &ColdImage) -> Result<Option<u64>> {
    let key = placed_roots::root_key(database, position)?;
    let expected = image.object().encode()?;
    let size = match store.head_fresh(&key).await {
        Ok(object) => object.size,
        Err(StoreError::MissingObject(_)) => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    if size != expected.len() as u64 { return Ok(None); }
    match store.read_object(&key, ObjectRead::FreshExact(expected.len())).await {
        Ok(stored) => Ok((stored == expected).then_some(size)),
        Err(StoreError::MissingObject(_)) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

impl HeadAccess {
    pub async fn footprint_binding(&self, database: Uuid) -> Result<std::result::Result<Binding, BindingRefusal>> {
        Ok(head_evidence::binding_for(&self.registers, &self.cell, Db(database), |_| true, |_| true)
            .await?.map(|binding| Binding { database: binding.db.0, pool: binding.pool.to_string(), feed_key: binding.feed_key }))
    }

    pub async fn retained_footprint(
        &self, pool: &str, database: Uuid, inventory: Option<&FootprintInventory>,
    ) -> Result<RetainedFootprint> {
        use FootprintUnknown::*;

        let db = Db(database);
        let pool = self.logs.of(&Pool::new(pool))?;
        let log = pool.database(database);
        let quarantine = self.registers.shared().quarantines();
        let quarantined = || async {
            Ok::<_, Anomaly>(quarantine.quarantine(&self.cell, db).await?.is_some_and(|record| record.active()))
        };
        let observed = head_evidence::observe(&pool, db).await?;
        let head = &observed.head;
        if let Some(error) = super::logical_census::ended_or_moved(&head.value) { return Err(error); }
        let mut floor = RestorableFloor::from_head(head).map_err(keeper_refusal)?;
        if floor.position == 0 {
            if let Some((inherited, _)) = observed.checked_loss_basis(&log.db).map_err(keeper_refusal)? {
                floor = inherited;
            } else if let Some(birth) = observed.fork_birth(&log.db).map_err(keeper_refusal)? {
                let cut = birth.branch().ok_or_else(rtdb_log::seal_pack::malformed)?;
                floor = RestorableFloor { position: cut.cut.basis.version.0, time_micros: cut.time_micros() };
            } else if let Head::Cold(logkeeper_contract::ColdImage { basis: RootBasis::Fork { cap, .. }, .. }) = &head.value {
                floor.position = cap.0;
            }
        }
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
            time_micros: observed.cut.time_micros, restorable_floor: floor, bytes,
        })
    }
}
