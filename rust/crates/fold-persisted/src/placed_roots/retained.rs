//! Catalog identities covered by the K11 retained-root walk.

use logkeeper_contract::{Lsn, RootBasis};
use rtdb_unit_store::{crypt::{lineage, lineage_secrets}, reclaim_ledger::CollectionRecords, unit_store::UnitStore};
use rtdb_value::{coord::{Lsn as CatalogLsn, Version}, error::{Anomaly, Result}};
use uuid::Uuid;

use crate::catalog::{BoundedCatalog, root_ref};

use super::{ColdImage, ColdRoot, ForkRoot, RootRef, birth_object, object_at};

/// Evidence that this exact catalog can be selected for a fork or a restore.
/// A root object's presence or checkpoint alone is insufficient.
#[derive(Clone, Copy, Debug)]
pub struct RegisteredRetainedRoot {
    database: Uuid,
    through: Lsn,
    digest: [u8; 32],
}

impl RegisteredRetainedRoot {
    pub async fn require(store: &UnitStore, database: Uuid, through: Lsn, digest: [u8; 32]) -> Result<Self> {
        let target = (through.0, digest);
        let register = CollectionRecords::new(store).read_root_register(database).await?;
        if register.is_some_and(|register| register.walked().any(|root| *root == target))
            || lineage::lineage(store, database).await?.edges.values().any(|edge| edge.roots.contains(&target))
        {
            return Ok(Self { database, through, digest });
        }
        Err(unregistered())
    }

    /// Converts the provisional edge pin to a source only after rechecking K11's walk.
    pub async fn pin_fork(self, store: &UnitStore, child: Uuid, now: i64) -> Result<()> {
        let target = (self.through.0, self.digest);
        loop {
            let pin = lineage::begin_fork_root_pin(store, self.database, child, now, target).await?;
            if let Err(error) = Self::require(store, self.database, self.through, self.digest).await {
                pin.cancel(store).await?;
                return Err(error);
            }
            if pin.admit(store).await? { return Ok(()); }
        }
    }

    /// The selected fork cut must cover the floor of its root and the parent's floor at registration.
    pub async fn check_fork_floor(self, store: &UnitStore, cut: Version, parent_floor: Version) -> Result<()> {
        let (_, root) = self.image(store).await?;
        check_fork_floor(cut, Version(root.root_publish.writer_history_floor), parent_floor)
    }

    /// Picks a published candidate from the inventory. Pending uploads still protect files for K11,
    /// but only a checked head or log publication can establish that a pending root was installed.
    pub async fn newest_published(store: &UnitStore, database: Uuid) -> Result<Option<Self>> {
        let register = CollectionRecords::new(store).read_root_register(database).await?;
        Ok(register.and_then(|register| register.root_published().max())
            .map(|(through, digest)| Self { database, through: Lsn(through), digest }))
    }

    pub fn database(self) -> Uuid { self.database }

    /// The catalog publication's physical position and digest.
    /// The checked root object may be stored at the following LSN in a placed Home batch.
    pub fn identity(self) -> (CatalogLsn, [u8; 32]) { (CatalogLsn(self.through.0), self.digest) }

    /// Opens the digest-bound catalog, including the logical frontier selected by a pending fork pin.
    pub async fn open_catalog(self, from: &BoundedCatalog) -> Result<BoundedCatalog> {
        let (through, digest) = self.identity();
        from.install_listed(root_ref(self.database(), through, digest)).await
    }

    pub async fn image(self, store: &UnitStore) -> Result<(ColdImage, RootRef)> {
        let image = match object_at(store, self.database, self.through).await {
            Err(error) if error.code == rtdb_blob::error::MISSING_OBJECT => {
                // In a placed Home batch the RootPublish closes the batch immediately after its catalog's beacon.
                let at = Lsn(self.through.0.checked_add(1).ok_or_else(unregistered)?);
                object_at(store, self.database, at).await?
            }
            result => result?,
        };
        let root = self.bind(&image)?;
        Ok((image, root))
    }

    pub fn bind(self, image: &ColdImage) -> Result<RootRef> {
        if let ColdRoot::Root(root) = image.decode()?
            && (root.root_publish.through, root.root_publish.root) == self.identity()
            && (root.through == self.through || root.through.0.checked_sub(1) == Some(self.through.0))
        {
            return Ok(root);
        }
        Err(Anomaly::from_code(crate::errors::ROOT_MISMATCH, "The root image disagrees with its registered catalog"))
    }
}

/// The current fork-birth catalog of a database that has yet to publish its own replacement.
#[derive(Debug)]
pub struct RegisteredForkBirth {
    database: Uuid,
    fork: ForkRoot,
    image: ColdImage,
}

impl RegisteredForkBirth {
    pub async fn current(store: &UnitStore, database: Uuid) -> Result<Option<Self>> {
        if RegisteredRetainedRoot::newest_published(store, database).await?.is_some() {
            return Ok(None);
        }
        let Some(image) = birth_object(store, database).await? else { return Ok(None); };
        let ColdRoot::Fork(fork) = image.decode()? else { return Ok(None); };
        if !lineage_secrets::has_birth(store, database).await? {
            return Err(unregistered());
        }
        let owner = fork.catalog_owner();
        if owner != database
            && lineage::birth_root_reference(store, owner, database).await? != Some((fork.at, fork.catalog_root().digest))
        {
            return Err(unregistered());
        }
        Ok(Some(Self { database, fork, image }))
    }

    pub async fn require(store: &UnitStore, database: Uuid, expected: &ForkRoot) -> Result<Self> {
        Self::current(store, database).await?.filter(|birth| &birth.fork == expected).ok_or_else(unregistered)
    }

    pub async fn require_image(store: &UnitStore, database: Uuid, root: &[u8], basis: &RootBasis) -> Result<Self> {
        Self::current(store, database).await?
            .filter(|birth| birth.image.root.as_ref() == root && &birth.image.basis == basis)
            .ok_or_else(unregistered)
    }

    pub fn database(&self) -> Uuid { self.database }

    pub fn fork(&self) -> &ForkRoot { &self.fork }

    pub fn image(&self) -> &ColdImage { &self.image }
}

fn check_fork_floor(cut: Version, root_floor: Version, parent_floor: Version) -> Result<()> {
    let floor = root_floor.max(parent_floor);
    if cut < floor {
        return Err(Anomaly::from_code(crate::errors::CUT_RETIRED, "The fork cut is below its birth floor")
            .with_context("position", cut.0.into()).with_context("floor", floor.0.into()));
    }
    Ok(())
}

pub(super) fn unregistered() -> Anomaly {
    Anomaly::from_code(crate::errors::BASIS_RETIRED, "The root is absent from the retained-root inventory")
}


#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn placed_fork_floor_covers_the_root_and_the_parent_at_birth() {
        for (root, parent) in [(25, 30), (30, 25)] {
            assert_eq!(check_fork_floor(Version(29), Version(root), Version(parent)).unwrap_err().code, crate::errors::CUT_RETIRED);
            assert!(check_fork_floor(Version(30), Version(root), Version(parent)).is_ok());
        }
    }

    #[tokio::test]
    async fn retained_root_after_purge_refuses_a_candidate_removed_before_its_pin() {
        let store = rtdb_unit_store::memory::units();
        let [parent, child, keeper] = [1, 2, 3].map(Uuid::from_u128);
        let point = (7, [4; 32]);
        let records = CollectionRecords::new(&store);
        records.write_root_register(parent, 1, [point], None).await.unwrap();
        let root = RegisteredRetainedRoot::require(&store, parent, Lsn(point.0), point.1).await.unwrap();
        records.write_root_register(parent, 1, [(8, [5; 32])], None).await.unwrap();

        assert_eq!(root.pin_fork(&store, child, 10).await.unwrap_err().code, crate::errors::BASIS_RETIRED);
        assert!(lineage::edges(&store, parent).await.unwrap().is_empty());

        records.write_root_register(parent, 1, [point], None).await.unwrap();
        root.pin_fork(&store, keeper, 11).await.unwrap();
        records.write_root_register(parent, 1, [(8, [5; 32])], None).await.unwrap();
        root.pin_fork(&store, child, 12).await.unwrap();
        let edges = lineage::edges(&store, parent).await.unwrap();
        assert_eq!(edges[&lineage::edge_key(child)].roots, vec![point]);
    }
}
