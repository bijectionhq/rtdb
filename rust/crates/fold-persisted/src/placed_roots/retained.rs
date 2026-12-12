//! Catalog identities covered by the K11 retained-root walk.

use logkeeper_contract::Lsn;
use rtdb_unit_store::{crypt::lineage, reclaim_ledger::CollectionRecords, unit_store::UnitStore};
use rtdb_value::error::{Anomaly, Result};
use uuid::Uuid;

use super::{ColdImage, ColdRoot, RootRef, object_at};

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
            || lineage::lineage(store, database).await?.edges.values().any(|edge| edge.pinned().any(|root| *root == target))
        {
            return Ok(Self { database, through, digest });
        }
        Err(unregistered())
    }

    /// Picks a published candidate from the inventory. Pending uploads still protect files for K11,
    /// but only a checked head or log publication can establish that a pending root was installed.
    pub async fn newest_published(store: &UnitStore, database: Uuid) -> Result<Option<Self>> {
        let register = CollectionRecords::new(store).read_root_register(database).await?;
        Ok(register.and_then(|register| register.root_published().max())
            .map(|(through, digest)| Self { database, through: Lsn(through), digest }))
    }

    pub fn database(self) -> Uuid { self.database }

    pub fn identity(self) -> (u64, [u8; 32]) { (self.through.0, self.digest) }

    pub async fn image(self, store: &UnitStore) -> Result<(ColdImage, RootRef)> {
        let image = object_at(store, self.database, self.through).await?;
        let root = self.bind(&image)?;
        Ok((image, root))
    }

    pub fn bind(self, image: &ColdImage) -> Result<RootRef> {
        if let ColdRoot::Root(root) = image.decode()?
            && root.through == self.through
            && (root.root_publish.through.0, root.root_publish.root) == self.identity()
        {
            return Ok(root);
        }
        Err(Anomaly::from_code(crate::errors::ROOT_MISMATCH, "The root image disagrees with its registered catalog"))
    }
}

pub(super) fn unregistered() -> Anomaly {
    Anomaly::from_code(crate::errors::BASIS_RETIRED, "The root is absent from the retained-root inventory")
}
