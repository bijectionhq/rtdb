//! The checkpoint of a published root. Its fields are private to this module, so only the two reads of the root register
//! below make one.

use rtdb_log::physical::{Checkpoint, Lsn, SealedCut, SegmentId};
use rtdb_catalog::publish::RootPublish;
use rtdb_reclaim_ledger::collection::{CollectionRecords, PublishedRoot, RootRegister, TrimEvidence};
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_value::error::{Anomaly, Result};
use uuid::Uuid;

use super::super::root_identity::{owned_by, publication_checks};
use super::super::{RootNamed, carried_checkpoint, checkpoint_cut, malformed, object_keys_at, select_listed};

/// The checkpoint of a root its database published. Both constructors read the root register, so a root object that is
/// only certified (its `RootPublish` overtaken by an erase, or lost with its writer) never becomes one: such an object is
/// listed like any other, but leaves with its writer epoch's upload tag. It is the only evidence a live writer's segment
/// drop rests on, and the only checkpoint a writer hands over to the segment after its own.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PublishedCheckpoint {
    checkpoint: Checkpoint,
    catalog: [u8; 32],
}

impl PublishedCheckpoint {
    /// The checkpoint of `db`'s root `publish` names, carried by the object of exactly that publication. `None` while the
    /// register does not record the root as published, and when its object is absent or carries no checkpoint.
    pub async fn of(store: &UnitStore, db: Uuid, publish: &RootPublish) -> Result<Option<Self>> {
        let Some(register) = CollectionRecords::new(store).read_root_register(db).await? else { return Ok(None) };
        let root = (publish.through.0, publish.root);
        let Some(entry) = register.publication(root) else { return Ok(None) };
        Self::carried(store, db, entry, RootNamed::Publication(publish), Err).await
    }

    /// Hand over only an installed seal's own bytes when the register names them. A handover can name an older root or
    /// none, so a root object that does not open is passed over and keeps no successor out.
    pub async fn newest_in(store: &UnitStore, db: Uuid, segment: SegmentId) -> Result<Option<Self>> {
        let Some(register) = CollectionRecords::new(store).read_root_register(db).await? else { return Ok(None) };
        let mut roots: Vec<_> = register.published_objects().collect();
        roots.sort_unstable_by_key(|entry| std::cmp::Reverse(entry.root().0));
        for entry in roots {
            let published = Self::carried(store, db, entry, RootNamed::Catalog(entry.root().1), |_| Ok(())).await?;
            if let Some(published) = published.filter(|published| published.checkpoint.genesis().id() == segment) {
                return Ok(Some(published));
            }
        }
        Ok(None)
    }

    /// Resolve the applied publication or an entry enumerated from this register. `damaged` judges an object of it that does
    /// not open, where no other object answers.
    async fn carried(
        store: &UnitStore, db: Uuid, entry: PublishedRoot<'_>, named: RootNamed<'_>,
        damaged: impl FnOnce(Anomaly) -> Result<()>,
    ) -> Result<Option<Self>> {
        let root = entry.root();
        let through = Lsn(root.0);
        let keys = object_keys_at(store, db, through).await?;
        let (selector, recheck) = publication_checks(named, entry.object().map(RootNamed::Object));
        let (image, error) = select_listed(store, db, keys, Some(selector), None).await?.or_older();
        let Some(image) = image else {
            error.map_or(Ok(()), damaged)?;
            return Ok(None);
        };
        // Only a seal displaced the publication predicate during selection.
        if let Some(publication) = recheck && !publication.names(&image)? { return Ok(None); }
        let Some(checkpoint) = carried_checkpoint(&image, through)?.cloned() else { return Ok(None) };
        if !owned_by(db.as_u128(), Some(checkpoint.log_ref.log.0)) {
            return Err(malformed("a published root's checkpoint names another database"));
        }
        Ok(Some(Self { checkpoint, catalog: root.1 }))
    }

    /// The certified checkpoint Logkeeper judges.
    pub fn checkpoint(&self) -> &Checkpoint { &self.checkpoint }

    pub fn into_checkpoint(self) -> Checkpoint { self.checkpoint }

    /// What the ledger's trim decision checks against the register.
    pub fn trim_evidence(&self, root: rtdb_log::DurableRoot) -> Option<TrimEvidence> {
        (root.cursor().database().uuid().as_u128() == self.checkpoint.log_ref.log.0
            && root.cursor().through().0 == self.checkpoint.through.0
            && root.digest() == self.checkpoint.opaque_root_digest)
            .then_some(TrimEvidence::Published { catalog: self.catalog, checkpoint: root })
    }

    /// Recheck this database's current registration before retirement.
    /// The register names the catalog, while the checkpoint hashes the
    /// entire encoded root containing it. Both came from the selected object.
    pub fn published_cut(&self, register: &RootRegister) -> Option<SealedCut> {
        let root = (self.checkpoint.through.0, self.catalog);
        register.published_image(root, &self.checkpoint.opaque_root_digest)?;
        Some(checkpoint_cut(&self.checkpoint))
    }
}
