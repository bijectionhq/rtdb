//! Store Home root objects under the publishing writer’s upload tag, and read back which of them are published.
//!
//! A root passes through four stages, and each has its own evidence:
//! - written: an object lies under the root's key ([`put_root`]);
//! - verified: the bytes read back name their own position and root digest;
//! - certified: the `Checkpoint` beside them verifies, so a quorum holds the history it covers (Logkeeper's judgment);
//! - published: the retained projection names the covered identity ([`PublishedCheckpoint`]).
//!   The epoch-fenced projection comes from applied coverage or an owned seal.
//!
//! No stage implies the next. Logkeeper sees the first three and cannot see the fourth.

use rtdb_unit_store::unit_store::UnitStore;
use logkeeper_contract::{Checkpoint, Lsn, RootBasis, SegmentId, root_digest};
use rtdb_catalog::publish::RootPublish;
use rtdb_reclaim_ledger::collection::{CollectionRecords, RegisteredRoot, RootRegister};
use super::{ColdImage, ColdRoot, RootNamed, RootRef, carried_checkpoint, malformed, object_at, object_keys_at, root_object, select_image};
use rtdb_value::error::Result;
use uuid::Uuid;

/// The checkpoint of a root its database published. Both constructors read the root register, so a root object that is
/// only certified (its `RootPublish` overtaken by an erase, or lost with its writer) never becomes one: such an object is
/// listed like any other, but leaves with its writer epoch's upload tag. It is the only evidence a live writer's segment
/// drop rests on, and the only checkpoint a writer hands over to the segment after its own.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PublishedCheckpoint {
    checkpoint: Checkpoint,
    catalog: [u8; 32],
}

enum PublishedName<'a> {
    Applied(&'a RootPublish),
    Registered(RegisteredRoot),
}

impl PublishedCheckpoint {
    /// The checkpoint of `db`'s root `publish` names, carried by the object of exactly that publication. `None` while the
    /// register does not record the root as published, and when its object is absent or carries no checkpoint.
    pub async fn of(store: &UnitStore, db: Uuid, publish: &RootPublish) -> Result<Option<Self>> {
        let Some(register) = CollectionRecords::new(store).read_root_register(db).await? else { return Ok(None) };
        Self::carried(store, db, &register, PublishedName::Applied(publish)).await
    }

    /// Hand over only an installed seal's own bytes when the register names them.
    pub async fn newest_in(store: &UnitStore, db: Uuid, segment: SegmentId) -> Result<Option<Self>> {
        let Some(register) = CollectionRecords::new(store).read_root_register(db).await? else { return Ok(None) };
        let mut roots: Vec<_> = register.root_published().collect();
        roots.sort_unstable_by(|a, b| b.cmp(a));
        for root in roots {
            let published = Self::carried(store, db, &register, PublishedName::Registered(root)).await?;
            if let Some(published) = published.filter(|published| published.checkpoint.genesis().id() == segment) {
                return Ok(Some(published));
            }
        }
        Ok(None)
    }

    /// Resolve the applied publication or an entry enumerated from this register.
    async fn carried(store: &UnitStore, db: Uuid, register: &RootRegister, name: PublishedName<'_>) -> Result<Option<Self>> {
        let (root, named) = match name {
            PublishedName::Applied(publish) => {
                let root = (publish.through.0, publish.root);
                if !register.root_published().any(|published| published == root) { return Ok(None); }
                (root, RootNamed::Publication(publish))
            }
            PublishedName::Registered(root) => (root, RootNamed::Catalog(root.1)),
        };
        let through = Lsn(root.0);
        let sealed = register.sealed_object(root);
        let keys = object_keys_at(store, db, through).await?;
        let selector = sealed.map_or(named, RootNamed::Object);
        let Some(image) = select_image(store, db, keys, Some(selector)).await? else { return Ok(None) };
        // Only a seal displaced the publication predicate during selection.
        if sealed.is_some() && !named.names(&image)? { return Ok(None); }
        let Some(checkpoint) = carried_checkpoint(image, through)? else { return Ok(None) };
        if checkpoint.db.db.0 != db.as_u128() {
            return Err(malformed("a published root's checkpoint names another database"));
        }
        Ok(Some(Self { checkpoint, catalog: root.1 }))
    }

    /// The certified checkpoint Logkeeper judges.
    pub fn checkpoint(&self) -> &Checkpoint { &self.checkpoint }

    pub fn into_checkpoint(self) -> Checkpoint { self.checkpoint }

    /// Recheck this database's current registration before retirement.
    /// The register names the catalog, while the checkpoint hashes the
    /// entire encoded root containing it. Both came from the selected object.
    pub fn published_reference(&self, register: &RootRegister) -> Option<logkeeper_contract::RootReference> {
        let root = (self.checkpoint.through.0, self.catalog);
        (register.root_published().any(|entry| entry == root)
            && register.sealed_object(root).is_none_or(|object| object == self.checkpoint.root))
            .then(|| self.checkpoint.reference())
    }
}

/// Writes `root` as `db`'s root object at its `through`, named for the writer epoch `epoch`, on `checkpoint`, the `Committed` checkpoint its writer took
/// there for exactly these root bytes, before the `RootPublish` that names it, so a published root always has its
/// object and its checkpoint. It is tagged for the writer epoch `epoch` first: once its root is registered as
/// published, collection retires it by [`retired`], and one whose `RootPublish` never landed leaves when that writer epoch
/// has ended. A repeat with the same bytes is a completed retry.
pub async fn put_root(store: &UnitStore, db: Uuid, epoch: u64, root: &RootRef, checkpoint: Checkpoint) -> Result<()> {
    put_root_leased(store, db, epoch, root, checkpoint, 0).await
}

/// [`put_root`] with a keeper-witnessed upload attempt lease (`expires`, Unix microseconds; `0` = unleased)
/// so an overtaken root object whose `RootPublish` never landed can be reclaimed within the live writer epoch.
pub async fn put_root_leased(
    store: &UnitStore, db: Uuid, epoch: u64, root: &RootRef, checkpoint: Checkpoint, expires: u64,
) -> Result<()> {
    let image = ColdImage::of(&ColdRoot::Root(root.clone()), RootBasis::Checkpoint(Box::new(checkpoint)))?;
    let RootBasis::Checkpoint(checkpoint) = &image.basis else { unreachable!("built on a checkpoint") };
    if checkpoint.root != root_digest(&image.root) || checkpoint.last_masking != root.last_masking {
        return Err(malformed("a root's checkpoint names other root bytes"));
    }
    put_object(store, db, epoch, expires, &image).await
}

/// Writes the root object of a `Cold` head after the log supplies its sealed checkpoint. A wake writes it
/// again when it is missing, so a crash between the two leaves nothing a
/// failover walks to without its object.
pub async fn put_cold(store: &UnitStore, db: Uuid, epoch: u64, image: &ColdImage) -> Result<()> {
    if !matches!((&image.basis, image.decode()?), (RootBasis::Checkpoint(_), ColdRoot::Root(_))) {
        return Err(malformed("a parked root object requires a Checkpoint basis"));
    }
    put_object(store, db, epoch, 0, image).await
}

/// [`put_cold`] when `db` holds no root object at `image`'s position: a wake's repair of a park whose seal
/// landed and whose object did not.
pub async fn put_cold_if_missing(store: &UnitStore, db: Uuid, epoch: u64, image: &ColdImage) -> Result<()> {
    let checkpoint = image.basis.checkpoint().ok_or_else(|| malformed("a parked root needs its checkpoint"))?;
    match object_at(store, db, image.through, RootNamed::Checkpoint(&checkpoint.reference())).await {
        Ok(_) => Ok(()),
        Err(error) if error.is(&rtdb_value::error::Kind::NotFound(rtdb_value::error::NotFoundKind::MissingObject)) => put_cold(store, db, epoch, image).await,
        Err(error) => Err(error),
    }
}

async fn put_object(store: &UnitStore, db: Uuid, epoch: u64, expires: u64, image: &ColdImage) -> Result<()> {
    image.require_owner(db)?;
    let bytes = image.object().encode()?;
    let root = root_object(db, image.through, epoch, &bytes)?;
    rtdb_reclaim_ledger::collection::CollectionRecords::new(store)
        .claim(db, rtdb_unit_store::publication::claims::Claimant::WriterEpoch { epoch, projected: 0, expires }, None, root.key().clone()).await?;
    root.write(store, bytes).await?;
    Ok(())
}
