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

mod files;
mod published;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod stored;
pub use files::{FileRecords, InStore, Output};
pub use published::PublishedCheckpoint;
pub use stored::{Claim, PublishableNow, Stored, claim_outlasts};

use rtdb_unit_store::unit_store::UnitStore;
use logkeeper_contract::{Checkpoint, RootBasis, root_digest};
use rtdb_catalog::publish::RootPublish;
use rtdb_reclaim_ledger::collection::{CollectionRecords, ParkedObject, RegisteredRoot};
use rtdb_reclaim_ledger::errors::ROOT_RELEASED;
use super::{ColdImage, ColdRoot, RootNamed, RootRef, malformed};
use rtdb_value::error::{Anomaly, Result};
use uuid::Uuid;

/// Writes `root` as `db`'s root object at its `through`, named for the writer epoch `epoch`, on `checkpoint`, the `Committed` checkpoint its writer took
/// there for exactly these root bytes, before the `RootPublish` that names it, so a published root always has its
/// object and its checkpoint. It is tagged for the writer epoch `epoch` first: once its root is registered as
/// published, collection retires it by [`retired`], and one whose `RootPublish` never landed leaves when that writer epoch
/// has ended. A repeat with the same bytes is a completed retry. The answer is the only value a writer's `RootPublish` is
/// appended from, and exists only once the claim and the object's bytes are confirmed.
pub async fn put_root(store: &UnitStore, db: Uuid, epoch: u64, root: &RootRef, checkpoint: Checkpoint) -> Result<Stored<RootPublish>> {
    put_root_leased(store, db, epoch, root, checkpoint, 0).await
}

/// [`put_root`] with a keeper-witnessed upload attempt lease (`expires`, Unix microseconds; `0` = unleased)
/// so an overtaken root object whose `RootPublish` never landed can be reclaimed within the live writer epoch.
pub async fn put_root_leased(
    store: &UnitStore, db: Uuid, epoch: u64, root: &RootRef, checkpoint: Checkpoint, expires: u64,
) -> Result<Stored<RootPublish>> {
    let image = ColdImage::of(&ColdRoot::Root(root.clone()), RootBasis::Checkpoint(Box::new(checkpoint)))?;
    let RootBasis::Checkpoint(checkpoint) = &image.basis else {
        return Err(malformed("a root's image is not built on its checkpoint"));
    };
    if checkpoint.root != root_digest(&image.root) || checkpoint.last_masking != root.last_masking {
        return Err(malformed("a root's checkpoint names other root bytes"));
    }
    if !matches!(image.decode()?, ColdRoot::Root(read) if read == *root) {
        return Err(malformed("a root does not read back from its bytes"));
    }
    put_object(store, db, epoch, expires, &image, (root.root_publish.through.0, root.root_publish.root)).await?;
    let claim = Claim {
        database: rtdb_value::coord::DatabaseId::from_uuid(db), epoch: rtdb_value::coord::WriterEpoch(epoch), expires,
    };
    Ok(stored::stored(root.root_publish.clone(), claim))
}

/// Writes the root object of a `Cold` head after the log supplies its sealed checkpoint. A wake writes it
/// again when it is missing, so a crash between the two leaves nothing a
/// failover walks to without its object.
pub async fn put_cold(store: &UnitStore, db: Uuid, epoch: u64, image: &ColdImage) -> Result<ParkedObject> {
    let (RootBasis::Checkpoint(checkpoint), ColdRoot::Root(_)) = (&image.basis, image.decode()?) else {
        return Err(malformed("a parked root object requires a Checkpoint basis"));
    };
    image.require_owner(db)?;
    let (object, bytes) = image.named_object(db, Some(epoch))?;
    CollectionRecords::new(store).store_parked(db, epoch, checkpoint, &object, bytes).await
}

/// [`put_cold`] when `db` holds no whole root object of `image`: a wake's repair of a park whose seal landed and whose
/// object did not, or whose object is damaged since. The head gives the root and its checkpoint, so nothing is taken from
/// the damaged object. It stays beside the new one, whose name carries this epoch, until collection retires it. An object
/// it finds can lie under an ended claim, so it is no [`ParkedObject`]. A wake registers through
/// [`super::register_woken_root`], which opens the object first.
pub async fn put_cold_if_missing(store: &UnitStore, db: Uuid, epoch: u64, image: &ColdImage) -> Result<()> {
    let checkpoint = image.basis.checkpoint().ok_or_else(|| malformed("a parked root needs its checkpoint"))?;
    let keys = super::object_keys_at(store, db, image.through).await?;
    match super::select_listed(store, db, keys, Some(RootNamed::Checkpoint(&checkpoint.reference())), None).await?.or_older().0 {
        Some(_) => Ok(()),
        None => put_cold(store, db, epoch, image).await.map(drop),
    }
}

/// The object is written only while the register holds `held` under no later epoch. The claim comes first, so a collector
/// that releases the root's files either sees this upload or has released the root where this read sees it.
async fn put_object(
    store: &UnitStore, db: Uuid, epoch: u64, expires: u64, image: &ColdImage, held: RegisteredRoot,
) -> Result<()> {
    image.require_owner(db)?;
    let (root, bytes) = image.named_object(db, Some(epoch))?;
    let records = CollectionRecords::new(store);
    records.claim(db, rtdb_unit_store::publication::claims::Claimant::WriterEpoch {
        epoch: rtdb_value::coord::WriterEpoch(epoch), projected: rtdb_value::coord::Version(0), expires,
    }, None, root.key().clone()).await?;
    if records.read_root_register(db).await?.is_some_and(|register| register.epoch > epoch || !register.supplies(held)) {
        return Err(Anomaly::from_code(ROOT_RELEASED, "The register released this root before its object was written"));
    }
    root.write(store, bytes).await?;
    Ok(())
}
