//! Store Home root objects under the publishing writer’s upload tag, and read back which of them are published.
//!
//! A root passes through four stages, and each has its own evidence:
//! - written: an object lies under the root's key ([`put_root`]), and its register held the root before ([`StagedRoot`]);
//! - verified: the bytes read back name their own position and root digest;
//! - certified: the `Checkpoint` beside them verifies, so a quorum holds the history it covers (Logkeeper's judgment);
//! - published: the retained projection names the covered identity ([`PublishedCheckpoint`]).
//!   The epoch-fenced projection comes from applied coverage or an owned seal.
//!
//! No stage implies the next. Logkeeper sees the first three and cannot see the fourth.

mod certified;
mod files;
mod published;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod stored;
pub use certified::CertifiedRoot;
pub use files::{FileRecords, InStore, Output};
pub use published::PublishedCheckpoint;
pub use stored::{Claim, PublishableNow, Stored, claim_outlasts};

use rtdb_unit_store::unit_store::UnitStore;
use logkeeper_contract::RootBasis;
use rtdb_catalog::publish::RootPublish;
use rtdb_reclaim_ledger::collection::{CollectionRecords, ParkedObject, RegisteredRoot, StagedRoot};
use rtdb_reclaim_ledger::errors::ROOT_RELEASED;
use super::root_evidence::{can_put, same_root};
use super::root_identity::parked_checkpoint;
use super::{ColdImage, ColdRoot, RootNamed, malformed};
#[cfg(any(test, feature = "test-support"))]
use super::RootRef;
use rtdb_value::error::{Anomaly, Result};
use uuid::Uuid;

/// Writes a root object at the cut of `certified`, named for the writer epoch of `staged`, before the `RootPublish` that
/// names it, so a published root always has its object and its checkpoint. The two arguments are what a put rests on: the
/// register held the root before, and the checkpoint certifies the records its image folds. A caller without either has no
/// value to pass.
///
/// The object is tagged for the writer epoch first: once its root is registered as published, collection retires it by
/// [`retired`], and one whose `RootPublish` never landed leaves when that writer epoch has ended. `expires` is the
/// keeper-witnessed lease of the upload in Unix microseconds, or 0 for none: under a lease, collection can take such an
/// object within the live writer epoch. A repeat with the same bytes is a completed retry. The answer is the only value a
/// writer's `RootPublish` is appended from, and exists only once the claim and the object's bytes are confirmed.
pub async fn put_root(
    store: &UnitStore, staged: &StagedRoot, certified: &CertifiedRoot, expires: u64,
) -> Result<Stored<RootPublish>> {
    if !same_root(staged.root(), certified.identity()) {
        return Err(malformed("the register staged another root than the one to put"));
    }
    let db = Uuid::from_u128(staged.database());
    put_object(store, db, staged.epoch(), expires, certified.image(), staged.root()).await?;
    let claim = Claim {
        database: rtdb_value::coord::DatabaseId::from_uuid(db), epoch: rtdb_value::coord::WriterEpoch(staged.epoch()), expires,
    };
    Ok(stored::stored(certified.root().root_publish.clone(), claim))
}

/// [`put_root`] for a test that registers nothing and whose image took no record.
#[cfg(any(test, feature = "test-support"))]
pub async fn put_unstaged_root(
    store: &UnitStore, db: Uuid, epoch: u64, root: &RootRef, checkpoint: logkeeper_contract::Checkpoint,
) -> Result<Stored<RootPublish>> {
    let certified = CertifiedRoot::of(root.clone(), checkpoint, rtdb_log::segment_log::ImageEnd::Opened)?
        .ok_or_else(|| malformed("an image that took no record is admitted by every checkpoint"))?;
    put_root(store, &StagedRoot::fixture(db, epoch, certified.identity()), &certified, 0).await
}

/// Writes the root object of a `Cold` head after the log supplies its sealed checkpoint. A wake writes it
/// again when it is missing, so a crash between the two leaves nothing a
/// failover walks to without its object.
pub async fn put_cold(store: &UnitStore, db: Uuid, epoch: u64, image: &ColdImage) -> Result<ParkedObject> {
    let direct = match &image.basis {
        RootBasis::Checkpoint(checkpoint) => Some(checkpoint.as_ref()),
        RootBasis::Empty | RootBasis::Fork { .. } | RootBasis::Lost { .. } => None,
    };
    let Some(checkpoint) = parked_checkpoint(direct, matches!(image.decode()?, ColdRoot::Root(_))) else {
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
    let register = records.read_root_register(db).await?.map(|register| (register.epoch, register.supplies(held)));
    if !can_put(register, epoch) {
        return Err(Anomaly::from_code(ROOT_RELEASED, "The register released this root before its object was written"));
    }
    root.write(store, bytes).await?;
    Ok(())
}
