//! Store Home root objects under the publishing writer’s upload tag.

use rtdb_unit_store::unit_store::UnitStore;
use logkeeper_contract::{Checkpoint, Lsn, RootBasis, root_digest};
use super::{ColdImage, ColdRoot, RootNamed, RootRef, malformed, object_at, root_object};
use rtdb_value::error::Result;
use uuid::Uuid;

/// Writes `root` as `db`'s root object at its `through`, named for the writer epoch `epoch`, on `checkpoint`, the `Committed` checkpoint its writer took
/// there for exactly these root bytes, before the `RootPublish` that names it, so a published root always has its
/// object and its checkpoint. It is tagged for the writer epoch `epoch` first: once its root is registered as
/// published, collection retires it by [`retired`], and one whose `RootPublish` never landed leaves when that writer epoch
/// has ended. A repeat with the same bytes is a completed retry.
pub async fn put_root(store: &UnitStore, db: Uuid, epoch: u64, root: &RootRef, checkpoint: Checkpoint) -> Result<()> {
    let image = ColdImage::of(&ColdRoot::Root(root.clone()), RootBasis::Checkpoint(Box::new(checkpoint)))?;
    let RootBasis::Checkpoint(checkpoint) = &image.basis else { unreachable!("built on a checkpoint") };
    if checkpoint.root != root_digest(&image.root) || checkpoint.last_masking != root.last_masking {
        return Err(malformed("a root's checkpoint names other root bytes"));
    }
    put_object(store, db, epoch, &image).await
}

/// Writes the root object of a `Cold` head after the log supplies its sealed checkpoint. A wake writes it
/// again when it is missing, so a crash between the two leaves nothing a
/// failover walks to without its object.
pub async fn put_cold(store: &UnitStore, db: Uuid, epoch: u64, image: &ColdImage) -> Result<()> {
    if !matches!((&image.basis, image.decode()?), (RootBasis::Checkpoint(_), ColdRoot::Root(_))) {
        return Err(malformed("a parked root object requires a Checkpoint basis"));
    }
    put_object(store, db, epoch, image).await
}

/// [`put_cold`] when `db` holds no root object at `image`'s position: a wake's repair of a park whose seal
/// landed and whose object did not.
pub async fn put_cold_if_missing(store: &UnitStore, db: Uuid, epoch: u64, image: &ColdImage) -> Result<()> {
    match object_at(store, db, image.through, RootNamed::Object(root_digest(&image.root))).await {
        Ok(_) => Ok(()),
        Err(error) if error.is(&rtdb_value::error::Kind::NotFound(rtdb_value::error::NotFoundKind::MissingObject)) => put_cold(store, db, epoch, image).await,
        Err(error) => Err(error),
    }
}

async fn put_object(store: &UnitStore, db: Uuid, epoch: u64, image: &ColdImage) -> Result<()> {
    let bytes = image.object().encode()?;
    let root = root_object(db, image.through, epoch, &bytes)?;
    rtdb_reclaim_ledger::collection::CollectionRecords::new(store)
        .claim(db, rtdb_unit_store::publication::claims::Claimant::WriterEpoch(epoch), None, root.key().clone()).await?;
    root.write(store, bytes).await?;
    Ok(())
}
