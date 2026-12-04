//! Store placed root objects under the publishing writer’s upload tag.

use logkeeper_contract::{Checkpoint, Lsn, RootBasis, root_digest};
use super::{ColdImage, ColdRoot, RootRef, malformed, root_key, root_object};
use rtdb_store::ObjectRead;
use rtdb_keys::storage::ObjectStore;
use rtdb_types::Result;
use uuid::Uuid;

/// Writes `root` as `db`'s root object at its `through`, on `checkpoint`, the `Committed` checkpoint its writer took
/// there for exactly these root bytes, before the `RootPublish` that names it, so a published root always has its
/// object and its checkpoint. It is tagged for the writer epoch `epoch` first: once its root is registered as
/// published, collection retires it by [`retired`], and one whose `RootPublish` never landed leaves when that writer epoch
/// has ended. A repeat with the same bytes is a completed retry.
pub async fn put_root(store: &dyn ObjectStore, db: Uuid, epoch: u64, root: &RootRef, checkpoint: Checkpoint) -> Result<()> {
    let image = ColdImage::of(&ColdRoot::Root(root.clone()), RootBasis::Checkpoint(Box::new(checkpoint)))?;
    let RootBasis::Checkpoint(checkpoint) = &image.basis else { unreachable!("built on a checkpoint") };
    if checkpoint.root != root_digest(&image.root) || checkpoint.last_masking != root.last_masking {
        return Err(malformed("a root's checkpoint names other root bytes"));
    }
    put_object(store, db, epoch, &image).await
}

/// Writes the root object of a `Cold` head a seal installed, on the basis the log gave it: a park's `Sealed`
/// checkpoint, or a cold re-root's `Reroot`. It goes after the seal, which is what gives it its basis; a wake writes it
/// again when it is missing, so a crash between the two leaves nothing a
/// failover walks to without its object.
pub async fn put_cold(store: &dyn ObjectStore, db: Uuid, epoch: u64, image: &ColdImage) -> Result<()> {
    if !matches!((&image.basis, image.decode()?), (RootBasis::Checkpoint(_) | RootBasis::Reroot { .. }, ColdRoot::Root(_))) {
        return Err(malformed("a parked root object is not a root on a Checkpoint or Reroot basis"));
    }
    put_object(store, db, epoch, image).await
}

/// [`put_cold`] when `db` holds no root object at `image`'s position: a wake's repair of a park or re-root whose seal
/// landed and whose object did not.
pub async fn put_cold_if_missing(store: &dyn ObjectStore, db: Uuid, epoch: u64, image: &ColdImage) -> Result<()> {
    match store.read_object(&root_key(db, image.through)?, ObjectRead::Whole).await {
        Ok(_) => Ok(()),
        Err(rtdb_types::store::Error::MissingObject(_)) => put_cold(store, db, epoch, image).await,
        Err(error) => Err(error.into()),
    }
}

async fn put_object(store: &dyn ObjectStore, db: Uuid, epoch: u64, image: &ColdImage) -> Result<()> {
    let root = root_object(db, image.through)?;
    rtdb_keys::storage::upload_tags::tag(store, db, epoch, root.key()).await?;
    root.write(store, image.object().encode()?).await?;
    Ok(())
}
