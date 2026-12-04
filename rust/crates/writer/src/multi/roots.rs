use logkeeper_contract::{Checkpoint, Lsn, RootBasis, root_digest};
use rtdb_index::placed_roots::{ColdImage, ColdRoot, ForkCut, ForkRoot, RootRef, malformed, object_at, root_key, root_object};
use rtdb_store::ObjectRead;
use rtdb_storage::ObjectStore;
use rtdb_types::{Anomaly, Result};
use uuid::Uuid;

/// Writes `root` as `db`'s root object at its `through`, on `checkpoint`, the `Committed` checkpoint its writer took
/// there for exactly these root bytes, before the `RootPublish` that names it, so a published root always has its
/// object and its checkpoint. It is tagged for the writer epoch `epoch` first: once its root is registered as
/// published, collection retires it by [`retired`], and one whose `RootPublish` never landed leaves when that writer epoch
/// has ended. A repeat with the same bytes is a completed retry.
pub(crate) async fn put_root(store: &dyn ObjectStore, db: Uuid, epoch: u64, root: &RootRef, checkpoint: Checkpoint) -> Result<()> {
    let image = ColdImage::of(&ColdRoot::Root(root.clone()), RootBasis::Checkpoint(Box::new(checkpoint)))?;
    let RootBasis::Checkpoint(checkpoint) = &image.basis else { unreachable!("built on a checkpoint") };
    if checkpoint.root != root_digest(&image.root) || checkpoint.last_masking != root.last_masking {
        return Err(malformed("a root's checkpoint names other root bytes"));
    }
    put_object(store, db, epoch, &image).await
}

/// Writes the root object of a `Cold` head a seal installed, on the basis the log gave it: a park's `Sealed`
/// checkpoint, or a cold re-root's `Reroot`. It goes after the seal, which is what gives it its basis; a wake writes it
/// again when it is missing ([`crate::SeatLifecycle::open_writer`]), so a crash between the two leaves nothing a
/// failover walks to without its object.
pub(crate) async fn put_cold(store: &dyn ObjectStore, db: Uuid, epoch: u64, image: &ColdImage) -> Result<()> {
    if !matches!((&image.basis, image.decode()?), (RootBasis::Checkpoint(_) | RootBasis::Reroot { .. }, ColdRoot::Root(_))) {
        return Err(malformed("a parked root object is not a root on a Checkpoint or Reroot basis"));
    }
    put_object(store, db, epoch, image).await
}

/// [`put_cold`] when `db` holds no root object at `image`'s position: a wake's repair of a park or re-root whose seal
/// landed and whose object did not.
pub(crate) async fn put_cold_if_missing(store: &dyn ObjectStore, db: Uuid, epoch: u64, image: &ColdImage) -> Result<()> {
    match store.read_object(&root_key(db, image.through)?, ObjectRead::Whole).await {
        Ok(_) => Ok(()),
        Err(rtdb_store::Error::MissingObject(_)) => put_cold(store, db, epoch, image).await,
        Err(error) => Err(error.into()),
    }
}

async fn put_object(store: &dyn ObjectStore, db: Uuid, epoch: u64, image: &ColdImage) -> Result<()> {
    let root = root_object(db, image.through)?;
    rtdb_storage::upload_tags::tag(store, db, epoch, root.key()).await?;
    root.write(store, image.object().encode()?).await?;
    Ok(())
}

/// Writes a database's birth root, a fork child's `ForkRoot` on its `Fork` basis or an empty database's root on
/// `Empty`, as its root object at key position zero, before its `Cold` head is created: the head will name the root by
/// digest alone once the database wakes, and a failover that walks back to it finds the bytes, and the window they
/// carry, here.
/// Its birth record goes first: it outlives this object, and is what places it in a fork family.
/// Like every root object it carries no upload tag; collection retires it once the child has a root at or below its
/// read floor, and the child's disposal sweeps it otherwise.
/// Until the child cuts a root of its own, collection walks the parent's root it names, so the pages it reads through
/// stay whether or not the parent's fork edge remains.
/// The child is recorded in both lineage manifests first, so a pass over the parent's lineage finds it from the moment
/// its birth root can name anything.
/// A repeat with the same bytes is a completed retry.
pub async fn put_birth_root(store: &dyn ObjectStore, child: Uuid, cold: &ColdImage) -> Result<()> {
    let root @ (ColdRoot::Fork(_) | ColdRoot::Empty { .. }) = cold.decode()? else {
        return Err(Anomaly::incorrect("rtdb/birth-root", "Only a birth root, a fork child's or an empty database's, is written before its head"));
    };
    record_birth(store, child, &root).await?;
    match (root.lost(), &root) {
        (Some(lost), _) => rtdb_crypt::lineage::record_child(store, lost, child, rtdb_crypt::lineage::Birth::DeclaredLoss).await?,
        (None, ColdRoot::Fork(fork)) => {
            let birth = rtdb_crypt::lineage::Birth::Fork { at: fork.at, as_of: fork.as_of().map(|time| time.0) };
            rtdb_crypt::lineage::record_child(store, fork.parent, child, birth).await?
        }
        (None, _) => {}
    }
    root_object(child, Lsn(0))?.write(store, cold.object().encode()?).await?;
    Ok(())
}

/// Writes the root a declared-loss successor of `lost`, which no checkpoint covers, is born on, before the cell adopts
/// or creates its head, and returns it with the basis that head takes: `lost`'s own birth basis.
/// A fork child's successor inherits `lost`'s fork root, cut `DeclaredLoss` naming `lost`, on the same
/// `Fork { parent, cap }`, with the fork edge in that parent's manifest; one created empty is created empty again,
/// naming `lost` too.
/// Either is recorded in `lost`'s manifest as born of its declared loss, and joins `lost`'s fork family.
pub async fn put_unflushed_loss_successor(store: &dyn ObjectStore, lost: Uuid, successor: Uuid) -> Result<(ColdImage, RootBasis)> {
    let birth = object_at(store, lost, Lsn(0)).await?;
    let cold = match (birth.decode()?, &birth.basis) {
        (ColdRoot::Empty { window, .. }, RootBasis::Empty) => ColdImage::of(&ColdRoot::Empty { window, lost: Some(lost) }, RootBasis::Empty)?,
        (ColdRoot::Fork(fork), RootBasis::Fork { .. }) => {
            rtdb_crypt::lineage::open_edge(store, fork.parent, successor, 0, Some((fork.at, fork.root))).await?;
            rtdb_crypt::lineage::root_edge(store, fork.parent, successor, fork.at, fork.root).await?;
            ColdImage::of(&ColdRoot::Fork(ForkRoot { cut: ForkCut::DeclaredLoss { lost }, ..fork }), birth.basis.clone())?
        }
        _ => return Err(malformed("a birth root object is not on its birth basis")),
    };
    put_birth_root(store, successor, &cold).await?;
    let basis = cold.basis.clone();
    Ok((cold, basis))
}

/// Records `database`'s place in its fork family from the root it is born on, before that root or its head is
/// written: a fork child's parent, or `database` itself for one created empty. A repeat is a completed retry.
async fn record_birth(store: &dyn ObjectStore, database: Uuid, root: &ColdRoot) -> Result<()> {
    let parent = match root {
        ColdRoot::Empty { lost: None, .. } => database,
        ColdRoot::Empty { lost: Some(lost), .. } => *lost,
        ColdRoot::Fork(fork) => fork.parent,
        ColdRoot::Root(_) => {
            return Err(Anomaly::incorrect("rtdb/birth-record", "A database is born only on an empty root or a fork root"));
        }
    };
    rtdb_crypt::lineage_secrets::write_birth(store, database, parent).await
}
