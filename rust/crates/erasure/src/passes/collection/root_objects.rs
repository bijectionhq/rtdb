//! Retiring superseded root objects, `db/<db>/roots/<through>`, one database at a time, as part of its collection pass.
//!
//! - The floor it retires below is bounded by the committed head annex, live pins, scoped holds and the published reader lease floor.
//!   Pins and scoped holds are judged against a keeper witness the collector fetched itself ([`rtdb_fold_persisted::meta::FoldMeta::live_pins`],
//!   `live_scoped_hold_floor`), so nothing need be written to let an idle or parked database's expired
//!   pin or hold go; with no witness, only the folded one judges a pin, and every folded hold counts.
//! - A root object is retired by [`placed_roots::retired`]: never the newest published root's nor the one before it, never
//!   one above the newest published, never one a registered, pinned or fork-edge root names, never one a fork child's
//!   `ForkRoot` is born on, and never the newest at or below the database's restore floor or any above it.
//! - Which roots are published is what the registry records as published, and below the oldest of those, the root
//!   objects that have lost their upload tag. A root object written for an `RootPublish` that never landed keeps its tag,
//!   is never retired here, and leaves through that tag once its writer epoch has ended.
//! - It reads only the database's own root objects, registry, tags and lineage manifest, and its fork children's root
//!   reverse birth-root references.
//! - The protections are read again just before the deletions, and a read whose root object has gone restarts on the
//!   newest, which is never retired.

use rtdb_fold_persisted::meta::FoldMetaView;
use rtdb_fold_persisted::pages::{BoundedCatalog, PageCache};
use rtdb_keys::lineage::ObjectNameKey;

use super::*;
use rtdb_fold_persisted::placed_roots::{self, ColdRoot};

/// Retires `db`'s superseded root objects; returns how many it deleted. A disposed `db`'s go with its prefixes; `names`
/// is the key of `db`'s lineage.
pub(super) async fn retire_root_objects(
    store: &Arc<dyn ObjectStore>, names: ObjectNameKey, cache: Arc<PageCache>, db: Uuid, witnessed: Option<Timestamp>,
    head: &Versioned<Head>, evidence: &mut CollectionEvidence<'_>,
) -> Result<usize> {
    let restorable = RestorableFloor::from_head(head).map_err(rtdb_log::log_error)?;
    let records = CollectionRecords::new(store.as_ref());
    let Some(registry) = records.read_root_register(db).await? else { return Ok(0) };
    let root_published: BTreeSet<(u64, [u8; 32])> = registry.root_published().collect();
    let objects = placed_roots::root_objects(store.as_ref(), db).await?;
    let Some(newest) = objects.iter().rev().find_map(|(_, root)| match root {
        ColdRoot::Root(root) if root_published.contains(&(root.root_publish.through.0, root.root_publish.root)) => Some(root),
        _ => None,
    }) else { return Ok(0) };
    if records.is_disposed(db).await? {
        return Ok(0);
    }
    let catalog = BoundedCatalog::install(root_ref(db, newest.root_publish.through.0, newest.root_publish.root), store.clone(), names, cache).await?;
    let meta = catalog.fold_meta::<rtdb_fold_persisted::meta::FoldMeta>()?;
    let floor = [
        Some(restorable.time_micros.map_or(Timestamp::MIN, Timestamp)),
        Some(unpinned_floor(catalog.fold().read_floor(), newest.root_publish.t_through, meta.as_ref())),
        meta.as_ref().and_then(|meta| meta.live_scoped_hold_floor(witnessed)),
        Some(newest.root_publish.reader_lease_floor),
        meta.as_ref().and_then(|meta| meta.live_pins(witnessed).map(|(_, pin)| pin.time).min()),
    ].into_iter().flatten().min().unwrap_or(Timestamp::MIN);
    let tagged: BTreeSet<ObjectKey> = records.claims(db).await?.into_keys().collect();
    let retired = placed_roots::retired(
        &objects, &root_published, &protected_roots(store.as_ref(), db).await?, &tagged, floor, restorable.position,
    );
    if retired.is_empty() {
        return Ok(0);
    }
    let protected = protected_roots(store.as_ref(), db).await?;
    let mut deleted = 0;
    for (key, root) in objects.iter().filter(|(key, _)| retired.contains(key)) {
        if let ColdRoot::Root(root) = root && protected.contains(&(root.root_publish.through.0, root.root_publish.root)) {
            continue;
        }
        if !evidence.permits_removal(key).await? { continue; }
        delete_missing_ok(store.as_ref(), key).await?;
        deleted += 1;
    }
    Ok(deleted)
}

/// The read floor the newest root's `RootPublish` would have folded with no pin in force (`FoldImage::fold_publish`):
/// a pin held `read_floor` down when it was folded, and the pins still live are lowered in again by the caller, so an
/// expired one keeps nothing.
fn unpinned_floor(read_floor: Timestamp, t_through: Timestamp, meta: Option<&rtdb_fold_persisted::meta::FoldMeta>) -> Timestamp {
    let Some(meta) = meta else { return read_floor };
    let window = i64::try_from(meta.readable_window().as_micros()).unwrap_or(i64::MAX);
    read_floor.max(Timestamp(t_through.0.saturating_sub(window)))
}

/// The roots of `db` something still names by published position and top digest: its registered and pinned roots, the
/// roots its open edges and reverse birth-root references pin.
async fn protected_roots(store: &dyn ObjectStore, db: Uuid) -> Result<BTreeSet<(u64, [u8; 32])>> {
    let mut protected = BTreeSet::new();
    let records = CollectionRecords::new(store);
    let lineage = rtdb_unit_store::crypt::lineage::lineage(store, db).await?;
    if let Some(registry) = records.read_root_register(db).await? {
        protected.extend(registry.walked().copied());
    }
    protected.extend(lineage.edges.values().flat_map(|edge| edge.pinned().copied()));
    for (child, reference) in lineage::birth_root_references(store, db).await? {
        let replaced = records.read_root_register(child).await?
            .is_some_and(|registry| registry.root_published().next().is_some());
        if !lineage::exists(store, child).await? && !lineage_secrets::has_birth(store, child).await? {
            lineage::release_birth_root(store, db, child).await?;
        } else if !replaced {
            protected.insert(reference);
        }
    }
    Ok(protected)
}
