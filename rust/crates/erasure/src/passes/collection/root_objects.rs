//! Retiring superseded root objects, `db/<db>/roots/<through>`, one database at a time, as part of its collection pass.
//!
//! - The floor it retires below is bounded by the committed head annex, live pins, scoped holds and the published reader lease floor.
//!   Pins and scoped holds are judged against a keeper witness the collector fetched itself ([`rtdb_fold_persisted::history::DbHead::live_pins`],
//!   `live_scoped_hold_floor`), so nothing need be written to let an idle or parked database's expired
//!   pin or hold go; with no witness, only the folded one judges a pin, and every folded hold counts.
//! - A root object is ranked by [`rtdb_reclaim::rank_root_objects`]: never the newest published root's nor the one before it, never
//!   one above the newest published, never one a registered, pinned or fork-edge root names, never one a fork child's
//!   `ForkRoot` is born on, and never the newest at or below the database's restore floor or any above it.
//!   An explicit raise can replace the old recovery and restore bases once the pruned root is the checked recovery
//!   basis, the floor's seal is archived, and the old roots have no remaining references.
//! - Which roots are published is what the registry records as published, and below the oldest of those, the root
//!   objects that have lost their upload tag. A root object written for an `RootPublish` that never landed keeps its tag,
//!   is never retired here, and leaves through that tag once its writer epoch has ended.
//! - It reads only the database's own root objects, registry, tags and lineage manifest, and its fork children's root
//!   reverse birth-root references.
//! - The protections are read again just before the deletions, and a read whose root object has gone restarts on the
//!   newest, which is never retired.

use rtdb_unit_store::unit_store::UnitStore;
use rtdb_fold_persisted::catalog::{BoundedCatalog, PageCache};
use rtdb_keys::lineage::ObjectNameKey;
use rtdb_reclaim::{RetainedRootReplacement, RootObjectInfo, RootRankingInput, rank_root_objects};
use rtdb_value::coord::{Lsn, Version};

use super::*;
use super::history_floor::{root_identity, root_serves_pruned_floor};
use rtdb_fold_persisted::durable_roots::{self, ColdRoot};

/// Retires `db`'s superseded root objects; returns how many it deleted. A disposed `db`'s go with its prefixes; `names`
/// is the key of `db`'s lineage.
pub(super) async fn retire_root_objects(
    store: &Arc<UnitStore>, retirement: &rtdb_unit_store::retirement::ObjectRetirement,
    domain: &str, names: ObjectNameKey, cache: Arc<PageCache>, db: Uuid,
    witnessed: Option<Timestamp>, head: &Versioned<Head>, facts: &dyn rtdb_history::frame_facts::FrameFacts,
    codec: &'static dyn rtdb_fold_persisted::HeadExtension, replication: logkeeper_contract::Replication,
) -> Result<usize> {
    let restorable = RestorableFloor::from_head(head).map_err(rtdb_log::log_error)?;
    let records = CollectionRecords::new(store.as_ref());
    let Some(registry) = records.read_root_register(db).await? else { return Ok(0) };
    let root_published: BTreeSet<(u64, [u8; 32])> = registry.root_published().collect();
    let objects = durable_roots::root_objects(store.as_ref(), db).await?;
    let Some(newest) = objects.iter().rev().find_map(|(_, root)| match root {
        ColdRoot::Root(root) if root_published.contains(&(root.root_publish.through.0, root.root_publish.root)) => Some(root),
        _ => None,
    }) else { return Ok(0) };
    if records.is_disposed(db).await? {
        return Ok(0);
    }
    // Root objects are kept while any generation the database still stores is uncertified (Pass D law 5).
    if super::coverage::StoredGenerations::read(store.as_ref(), domain, db).await?.stored() != Coverage::Known {
        return Ok(0);
    }
    let catalog = BoundedCatalog::install(root_ref(db, newest.root_publish.through, newest.root_publish.root), store.clone(), names, cache, codec).await?;
    let meta = catalog.head_image_with(codec, &codec.inventory()?)?;
    let restorable_time = [
        restorable.time_micros.map_or(Timestamp::MIN, Timestamp),
        unpinned_floor(catalog.fold().read_floor(), newest.root_publish.t_through, meta.as_ref()),
        newest.root_publish.reader_lease_floor,
    ].into_iter().min();
    let scoped_hold_floor = meta.as_ref().and_then(|meta| meta.live_scoped_hold_floor(witnessed));
    let pin_floor = meta.as_ref().and_then(|meta| meta.live_pins(witnessed).map(|(_, pin)| pin.time).min());
    let tagged: BTreeSet<ObjectKey> = records.claims(db).await?.into_keys().collect();
    let (fork_edge_roots, birth_roots) = lineage_protected_roots(store.as_ref(), db).await?;
    let listed: Vec<RootObjectInfo> = objects
        .iter()
        .map(|(key, root)| match root {
            ColdRoot::Root(root) => RootObjectInfo {
                key: key.clone(),
                through: Lsn(root.through.0),
                published_through: Some(root.root_publish.through),
                version_frontier: Some(root.root_publish.frontier),
                epoch: 0,
                digest: Some(root.root_publish.root),
                system_time_through: Some(root.root_publish.t_through),
                is_birth_or_empty: false,
            },
            ColdRoot::Empty { .. } | ColdRoot::Fork(_) | ColdRoot::Imported(_) => RootObjectInfo {
                key: key.clone(),
                through: Lsn(0),
                published_through: None,
                version_frontier: None,
                epoch: 0,
                digest: None,
                system_time_through: None,
                is_birth_or_empty: true,
            },
        })
        .collect();
    let replacement = if let Some(raised) = meta.as_ref().and_then(|meta| meta.raised_floor())
        && meta.as_ref().is_some_and(|meta| !meta.placed())
        && restorable.time_micros.is_some_and(|time| time >= raised.time.0)
        && scoped_hold_floor.is_none_or(|held| held >= raised.time)
        && pin_floor.is_none_or(|held| held >= raised.time)
        && present_recovery_basis(head, newest)?
        && root_serves_pruned_floor(newest, &catalog, raised.position.min(restorable.position), raised.time).await?
        && rtdb_reclaim_ledger::seal_archive::Archive::new(store.as_ref(), domain, db, replication)
            .signed_floor(rtdb_value::coord::Version(raised.position.min(restorable.position)), newest.through, facts).await?.is_some()
    {
        let materialized_birth = if meta.as_ref().is_some_and(|meta| meta.fork_edge().is_none()) {
            objects.iter().find_map(|(key, root)| matches!(root, ColdRoot::Fork(_) | ColdRoot::Imported(_)).then(|| key.clone()))
        } else {
            None
        };
        Some(RetainedRootReplacement { through: Lsn(newest.through.0), materialized_birth })
    } else {
        None
    };
    let ranking = RootRankingInput {
        database: db,
        listed,
        roots: RootSet {
            registered_epoch: registry.epoch,
            has_live_roots: !registry.live.is_empty(),
            published: root_published,
            live: registry.walked().map(|&(through, digest)| (db, through, digest)).collect(),
            checked_head_root: None,
        },
        claimed_keys: tagged,
        pinned_roots: BTreeSet::new(),
        scoped_hold_floor,
        pin_floor,
        restorable_version: Version(restorable.position),
        restorable_time,
        replacement,
        fork_edge_roots,
        birth_roots,
        has_final_retirement: records.has_final_retirement(db).await?,
        checked_ending: None,
    };
    let retired: BTreeSet<ObjectKey> = rank_root_objects(&ranking)
        .into_iter()
        .filter_map(|(key, decision)| decision.may_delete().then_some(key))
        .collect();
    if retired.is_empty() {
        return Ok(0);
    }
    let protected = protected_roots(store.as_ref(), db).await?;
    let mut deleted = 0;
    for (key, root) in objects.iter().filter(|(key, _)| retired.contains(key)) {
        if let ColdRoot::Root(root) = root && protected.contains(&(root.root_publish.through.0, root.root_publish.root)) {
            continue;
        }
        retirement.retire(store.as_ref(), key).await?;
        deleted += 1;
    }
    Ok(deleted)
}

/// The pruned root must have become a checked recovery basis before it can replace an older one.
fn present_recovery_basis(head: &Versioned<Head>, newest: &durable_roots::RootRef) -> Result<bool> {
    let matches_checkpoint = |checkpoint: &logkeeper_contract::Checkpoint| -> Result<bool> {
        let body = ColdRoot::Root(newest.clone()).encode()?;
        Ok(checkpoint.through == newest.through && checkpoint.root == logkeeper_contract::root_digest(&body))
    };
    match &head.value {
        Head::Hot { genesis, .. } => match &genesis.predecessor {
            logkeeper_contract::Predecessor::Checkpoint(checkpoint)
            | logkeeper_contract::Predecessor::Segment { checkpoint: Some(checkpoint), .. } => matches_checkpoint(checkpoint),
            _ => Ok(false),
        },
        Head::Cold(image) => match ColdRoot::decode(&image.root)? {
            ColdRoot::Root(current) => Ok(root_identity(&current) == root_identity(newest)),
            _ => Ok(false),
        },
        Head::End { .. } => Ok(false),
    }
}

/// The read floor the newest root's `RootPublish` would have folded with no pin in force (`FoldImage::fold_publish`):
/// a pin held `read_floor` down when it was folded, and the pins still live are lowered in again by the caller, so an
/// expired one keeps nothing.
fn unpinned_floor(read_floor: Timestamp, t_through: Timestamp, meta: Option<&rtdb_fold_persisted::history::DbHead>) -> Timestamp {
    let Some(meta) = meta else { return read_floor };
    let window = i64::try_from(meta.readable_window().as_micros()).unwrap_or(i64::MAX);
    read_floor.max(Timestamp(t_through.0.saturating_sub(window)))
}

async fn lineage_protected_roots(
    store: &UnitStore, db: Uuid,
) -> Result<(BTreeSet<(u64, [u8; 32])>, BTreeSet<(u64, [u8; 32])>)> {
    let records = CollectionRecords::new(store);
    let lineage = rtdb_lineage::lineage::lineage(store, db).await?;
    let fork_edge_roots: BTreeSet<(u64, [u8; 32])> = lineage.edges.values().flat_map(|edge| edge.pinned().copied()).collect();
    let mut birth_roots = BTreeSet::new();
    for (child, reference) in lineage::birth_root_references(store, db).await? {
        let recorded = lineage::lineage(store, child).await?;
        if recorded.birth_refused() {
            lineage::refuse_birth(store, db, child).await?;
            continue;
        }
        if recorded.birth_admitted() && !lineage::admits_birth_owner(store, db, child).await? {
            lineage::release_birth_root(store, db, child).await?;
            continue;
        }
        let replaced = records.read_root_register(child).await?
            .is_some_and(|registry| registry.root_published().next().is_some());
        if !lineage::exists(store, child).await? && !lineage_secrets::has_birth(store, child).await? {
            lineage::release_birth_root(store, db, child).await?;
        } else if !replaced {
            birth_roots.insert(reference);
        }
    }
    Ok((fork_edge_roots, birth_roots))
}

/// The roots of `db` something still names by published position and top digest: its registered and pinned roots, the
/// roots its open edges and reverse birth-root references pin.
async fn protected_roots(store: &UnitStore, db: Uuid) -> Result<BTreeSet<(u64, [u8; 32])>> {
    let mut protected = BTreeSet::new();
    let records = CollectionRecords::new(store);
    if let Some(registry) = records.read_root_register(db).await? {
        protected.extend(registry.walked().copied());
    }
    let (fork_edge_roots, birth_roots) = lineage_protected_roots(store, db).await?;
    protected.extend(fork_edge_roots);
    protected.extend(birth_roots);
    Ok(protected)
}
