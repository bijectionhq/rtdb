//! Retiring superseded root objects, `db/<db>/roots/<through>`, one database at a time, as part of its collection pass.
//!
//! - The floor it retires below is bounded by the floor that the cell records, live pins, scoped holds and the published reader lease floor.
//!   While the log is open, only the time that the log itself folded ends a pin, and every folded hold counts
//!   ([`rtdb_fold_persisted::history::DbHead::live_pins`], `live_scoped_hold_floor`): a paused writer can still send a renewal
//!   that it admitted before the end, and no clock refuses it. Once the log is parked and the newest root covers its whole end,
//!   no such record can come, and a keeper witness the collector fetched itself judges them. So nothing need be written to let
//!   a parked database's expired pin or hold go.
//! - A root object is ranked by [`rtdb_reclaim::rank_root_objects`]: never the newest published root's nor the one before it, never
//!   one above the newest published, never one a registered or fork-edge root names, never one a fork child's
//!   `ForkRoot` is born on, and never the newest at or below the database's restore floor or any above it.
//!   An explicit raise can replace the old recovery and restore bases once the pruned root is the checked recovery
//!   basis, the floor's seal is archived, and the old roots have no remaining references.
//! - An object under a closed name is no root and is never ranked ([`durable_roots::read_open_root`]). It goes at the start of
//!   the pass.
//! - Which roots are published is what the registry records as published, and below the oldest of those, the root
//!   objects that have lost their upload tag. A root object written for an `RootPublish` that never landed keeps its tag,
//!   is never retired here, and leaves through that tag once its writer epoch has ended.
//! - It reads the database's root objects, mirrored admissions, registry, tags and lineage manifest, and its fork children's root
//!   reverse birth-root references.
//! - A root object that does not open is judged by its name and never by its content, which nothing here claims to know. It
//!   takes no part in the ranking of the others, and goes once a later published root that opens is at or below the restore floor
//!   ([`rtdb_reclaim::superseded_damaged`]), under the same protections.
//! - The protections are read again just before the deletions, and a read whose root object has gone restarts on the
//!   newest, which is never retired.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod root_objects_w50_step;

use rtdb_unit_store::unit_store::UnitStore;
use rtdb_fold_persisted::catalog::{BoundedCatalog, PageCache};
use rtdb_keys::lineage::ObjectNameKey;
use rtdb_reclaim::{RetainedRootReplacement, RootObjectInfo, RootRankingInput, superseded_damaged, superseded_roots};
use rtdb_storage_encoding::coord::{Lsn, Version};

use super::*;
use super::history_floor::{root_identity, root_serves_pruned_floor};
use rtdb_fold_persisted::durable_roots::{self, ColdRoot};

use rtdb_gc::{coverage::StoredGenerations, root_objects_step::{self, Reference, Unnamed}, root_objects_w41_step::{Content, inherits, is_birth_root}};

/// How many closed names one pass pays for at once.
const RESUMED_AT_ONCE: usize = 16;

/// Each irreversible close authorizes only its own continuation. Keep the
/// first error for the caller without blocking unrelated closed names.
/// It asks for no reader. Only a deletion with evidence closes a name, and a closed name never opens or takes an object again.
pub(super) async fn resume_closed(
    store: &UnitStore, retirement: &rtdb_unit_store::retirement::ObjectRetirement, names: &[ObjectKey],
) -> Result<()> {
    let mut first = None;
    for names in names.chunks(RESUMED_AT_ONCE) {
        let paid = futures::future::join_all(names.iter().map(|key| retirement.resume_if_owed(store, key))).await;
        for error in paid.into_iter().filter_map(|paid| paid.err()) { first.get_or_insert(error); }
    }
    first.map_or(Ok(()), Err)
}

/// Retires `db`'s superseded root objects; returns how many it deleted. A disposed `db`'s go with its prefixes; `names`
/// is the key of `db`'s lineage. With `before`, only root objects below that position go.
pub(super) async fn retire_root_objects(
    store: &Arc<UnitStore>, retirement: &rtdb_unit_store::retirement::ObjectRetirement,
    domain: &str, names: ObjectNameKey, cache: Arc<PageCache>, db: Uuid,
    witnessed: Option<rtdb_domain::lapse::WitnessedLower>, seen: &SeenDatabase, log: &dyn RtdbLog,
    codec: &'static dyn rtdb_fold_persisted::HeadExtension,
    before: Option<u64>,
) -> Result<usize> {
    let restorable = seen.floor();
    let records = CollectionRecords::new(store.as_ref());
    let Some(registry) = records.read_root_register(db).await? else { return Ok(0) };
    let cut = retained_cut(db, Some(&registry));
    let inventory = RootInventory::read(store.as_ref(), db, &registry).await?;
    resume_closed(store, retirement, &inventory.missing).await?;
    let Some((_, newest)) = inventory.selected() else { return Ok(0) };
    let objects = &inventory.objects;
    if !rankable(store, &records, db, domain, log).await? { return Ok(0); }
    let ranking = rank_inventory(store, domain, names, cache, db, witnessed, seen, log, codec,
        restorable, &records, newest, objects, cut).await?;
    retire_ranked(store, retirement, db, before, &records, registry, &inventory, ranking).await
}

async fn rankable(store: &UnitStore, records: &CollectionRecords<'_>, db: Uuid, domain: &str, log: &dyn RtdbLog) -> Result<bool> {
    if records.is_disposed(db).await? { return Ok(false); }
    // Root objects are kept while any generation the database still stores is uncertified (Pass D law 5).
    let rooted = super::newest_rooted(store, db).await?;
    Ok(StoredGenerations::read(store, domain, db, log, rooted).await?.stored() == Coverage::Known)
}

fn retention_floors(
    seen: &SeenDatabase, newest: &durable_roots::RootRef, witnessed: Option<rtdb_domain::lapse::WitnessedLower>,
    meta: Option<&rtdb_fold_persisted::history::DbHead>,
) -> (Option<Timestamp>, Option<Timestamp>) {
    let parked_through = match seen.state {
        State::Writing(_) => None,
        State::Parked { through, .. } | State::Closed { through } | State::Lost { through } => Some(through),
    };
    let witnessed = witnessed.filter(|_| root_objects_w50_step::is_fenced(
        parked_through.is_none(), parked_through.map_or(0, |through| through.0), newest.through.0,
    ));
    let scoped_hold_floor = meta.and_then(|meta| meta.live_scoped_hold_floor(witnessed));
    let pin_floor = meta.and_then(|meta| meta.live_pins(witnessed).map(|(_, pin)| pin.time).min());
    (scoped_hold_floor, pin_floor)
}

async fn rank_inventory(
    store: &Arc<UnitStore>, domain: &str, names: ObjectNameKey, cache: Arc<PageCache>, db: Uuid,
    witnessed: Option<rtdb_domain::lapse::WitnessedLower>, seen: &SeenDatabase, log: &dyn RtdbLog,
    codec: &'static dyn rtdb_fold_persisted::HeadExtension,
    restorable: RestorableFloor, records: &CollectionRecords<'_>, newest: &durable_roots::RootRef,
    objects: &[(ObjectKey, ColdRoot)], cut: RootSet,
) -> Result<RootRankingInput> {
    let catalog = BoundedCatalog::install(root_ref(db, newest.root_publish.through, newest.root_publish.root), store.clone(), names, cache, codec).await?;
    let meta = catalog.head_image_with(codec, &codec.inventory()?)?;
    let restorable_time = Some(Timestamp(rtdb_reclaim::kernel_step::root_restore_time(
        restorable.time_micros, catalog.fold().read_floor().0, newest.root_publish.t_through.0,
        meta.as_ref().map(|meta| meta.readable_window().as_micros()), newest.root_publish.reader_lease_floor.0,
    )));
    let (scoped_hold_floor, pin_floor) = retention_floors(seen, newest, witnessed, meta.as_ref());
    let tagged: BTreeSet<ObjectKey> = records.claims(db).await?.into_keys().collect();
    let (fork_edge_roots, birth_roots) = lineage_protected_roots(store.as_ref(), db).await?.into_value();
    let listed: Vec<RootObjectInfo> = objects.iter().map(|(key, root)| listed_root(key, root)).collect();
    let replacement = retained_replacement(store, domain, db, seen, log, newest, &catalog, meta.as_ref(),
        restorable, pin_floor, scoped_hold_floor, objects).await?;
    Ok(RootRankingInput {
        database: db,
        listed,
        roots: cut,
        claimed_keys: tagged,
        scoped_hold_floor,
        pin_floor,
        restorable_version: Version(restorable.position),
        restorable_time,
        replacement,
        fork_edge_roots,
        birth_roots,
    })
}

async fn retained_replacement(
    store: &Arc<UnitStore>, domain: &str, db: Uuid, seen: &SeenDatabase, log: &dyn RtdbLog,
    newest: &durable_roots::RootRef, catalog: &BoundedCatalog, meta: Option<&rtdb_fold_persisted::history::DbHead>,
    restorable: RestorableFloor, pin_floor: Option<Timestamp>, scoped_hold_floor: Option<Timestamp>,
    objects: &[(ObjectKey, ColdRoot)],
) -> Result<Option<RetainedRootReplacement>> {
    let Some(meta) = meta else { return Ok(None) };
    let Some((required, time)) = replacement_cut(meta, restorable, pin_floor, scoped_hold_floor) else { return Ok(None) };
    if !replacement_ready(store, domain, db, seen, log, newest, catalog, required, time).await? { return Ok(None); }
    let materialized_birth = materialized_birth(objects, meta.fork_edge().is_some());
    // The ranking honours this only while its own scan selects the same publication.
    Ok(Some(RetainedRootReplacement { basis: root_identity(newest), materialized_birth }))
}

async fn replacement_ready(
    store: &Arc<UnitStore>, domain: &str, db: Uuid, seen: &SeenDatabase, log: &dyn RtdbLog,
    newest: &durable_roots::RootRef, catalog: &BoundedCatalog, required: u64, time: Timestamp,
) -> Result<bool> {
    if !present_recovery_basis(seen, newest)? { return Ok(false); }
    if !root_serves_pruned_floor(newest, catalog, required, time).await? { return Ok(false); }
    if rtdb_reclaim_ledger::seal_archive::Archive::new(store.as_ref(), domain, db, log)
        .home(Version(required), newest.through).await?.is_none() {
        return Ok(false);
    }
    Ok(true)
}

fn replacement_cut(
    meta: &rtdb_fold_persisted::history::DbHead, restorable: RestorableFloor, pin_floor: Option<Timestamp>, scoped_hold_floor: Option<Timestamp>,
) -> Option<(u64, Timestamp)> {
    let raised = meta.raised_floor()?;
    let required = rtdb_reclaim::history::replacement_version(
        raised.position, raised.time.0, meta.placed(), restorable.position, restorable.time_micros,
        pin_floor.map(|pin| pin.0), scoped_hold_floor.map(|held| held.0),
    )?;
    Some((required, raised.time))
}

fn materialized_birth(objects: &[(ObjectKey, ColdRoot)], has_edge: bool) -> Option<ObjectKey> {
    objects.iter().find_map(|(key, root)| {
        root_objects_w50_step::replaces_birth(has_edge, inherits(content_of(root))).then(|| key.clone())
    })
}

async fn retire_ranked(
    store: &Arc<UnitStore>, retirement: &rtdb_unit_store::retirement::ObjectRetirement, db: Uuid, before: Option<u64>,
    records: &CollectionRecords<'_>, registry: RootRegister, inventory: &RootInventory, ranking: RootRankingInput,
) -> Result<usize> {
    let mut deleted = 0;
    let damaged = damaged_candidates(inventory, &ranking, db);
    for superseded in superseded_roots(&ranking).into_iter().chain(damaged) {
        let key = superseded.object().clone();
        if !root_objects_step::below_cut(before, durable_roots::root_key_position(db, &key).map(|at| at.0)) { continue; }
        let Some(count) = retire_candidate(store, retirement, db, records, &registry, &key, superseded).await? else { break };
        deleted += count;
    }
    Ok(deleted)
}

fn damaged_candidates<'a>(
    inventory: &'a RootInventory, ranking: &'a RootRankingInput, db: Uuid,
) -> impl Iterator<Item = rtdb_reclaim::Superseded> + 'a {
    inventory.damaged.iter()
        .filter_map(move |(key, _)| superseded_damaged(ranking, key.clone(), durable_roots::root_key_identity(db, key)))
}

/// A changed register invalidates the remaining ranking. A held candidate only skips its own removal.
async fn retire_candidate(
    store: &Arc<UnitStore>, retirement: &rtdb_unit_store::retirement::ObjectRetirement, db: Uuid,
    records: &CollectionRecords<'_>, registry: &RootRegister, key: &ObjectKey, superseded: rtdb_reclaim::Superseded,
) -> Result<Option<usize>> {
    // An intervening observation can change the ranking and the restore basis,
    // even if the candidate itself was never retained.
    let probe = RetirementProbe::begin(store.as_ref(), key).await?;
    // A claim is released only once the register holds its root, so the register is read after the claims.
    let claims = records.claims_listing(db).await?;
    if claims.contains_key(key) { return Ok(Some(0)); }
    let current = Dated::read(records.read_root_register(db)).await?;
    if current.as_ref() != Some(registry) { return Ok(None); }
    let lineage = lineage_protected_roots(store.as_ref(), db).await?;
    let claimed = claims.with(claims.contains_key(key));
    let register_kept = current.map(|current| current.as_ref() == Some(registry));
    let Some(unneeded) = superseded.unneeded(&claimed, &register_kept, &lineage) else { return Ok(Some(0)) };
    close_ranked(store, retirement, key, probe, unneeded).await.map(Some)
}

async fn close_ranked(
    store: &UnitStore, retirement: &rtdb_unit_store::retirement::ObjectRetirement, key: &ObjectKey,
    probe: RetirementProbe, unneeded: rtdb_reclaim::Unneeded,
) -> Result<usize> {
    if !probe.close_after(store, unneeded).await? { return Ok(0); }
    // Withdraw the recovery copy first so neither region keeps a root that names a deleted file.
    retirement.retire(store, key).await?;
    Ok(1)
}

fn content_of(root: &ColdRoot) -> Content {
    match root {
        ColdRoot::Root(_) => Content::Published,
        ColdRoot::Empty { .. } => Content::Empty,
        ColdRoot::Fork(_) => Content::Forked,
        ColdRoot::Imported(_) => Content::Imported,
    }
}

/// A root object as the ranking reads it.
fn listed_root(key: &ObjectKey, root: &ColdRoot) -> RootObjectInfo {
    let is_birth_or_empty = is_birth_root(content_of(root));
    match root {
        ColdRoot::Root(root) => RootObjectInfo {
            key: key.clone(),
            through: Lsn(root.through.0),
            published_through: Some(root.root_publish.through),
            version_frontier: Some(root.root_publish.frontier),
            epoch: 0,
            digest: Some(root.root_publish.root),
            system_time_through: Some(root.root_publish.t_through),
            is_birth_or_empty,
        },
        ColdRoot::Empty { .. } | ColdRoot::Fork(_) | ColdRoot::Imported(_) => RootObjectInfo {
            key: key.clone(),
            through: Lsn(0),
            published_through: None,
            version_frontier: None,
            epoch: 0,
            digest: None,
            system_time_through: None,
            is_birth_or_empty,
        },
    }
}

/// The pruned root must have become a checked recovery basis before it can replace an older one.
fn present_recovery_basis(seen: &SeenDatabase, newest: &durable_roots::RootRef) -> Result<bool> {
    let Some(root) = seen.root.as_ref().filter(|_| !seen.ended()) else { return Ok(false) };
    names_image(root.cursor().through(), &root.digest(), newest)
}

/// Whether a cut at `through` that states `digest` is the one of `newest`.
fn names_image(through: rtdb_storage_encoding::coord::Lsn, digest: &[u8; 32], newest: &durable_roots::RootRef) -> Result<bool> {
    let body = ColdRoot::Root(newest.clone()).encode()?;
    let same_root = *digest == rtdb_log::root_digest(&body);
    Ok(root_objects_step::is_checkpoint(through.0, newest.through.0, same_root))
}

/// The roots that open fork edges pin and those that births name, from the whole list of births.
pub(super) async fn lineage_protected_roots(
    store: &UnitStore, db: Uuid,
) -> Result<Listing<(BTreeSet<(u64, [u8; 32])>, BTreeSet<(u64, [u8; 32])>)>> {
    let lineage = Dated::read(rtdb_unit_store::lineage::lineage(store, db)).await?;
    let fork_edge_roots: BTreeSet<(u64, [u8; 32])> = lineage.edges.values().flat_map(|edge| edge.pinned().copied()).collect();
    let references = lineage::birth_root_references(store, db).await?;
    let mut birth_roots = BTreeSet::new();
    for (&child, &reference) in references.iter() {
        if protects_birth_root(store, db, child).await? { birth_roots.insert(reference); }
    }
    // A child whose reference is gone still reads the root that its register names. One whose register is gone too names none, and any
    // root could be its own.
    let unreferenced = lineage::births_without_reference(store, db, &references.keys().copied().collect()).await?;
    for birth in unreferenced.iter() { birth_roots.extend(unreferenced_birth_root(store, db, birth).await?); }
    Ok(unreferenced.with((fork_edge_roots, birth_roots)).joined(references.since()).joined(lineage.since()))
}

/// Whether `child` still reads through the reference that it left on a root of `db`. This settles a birth that ended, which
/// takes its reference away.
async fn protects_birth_root(store: &UnitStore, db: Uuid, child: Uuid) -> Result<bool> {
    if lineage::lineage(store, child).await?.birth_refused() {
        lineage::refuse_birth(store, db, child).await?;
        return Ok(false);
    }
    if lineage::release_birth_root(store, db, child).await? { return Ok(false); }
    let replaced = CollectionRecords::new(store).has_published_root(child).await?;
    let refusal = refuse_unrecorded(store, db, child).await?;
    Ok(birth_reference_kept(db, child, root_objects_step::reference_of(refusal, replaced)))
}

fn birth_reference_kept(db: Uuid, child: Uuid, reference: Reference) -> bool {
    match reference {
        Reference::Read => true,
        Reference::Orphaned => {
            tracing::warn!(database = %db, %child,
                "Keeping a catalog for a born child that lost its lineage register and its birth record; no pass can release it");
            true
        }
        Reference::Unread => false,
    }
}

/// Refuses the birth of a child that has neither record, and says whether that was admitted. `None`: the child has one.
///
/// A birth writes its record before its reference, so none is under way. The id is spent all the same before the reference
/// goes, and no attempt can record a parent after that. A stored root says that the child was born and both records were
/// lost. It is not refused then, and it still reads through the reference.
async fn refuse_unrecorded(store: &UnitStore, db: Uuid, child: Uuid) -> Result<Option<bool>> {
    if lineage::exists(store, child).await? || birth_records::has_birth(store, child).await? { return Ok(None); }
    lineage::refuse_birth(store, db, child).await.map(Some)
}

/// The root of `db` that a child without a reference still reads.
async fn unreferenced_birth_root(store: &UnitStore, db: Uuid, birth: &lineage::LiveBirth) -> Result<Option<(u64, [u8; 32])>> {
    let replaced = CollectionRecords::new(store).has_published_root(birth.child).await?;
    let named = birth.catalog.map(|root| (root.owner == db, (root.at, root.digest)));
    root_objects_step::unreferenced_root(replaced, named).map_err(|Unnamed| Anomaly::from_code(
        rtdb_unit_contract::errors::LINEAGE_REGISTER_LOST, format!("No record names the catalog that {} was born on", birth.child),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Two children left a reference and neither record. One has a stored root, so it was born and still reads the catalog.
    #[tokio::test]
    async fn a_born_child_that_lost_its_records_still_protects_its_birth_root() {
        let store = rtdb_unit_store::memory::units();
        let [parent, born, stopped] = [1, 2, 3].map(Uuid::from_u128);
        lineage::reference_birth_root(&store, parent, born, 7, [9; 32]).await.unwrap();
        lineage::reference_birth_root(&store, parent, stopped, 8, [8; 32]).await.unwrap();
        rtdb_unit_store::passthrough::Passthrough::birth_root(born).unwrap()
            .write(&store, bytes::Bytes::from_static(b"birth")).await.unwrap();

        let (_, birth_roots) = lineage_protected_roots(&store, parent).await.unwrap().into_value();
        assert_eq!(birth_roots, BTreeSet::from([(7, [9; 32])]));
        assert_eq!(lineage::birth_root_reference(&store, parent, stopped).await.unwrap(), None);
    }

    /// Unrun. The reference is gone, and the register of the child still names the root.
    #[tokio::test]
    async fn a_root_stays_for_a_child_whose_reference_was_lost() {
        let store = rtdb_unit_store::memory::units();
        let [parent, child] = [1, 2].map(Uuid::from_u128);
        birth_records::write_birth(&store, parent, parent).await.unwrap();
        birth_records::write_birth(&store, child, parent).await.unwrap();
        let root = rtdb_lineage::NamedRoot { owner: parent, at: 7, digest: [9; 32] };
        let born_on = rtdb_lineage::BornOn { source: rtdb_lineage::Inherits::Root(root), borrowed: Some(root) };
        lineage::record_child(&store, parent, child, rtdb_lineage::Birth::Fork { at: 7, as_of: None }, None, born_on).await.unwrap();
        let (_, birth_roots) = lineage_protected_roots(&store, parent).await.unwrap().into_value();
        assert_eq!(birth_roots, BTreeSet::from([(7, [9; 32])]));
    }
}
