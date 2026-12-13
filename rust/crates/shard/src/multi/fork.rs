//! Fork and restore of a database of more than one shard (SHARD-v1 §8, CONVERGENCE R2.3 ruling 1).
//!
//! - A fork at `c` is taken from roots: every shard first flushes to a frontier at or above `c`, as IDEAL already
//!   requires of home's root (`through ≥ c`). The child is born at N = 1: its Logkeeper basis is `RootBasis::Fork` on
//!   home's checkpoint (today's `ForkOrigin`), its fold metadata carries no placement
//!   (`DbHead::fork_child`), and its catalog lists each parent shard's root, read under the child's cap like every
//!   file it inherits. It inherits no shard log record, so Logkeeper's single-parent fork and `masking_base` stay as
//!   they are.
//! - A restore is home's global `Restored` record (V6), which every shard applies before any later version. The procedure that
//!   leads to it, the pause, the flush, the cut and the census, is [`crate::Sharded`]'s (SHARD-v2 R60 §4).
//!
//! - R60 P1 §4: the child's catalog composes home's image with every `P*` owner's root at one `u = w` by owned-cells masks
//!   ([`child_catalog`]), lists no shard root, and its head-meta is every listing's at the cut ([`birth_head`]).
//!
//! At N = 1 no shard is listed: the child's catalog is home's image as today, and a restore is today's.

use crate::HeadPlacement as _;
use crate::shard_placement::{PlacementChange, ShardPlacement};
use std::{collections::BTreeMap, sync::Arc};

use rtdb_format::{log_record::shard::ShardId, trie::TrieConfig};
use rtdb_fold_persisted::{
    HeadExtension,
    catalog::{BoundedCatalog, ComposedBirth, ShardRoot, database_id, publish::ForkEdge},
    head::HeadState,
    history::{BirthRoot, DbHead},
    live::LiveIndex,
    meta::{ForkCap, HeadLimits},
};
use rtdb_tx::typed::placer::Locator;
use rtdb_value::{
    cell::CellMask, coord::{Lsn, SpaceId, TimedCut, Version}, error::{Anomaly, Result}, id::TableRef, position::{TransactionKey, TxId},
    timestamp::Timestamp,
};

use crate::{Bound, Home, ShardFlush, ShardWriter};
use crate::multi::registered_roots::RegisteredHomeRoot;
use rtdb_fold_persisted::durable_roots::retained::RegisteredRetainedRoot;

/// The code of the refusal of a fork at a version some shard's newest root does not reach, where no writer of that
/// shard was given to flush it.
pub const FORK_UNFLUSHED: &str = "rtdb.shard/fork-unflushed";

/// The frontier a fork at `c` needs of `shard`'s root (SHARD-v2 R60 P1 §4): `c`, or the shard's last adopted `Place` where that
/// is later. A root below the `Place` that gave the shard its cells lists the files of its giver's base by reference without
/// the cells' rows the shard adopted since, so Lemma A answers those cells from it only at or above that `Place`.
pub fn fork_frontier(placement: &ShardPlacement, shard: ShardId, c: Version) -> Version {
    fork_frontier_at(placement, shard, c, Version(placement.version()))
}

/// [`fork_frontier`] of a birth at `u` read from a map that may have moved on since: `c`, or the last `Place` the shard adopted
/// at or below `u` where that is later. A `Place` above `u` gave it nothing the birth reads.
pub fn fork_frontier_at(placement: &ShardPlacement, shard: ShardId, c: Version, u: Version) -> Version {
    Version(placement.adopted_places(shard).filter(|place| *place <= u.0).max().unwrap_or(0).max(c.0))
}

/// The shards other than home that own a place and whose root `listed` names no frontier at or above [`fork_frontier`]: those a
/// fork at `c` flushes first.
pub fn shards_to_flush(placement: &ShardPlacement, listed: &[ShardRoot], c: Version) -> Vec<ShardId> {
    placement.shards()
        .filter(|&shard| !placement.ranges_of(shard).is_empty())
        .filter(|&shard| !listed.iter().any(|root| root.shard == shard && root.frontier >= fork_frontier(placement, shard, c)))
        .collect()
}

/// Every placed shard's root a fork at `c` lists (SHARD-v1 §8 "Fork at c"): its listed root where that reaches [`fork_frontier`],
/// `c` or the shard's last adopted `Place` (SHARD-v2 R60 P1 §4), otherwise the root `flush` publishes for its writer in `writers`
/// through it. Refuses [`FORK_UNFLUSHED`] where a
/// shard's root falls short and no writer of it is given, or its flush did not reach `c`.
pub async fn roots_for_fork(
    placement: &ShardPlacement, flush: &dyn ShardFlush, writers: &mut [ShardWriter], listed: &[ShardRoot], c: Version,
) -> Result<Vec<ShardRoot>> {
    let unflushed = || Anomaly::from_code(crate::errors::FORK_UNFLUSHED,
        "A shard's newest root does not reach the fork's version; flush it and fork again");
    let lagging = shards_to_flush(placement, listed, c);
    let mut roots = Vec::new();
    for shard in placement.shards().filter(|&shard| !placement.ranges_of(shard).is_empty()) {
        if !lagging.contains(&shard) {
            roots.extend(listed.iter().filter(|root| root.shard == shard).max_by_key(|root| root.frontier).cloned());
            continue;
        }
        let writer = writers.iter_mut().find(|writer| writer.shard() == shard).ok_or_else(unflushed)?;
        let needed = fork_frontier(placement, shard, c);
        let root = flush.flush(writer, needed).await?;
        if root.shard != shard || root.frontier < needed {
            return Err(unflushed());
        }
        roots.push(root);
    }
    Ok(roots)
}

/// One listing of a birth at N > 1 other than home's image (SHARD-v2 R60 P1 §4): the root of `shard`, an owner at the birth's
/// one `u`, installed as its head, and its share, the cells it owns at `u`.
#[derive(Clone)]
pub struct OwnerListing {
    pub shard: ShardId,
    pub root: ShardRoot,
    pub head: HeadState,
    pub share: CellMask,
}

/// The listings of a fork at `c` other than home's image (SHARD-v2 R60 P1 §4, u = w): every owner other than home that holds a
/// cell at `u`, the version of `placement`, the current one, with the newest of `roots` that reaches its [`fork_frontier`],
/// installed through `home`, home's head at rest, and its cells at `u` as its share. Refused [`FORK_UNFLUSHED`] where such an owner
/// lists no root reaching it: a child born short of one would miss that owner's rows below `c`. None at N = 1.
pub(crate) async fn birth_listings(home: &HeadState, roots: &RegisteredHomeRoot, placement: &ShardPlacement, c: Version) -> Result<Vec<OwnerListing>> {
    birth_listings_at(home, roots, placement, c, Version(placement.version())).await
}

/// [`birth_listings`] at the birth's one `u` read from a map that may have moved on since (SHARD-v2 R60 P1 §4): every owner other
/// than home that held a cell at `u`, its cells at `u` as its share, with the newest of `roots` reaching `c` and the last `Place` it
/// adopted at or below `u`. A child's deadline state is composed after its catalog, from home's head as it stands then, and reads
/// each listing at the birth's `u`, never at the map's head. Refused [`FORK_UNFLUSHED`] as [`birth_listings`] is, and
/// `PLACEMENT_TRIMMED` where the trail no longer reaches `u`.
pub(crate) async fn birth_listings_at(
    home: &HeadState, roots: &RegisteredHomeRoot, placement: &ShardPlacement, c: Version, u: Version,
) -> Result<Vec<OwnerListing>> {
    let mut listings = Vec::new();
    for shard in placement.shards().filter(|&shard| shard != ShardId::HOME) {
        let share = CellMask::of(placement.cells_of_at(shard, u.0)?);
        if share.is_empty() {
            continue;
        }
        let needed = fork_frontier_at(placement, shard, c, u);
        let root = roots.listings().filter(|root| root.root().shard == shard && root.root().frontier >= needed)
            .max_by_key(|root| (root.root().frontier, root.root().through))
            .ok_or_else(|| Anomaly::from_code(crate::errors::FORK_UNFLUSHED,
                format!("Shard {} lists no root reaching the fork's version; flush it and fork again", shard.0)))?;
        let head = root.head(home).await?;
        listings.push(OwnerListing { shard, root: root.root().clone(), head, share });
    }
    Ok(listings)
}

/// The fork child's catalog (SHARD-v2 R60 P1 §4, `compose(Birth)` at one u): `parent`, home's image at the birth's root, composed
/// with every `P*` owner's root of `owners` at its share ([`BoundedCatalog::compose_birth`]) under the child's id `child` at
/// `at`, the root's physical position. Each file is read at the union of its listings' masks within their shares; the result lists no
/// shard root and no place, keeps Home-prefix anchors, and its `cap_floor` is the highest data-through of every file composed.
/// With no owner, no place and no listed root, the parent's image is reused and its open re-identifies it for the fork.
pub async fn child_catalog(parent: &BoundedCatalog, owners: &[OwnerListing], child: SpaceId, at: Lsn) -> Result<ComposedBirth> {
    if owners.is_empty() && parent.places().is_none() && parent.shard_roots().is_empty() && parent.anchor_table().is_empty() {
        return Ok(ComposedBirth { catalog: parent.clone(), cap_floor: Version(0) });
    }
    let listed: Vec<(&BoundedCatalog, CellMask)> = owners.iter()
        .map(|owner| (owner.head.catalog().as_ref(), owner.share.clone()))
        .collect();
    parent.compose_birth(child, child_birth_version(at), &listed).await
}

/// Whether the listing of `shard` held a cell of the logical place `name` of `table` at `u` (SHARD-v2 R60 P1 §4, K-b): one of the
/// place's owners in `placement` at `u`, located by `locator`. A place at `Home` is home's. The caller has checked that the map's
/// trail reaches `u`, so a trimmed trail never reads as a holder.
fn holds_place(placement: &ShardPlacement, locator: &Locator, shard: ShardId, table: &TableRef, name: &[u8], u: Version) -> bool {
    placement.owner_shards_at(locator.place(table, name), u.0).is_ok_and(|owners| owners.contains(&shard))
}

/// What a birth at N > 1 names of its parent (SHARD-v2 R60 P1 §4): the parent database, its root of roots the child is born on, at
/// `at` with top-page digest `root`, the cut the child reads it at, and `capped`, the version on the parent's line through which the
/// child's cap judges every inherited file: a file's data-through is a version, and `at` a log position of home's log, which lies
/// below the line's versions once owners other than home were granted any. `D′` caps at the root of roots' version frontier, below
/// `F′`, where its own line starts (SHARD-v2 R60 RV2); a fork child caps at its root of roots' version frontier too
/// ([`root_frontier`]), and its own line starts above it ([`DbHead::fork_line_start`]), never at its log position past `at`.
///
/// [`DbHead::fork_line_start`]: rtdb_fold_persisted::history::DbHead::fork_line_start
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BirthPoint {
    pub parent: uuid::Uuid,
    pub at: Lsn,
    pub root: [u8; 32],
    pub cut: TimedCut,
    pub capped: Version,
    /// The greatest head time over every head used to resolve the cut, used to stamp the child head and catalog.
    pub root_time: Timestamp,
}

/// The child starts on the physical coordinate of its parent's checkpoint (SHARD-v2 R60 P1 §4).
/// Its subsequent frames may be offset above the parent's version cap.
pub(super) fn child_birth_version(at: Lsn) -> Version {
    Version(at.0)
}

/// The version frontier of the images a fork child inherits (SHARD-v2 R60 P1 §4).
pub(crate) fn root_frontier(home: &HeadState, owners: &[OwnerListing]) -> Version {
    owners.iter().map(|owner| owner.head.cut().basis.version())
        .fold(home.cut().basis.version(), Version::max)
}

/// Refuses [`FORK_UNFLUSHED`] a birth whose composed files hold data through a version above `capped`, the version its cap judges
/// inherited files through (SHARD-v2 R60 P1 §4, RV2): both are versions of the parent's line, never a log position.
pub(crate) fn require_capped(cap_floor: Version, capped: Version) -> Result<()> {
    if cap_floor > capped {
        return Err(Anomaly::from_code(crate::errors::FORK_UNFLUSHED,
            "An owner's root holds rows above the parent's root of roots; publish it and fork again"));
    }
    Ok(())
}

/// The fork child's head at birth (SHARD-v2 R60 P1 §4, u = w): the composed catalog [`child_catalog`] answered, re-stamped for
/// the child as a fork's open stamps home's image, and fold metadata from home's at the cut ([`DbHead::fork_child_at_root`]) with:
///
/// - the cut's cap at the root's version frontier, which every composed file lies under: `cap_floor` above the root is refused
///   [`FORK_UNFLUSHED`], since the child's own versions start there and a cap above them would cap the child's own files;
/// - its kept counts the sum of every listing's partial as of `u` through the cut, each read only at the places it held a
///   cell of at `u` (K-b); at `u = w` no carry lies above `u`, so the as-of view is the head view;
/// - its grouped expiry residues every listing's, through the cut, at the places it held at `u`;
/// - its purge frontiers the lowest each listing records (RE5(b)), which the child's re-purge reads before it serves;
/// - its generation floors the highest each listing records (R80), never lower than any owner's admission floor;
/// - Home-prefix anchor rows inherited from home's image, with fresh scope registration, text epochs, staging and held answers.
///
/// The census is not composed here: the child's census at the cut is rebuilt over this head, reading each file through its
/// mask, as a capped shared birth rebuilds its own ([`rtdb_writer::Forks::composed_birth`]).
#[allow(clippy::too_many_arguments)]
pub fn birth_head(
    home: &HeadState, owners: &[OwnerListing], composed: ComposedBirth, placement: &ShardPlacement, locator: &Locator,
    point: BirthPoint, child: uuid::Uuid, limits: HeadLimits,
) -> Result<HeadState> {
    let head = birth_head_at(home, owners, composed, placement, locator, point, child, limits, Version(placement.version()))?;
    if placement.is_absent() && owners.is_empty() {
        return Ok(head);
    }
    admit_placed_birth(head)
}

pub(super) fn admit_placed_birth(head: HeadState) -> Result<HeadState> {
    let meta = crate::PlacedHead::admit_birth(&head.meta)?;
    Ok(head.with_meta(Arc::new(meta)))
}

/// [`birth_head`] at the birth's one `u` (SHARD-v2 R60 P1 §4): `w`, the current placement version, for a fork; `C` for D′, the
/// successor of a lost home ([`crate::multi::loss::home_loss::successor_head`]), whose kept counts are each listing's as of `C` with the holder
/// filter at `C` (K-b), carries above `C` excluded. A trail trimmed below `u` is refused `PLACEMENT_TRIMMED`.
#[allow(clippy::too_many_arguments)]
pub fn birth_head_at(
    home: &HeadState, owners: &[OwnerListing], composed: ComposedBirth, placement: &ShardPlacement, locator: &Locator,
    point: BirthPoint, child: uuid::Uuid, limits: HeadLimits, u: Version,
) -> Result<HeadState> {
    placement.owner_at(rtdb_value::cell::Cell::Home, u.0)?;
    let BirthPoint { parent, at, root, cut, capped, root_time } = point;
    // The cap and the files it judges are on the version line: `capped`, never home's log position `at`.
    require_capped(composed.cap_floor, capped)?;
    let edge = ForkEdge { predecessor: database_id(parent), through: at, evidence: root };
    let base = DbHead::fork_child_at_root(
        &home.meta, *parent.as_bytes(), *child.as_bytes(), at, BirthRoot { version: capped, time: root_time },
        Some(cut), edge, limits,
    ).and_then(|child| crate::PlacedHead.inherit_birth_anchors(&home.meta, child))?;
    let cap = ForkCap { at: capped.0, position: cut.basis.position(), system_time: cut.system_time };
    let through = (cut.system_time, cut.basis.position());
    let held = |shard: ShardId| move |table: &TableRef, name: &[u8]| holds_place(placement, locator, shard, table, name, u);
    let home_holds = held(ShardId::HOME);
    let owner_holds: Vec<_> = owners.iter().map(|owner| held(owner.shard)).collect();
    let mut kept: Vec<(&DbHead, &dyn Fn(&TableRef, &[u8]) -> bool)> = Vec::with_capacity(owners.len() + 1);
    kept.push((home.meta.as_ref(), &home_holds));
    for (owner, holds) in owners.iter().zip(&owner_holds) {
        kept.push((owner.head.meta.as_ref(), holds));
    }
    let mut meta = base.with_birth_cap(cap).with_birth_kept_counts(&kept, u, through).without_grouped_carries();
    for (listing, holds) in &kept {
        meta = meta.with_birth_grouped_carries(listing, |table, name| holds(table, name), cut, u)?;
    }
    let frontiers: Vec<&DbHead> = kept.iter().map(|(listing, _)| *listing).collect();
    let meta = meta.with_birth_purge_frontiers(&frontiers);
    let meta = meta.with_inherited_custody_edep(cut.basis.version(), frontiers.iter().map(|listing| listing.index().as_ref()))?;
    // R80: the birth's generation floors are the maximum of every listing's register, home's and each owner's, so no owner
    // the composition reads can carry a lower admission floor into the child (or into D′, the successor of a lost home) than
    // the one a raise or an exact purge it folded set; the fork's own inheritance from home's image is one term of the join.
    let meta = frontiers.iter().fold(meta, |meta, listing| meta.with_generation_floors(listing.generation_floors()));
    // R84 F1 and F2: these source images hold the head registers independently of the birth's row cut.
    let meta = meta.with_inherited_fence_floors(frontiers.iter().map(|listing| listing.fence_floors()))?;
    let catalog = composed.catalog.with_published(root_time, home.meta.readable_window(), None);
    let tx_id = i64::try_from(at.0).map(TxId)
        .map_err(|_| Anomaly::from_code(crate::errors::FORK_UNFLUSHED, "The fork position exceeds the transaction id range"))?;
    let live = LiveIndex::new(Some(TransactionKey { tx_id, system_time: meta.head().system_time }), TrieConfig::default());
    HeadState::from_parts(catalog, Arc::new(meta), live, home.snapshot().lineage_keys().clone())
}

/// The owner databases a birth at N > 1 references (SHARD-v2 R60 P1 §6): every database whose own stream an owner of the parent
/// writes now and every one that held one and is not yet collected, since a composed file lies in any of them by reference.
pub fn birth_owner_databases(placement: &ShardPlacement) -> std::collections::BTreeSet<uuid::Uuid> {
    let owners = placement.owner_databases();
    owners.current.into_iter().chain(owners.retired).collect()
}

/// Every listing of `home`, a root of roots loaded with no shard runtime (SHARD-v2 R60 P1 §8): home's own head first, then each
/// owner's root it lists, installed through it.
async fn listed_heads(home: &HeadState, registered: &RegisteredHomeRoot) -> Result<Vec<(ShardId, HeadState)>> {
    let mut heads = vec![(ShardId::HOME, home.clone())];
    for root in registered.listings() {
        heads.push((root.root().shard, root.head(home).await?));
    }
    Ok(heads)
}

/// The cut at `from` on the version line of `database`, whose root `home` is a root of roots loaded with no shard runtime that still
/// places owners other than home (SHARD-v2 R60 P1 §8): resolved over home's head and every owner's root it lists
/// ([`crate::multi::sharded::line_cut`]), as an awake fork resolves it over every owner's head.
pub async fn listed_cut(
    home: &HeadState, root: RegisteredRetainedRoot, from: rtdb_fold_persisted::persisted::history::ForkFrom,
    buffers: &Arc<rtdb_unit_store::cache::BufferPool>,
) -> Result<TimedCut> {
    let registered = RegisteredHomeRoot::open(home.catalog(), root).await?;
    let home = registered.head(home)?;
    crate::multi::sharded::line_cut(root.database(), from, &listed_heads(&home, &registered).await?, buffers).await
}

/// The birth of `child` at `from` composed from `home`, the root of roots of `parent` published at `root` (its position and
/// top-page digest), loaded with no shard runtime, that still places owners other than home (SHARD-v2 R60 P1 §4, §8): a database
/// of shards whose writer runs on another node, or none. The cut is resolved on the line over every listed root ([`listed_cut`]);
/// `P*` is the root's own placement, `u` its version, the last placement the root folded; each owner's listed root must reach
/// its [`fork_frontier`], or the fork is refused [`FORK_UNFLUSHED`] ([`birth_listings`]), since the owner's rows above it lie
/// only in its own log, which a woken runtime flushes. Composed as an awake fork's birth is ([`child_catalog`], [`birth_head`]),
/// and the child references every owner database the root's trail names (§6).
#[allow(clippy::too_many_arguments)]
pub async fn compose_listed(
    home: &HeadState, child: uuid::Uuid, from: rtdb_fold_persisted::persisted::history::ForkFrom,
    root: RegisteredRetainedRoot, buffers: &Arc<rtdb_unit_store::cache::BufferPool>, limits: HeadLimits,
) -> Result<rtdb_writer::ComposedChild> {
    let parent = root.database();
    let registered = RegisteredHomeRoot::open(home.catalog(), root).await?;
    let home = &registered.head(home)?;
    let heads = listed_heads(home, &registered).await?;
    let cut = crate::multi::sharded::line_cut(parent, from, &heads, buffers).await?;
    let root_time = heads.iter().map(|(_, head)| head.cut().system_time).fold(home.cut().system_time, Timestamp::max);
    let placement = home.meta.shard_placement().clone();
    let (at, digest) = root.identity();
    let listings = birth_listings(home, &registered, &placement, cut.basis.version()).await?;
    let composed = child_catalog(home.catalog(), &listings, database_id(child), at).await?;
    let locator = Locator::new(home, rtdb_tx::typed::placer::declared_place);
    let point = BirthPoint { parent, at, root: digest, cut, capped: root_frontier(home, &listings), root_time };
    let head = birth_head(home, &listings, composed, &placement, &locator, point, child, limits)?;
    Ok(rtdb_writer::ComposedChild { at, root: digest, cut, head, owners: birth_owner_databases(&placement) })
}

/// Judges every custody root's reaction state at `cut` before a restore of shards begins its record (SHARD-v2 R73 at N > 1, R60 §4),
/// and answers the handoffs whose custody the restored checkpoints do not hold, which [`recarry_reaction_custody`] rebuilds once
/// every root adopted its checkpoint. Refused `rtdb.shard/reaction-restore-inexact` where an enrollment applied at or below the cut
/// is in no checkpoint there, or an owner whose custody lies in its own database runs on no writer here; a placement trail trimmed
/// below a checkpoint is refused `PLACEMENT_TRIMMED`.
///
/// A restore in place keeps the database's layout (R60 §7.1): the state at `cut` is laid out under the current placement. A `Place`
/// moves custody by its receiver's head CAS ([`ShardWriter::carry_slots`]), which records no checkpoint, so every `Place` above a
/// receiver's checkpoint (or above the cut, for a receiver with none) moved custody its restored root does not hold: it is
/// answered, in version order, to be carried again from its givers' restored roots.
pub(crate) async fn require_exact_reactions(home: &Arc<Home>, writers: &[ShardWriter], cut: Version) -> Result<Vec<PlacementChange>> {
    let mut bases = vec![(ShardId::HOME, crate::ShardPort::reaction_restore_basis(home.as_ref(), cut).await?)];
    for writer in writers {
        bases.push((writer.shard(), writer.reaction_restore_basis(cut).await?));
    }
    if bases.iter().all(|(_, basis)| basis.is_none()) {
        return Ok(Vec::new());
    }
    let placement = home.placement();
    let here: std::collections::BTreeSet<ShardId> = writers.iter().map(ShardWriter::shard).collect();
    if let Some((absent, _)) = placement.own_streams().find(|(shard, _)| !here.contains(shard) && !placement.ranges_of(*shard).is_empty()) {
        return Err(reaction_restore_inexact(absent, "An owner whose reaction custody lies in its own database runs on no writer here"));
    }
    let mut checkpoints = BTreeMap::new();
    for (shard, basis) in bases {
        let Some(basis) = basis else { continue };
        if basis.unrecorded {
            return Err(reaction_restore_inexact(shard, "An enrollment applied at or below the cut is in no reaction checkpoint there"));
        }
        let from = basis.checkpoint.unwrap_or(cut);
        // A trail trimmed below `from` is refused `PLACEMENT_TRIMMED`, never judged without it.
        placement.owner_at(rtdb_value::cell::Cell::Home, from.0)?;
        checkpoints.insert(shard, from);
    }
    let after = checkpoints.values().copied().min().unwrap_or(cut).min(cut);
    placement.owner_at(rtdb_value::cell::Cell::Home, after.0)?;
    Ok(placement.changes(after.0, u64::MAX).into_iter()
        .filter(|change| change.version > checkpoints.get(&change.to.shard).copied().unwrap_or(cut).0)
        .collect())
}

/// Carries again, in version order, the reaction custody each of `changes` moved (SHARD-v2 R73 at N > 1, R60 §4), once every root
/// adopted its exact checkpoint at the cut: each giver's enrollments join the receiver's root, then its slots of the moved places
/// the receiver reconciles with its own, exactly as the handoff carried them ([`ShardWriter::carry_slots`]). The givers' roots are
/// their restored ones, so the receiver holds the custody at the cut, laid out under the current placement. Idempotent: run again,
/// the joins and reconciliations change nothing.
pub(crate) async fn recarry_reaction_custody(home: &Arc<Home>, writers: &[ShardWriter], changes: Vec<PlacementChange>, marker: Version) -> Result<()> {
    let Some(locating) = writers.first() else { return Ok(()) };
    let port = |shard: ShardId| -> Result<Arc<dyn crate::ShardPort>> {
        if shard == ShardId::HOME {
            return Ok(Arc::clone(home) as Arc<dyn crate::ShardPort>);
        }
        writers.iter().find(|writer| writer.shard() == shard).map(|writer| Arc::clone(writer.port()))
            .ok_or_else(|| reaction_restore_inexact(shard, "An owner a handoff names runs on no writer here"))
    };
    for change in changes {
        let receiver = port(change.to.shard)?;
        let moved = locating.moved_places(change.places.clone(), Version(change.version)).reactions_only(marker);
        for giver in change.from.iter().copied().filter(|giver| *giver != change.to.shard) {
            let giver = port(giver)?;
            receiver.adopt_reaction_enrollments(giver.reaction_enrollments().await?).await?;
            receiver.adopt_slots(&moved, giver.moved_slots(&moved).await?, giver.moved_reaction_lanes(&moved).await?).await?;
        }
    }
    Ok(())
}

fn reaction_restore_inexact(shard: ShardId, message: &str) -> Anomaly {
    Anomaly::from_code(crate::errors::REACTION_RESTORE_INEXACT, message.to_owned()).with_context("shard", shard.0.into())
}

/// Restores a database of more than one shard by home's global `sections`, carrying a Pass B `Restored` section (SHARD-v2 R60 §4):
/// [`restore_with`] with nothing to claim at the record's version.
pub async fn restore(
    home: &Arc<Home>, writers: &mut [ShardWriter], registered: RegisteredRetainedRoot, sections: rtdb_history::Entry,
) -> Result<Bound> {
    restore_with(home, writers, registered, sections, |_| async { Ok(()) }).await
}

/// Restores a database of more than one shard by home's global `sections`, carrying a Pass B `Restored` section (SHARD-v2 R60 §4).
///
/// A2: every owner's rows are in files before the record exists ([`crate::Sharded`]'s restore flushes them first), so a writer of
/// `writers` that wrote above the cut and whose live index holds a row is refused `rtdb/restore-unflushed` before anything is begun
/// ([`ShardWriter::check_restorable`]). Home then begins the record
/// after any open slot of its own (A20), `claim` runs at its version (the restore's census objects are claimed under the log tail),
/// and it commits once every `Xact` below it is decided; each of `writers` applies it at once, and a writer not given applies it with
/// its next grant, before any later version. The restored database is a new incarnation (R59): every writer here folds its headroom
/// back into each parent, and home folds the blocks of any owner the restored placement no longer names.
pub(crate) async fn restore_with<F, Fut>(
    home: &Arc<Home>, writers: &mut [ShardWriter], registered: RegisteredRetainedRoot, sections: rtdb_history::Entry, claim: F,
) -> Result<Bound>
where
    F: FnOnce(Version) -> Fut,
    Fut: std::future::Future<Output = Result<()>>,
{
    let Some(restored) = sections.decode_section::<rtdb_history::lineage::Restored>()? else {
        return Err(Anomaly::from_code(crate::errors::TOPOLOGY_INVALID, "A restore of shards is home's Restored entry"));
    };
    if registered.identity() != (restored.at, restored.root) {
        return Err(crate::multi::registered_roots::retired());
    }
    let cap = rtdb_value::timestamp::Timestamp(restored.cap);
    for writer in writers.iter() {
        writer.check_restorable(restored.position)?;
    }
    let recarried = require_exact_reactions(home, writers, restored.position).await?;
    let pending = home.begin_global_after_slot(sections).await?;
    let marker = pending.version();
    claim(marker).await?;
    let bound = pending.commit().await?;
    // SHARD-v2 R73 at N > 1, R60 §4: home's own custody root adopts its checkpoint at the cut under the record's marker; each
    // writer does the same for its own as it applies the record ([`ShardWriter::apply_restored`]). Once per marker.
    crate::ShardPort::restore_reactions(home.as_ref(), restored.position, cap, marker, ShardId::HOME).await?;
    home.raise_time(cap);
    for writer in writers.iter_mut() {
        writer.catch_up().await?;
        let census = writer.head().meta.census_fold();
        home.raise_time(census.time());
        home.raise_commit_ts(census.moment_time());
    }
    // SHARD-v2 R73, R60 §4: the custody the handoffs above the checkpoints moved, carried again over the restored roots.
    recarry_reaction_custody(home, writers, recarried, marker).await?;
    // R87 §2.7.4: these system Xacts take fresh grants above the durable restore, after the pause ends.
    home.leave_restoring();
    for writer in writers.iter_mut() {
        writer.fold_after_restore().await?;
    }
    Ok(bound)
}
