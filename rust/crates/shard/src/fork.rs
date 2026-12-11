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
//! - R60 P1: the child lists each root filtered to the ranges its shard holds in `P*`, and every shard `P*` places lists a
//!   root at or above the fork's version ([`child_catalog`]).
//!
//! At N = 1 no shard is listed: the child's catalog is home's image as today, and a restore is today's.

use std::{collections::BTreeMap, sync::Arc};

use rtdb_format::log_record::shard::{PlaceRange, ShardId};
use rtdb_fold_persisted::{catalog::{BoundedCatalog, ShardRoot}, history::{PlacedRange, ShardPlacement}};
use rtdb_value::{error::{Anomaly, Result}, coord::Version};

use super::{Bound, Home, ShardFlush, ShardWriter};

/// The code of the refusal of a fork at a version some shard's newest root does not reach, where no writer of that
/// shard was given to flush it.
pub const FORK_UNFLUSHED: &str = "rtdb.shard/fork-unflushed";

/// The shards other than home that own a place and whose root `listed` names no frontier at or above `c`: those a fork
/// at `c` flushes first.
pub fn shards_to_flush(placement: &ShardPlacement, listed: &[ShardRoot], c: Version) -> Vec<ShardId> {
    placement.shards()
        .filter(|&shard| !placement.ranges_of(shard).is_empty())
        .filter(|&shard| !listed.iter().any(|root| root.shard == shard && root.frontier >= c))
        .collect()
}

/// Every placed shard's root a fork at `c` lists (SHARD-v1 §8 "Fork at c"): its listed root where that reaches `c`,
/// otherwise the root `flush` publishes for its writer in `writers` through `c`. Refuses [`FORK_UNFLUSHED`] where a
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
        let root = flush.flush(writer, c).await?;
        if root.shard != shard || root.frontier < c {
            return Err(unflushed());
        }
        roots.push(root);
    }
    Ok(roots)
}

/// The ranges each shard other than home holds in `placement`: the `P*` a fork at the current placement filters its listed
/// roots by (R60 P1). Home, and a shard that holds nothing, are not named.
pub fn placed_ranges(placement: &ShardPlacement) -> BTreeMap<ShardId, Vec<PlacedRange>> {
    placement.shards()
        .filter(|&shard| shard != ShardId::HOME)
        .map(|shard| (shard, placement.ranges_of(shard)))
        .filter(|(_, ranges)| !ranges.is_empty())
        .collect()
}

/// `root` read only over the cells its shard holds in `held` (R60 P1): each of its places cut to its overlap with a range
/// of `held`, coalesced. `None` where nothing is left, so the root is not listed.
fn filtered_root(root: &ShardRoot, held: &[PlacedRange]) -> Option<ShardRoot> {
    let mut cells = Vec::new();
    for place in &root.places {
        let Some((start, end)) = place.cell_bounds() else { continue };
        for range in held {
            let Some((held_start, held_end)) = range.bounds() else { continue };
            let (from, to) = (start.max(held_start), end.min(held_end));
            if u128::from(from) < to {
                cells.push(PlacedRange::of_cells(from, to));
            }
        }
    }
    let places: Vec<PlaceRange> = PlacedRange::coalesced(&cells).iter()
        .filter_map(|range| range.bounds().map(|(start, end)| PlaceRange::of_cells(start, end)))
        .collect();
    (!places.is_empty()).then(|| ShardRoot { places, ..root.clone() })
}

/// The fork child's catalog from `parent`, home's image at the fork's root (R60 P1): born at one shard, owning every
/// place, and listing each of `roots` filtered to the ranges its shard holds in `placed` (`P*`: [`placed_ranges`] of the
/// current placement for a fork, the placement at the cut for a loss successor of home). A root whose shard holds nothing
/// in `P*` is not listed. Every shard `P*` places lists a root at a frontier at or above `c`, or the fork is refused
/// [`FORK_UNFLUSHED`]: a child born short of one would miss that shard's rows below `c`. With no root to list and nothing
/// placed, the parent's image as today (N = 1, byte for byte).
pub fn child_catalog(
    parent: &BoundedCatalog, roots: Vec<ShardRoot>, placed: &BTreeMap<ShardId, Vec<PlacedRange>>, c: Version,
) -> Result<BoundedCatalog> {
    if roots.is_empty() && placed.is_empty() && parent.places().is_none() && parent.shard_roots().is_empty() {
        return Ok(parent.clone());
    }
    let listed: Vec<ShardRoot> = roots.iter()
        .filter_map(|root| placed.get(&root.shard).and_then(|held| filtered_root(root, held)))
        .collect();
    if let Some(short) = placed.keys().find(|&&shard| !listed.iter().any(|root| root.shard == shard && root.frontier >= c)) {
        return Err(Anomaly::from_code(crate::errors::FORK_UNFLUSHED,
            format!("Shard {} lists no root reaching the fork's version; flush it and fork again", short.0)));
    }
    parent.with_places(None)?.with_shard_roots(listed)
}

/// SHARD-v2 R73 at N > 1, R60 §4: a restore in place to `cut` adopts every custody root's exact reaction checkpoint at the cut,
/// so before the record is begun each root's history must determine it: home's and that of each of `writers`. A database whose
/// roots hold no reaction custody has nothing to adopt. Otherwise each root that holds custody must record every enrollment
/// applied at or below the cut in its checkpoint there, no `Place` may lie above that checkpoint (or above the cut, where the root
/// first reacted after it), since a handoff moves custody no checkpoint of either side records, the placement trail must reach
/// it, and every owner whose custody lies in a database of its own must run here, where its root can be read. Refused
/// [`REACTION_RESTORE_INEXACT`](crate::errors::REACTION_RESTORE_INEXACT) otherwise, before anything is begun.
pub(crate) async fn require_exact_reactions(home: &Arc<Home>, writers: &[ShardWriter], cut: Version) -> Result<()> {
    let mut bases = vec![(ShardId::HOME, super::ShardPort::reaction_restore_basis(home.as_ref(), cut).await?)];
    for writer in writers {
        bases.push((writer.shard(), writer.reaction_restore_basis(cut).await?));
    }
    if bases.iter().all(|(_, basis)| basis.is_none()) {
        return Ok(());
    }
    let placement = home.placement();
    let here: std::collections::BTreeSet<ShardId> = writers.iter().map(ShardWriter::shard).collect();
    if let Some((absent, _)) = placement.own_streams().find(|(shard, _)| !here.contains(shard) && !placement.ranges_of(*shard).is_empty()) {
        return Err(reaction_restore_inexact(absent, "An owner whose reaction custody lies in its own database runs on no writer here"));
    }
    for (shard, basis) in bases {
        let Some(basis) = basis else { continue };
        if basis.unrecorded {
            return Err(reaction_restore_inexact(shard, "An enrollment applied at or below the cut is in no reaction checkpoint there"));
        }
        let from = basis.checkpoint.unwrap_or(cut);
        // A trail trimmed below `from` is refused `PLACEMENT_TRIMMED`, never judged without it.
        placement.owner_at(rtdb_value::cell::Cell::Home, from.0)?;
        if placement.placed_between(from.0, u64::MAX) {
            return Err(reaction_restore_inexact(shard, "A Place lies above the reaction checkpoint the restore would adopt"));
        }
    }
    Ok(())
}

fn reaction_restore_inexact(shard: ShardId, message: &str) -> Anomaly {
    Anomaly::from_code(crate::errors::REACTION_RESTORE_INEXACT, message.to_owned()).with_context("shard", shard.0.into())
}

/// Restores a database of more than one shard by home's global `sections`, carrying a Pass B `Restored` section (SHARD-v2 R60 §4):
/// [`restore_with`] with nothing to claim at the record's version.
pub async fn restore(home: &Arc<Home>, writers: &mut [ShardWriter], sections: rtdb_history::Entry) -> Result<Bound> {
    restore_with(home, writers, sections, |_| async { Ok(()) }).await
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
    home: &Arc<Home>, writers: &mut [ShardWriter], sections: rtdb_history::Entry, claim: F,
) -> Result<Bound>
where
    F: FnOnce(Version) -> Fut,
    Fut: std::future::Future<Output = Result<()>>,
{
    let Some(restored) = sections.decode_section::<rtdb_history::lineage::Restored>()? else {
        return Err(Anomaly::from_code(crate::errors::TOPOLOGY_INVALID, "A restore of shards is home's Restored entry"));
    };
    let cap = rtdb_value::timestamp::Timestamp(restored.cap);
    for writer in writers.iter() {
        writer.check_restorable(restored.position)?;
    }
    require_exact_reactions(home, writers, restored.position).await?;
    let pending = home.begin_global_after_slot(sections).await?;
    let marker = pending.version();
    claim(marker).await?;
    let bound = pending.commit().await?;
    // SHARD-v2 R73 at N > 1, R60 §4: home's own custody root adopts its checkpoint at the cut under the record's marker; each
    // writer does the same for its own as it applies the record ([`ShardWriter::apply_restored`]). Once per marker.
    super::ShardPort::restore_reactions(home.as_ref(), restored.position, cap, marker, ShardId::HOME).await?;
    home.raise_time(cap);
    for writer in writers.iter_mut() {
        writer.catch_up().await?;
        let census = writer.head().meta.census_fold();
        home.raise_time(census.time());
        home.raise_commit_ts(census.moment_time());
    }
    // A fork's child and a declared loss take the same fold when their home opens ([`ShardWriter::fold_absent_owners`]).
    for writer in writers.iter_mut() {
        writer.fold_after_restore().await?;
    }
    Ok(bound)
}
