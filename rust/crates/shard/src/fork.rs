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
//! At N = 1 no shard is listed: the child's catalog is home's image as today, and a restore is today's.

use std::sync::Arc;

use rtdb_format::log_record::shard::ShardId;
use rtdb_fold_persisted::{catalog::{BoundedCatalog, ShardRoot}, history::ShardPlacement};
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

/// The fork child's catalog from `parent`, home's image at the fork's root: born at one shard, owning every place,
/// and listing `roots`, each parent shard's root reaching the fork's version. With no root to list, the parent's image
/// as today.
pub fn child_catalog(parent: &BoundedCatalog, roots: Vec<ShardRoot>) -> Result<BoundedCatalog> {
    if roots.is_empty() && parent.places().is_none() && parent.shard_roots().is_empty() {
        return Ok(parent.clone());
    }
    parent.with_places(None)?.with_shard_roots(roots)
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
    let pending = home.begin_global_after_slot(sections).await?;
    claim(pending.version()).await?;
    let bound = pending.commit().await?;
    home.raise_time(cap);
    for writer in writers.iter_mut() {
        writer.catch_up().await?;
        let census = writer.head().meta.census_fold();
        home.raise_time(census.time());
        home.raise_commit_ts(census.moment_time());
    }
    // A fork's child and a declared loss take the same fold when their home opens ([`ShardWriter::fold_absent_owners`]).
    for writer in writers.iter_mut() {
        writer.fold_own_headroom().await?;
        writer.fold_absent_owners().await?;
    }
    Ok(bound)
}
