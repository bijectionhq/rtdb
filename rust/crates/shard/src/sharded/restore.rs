//! A restore in place of a database of more than one shard (SHARD-v2 R60 §1, §4): the whole database rolls back, in place, to one
//! version `C` of home's version line, keeping its name, its id and its shards.
//!
//! The procedure, over writers at rest:
//!
//! 1. **Pause (A1).** Home enters *Restoring* ([`Home::enter_restoring`]): no grant, home's own included, and no owner's client batch
//!    above the held cut. Every owner then settles what it was granted before the pause ([`Home::await_owners_settled`], M1): its
//!    keyed acknowledgement that it holds no further acknowledgement to give.
//! 2. **Flush (A2).** Every owner holding rows above its root flushes them: a writer here through its own flush, an owner seated on
//!    another node through home's `FlushThrough` mail, answered by its `PublishShardRoot` ([`Home::flush_through`],
//!    [`Home::await_shard_root`]). Home then publishes the root of roots listing every owner's root, so the root the record names
//!    exists before the record does, and no owner holds a live row the record would have to undo.
//! 3. **The cut (RC1, RC5, RC6).** `C` is the last version of the line at or below the time asked: the line's times never fall, so it
//!    is the lowest, over the owners whose head is later than the time, of their own last version at that time
//!    ([`line_batch_at`]). An owner whose every batch is at or before it bounds nothing. Under strict times RC6 is the identity, and a
//!    time inside an earlier restore's undone interval goes to that restore's cut, as at N = 1.
//! 4. **The record.** Home begins `Restored{cap, position: C}` with every owner's persisted census at the cut, after any open slot of
//!    home (A20), commits it once every `Xact` below it is decided, and every writer here applies it before any later version: an
//!    owner on another node applies it with its next grant ([`ShardWriter::apply_restored`]). Home leaves *Restoring*.
//! 5. **The new incarnation.** Each owner folds its escrow headroom back (R59), home folds the blocks of owners the placement no
//!    longer names, every owner's held answers before the record are retired (R42), and home publishes the root of roots that names
//!    the caps.
//!
//! At N = 1 none of this runs: the writer's own [`rtdb_writer::Forks::restore_to`] restores, byte for byte as before.

use std::{collections::BTreeSet, sync::Arc};

use rtdb_fold_persisted::{head::HeadState, sections::{CensusSnapshot, PersistedCensus}};
use rtdb_format::log_record::shard::ShardId;
use rtdb_unit_store::{reclaim_ledger::CollectionRecords, unit_store::UnitStore};
use rtdb_value::{coord::Version, error::{Anomaly, Result}, schema::Framed, timestamp::Timestamp};

use super::{Sharded, invalid};
use crate::failover_driver::DETECTION_INTERVAL;

/// What a restore of a database of shards reads off the database's writer before it takes the runtime.
pub(crate) struct RestoreContext {
    pub database: uuid::Uuid,
    pub buffers: Arc<rtdb_unit_store::cache::BufferPool>,
    pub memory: Arc<rtdb_budget::memory::MemoryBudget>,
    pub publication: rtdb_writer::flush::Publication,
    pub names: rtdb_keys::lineage::ObjectNameKey,
    pub store: Arc<UnitStore>,
    /// The writer's commit time: the census moments of the restored head start at or above it.
    pub commit_time: Timestamp,
}

/// The cut of a restore to `time` on the version line (R60 §1 "Restore to T", RC6): the lowest, over `heads` whose own head is later
/// than `time`, of their last version at or below it; `None` where no head is later, so nothing is undone. Each head's batches are
/// its own stream's, whose times never fall along the line, so its last version at `time` is one below its first batch after it.
pub(crate) async fn line_batch_at(
    heads: &[(ShardId, HeadState)], buffers: &Arc<rtdb_unit_store::cache::BufferPool>, time: Timestamp,
) -> Result<Option<Version>> {
    let mut cut: Option<Version> = None;
    for (_, head) in heads {
        if head.cut().system_time <= time {
            continue;
        }
        let at = Version(rtdb_fold_persisted::persisted::batch_at(head, buffers, time).await?);
        cut = Some(cut.map_or(at, |cut| cut.min(at)));
    }
    Ok(cut)
}

/// `position` moved below every earlier restore whose undone interval holds it, as a cut at N = 1 is ([`DbHead::restores`]).
///
/// [`DbHead::restores`]: rtdb_fold_persisted::history::DbHead::restores
fn surviving(meta: &rtdb_fold_persisted::history::DbHead, position: Version) -> Version {
    Version(meta.restores().iter().rev().fold(position.0, |position, restore| {
        if restore.position < position && position <= restore.at { restore.position } else { position }
    }))
}

impl Sharded {
    /// Waits until home holds, for each `(owner, head)` of `flushing`, a root its seat published at a frontier at or above `head`
    /// (R60 S3, A2): the answer to the `FlushThrough` home posted it. Refused Busy `rtdb.shard/root-uncovered` naming the first owner
    /// still short after the detection interval; the mail stays posted and a repeat of the restore finishes it.
    async fn await_published(&self, flushing: &[(ShardId, Version)]) -> Result<()> {
        let deadline = tokio::time::Instant::now() + DETECTION_INTERVAL;
        loop {
            let published = self.home.published_roots();
            let short = flushing.iter().find(|(shard, head)| {
                !published.iter().any(|root| root.shard == *shard && root.frontier >= *head)
            });
            let Some((shard, _)) = short else { return Ok(()) };
            if tokio::time::Instant::now() >= deadline {
                return Err(Anomaly::from_code(crate::errors::SHARD_ROOT_UNCOVERED, "An owner did not publish a root covering its stream within the detection interval")
                    .with_context("shard", shard.0.into()));
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    }

    /// Restores this database of shards in place to `time` (R60 §1, §4), answering what [`rtdb_writer::Forks::restore_to`] answers at
    /// N = 1. `keep_undone` keeps the undone head in a fork, which is a fork of a database of shards: refused until that path lands.
    pub(crate) async fn restore_to_time(
        &mut self, context: RestoreContext, time: Timestamp, keep_undone: Option<String>,
    ) -> Result<rtdb_writer::Restored> {
        if keep_undone.is_some() {
            return Err(Anomaly::from_code(rtdb_writer::errors::RESTORE_UNSUPPORTED_SHARDED,
                "A restore of a database of more than one shard that keeps its undone head is not supported yet"));
        }
        self.rest().await?;
        let home_head = self.home_head().ok_or_else(|| invalid("Home's writer runs while shards do"))?;
        let floor = home_head.catalog().fold().read_floor();
        if time < floor {
            return Err(rtdb_fold_persisted::persisted::history::before_history(floor));
        }
        let placement = self.home.placement();
        let owners: BTreeSet<ShardId> = placement.shards()
            .filter(|shard| *shard != ShardId::HOME && !placement.ranges_of(*shard).is_empty()).collect();
        // 1. The pause: nothing is granted from here, so every owner's granted versions only settle.
        self.home.enter_restoring(Version(u64::MAX));
        let restored = self.restore_paused(&context, time, &owners).await;
        self.home.leave_restoring();
        restored
    }

    async fn restore_paused(
        &mut self, context: &RestoreContext, time: Timestamp, owners: &BTreeSet<ShardId>,
    ) -> Result<rtdb_writer::Restored> {
        self.home.await_owners_settled(owners, DETECTION_INTERVAL).await?;
        // 2. Every owner's rows into files, and the root of roots listing each owner's root.
        let remote: Vec<ShardId> = owners.iter().copied().filter(|shard| !self.writers.contains_key(shard)).collect();
        let mut flushing = Vec::new();
        for shard in &remote {
            let head = self.home.stream_head(*shard).unwrap_or(Version(0));
            let listed = self.roots().into_iter().filter(|root| root.shard == *shard).map(|root| root.frontier).max().unwrap_or(Version(0));
            if listed < head {
                self.home.flush_through(*shard, head);
                flushing.push((*shard, head));
            }
        }
        let local: Vec<ShardId> = self.writers.keys().copied().filter(|shard| *shard != ShardId::HOME).collect();
        for shard in local {
            if self.writers.get(&shard).is_some_and(|writer| writer.head().live().row_count() != 0) {
                self.flush_shard(shard).await?;
            }
        }
        // Each owner on another node answers its `FlushThrough` with its `PublishShardRoot`; the root of roots this writer then
        // publishes lists every one of them, so it covers each owner's stream head.
        self.await_published(&flushing).await?;
        let home_root = self.publish().await?;
        for (shard, head) in &flushing {
            if !self.home.root_covers(*shard, *head) {
                return Err(Anomaly::from_code(crate::errors::SHARD_ROOT_UNCOVERED, "An owner's root does not cover its stream at the restore")
                    .with_context("shard", shard.0.into()));
            }
        }
        // 3. The cut, over every owner's head: home's, those of the writers here, and each other owner's published root.
        let home_head = self.home_head().ok_or_else(|| invalid("Home's writer runs while shards do"))?;
        let mut heads: Vec<(ShardId, HeadState)> = self.writers.iter().map(|(shard, writer)| (*shard, writer.head().clone())).collect();
        for root in self.roots().into_iter().filter(|root| remote.contains(&root.shard)) {
            heads.push((root.shard, home_head.shard_root_head(&root).await?));
        }
        let Some(cut) = line_batch_at(&heads, &context.buffers, time).await? else {
            // Nothing is later than the time: the restore changes nothing, keeps nothing and reports the time.
            return Ok(rtdb_writer::Restored { cap: time, at: home_root.through.0, root: home_root.root.digest, kept: None });
        };
        let cut = surviving(&home_head.meta, cut);
        home_head.meta.check_retained_version(cut)?;
        self.home.enter_restoring(cut);
        // 4. The record, with every owner's census at the cut.
        let previous_marker = home_head.meta.last_restore_marker();
        let restore: rtdb_fold_persisted::history::RestoreRecord = rtdb_fold_persisted::history::Restore {
            position: cut.0, cap: time, at: 0, through: home_root.through.0, root: home_root.root.digest,
            kept: None, scope_change: None, previous_marker,
        };
        let moments = heads.iter().fold(context.commit_time, |at, (_, head)| at.max(head.meta.census_fold().moment_time()));
        let mut census = Vec::with_capacity(heads.len());
        let mut keys = Vec::new();
        for (shard, head) in &heads {
            let own: rtdb_fold_persisted::history::RestoreRecord =
                rtdb_fold_persisted::history::Restore { position: cut.0.min(head.cut().basis.position()), ..restore.clone() };
            let fold = head.census_at_restore(&own, moments, &context.buffers, &context.memory).await?;
            let (digest, written) = rtdb_fold_persisted::catalog::write_census_snapshot(
                context.database, &fold, &context.names, &context.publication.store,
            ).await?;
            keys.extend(written);
            census.push(PersistedCensus { shard: *shard, digest });
        }
        context.publication.keys.publish().await?;
        let section = rtdb_history::lineage::Restored {
            cap: time.0, position: cut, at: rtdb_value::coord::Lsn(home_root.through.0), root: home_root.root.digest, kept: None,
            scope_change: None, previous_marker: previous_marker.map(Version),
        };
        let sections = rtdb_history::Entry::new(vec![
            Framed::encode(&section)?.into_untyped(),
            Framed::encode(&CensusSnapshot { entries: census })?.into_untyped(),
            Framed::encode(&rtdb_source_state::SourceSection::Rewind)?.into_untyped(),
        ])?;
        let mut writers: Vec<_> = std::mem::take(&mut self.writers).into_values().collect();
        let bound = crate::fork::restore_with(&self.home, &mut writers, sections, |version| {
            let store = Arc::clone(&context.store);
            let database = context.database;
            let keys = keys.clone();
            async move { CollectionRecords::new(store.as_ref()).claim_log_tail(database, version.0, &keys).await }
        }).await;
        for writer in writers {
            self.writers.insert(writer.shard(), writer);
        }
        let bound = bound?;
        // 5. Every owner's held answers before the record retire with home's (R42), and the root of roots names the caps.
        self.retire_held_answers(context.database, bound.through).await?;
        if let Err(error) = self.flush_all().await {
            tracing::warn!(code = %error.code.name, "The publish after a restore of shards did not finish; the next flush publishes the caps");
        }
        Ok(rtdb_writer::Restored { cap: time, at: home_root.through.0, root: home_root.root.digest, kept: None })
    }
}
