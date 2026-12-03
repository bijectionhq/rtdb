//! The holder's flush cut (bounded-holder-cutover §2.3).
//!
//! A cut freezes the live index at the applied head, writes the L0 files of every table written since its last flush, appends one `Publish` per table and then one `Announce`, and trims the journal through the previous `Announce`.
//! The live index absorbs a table's rows when replay reads its `Publish` back, so a writer and its followers drop them at the same journal position.

use std::{sync::Arc, time::Duration};

use rtdb_format::journal::Record;
use rtdb_index::{
    catalog::{BoundedCatalog, PageCache, pressure::Limits},
    head::HeadState,
};
use rtdb_replication::flush::{FlushOutputs, FlushPolicy, flush_cut};
use rtdb_storage::ObjectStore;
use rtdb_stream_journal::Lsn;
use rtdb_types::{
    Anomaly, AnomalyCategory, MemoryBudget, Result, Timestamp,
    kernel::{ObjectRef, Pos},
};

use super::{Lease, MultiDatabase, no_writer};

/// Passive: when to cut and the bounded resources a cut runs in.
/// It holds no journal state; the applied `Announce` positions live on `Committed`, where followers fold them too.
pub(crate) struct FlushCut {
    policy: FlushPolicy,
    store: Arc<dyn ObjectStore>,
    memory: Arc<MemoryBudget>,
}

/// Why a cut runs: policy can wait for its thresholds, a park or a fork cannot.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Trigger {
    Policy,
    Park,
}

/// The parked image: no live rows remain, and two `Announce` records name the same `through`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Parked {
    pub through: Pos,
    pub root: ObjectRef,
    pub announce_at: Pos,
}

impl FlushCut {
    pub(crate) fn new(policy: FlushPolicy, store: Arc<dyn ObjectStore>, memory: Arc<MemoryBudget>) -> Self {
        Self { policy, store, memory }
    }

    /// The default policy: cut at half the unannounced budget, so admission refuses only once flushing falls behind.
    pub(crate) fn default_policy(limits: &Limits, max_age: Duration) -> FlushPolicy {
        FlushPolicy { bytes: limits.unannounced_bytes / 2, max_age }
    }

    pub(crate) fn due(&self, head: &HeadState, now: Timestamp, trigger: Trigger) -> bool {
        let live = head.live();
        if live.last_writes().is_empty() {
            return false;
        }
        if trigger == Trigger::Park || live.retained_bytes() >= self.policy.bytes {
            return true;
        }
        let max_age = i64::try_from(self.policy.max_age.as_micros()).unwrap_or(i64::MAX);
        live.batch_times().values().next().is_some_and(|oldest| now.0.saturating_sub(oldest.0) >= max_age)
    }

    /// Writes the L0 files and catalog pages of the rows at or below `hi`.
    /// Nothing is appended here: the outputs are durable objects that only an applied `Announce` makes reachable.
    pub(crate) async fn write(&self, head: &HeadState, hi: Pos) -> Result<Option<FlushOutputs>> {
        let frozen = head.live().freeze(hi)?;
        if frozen.tables().next().is_none() {
            return Ok(None);
        }
        let outputs = flush_cut(&frozen, &head.catalog, &self.store, &self.memory).await?;
        // The pages must be durable before the `Announce` that names their root is appended.
        rtdb_index::catalog::pages::put_delta(&self.store, &outputs.pages).await?;
        Ok(Some(outputs))
    }
}

impl MultiDatabase {
    /// Runs one flush cut if policy calls for it, and reports the journal position of its `Announce`.
    pub async fn flush(&mut self) -> Result<Option<Lsn>> {
        self.refresh().await?;
        let lease = self.authority()?;
        self.flush_as(lease, Trigger::Policy).await
    }

    /// The pipeline's cut between commit groups: no refresh, and nothing at all unless policy calls for a cut.
    pub(super) async fn flush_if_due(&mut self) -> Result<Option<Lsn>> {
        let Ok(lease) = self.authority() else { return Ok(None) };
        self.flush_as(lease, Trigger::Policy).await
    }

    pub(super) async fn flush_as(&mut self, lease: Lease, trigger: Trigger) -> Result<Option<Lsn>> {
        Box::pin(async move {
            if !self.settled_for_flush(lease)? {
                return match trigger {
                    Trigger::Policy => Ok(None),
                    Trigger::Park => Err(Anomaly::new(AnomalyCategory::Busy, "rtdb/flush-unsettled",
                        "A flush cut waits for the in-flight writes to apply")),
                };
            }
            let head = self.state().transactions.head().clone();
            if !self.flush_cut.due(&head, (self.clock)(), trigger) {
                return Ok(None);
            }
            let hi = Pos(self.state().coordinates.position(self.state().head)?);
            let Some(FlushOutputs { publications, announce, pages: _ }) = self.flush_cut.write(&head, hi).await? else {
                return Ok(None);
            };
            let mut records: Vec<_> = publications.into_iter().map(Record::Publish).collect();
            records.push(Record::Announce(announce));
            let announced = self.append_group(lease, records).await?;
            self.trim_to_recovery_roots(lease).await?;
            Ok(Some(announced))
        }).await
    }

    /// Flushes until `image_complete` holds at the head, then appends a second `Announce` at the same `through`.
    /// Admission refuses new batches with `rtdb/parking` until this returns.
    pub async fn park(&mut self) -> Result<Parked> {
        self.refresh().await?;
        let lease = self.authority()?;
        self.parking = true;
        let parked = self.park_as(lease).await;
        self.parking = false;
        parked
    }

    async fn park_as(&mut self, lease: Lease) -> Result<Parked> {
        while self.flush_as(lease, Trigger::Park).await?.is_some() {}
        let state = self.state();
        if !state.transactions.head().live().last_writes().is_empty() {
            return Err(Anomaly::new(AnomalyCategory::Busy, "rtdb/parking", "Rows remain unflushed at the parked head"));
        }
        let announce = state.announces.as_ref().map(|(_, newest)| newest.announce.clone())
            .ok_or_else(|| Anomaly::new(AnomalyCategory::Busy, "rtdb/parking", "The database has no announced root to park on"))?;
        let through = announce.through;
        let root = rtdb_index::catalog::announced_root(&announce);
        let at = self.append_group(lease, vec![Record::Announce(announce)]).await?;
        self.trim_to_recovery_roots(lease).await?;
        Ok(Parked { through, root, announce_at: Pos(self.state().coordinates.position(at)?) })
    }

    /// Appends consecutive control records as one acknowledged group and reports the position of the last.
    async fn append_group(&mut self, lease: Lease, records: Vec<Record>) -> Result<Lsn> {
        let generation = self.state().generation;
        let mut writes = Vec::with_capacity(records.len());
        for record in records {
            writes.push(self.reserve_control(lease, generation, record)?);
        }
        let last = writes.last().map(|write| write.at).ok_or_else(no_writer)?;
        self.commit_group(lease, writes).await?;
        Ok(last)
    }

    /// A cut freezes the applied head, so no decided write may be waiting to apply, and no timed write may straddle the cut.
    fn settled_for_flush(&self, lease: Lease) -> Result<bool> {
        let state = self.state();
        let writer = self.writer.as_ref().filter(|writer| writer.lease.epoch == lease.epoch).ok_or_else(no_writer)?;
        Ok(writer.acknowledged == state.head && writer.pipeline.in_flight() == 0
            && state.transactions.recover_pending().is_none())
    }

    /// Trims through the previous `Announce`, keeping two recovery roots, unless a hold or a Store watch retains it.
    pub(super) async fn trim_to_recovery_roots(&mut self, lease: Lease) -> Result<()> {
        let Some((Some(previous), newest)) = self.state().announces.clone() else { return Ok(()) };
        if previous.at < self.state().journal_floor || self.trim_refusal(previous.at)?.is_some() {
            return Ok(());
        }
        let certified = self.stream.certify_announce(previous.at, newest.at, self.state().head).await?;
        self.require_authority(lease)?;
        self.stream.trim(lease.epoch, certified).await.map_err(|error| self.mutation_failed(error))?;
        self.refresh().await?;
        // Open folds the lease only from retained records, so a trim that removed every `Lease` would let a successor skip the lapse wait.
        if !self.stream.ordered_writer_grants
            && !self.state().records.iter().any(|record| matches!(record, Record::Lease { .. }))
        {
            let until = self.lease_end().max(lease.until.saturating_add(1));
            self.append_control(lease, Record::Lease { until }).await?;
            if let Some(writer) = self.writer.as_mut() {
                writer.lease.until = until;
            }
        }
        Ok(())
    }
}

/// The page cache the catalog of one database reads through, sized from its share of node `cache_bytes`.
pub(crate) fn page_cache(bytes: u64) -> Arc<PageCache> {
    Arc::new(PageCache::new(bytes))
}

pub(crate) async fn install_root(
    root: ObjectRef, store: &Arc<dyn ObjectStore>, cache: &Arc<PageCache>,
) -> Result<BoundedCatalog> {
    BoundedCatalog::install(root, store, Arc::clone(cache)).await
}
