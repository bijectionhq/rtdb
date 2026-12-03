//! The holder's flush cut (bounded-holder-cutover §2.3).
//!
//! A cut freezes the live index at the applied head, writes the L0 files of every table written since its last flush, appends one `Publish` per table and then one `Announce`, and trims the journal through the previous `Announce`.
//! The live index absorbs a table's rows when replay reads its `Publish` back, so a writer and its followers drop them at the same journal position.

use std::{sync::Arc, time::Duration};

use rtdb_format::journal::Record;
use rtdb_fold::digest::{Digest, chain_link, chain_seed, stored_frame_digest};
use rtdb_index::{
    catalog::{PageCache, pressure::Limits},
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
        let live = crate::head::live(head);
        if live.last_writes().is_empty() {
            return false;
        }
        if trigger == Trigger::Park || live.live_batch_bytes() >= self.policy.bytes {
            return true;
        }
        let max_age = i64::try_from(self.policy.max_age.as_micros()).unwrap_or(i64::MAX);
        live.batch_times().values().next().is_some_and(|oldest| now.0.saturating_sub(oldest.0) >= max_age)
    }

    /// Writes the L0 files and catalog pages of every live row.
    /// Nothing is appended here: the outputs are durable objects that only an applied `Announce` makes reachable.
    pub(crate) async fn write(&self, head: &HeadState) -> Result<Option<FlushOutputs>> {
        let live = crate::head::live(head);
        let Some(hi) = live.latest_completed_tx() else { return Ok(None) };
        let frozen = live.freeze(hi)?;
        if frozen.is_empty() {
            return Ok(None);
        }
        let outputs = flush_cut(&frozen, &head.catalog, &self.store, &self.memory).await?;
        // The pages must be durable before the `Announce` that names their root is appended.
        crate::head::put_pages(&self.store, &outputs.pages.pages).await?;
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
            let Some(FlushOutputs { publications, framed: _, mut announce, pages: _ }) = self.flush_cut.write(&head).await? else {
                return Ok(None);
            };
            announce.chain = self.chain_at_head().await?;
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
        if !crate::head::live(state.transactions.head()).last_writes().is_empty() {
            return Err(Anomaly::new(AnomalyCategory::Busy, "rtdb/parking", "Rows remain unflushed at the parked head"));
        }
        let (announce, root) = state.announces.as_ref().map(|(_, newest)| (newest.announce.clone(), newest.root))
            .ok_or_else(|| Anomaly::new(AnomalyCategory::Busy, "rtdb/parking", "The database has no announced root to park on"))?;
        let through = announce.through;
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
        // A re-announced root (park, key rotation) was written before `previous`; its catalog record stays so an open can name it.
        let through = if newest.catalog_at < previous.at {
            match self.announce_at_or_before(newest.catalog_at) {
                Some(at) => at,
                None => return Ok(()),
            }
        } else {
            previous.at
        };
        if through < self.state().journal_floor || self.trim_refusal(through)?.is_some() {
            return Ok(());
        }
        let certified = self.stream.certify_announce(through, newest.at, self.state().head).await?;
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

impl MultiDatabase {
    /// The newest retained `Announce` below `lsn`: the furthest a trim may go while keeping `lsn`.
    fn announce_at_or_before(&self, lsn: Lsn) -> Option<Lsn> {
        let state = self.state();
        state.records.iter().enumerate()
            .take_while(|(offset, _)| state.floor.0 + (*offset as u64) < lsn.0)
            .filter(|(_, record)| matches!(record, Record::Announce(_)))
            .map(|(offset, _)| Lsn(state.floor.0 + offset as u64))
            .last()
    }

    /// The kernel chain digest through the head: the newest root's `chain`, linked with the stored frame of every record after its `through`.
    /// That suffix is retained, because a trim never passes the newest root's `through`, and it is bounded by one flush cut.
    async fn chain_at_head(&self) -> Result<Digest> {
        let state = self.state();
        let (mut chain, mut from) = match state.announces.as_ref() {
            Some((_, newest)) => (newest.announce.chain, state.coordinates.lsn(newest.announce.through.0 + 1)?),
            None if state.journal_floor == Lsn(1) => (chain_seed(crate::head::incarnation(self.options.database)), Lsn(1)),
            None => return Err(Anomaly::fault("rtdb/flush-chain", "The journal was trimmed with no announced root")),
        };
        let head = state.head;
        while from <= head {
            let page = self.stream.read(from).await.map_err(crate::journal::journal_error)?;
            let start = from;
            for (lsn, bytes) in page.records.into_iter().take_while(|(lsn, _)| *lsn <= head) {
                if lsn != from {
                    return Err(Anomaly::fault("rtdb/flush-chain", "The journal page skips a record of the chain"));
                }
                chain = chain_link(chain, stored_frame_digest(&bytes));
                from = Lsn(lsn.0 + 1);
            }
            if from == start {
                return Err(Anomaly::fault("rtdb/flush-chain", "The journal page holds no record"));
            }
        }
        Ok(chain)
    }
}

/// The page cache the catalog of one database reads through, sized from its share of node `cache_bytes`.
pub(crate) fn page_cache(bytes: u64) -> Arc<PageCache> {
    PageCache::new(usize::try_from(bytes).unwrap_or(usize::MAX))
}
