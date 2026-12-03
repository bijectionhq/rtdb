//! The holder's flush cut (bounded-holder-cutover §2.3).
//!
//! A cut freezes the live index at the applied head, writes one L0 file per table written since its last flush, and appends one `Publish` per table.
//! Replay folds each `Publish` into the catalog, and the live index absorbs the cut once every table has; the writer then writes the catalog pages, appends an `Announce` naming their root, and trims the journal through the previous `Announce`.

use std::{sync::Arc, time::Duration};

use rtdb_format::{PublishRecord, journal::Record};
use rtdb_fold::digest::{Digest, chain_link, chain_seed, stored_frame_digest};
use rtdb_index::{
    catalog::{BoundedCatalog, Decision, PageCache, pressure::Limits},
    head::HeadState,
};
use rtdb_replication::flush::{FlushPolicy, flush_cut, write_root};
use rtdb_storage::ObjectStore;
use rtdb_stream_journal::Lsn;
use rtdb_types::{
    Anomaly, AnomalyCategory, MemoryBudget, Result, Timestamp, TransactionKey,
    kernel::{Announce, KeyName, ObjectRef, Pos, Publication},
};

use super::{Lease, MultiDatabase, no_writer};
use crate::journal::next;

/// The catalog page codec an `Announce` names.
const CATALOG_CODEC: u64 = 1;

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
    pub(crate) fn new(limits: &Limits, max_age: Duration, store: Arc<dyn ObjectStore>, memory: Arc<MemoryBudget>) -> Self {
        Self { policy: FlushPolicy::for_budget(limits.unannounced_bytes, max_age), store, memory }
    }

    pub(crate) fn due(&self, head: &HeadState, now: Timestamp, trigger: Trigger) -> bool {
        let live = head.live();
        if live.last_writes().is_empty() {
            return false;
        }
        let oldest = live.batch_times().values().next()
            .map(|oldest| Duration::from_micros(u64::try_from(now.0.saturating_sub(oldest.0)).unwrap_or(0)));
        trigger == Trigger::Park || self.policy.due(live.live_batch_bytes(), oldest)
    }

    /// Writes the L0 files of every live row, and returns the cut's `hi` and one `Publish` per table.
    /// Nothing is appended here: the files are durable objects that only an applied `Announce` makes reachable.
    pub(crate) async fn write(&self, head: &HeadState) -> Result<Option<(TransactionKey, Vec<Record>)>> {
        let live = head.live();
        let Some(hi) = live.latest_completed_tx() else { return Ok(None) };
        let frozen = live.freeze(hi)?;
        if frozen.is_empty() {
            return Ok(None);
        }
        let through = Pos(u64::try_from(hi.tx_id.0).map_err(|_| Anomaly::fault("rtdb/flush", "A live batch precedes the journal"))?);
        let mut records = Vec::new();
        for mut wire in flush_cut(&frozen, through, &head.catalog, &self.store, &self.memory).await? {
            let outputs = std::mem::take(&mut wire.outputs);
            let mut publication = Publication::try_from(wire)?;
            publication.outputs = outputs.iter().cloned().map(ObjectRef::try_from).collect::<Result<_>>()?;
            records.push(Record::publish(&publication, outputs)?);
        }
        Ok((!records.is_empty()).then_some((hi, records)))
    }

    /// Writes the pages of `catalog`, the head's image, named since the previous root, and returns the `Announce` that names the new
    /// one by the cut `hi` it flushed.
    pub(crate) async fn announce(
        &self, catalog: &BoundedCatalog, since: &BoundedCatalog, hi: TransactionKey, keys: Vec<KeyName>, chain: Digest,
    ) -> Result<Announce> {
        let through = Pos(u64::try_from(hi.tx_id.0).map_err(|_| Anomaly::fault("rtdb/flush", "A live batch precedes the journal"))?);
        let root = write_root(catalog, since, through, &self.store).await?;
        Ok(Announce { through, root: root.digest, codec: CATALOG_CODEC, keys, chain, fold: catalog.fold_digest(), t_through: hi.system_time })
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
            let Some((hi, publications)) = self.flush_cut.write(&head).await? else {
                return Ok(None);
            };
            // Read-back folds each `Publish`; the catalog then sits at the last of them, which is what the `Announce` names.
            self.append_group(lease, publications).await?;
            let announced = self.announce_root(lease, hi).await?;
            self.trim_to_recovery_roots(lease).await?;
            Ok(Some(announced))
        }).await
    }

    async fn announce_root(&mut self, lease: Lease, hi: TransactionKey) -> Result<Lsn> {
        let state = self.state();
        let catalog = state.transactions.head().image()?;
        let since = match &state.root_catalog {
            Some(since) => Arc::clone(since),
            None => Arc::clone(&crate::head::empty(self.options.database, &self.catalogs).catalog),
        };
        let keys = vec![KeyName { domain: crate::head::incarnation(self.options.database), generation: state.generation }];
        let chain = self.chain_at_head().await?;
        let announce = self.flush_cut.announce(&catalog, &since, hi, keys, chain).await?;
        self.append_group(lease, vec![Record::Announce(announce)]).await
    }

    /// Appends a builder's derived publication as the next record and reports the catalog's decision on it.
    /// Only an `Applied` decision is appended: replay folds every `Publish` it reads, so a refused one would stop it.
    pub async fn publish_derived(&mut self, record: PublishRecord) -> Result<Decision> {
        self.refresh().await?;
        let lease = self.authority()?;
        if !self.settled_for_flush(lease)? {
            return Err(Anomaly::new(AnomalyCategory::Busy, "rtdb/publish-unsettled",
                "A derived publication waits for the in-flight writes to apply"));
        }
        let state = self.state();
        let at = Pos(state.coordinates.position(next(state.head)?)?);
        let decision = state.transactions.head().catalog.decide(at, &record);
        if decision == Decision::Applied {
            self.append_group(lease, vec![Record::Publish(record)]).await?;
        }
        Ok(decision)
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
        let head = state.transactions.head();
        if !head.live().last_writes().is_empty() {
            return Err(Anomaly::new(AnomalyCategory::Busy, "rtdb/parking", "Rows remain unflushed at the parked head"));
        }
        let (announce, root) = state.announces.as_ref().map(|(_, newest)| (newest.announce.clone(), newest.root))
            .ok_or_else(|| Anomaly::new(AnomalyCategory::Busy, "rtdb/parking", "The database has no announced root to park on"))?;
        if !head.catalog.image_complete(announce.through) || head.image()?.top_digest() != announce.root {
            return Err(Anomaly::new(AnomalyCategory::Busy, "rtdb/parking", "The catalog moved past its newest root"));
        }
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

impl MultiDatabase {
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
