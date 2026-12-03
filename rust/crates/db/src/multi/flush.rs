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

use super::{Tenure, MultiDatabase, no_writer};
use crate::journal::next;

/// The catalog page codec an `Announce` names.
const CATALOG_CODEC: u64 = 1;

/// Passive: when to cut and the bounded resources a cut runs in.
/// It holds no journal state; the applied `Announce` positions live on `Committed`, where followers fold them too.
pub(crate) struct FlushCut {
    policy: FlushPolicy,
    memory: Arc<MemoryBudget>,
}

/// Why a cut runs: policy can wait for its thresholds, a park or a fork cannot.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Trigger {
    Policy,
    Park,
}

/// The parked image: no live rows remain, and two `Announce` records name the same `through`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Parked {
    pub through: Pos,
    pub root: ObjectRef,
    pub announce_at: Pos,
    /// What the control plane must wake the database for while it is parked.
    pub obligations: Vec<super::Obligation>,
}

impl FlushCut {
    pub(crate) fn new(limits: &Limits, max_age: Duration, memory: Arc<MemoryBudget>) -> Self {
        Self { policy: FlushPolicy::for_budget(limits.unannounced_bytes, max_age), memory }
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
    /// `store` seals the files under the writer's current generation.
    pub(crate) async fn write(&self, head: &HeadState, store: &Arc<dyn ObjectStore>) -> Result<Option<(TransactionKey, Vec<Record>)>> {
        let live = head.live();
        let Some(hi) = live.latest_completed_tx() else { return Ok(None) };
        let frozen = live.freeze(hi)?;
        if frozen.is_empty() {
            return Ok(None);
        }
        let through = Pos(u64::try_from(hi.tx_id.0).map_err(|_| Anomaly::fault("rtdb/flush", "A live batch precedes the journal"))?);
        let mut records = Vec::new();
        for mut wire in flush_cut(&frozen, through, &head.catalog, store, &self.memory).await? {
            let outputs = std::mem::take(&mut wire.outputs);
            let mut publication = Publication::try_from(wire)?;
            publication.outputs = outputs.iter().cloned().map(ObjectRef::try_from).collect::<Result<_>>()?;
            records.push(Record::publish(&publication, outputs)?);
        }
        Ok((!records.is_empty()).then_some((hi, records)))
    }

    /// Writes the pages of `catalog`, the head's image, named since the previous root, and returns the `Announce` that names the new
    /// one by the position `through` it covers and the system time of the newest transaction folded into it.
    pub(crate) async fn announce(
        &self, catalog: &BoundedCatalog, since: &BoundedCatalog, through: Pos, t_through: Timestamp, keys: Vec<KeyName>,
        chain: Digest, store: &Arc<dyn ObjectStore>,
    ) -> Result<Announce> {
        let root = write_root(catalog, since, through, store).await?;
        Ok(Announce { through, root: root.digest, codec: CATALOG_CODEC, keys, chain, fold: catalog.fold_digest(), t_through })
    }
}

impl MultiDatabase {
    /// Runs one flush cut if policy calls for it, and reports the journal position of its `Announce`.
    pub async fn flush(&mut self) -> Result<Option<Lsn>> {
        self.refresh().await?;
        let tenure = self.authority()?;
        self.flush_as(tenure, Trigger::Policy).await
    }

    /// The pipeline's cut between commit groups: no refresh, and nothing at all unless policy calls for a cut.
    pub(super) async fn flush_if_due(&mut self) -> Result<Option<Lsn>> {
        let Ok(tenure) = self.authority() else { return Ok(None) };
        self.flush_as(tenure, Trigger::Policy).await
    }

    pub(super) async fn flush_as(&mut self, tenure: Tenure, trigger: Trigger) -> Result<Option<Lsn>> {
        Box::pin(async move {
            if !self.settled_for_flush(tenure)? {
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
            let Some((_, publications)) = self.flush_cut.write(&head, &self.sealing()).await? else {
                return Ok(None);
            };
            // Read-back folds each `Publish`, and the live index absorbs the cut at the last of them.
            self.append_group(tenure, publications).await?;
            let announced = self.announce_root(tenure).await?;
            self.trim_to_recovery_roots(tenure).await?;
            self.register_roots(tenure, None).await?;
            if let Err(error) = self.reclaim_generations().await {
                tracing::warn!(code = %error.code, "Key reclamation after a flush did not finish; the next flush retries it");
            }
            Ok(Some(announced))
        }).await
    }

    /// Announces the head as a root through the head's position. Its image is the state after every record so far, so it
    /// may be cut only at a settled head, once every row at or below it is in a file it names.
    pub(super) async fn announce_root(&mut self, tenure: Tenure) -> Result<Lsn> {
        if !self.settled_for_flush(tenure)? {
            return Err(Anomaly::fault("rtdb/root-unsettled", "A root would be cut below an appended record"));
        }
        let state = self.state();
        let head = state.transactions.head();
        if !head.live().last_writes().is_empty() {
            return Err(Anomaly::fault("rtdb/root-covers-unflushed", "A root would cover rows that no file it names holds"));
        }
        let through = Pos(state.coordinates.position(state.head)?);
        let t_through = head.meta.head().system_time;
        let current = KeyName { domain: crate::head::incarnation(self.options.database), generation: state.generation };
        let catalog = head.catalog.sealed_under(current).await?.with_fold_meta(&head.meta)?;
        let since = match &state.root_catalog {
            Some(since) => Arc::clone(since),
            None => Arc::clone(&crate::head::empty(self.options.database, &self.catalogs).catalog),
        };
        let keys = self.root_keys(&catalog);
        let chain = self.chain_at_head().await?;
        let announce = self.flush_cut.announce(&catalog, &since, through, t_through, keys, chain, &self.sealing()).await?;
        self.register_roots(tenure, Some(&announce)).await?;
        self.append_group(tenure, vec![Record::Announce(announce)]).await
    }

    /// Appends a builder's derived publication as the next record and reports the catalog's decision on it, then
    /// announces the catalog alone if no rows wait to flush.
    /// Only an `Applied` decision is appended: replay folds every `Publish` it reads, so a refused one would stop it.
    pub async fn publish_derived(&mut self, record: PublishRecord) -> Result<Decision> {
        self.refresh().await?;
        let tenure = self.authority()?;
        if !self.settled_for_flush(tenure)? {
            return Err(Anomaly::new(AnomalyCategory::Busy, "rtdb/publish-unsettled",
                "A derived publication waits for the in-flight writes to apply"));
        }
        let state = self.state();
        let at = Pos(state.coordinates.position(next(state.head)?)?);
        let decision = state.transactions.head().catalog.decide(at, &record);
        if decision == Decision::Applied {
            self.append_group(tenure, vec![Record::Publish(record)]).await?;
            // With no rows to flush, nothing else would name the publication in a root.
            if let Err(error) = self.announce_catalog(tenure).await {
                tracing::warn!(code = %error.code, "The catalog-only announce after a publication did not finish; key reclamation retries it");
            }
        }
        Ok(decision)
    }

    /// Flushes until `image_complete` holds at the head, then appends a second `Announce` at the same `through`.
    /// Admission refuses new batches with `rtdb/parking` until this returns.
    pub async fn park(&mut self) -> Result<Parked> {
        self.refresh().await?;
        let tenure = self.authority()?;
        self.parking = true;
        let parked = self.park_as(tenure).await;
        self.parking = false;
        parked
    }

    async fn park_as(&mut self, tenure: Tenure) -> Result<Parked> {
        while self.flush_as(tenure, Trigger::Park).await?.is_some() {}
        self.announce_catalog(tenure).await?;
        let state = self.state();
        let head = state.transactions.head();
        if !head.live().last_writes().is_empty() {
            return Err(Anomaly::new(AnomalyCategory::Busy, "rtdb/parking", "Rows remain unflushed at the parked head"));
        }
        let (announce, root) = state.announces.as_ref().map(|(_, newest)| (newest.announce.clone(), newest.root))
            .ok_or_else(|| Anomaly::new(AnomalyCategory::Busy, "rtdb/parking", "The database has no announced root to park on"))?;
        if !head.catalog.image_complete(announce.through) || !state.names_newest_root()? {
            return Err(Anomaly::new(AnomalyCategory::Busy, "rtdb/parking", "The catalog moved past its newest root"));
        }
        let through = announce.through;
        let at = self.append_group(tenure, vec![Record::Announce(announce)]).await?;
        self.trim_to_recovery_roots(tenure).await?;
        self.register_roots(tenure, None).await?;
        let announce_at = Pos(self.state().coordinates.position(at)?);
        Ok(Parked { through, root, announce_at, obligations: self.obligations().await? })
    }

    /// Announces the head's catalog as a new root through the head, when no rows wait to flush and the catalog has moved
    /// past the newest root or still has pages to re-seal under the current generation. With no write to flush, an idle
    /// database names a published rewrite, and drains a retired generation from its pages, only so.
    pub(super) async fn announce_catalog(&mut self, tenure: Tenure) -> Result<Option<Lsn>> {
        let state = self.state();
        let Some((_, newest)) = state.announces.clone() else { return Ok(None) };
        let head = state.transactions.head();
        if !self.settled_for_flush(tenure)?
            || !head.live().last_writes().is_empty()
            || !head.catalog.image_complete(newest.announce.through)
        {
            return Ok(None);
        }
        let current = KeyName { domain: crate::head::incarnation(self.options.database), generation: state.generation };
        if state.names_newest_root()? && !head.catalog.reseal_pending(current) {
            return Ok(None);
        }
        let at = self.announce_root(tenure).await?;
        self.trim_to_recovery_roots(tenure).await?;
        self.register_roots(tenure, None).await?;
        Ok(Some(at))
    }

    /// The generations a root of `image` announced now needs: the current one, which seals the journal after it; and
    /// every one its live files and its pages are sealed under.
    pub(super) fn root_keys(&self, image: &BoundedCatalog) -> Vec<KeyName> {
        let current = KeyName { domain: crate::head::incarnation(self.options.database), generation: self.state().generation };
        let keys: std::collections::BTreeSet<_> = std::iter::once(current)
            .chain(image.fold().sealed_keys()).chain(image.fold().page_keys()).collect();
        keys.into_iter().collect()
    }

    /// The store this writer's units are sealed through: under its current generation.
    pub(super) fn sealing(&self) -> Arc<dyn ObjectStore> {
        self.options.units.sealing(KeyName { domain: crate::head::incarnation(self.options.database), generation: self.state().generation })
    }

    /// Announces the head's catalog until its pages are re-sealed, then re-announces the newest root under the current
    /// generation until no retained root names `retired`.
    /// Only a parked head is announced: with rows live, the next flushes drain it instead.
    pub(super) async fn reannounce_past(&mut self, tenure: Tenure, retired: KeyName) -> Result<()> {
        loop {
            let state = self.state();
            let Some((previous, newest)) = state.announces.clone() else { return Ok(()) };
            if !previous.iter().chain([&newest]).any(|announced| announced.announce.keys.contains(&retired)) {
                return Ok(());
            }
            if self.announce_catalog(tenure).await?.is_some() {
                continue;
            }
            let state = self.state();
            let head = state.transactions.head();
            if !self.settled_for_flush(tenure)?
                || !head.live().last_writes().is_empty()
                || !head.catalog.image_complete(newest.announce.through)
                || !state.names_newest_root()?
            {
                return Ok(());
            }
            let mut announce = newest.announce;
            announce.keys = self.root_keys(head.catalog.as_ref());
            if announce.keys.contains(&retired) {
                return Ok(());
            }
            self.append_group(tenure, vec![Record::Announce(announce)]).await?;
            self.trim_to_recovery_roots(tenure).await?;
            self.register_roots(tenure, None).await?;
        }
    }

    /// Appends consecutive control records as one acknowledged group and reports the position of the last.
    async fn append_group(&mut self, tenure: Tenure, records: Vec<Record>) -> Result<Lsn> {
        let generation = self.state().generation;
        let mut writes = Vec::with_capacity(records.len());
        for record in records {
            writes.push(self.reserve_control(tenure, generation, record)?);
        }
        let last = writes.last().map(|write| write.at).ok_or_else(no_writer)?;
        self.commit_group(tenure, writes).await?;
        Ok(last)
    }

    /// A cut freezes the applied head, so no decided write may be waiting to apply, and no timed write may straddle the cut.
    fn settled_for_flush(&self, tenure: Tenure) -> Result<bool> {
        let state = self.state();
        let writer = self.writer.as_ref().filter(|writer| writer.tenure.epoch == tenure.epoch).ok_or_else(no_writer)?;
        Ok(writer.acknowledged == state.head && writer.pipeline.in_flight() == 0
            && state.transactions.recover_pending().is_none())
    }

    /// Trims through the previous `Announce`, keeping two recovery roots, unless a hold or a Store watch retains it.
    pub(super) async fn trim_to_recovery_roots(&mut self, tenure: Tenure) -> Result<()> {
        let Some((Some(previous), newest)) = self.state().announces.clone() else { return Ok(()) };
        if previous.at < self.state().journal_floor || self.trim_refusal(previous.at)?.is_some() {
            return Ok(());
        }
        let certified = self.stream.certify_announce(previous.at, newest.at, self.state().head).await?;
        self.require_authority(tenure)?;
        self.stream.trim(tenure.epoch, certified).await.map_err(|error| self.mutation_failed(error))?;
        self.refresh().await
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

/// The page cache the catalog of one database reads through, sized from its share of node `cache_bytes` and charged
/// to the database's memory budget.
pub(crate) fn page_cache(bytes: u64, memory: &Arc<MemoryBudget>) -> Arc<PageCache> {
    PageCache::new(memory.scope_with_limit(usize::try_from(bytes).unwrap_or(usize::MAX)))
}
