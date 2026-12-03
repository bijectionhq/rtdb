//! The holder's flush cut (bounded-holder-cutover §2.3).
//!
//! A cut appends `FlushCut` through the newest completed transaction, which seals the live index there, and uploads one L0 file per table written since its last flush while later writes go on committing.
//! It then appends one `Publish` per table, which the live index absorbs once every table has, writes the catalog pages, appends an `Announce` through the `FlushCut`, and trims the journal through the previous `Announce`.

use std::{collections::BTreeSet, sync::Arc, time::Duration};

use rtdb_format::{PublishRecord, journal::Record, keys::published_object_key};
use rtdb_fold::digest::{Digest, chain_link, chain_seed, stored_frame_digest};
use rtdb_index::{
    catalog::{BoundedCatalog, Decision, PageCache, pages::root_key, pressure::Limits},
    FrozenLive,
    fold_meta::FoldMeta,
    head::HeadState,
};
use rtdb_replication::flush::{FlushPolicy, PublicationStores, flush_cut, write_root};
use rtdb_storage::{ObjectKey, ObjectStore, sealing::{keyrings::PublicationKeys, unit_store::{UnitStore, UploadTag}}};
use rtdb_stream_journal::Lsn;
use rtdb_types::{
    Anomaly, AnomalyCategory, MemoryBudget, Result, StatsSeed, Timestamp, TxId,
    TableRef,
    kernel::{Announce, LineageId, ObjectName, ObjectRef, Pos},
};

use super::{Obligation, ObligationReason, ObligationSet, Tenure, MultiDatabase, no_writer};
use crate::domain::{Retirement, record_retirement};
use crate::journal::next;

/// The window a root cut's `Collect` due item is rounded up to.
const COLLECT_ROUNDING: Duration = Duration::from_secs(60);

/// How long keepers seal records under one at-rest key (SPEC r4 §2.9): a writer trims at least this often.
pub const EPOCH: Duration = Duration::from_secs(24 * 60 * 60);

/// The catalog page codec an `Announce` names.
const CATALOG_CODEC: u64 = 1;

/// How many times a root is cut again because an erase entry naming a table it sketches landed while it was written.
const DROP_ATTEMPTS: usize = 4;

/// What a root covers: a flush cut's `FlushCut`, with the fold metadata frozen there, or the head as it stands.
#[derive(Clone)]
pub(super) enum RootCut {
    Flush { through: Pos, meta: Arc<FoldMeta> },
    Head,
}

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

/// A parked image with no live rows, named by an `Announce` that covers its predecessor.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Parked {
    pub through: Pos,
    pub root: ObjectRef,
    pub announce_at: Pos,
    /// What the control plane must wake the database for while it is parked.
    pub obligations: super::ObligationSet,
}

impl FlushCut {
    pub(crate) fn new(limits: &Limits, max_age: Duration, memory: Arc<MemoryBudget>) -> Self {
        Self { policy: FlushPolicy::for_budget(limits.unannounced_bytes, max_age), memory }
    }

    pub(crate) fn due(&self, head: &HeadState, now: Timestamp, trigger: Trigger) -> bool {
        let live = head.live();
        if live.last_writes().is_empty() && live.batch_times().is_empty() {
            return false;
        }
        let oldest = live.batch_times().values().next()
            .map(|oldest| Duration::from_micros(u64::try_from(now.0.saturating_sub(oldest.0)).unwrap_or(0)));
        trigger == Trigger::Park || self.policy.due(live.live_batch_bytes(), oldest)
    }

    /// Writes the pages of `catalog`, the head's image, named since the previous root, sealed as the root's own
    /// publication, and returns the `Announce` that names the new one by the position `through` it covers and the system
    /// time of the newest transaction folded into it. The pages' names are recorded in the root's keyring before it
    /// returns, so the caller may append the `Announce` at once.
    pub(crate) async fn announce(
        &self, catalog: &BoundedCatalog, since: &BoundedCatalog, through: Pos, t_through: Timestamp, chain: Digest,
        publication: &Publication,
    ) -> Result<Announce> {
        let root = write_root(catalog, since, through, &publication.store).await?;
        publication.keys.publish().await?;
        Ok(Announce { through, root: root.digest, codec: CATALOG_CODEC, chain, fold: catalog.fold_digest(), t_through })
    }
}

/// Passive: one publication's keyring, and the store that seals its objects under it, tagged with the writer's tenure.
pub(crate) struct Publication {
    pub(crate) keys: Arc<PublicationKeys>,
    pub(crate) store: Arc<dyn ObjectStore>,
}

/// Passive: where a writer's publications seal their objects: a new keyring of the database's fork family each.
#[derive(Clone)]
pub(crate) struct Publications {
    units: UnitStore,
    lineage: LineageId,
    tag: Arc<dyn UploadTag>,
}

impl Publications {
    /// A new publication, whose keyring is created at its first upload.
    pub(crate) fn publication(&self) -> Publication {
        let keys = Arc::new(PublicationKeys::new(Arc::clone(self.units.keys()), self.lineage));
        Publication { store: self.units.sealing(Arc::clone(&keys), Arc::clone(&self.tag)), keys }
    }
}

/// Passive: the publications of one flush cut, one per table it publishes, kept so that each records its object names
/// before the cut's `Publish` records are appended.
struct CutPublications {
    publications: Publications,
    opened: std::sync::Mutex<Vec<Arc<PublicationKeys>>>,
}

impl PublicationStores for CutPublications {
    fn publication(&self, _table: &TableRef) -> Arc<dyn ObjectStore> {
        let Publication { keys, store } = self.publications.publication();
        self.opened.lock().unwrap_or_else(std::sync::PoisonError::into_inner).push(keys);
        store
    }
}

/// One flush cut's upload, taken from the head at its `FlushCut` and run off the writer: the frozen rows, the catalog
/// they publish against, the seed their meta blooms hash under, and the publications and memory the upload runs in.
pub(crate) struct CutUpload {
    at: u64,
    frozen: FrozenLive,
    catalog: Arc<BoundedCatalog>,
    seed: StatsSeed,
    publications: Publications,
    memory: Arc<MemoryBudget>,
    #[cfg(test)]
    gate: Option<Arc<tokio::sync::Semaphore>>,
}

/// The `Publish` records of the cut whose `FlushCut` is at `at`, with the keyrings their objects are sealed under.
pub(crate) struct UploadedCut {
    pub(super) at: u64,
    pub(super) publications: Vec<Record>,
    pub(super) keys: Vec<Arc<PublicationKeys>>,
}

impl CutUpload {
    pub(super) fn new(
        at: u64, frozen: FrozenLive, catalog: Arc<BoundedCatalog>, seed: StatsSeed, publications: Publications, memory: Arc<MemoryBudget>,
    ) -> Self {
        Self {
            at, frozen, catalog, seed, publications, memory,
            #[cfg(test)]
            gate: None,
        }
    }

    /// Writes one L0 file per table with frozen rows, each sealed under a keyring of its own, and returns one `Publish`
    /// per table. Nothing is appended: the files are durable objects that only an applied `Announce` makes reachable.
    pub(crate) async fn upload(self) -> Result<UploadedCut> {
        #[cfg(test)]
        if let Some(gate) = &self.gate {
            gate.acquire().await.map_err(|_| Anomaly::fault("rtdb/flush", "The test's upload gate closed"))?.forget();
        }
        let stores = CutPublications { publications: self.publications, opened: std::sync::Mutex::default() };
        let publications = if self.frozen.is_empty() && self.frozen.batches().is_empty() {
            Vec::new()
        } else {
            let through = Pos(u64::try_from(self.frozen.hi().tx_id.0)
                .map_err(|_| Anomaly::fault("rtdb/flush", "A live batch precedes the journal"))?);
            flush_cut(&self.frozen, through, &self.catalog, &stores, &self.memory, self.seed).await?
                .into_iter()
                .map(Record::Publish)
                .collect()
        };
        Ok(UploadedCut { at: self.at, publications, keys: stores.opened.into_inner().unwrap_or_else(std::sync::PoisonError::into_inner) })
    }
}

impl MultiDatabase {
    /// Runs one flush cut if policy calls for it, and reports the journal position of its `Announce`.
    pub async fn flush(&mut self) -> Result<Option<Lsn>> {
        self.refresh().await?;
        let tenure = self.authority()?;
        let flushed = self.flush_as(tenure, Trigger::Policy).await?;
        self.trim_for_epoch(tenure).await?;
        Ok(flushed)
    }

    /// Once an epoch (SPEC r4 §2.9, §9 Q20), the writer flushes what is live and cuts two roots, trimming through the
    /// first: the log then holds only records appended this epoch, so an idle awake database never pins an old epoch's
    /// key on its keepers. A parked database holds nothing on keepers and needs no trim.
    /// It runs at the earlier of [`EPOCH`] since the last and the log's oldest held epoch falling before today, so the
    /// writer has trimmed a day before keepers may forget its key and never needs a forgotten day back.
    async fn trim_for_epoch(&mut self, tenure: Tenure) -> Result<()> {
        let now = (self.clock)();
        let micros = i64::try_from(EPOCH.as_micros()).unwrap_or(i64::MAX);
        let cadence = self.writer.as_ref().is_some_and(|writer| now.0.saturating_sub(writer.trimmed_at.0) >= micros);
        let aged = self.stream.oldest_epoch_held().is_some_and(|day| day < rtdb_stream_journal::log::day_of(now.0));
        let due = self.writer.is_some() && (cadence || aged);
        if !due || !self.settled_for_flush(tenure)? {
            return Ok(());
        }
        while self.flush_as(tenure, Trigger::Park).await?.is_some() {}
        for _ in 0..2 {
            self.announce_current_root(tenure).await?;
            self.trim_to_recovery_roots(tenure).await?;
        }
        self.register_roots(tenure, None).await?;
        if let Some(writer) = self.writer.as_mut() {
            writer.trimmed_at = now;
        }
        // An awake writer is never parked, so this is what retires its root objects, at most an epoch late.
        self.collect_or_warn().await;
        Ok(())
    }

    /// One whole flush cut, its upload included, as the direct API, a park, a fork basis and a rotation run it.
    pub(super) async fn flush_as(&mut self, tenure: Tenure, trigger: Trigger) -> Result<Option<Lsn>> {
        Box::pin(async move {
            let Some(upload) = self.begin_cut(tenure, trigger).await? else { return Ok(None) };
            let uploaded = upload.upload().await?;
            self.finish_cut(tenure, uploaded).await
        }).await
    }

    /// Begins a flush cut if policy calls for one, or resumes the one a `FlushCut` left unannounced, and returns its
    /// upload. A new cut appends `FlushCut` through the newest completed transaction, which seals the live index there:
    /// later writes apply to a new segment while the upload runs. Only an undecided timed write holds a cut back.
    pub(crate) async fn begin_cut(&mut self, tenure: Tenure, trigger: Trigger) -> Result<Option<CutUpload>> {
        if self.state().cut.is_none() {
            let state = self.state();
            if state.transactions.recover_pending().is_some() {
                return match trigger {
                    Trigger::Policy => Ok(None),
                    Trigger::Park => Err(Anomaly::new(AnomalyCategory::Busy, "rtdb/flush-unsettled",
                        "A flush cut waits for the undecided timed write")),
                };
            }
            let head = state.transactions.head();
            if !self.flush_cut.due(head, (self.clock)(), trigger) {
                return Ok(None);
            }
            let Some(hi) = head.live().latest_completed_tx() else { return Ok(None) };
            let position = u64::try_from(hi.tx_id.0).map_err(|_| Anomaly::fault("rtdb/flush", "A live batch precedes the journal"))?;
            let tx_lsn = state.coordinates.lsn(position)?;
            self.append_group(tenure, vec![Record::FlushCut { tx_lsn: tx_lsn.0 }]).await?;
        }
        // A cut re-reads the lineage chain's ledgers, so no version an entry written before it erases reaches its files.
        self.refresh_ledgers().await?;
        let erased = self.ledger_reads.current();
        self.masked_under(&self.ledger_reads.mark());
        let state = self.state();
        let cut = state.cut.clone().ok_or_else(|| Anomaly::fault("rtdb/flush", "The flush cut did not fold"))?;
        let head = state.transactions.head();
        let upload = CutUpload::new(
            cut.at,
            head.live().freeze(cut.hi)?.masking_erased(&erased, &self.flush_cut.memory)?,
            Arc::new(head.with_staged_allocations()?),
            head.snapshot.stats_seed(),
            self.publications(),
            Arc::clone(&self.flush_cut.memory),
        );
        #[cfg(test)]
        let upload = CutUpload { gate: self.upload_gate.clone(), ..upload };
        Ok(Some(upload))
    }

    /// Records each of an uploaded cut's publications in its keyring, then appends its `Publish` records, which the
    /// live index absorbs at the last of them, then its `Announce` through the `FlushCut`. A keyring that fails to
    /// record its names fails the cut with nothing appended. An upload for a cut another path already announced
    /// appends nothing; its files are collected unreachable, and their keyrings retired with them.
    pub(crate) async fn finish_cut(&mut self, tenure: Tenure, uploaded: UploadedCut) -> Result<Option<Lsn>> {
        let Some(cut) = self.state().cut.clone().filter(|cut| cut.at == uploaded.at) else { return Ok(None) };
        for keys in &uploaded.keys {
            keys.publish().await?;
        }
        if !uploaded.publications.is_empty() {
            self.append_group(tenure, uploaded.publications).await?;
        }
        let announced = self.announce_root(tenure, RootCut::Flush { through: Pos(cut.at), meta: Arc::clone(&cut.meta) }).await?;
        self.trim_to_recovery_roots(tenure).await?;
        self.register_roots(tenure, None).await?;
        Ok(Some(announced))
    }

    /// Announces the head's catalog as a root through what `cut` covers, with the fold metadata there.
    /// A root claims every row at or below `through`, so none may still be live.
    ///
    /// The catalog first drops the column sketches of every table an inherited erase names past its last drop, by a
    /// `SketchesDropped` every replica folds at the same position. The erase job may puncture the stats page of this
    /// database's newest root once its ledger entry is written, and a replica that installs that root afterwards holds
    /// the page's successor, without those sketches, where this writer holds the page: the drop makes the two equal
    /// again before any root they would compare. The ledgers are read once more after the root object is written,
    /// since the job reads the newest root object to decide whether to puncture: an entry it may have acted on lands
    /// before that read, and so before this one. A root an entry overtook is cut again rather than announced.
    pub(super) async fn announce_root(&mut self, tenure: Tenure, cut: RootCut) -> Result<Lsn> {
        for _ in 0..DROP_ATTEMPTS {
            let dropped = self.drop_inherited_sketches(tenure).await?;
            if let Some(announced) = self.announce_root_once(tenure, &cut).await? {
                if dropped {
                    self.rerun_erasures().await;
                }
                return Ok(announced);
            }
        }
        Err(Anomaly::new(AnomalyCategory::Busy, "rtdb/root-overtaken",
            "Erase ledger entries kept landing while the root was written; the root is cut again later"))
    }

    /// Re-reads the lineage chain's ledgers and appends a `SketchesDropped` for each table they name past its last drop.
    /// Answers whether it appended one.
    async fn drop_inherited_sketches(&mut self, tenure: Tenure) -> Result<bool> {
        self.refresh_ledgers().await?;
        let tables = self.state().transactions.head().catalog.table_catalog().sketch_drops(&self.ledger_reads.current());
        if tables.is_empty() { return Ok(false) }
        self.append_group(tenure, vec![Record::SketchesDropped { tables }]).await?;
        Ok(true)
    }

    /// Arms each erase job of the lineage chain: a pass punctures the stats pages of older roots it held back while this
    /// database had not yet dropped their sketches.
    async fn rerun_erasures(&self) {
        let ancestors = self.state().transactions.head().meta.ancestors().iter()
            .map(|ancestor| uuid::Uuid::from_bytes(ancestor.incarnation)).collect();
        match self.options.domain_storage.chain_of(self.options.database, ancestors).await {
            Ok(chain) => for issuer in chain {
                self.arm_erasure(issuer).await;
            },
            Err(error) => tracing::warn!(code = %error.code, database = %self.options.database,
                "The erase jobs of a root that dropped sketches could not be armed; their next timer runs them"),
        }
    }

    /// Writes and announces the root once, unless an erase entry overtook it, in which case nothing is appended.
    async fn announce_root_once(&mut self, tenure: Tenure, cut: &RootCut) -> Result<Option<Lsn>> {
        let state = self.state();
        let (through, meta) = match cut {
            RootCut::Flush { through, meta } => (*through, Arc::clone(meta)),
            RootCut::Head => {
                if !self.settled_for_flush(tenure)? {
                    return Err(Anomaly::fault("rtdb/root-unsettled", "A root would be cut below an appended record"));
                }
                (Pos(state.coordinates.position(state.head)?), Arc::clone(&state.transactions.head().meta))
            }
        };
        let head = state.transactions.head();
        let covered = i64::try_from(through.0).map(TxId)
            .map_err(|_| Anomaly::fault("rtdb/flush", "An announced position exceeds the transaction id range"))?;
        if !head.live().tables_through(covered).is_empty()
            || head.live().batch_times().range(..=through.0).next().is_some()
        {
            return Err(Anomaly::fault("rtdb/root-covers-unflushed", "A root would cover rows that no file it names holds"));
        }
        let t_through = meta.head().system_time;
        let catalog = head.catalog.with_fold_meta(&meta)?;
        let since = match &state.root_catalog {
            Some(since) => Arc::clone(since),
            None => Arc::clone(&crate::head::empty(self.options.database, &self.catalogs).catalog),
        };
        let previous = state.announces.as_ref().map(|(_, newest)| newest.root);
        let chain = self.chain_at(through).await?;
        let publication = self.publications().publication();
        let announce = self.flush_cut.announce(&catalog, &since, through, t_through, chain, &publication).await?;
        let retires = self.record_retirement(&since, &catalog, previous, &announce).await?;
        self.register_roots(tenure, Some(&announce)).await?;
        self.put_root_object(tenure, announce.clone(), meta.fork_depth()).await?;
        self.refresh_ledgers().await?;
        if !self.state().transactions.head().catalog.table_catalog().sketch_drops(&self.ledger_reads.current()).is_empty() {
            return Ok(None);
        }
        let announced = self.append_group(tenure, vec![Record::Announce(announce)]).await?;
        // The root is registered and announced; an erase it escaped is run for it here. A failure re-arms the issuer's
        // job as a due item, so it does not fail the announce.
        if let Err(error) = self.cover_unrooted().await {
            tracing::error!(code = %error.code, database = %self.options.database,
                "An erase newer than the versions a root holds could not be run for it");
        }
        if retires {
            self.arm_collect().await;
        }
        Ok(Some(announced))
    }

    /// Records what the root `announce` names retires relative to `since`, the image of `previous`, the root it
    /// supersedes, and what it adds, before the `Announce` (IDEAL §5 GC step 1). Answers whether it retires anything.
    pub(super) async fn record_retirement(
        &self, since: &BoundedCatalog, catalog: &BoundedCatalog, previous: Option<ObjectRef>, announce: &Announce,
    ) -> Result<bool> {
        let root = crate::head::root(self.options.database, announce);
        let changes = since.changes_to(catalog).await?;
        let published = |names: BTreeSet<ObjectName>| names.into_iter()
            .map(|name| Ok(ObjectKey::new(published_object_key(name)?)?))
            .collect::<Result<BTreeSet<_>>>();
        let mut retired = changes.retired_pages;
        retired.extend(published(changes.retired_objects)?);
        if let Some(previous) = previous.filter(|previous| *previous != root) {
            retired.insert(root_key(&previous)?);
        }
        let mut added = changes.added_pages;
        added.extend(published(changes.added_objects)?);
        added.insert(root_key(&root)?);
        added.insert(super::roots::root_key(self.options.database, self.state().coordinates.lsn(announce.through.0)?)?);
        let retires = !retired.is_empty();
        let retirement = Retirement::new(announce.through.0, root.digest, retired, added);
        record_retirement(self.store.as_ref(), self.options.database, &retirement).await?;
        Ok(retires)
    }

    /// Arms this database's `Collect` due item, so that a pass deletes what the root just announced retired whether or
    /// not the writer is still running then. Its time is rounded up to a whole `COLLECT_ROUNDING`, so every root cut
    /// within one window arms the same create-only marker. A failure leaves the record for the next event that collects.
    pub(super) async fn arm_collect(&self) {
        let Some(sink) = self.options.obligation_sink.clone() else { return };
        let window = i64::try_from(COLLECT_ROUNDING.as_micros()).unwrap_or(i64::MAX);
        let now = (self.clock)().0;
        let at = Timestamp(now.saturating_add(window - now.rem_euclid(window)));
        let state = self.state();
        let armed = match state.coordinates.position(state.head) {
            Ok(through) => {
                let set = ObligationSet { through, obligations: vec![Obligation { at, reason: ObligationReason::Collect }] };
                sink.arm(self.options.database, &set).await
            }
            Err(error) => Err(error),
        };
        if let Err(error) = armed {
            tracing::warn!(database = %self.options.database, code = %error.code, "Could not arm the collection due item");
        }
    }

    /// Writes the root `announce` names as `db/<db>/roots/<through>`, exact at the position of its `FlushCut`, with the
    /// newest masking position at or below it and the fork depth the fold carries, before the `Announce` is appended.
    async fn put_root_object(&self, tenure: Tenure, announce: Announce, depth: u32) -> Result<()> {
        let through = self.state().coordinates.lsn(announce.through.0)?;
        let last_masking = self.last_masking().await?.min(through);
        let root = super::roots::RootRef { announce, through, last_masking, depth };
        super::roots::put_root(self.store.as_ref(), self.options.database, tenure.epoch.0, &root).await
    }

    async fn announce_current_root(&mut self, tenure: Tenure) -> Result<Lsn> {
        if !self.settled_for_flush(tenure)? {
            return Err(Anomaly::fault("rtdb/root-unsettled", "A root would be cut below an appended record"));
        }
        self.announce_root(tenure, RootCut::Head).await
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
        if self.state().cut.is_some() {
            return Err(cut_in_progress());
        }
        let state = self.state();
        let at = Pos(state.coordinates.position(next(state.head)?)?);
        if record.publication().horizon.is_some_and(|horizon| horizon > state.compaction_horizon()) {
            return Err(Anomaly::incorrect("rtdb/horizon-above-holds",
                "The publication drops versions a hold or the history floor still keeps"));
        }
        let restored = state.transactions.head().meta.restores().last().map(|restore| restore.at);
        if !record.publication().inputs.is_empty() && restored.is_some_and(|at| record.publication().base.0 < at) {
            return Err(Anomaly::incorrect("rtdb/publish-before-restore",
                "The job was planned before a restore, so it read the restored files uncapped"));
        }
        let decision = state.transactions.head().catalog.decide(at, &record);
        if decision == Decision::Applied {
            crate::domain::record_unrooted(self.store.as_ref(), self.options.database, at.0, &published_keys(&record)?).await?;
            self.append_group(tenure, vec![Record::Publish(record)]).await?;
            // With no rows to flush, nothing else would name the publication in a root.
            if let Err(error) = self.announce_catalog(tenure).await {
                tracing::warn!(code = %error.code, "The catalog-only announce after a publication did not finish; key reclamation retries it");
            }
        }
        Ok(decision)
    }

    /// Flushes until `image_complete` holds, then announces a root covering the first announcement.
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
        if self.state().announces.is_none() {
            self.announce_current_root(tenure).await?;
        } else {
            self.announce_catalog(tenure).await?;
        }
        let state = self.state();
        let head = state.transactions.head();
        if !head.live().last_writes().is_empty() || !head.live().batch_times().is_empty() || state.cut.is_some() {
            return Err(Anomaly::new(AnomalyCategory::Busy, "rtdb/parking", "Batches remain unflushed at the parked head"));
        }
        let (_, newest) = state.announces.as_ref()
            .ok_or_else(|| Anomaly::new(AnomalyCategory::Busy, "rtdb/parking", "The database has no announced root to park on"))?;
        if !head.catalog.image_complete(newest.announce.through) || !state.names_newest_root()? {
            return Err(Anomaly::new(AnomalyCategory::Busy, "rtdb/parking", "The catalog moved past its newest root"));
        }
        let at = self.announce_current_root(tenure).await?;
        let (_, newest) = self.state().announces.as_ref().filter(|(_, newest)| newest.at == at)
            .ok_or_else(|| Anomaly::fault("rtdb/parking", "The parked root did not apply"))?;
        let (through, root) = (newest.announce.through, newest.root);
        self.trim_to_recovery_roots(tenure).await?;
        self.register_roots(tenure, None).await?;
        let announce_at = Pos(self.state().coordinates.position(at)?);
        Ok(Parked { through, root, announce_at, obligations: self.obligations().await? })
    }

    /// Announces the head's catalog as a new root through the head, when no rows wait to flush and the catalog has moved
    /// past the newest root. With no write to flush, an idle database names a published rewrite only so.
    pub(super) async fn announce_catalog(&mut self, tenure: Tenure) -> Result<Option<Lsn>> {
        let state = self.state();
        let Some((_, newest)) = state.announces.clone() else { return Ok(None) };
        let head = state.transactions.head();
        if !self.settled_for_flush(tenure)?
            || state.cut.is_some()
            || !head.live().last_writes().is_empty()
            || !head.live().batch_times().is_empty()
            || !head.catalog.image_complete(newest.announce.through)
        {
            return Ok(None);
        }
        if state.names_newest_root()? {
            return Ok(None);
        }
        let at = self.announce_current_root(tenure).await?;
        self.trim_to_recovery_roots(tenure).await?;
        self.register_roots(tenure, None).await?;
        Ok(Some(at))
    }

    /// Where this writer's publications seal their objects: in the database's fork family, tagged with its tenure.
    pub(super) fn publications(&self) -> Publications {
        let tag = crate::domain::TenureTag::new(Arc::clone(&self.store), self.options.database, self.tenure.map(|tenure| tenure.epoch.0));
        Publications { units: self.options.units.clone(), lineage: self.state().transactions.head().meta.lineage(), tag }
    }

    /// Appends consecutive control records as one acknowledged group and reports the position of the last.
    pub(super) async fn append_group(&mut self, tenure: Tenure, records: Vec<Record>) -> Result<Lsn> {
        let mut writes = Vec::with_capacity(records.len());
        for record in records {
            writes.push(self.reserve_control(tenure, record)?);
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
        let covered = self.state().coordinates.lsn(newest.announce.through.0)?;
        if previous.at > covered || previous.at < self.state().journal_floor || self.trim_refusal(previous.at)?.is_some() {
            return Ok(());
        }
        let durable = super::roots::durable_root(self.store.as_ref(), self.options.database, covered).await?;
        let certified = self.stream.certify_announce(previous.at, newest.at, self.state().head, &durable).await?;
        self.require_authority(tenure)?;
        self.stream.trim(tenure.epoch, certified).await.map_err(|error| self.mutation_failed(error))?;
        self.refresh().await
    }
}

impl MultiDatabase {
    /// Links the retained frames between the newest root and the cut the next root covers.
    pub(super) async fn chain_at(&self, through: Pos) -> Result<Digest> {
        let state = self.state();
        let target = state.coordinates.lsn(through.0)?;
        if target > state.head {
            return Err(Anomaly::fault("rtdb/flush-chain", "The root covers a position above the applied head"));
        }
        let (mut chain, mut from) = match state.announces.as_ref() {
            Some((_, newest)) if newest.announce.through <= through => {
                (newest.announce.chain, next(state.coordinates.lsn(newest.announce.through.0)?)?)
            }
            Some(_) => return Err(Anomaly::fault("rtdb/flush-chain", "The root precedes the newest covered position")),
            // A fork child's log starts after the parent root it was cut at, with `Forked`.
            None if state.journal_floor == Lsn(1) || state.forked.is_some() => {
                (chain_seed(crate::head::incarnation(self.options.database)), state.journal_floor)
            }
            None => return Err(Anomaly::fault("rtdb/flush-chain", "The journal was trimmed with no announced root")),
        };
        while from <= target {
            let page = self.stream.read(from).await.map_err(crate::journal::journal_error)?;
            let start = from;
            for (lsn, bytes) in page.records.into_iter().take_while(|(lsn, _)| *lsn <= target) {
                if lsn != from {
                    return Err(Anomaly::fault("rtdb/flush-chain", "The journal page skips a record of the chain"));
                }
                chain = chain_link(chain, stored_frame_digest(&bytes));
                from = next(lsn)?;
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
    PageCache::funding_reads_from(memory.scope_with_limit(usize::try_from(bytes).unwrap_or(usize::MAX)), Arc::clone(memory))
}

pub(crate) fn cut_in_progress() -> Anomaly {
    Anomaly::new(AnomalyCategory::Busy, "rtdb/cut-in-progress", "The catalog waits for the flush cut in progress to be announced")
}

/// The store keys of every object `record` adds: its outputs' data, metadata and derived files, and its derivations'.
fn published_keys(record: &PublishRecord) -> Result<Vec<ObjectKey>> {
    record.wire().outputs.iter().flat_map(|file| file.object_names())
        .chain(record.derivations().iter().flat_map(|derivation| derivation.artefacts().iter().map(|(name, _)| *name)))
        .map(|name| -> Result<ObjectKey> { Ok(ObjectKey::new(rtdb_format::keys::published_object_key(name)?)?) })
        .collect()
}
