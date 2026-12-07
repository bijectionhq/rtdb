//! The writer's flush cut (bounded-writer-cutover §2.3).
//!
//! A cut appends `FlushCut` through the newest completed transaction, which seals the live index there, and uploads one L0 file per table written since its last flush while later writes go on committing.
//! It then appends one `Publish` per table, which the live index absorbs once every table has, writes the catalog pages, appends an `RootPublish` through the tip the `FlushCut` follows, and drops each rolled log segment the newest root's checkpoint covers (IDEAL §0.1).

use rtdb_fold_persisted::meta::FoldMetaView;
use futures::StreamExt;
use logkeeper_contract::{Head, Versioned};
use rtdb_log::{no_writer, restorable_floor::RestorableFloor};
use std::{collections::{BTreeMap, BTreeSet}, sync::Arc, time::Duration};

use rtdb_format::{PublishRecord, log_record::Record};
use rtdb_columnar::object_keys::published_object_key;
use {rtdb_budget::kernel::Digest, rtdb_fold_core::digest::{chain_link, chain_seed}};
use rtdb_fold_persisted::pages::{BoundedCatalog, CatalogEvent, PageCache, root_key};
use rtdb_fold_persisted::head::HeadState;
use rtdb_fold_persisted::table_catalog::Limits;
use rtdb_fold_persisted::live::FrozenLive;
use rtdb_fold_persisted::table_catalog::Decision;
use rtdb_fold_persisted::meta::FoldMeta;
use rtdb_maintenance::jobs::{JobReply, JobRequest, JobRoot};
use crate::flush_cut::{FlushPolicy, PublicationStores, flush_cut};
use rtdb_fold_persisted::catalog::roots::write_root;
use rtdb_store::key::ObjectKey;
use rtdb_unit_store::ObjectStore;
use rtdb_unit_store::upload_tags::UploadTag;
use rtdb_unit_store::unit_store::LineageStore;
use rtdb_unit_store::keyrings::PublicationKeys;
use logkeeper_contract::Lsn;
use {
    rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, id::{StatsSeed, TableRef}, timestamp::Timestamp, coord::Version, position::TxId},
    rtdb_budget::{memory::MemoryBudget, kernel::{RootPublish, ObjectName, ObjectRef}},
};

use rtdb_store::directory::obligations::{Obligation, ObligationReason, ObligationSet};
use super::{WriterEpoch, MultiDatabase};
use rtdb_unit_store::root_registry::RegisteredPin;
use rtdb_unit_store::retirements::{self, Retirement};
use rtdb_fold_persisted::placed_roots::RootRef;
use rtdb_log::segment_log::next;

/// The window a root cut's `Collect` due item is rounded up to.
const COLLECT_ROUNDING: Duration = Duration::from_secs(60);

/// The catalog page codec an `RootPublish` names.
pub(crate) const CATALOG_CODEC: u64 = 1;

/// How many times a root is cut again because an erase entry naming a table it sketches landed while it was written.
pub(super) const DROP_ATTEMPTS: usize = 4;

/// What a root covers: a flush cut's `FlushCut`, with the fold metadata frozen there, or the head as it stands.
#[derive(Clone)]
pub(super) enum RootCut {
    Flush { through: Version, meta: Arc<FoldMeta> },
    Head,
}

/// Passive: when to cut and the bounded resources a cut runs in.
/// It holds no log state; the applied `RootPublish` positions live on `Committed`, where followers fold them too.
pub(crate) struct FlushCut {
    policy: FlushPolicy,
    memory: Arc<MemoryBudget>,
    /// The oldest erase-ledger state under which versions still outside a published root were written.
    pub(super) unrooted: Option<rtdb_fold_core::erase_mask::LedgerMark>,
    /// Holds each cut's upload until a test releases a permit.
    #[cfg(test)]
    pub(super) upload_gate: Option<Arc<tokio::sync::Semaphore>>,
}

/// Why a cut runs: policy can wait for its thresholds, a park or a fork cannot.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Trigger {
    Policy,
    Park,
}

/// A parked image with no live rows, named by an `RootPublish` that covers its predecessor.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Parked {
    /// The version the root covers.
    pub frontier: Version,
    /// The log position of the record the root covers.
    pub through: Lsn,
    pub root: ObjectRef,
    /// The log position of the root's `RootPublish`.
    pub publish_at: Lsn,
    /// What the control plane must wake the database for while it is parked.
    pub obligations: ObligationSet,
}

impl FlushCut {
    pub(crate) fn new(limits: &Limits, max_age: Duration, memory: Arc<MemoryBudget>) -> Self {
        Self {
            policy: FlushPolicy::for_budget(limits.unpublished_bytes, max_age), memory, unrooted: None,
            #[cfg(test)]
            upload_gate: None,
        }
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
    /// publication, and returns the `RootPublish` that names the new one by the version `frontier` it covers, the log
    /// position `through` of the record holding that version, and the system time of the newest transaction folded
    /// into it, with the image the root is of: `catalog` holding its sketch pages as stored. The pages' names are recorded in the root's keyring before it returns, so the caller may append the
    /// `RootPublish` at once.
    pub(crate) async fn root_publish(
        &self, catalog: &BoundedCatalog, since: &BoundedCatalog, frontier: Version, through: Lsn, t_through: Timestamp, chain: Digest,
        reader_lease_floor: Timestamp, writer_history_floor: u64, publication: &Publication,
    ) -> Result<(RootPublish, BoundedCatalog)> {
        let through = rtdb_value::coord::Lsn(through.0);
        let (root, image) = write_root(catalog, since, through, &publication.store).await?;
        publication.keys.publish().await?;
        let root_publish = RootPublish { frontier, through, root: root.digest, codec: CATALOG_CODEC, chain, fold: image.fold_digest()?, t_through, reader_lease_floor, writer_history_floor };
        Ok((root_publish, image))
    }
}

/// Passive: one publication's keyring, and the store that seals its objects under it, tagged with the writer's epoch.
pub struct Publication {
    pub keys: Arc<PublicationKeys>,
    pub store: Arc<dyn ObjectStore>,
}

/// Passive: where a writer's publications seal their objects: a new keyring of the database's fork family each.
#[derive(Clone)]
pub(crate) struct Publications {
    units: LineageStore,
    tag: Arc<dyn UploadTag>,
}

impl Publications {
    /// A new publication, whose keyring is created at its first upload.
    pub(crate) fn publication(&self) -> Publication {
        let (keys, store) = self.units.publication(Arc::clone(&self.tag));
        Publication { store, keys }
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
    /// The cut's tip: the version its root covers, the root's `frontier`.
    frontier: u64,
    frozen: FrozenLive,
    catalog: Arc<BoundedCatalog>,
    seed: StatsSeed,
    publications: Publications,
    memory: Arc<MemoryBudget>,
    /// Where the cut's objects are recorded unrooted, and the database they belong to.
    store: Arc<dyn ObjectStore>,
    database: uuid::Uuid,
    #[cfg(test)]
    gate: Option<Arc<tokio::sync::Semaphore>>,
}

/// The `Publish` records of the cut whose root covers the version `frontier`, with the keyrings their objects are sealed
/// under.
pub(crate) struct UploadedCut {
    pub(super) frontier: u64,
    pub(super) publications: Vec<Record>,
    pub(super) keys: Vec<Arc<PublicationKeys>>,
}

impl CutUpload {
    pub(super) fn new(
        frontier: u64, frozen: FrozenLive, catalog: Arc<BoundedCatalog>, seed: StatsSeed, publications: Publications, memory: Arc<MemoryBudget>,
        store: Arc<dyn ObjectStore>, database: uuid::Uuid,
    ) -> Self {
        Self {
            frontier, frozen, catalog, seed, publications, memory, store, database,
            #[cfg(test)]
            gate: None,
        }
    }

    /// Writes one L0 file per table with frozen rows, each sealed under a keyring of its own, and returns one `Publish`
    /// per table. Nothing is appended: the files are durable objects that only an applied `RootPublish` makes reachable.
    /// They are recorded unrooted at the cut, so that collection keeps them for a successor that publishes the cut.
    pub(crate) async fn upload(self) -> Result<UploadedCut> {
        #[cfg(test)]
        if let Some(gate) = &self.gate {
            gate.acquire().await.map_err(|_| Anomaly::fault("rtdb/flush", "The test's upload gate closed"))?.forget();
        }
        let stores = CutPublications { publications: self.publications, opened: std::sync::Mutex::default() };
        let publications = if self.frozen.is_empty() && self.frozen.batches().is_empty() {
            Vec::new()
        } else {
            let tx_through = Version(u64::try_from(self.frozen.hi().tx_id.0)
                .map_err(|_| Anomaly::fault("rtdb/flush", "A live batch precedes the log"))?);
            let records = flush_cut(&self.frozen, tx_through, &self.catalog, &stores, &self.memory, self.seed).await?;
            let keys = records.iter().map(published_keys).collect::<Result<Vec<_>>>()?.concat();
            rtdb_unit_store::unrooted::record(self.store.as_ref(), self.database, self.frontier, &keys).await?;
            records.into_iter().map(Record::Publish).collect()
        };
        Ok(UploadedCut { frontier: self.frontier, publications, keys: stores.opened.into_inner().unwrap_or_else(std::sync::PoisonError::into_inner) })
    }
}

pub struct FlushWriter<'a> {
    database: &'a mut MultiDatabase,
}

impl MultiDatabase {
    pub fn flush_writer(&mut self) -> FlushWriter<'_> {
        FlushWriter { database: self }
    }
}

pub struct FlushRead<'a> {
    database: &'a MultiDatabase,
}

impl MultiDatabase {
    pub fn flush_read(&self) -> FlushRead<'_> {
        FlushRead { database: self }
    }
}

const _: () = assert!(rtdb_format::log_record::BATCH_SEAL_BYTES == logkeeper_contract::BATCH_SEAL_BYTES);

impl FlushWriter<'_> {
    /// Decides a worker's reply to `request` and appends it through the write pipeline when the catalog applies it.
    /// A stale job's decision (`AlreadyApplied`, `InputNotLive`) is its outcome; a job no longer offered has none, and
    /// neither has one planned before an entry some erase ledger of the lineage chain now holds, which is planned again.
    pub async fn accept_job(&mut self, request: &JobRequest, reply: JobReply) -> Result<Option<Decision>> {
        match reply {
            JobReply::Built(record) => {
                let decision = match self.publish_derived(record, request.ledger.clone()).await {
                    Err(error) if error.code == rtdb_fold_persisted::ledger::erase_ledger::OVERTAKEN => return Ok(None),
                    decided => decided?,
                };
                // A compaction that rewrote a fork ancestor's last capped file drops its caps; a failure here
                // leaves that to the next job or reclaim pass, and does not undo the publication.
                if decision == Decision::Applied
                    && let Err(error) = self.database.forks().settle_fork_caps().await
                {
                    tracing::warn!(code = %error.code, "A fork's materialization could not be recorded");
                }
                Ok(Some(decision))
            }
            JobReply::NotOffered => Ok(None),
        }
    }

    /// Runs one flush cut if policy calls for it, and reports the log position of its `RootPublish`.
    pub async fn flush(&mut self) -> Result<Option<Lsn>> {
        self.database.refresh().await?;
        let writer_epoch = self.database.authority()?;
        let flushed = self.flush_as(writer_epoch, Trigger::Policy).await?;
        self.cover_rolled(writer_epoch).await?;
        Ok(flushed)
    }

    /// Once its log rolled (IDEAL §0.1, every `D_SEG`), the writer cuts a root at its head if no checkpoint yet covers
    /// the oldest rolled segment, and drops what is covered: an idle awake database so never keeps a segment, or its key,
    /// past a roll. A parked database holds no segment open and needs none.
    async fn cover_rolled(&mut self, writer_epoch: WriterEpoch) -> Result<()> {
        let Some(stand) = self.database.db_log.seat().map(|seat| seat.stand()) else { return Ok(()) };
        if stand.tail.is_empty() {
            return Ok(());
        }
        let end = Lsn(stand.tail.get(1).unwrap_or(&stand.segment).genesis.base.0.saturating_sub(1));
        let covered = rtdb_fold_persisted::placed_roots::newest_checkpoint(self.database.store.as_ref(), self.database.options.database).await?
            .is_some_and(|checkpoint| checkpoint.through >= end);
        if !covered {
            if !self.database.flush_read().settled_for_flush(writer_epoch)? {
                return Ok(());
            }
            while self.flush_as(writer_epoch, Trigger::Park).await?.is_some() {}
            self.publish_current_root(writer_epoch).await?;
            self.database.flush_read().register_roots(writer_epoch, None).await?;
        }
        self.drop_covered_segments(writer_epoch).await?;
        // An awake writer is never parked, so this is what retires its root objects, at most a roll late.
        self.database.flush_read().collect_or_warn().await;
        Ok(())
    }

    /// One whole flush cut, its upload included, as the direct API, a park, a fork cut and a rotation run it.
    pub(super) async fn flush_as(&mut self, writer_epoch: WriterEpoch, trigger: Trigger) -> Result<Option<Lsn>> {
        Box::pin(async move {
            let Some(upload) = self.begin_cut(writer_epoch, trigger).await? else { return Ok(None) };
            let uploaded = upload.upload().await?;
            self.finish_cut(writer_epoch, uploaded).await
        }).await
    }

    /// Begins a flush cut if policy calls for one, or resumes the one a `FlushCut` left unpublished, and returns its
    /// upload. A new cut covers the committed tip `T`: it appends `FlushCut`, carrying the evidence that checkpoints `T`,
    /// as the record after `T` with nothing in flight, so the fold it freezes is the fold at `T`. It freezes the live
    /// index through the newest completed transaction: later writes apply to a new segment while the upload runs. Only
    /// an undecided timed write, or an append still in flight, holds a cut back.
    pub(super) async fn begin_cut(&mut self, writer_epoch: WriterEpoch, trigger: Trigger) -> Result<Option<CutUpload>> {
        if self.database.state().cut.is_none() {
            let settled = self.database.flush_read().settled_for_flush(writer_epoch)?;
            let state = self.database.state();
            if !settled {
                return match trigger {
                    Trigger::Policy => Ok(None),
                    Trigger::Park => Err(Anomaly::new(AnomalyCategory::Busy, "rtdb/flush-unsettled",
                        "A flush cut waits for the writes in flight to settle")),
                };
            }
            let head = state.transactions.head();
            if !self.database.flush_cut.due(head, (self.database.clock)(), trigger) {
                return Ok(None);
            }
            let Some(hi) = head.live().latest_completed_tx() else { return Ok(None) };
            let position = u64::try_from(hi.tx_id.0).map_err(|_| Anomaly::fault("rtdb/flush", "A live batch precedes the log"))?;
            let seal = self.seal_tip(writer_epoch).await?;
            self.database.writes().append_group(writer_epoch, vec![Record::FlushCut { through_tx: Version(position), seal }]).await?;
        }
        self.cut_upload().await.map(Some)
    }

    /// The upload of the open cut's frozen rows, masked under the lineage chain's ledgers as they stand now.
    async fn cut_upload(&mut self) -> Result<CutUpload> {
        // A cut re-reads the lineage chain's ledgers, so no version an entry written before it erases reaches its files.
        self.database.erasure_work().refresh_ledgers_now().await?;
        let erased = self.database.ledger_reads.current();
        let mark = self.database.ledger_reads.mark();
        self.database.erasure_work().masked_under(&mark);
        let state = self.database.state();
        let cut = state.cut.clone().ok_or_else(|| Anomaly::fault("rtdb/flush", "The flush cut did not fold"))?;
        let head = state.transactions.head();
        let upload = CutUpload::new(
            cut.through(),
            head.live().freeze(cut.hi)?.masking_erased(&erased, &self.database.flush_cut.memory)?,
            Arc::new(head.with_staged_allocations()?),
            head.snapshot.stats_seed(),
            self.database.flush_read().publications(),
            Arc::clone(&self.database.flush_cut.memory),
            Arc::clone(&self.database.store),
            self.database.options.database,
        );
        #[cfg(test)]
        let upload = CutUpload { gate: self.database.flush_cut.upload_gate.clone(), ..upload };
        Ok(upload)
    }

    /// `uploaded`, or, where an erase was acknowledged after its cut, the cut uploaded again under the ledgers as they
    /// now stand, the publication of each table that erase touched naming it as the erase it absorbs. The catalog
    /// refuses a publication planned before an erase of its table it does not absorb, on the writer and on every replay
    /// of its log alike.
    async fn absorbing_later_erases(&mut self, uploaded: UploadedCut) -> Result<UploadedCut> {
        let state = self.database.state();
        let catalog = &state.transactions.head().catalog;
        let at = state.stream.version(next(state.head)?)?;
        let absorbed: BTreeMap<u32, Version> = uploaded.publications.iter()
            .filter_map(|record| match record {
                Record::Publish(record) => match catalog.decide(at, record) {
                    Decision::ErasedSincePlan(erase) => Some((record.publication().table_oid, erase)),
                    _ => None,
                },
                _ => None,
            })
            .collect();
        if absorbed.is_empty() { return Ok(uploaded); }
        let reuploaded = self.cut_upload().await?.upload().await?;
        let publications = reuploaded.publications.into_iter()
            .map(|record| match record {
                Record::Publish(record) if absorbed.contains_key(&record.publication().table_oid) => {
                    let erase = absorbed[&record.publication().table_oid];
                    let outputs = record.wire().outputs.clone();
                    let publication = rtdb_budget::kernel::Publication { absorbs_erase: Some(erase), ..record.into_parts().0 };
                    PublishRecord::new(&publication, outputs).map(Record::Publish)
                }
                other => Ok(other),
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(UploadedCut { publications, ..reuploaded })
    }

    /// This writer's committed seal over the committed tip, which a new cut covers. A writer that has appended nothing to
    /// its own segment can seal no tip of it, so it appends a `Beacon` there first.
    async fn seal_tip(&mut self, writer_epoch: WriterEpoch) -> Result<[u8; rtdb_format::log_record::BATCH_SEAL_BYTES]> {
        let base = self.database.db_log.seat().ok_or_else(no_writer)?.segment().genesis.base;
        if self.database.state().head < base {
            self.database.writes().append_group(writer_epoch, vec![Record::Beacon]).await?;
        }
        let seat = self.database.db_log.seat().ok_or_else(no_writer)?;
        let seal = seat.writer.committed_seal(self.database.state().head).await
            .map_err(|error| rtdb_log::segment_log::segment_log_error(rtdb_log::segment_log::log_error(error)))?;
        let mut bytes = Vec::with_capacity(rtdb_format::log_record::BATCH_SEAL_BYTES);
        seal.put(&mut bytes);
        bytes.try_into().map_err(|_| Anomaly::fault("rtdb/flush", "A batch seal is not a flush cut seal's size"))
    }

    /// Records each of an uploaded cut's publications in its keyring, then appends its `Publish` records, which the
    /// live index absorbs at the last of them, then its `RootPublish` through the tip the `FlushCut` follows. A keyring that fails to
    /// record its names fails the cut with nothing appended. An upload for a cut another path already published
    /// appends nothing; its files are collected unreachable, and their keyrings retired with them.
    pub(super) async fn finish_cut(&mut self, writer_epoch: WriterEpoch, uploaded: UploadedCut) -> Result<Option<Lsn>> {
        let Some(cut) = self.database.state().cut.clone().filter(|cut| cut.through() == uploaded.frontier) else { return Ok(None) };
        let uploaded = self.absorbing_later_erases(uploaded).await?;
        for keys in &uploaded.keys {
            keys.publish().await?;
        }
        if !uploaded.publications.is_empty() {
            self.database.writes().append_group(writer_epoch, uploaded.publications).await?;
        }
        let root_published = self.publish_root(writer_epoch, RootCut::Flush { through: Version(cut.through()), meta: Arc::clone(&cut.meta) }).await?;
        self.drop_covered_segments(writer_epoch).await?;
        self.database.flush_read().register_roots(writer_epoch, None).await?;
        Ok(Some(root_published))
    }

    /// Publishes the head's catalog as a root through what `cut` covers, with the fold metadata there.
    /// A root claims every row at or below `through`, so none may still be live.
    ///
    /// The catalog first drops the column sketches of every table an inherited erase names past its last drop, and of
    /// every table whose sketch page this writer cannot read, by a `SketchesDropped` every replica folds at the same
    /// position: no sketch page the root names was taken from an erased value, and every page it names is one this
    /// writer encoded. The ledgers are read once more after the root object is written, so that a root an entry
    /// overtook, whose sketch pages the job would only have to puncture, is cut again rather than published.
    pub(super) async fn publish_root(&mut self, writer_epoch: WriterEpoch, cut: RootCut) -> Result<Lsn> {
        for _ in 0..DROP_ATTEMPTS {
            let dropped = self.drop_inherited_sketches(writer_epoch).await?;
            if let Some(root_published) = self.publish_root_once(writer_epoch, &cut).await? {
                if dropped {
                    self.database.flush_read().rerun_erasures().await;
                }
                return Ok(root_published);
            }
        }
        Err(Anomaly::new(AnomalyCategory::Busy, "rtdb/root-overtaken",
            "Erase ledger entries kept landing while the root was written; the root is cut again later"))
    }

    /// Re-reads the lineage chain's ledgers and appends a `SketchesDropped` for each table they name past its last drop,
    /// and each whose sketch page this writer cannot read. Answers whether it appended one.
    async fn drop_inherited_sketches(&mut self, writer_epoch: WriterEpoch) -> Result<bool> {
        self.database.erasure_work().refresh_ledgers_now().await?;
        let tables = self.database.state().transactions.head().catalog.sketch_drops(&self.database.ledger_reads.current());
        if tables.is_empty() { return Ok(false) }
        self.database.writes().append_group(writer_epoch, vec![Record::SketchesDropped { tables }]).await?;
        Ok(true)
    }

    /// Appends a masking `Punctured` for each erase of the lineage chain whose job's keyring swap punctured and which this
    /// log does not yet carry, so that `last_masking` passes every puncture that may have taken a page a cut below read.
    /// One listing per ledger of the chain.
    pub(super) async fn log_punctures(&mut self, writer_epoch: WriterEpoch) -> Result<()> {
        let ancestors = self.database.state().transactions.head().meta.ancestors().iter()
            .map(|ancestor| uuid::Uuid::from_bytes(ancestor.database_id)).collect();
        let chain = self.database.options.domain_storage.chain_of(self.database.options.database, ancestors).await?;
        let (store, domain, database) = (Arc::clone(&self.database.store), self.database.options.domain.clone(), self.database.options.database);
        for issuer in chain {
            for erase in rtdb_fold_persisted::ledger::erase_ledger::unlogged_punctures(store.as_ref(), &domain, issuer, database).await? {
                self.database.writes().append_control(writer_epoch, Record::Punctured { issuer, erase: rtdb_value::coord::Version(erase) }).await?;
                let publication = self.database.flush_read().publications().publication();
                rtdb_fold_persisted::ledger::erase_ledger::record_logged_puncture(publication.store.as_ref(), &domain, issuer, erase, database).await?;
                publication.keys.publish().await?;
            }
        }
        Ok(())
    }

    /// Writes and publishes the root once, unless an erase entry overtook it, in which case nothing is appended.
    async fn publish_root_once(&mut self, writer_epoch: WriterEpoch, cut: &RootCut) -> Result<Option<Lsn>> {
        self.database.observe_reader_leases().await;
        let state = self.database.state();
        let (through, meta) = match cut {
            RootCut::Flush { through, meta } => (*through, Arc::clone(meta)),
            RootCut::Head => {
                if !self.database.flush_read().settled_for_flush(writer_epoch)? {
                    return Err(Anomaly::fault("rtdb/root-unsettled", "A root would be cut below an appended record"));
                }
                (state.stream.version(state.head)?, Arc::clone(&state.transactions.head().meta))
            }
        };
        let head = state.transactions.head();
        let covered = i64::try_from(through.0).map(TxId)
            .map_err(|_| Anomaly::fault("rtdb/flush", "A published position exceeds the transaction id range"))?;
        if !head.live().tables_through(covered).is_empty()
            || head.live().batch_times().range(..=through.0).next().is_some()
        {
            return Err(Anomaly::fault("rtdb/root-covers-unflushed", "A root would cover rows that no file it names holds"));
        }
        let t_through = meta.head().system_time;
        let reader_lease_floor = self.database.flush_read().reader_lease_floor(&meta);
        let writer_history_floor = self.database.flush_read().writer_history_floor(&meta, through, reader_lease_floor).await?;
        let meta = meta.compact_writer_history(writer_history_floor)?;
        let catalog = head.catalog.with_fold_meta(&meta)?;
        let since = match &state.root_catalog {
            Some(since) => Arc::clone(since),
            None => Arc::clone(&rtdb_fold_persisted::catalog::roots::empty(self.database.options.database, &self.database.catalogs).catalog),
        };
        let previous = state.root_publishes.as_ref().map(|(_, newest)| newest.root);
        let chain = self.database.flush_read().chain_at(through).await?;
        let publication = self.database.flush_read().publications().publication();
        let through_lsn = state.stream.own_lsn(through)?;
        let (root_publish, catalog) = self.database.flush_cut.root_publish(&catalog, &since, through, through_lsn, t_through, chain, reader_lease_floor, writer_history_floor, &publication).await?;
        self.database.flush_read().advance_restorable_floor(
            writer_epoch, t_through, meta.readable_window(), 0,
        ).await?;
        let retires = self.database.flush_read().record_retirement(&since, &catalog, previous, &root_publish).await?;
        self.database.flush_read().register_roots(writer_epoch, Some(&root_publish)).await?;
        self.database.flush_read().put_root_object(writer_epoch, root_publish.clone(), meta.fork_depth()).await?;
        self.database.erasure_work().refresh_ledgers_now().await?;
        if !self.database.state().transactions.head().catalog.sketch_drops(&self.database.ledger_reads.current()).is_empty() {
            return Ok(None);
        }
        let root_published = self.database.writes().append_group(writer_epoch, vec![Record::RootPublish(root_publish)]).await?;
        // The root is registered and published; an erase it escaped is run for it here. A failure re-arms the issuer's
        // job as a due item, so it does not fail the publish.
        if let Err(error) = self.database.erasure_work().cover_unrooted().await {
            tracing::error!(code = %error.code, database = %self.database.options.database,
                "An erase newer than the versions a root holds could not be run for it");
        }
        if let Err(error) = self.log_punctures(writer_epoch).await {
            tracing::warn!(code = %error.code, database = %self.database.options.database,
                "The punctures of the chain's erase jobs were not logged; the next root logs them");
        }
        if retires {
            self.database.flush_read().arm_collect().await;
        }
        Ok(Some(root_published))
    }

    pub(super) async fn publish_current_root(&mut self, writer_epoch: WriterEpoch) -> Result<Lsn> {
        if !self.database.flush_read().settled_for_flush(writer_epoch)? {
            return Err(Anomaly::fault("rtdb/root-unsettled", "A root would be cut below an appended record"));
        }
        self.publish_root(writer_epoch, RootCut::Head).await
    }

    /// Appends a builder's derived publication as the next record and reports the catalog's decision on it, then
    /// publishes the catalog alone if no rows wait to flush.
    /// Only an `Applied` decision is appended: replay folds every `Publish` it reads, so a refused one would stop it.
    ///
    /// A job's output, `planned` against the lineage chain's erase ledgers, is refused `rtdb/publish-ledger-overtaken`
    /// when a ledger holds a newer entry, read last before the append, after every other await. No fence at the append
    /// is possible, since an ancestor's ledger is another database's: an entry that lands after this read is covered
    /// by this writer's next root, since an applied job's mark is kept unrooted, and each derived file it adds carries
    /// `planned`, by which that root's erase pass holds it whatever its file's content reads.
    pub async fn publish_derived(&mut self, record: PublishRecord, planned: rtdb_fold_core::erase_mask::LedgerMark) -> Result<Decision> {
        let record = record.planned_under(&planned.0)?;
        self.database.refresh().await?;
        let writer_epoch = self.database.authority()?;
        if !self.database.flush_read().settled_for_flush(writer_epoch)? {
            return Err(Anomaly::new(AnomalyCategory::Busy, "rtdb/publish-unsettled",
                "A derived publication waits for the in-flight writes to apply"));
        }
        if self.database.state().cut.is_some() {
            return Err(cut_in_progress());
        }
        self.database.observe_reader_leases().await;
        let event = CatalogEvent::Publish(record.clone());
        let resident = self.database.state().transactions.head().make_event_resident(&event).await?;
        self.database.seat.health.ready_mut().ok_or_else(no_writer)?.transactions.rebase(resident)?;
        let state = self.database.state();
        let at = state.stream.version(next(state.head)?)?;
        if record.publication().horizon.is_some_and(|horizon| horizon > self.database.flush_read().compaction_horizon()) {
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
            let record = carry_ordered_packs(state.transactions.head(), record).await?;
            rtdb_unit_store::unrooted::record(self.database.store.as_ref(), self.database.options.database, at.0, &published_keys(&record)?).await?;
            let ancestors = self.database.state().transactions.head().meta.ancestors().iter()
                .map(|ancestor| uuid::Uuid::from_bytes(ancestor.database_id)).collect();
            if self.database.options.domain_storage.ledger_overtaken(self.database.options.database, ancestors, &planned).await? {
                return Err(rtdb_fold_persisted::ledger::erase_ledger::overtaken_refusal());
            }
            self.database.writes().append_group(writer_epoch, vec![Record::Publish(record)]).await?;
            self.database.erasure_work().masked_under(&planned);
            // With no rows to flush, nothing else would name the publication in a root.
            if let Err(error) = self.publish_catalog(writer_epoch).await {
                tracing::warn!(code = %error.code, "The catalog-only publish after a publication did not finish; key reclamation retries it");
            }
        }
        Ok(decision)
    }

    /// Flushes until `image_complete` holds, then publishes a root covering the first publication.
    /// Admission refuses new batches with `rtdb/parking` until this returns.
    pub async fn park(&mut self) -> Result<Parked> {
        self.database.refresh().await?;
        let writer_epoch = self.database.authority()?;
        self.database.seat_lifecycle().begin_parking()?;
        let parked = self.park_as(writer_epoch).await;
        self.database.seat_lifecycle().end_parking(false);
        parked
    }

    async fn park_as(&mut self, writer_epoch: WriterEpoch) -> Result<Parked> {
        while self.flush_as(writer_epoch, Trigger::Park).await?.is_some() {}
        if self.database.state().root_publishes.is_none() {
            self.publish_current_root(writer_epoch).await?;
        } else {
            self.publish_catalog(writer_epoch).await?;
        }
        let state = self.database.state();
        let head = state.transactions.head();
        if !head.live().last_writes().is_empty() || !head.live().batch_times().is_empty() || state.cut.is_some() {
            return Err(Anomaly::new(AnomalyCategory::Busy, "rtdb/parking", "Batches remain unflushed at the parked head"));
        }
        let (_, newest) = state.root_publishes.as_ref()
            .ok_or_else(|| Anomaly::new(AnomalyCategory::Busy, "rtdb/parking", "The database has no published root to park on"))?;
        if !head.catalog.image_complete(newest.root_publish.frontier) || !state.names_newest_root()? {
            return Err(Anomaly::new(AnomalyCategory::Busy, "rtdb/parking", "The catalog moved past its newest root"));
        }
        let at = self.publish_current_root(writer_epoch).await?;
        let (_, newest) = self.database.state().root_publishes.as_ref().filter(|(_, newest)| newest.at == at)
            .ok_or_else(|| Anomaly::fault("rtdb/parking", "The parked root did not apply"))?;
        let (frontier, through, root) = (newest.root_publish.frontier, Lsn(newest.root_publish.through.0), newest.root);
        self.drop_covered_segments(writer_epoch).await?;
        self.database.flush_read().register_roots(writer_epoch, None).await?;
        Ok(Parked { frontier, through, root, publish_at: at, obligations: self.database.erasure().obligations().await? })
    }

    /// Publishes the head's catalog as a new root through the head, when no rows wait to flush and the catalog has moved
    /// past the newest root. With no write to flush, an idle database names a published rewrite only so.
    pub(super) async fn publish_catalog(&mut self, writer_epoch: WriterEpoch) -> Result<Option<Lsn>> {
        let state = self.database.state();
        let head = state.transactions.head();
        if !self.database.flush_read().settled_for_flush(writer_epoch)?
            || state.cut.is_some()
            || !head.live().last_writes().is_empty()
            || !head.live().batch_times().is_empty()
        {
            return Ok(None);
        }
        match state.root_publishes.clone() {
            Some((_, newest)) => {
                if !head.catalog.image_complete(newest.root_publish.frontier) || state.names_newest_root()? {
                    return Ok(None);
                }
            }
            // A birth root names no position in this log, and a fork child's names its parent's pages, so nothing forks
            // from either: the first root is cut here, once the database has a record to root or is a fork child.
            None if state.forked.is_some() || state.head >= state.floor => {}
            None => return Ok(None),
        }
        let at = self.publish_current_root(writer_epoch).await?;
        self.drop_covered_segments(writer_epoch).await?;
        self.database.flush_read().register_roots(writer_epoch, None).await?;
        Ok(Some(at))
    }

    /// Drops each rolled segment the newest root's checkpoint covers: nothing reads the log below the newest root, since
    /// a Store watch reads its changes from the roots and the fold. Log retention alone: collection protects only the
    /// newest root's files (IDEAL §1).
    pub(super) async fn drop_covered_segments(&mut self, writer_epoch: WriterEpoch) -> Result<()> {
        let Some(coverage) = rtdb_fold_persisted::placed_roots::newest_checkpoint(self.database.store.as_ref(), self.database.options.database).await? else {
            return Ok(());
        };
        self.database.require_authority(writer_epoch)?;
        // An unreachable log fails only the drop, which the next flush retries: it fences nothing, so the writer stays.
        use rtdb_log::segment_log::DropCoveredError;

        let database = &*self.database;
        let log = &database.db_log.seat().ok_or_else(no_writer)?.log;
        let head = log.head().await.map_err(rtdb_log::log_error)?;
        let roots = database.options.domain_storage.parent_roots();
        let head = &head;
        let checkpoint = &coverage;
        let result = database.db_log.drop_covered(&coverage, roots.as_ref(), database.drop_limit(), |segment, end| async move {
            database.write_view().keep_segment_evidence(writer_epoch, log, head, &segment, end).await?;
            database.write_view().puncture_segment_records(log, &segment, end, checkpoint).await
        }).await;
        match result {
            Ok(()) => {}
            Err(DropCoveredError::Evidence(error)) => return Err(error),
            Err(DropCoveredError::Log(rtdb_log::SegmentLogError::Unavailable)) => {
                return Err(rtdb_log::segment_log::segment_log_error(rtdb_log::SegmentLogError::Unavailable));
            }
            Err(DropCoveredError::Log(error)) => return Err(self.database.writes().mutation_failed(error)),
        }
        self.database.refresh().await
    }

    /// Cuts a root of the head exact at `end`, with nothing appended, and returns it; its object is written once the
    /// seal that installs it gives it a basis ([`rtdb_fold_persisted::placed_roots::publication::put_cold`]). `chain` is the log's frame chain at `end`, which the root's `RootPublish` names; the log's
    /// record chain there is the `Cold` head's, not the root's. Every row must already be in files.
    pub(super) async fn cut_root(
        &mut self, writer_epoch: WriterEpoch, end: Lsn, chain: rtdb_budget::kernel::Digest, last_masking: Lsn,
    ) -> Result<RootRef> {
        self.database.observe_reader_leases().await;
        // No `SketchesDropped` can precede a root cut with nothing appended, so the root clears the sketches the head
        // cannot encode itself. Nothing replays to this root and compares: a reader opens from it.
        let cleared = self.database.state().transactions.head().without_pending_sketches();
        self.database.seat.health.ready_mut().ok_or_else(no_writer)?.transactions.rebase(cleared)?;
        let state = self.database.state();
        let through = state.stream.version(end)?;
        let head = state.transactions.head();
        if !head.live().last_writes().is_empty() || !head.live().batch_times().is_empty() {
            return Err(Anomaly::fault("rtdb/root-covers-unflushed", "A parked root would cover rows that no file it names holds"));
        }
        let reader_lease_floor = self.database.flush_read().reader_lease_floor(&head.meta);
        let writer_history_floor = self.database.flush_read().writer_history_floor(&head.meta, through, reader_lease_floor).await?;
        let meta = head.meta.compact_writer_history(writer_history_floor)?;
        let catalog = head.catalog.with_fold_meta(&meta)?;
        let since = match &state.root_catalog {
            Some(since) => Arc::clone(since),
            None => Arc::clone(&rtdb_fold_persisted::catalog::roots::empty(self.database.options.database, &self.database.catalogs).catalog),
        };
        let previous = state.root_publishes.as_ref().map(|(_, newest)| newest.root);
        let publication = self.database.flush_read().publications_under(writer_epoch).publication();
        let (root_publish, catalog) = self.database.flush_cut.root_publish(&catalog, &since, through, end, meta.head().system_time, chain,
            reader_lease_floor, writer_history_floor, &publication).await?;
        if self.database.db_log.seat().is_some() {
            self.database.flush_read().advance_restorable_floor(
                writer_epoch, meta.head().system_time, meta.readable_window(), 0,
            ).await?;
        }
        self.database.flush_read().record_retirement(&since, &catalog, previous, &root_publish).await?;
        self.database.flush_read().register_roots(writer_epoch, Some(&root_publish)).await?;
        Ok(RootRef { root_publish, through: end, last_masking, depth: meta.fork_depth() })
    }
}

impl FlushRead<'_> {
    pub(super) async fn advance_history_floor(&self, writer_epoch: WriterEpoch) -> Result<Versioned<Head>> {
        let head = self.database.state().transactions.head();
        self.advance_restorable_floor(writer_epoch, head.cut().system_time, head.meta.readable_window(), 0).await
    }

    /// Reserve the floor before a publication or Store purge can make an old cut
    /// unrestorable. An interrupted advance leaves excess history for GC to reap.
    pub(super) async fn advance_restorable_floor(
        &self, writer_epoch: WriterEpoch, through: Timestamp, window: Duration, store_floor: u64,
    ) -> Result<Versioned<Head>> {
        let seat = self.database.db_log.seat().ok_or_else(no_writer)?;
        let log = &seat.log;
        let observed = log.observe_head().await.map_err(rtdb_log::log_error)?;
        if !matches!(&observed.head.value, Head::Hot { segment, .. } if *segment == seat.segment().id)
            || (log.scoped_heads.is_some() && observed.writer_epoch != writer_epoch.epoch.0)
        {
            return Err(no_writer());
        }
        let floor = self.database.fork_history().project_floor(through, window, store_floor, None).await?;
        let head = log.raise_restorable_floor(observed, floor).await.map_err(rtdb_log::write_error)?;
        let committed = RestorableFloor::from_head(&head).map_err(rtdb_log::log_error)?;
        self.database.options.domain_storage.placed_reclaim(log.database())?.fold_confirmed_floor(committed.position).await?;
        Ok(head)
    }

    /// Collects this database (`Collection::collect`): the files and root objects its roots retired that nothing
    /// current in its lineage still reaches.
    pub(super) async fn collect(&self) -> Result<()> {
        let Some(seat) = self.database.db_log.seat() else { return Ok(()) };
        let head = self.advance_history_floor(self.database.authority()?).await?;
        self.database.options.domain_storage.collect(&seat.log, &head).await
    }

    pub(super) async fn collect_or_warn(&self) {
        if let Err(error) = self.collect().await {
            tracing::warn!(database = %self.database.options.database, code = %error.code, "Could not collect the database");
        }
    }

    /// The newest masking position the log holds, which bounds the last masking position at or below any root.
    pub(super) async fn last_masking(&self) -> Result<Lsn> {
        match self.database.db_log.fresh_head().await.and_then(rtdb_log::segment_log::FreshHead::committed).map_err(rtdb_log::segment_log::segment_log_error)? {
            rtdb_log::segment_log::FreshHead::Held { last_masking, .. } => Ok(last_masking),
            rtdb_log::segment_log::FreshHead::Fenced | rtdb_log::segment_log::FreshHead::Uncommitted => Err(rtdb_log::no_writer()),
        }
    }

    pub(super) fn compaction_horizon(&self) -> Timestamp {
        self.database.reader_leases.horizon(self.database.state().compaction_horizon())
    }

    fn reader_lease_floor(&self, meta: &FoldMeta) -> Timestamp {
        let head = self.database.state().transactions.head();
        let mut history = head.catalog.fold().clone();
        history.fold_publish(meta.head().system_time, meta.readable_window(), head.meta.oldest_pin());
        self.database.reader_leases.horizon(history.read_floor())
    }

    async fn writer_history_floor(&self, meta: &FoldMeta, through: Version, reader_lease_floor: Timestamp) -> Result<u64> {
        if !meta.has_store_writer_fences() || reader_lease_floor == Timestamp::MIN {
            return Ok(0);
        }
        let store = self.database.store.as_ref();
        let db = self.database.options.database;
        let head = self.database.state().transactions.head();
        let lease = rtdb_fold_persisted::persisted::batch_written_at(head, &self.database.buffers, reader_lease_floor).await?;
        let pins = meta.fork_pins().map(|(_, pin)| pin.at).min();
        let edges = rtdb_unit_store::crypt::lineage::lineage(store, db).await?;
        let edge_pin = edges.edges.values().flat_map(|edge| edge.pinned().map(|(at, _)| *at)).min();
        let oldest_root = rtdb_fold_persisted::placed_roots::oldest_root_position(store, db).await?;
        Ok([oldest_root, pins, edge_pin, meta.oldest_scoped_hold_basis(), Some(lease), Some(through.0)]
            .into_iter().flatten().min().unwrap_or(0))
    }

    /// The root a writer plans jobs at: its newest published one.
    pub fn job_root(&self) -> Option<JobRoot> {
        let writer_epoch = self.database.seat.epoch?;
        self.database.state().newest_root()
            .map(|root| JobRoot::covering(
                root.root_publish.frontier.0, root.root_publish.through.0, root.root_publish.root,
                self.compaction_horizon(), writer_epoch.epoch.0,
            ))
    }

    /// Arms each erase job of the lineage chain, so that a pass covers the root that follows the drop.
    async fn rerun_erasures(&self) {
        let ancestors = self.database.state().transactions.head().meta.ancestors().iter()
            .map(|ancestor| uuid::Uuid::from_bytes(ancestor.database_id)).collect();
        match self.database.options.domain_storage.chain_of(self.database.options.database, ancestors).await {
            Ok(chain) => for issuer in chain {
                self.database.erasure().arm_erasure(issuer).await;
            },
            Err(error) => tracing::warn!(code = %error.code, database = %self.database.options.database,
                "The erase jobs of a root that dropped sketches could not be armed; their next timer runs them"),
        }
    }

    /// Records what the root `publish` names retires relative to `since`, the image of `previous`, the root it
    /// supersedes, and what it adds, before the `RootPublish` (IDEAL §5 GC step 1). Answers whether it retires anything.
    pub(super) async fn record_retirement(
        &self, since: &BoundedCatalog, catalog: &BoundedCatalog, previous: Option<ObjectRef>, root_publish: &RootPublish,
    ) -> Result<bool> {
        let root = rtdb_fold_persisted::catalog::roots::root(self.database.options.database, root_publish);
        let changes = since.changes_to(catalog).await?;
        let published = |names: BTreeSet<ObjectName>| names.into_iter()
            .map(|name| Ok(ObjectKey::new(published_object_key(name)?)?))
            .collect::<Result<BTreeSet<_>>>();
        let mut retired = changes.retired_pages;
        retired.extend(published(changes.retired_objects)?);
        let names = self.database.options.lineage_keys.object_names();
        if let Some(previous) = previous.filter(|previous| *previous != root) {
            retired.insert(root_key(&previous, names)?);
        }
        let mut added = changes.added_pages;
        added.extend(published(changes.added_objects)?);
        added.insert(root_key(&root, names)?);
        added.insert(rtdb_fold_persisted::placed_roots::root_key(self.database.options.database, Lsn(root_publish.through.0))?);
        let retires = !retired.is_empty();
        let retirement = Retirement::new(root_publish.through.0, root.digest, retired, added);
        retirements::record(self.database.store.as_ref(), self.database.options.database, &retirement).await?;
        Ok(retires)
    }

    /// Arms this database's `Collect` due item, so that a pass deletes what the root just published retired whether or
    /// not the writer is still running then. Its time is rounded up to a whole `COLLECT_ROUNDING`, so every root cut
    /// within one window arms the same create-only marker. A failure leaves the record for the next event that collects.
    pub(super) async fn arm_collect(&self) {
        let Some(sink) = self.database.options.obligation_sink.clone() else { return };
        let window = i64::try_from(COLLECT_ROUNDING.as_micros()).unwrap_or(i64::MAX);
        let now = (self.database.clock)().0;
        let at = Timestamp(now.saturating_add(window - now.rem_euclid(window)));
        let state = self.database.state();
        let armed = match state.stream.version(state.head).map(|version| version.0) {
            Ok(through) => {
                let set = ObligationSet { through, obligations: vec![Obligation { at, reason: ObligationReason::Collect }] };
                sink.arm(self.database.options.database, &set).await
            }
            Err(error) => Err(error),
        };
        if let Err(error) = armed {
            tracing::warn!(database = %self.database.options.database, code = %error.code, "Could not arm the collection due item");
        }
    }

    /// Writes the root `publish` names as `db/<db>/roots/<through>`, exact at its cut's tip, the record its `FlushCut` follows, with the
    /// newest masking position at or below it and the fork depth the fold carries, before the `RootPublish` is appended.
    /// The log checkpoints the root's bytes at `through` first (IDEAL §0.2), and the object carries that checkpoint as
    /// its basis: one checkpoint per root.
    async fn put_root_object(&self, writer_epoch: WriterEpoch, root_publish: RootPublish, depth: u32) -> Result<()> {
        let (frontier, through) = (root_publish.frontier, Lsn(root_publish.through.0));
        let last_masking = self.last_masking().await?.min(through);
        let root = RootRef { root_publish, through, last_masking, depth };
        let digest = logkeeper_contract::root_digest(&rtdb_fold_persisted::placed_roots::ColdRoot::Root(root.clone()).encode()?);
        let seat = self.database.db_log.seat().ok_or_else(no_writer)?;
        // A cut another writer froze carries that writer's seal over the tip; this writer cannot seal a segment it did not write.
        let sealed = self.database.state().cut.as_ref().filter(|cut| cut.through() == frontier.0).map(|cut| cut.seal);
        let stand = seat.stand();
        let predecessor = stand.tail.iter().rev().find(|segment| segment.genesis.base <= through);
        let checkpoint = match (sealed, predecessor) {
            (Some(seal), Some(predecessor)) if through < stand.segment.genesis.base => logkeeper_contract::Checkpoint::committed_from(
                predecessor.genesis.header(), through, seal.chain, digest, last_masking, seal),
            _ => seat.writer.checkpoint(through, digest, last_masking).await
                .map_err(|error| rtdb_log::segment_log::segment_log_error(rtdb_log::segment_log::log_error(error)))?,
        };
        rtdb_fold_persisted::placed_roots::publication::put_root(self.database.store.as_ref(), self.database.options.database, writer_epoch.epoch.0, &root, checkpoint).await
    }

    /// Where this writer's publications seal their objects: in the database's fork family, tagged with its writer epoch.
    pub(super) fn publications(&self) -> Publications {
        self.publications_tagged(self.database.seat.epoch.map(|writer_epoch| writer_epoch.epoch.0))
    }

    /// Like [`Self::publications`], tagged with `writer_epoch`: a cold restore cuts its root under the head's version with no
    /// writer seated.
    pub(super) fn publications_under(&self, writer_epoch: WriterEpoch) -> Publications {
        self.publications_tagged(Some(writer_epoch.epoch.0))
    }

    fn publications_tagged(&self, epoch: Option<u64>) -> Publications {
        let tag = rtdb_unit_store::upload_tags::WriterUploadTag::new(Arc::clone(&self.database.store), self.database.options.database, epoch);
        Publications { units: self.database.options.units.clone(), tag }
    }

    /// A cut freezes the applied head after pending transactions and erase receipts have settled.
    pub(super) fn settled_for_flush(&self, writer_epoch: WriterEpoch) -> Result<bool> {
        let state = self.database.state();
        let writer = self.database.write_state.writer.as_ref().filter(|writer| writer.writer_epoch.epoch == writer_epoch.epoch).ok_or_else(no_writer)?;
        if state.transactions.pending_erasure().is_some() { return Ok(false); }
        Ok(writer.acknowledged == state.head && writer.pipeline.in_flight() == 0
            && state.transactions.recover_pending().is_none())
    }

    /// Registers the newest published root and every root a fork child pins with the domain's collector, and `extra`
    /// with them: a cut registers its root before appending its `RootPublish`, so no collection pass sees the root's
    /// objects unregistered. No older root is current (IDEAL §1): a read on one restarts on the newest once a file it
    /// needs has gone, and a fork holds the root it reads through its edge.
    pub(super) async fn register_roots(&self, writer_epoch: WriterEpoch, extra: Option<&RootPublish>) -> Result<()> {
        let state = self.database.state();
        let registered = |root_publish: &RootPublish| (root_publish.through.0, root_publish.root);
        let roots: BTreeSet<_> = state.root_publishes.iter().map(|(_, newest)| registered(&newest.root_publish)).collect();
        let pending = extra.map(registered);
        let pins = state.transactions.head().meta.fork_pins()
            .map(|(child, pin)| RegisteredPin { child: uuid::Uuid::from_bytes(child), root: (pin.at, pin.root) })
            .collect();
        let archive_floor = match self.database.db_log.seat() {
            Some(seat) => RestorableFloor::from_head(&seat.log.head().await.map_err(rtdb_log::log_error)?)
                .map_err(rtdb_log::log_error)?.position,
            None => 0,
        };
        rtdb_unit_store::root_registry::register_roots(self.database.store.as_ref(), self.database.options.database, writer_epoch.epoch.0, roots, pending, pins, archive_floor).await
    }
}

impl FlushRead<'_> {
    /// Where the next root's chain starts, as [`Self::chain_at`] starts it: the newest root's chain and the log position
    /// after the record it covers, or the database's seed at the start of a log never trimmed or of a fork child's.
    /// `None` once the log was trimmed with no published root. Home's shard flush links from here (SHARD-v1 §8).
    pub(crate) fn chain_from(&self) -> Option<(Digest, Lsn)> {
        let state = self.database.state();
        match state.root_publishes.as_ref() {
            Some((_, newest)) => next(Lsn(newest.root_publish.through.0)).ok().map(|from| (newest.root_publish.chain, from)),
            None if state.log_floor == Lsn(1) || state.forked.is_some() => {
                Some((chain_seed(rtdb_fold_persisted::pages::database_id(self.database.options.database)), state.log_floor))
            }
            None => None,
        }
    }

    /// Links the retained frames between the newest root and the cut the next root covers.
    pub(super) async fn chain_at(&self, through: Version) -> Result<Digest> {
        let state = self.database.state();
        let target = state.stream.own_lsn(through)?;
        if target > state.head {
            return Err(Anomaly::fault("rtdb/flush-chain", "The root covers a position above the applied head"));
        }
        let (mut chain, from) = match state.root_publishes.as_ref() {
            Some((_, newest)) if newest.root_publish.frontier <= through => {
                (newest.root_publish.chain, next(Lsn(newest.root_publish.through.0))?)
            }
            Some(_) => return Err(Anomaly::fault("rtdb/flush-chain", "The root precedes the newest covered position")),
            // A fork child's log starts after the parent root it was cut at, with `Forked`.
            None if state.log_floor == Lsn(1) || state.forked.is_some() => {
                (chain_seed(rtdb_fold_persisted::pages::database_id(self.database.options.database)), state.log_floor)
            }
            None => return Err(Anomaly::fault("rtdb/flush-chain", "The log was trimmed with no published root")),
        };
        let mut records = self.database.db_log.records(from..=target);
        while let Some(record) = records.next().await {
            let (_, bytes) = record.map_err(flush_chain_scan_error)?;
            chain = chain_link(chain, rtdb_tx::log_entry::frame_evidence(&bytes)?.0);
        }
        Ok(chain)
    }
}

pub(crate) fn flush_chain_scan_error(error: rtdb_log::segment_log::ScanError) -> Anomaly {
    use rtdb_log::{SegmentLogError, segment_log::{ScanError, segment_log_error}};

    match error {
        ScanError::Trimmed { floor } => segment_log_error(SegmentLogError::Trimmed { base: floor }),
        ScanError::Gap => Anomaly::fault("rtdb/flush-chain", "The log page skips a record of the chain"),
        ScanError::Regressed => Anomaly::fault("rtdb/flush-chain", "The log moved backwards while reading the chain"),
        ScanError::Read(error) => segment_log_error(error),
    }
}

/// A catalog page cache sized from `cache_bytes` and charged
/// to the database's memory budget.
pub fn page_cache(bytes: u64, memory: &Arc<MemoryBudget>) -> Arc<PageCache> {
    PageCache::funding_reads_from(memory.scope_with_limit(usize::try_from(bytes).unwrap_or(usize::MAX)), Arc::clone(memory))
}

pub(crate) fn cut_in_progress() -> Anomaly {
    Anomaly::new(AnomalyCategory::Busy, "rtdb/cut-in-progress", "The catalog waits for the flush cut in progress to be published")
}

/// Carries the current ordered packs in the same record that replaces their L0 anchors.
async fn carry_ordered_packs(head: &HeadState, record: PublishRecord) -> Result<PublishRecord> {
    use rtdb_columnar::object_keys::ORDERED_INDEX_ARTEFACT_KIND;
    use rtdb_format::log::proto::Publication;

    let publication = record.publication();
    if publication.inputs.is_empty() || publication.tail.is_some() || publication.absorbs_erase.is_some()
        || publication.horizon.is_some() || record.files().iter().any(|file| file.level != 1)
    {
        return Ok(record);
    }
    let Some(anchor) = record.files().iter().position(|file| file.class == rtdb_format::trie::FileClass::Current) else {
        return Ok(record);
    };
    let table = head.catalog.published_table(&record).map_err(|refusal|
        Anomaly::fault("rtdb.maintenance/publication-table", format!("A compaction names no registered table: {:?}", refusal.0)))?;
    let tries = head.catalog.tries(table).await?;
    let mut carried = BTreeMap::new();
    let mut takes_l0 = false;
    for input in &publication.inputs {
        let Some(index) = tries.files().iter().position(|file| file.object.name == *input) else { return Ok(record); };
        let file = &tries.files()[index];
        takes_l0 |= file.class == rtdb_format::trie::FileClass::L0;
        if (file.class != rtdb_format::trie::FileClass::L0 && (file.level != 1 || file.class != rtdb_format::trie::FileClass::Current))
            || tries.revoked()[index]
            || head.meta.inherited_cap(tries.capped_at()[index]).is_some()
        {
            return Ok(record);
        }
        for file in &tries.descriptors()[index].artefacts {
            if file.metadata.as_ref().is_some_and(|metadata| metadata.kind() == ORDERED_INDEX_ARTEFACT_KIND)
                && let Some(name) = file.object.as_ref().and_then(|object| object.name.clone())
            {
                carried.insert(ObjectName::try_from(name)?, file.clone());
            }
        }
    }
    if !takes_l0 || carried.is_empty() {
        return Ok(record);
    }
    let mut wire = Publication::from(&record);
    wire.outputs[anchor].artefacts.extend(carried.into_values());
    PublishRecord::try_from(wire)
}

/// The store keys of every object `record` adds: its outputs' data, metadata and derived files, and its derivations'.
pub(super) fn published_keys(record: &PublishRecord) -> Result<Vec<ObjectKey>> {
    record.wire().outputs.iter().flat_map(|file| file.object_names())
        .chain(record.derivations().iter().flat_map(|derivation| derivation.artefacts().iter().map(|(name, _)| *name)))
        .map(|name| -> Result<ObjectKey> { Ok(ObjectKey::new(rtdb_columnar::object_keys::published_object_key(name)?)?) })
        .collect()
}

#[cfg(test)]
mod scan_tests {
    use rtdb_log::{SegmentLogError, segment_log::ScanError};

    use super::*;

    #[test]
    fn record_scan_flush_chain_faults_on_missing_or_backward_records() {
        for error in [ScanError::Gap, ScanError::Regressed] {
            let fault = flush_chain_scan_error(error);
            assert_eq!(fault.category, AnomalyCategory::Fault);
            assert_eq!(fault.code, "rtdb/flush-chain");
        }
        assert_eq!(flush_chain_scan_error(ScanError::Trimmed { floor: Lsn(3) }).code, rtdb_value::error::HISTORY_WINDOW);
        assert_eq!(flush_chain_scan_error(ScanError::Read(SegmentLogError::Unavailable)).code, "rtdb/log-unavailable");
    }
}
