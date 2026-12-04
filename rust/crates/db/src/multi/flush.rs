//! The writer's flush cut (bounded-writer-cutover §2.3).
//!
//! A cut appends `FlushCut` through the newest completed transaction, which seals the live index there, and uploads one L0 file per table written since its last flush while later writes go on committing.
//! It then appends one `Publish` per table, which the live index absorbs once every table has, writes the catalog pages, appends an `RootPublish` through the `FlushCut`, and drops each rolled log segment the newest root's checkpoint covers (IDEAL §0.1).

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc, time::Duration};

use rtdb_format::{PublishRecord, db_log::Record, keys::published_object_key};
use rtdb_fold::digest::{Digest, chain_link, chain_seed, stored_frame_digest};
use rtdb_index::{
    catalog::{BoundedCatalog, CatalogEvent, Decision, PageCache, pages::root_key, pressure::Limits},
    FrozenLive,
    fold_meta::FoldMeta,
    head::HeadState,
};
use rtdb_maintenance::{gc::erasure_incidents, jobs::{JobReply, JobRequest, JobRoot}};
use rtdb_replication::flush::{FlushPolicy, PublicationStores, flush_cut, write_root};
use rtdb_storage::{ObjectKey, ObjectStore, sealing::{keyrings::{L_KEY, PublicationKeys}, unit_store::{LineageStore, UploadTag}}};
use rtdb_logkeeper::Lsn;
use rtdb_types::{
    Anomaly, AnomalyCategory, MemoryBudget, Result, StatsSeed, Timestamp, TxId,
    TableRef,
    kernel::{RootPublish, ObjectName, ObjectRef, Pos},
};

use super::{Obligation, ObligationReason, ObligationSet, Tenure, MultiDatabase, no_writer};
use crate::domain::{Retirement, record_retirement};
use crate::db_log::next;

/// The window a root cut's `Collect` due item is rounded up to.
const COLLECT_ROUNDING: Duration = Duration::from_secs(60);

/// The catalog page codec an `RootPublish` names.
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
/// It holds no log state; the applied `RootPublish` positions live on `Committed`, where followers fold them too.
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

/// A parked image with no live rows, named by an `RootPublish` that covers its predecessor.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Parked {
    pub through: Pos,
    pub root: ObjectRef,
    pub publish_at: Pos,
    /// What the control plane must wake the database for while it is parked.
    pub obligations: super::ObligationSet,
}

impl FlushCut {
    pub(crate) fn new(limits: &Limits, max_age: Duration, memory: Arc<MemoryBudget>) -> Self {
        Self { policy: FlushPolicy::for_budget(limits.unpublished_bytes, max_age), memory }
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
    /// publication, and returns the `RootPublish` that names the new one by the position `through` it covers and the system
    /// time of the newest transaction folded into it, with the image the root is of: `catalog` holding its sketch pages
    /// as stored. The pages' names are recorded in the root's keyring before it returns, so the caller may append the
    /// `RootPublish` at once.
    pub(crate) async fn root_publish(
        &self, catalog: &BoundedCatalog, since: &BoundedCatalog, through: Pos, t_through: Timestamp, chain: Digest,
        publication: &Publication,
    ) -> Result<(RootPublish, BoundedCatalog)> {
        let (root, image) = write_root(catalog, since, through, &publication.store).await?;
        publication.keys.publish().await?;
        let root_publish = RootPublish { through, root: root.digest, codec: CATALOG_CODEC, chain, fold: image.fold_digest()?, t_through };
        Ok((root_publish, image))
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
    at: u64,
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

/// The `Publish` records of the cut whose `FlushCut` is at `at`, with the keyrings their objects are sealed under.
pub(crate) struct UploadedCut {
    pub(super) at: u64,
    pub(super) publications: Vec<Record>,
    pub(super) keys: Vec<Arc<PublicationKeys>>,
}

impl CutUpload {
    pub(super) fn new(
        at: u64, frozen: FrozenLive, catalog: Arc<BoundedCatalog>, seed: StatsSeed, publications: Publications, memory: Arc<MemoryBudget>,
        store: Arc<dyn ObjectStore>, database: uuid::Uuid,
    ) -> Self {
        Self {
            at, frozen, catalog, seed, publications, memory, store, database,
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
            let through = Pos(u64::try_from(self.frozen.hi().tx_id.0)
                .map_err(|_| Anomaly::fault("rtdb/flush", "A live batch precedes the log"))?);
            let records = flush_cut(&self.frozen, through, &self.catalog, &stores, &self.memory, self.seed).await?;
            let keys = records.iter().map(published_keys).collect::<Result<Vec<_>>>()?.concat();
            crate::domain::record_unrooted(self.store.as_ref(), self.database, self.at, &keys).await?;
            records.into_iter().map(Record::Publish).collect()
        };
        Ok(UploadedCut { at: self.at, publications, keys: stores.opened.into_inner().unwrap_or_else(std::sync::PoisonError::into_inner) })
    }
}

impl MultiDatabase {
    /// The root a writer plans jobs at: its newest published one.
    pub fn job_root(&self) -> Option<JobRoot> {
        let tenure = self.tenure?;
        self.state().newest_root()
            .map(|root| JobRoot {
                through: root.root_publish.through.0, digest: root.root_publish.root,
                horizon: self.state().compaction_horizon(), epoch: tenure.epoch.0,
            })
    }

    /// Decides a worker's reply to `request` and appends it through the write pipeline when the catalog applies it.
    /// A stale job's decision (`AlreadyApplied`, `InputNotLive`) is its outcome; a job no longer offered has none, and
    /// neither has one planned before an entry some erase ledger of the lineage chain now holds, which is planned again.
    pub async fn accept_job(&mut self, request: &JobRequest, reply: JobReply) -> Result<Option<Decision>> {
        match reply {
            JobReply::Built(record) => {
                let decision = match self.publish_derived(record, Some(request.ledger.clone())).await {
                    Err(error) if error.code == crate::domain::erase_ledger::OVERTAKEN => return Ok(None),
                    decided => decided?,
                };
                // A compaction that rewrote a fork ancestor's last capped file drops its caps; a failure here
                // leaves that to the next job or reclaim pass, and does not undo the publication.
                if decision == Decision::Applied
                    && let Err(error) = self.settle_fork_caps().await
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
        self.refresh().await?;
        let tenure = self.authority()?;
        let flushed = self.flush_as(tenure, Trigger::Policy).await?;
        self.cover_rolled(tenure).await?;
        Ok(flushed)
    }

    /// Once its log rolled (IDEAL §0.1, every `D_SEG`), the writer cuts a root at its head if no checkpoint yet covers
    /// the oldest rolled segment, and drops what is covered: an idle awake database so never keeps a segment, or its key,
    /// past a roll. A parked database holds no segment open and needs none.
    async fn cover_rolled(&mut self, tenure: Tenure) -> Result<()> {
        let Some(seat) = self.stream.seat() else { return Ok(()) };
        if seat.tail.is_empty() {
            return Ok(());
        }
        let end = Lsn(seat.tail.get(1).unwrap_or(&seat.segment).genesis.base.0.saturating_sub(1));
        let covered = super::roots::newest_checkpoint(self.store.as_ref(), self.options.database).await?
            .is_some_and(|checkpoint| checkpoint.through >= end);
        if !covered {
            if !self.settled_for_flush(tenure)? {
                return Ok(());
            }
            while self.flush_as(tenure, Trigger::Park).await?.is_some() {}
            self.publish_current_root(tenure).await?;
            self.register_roots(tenure, None).await?;
        }
        self.drop_covered_segments(tenure).await?;
        // An awake writer is never parked, so this is what retires its root objects, at most a roll late.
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

    /// Begins a flush cut if policy calls for one, or resumes the one a `FlushCut` left unpublished, and returns its
    /// upload. A new cut appends `FlushCut` through the newest completed transaction, which seals the live index there:
    /// later writes apply to a new segment while the upload runs. Only an undecided timed write holds a cut back.
    pub(super) async fn begin_cut(&mut self, tenure: Tenure, trigger: Trigger) -> Result<Option<CutUpload>> {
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
            let position = u64::try_from(hi.tx_id.0).map_err(|_| Anomaly::fault("rtdb/flush", "A live batch precedes the log"))?;
            let tx_lsn = state.coordinates.lsn(position)?;
            self.append_group(tenure, vec![Record::FlushCut { tx_lsn: tx_lsn.0 }]).await?;
        }
        self.seal_cut(tenure).await?;
        self.cut_upload().await.map(Some)
    }

    /// The upload of the open cut's frozen rows, masked under the lineage chain's ledgers as they stand now.
    async fn cut_upload(&mut self) -> Result<CutUpload> {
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
            Arc::clone(&self.store),
            self.options.database,
        );
        #[cfg(test)]
        let upload = CutUpload { gate: self.upload_gate.clone(), ..upload };
        Ok(upload)
    }

    /// `uploaded`, or, where an erase was acknowledged after its cut, the cut uploaded again under the ledgers as they
    /// now stand, the publication of each table that erase touched naming it as the erase it absorbs. The catalog
    /// refuses a publication planned before an erase of its table it does not absorb, on the writer and on every replay
    /// of its log alike.
    async fn absorbing_later_erases(&mut self, uploaded: UploadedCut) -> Result<UploadedCut> {
        let state = self.state();
        let catalog = &state.transactions.head().catalog;
        let at = Pos(state.coordinates.position(next(state.head)?)?);
        let absorbed: BTreeMap<u32, Pos> = uploaded.publications.iter()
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
                    let publication = rtdb_types::kernel::Publication { absorbs_erase: Some(erase), ..record.into_parts().0 };
                    PublishRecord::new(&publication, outputs).map(Record::Publish)
                }
                other => Ok(other),
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(UploadedCut { publications, ..reuploaded })
    }

    /// Appends the pending cut's `CutSeal` if its `FlushCut` is in this writer's own segment and none has folded, so that
    /// a writer of a later segment can build the cut's checkpoint after this one is gone.
    async fn seal_cut(&mut self, tenure: Tenure) -> Result<()> {
        let Some(cut) = self.state().cut.clone().filter(|cut| cut.seal.is_none()) else { return Ok(()) };
        let Some(seat) = self.stream.seat() else { return Ok(()) };
        let through = self.state().coordinates.lsn(cut.at)?;
        if through < seat.segment.genesis.base {
            return Ok(());
        }
        let seal = seat.log.committed_seal(&seat.segment, through)
            .map_err(|error| crate::db_log::db_log_error(crate::db_log::log_error(error)))?;
        let mut bytes = Vec::with_capacity(rtdb_format::db_log::CUT_SEAL_BYTES);
        seal.put(&mut bytes);
        let seal = bytes.try_into().map_err(|_| Anomaly::fault("rtdb/flush", "A batch seal is not a cut seal's size"))?;
        self.append_group(tenure, vec![Record::CutSeal { seal }]).await.map(drop)
    }

    /// Records each of an uploaded cut's publications in its keyring, then appends its `Publish` records, which the
    /// live index absorbs at the last of them, then its `RootPublish` through the `FlushCut`. A keyring that fails to
    /// record its names fails the cut with nothing appended. An upload for a cut another path already published
    /// appends nothing; its files are collected unreachable, and their keyrings retired with them.
    pub(super) async fn finish_cut(&mut self, tenure: Tenure, uploaded: UploadedCut) -> Result<Option<Lsn>> {
        let Some(cut) = self.state().cut.clone().filter(|cut| cut.at == uploaded.at) else { return Ok(None) };
        let uploaded = self.absorbing_later_erases(uploaded).await?;
        for keys in &uploaded.keys {
            keys.publish().await?;
        }
        if !uploaded.publications.is_empty() {
            self.append_group(tenure, uploaded.publications).await?;
        }
        let root_published = self.publish_root(tenure, RootCut::Flush { through: Pos(cut.at), meta: Arc::clone(&cut.meta) }).await?;
        self.drop_covered_segments(tenure).await?;
        self.register_roots(tenure, None).await?;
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
    pub(super) async fn publish_root(&mut self, tenure: Tenure, cut: RootCut) -> Result<Lsn> {
        for _ in 0..DROP_ATTEMPTS {
            let dropped = self.drop_inherited_sketches(tenure).await?;
            if let Some(root_published) = self.publish_root_once(tenure, &cut).await? {
                if dropped {
                    self.rerun_erasures().await;
                }
                return Ok(root_published);
            }
        }
        Err(Anomaly::new(AnomalyCategory::Busy, "rtdb/root-overtaken",
            "Erase ledger entries kept landing while the root was written; the root is cut again later"))
    }

    /// Re-reads the lineage chain's ledgers and appends a `SketchesDropped` for each table they name past its last drop,
    /// and each whose sketch page this writer cannot read. Answers whether it appended one.
    async fn drop_inherited_sketches(&mut self, tenure: Tenure) -> Result<bool> {
        self.refresh_ledgers().await?;
        let tables = self.state().transactions.head().catalog.sketch_drops(&self.ledger_reads.current());
        if tables.is_empty() { return Ok(false) }
        self.append_group(tenure, vec![Record::SketchesDropped { tables }]).await?;
        Ok(true)
    }

    /// Appends a masking `Punctured` for each erase of the lineage chain whose job's keyring swap punctured and which this
    /// log does not yet carry, so that `last_masking` passes every puncture that may have taken a page a cut below read.
    /// One listing per ledger of the chain.
    pub(super) async fn log_punctures(&mut self, tenure: Tenure) -> Result<()> {
        let ancestors = self.state().transactions.head().meta.ancestors().iter()
            .map(|ancestor| uuid::Uuid::from_bytes(ancestor.database_id)).collect();
        let chain = self.options.domain_storage.chain_of(self.options.database, ancestors).await?;
        let (store, domain, database) = (Arc::clone(&self.store), self.options.domain.clone(), self.options.database);
        for issuer in chain {
            for erase in crate::domain::erase_ledger::unlogged_punctures(store.as_ref(), &domain, issuer, database).await? {
                self.append_control(tenure, Record::Punctured { issuer, erase }).await?;
                let publication = self.publications().publication();
                crate::domain::erase_ledger::record_logged_puncture(publication.store.as_ref(), &domain, issuer, erase, database).await?;
                publication.keys.publish().await?;
            }
        }
        Ok(())
    }

    /// Arms each erase job of the lineage chain, so that a pass covers the root that follows the drop.
    async fn rerun_erasures(&self) {
        let ancestors = self.state().transactions.head().meta.ancestors().iter()
            .map(|ancestor| uuid::Uuid::from_bytes(ancestor.database_id)).collect();
        match self.options.domain_storage.chain_of(self.options.database, ancestors).await {
            Ok(chain) => for issuer in chain {
                self.arm_erasure(issuer).await;
            },
            Err(error) => tracing::warn!(code = %error.code, database = %self.options.database,
                "The erase jobs of a root that dropped sketches could not be armed; their next timer runs them"),
        }
    }

    /// Writes and publishes the root once, unless an erase entry overtook it, in which case nothing is appended.
    async fn publish_root_once(&mut self, tenure: Tenure, cut: &RootCut) -> Result<Option<Lsn>> {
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
            .map_err(|_| Anomaly::fault("rtdb/flush", "A published position exceeds the transaction id range"))?;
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
        let previous = state.root_publishes.as_ref().map(|(_, newest)| newest.root);
        let chain = self.chain_at(through).await?;
        let publication = self.publications().publication();
        let (root_publish, catalog) = self.flush_cut.root_publish(&catalog, &since, through, t_through, chain, &publication).await?;
        let retires = self.record_retirement(&since, &catalog, previous, &root_publish).await?;
        self.register_roots(tenure, Some(&root_publish)).await?;
        self.put_root_object(tenure, root_publish.clone(), meta.fork_depth()).await?;
        self.refresh_ledgers().await?;
        if !self.state().transactions.head().catalog.sketch_drops(&self.ledger_reads.current()).is_empty() {
            return Ok(None);
        }
        let root_published = self.append_group(tenure, vec![Record::RootPublish(root_publish)]).await?;
        // The root is registered and published; an erase it escaped is run for it here. A failure re-arms the issuer's
        // job as a due item, so it does not fail the publish.
        if let Err(error) = self.cover_unrooted().await {
            tracing::error!(code = %error.code, database = %self.options.database,
                "An erase newer than the versions a root holds could not be run for it");
        }
        if let Err(error) = self.log_punctures(tenure).await {
            tracing::warn!(code = %error.code, database = %self.options.database,
                "The punctures of the chain's erase jobs were not logged; the next root logs them");
        }
        if retires {
            self.arm_collect().await;
        }
        Ok(Some(root_published))
    }

    /// Records what the root `publish` names retires relative to `since`, the image of `previous`, the root it
    /// supersedes, and what it adds, before the `RootPublish` (IDEAL §5 GC step 1). Answers whether it retires anything.
    pub(super) async fn record_retirement(
        &self, since: &BoundedCatalog, catalog: &BoundedCatalog, previous: Option<ObjectRef>, root_publish: &RootPublish,
    ) -> Result<bool> {
        let root = crate::head::root(self.options.database, root_publish);
        let changes = since.changes_to(catalog).await?;
        let published = |names: BTreeSet<ObjectName>| names.into_iter()
            .map(|name| Ok(ObjectKey::new(published_object_key(name)?)?))
            .collect::<Result<BTreeSet<_>>>();
        let mut retired = changes.retired_pages;
        retired.extend(published(changes.retired_objects)?);
        let names = self.options.lineage_keys.object_names();
        if let Some(previous) = previous.filter(|previous| *previous != root) {
            retired.insert(root_key(&previous, names)?);
        }
        let mut added = changes.added_pages;
        added.extend(published(changes.added_objects)?);
        added.insert(root_key(&root, names)?);
        added.insert(super::roots::root_key(self.options.database, self.state().coordinates.lsn(root_publish.through.0)?)?);
        let retires = !retired.is_empty();
        let retirement = Retirement::new(root_publish.through.0, root.digest, retired, added);
        record_retirement(self.store.as_ref(), self.options.database, &retirement).await?;
        Ok(retires)
    }

    /// Arms this database's `Collect` due item, so that a pass deletes what the root just published retired whether or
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

    /// Writes the root `publish` names as `db/<db>/roots/<through>`, exact at the position of its `FlushCut`, with the
    /// newest masking position at or below it and the fork depth the fold carries, before the `RootPublish` is appended.
    /// The log checkpoints the root's bytes at `through` first (IDEAL §0.2), and the object carries that checkpoint as
    /// its basis: one checkpoint per root.
    async fn put_root_object(&self, tenure: Tenure, root_publish: RootPublish, depth: u32) -> Result<()> {
        let through = self.state().coordinates.lsn(root_publish.through.0)?;
        let last_masking = self.last_masking().await?.min(through);
        let root = super::roots::RootRef { root_publish, through, last_masking, depth };
        let digest = rtdb_logkeeper::log::root_digest(&super::roots::ColdRoot::Root(root.clone()).encode()?);
        let seat = self.stream.seat().ok_or_else(no_writer)?;
        let sealed = self.state().cut.as_ref().and_then(|cut| cut.seal).filter(|seal| seal.last == through);
        let predecessor = seat.tail.iter().rev().find(|segment| segment.genesis.base <= through);
        let checkpoint = match (sealed, predecessor) {
            (Some(seal), Some(predecessor)) if through < seat.segment.genesis.base => rtdb_logkeeper::log::Checkpoint::committed_from(
                predecessor.genesis.header(), through, seal.chain, digest, last_masking, seal),
            _ => seat.log.checkpoint(&seat.segment, through, digest, last_masking)
                .map_err(|error| crate::db_log::db_log_error(crate::db_log::log_error(error)))?,
        };
        super::roots::put_root(self.store.as_ref(), self.options.database, tenure.epoch.0, &root, checkpoint).await
    }

    async fn publish_current_root(&mut self, tenure: Tenure) -> Result<Lsn> {
        if !self.settled_for_flush(tenure)? {
            return Err(Anomaly::fault("rtdb/root-unsettled", "A root would be cut below an appended record"));
        }
        self.publish_root(tenure, RootCut::Head).await
    }

    /// Appends a builder's derived publication as the next record and reports the catalog's decision on it, then
    /// publishes the catalog alone if no rows wait to flush.
    /// Only an `Applied` decision is appended: replay folds every `Publish` it reads, so a refused one would stop it.
    ///
    /// A job's output, `planned` against the lineage chain's erase ledgers, is refused `rtdb/publish-ledger-overtaken`
    /// when a ledger holds a newer entry, read here after the refresh rather than only when the job came back. An entry
    /// that lands after this read is covered by this writer's next root, since an applied job's mark is kept unrooted.
    pub async fn publish_derived(&mut self, record: PublishRecord, planned: Option<rtdb_maintenance::jobs::LedgerMark>) -> Result<Decision> {
        self.refresh().await?;
        let tenure = self.authority()?;
        if let Some(planned) = &planned {
            let ancestors = self.state().transactions.head().meta.ancestors().iter()
                .map(|ancestor| uuid::Uuid::from_bytes(ancestor.database_id)).collect();
            if self.options.domain_storage.ledger_overtaken(self.options.database, ancestors, planned).await? {
                return Err(crate::domain::erase_ledger::overtaken_refusal());
            }
        }
        if !self.settled_for_flush(tenure)? {
            return Err(Anomaly::new(AnomalyCategory::Busy, "rtdb/publish-unsettled",
                "A derived publication waits for the in-flight writes to apply"));
        }
        if self.state().cut.is_some() {
            return Err(cut_in_progress());
        }
        let event = CatalogEvent::Publish(record.clone());
        let resident = self.state().transactions.head().make_event_resident(&event).await?;
        self.committed.as_mut().ok_or_else(no_writer)?.transactions.rebase(resident)?;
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
            if let Some(planned) = &planned {
                self.masked_under(planned);
            }
            // With no rows to flush, nothing else would name the publication in a root.
            if let Err(error) = self.publish_catalog(tenure).await {
                tracing::warn!(code = %error.code, "The catalog-only publish after a publication did not finish; key reclamation retries it");
            }
        }
        Ok(decision)
    }

    /// Flushes until `image_complete` holds, then publishes a root covering the first publication.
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
        if self.state().root_publishes.is_none() {
            self.publish_current_root(tenure).await?;
        } else {
            self.publish_catalog(tenure).await?;
        }
        let state = self.state();
        let head = state.transactions.head();
        if !head.live().last_writes().is_empty() || !head.live().batch_times().is_empty() || state.cut.is_some() {
            return Err(Anomaly::new(AnomalyCategory::Busy, "rtdb/parking", "Batches remain unflushed at the parked head"));
        }
        let (_, newest) = state.root_publishes.as_ref()
            .ok_or_else(|| Anomaly::new(AnomalyCategory::Busy, "rtdb/parking", "The database has no published root to park on"))?;
        if !head.catalog.image_complete(newest.root_publish.through) || !state.names_newest_root()? {
            return Err(Anomaly::new(AnomalyCategory::Busy, "rtdb/parking", "The catalog moved past its newest root"));
        }
        let at = self.publish_current_root(tenure).await?;
        let (_, newest) = self.state().root_publishes.as_ref().filter(|(_, newest)| newest.at == at)
            .ok_or_else(|| Anomaly::fault("rtdb/parking", "The parked root did not apply"))?;
        let (through, root) = (newest.root_publish.through, newest.root);
        self.drop_covered_segments(tenure).await?;
        self.register_roots(tenure, None).await?;
        let publish_at = Pos(self.state().coordinates.position(at)?);
        Ok(Parked { through, root, publish_at, obligations: self.obligations().await? })
    }

    /// Publishes the head's catalog as a new root through the head, when no rows wait to flush and the catalog has moved
    /// past the newest root. With no write to flush, an idle database names a published rewrite only so.
    pub(super) async fn publish_catalog(&mut self, tenure: Tenure) -> Result<Option<Lsn>> {
        let state = self.state();
        let head = state.transactions.head();
        if !self.settled_for_flush(tenure)?
            || state.cut.is_some()
            || !head.live().last_writes().is_empty()
            || !head.live().batch_times().is_empty()
        {
            return Ok(None);
        }
        match state.root_publishes.clone() {
            Some((_, newest)) => {
                if !head.catalog.image_complete(newest.root_publish.through) || state.names_newest_root()? {
                    return Ok(None);
                }
            }
            // A birth root names no position in this log, and a fork child's names its parent's pages, so nothing forks
            // from either: the first root is cut here, once the database has a record to root or is a fork child.
            None if state.forked.is_some() || state.head >= state.floor => {}
            None => return Ok(None),
        }
        let at = self.publish_current_root(tenure).await?;
        self.drop_covered_segments(tenure).await?;
        self.register_roots(tenure, None).await?;
        Ok(Some(at))
    }

    /// Where this writer's publications seal their objects: in the database's fork family, tagged with its tenure.
    pub(super) fn publications(&self) -> Publications {
        self.publications_tagged(self.tenure.map(|tenure| tenure.epoch.0))
    }

    /// Like [`Self::publications`], tagged with `tenure`: a cold restore cuts its root under the head's version with no
    /// writer seated.
    pub(super) fn publications_under(&self, tenure: Tenure) -> Publications {
        self.publications_tagged(Some(tenure.epoch.0))
    }

    fn publications_tagged(&self, epoch: Option<u64>) -> Publications {
        let tag = crate::domain::TenureTag::new(Arc::clone(&self.store), self.options.database, epoch);
        Publications { units: self.options.units.clone(), tag }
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
    pub(super) fn settled_for_flush(&self, tenure: Tenure) -> Result<bool> {
        let state = self.state();
        let writer = self.writer.as_ref().filter(|writer| writer.tenure.epoch == tenure.epoch).ok_or_else(no_writer)?;
        Ok(writer.acknowledged == state.head && writer.pipeline.in_flight() == 0
            && state.transactions.recover_pending().is_none())
    }

    /// Drops each rolled segment the newest root's checkpoint covers, unless a hold or a Store watch retains its records.
    /// Log retention alone: collection protects only the newest root's files (IDEAL §1).
    pub(super) async fn drop_covered_segments(&mut self, tenure: Tenure) -> Result<()> {
        let Some(coverage) = super::roots::newest_checkpoint(self.store.as_ref(), self.options.database).await? else {
            return Ok(());
        };
        if self.held_through(coverage.through).await?.is_some() {
            return Ok(());
        }
        self.require_authority(tenure)?;
        // An unreachable log fails only the drop, which the next flush retries: it fences nothing, so the writer stays.
        self.stream.drop_covered(&coverage).await.map_err(|error| if matches!(error, rtdb_logkeeper::DbLogError::Unavailable) { crate::db_log::db_log_error(error) } else { self.mutation_failed(error) })?;
        self.drop_held_since = None;
        self.refresh().await
    }

    /// What still delays discarding the log through `through`, a covered drop's or a park's: a T2 or T3 refusal, until
    /// it has delayed a discard for as long as [`Self::drop_hold_lapsed`] allows, after which the discard goes ahead under
    /// it. Each delay and each forced discard is counted.
    pub(super) async fn held_through(&mut self, through: Lsn) -> Result<Option<Anomaly>> {
        let Some(refusal) = self.trim_refusal(through).await? else { return Ok(None) };
        let lower = self.keeper_time().await?.lower.0;
        let since = *self.drop_held_since.get_or_insert(lower);
        if !self.drop_hold_lapsed(since, lower) {
            erasure_incidents::record_segment_drop_held();
            tracing::warn!(metric = erasure_incidents::SEGMENT_DROP_HELD_TOTAL, code = %refusal.code, through = through.0,
                since, "A hold delays discarding the log through this position; the next flush or park retries it");
            return Ok(Some(refusal));
        }
        erasure_incidents::record_segment_drop_forced();
        tracing::error!(metric = erasure_incidents::SEGMENT_DROP_FORCED_TOTAL, code = %refusal.code, through = through.0,
            since, "A hold outlived W_max or an erase's deadline: the log through this position is discarded under it");
        Ok(None)
    }

    /// Whether a hold that first delayed a drop at `since` delays it no longer at `lower`: an open erase's
    /// `erase_by − L_KEY` is reached, by which every copy of what it erased, the log's too, must be gone; or the hold has
    /// delayed it for `W_max` (IDEAL §10: no pin outlives it), the most history a database keeps,
    /// [`super::MAX_HISTORY_WINDOW`].
    fn drop_hold_lapsed(&self, since: i64, lower: i64) -> bool {
        let micros = |bound: Duration| i64::try_from(bound.as_micros()).unwrap_or(i64::MAX);
        let erase_due = self.state().transactions.head().meta.earliest_erase_by(u64::MAX)
            .is_some_and(|erase_by| lower >= erase_by.0.saturating_sub(micros(L_KEY)));
        erase_due || lower >= since.saturating_add(micros(super::MAX_HISTORY_WINDOW))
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
        let (mut chain, mut from) = match state.root_publishes.as_ref() {
            Some((_, newest)) if newest.root_publish.through <= through => {
                (newest.root_publish.chain, next(state.coordinates.lsn(newest.root_publish.through.0)?)?)
            }
            Some(_) => return Err(Anomaly::fault("rtdb/flush-chain", "The root precedes the newest covered position")),
            // A fork child's log starts after the parent root it was cut at, with `Forked`.
            None if state.log_floor == Lsn(1) || state.forked.is_some() => {
                (chain_seed(crate::head::database_id(self.options.database)), state.log_floor)
            }
            None => return Err(Anomaly::fault("rtdb/flush-chain", "The log was trimmed with no published root")),
        };
        while from <= target {
            let page = self.stream.read(from).await.map_err(crate::db_log::db_log_error)?;
            let start = from;
            for (lsn, bytes) in page.records.into_iter().take_while(|(lsn, _)| *lsn <= target) {
                if lsn != from {
                    return Err(Anomaly::fault("rtdb/flush-chain", "The log page skips a record of the chain"));
                }
                chain = chain_link(chain, stored_frame_digest(&bytes));
                from = next(lsn)?;
            }
            if from == start {
                return Err(Anomaly::fault("rtdb/flush-chain", "The log page holds no record"));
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
    Anomaly::new(AnomalyCategory::Busy, "rtdb/cut-in-progress", "The catalog waits for the flush cut in progress to be published")
}

/// The store keys of every object `record` adds: its outputs' data, metadata and derived files, and its derivations'.
fn published_keys(record: &PublishRecord) -> Result<Vec<ObjectKey>> {
    record.wire().outputs.iter().flat_map(|file| file.object_names())
        .chain(record.derivations().iter().flat_map(|derivation| derivation.artefacts().iter().map(|(name, _)| *name)))
        .map(|name| -> Result<ObjectKey> { Ok(ObjectKey::new(rtdb_format::keys::published_object_key(name)?)?) })
        .collect()
}
