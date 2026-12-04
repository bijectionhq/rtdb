//! One storage domain's objects and keys, and the databases opened over them (SPEC §5.7–§5.9).
//!
//! The store a `DomainStorage` is given is rooted at `data/<domain>/`. Every object key under it already names the
//! database id that wrote it, so a fork child reads its parent's objects in place.

use std::{sync::Arc, time::Duration};

use rtdb_crypt::KeyService;
use rtdb_directory::Registers;
use rtdb_storage::{read_tiers::ReadTiers, cache::BufferPool, sealing::{Passthrough, keyrings::{LeaseClock, UnitKeyrings}, unit_store::UnitStore}};
use rtdb_store::{DatabaseKeys, ObjectKey, ObjectStore};
use rtdb_types::{Result, Timestamp};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use rtdb_log::db_log::DbLog;

use crate::{MultiDatabase, MultiOptions};

mod collection;
pub(crate) mod custody_due;
mod dispatch;
pub(crate) mod erase_ledger;
pub(crate) mod erase_predicate;
pub(crate) mod erase_progress;
pub(crate) mod erasure;
mod jobs;
pub(crate) mod lineage;
mod lineage_secrets;
mod retirements;
mod root_registry;
mod unrooted;
pub(crate) mod tags;
pub(crate) use tags::WriterUploadTag;
mod versioned;

pub use collection::{Audit, Collected, DisposalProgress};
pub use lineage::MAX_FORK_FANOUT;
pub use erasure::ErasureIncident;
#[cfg(test)]
pub(crate) use erasure::{ERASURE_INCIDENT, EraseAudit};
pub(crate) use erasure::{LineageScope, LineageSuccessors};
pub use lineage_secrets::{KeyHomeLineageSecrets, lineage_of};
pub(crate) use lineage_secrets::record_birth;
pub(crate) use lineage::{Birth, close_edge, lineage as lineage_manifest, open_edge, record_child, root_edge};
#[cfg(test)]
pub(crate) use lineage::{edge_key, edges as fork_edges};
pub(crate) use unrooted::record as record_unrooted;
pub(crate) use retirements::{Retirement, record as record_retirement};
pub(crate) use root_registry::{RegisteredPin, has_registered_root, named_roots, registered_epoch, register_roots, registered_root};
#[cfg(test)]
pub(crate) use root_registry::{RegisteredRoot, forget_roots};
pub(crate) use jobs::DomainJobs;
pub use dispatch::{JobDispatcher, WorkerDirectory};

pub use rtdb_crypt::StorageDomain as DomainId;

/// What every database of the domain shares. Each field is the deployment's choice, so none defaults.
#[derive(Clone)]
pub struct DomainOptions {
    /// Each database's `MultiOptions::drift_micros`: an ordering hint for the Store ordering clock only.
    /// Visibility, expiry, deletion and admission take keeper-witnessed time (`Log::witness`), never this bound.
    pub drift_micros: i64,
    pub limits: rtdb_index::catalog::pressure::Limits,
    pub fold_meta_limits: rtdb_index::fold_meta::FoldMetaLimits,
    pub flush_max_age: Duration,
    pub cache_bytes: u64,
    pub memory: Arc<rtdb_types::MemoryBudget>,
    /// The bytes of the buffer pool every database of the domain reads its units through.
    pub buffer_bytes: usize,
    pub clock: Arc<dyn Fn() -> Timestamp + Send + Sync>,
    /// How long a control plane waits before another pass over a disposal still in progress.
    pub disposal_pace: Duration,
    /// The derived artefacts the domain's jobs build, one builder per database.
    pub artefact_kinds: Vec<Arc<dyn rtdb_index::artefact::ArtefactKind>>,
    /// The node's or worker's disk cache, which the domain's units are read through as stored, and through which the
    /// zone's peers it consults; `None` reads every object from the provider.
    pub read_cache: Option<Arc<rtdb_storage::disk_cache::DiskCache>>,
    /// The node's plaintext cache (DEC-E6), which the domain's units are kept in once opened; `None` opens every read.
    pub plaintext_cache: Option<Arc<rtdb_storage::sealing::plaintext_cache::PlaintextCache>>,
    /// The lineage secret of each database the domain opens, from its key home. A fork child is asked by its own id
    /// and answers with its parent's lineage secret, so that it shares its parent's iids.
    pub lineage_secrets: Arc<dyn rtdb_types::LineageSecrets>,
    /// Each database's `MultiOptions::erase_backlog`; [`crate::DEFAULT_ERASE_BACKLOG`] unless a deployment names one.
    pub erase_backlog: usize,
    /// Each database's `MultiOptions::erase_ledger_bytes`, and the bound on what one job reads of a chain's ledgers;
    /// [`crate::DEFAULT_ERASE_LEDGER_BYTES`] unless a deployment names one.
    pub erase_ledger_bytes: u64,
    /// The data and search-run pages one erase job pass reads for its audit; an audit that would read more resumes at
    /// the next pass. [`crate::DEFAULT_ERASE_AUDIT_PAGES`] unless a deployment names one.
    pub erase_audit_pages: usize,
    /// Each database's `MultiOptions::adapter_receipt_retention`; [`crate::DEFAULT_ADAPTER_RECEIPT_RETENTION`] unless a
    /// deployment names one.
    pub adapter_receipt_retention: Duration,
    /// Each database's `MultiOptions::erase_inflight`.
    pub erase_inflight: rtdb_index::erase_inflight::EraseInflight,
}

/// Passive: the domain's collaborators, shared by every database it opens.
#[derive(Clone)]
pub struct DomainStorage {
    domain: DomainId,
    store: Arc<dyn ObjectStore>,
    /// Holds each database's token keys.
    keys: Arc<dyn KeyService>,
    options: DomainOptions,
    /// Each database's fork family, through the birth records the raw store holds, for its custody group keys.
    families: KeyHomeLineageSecrets,
    units: UnitStore,
    buffers: Arc<BufferPool>,
    obligation_sink: Option<Arc<dyn crate::ObligationSink>>,
    /// Where each database's writer advances its masking mark, which its descendants read in place of its ledgers;
    /// without it they list the ledgers on every read.
    masking_marks: Option<erase_ledger::MaskingMarks>,
    /// The clock this node's keyrings are leased on, which bounds how long it holds an ancestor's masking mark.
    lease_clock: Arc<dyn LeaseClock>,
    format_gate: Option<Arc<dyn crate::FormatGate>>,
    /// Replaces each database's keeper-witnessed interval as the time timed and funded writes are decided on.
    time_witnesses: Option<Arc<dyn rtdb_log::WitnessSource>>,
    /// The keepers' time collection judges pin expiry on, from a witness round of the node's own; `time_witnesses`
    /// judges it where this is not given.
    collection_witnesses: Option<Arc<dyn rtdb_log::WitnessSource>>,
    /// The domain's root objects, read from its store and remembered as fork children open, for Logkeeper's `RootFetch`.
    parent_roots: Arc<crate::multi::parent_roots::ParentRoots>,
    collection: Arc<dyn Collection>,
}

/// The domain's collection and erase passes, as its writers ask for them; the erasure band answers ([`ByReachability`]).
/// A writer reaches the passes only through this, so the writer band never depends on the erasure band.
#[async_trait::async_trait]
pub trait Collection: Send + Sync {
    /// Deletes what `db`'s roots retired that nothing current in its lineage still reaches.
    async fn collect(&self, storage: &DomainStorage, db: Uuid) -> Result<()>;

    /// Runs the erase jobs `issuer`'s erase ledger owes.
    async fn run_erasures(&self, storage: &DomainStorage, issuer: Uuid) -> Result<()>;

    /// Executes every custody key destroy `db`'s fork family owes, and returns the groups of those whose key `db` created.
    async fn discharge_custody_destroys(&self, storage: &DomainStorage, db: Uuid) -> Result<Vec<[u8; 16]>>;
}

impl DomainStorage {
    /// The domain with an erase audit budget of `pages` pages a pass.
    #[cfg(test)]
    pub(crate) fn with_erase_audit_pages(mut self, pages: usize) -> Self {
        self.options.erase_audit_pages = pages;
        self
    }

    /// `keys` holds the domain's token keys; `keyrings` holds the publication keyrings its units are sealed under, and the
    /// lineage keys its custody group keys are sealed under.
    pub fn new(
        domain: DomainId, store: Arc<dyn ObjectStore>, keys: Arc<dyn KeyService>, keyrings: Arc<UnitKeyrings>, options: DomainOptions,
        collection: Arc<dyn Collection>,
    ) -> Result<Self> {
        let lease_clock = Arc::clone(keyrings.clock());
        let families = KeyHomeLineageSecrets::new(Arc::clone(&store), Arc::clone(keyrings.lineages()));
        let units = UnitStore::new(Arc::clone(&store), keyrings);
        let units = match &options.read_cache {
            Some(cache) => {
                let namespace = ObjectKey::new(format!("domain/{}", domain.as_str()))?;
                units.with_read_tiers(Arc::new(ReadTiers::new(Arc::clone(cache), namespace, store)?))
            }
            None => units,
        };
        let units = match &options.plaintext_cache {
            Some(cache) => units.with_plaintext_cache(Arc::clone(cache)),
            None => units,
        };
        let store: Arc<dyn ObjectStore> = Arc::new(units.clone());
        let buffers = Arc::new(BufferPool::new(Arc::clone(&store), options.buffer_bytes));
        let parent_roots = Arc::new(crate::multi::parent_roots::ParentRoots::cached());
        parent_roots.read_objects(Arc::clone(&store));
        Ok(Self {
            domain, store, keys, options, families, units, buffers, obligation_sink: None, masking_marks: None, lease_clock, format_gate: None,
            time_witnesses: None, collection_witnesses: None, parent_roots, collection,
        })
    }

    /// Decides timed and funded writes on `witnesses` in place of each database's keeper-witnessed interval: for a
    /// simulation that drives time itself.
    pub fn with_witnesses(self, time_witnesses: Arc<dyn rtdb_log::WitnessSource>) -> Self {
        Self { time_witnesses: Some(time_witnesses), ..self }
    }

    /// The same domain, whose databases opened from here on record `erase_inflight` on each erase: a changed cell bound,
    /// which an erase recorded before it keeps its own.
    pub fn with_erase_inflight(self, erase_inflight: rtdb_index::erase_inflight::EraseInflight) -> Self {
        Self { options: DomainOptions { erase_inflight, ..self.options.clone() }, ..self }
    }

    /// The same domain, whose collection judges each database's history pins on a fresh witness from `witnesses`
    /// ([`rtdb_log::KeeperWitness`] over the node's log), so a parked database's expired pin lets its roots go unwoken.
    pub fn with_collection_witnesses(self, witnesses: Arc<dyn rtdb_log::WitnessSource>) -> Self {
        Self { collection_witnesses: Some(witnesses), ..self }
    }


    /// The same domain, whose writers arm `sink` with their obligations before acknowledging a commit that changes them.
    pub fn with_obligation_sink(self, sink: Arc<dyn crate::ObligationSink>) -> Self {
        Self { obligation_sink: Some(sink), ..self }
    }

    /// The same domain, whose databases' masking marks live in `registers`.
    pub fn with_masking_marks(self, registers: Registers) -> Self {
        let marks = erase_ledger::MaskingMarks::new(registers, self.domain.as_str().to_owned(), Arc::clone(&self.lease_clock));
        Self { masking_marks: Some(marks), ..self }
    }

    /// The same domain, whose databases' masking marks live in a directory of its own, in memory.
    #[cfg(any(test, feature = "test-util"))]
    pub fn with_in_memory_masking_marks(self) -> Self {
        self.with_masking_marks(Registers::new(Arc::new(rtdb_directory::FileStore::in_memory())))
    }

    pub(crate) fn masking_marks(&self) -> Option<erase_ledger::MaskingMarks> {
        self.masking_marks.clone()
    }

    /// The same domain, whose writers raise a log's format floor only once `gate` admits it.
    pub fn with_format_gate(self, gate: Arc<dyn crate::FormatGate>) -> Self {
        Self { format_gate: Some(gate), ..self }
    }

    /// The same domain, remembering fork parents' roots in `roots`, which a node shares with the `RootFetch` it
    /// verifies history proofs with, and which reads root objects from this domain's store from now on.
    pub fn with_parent_roots(self, roots: Arc<crate::multi::parent_roots::ParentRoots>) -> Self {
        roots.read_objects(Arc::clone(&self.store));
        Self { parent_roots: roots, ..self }
    }

    /// The domain's roots, as Logkeeper's `RootFetch` reads them: from the domain's store, and those its databases
    /// remembered.
    pub fn parent_roots(&self) -> Arc<crate::multi::parent_roots::ParentRoots> {
        Arc::clone(&self.parent_roots)
    }

    /// The domain's buffer pool, which reads every fork family's units, for collection, GC and the control plane's root
    /// objects; a database reads through its own pool, confined to its fork family, on the same budget.
    pub fn buffers(&self) -> Arc<rtdb_storage::cache::BufferPool> {
        Arc::clone(&self.buffers)
    }

    /// A buffer pool of `bytes` over the domain's units that shares no cached page with [`Self::buffers`], for a
    /// reader that has to see each object as it is stored now.
    pub fn unshared_buffers(&self, bytes: usize) -> Arc<rtdb_storage::cache::BufferPool> {
        Arc::new(BufferPool::new(Arc::clone(&self.store), bytes))
    }

    pub fn domain(&self) -> DomainId {
        self.domain.clone()
    }


    /// The key every iid of `db_id` is derived under, from its lineage secret.
    pub(crate) async fn lineage_keys(&self, db_id: Uuid) -> Result<rtdb_types::LineageKeys> {
        rtdb_types::LineageKeys::of(&*self.options.lineage_secrets.of(*db_id.as_bytes())).await
    }

    /// The key `db_id`'s catalog top pages are named under, from its lineage secret.
    pub(crate) async fn object_names(&self, db_id: Uuid) -> Result<rtdb_types::ObjectNameKey> {
        collection::object_names(&*self.options.lineage_secrets, db_id).await
    }

    #[cfg(test)]
    pub(crate) fn families(&self) -> &KeyHomeLineageSecrets { &self.families }

    async fn open(&self, db_id: Uuid) -> Result<MultiDatabase> {
        let founder = lineage_secrets::lineage_of(self.store.as_ref(), db_id).await?;
        let options = MultiOptions {
            database: db_id,
            drift_micros: self.options.drift_micros,
            limits: self.options.limits,
            fold_meta_limits: self.options.fold_meta_limits,
            flush_max_age: self.options.flush_max_age,
            cache_bytes: self.options.cache_bytes,
            memory: Arc::clone(&self.options.memory),
            buffer_budget: Arc::clone(self.buffers.budget()),
            time_witnesses: self.time_witnesses.clone(),
            units: self.units.clone().confined_to(rtdb_types::kernel::LineageId(founder.into_bytes())),
            domain: self.domain.as_str().to_owned(),
            obligation_sink: self.obligation_sink.clone(),
            format_gate: self.format_gate.clone(),
            domain_storage: self.clone(),
            lineage_keys: self.lineage_keys(db_id).await?,
            token_key_service: DatabaseKeys::new(Arc::clone(&self.keys), db_id, crate::head::database_id(db_id)),
            custody_keys: self.families.custody_keys(db_id),
            erase_backlog: self.options.erase_backlog,
            erase_ledger_bytes: self.options.erase_ledger_bytes,
            adapter_receipt_retention: self.options.adapter_receipt_retention,
            erase_inflight: self.options.erase_inflight,
        };
        let db_log = DbLog::new(db_id);
        MultiDatabase::open(options, db_log, Arc::clone(&self.options.clock))
    }

    /// A database of `db_id` that writes once [`MultiDatabase::open_writer`] installs it on a `Hot` head this node's CAS
    /// won: the head's version is its fencing token, and the `Log` in `Won` is the only log it appends to.
    pub async fn writer_database(&self, db_id: Uuid) -> Result<MultiDatabase> {
        let database = self.open(db_id).await?;
        database.create_keys().await?;
        Ok(database)
    }

    /// A reader of `db_id` that never appends or creates keys, over what storage holds: it restores, forks and closes
    /// fork edges from `Cold` images, and has no segment to read from.
    pub async fn reader_database(&self, db_id: Uuid) -> Result<MultiDatabase> {
        self.open(db_id).await
    }

    /// Records the destroy of the key of `group`, which `origin` created and revoked at position `revocation`, as owed by
    /// `db_id`'s fork family by `deadline`; repeatable. Collection executes it whatever becomes of `db_id` or `origin`.
    pub(crate) async fn owe_custody_destroy(
        &self, db_id: Uuid, origin: Uuid, group: [u8; 16], revocation: u64, deadline: Timestamp,
    ) -> Result<()> {
        let lineage = lineage_secrets::lineage_of(self.store.as_ref(), db_id).await?;
        let destroy = custody_due::OwedDestroy { lineage, origin, group };
        custody_due::owe(self.store.as_ref(), custody_due::Owed { destroy, revocation, deadline }).await
    }

    /// Whether `db_id` is disposed: its tombstone `disposed/<db_id>`, read fresh.
    pub async fn disposed(&self, db_id: Uuid) -> Result<bool> {
        disposed(self.store.as_ref(), db_id).await
    }

    /// The newest root object of `db` in this domain's store: a root it cut, or the birth root it was created with.
    pub async fn newest_root(&self, db: Uuid) -> Result<Option<crate::ColdImage>> {
        crate::multi::roots::newest_object(self.store.as_ref(), db).await
    }

    /// The declared losses a lineage seeded with `seeds` crosses, by [`loss_links`].
    #[cfg(test)]
    pub(crate) async fn loss_links(&self, seeds: impl IntoIterator<Item = Uuid>) -> Result<LossLinks> {
        loss_links(self.store.as_ref(), seeds).await
    }

    /// A declared-loss successor can wake only once `lost_end`, the `End` of the database it succeeds
    /// ([`crate::ColdRoot::lost`]) as the caller read and checked it (`checked_head`), names `database` as the successor
    /// it was lost to.
    pub fn admits_cold_root(&self, database: Uuid, root: &crate::ColdRoot, lost_end: Option<Uuid>) -> bool {
        root.lost().is_none() || lost_end == Some(database)
    }

    /// Serves the domain's workers' side of the job protocol (`rtdb_maintenance::jobs`) on `listener` until `cancel`.
    /// `tls` requires and verifies each peer's certificate; every connection is a writer of this domain's databases.
    pub async fn serve_jobs(
        &self, listener: TcpListener, tls: Arc<rustls::ServerConfig>, cancel: CancellationToken,
    ) -> Result<()> {
        let acceptor = tokio_rustls::TlsAcceptor::from(tls);
        let worker = DomainJobs(self);
        let mut connections = futures::stream::FuturesUnordered::new();
        loop {
            tokio::select! {
                () = cancel.cancelled() => return Ok(()),
                Some(()) = futures::StreamExt::next(&mut connections), if !connections.is_empty() => {}
                accepted = listener.accept() => match accepted {
                    Ok((stream, peer)) => {
                        let (acceptor, worker, cancel) = (acceptor.clone(), &worker, &cancel);
                        connections.push(async move {
                            let served = match acceptor.accept(stream).await {
                                Ok(mut stream) => rtdb_maintenance::jobs::serve_connection(&mut stream, worker, cancel).await,
                                Err(error) => Err(rtdb_types::Anomaly::incorrect("rtdb.jobs/handshake", error.to_string())),
                            };
                            if let Err(error) = served {
                                tracing::warn!(%peer, code = %error.code, "A job connection ended in error");
                            }
                        });
                    }
                    Err(error) => tracing::warn!(%error, "A job connection could not be accepted"),
                },
            }
        }
    }
}

/// Passive: the domain's collection, disposal and erase passes (the erasure band), over its storage.
/// Each pass recomputes from what the store holds, so it keeps nothing between calls but the domain it runs over.
#[derive(Clone)]
pub struct Collector {
    storage: DomainStorage,
}

impl DomainStorage {
    /// Asks the domain's [`Collection`] to collect `db`.
    pub(crate) async fn collect(&self, db: Uuid) -> Result<()> {
        self.collection.collect(self, db).await
    }

    /// Asks the domain's [`Collection`] to run the erase jobs `issuer`'s erase ledger owes.
    pub(crate) async fn run_erasures(&self, issuer: Uuid) -> Result<()> {
        self.collection.run_erasures(self, issuer).await
    }

    /// Asks the domain's [`Collection`] to execute the custody key destroys `db`'s fork family owes; returns the groups of
    /// those whose key `db` created.
    pub(crate) async fn discharge_custody_destroys(&self, db: Uuid) -> Result<Vec<[u8; 16]>> {
        self.collection.discharge_custody_destroys(self, db).await
    }
}

/// The erasure band's [`Collection`]: each ask runs its pass on a [`Collector`] over the asking domain.
pub struct ByReachability;

#[async_trait::async_trait]
impl Collection for ByReachability {
    async fn collect(&self, storage: &DomainStorage, db: Uuid) -> Result<()> {
        Collector::over(storage).collect_db(db).await.map(drop)
    }

    async fn run_erasures(&self, storage: &DomainStorage, issuer: Uuid) -> Result<()> {
        Collector::over(storage).run_erasures(issuer).await.map(drop)
    }

    async fn discharge_custody_destroys(&self, storage: &DomainStorage, db: Uuid) -> Result<Vec<[u8; 16]>> {
        let discharged = Collector::over(storage).discharge_custody_destroys(db).await?;
        Ok(discharged.into_iter().filter(|owed| owed.origin == db).map(|owed| owed.group).collect())
    }
}

impl Collector {
    /// The collection, disposal and erase passes over `storage`'s domain.
    pub fn over(storage: &DomainStorage) -> Self {
        Self { storage: storage.clone() }
    }

    /// Marks `db_id` disposed, records everything its roots reached as retired, and runs its first disposal pass;
    /// repeatable. The caller ends the log.
    /// `db_id`'s own roots are deregistered at once. A live fork child's pin, which `db_id`'s writer registered with its
    /// roots, keeps every page of `db_id` the child can name: a pin whose child is neither disposed nor registered stays
    /// registered, and the disposal pass deregisters it once the child is either. What a pass cannot delete yet, the
    /// `dispose` item's later passes do (`collect_disposed`).
    pub async fn dispose(&self, db_id: Uuid) -> Result<()> {
        let store = self.storage.store.as_ref();
        tombstone(db_id)?.write(store, bytes::Bytes::new()).await?;
        self.seal_disposal(db_id).await?;
        self.collect_disposed(db_id).await?;
        Ok(())
    }

    /// Executes every custody key destroy `db_id`'s fork family owes whose revocation its origin's masking mark names:
    /// destroys each key in the key home, drops this node's plaintext of its group, then deletes its record. One whose
    /// revocation the mark does not name yet stays owed. Returns the destroys it executed.
    /// A database with no birth record left, or never one, belongs to no family that could owe one.
    pub(crate) async fn discharge_custody_destroys(&self, db_id: Uuid) -> Result<Vec<custody_due::OwedDestroy>> {
        match lineage_secrets::lineage_of(self.storage.store.as_ref(), db_id).await {
            Ok(lineage) => self.discharge_family_destroys(lineage).await,
            Err(error) if error.code == "rtdb/lineage-unresolved" => Ok(Vec::new()),
            Err(error) => Err(error),
        }
    }

    async fn discharge_family_destroys(&self, lineage: Uuid) -> Result<Vec<custody_due::OwedDestroy>> {
        let store = self.storage.store.as_ref();
        let mut masked = std::collections::BTreeMap::<Uuid, erase_ledger::MaskedThrough>::new();
        let mut discharged = Vec::new();
        for owed in custody_due::owed(store, lineage).await? {
            let origin = owed.destroy.origin;
            let through = match masked.get(&origin) {
                Some(through) => *through,
                None => *masked.entry(origin).or_insert(
                    erase_ledger::MaskedThrough::of(self.storage.masking_marks.as_ref(), store, self.storage.domain.as_str(), origin).await?),
            };
            if !through.covers(origin, owed.revocation) { continue; }
            self.storage.families.destroy_custody(&owed, &through).await?;
            self.storage.units.forget_custody(origin.into_bytes(), owed.destroy.group);
            custody_due::discharged(store, owed.destroy).await?;
            discharged.push(owed.destroy);
        }
        Ok(discharged)
    }
}

/// Each declared loss as `(lost, successor)`. A database may have several: a declaration Logkeeper refused leaves a
/// successor that never wakes beside the one a later declaration made.
pub(crate) type LossLinks = std::collections::BTreeSet<(Uuid, Uuid)>;

/// The declared losses along a lineage: for each of `seeds`, and each successor found transitively, the fork children
/// its lineage manifest lists whose own manifest records them born of it as `DeclaredLoss`. Both manifests are written
/// before the successor exists and both name it, so no other object can place a database in a lineage through a loss,
/// and both stay for as long as the successor does.
/// A loss's successor is a fork of the lost database id, so the predecessor of any database in a chain is already one
/// of the chain's ancestors: seeding with a database and its ancestors finds every loss its chain crosses.
pub(crate) async fn loss_links(store: &dyn ObjectStore, seeds: impl IntoIterator<Item = Uuid>) -> Result<LossLinks> {
    let mut links = LossLinks::new();
    let mut seen = std::collections::BTreeSet::new();
    let mut pending: Vec<Uuid> = seeds.into_iter().collect();
    while let Some(from) = pending.pop() {
        if !seen.insert(from) { continue; }
        let lost = lineage::Parent { database: from, birth: lineage::Birth::DeclaredLoss };
        for child in lineage::lineage(store, from).await?.children {
            if lineage::lineage(store, child).await?.born_of == Some(lost) {
                links.insert((from, child));
                pending.push(child);
            }
        }
    }
    Ok(links)
}

fn tombstone(db_id: Uuid) -> Result<Passthrough> {
    Ok(Passthrough::tombstone(db_id)?)
}

pub(crate) async fn disposed(store: &dyn ObjectStore, db_id: Uuid) -> Result<bool> {
    match store.get_fresh(tombstone(db_id)?.key()).await {
        Ok(_) => Ok(true),
        Err(rtdb_storage::Error::MissingObject(_)) => Ok(false),
        Err(error) => Err(error.into()),
    }
}
