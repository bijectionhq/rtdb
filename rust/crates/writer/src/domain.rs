//! One storage domain's objects and keys, and the databases opened over them (SPEC §5.7–§5.9).
//!
//! The store a `DomainStorage` is given is rooted at `data/<domain>/`. Every object key under it already names the
//! database id that wrote it, so a fork child reads its parent's objects in place.

use rtdb_storage::ObjectRead;
use std::{sync::Arc, time::Duration};

use rtdb_crypt::{KeyService, database_keys::DatabaseKeys};
use rtdb_directory::Registers;
use rtdb_storage::{read_tiers::ReadTiers, cache::BufferPool, sealing::{Passthrough, keyrings::{LeaseClock, UnitKeyrings}, unit_store::UnitStore}};
use rtdb_storage::{ObjectKey, ObjectStore};
use rtdb_types::{Anomaly, Result, Timestamp};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use rtdb_log::db_log::DbLog;

use crate::{MultiDatabase, MultiOptions};
use rtdb_index::catalog::roots::FollowedSuccessors;
use rtdb_crypt::lineage_secrets::{self, KeyHomeLineageSecrets};
use rtdb_index::catalog::Successors;

pub mod custody_due;
mod dispatch;
pub mod erase_ledger;
pub mod erase_predicate;
mod jobs;
pub mod lineage;
pub mod root_registry;
pub mod receipt_seals;
pub mod tags;
pub(crate) use tags::WriterUploadTag;
use rtdb_storage::versioned;

pub use lineage::{ChildBirth, MAX_FORK_FANOUT, child_birth};
pub(crate) use lineage::{Birth, close_edge, lineage as lineage_manifest, open_edge, record_child, root_edge};
#[cfg(test)]
pub(crate) use lineage::{edge_key, edges as fork_edges};
pub(crate) use root_registry::{RegisteredPin, has_registered_root, register_roots, registered_root};
pub use root_registry::{named_roots, registered_epoch};
#[cfg(test)]
pub(crate) use root_registry::{RegisteredRoot, forget_roots};
pub(crate) use jobs::DomainJobs;
pub use dispatch::{JobDispatcher, JobPacing, WorkerDirectory};

pub use rtdb_crypt::StorageDomain as DomainId;

/// What every database of the domain shares. Each field is the deployment's choice, so none defaults.
#[derive(Clone)]
pub struct DomainOptions {
    /// Each database's `MultiOptions::drift_micros`: an ordering hint for the Store ordering clock only.
    /// Visibility, expiry, deletion and admission take keeper-witnessed time (`Log::witness`), never this bound.
    pub drift_micros: i64,
    pub limits: rtdb_index_catalog::Limits,
    pub fold_meta_limits: rtdb_index_meta::FoldMetaLimits,
    pub flush_max_age: Duration,
    pub cache_bytes: u64,
    pub memory: Arc<rtdb_types::MemoryBudget>,
    /// The bytes of the buffer pool every database of the domain reads its units through.
    pub buffer_bytes: usize,
    pub clock: Arc<dyn Fn() -> Timestamp + Send + Sync>,
    pub runtime_clock: &'static dyn rtdb_types::HostClock,
    /// How long a control plane waits before another pass over a disposal still in progress.
    pub disposal_pace: Duration,
    /// The derived artefacts the domain's jobs build, one builder per database.
    pub artefact_kinds: Vec<Arc<dyn rtdb_index::artefact::ArtefactKind>>,
    pub search_audit: Arc<dyn rtdb_index_io::SearchAudit>,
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
    pub adapter_erasure: Arc<dyn AdapterErasure>,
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
    quarantine_registers: Option<Registers>,
    /// The clock this node's keyrings are leased on, which bounds how long it holds an ancestor's masking mark.
    lease_clock: Arc<dyn LeaseClock>,
    format_gate: Option<Arc<dyn crate::FormatGate>>,
    /// Replaces each database's keeper-witnessed interval as the time timed and funded writes are decided on.
    time_witnesses: Option<Arc<dyn rtdb_log::WitnessSource>>,
    /// The keepers' time collection judges pin expiry on, from a witness round of the node's own; `time_witnesses`
    /// judges it where this is not given.
    collection_witnesses: Option<Arc<dyn rtdb_log::WitnessSource>>,
    /// The domain's root objects, read from its store and remembered as fork children open, for Logkeeper's `RootFetch`.
    parent_roots: Arc<rtdb_index::parent_roots::ParentRoots>,
    collection: Arc<dyn Collection>,
}

/// Orders an adapter erase on the database's writer.
#[async_trait::async_trait]
pub trait AdapterErasure: Send + Sync {
    async fn erase(&self, database: &mut crate::MultiDatabase, request: rtdb_tx::adapter::EraseRows) -> Result<rtdb_tx::adapter::ErasedRows>;
}

/// The domain's collection and erase passes, as its writers ask for them.
#[async_trait::async_trait]
pub trait Collection: Send + Sync {
    async fn dispose(&self, storage: &DomainStorage, ended: rtdb_directory::log_ended::LogEnded) -> Result<()>;

    /// Deletes what `db`'s roots retired that nothing current in its lineage still reaches.
    async fn collect(&self, storage: &DomainStorage, log: &rtdb_log::DatabaseLog) -> Result<()>;

    /// Runs the erase jobs `issuer`'s erase ledger owes.
    async fn run_erasures(&self, storage: &DomainStorage, issuer: Uuid) -> Result<()>;

    /// Executes every custody key destroy `db`'s fork family owes, and returns the groups of those whose key `db` created.
    async fn discharge_custody_destroys(&self, storage: &DomainStorage, db: Uuid) -> Result<Vec<[u8; 16]>>;

    /// The successors the erase jobs recorded that `database`'s heads read its files through, whichever fold metadata
    /// they are at.
    fn followed_successors(&self, store: Arc<dyn ObjectStore>, units: UnitStore, database: Uuid) -> Arc<dyn FollowedSuccessors>;

    /// The successors `database` follows through `chain`, its lineage chain through losses as already resolved.
    fn successors_through(&self, store: Arc<dyn ObjectStore>, units: UnitStore, database: Uuid, chain: &[Uuid]) -> Arc<dyn Successors>;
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
        let parent_roots = Arc::new(rtdb_index::parent_roots::ParentRoots::cached());
        parent_roots.read_objects(Arc::clone(&store));
        Ok(Self {
            domain, store, keys, options, families, units, buffers, obligation_sink: None, masking_marks: None, lease_clock, format_gate: None,
            quarantine_registers: None, time_witnesses: None, collection_witnesses: None, parent_roots, collection,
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

    pub(crate) fn masking_marks(&self) -> Option<erase_ledger::MaskingMarks> {
        self.masking_marks.clone()
    }

    pub fn with_quarantine_registers(self, registers: Registers) -> Self {
        Self { quarantine_registers: Some(registers), ..self }
    }

    pub(crate) fn quarantine_registers(&self) -> Option<&Registers> {
        self.quarantine_registers.as_ref()
    }

    pub async fn require_clear_quarantine(&self, log: &rtdb_log::DatabaseLog) -> Result<()> {
        if let Some(registers) = self.quarantine_registers() {
            registers.quarantines().require_clear(
                &rtdb_directory::Cell::new(log.db.cell.as_str()), rtdb_directory::Db(log.database()),
            ).await?;
        }
        Ok(())
    }

    /// The same domain, whose writers raise a log's format floor only once `gate` admits it.
    pub fn with_format_gate(self, gate: Arc<dyn crate::FormatGate>) -> Self {
        Self { format_gate: Some(gate), ..self }
    }

    /// The same domain, remembering fork parents' roots in `roots`, which a node shares with the `RootFetch` it
    /// verifies history proofs with, and which reads root objects from this domain's store from now on.
    pub fn with_parent_roots(self, roots: Arc<rtdb_index::parent_roots::ParentRoots>) -> Self {
        roots.read_objects(Arc::clone(&self.store));
        Self { parent_roots: roots, ..self }
    }

    /// The domain's roots, as Logkeeper's `RootFetch` reads them: from the domain's store, and those its databases
    /// remembered.
    pub fn parent_roots(&self) -> Arc<rtdb_index::parent_roots::ParentRoots> {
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


    pub fn domain_name(&self) -> &str {
        self.domain.as_str()
    }

    pub fn store(&self) -> &Arc<dyn ObjectStore> {
        &self.store
    }

    pub fn units(&self) -> &UnitStore {
        &self.units
    }

    pub fn options(&self) -> &DomainOptions {
        &self.options
    }

    pub fn collection_clock(&self) -> Option<&Arc<dyn rtdb_log::WitnessSource>> {
        self.collection_witnesses.as_ref().or(self.time_witnesses.as_ref())
    }

    pub fn collection_masking_marks(&self) -> Option<&erase_ledger::MaskingMarks> {
        self.masking_marks.as_ref()
    }

    /// The key every iid of `db_id` is derived under, from its lineage secret.
    pub async fn lineage_keys(&self, db_id: Uuid) -> Result<rtdb_types::LineageKeys> {
        rtdb_types::LineageKeys::of(&*self.options.lineage_secrets.of(*db_id.as_bytes())).await
    }

    /// The key `db_id`'s catalog top pages are named under, from its lineage secret.
    pub async fn object_names(&self, db_id: Uuid) -> Result<rtdb_types::ObjectNameKey> {
        Ok(rtdb_types::LineageKeys::of(&*self.options.lineage_secrets.of(*db_id.as_bytes())).await?.object_names().clone())
    }

    pub fn families(&self) -> &KeyHomeLineageSecrets { &self.families }

    /// Destroys the key `owed` names, for every member of its family, once `masked` shows its origin's masking mark
    /// names the revocation that owes it; refuses before that, since a reader meeting the missing key would find nothing
    /// explaining it. Repeatable.
    pub async fn destroy_custody(&self, owed: &custody_due::Owed, masked: &erase_ledger::MaskedThrough) -> Result<()> {
        let destroy = owed.destroy;
        if !masked.covers(destroy.origin, owed.revocation) {
            return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb/custody-destroy-unmasked", format!(
                "The revocation at {} by {} is not yet named by its masking mark; its key's destroy waits", owed.revocation, destroy.origin)));
        }
        self.families.revoke_custody(destroy.lineage, destroy.origin, destroy.group).await
    }

    async fn open(&self, db_id: Uuid) -> Result<MultiDatabase> {
        let founder = lineage_secrets::lineage_of(self.store.as_ref(), db_id).await?;
        let options = MultiOptions {
            database: db_id,
            runtime_clock: self.options.runtime_clock,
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
            token_key_service: DatabaseKeys::new(Arc::clone(&self.keys), db_id, rtdb_index::catalog::roots::database_id(db_id)),
            custody_keys: self.families.custody_keys(db_id),
            erase_backlog: self.options.erase_backlog,
            erase_ledger_bytes: self.options.erase_ledger_bytes,
            adapter_receipt_retention: self.options.adapter_receipt_retention,
            erase_inflight: self.options.erase_inflight,
        };
        let db_log = DbLog::new(db_id);
        MultiDatabase::open(options, db_log, Arc::clone(&self.options.clock))
    }

    /// A database of `db_id` that writes once [`crate::SeatLifecycle::open_writer`] installs it on a `Hot` head this node's CAS
    /// won: the head's version is its fencing token, and the writer capability in `Won` is the only way it appends.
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

    /// Opens a database for reads from the supplied head, with an optional retained root for replay.
    pub async fn reader_at_head(
        &self, log: rtdb_log::DatabaseLog, head: logkeeper_contract::Versioned<logkeeper_contract::Head>,
        root_store: &dyn ObjectStore, opening: Option<rtdb_index::placed_roots::ColdRoot>,
    ) -> Result<MultiDatabase> {
        rtdb_log::checked_head(&log, &head.value)?;
        let mut database = self.reader_database(log.database()).await?;
        database.seat_lifecycle().open_reader(log, head, root_store, opening).await?;
        Ok(database)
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

    /// Whether `db_id` is disposed: a tombstone under `disposed/<db_id>`, read fresh.
    pub async fn disposed(&self, db_id: Uuid) -> Result<bool> {
        disposed(self.store.as_ref(), db_id).await
    }

    /// The newest root object of `db` in this domain's store: a root it cut, or the birth root it was created with.
    pub async fn newest_root(&self, db: Uuid) -> Result<Option<rtdb_index::placed_roots::ColdImage>> {
        rtdb_index::placed_roots::newest_object(self.store.as_ref(), db).await
    }

    /// The declared losses a lineage seeded with `seeds` crosses, by [`loss_links`].
    #[cfg(test)]
    pub(crate) async fn loss_links(&self, seeds: impl IntoIterator<Item = Uuid>) -> Result<LossLinks> {
        loss_links(self.store.as_ref(), seeds).await
    }

    /// A declared-loss successor can wake only once the checked `End` of the database it succeeds
    /// ([`rtdb_index::placed_roots::ColdRoot::lost`]) names `database` as its successor.
    pub fn admits_cold_root(&self, database: Uuid, root: &rtdb_index::placed_roots::ColdRoot, lost_end: Option<Uuid>) -> bool {
        root.lost().is_none() || lost_end == Some(database)
    }

    pub fn job_builder(&self) -> impl rtdb_maintenance::jobs::JobBuilder + '_ {
        DomainJobs(self)
    }

    /// Serves the domain's workers' side of the job protocol (`rtdb_maintenance::jobs`) on `listener` until `cancel`.
    /// `tls` requires and verifies each peer's certificate; every connection is a writer of this domain's databases.
    pub async fn serve_jobs(
        &self, listener: TcpListener, tls: Arc<rustls::ServerConfig>, cancel: CancellationToken,
    ) -> Result<()> {
        let acceptor = tokio_rustls::TlsAcceptor::from(tls);
        let worker = self.job_builder();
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

impl DomainStorage {
    pub async fn dispose(&self, ended: rtdb_directory::log_ended::LogEnded) -> Result<()> {
        self.collection.dispose(self, ended).await
    }

    /// Asks the domain's [`Collection`] to collect the database of `log`.
    pub(crate) async fn collect(&self, log: &rtdb_log::DatabaseLog) -> Result<()> {
        self.collection.collect(self, log).await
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

    /// Asks the domain's [`Collection`] for the successors `database`'s heads read its files through.
    pub(crate) fn followed_successors(&self, store: Arc<dyn ObjectStore>, units: UnitStore, database: Uuid) -> Arc<dyn FollowedSuccessors> {
        self.collection.followed_successors(store, units, database)
    }
}

/// Each declared loss as `(lost, successor)`. A database may have several: a declaration Logkeeper refused leaves a
/// successor that never wakes beside the one a later declaration made.
pub type LossLinks = std::collections::BTreeSet<(Uuid, Uuid)>;

/// The declared losses along a lineage: for each of `seeds`, and each successor found transitively, the fork children
/// its lineage manifest lists whose own manifest records them born of it as `DeclaredLoss`. Both manifests are written
/// before the successor exists and both name it, so no other object can place a database in a lineage through a loss,
/// and both stay for as long as the successor does.
/// A loss's successor is a fork of the lost database id, so the predecessor of any database in a chain is already one
/// of the chain's ancestors: seeding with a database and its ancestors finds every loss its chain crosses.
pub async fn loss_links(store: &dyn ObjectStore, seeds: impl IntoIterator<Item = Uuid>) -> Result<LossLinks> {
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

#[derive(Debug)]
pub struct DisposalTombstone {
    key: ObjectKey,
    parent: Option<Uuid>,
}

impl DisposalTombstone {
    pub fn parent(&self) -> Option<Uuid> { self.parent }

    pub async fn write(store: &dyn ObjectStore, db: Uuid, parent: Option<Uuid>) -> Result<()> {
        let version = Passthrough::tombstone(db, Uuid::new_v4())?;
        store.write(version.key(), bytes::Bytes::copy_from_slice(parent.unwrap_or(db).as_bytes()), rtdb_storage::Precondition::Absent).await?;
        Ok(())
    }

    pub async fn read(store: &dyn ObjectStore, db: Uuid) -> Result<Vec<Self>> {
        let prefix = ObjectKey::new(format!("disposed/{}", db.simple()))?;
        let mut observed = Vec::new();
        for object in store.list(Some(&prefix)).await? {
            let version = object.key.as_str().strip_prefix(prefix.as_str()).and_then(|tail| tail.strip_prefix('/'));
            if version.and_then(|id| Uuid::parse_str(id).ok()).is_none() {
                return Err(Anomaly::unsupported("rtdb/disposal-tombstone-format", "A disposal tombstone has no version"));
            }
            match store.read_object(&object.key, ObjectRead::Fresh).await {
                Ok(bytes) => {
                    let parent = Uuid::from_slice(&bytes).map_err(|_| Anomaly::fault(
                        "rtdb/disposal-tombstone", "A disposal tombstone has a malformed parent id"))?;
                    observed.push(Self { key: object.key, parent: (parent != db).then_some(parent) });
                }
                Err(rtdb_storage::Error::MissingObject(_)) => {}
                Err(error) => return Err(error.into()),
            }
        }
        Ok(observed)
    }

    // The publication's unique key is the version precondition. A later write uses a different key.
    pub async fn delete(self, store: &dyn ObjectStore) -> Result<()> {
        versioned::delete_missing_ok(store, &self.key).await
    }
}

/// Records that a lost database's newest root object no longer counts as a current root of its lineage.
pub fn loss_released(db_id: Uuid) -> Result<Passthrough> {
    Ok(Passthrough::collection(&format!("loss-released/{}", db_id.simple()))?)
}

pub async fn released(store: &dyn ObjectStore, db_id: Uuid) -> Result<bool> {
    match store.read_object(loss_released(db_id)?.key(), ObjectRead::Fresh).await {
        Ok(_) => Ok(true),
        Err(rtdb_storage::Error::MissingObject(_)) => Ok(false),
        Err(error) => Err(error.into()),
    }
}

pub async fn disposed(store: &dyn ObjectStore, db_id: Uuid) -> Result<bool> {
    Ok(!DisposalTombstone::read(store, db_id).await?.is_empty())
}

/// Deletes the tombstone of the disposed `child`, which has left `parent`'s children, once no registry of `parent` pins
/// it: nothing reads it any more, and its `End` head answers every later claim of its id.
/// A tombstone a pin still needs stays, and the release of that pin, by the parent's writer or by the parent's own
/// disposal, comes back for it.
pub async fn forget_left_child(store: &dyn ObjectStore, parent: Uuid, child: Uuid) -> Result<()> {
    let observed = DisposalTombstone::read(store, child).await?;
    if observed.is_empty() || lineage::lineage(store, parent).await?.children.contains(&child)
        || lineage::exists(store, child).await? || lineage_secrets::has_birth(store, child).await?
    {
        return Ok(());
    }
    let pinned = child_is_pinned(store, parent, child).await?;
    if pinned { return Ok(()); }
    let observed = observed.into_iter().filter(|tombstone| tombstone.parent == Some(parent)).collect();
    forget_tombstones(store, child, observed).await
}

async fn child_is_pinned(store: &dyn ObjectStore, parent: Uuid, child: Uuid) -> Result<bool> {
    Ok(root_registry::read_registry(store, parent).await?
        .is_some_and(|registry| registry.pins.iter().any(|pin| pin.child == child)))
}

/// Removes the observed tombstones after clearing any loss release marker.
pub async fn forget_tombstones(store: &dyn ObjectStore, db: Uuid, observed: Vec<DisposalTombstone>) -> Result<()> {
    if observed.is_empty() { return Ok(()); }
    if released(store, db).await? {
        versioned::delete_missing_ok(store, loss_released(db)?.key()).await?;
    }
    for tombstone in observed {
        tombstone.delete(store).await?;
    }
    Ok(())
}
