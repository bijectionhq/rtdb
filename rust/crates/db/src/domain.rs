//! One storage domain's objects and keys, and the residences opened over them (SPEC §5.7–§5.9).
//!
//! The store a `DomainStorage` is given is rooted at `data/<domain>/`. Every object key under it already names the
//! incarnation that wrote it, so a fork child reads its parent's objects in place.

use std::{sync::Arc, time::Duration};

use rtdb_crypt::KeyService;
use rtdb_storage::{read_tiers::ReadTiers, cache::BufferPool, sealing::{keyrings::UnitKeyrings, unit_store::UnitStore}};
use rtdb_store::{DatabaseKeys, ObjectKey, ObjectStore};
use rtdb_types::{Result, Timestamp};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::{MultiDatabase, MultiOptions, journal::Stream};

mod collection;
mod dispatch;
pub(crate) mod erase_ledger;
mod erasure;
mod jobs;
mod lineage;
mod lineage_secrets;
mod unrooted;
pub(crate) mod tags;
pub(crate) use tags::TenureTag;
mod versioned;

pub use collection::{Audit, Collected, DisposalProgress, MAX_FORK_FANOUT};
pub use erasure::{EraseAudit, EraseOutcome};
pub(crate) use erasure::LineageSuccessors;
pub use lineage::ForkEdges;
pub use lineage::ForkEdge;
pub use lineage_secrets::KeyHomeLineageSecrets;
pub(crate) use lineage_secrets::record_birth;
pub(crate) use lineage::{close_edge, edges as fork_edges, open_edge, record_child, root_edge};
pub(crate) use unrooted::{record as record_unrooted, settle as settle_unrooted};
pub(crate) use collection::{RegisteredPin, RegisteredRoot, has_registered_root, named_roots, registered_tenure, record_retirement, register_roots, registered_root, Retirement, unregister_roots};
#[cfg(test)]
pub(crate) use collection::forget_roots;
pub(crate) use jobs::DomainJobs;
pub use dispatch::{JobDispatcher, WorkerDirectory};

pub use rtdb_crypt::StorageDomain as DomainId;

/// What every residence of the domain shares. Each field is the deployment's choice, so none defaults.
#[derive(Clone)]
pub struct DomainOptions {
    pub drift_micros: i64,
    pub limits: rtdb_index::catalog::pressure::Limits,
    pub fold_meta_limits: rtdb_index::fold_meta::FoldMetaLimits,
    pub flush_max_age: Duration,
    pub cache_bytes: u64,
    pub memory: Arc<rtdb_types::MemoryBudget>,
    /// The bytes of the buffer pool every residence of the domain reads its units through.
    pub buffer_bytes: usize,
    pub clock: Arc<dyn Fn() -> Timestamp + Send + Sync>,
    /// How long a control plane waits before another pass over a disposal still in progress.
    pub disposal_pace: Duration,
    /// The derived artefacts the domain's jobs build, one builder per database.
    pub artefact_kinds: Vec<Arc<dyn rtdb_maintenance::ArtefactKind>>,
    /// The node's or worker's disk cache, which the domain's units are read through as stored, and through which the
    /// zone's peers it consults; `None` reads every object from the provider.
    pub read_cache: Option<Arc<rtdb_storage::disk_cache::DiskCache>>,
    /// The node's plaintext cache (DEC-E6), which the domain's units are kept in once opened; `None` opens every read.
    pub plaintext_cache: Option<Arc<rtdb_storage::sealing::plaintext_cache::PlaintextCache>>,
    /// The lineage secret of each database the domain opens, from its key home. A fork child is asked by its own id
    /// and answers with its parent's lineage secret, so that it shares its parent's iids.
    pub lineage_secrets: Arc<dyn rtdb_types::LineageSecrets>,
    /// The keepers' epoch keys every database of the domain seals its log records under.
    pub journal_keys: Arc<dyn crate::JournalKeys>,
    /// Each database's `MultiOptions::erase_backlog`; [`crate::DEFAULT_ERASE_BACKLOG`] unless a deployment names one.
    pub erase_backlog: usize,
    /// Each database's `MultiOptions::erase_ledger_bytes`, and the bound on what one job reads of a chain's ledgers;
    /// [`crate::DEFAULT_ERASE_LEDGER_BYTES`] unless a deployment names one.
    pub erase_ledger_bytes: u64,
    /// Each database's `MultiOptions::adapter_receipt_retention`; [`crate::DEFAULT_ADAPTER_RECEIPT_RETENTION`] unless a
    /// deployment names one.
    pub adapter_receipt_retention: Duration,
}

/// Passive: the domain's collaborators, shared by every residence it opens.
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
    format_gate: Option<Arc<dyn crate::FormatGate>>,
    /// Replaces each database's keeper-witnessed interval as the time timed and funded writes are decided on.
    stamps: Option<Arc<dyn crate::StampSource>>,
}

impl DomainStorage {
    /// `keys` holds the domain's token keys; `keyrings` holds the publication keyrings its units are sealed under, and the
    /// lineage keys its custody group keys are sealed under.
    pub fn new(
        domain: DomainId, store: Arc<dyn ObjectStore>, keys: Arc<dyn KeyService>, keyrings: Arc<UnitKeyrings>, options: DomainOptions,
    ) -> Result<Self> {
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
        Ok(Self {
            domain, store, keys, options, families, units, buffers, obligation_sink: None, format_gate: None,
            stamps: None,
        })
    }

    /// Decides timed and funded writes on `stamps` in place of each database's keeper-witnessed interval: for a
    /// simulation that drives time itself.
    pub fn with_stamps(self, stamps: Arc<dyn crate::StampSource>) -> Self {
        Self { stamps: Some(stamps), ..self }
    }


    /// The same domain, whose holders arm `sink` with their obligations before acknowledging a commit that changes them.
    pub fn with_obligation_sink(self, sink: Arc<dyn crate::ObligationSink>) -> Self {
        Self { obligation_sink: Some(sink), ..self }
    }

    /// The same domain, whose writers raise a log's format floor only once `gate` admits it.
    pub fn with_format_gate(self, gate: Arc<dyn crate::FormatGate>) -> Self {
        Self { format_gate: Some(gate), ..self }
    }

    /// The buffer pool every residence of the domain reads its objects through.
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


    /// The key every iid of `inc` is derived under, from its lineage secret.
    pub(crate) async fn lineage_keys(&self, inc: Uuid) -> Result<rtdb_types::LineageKeys> {
        rtdb_types::LineageKeys::of(&*self.options.lineage_secrets.of(*inc.as_bytes())).await
    }

    /// The key `inc`'s catalog top pages are named under, from its lineage secret.
    pub(crate) async fn object_names(&self, inc: Uuid) -> Result<rtdb_types::ObjectNameKey> {
        collection::object_names(&*self.options.lineage_secrets, inc).await
    }

    /// The secrets each database's lineage keys derive from.
    pub(crate) fn lineage_secrets(&self) -> &dyn rtdb_types::LineageSecrets { &*self.options.lineage_secrets }

    #[cfg(test)]
    pub(crate) fn families(&self) -> &KeyHomeLineageSecrets { &self.families }

    async fn open(&self, inc: Uuid) -> Result<MultiDatabase> {
        let options = MultiOptions {
            database: inc,
            stream: rtdb_stream_journal::StreamId(rtdb_lineage::Inc(inc).stream()),
            drift_micros: self.options.drift_micros,
            limits: self.options.limits,
            fold_meta_limits: self.options.fold_meta_limits,
            flush_max_age: self.options.flush_max_age,
            cache_bytes: self.options.cache_bytes,
            memory: Arc::clone(&self.options.memory),
            buffers: Arc::clone(&self.buffers),
            stamps: self.stamps.clone(),
            units: self.units.clone(),
            domain: self.domain.as_str().to_owned(),
            obligation_sink: self.obligation_sink.clone(),
            format_gate: self.format_gate.clone(),
            domain_storage: self.clone(),
            lineage_keys: self.lineage_keys(inc).await?,
            token_key_service: DatabaseKeys::new(Arc::clone(&self.keys), inc, crate::head::incarnation(inc)),
            custody_keys: self.families.custody_keys(inc),
            erase_backlog: self.options.erase_backlog,
            erase_ledger_bytes: self.options.erase_ledger_bytes,
            adapter_receipt_retention: self.options.adapter_receipt_retention,
        };
        let stream = Stream::new(inc, options.stream, Arc::clone(&self.options.journal_keys));
        MultiDatabase::open(options, stream, Arc::clone(&self.store), Arc::clone(&self.options.clock))
    }

    /// A residence of `inc` that writes once [`MultiDatabase::open_writer`] installs it on a `Hot` head this node's CAS
    /// won: the head's version is its fencing token, and the `Log` in `Won` is the only log it appends to.
    pub async fn residence(&self, inc: Uuid) -> Result<MultiDatabase> {
        let database = self.open(inc).await?;
        database.create_keys().await?;
        Ok(database)
    }

    /// A reader of `inc` that never appends or creates keys, over what storage holds: it restores, forks and closes
    /// fork edges from `Cold` images, and has no segment to read from.
    pub async fn scratch(&self, inc: Uuid) -> Result<MultiDatabase> {
        self.open(inc).await
    }

    /// Marks `inc` disposed, records everything its roots reached as retired, and runs its first disposal pass;
    /// repeatable. The caller ends the log.
    /// `inc`'s own roots are deregistered at once. A live fork child's pin, which `inc`'s holder registered with its
    /// roots, keeps every page of `inc` the child can name: a pin whose child is neither disposed nor registered stays
    /// registered, and the disposal pass deregisters it once the child is either. What a pass cannot delete yet, the
    /// `dispose` item's later passes do (`collect_disposed`).
    pub async fn dispose(&self, inc: Uuid) -> Result<()> {
        let store = self.store.as_ref();
        store.put(&tombstone(inc)?, bytes::Bytes::new()).await?;
        self.seal_disposal(inc).await?;
        self.collect_disposed(inc).await?;
        Ok(())
    }

    /// Whether `inc` is disposed: its tombstone `disposed/<inc>`, read fresh.
    pub async fn disposed(&self, inc: Uuid) -> Result<bool> {
        disposed(self.store.as_ref(), inc).await
    }

    /// The newest root object of `db` in this domain's store: a root it cut, or the birth root it was created with.
    pub async fn newest_root(&self, db: Uuid) -> Result<Option<crate::ColdImage>> {
        crate::multi::roots::newest_cold(self.store.as_ref(), db).await?.map(|root| crate::ColdImage::of(&root)).transpose()
    }

    /// The successor `lost/<from>` names, once `from` has been declared lost.
    pub async fn lost_successor(&self, from: Uuid) -> Result<Option<Uuid>> {
        match self.store.get_fresh(&lost(from)?).await {
            Ok(bytes) => Uuid::from_slice(&bytes).map(Some)
                .map_err(|_| rtdb_types::Anomaly::fault("rtdb.multi/lost-successor", format!("The successor of {from} is malformed"))),
            Err(rtdb_storage::Error::MissingObject(_)) => Ok(None),
            Err(error) => Err(error.into()),
        }
    }

    /// Records that `from` was declared lost and succeeded by `successor`, a fork of it. Erasure then treats `from`'s
    /// descendants as `successor`'s: its erases reach the forks taken of `from` before the loss, and their copies count
    /// as its family's. Repeatable; a different successor for the same `from` is refused.
    pub async fn declare_lost(&self, from: Uuid, successor: Uuid) -> Result<()> {
        let store = self.store.as_ref();
        let key = lost(from)?;
        match store.get_fresh(&key).await {
            Ok(bytes) if bytes.as_ref() == successor.as_bytes() => Ok(()),
            Ok(_) => Err(rtdb_types::Anomaly::incorrect("rtdb.multi/lost-successor", format!("{from} already has another successor"))),
            Err(rtdb_storage::Error::MissingObject(_)) => Ok(store.put(&key, bytes::Bytes::copy_from_slice(successor.as_bytes())).await?),
            Err(error) => Err(error.into()),
        }
    }

    /// The declared losses a lineage seeded with `seeds` crosses, by [`lost_links`].
    pub(crate) async fn lost_links(&self, seeds: impl IntoIterator<Item = Uuid>) -> Result<std::collections::BTreeMap<Uuid, Uuid>> {
        lost_links(self.store.as_ref(), seeds).await
    }

    /// A declared-loss successor can wake only once the domain's loss record names it.
    pub async fn admits_cold_root(&self, database: Uuid, root: &crate::ColdRoot) -> Result<bool> {
        let crate::ColdRoot::Fork(fork) = root else { return Ok(true); };
        if fork.cut != crate::ForkCut::DeclaredLoss {
            return Ok(true);
        }
        let key = lost(fork.parent)?;
        match self.store.get_fresh_exact(&key, 16).await {
            Ok(bytes) => Ok(bytes.as_ref() == database.as_bytes()),
            Err(rtdb_storage::Error::MissingObject(_)) => Ok(false),
            Err(error) => Err(error.into()),
        }
    }

    /// Serves the domain's workers' side of the job protocol (`rtdb_maintenance::jobs`) on `listener` until `cancel`.
    /// `tls` requires and verifies each peer's certificate; every connection is a holder of this domain's databases.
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

const LOST: &str = "lost";

fn lost(inc: Uuid) -> Result<ObjectKey> {
    Ok(ObjectKey::new(format!("{LOST}/{}", inc.simple()))?)
}

/// The declared losses along a lineage: for each of `seeds`, and each successor a loss names transitively, the
/// successor `lost/<inc>` names, read one key at a time rather than by listing the domain's losses.
/// A loss's successor is a fork of the lost incarnation, so the predecessor of any database in a chain is already one
/// of the chain's ancestors: seeding with a database and its ancestors finds every loss its chain crosses.
pub(crate) async fn lost_links(store: &dyn ObjectStore, seeds: impl IntoIterator<Item = Uuid>) -> Result<std::collections::BTreeMap<Uuid, Uuid>> {
    let mut links = std::collections::BTreeMap::new();
    let mut seen = std::collections::BTreeSet::new();
    let mut pending: Vec<Uuid> = seeds.into_iter().collect();
    while let Some(from) = pending.pop() {
        if !seen.insert(from) { continue; }
        let successor = match store.get_fresh(&lost(from)?).await {
            Ok(bytes) => Uuid::from_slice(&bytes)
                .map_err(|_| rtdb_types::Anomaly::fault("rtdb.multi/lost-successor", format!("The successor of {from} is malformed")))?,
            Err(rtdb_storage::Error::MissingObject(_)) => continue,
            Err(error) => return Err(error.into()),
        };
        links.insert(from, successor);
        pending.push(successor);
    }
    Ok(links)
}

fn tombstone(inc: Uuid) -> Result<ObjectKey> {
    Ok(ObjectKey::new(format!("disposed/{}", inc.simple()))?)
}

pub(crate) async fn disposed(store: &dyn ObjectStore, inc: Uuid) -> Result<bool> {
    match store.get_fresh(&tombstone(inc)?).await {
        Ok(_) => Ok(true),
        Err(rtdb_storage::Error::MissingObject(_)) => Ok(false),
        Err(error) => Err(error.into()),
    }
}
