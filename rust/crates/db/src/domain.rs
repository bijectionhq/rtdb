//! One storage domain's objects and keys, and the residences opened over them (SPEC §5.7–§5.9).
//!
//! The store a `DomainStorage` is given is rooted at `data/<domain>/`. Every object key under it already names the
//! incarnation that wrote it, so a fork child reads its parent's objects in place.

use std::{sync::Arc, time::Duration};

use rtdb_crypt::KeyService;
use rtdb_storage::{read_tiers::ReadTiers, reclaim::key_ledger::KeyLedger, cache::BufferPool, sealing::{cipher::Cipher, unit_keys::UnitKeys, unit_store::UnitStore}};
use rtdb_store::{DatabaseKeys, ObjectKey, ObjectStore};
use rtdb_stream_journal::{Epoch, LogHandle};
use rtdb_types::{Result, Timestamp};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::{MultiDatabase, MultiOptions, journal::Stream};

mod collection;
mod dispatch;
mod grant_signature;
mod jobs;
mod ledger_key;
mod lineage;
mod unrooted;
pub(crate) mod tags;
pub(crate) use tags::TenureTag;
mod versioned;

pub use collection::{Collected, DisposalProgress};
pub use ledger_key::ledger_generation;
pub use lineage::ForkEdges;
pub use lineage::ForkEdge;
pub(crate) use lineage::{close_edge, edges as fork_edges, open_edge, root_edge};
pub(crate) use unrooted::{record as record_unrooted, settle as settle_unrooted};
pub use grant_signature::{check_grant, grant_anchored, grant_digest, issue as grant_issued};
pub(crate) use grant_signature::sign as sign_grant;
pub(crate) use collection::{condemn_copies, copies_owed, RegisteredPin, RegisteredRoot, custody_readers, generation_namers, has_registered_root, named_generations, notice_laggards, register_roots, registered_root, unregister_roots};
#[cfg(test)]
pub(crate) use collection::forget_roots;
pub(crate) use jobs::DomainJobs;
pub use dispatch::{JobDispatcher, WorkerDirectory};
use versioned::delete_missing_ok;

pub use rtdb_crypt::StorageDomain as DomainId;

/// How long a read uses a root it saw current before it leases the root. Until then a file collected from under it
/// restarts it on its database's newest root.
pub const UNLEASED_READ: Duration = Duration::from_secs(60);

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
    /// How long a holder waits before waking the same lagging fork descendant again.
    pub notice_cadence: Duration,
    /// How long past its retirement deadline a key generation stays before the holder condemns it.
    pub retired_generation_grace: Duration,
    /// The derived artefacts the domain's jobs build, one builder per database.
    pub artefact_kinds: Vec<Arc<dyn rtdb_maintenance::ArtefactKind>>,
    /// Told of each incarnation a holder's erasure deadline leaves unreadable; scratch readers and workers never destroy
    /// a generation, so they need none.
    pub erasure_observer: Option<Arc<dyn crate::ErasureObserver>>,
    /// The node's or worker's disk cache, which the domain's units are read through as stored, and through which the
    /// zone's peers it consults; `None` reads every object from the provider.
    pub read_cache: Option<Arc<rtdb_storage::disk_cache::DiskCache>>,
    /// The node's plaintext cache (DEC-E6), which the domain's units are kept in once opened; `None` opens every read.
    pub plaintext_cache: Option<Arc<rtdb_storage::sealing::plaintext_cache::PlaintextCache>>,
    /// The lineage secret of each database the domain opens, from its key home. A fork child is asked by its own id
    /// and answers with its parent's lineage secret, so that it shares its parent's iids.
    pub lineage_secrets: Arc<dyn rtdb_types::LineageSecrets>,
}

/// Passive: the key ledgers a residence writes. A holder grants and prunes in its database's and its key domain's;
/// a scratch reader only leases in its database's.
pub enum Ledgers {
    Holder(HolderLedgers),
    Scratch,
}

pub struct HolderLedgers {
    pub(crate) database: KeyLedger,
    pub(crate) domain: KeyLedger,
    pub(crate) grace: Duration,
    /// The node identity's key: it signs every grant the holder commits.
    pub(crate) signer: Arc<dyn rtdb_identity::Signer>,
}

/// Passive: the domain's collaborators, shared by every residence it opens.
#[derive(Clone)]
pub struct DomainStorage {
    domain: DomainId,
    store: Arc<dyn ObjectStore>,
    keys: Arc<dyn KeyService>,
    options: DomainOptions,
    ledger_key: Arc<tokio::sync::OnceCell<Arc<Cipher>>>,
    units: UnitStore,
    buffers: Arc<BufferPool>,
    waker: Option<Arc<dyn crate::DescendantWaker>>,
    obligation_sink: Option<Arc<dyn crate::ObligationSink>>,
    format_gate: Option<Arc<dyn crate::FormatGate>>,
    /// The time timed and funded writes are decided on: `clock` widened by `drift_micros` unless replaced.
    stamps: Arc<dyn crate::StampSource>,
}

impl DomainStorage {
    pub fn new(domain: DomainId, store: Arc<dyn ObjectStore>, keys: Arc<dyn KeyService>, options: DomainOptions) -> Result<Self> {
        // An unleased read keeps using a root it saw current for up to `UNLEASED_READ`, and nothing records that it
        // needs the root's key generation; a lost key, unlike a lost file, does not restart it.
        if options.retired_generation_grace < UNLEASED_READ {
            return Err(rtdb_types::Anomaly::incorrect("rtdb.multi/retired-generation-grace", format!(
                "retired_generation_grace must be at least the unleased read window, {UNLEASED_READ:?}")));
        }
        // The forced destroy comes that lead before the erasure deadline, and never before the retirement deadline.
        if options.retired_generation_grace < rtdb_index::fold_meta::ERASURE_DESTROY_LEAD {
            return Err(rtdb_types::Anomaly::incorrect("rtdb.multi/retired-generation-grace", format!(
                "retired_generation_grace must be at least {:?}: a unit-key lease and the destroy margin",
                rtdb_index::fold_meta::ERASURE_DESTROY_LEAD)));
        }
        let unit_keys = Arc::new(UnitKeys::new(Arc::clone(&store), Arc::clone(&keys), Arc::clone(&options.memory)));
        let units = UnitStore::new(Arc::clone(&store), unit_keys);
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
        let stamps = Arc::new(crate::signed_time::ClockStamps { clock: Arc::clone(&options.clock), drift_micros: options.drift_micros });
        Ok(Self {
            domain, store, keys, options, ledger_key: Arc::default(), units, buffers, waker: None, obligation_sink: None, format_gate: None,
            stamps,
        })
    }

    /// Decides timed and funded writes on `stamps` in place of this node's clock widened by its drift bound.
    pub fn with_stamps(self, stamps: Arc<dyn crate::StampSource>) -> Self {
        Self { stamps, ..self }
    }

    /// The same domain, whose holders ask `waker` to start a parked descendant that owes one of their erasure notices.
    pub fn with_waker(self, waker: Arc<dyn crate::DescendantWaker>) -> Self {
        Self { waker: Some(waker), ..self }
    }

    /// The same domain, whose holders arm `sink` with their obligations before acknowledging a commit that changes them.
    pub fn with_obligation_sink(self, sink: Arc<dyn crate::ObligationSink>) -> Self {
        Self { obligation_sink: Some(sink), ..self }
    }

    /// The same domain, whose writers raise a log's format floor only once `gate` admits it.
    pub fn with_format_gate(self, gate: Arc<dyn crate::FormatGate>) -> Self {
        Self { format_gate: Some(gate), ..self }
    }

    /// Whether `inc`'s newest registered root has yet to apply an erasure notice one of its ancestors wrote; the control
    /// plane checks this before parking a database it woke for its notices.
    pub async fn owes_notices(&self, inc: Uuid) -> Result<bool> {
        let cache = crate::multi::page_cache(self.options.cache_bytes, &self.options.memory);
        collection::owes_notices(&self.store, cache, self.domain.as_str(), inc).await
    }

    /// What `inc` owes while parked, folded from its newest root and journal tail by a scratch residence, as an orderly
    /// park at that head would have reported; for a database whose holder did not park.
    pub async fn obligations(&self, inc: Uuid, log: LogHandle) -> Result<crate::ObligationSet> {
        let mut database = self.scratch_on(inc, log).await?;
        database.open_from_root().await?;
        database.obligations().await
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


    /// The cipher the domain's key ledgers are sealed under, opened once per `DomainStorage`; only a writer
    /// residence's open creates it.
    async fn ledger_key(&self, opener: ledger_key::Opener) -> Result<Arc<Cipher>> {
        self.ledger_key.get_or_try_init(|| ledger_key::ledger_cipher(self.store.as_ref(), self.keys.as_ref(), &self.domain, opener))
            .await.cloned()
    }

    /// The key every iid of `inc` is derived under, from its lineage secret.
    pub(crate) async fn iid_key(&self, inc: Uuid) -> Result<rtdb_types::IidKey> {
        rtdb_types::IidKey::of(&*self.options.lineage_secrets.of(*inc.as_bytes())).await
    }

    async fn open(
        &self, inc: Uuid, log: Option<LogHandle>, holder: Option<Arc<dyn rtdb_identity::Signer>>, tenure: Option<Epoch>,
    ) -> Result<MultiDatabase> {
        let opener = if holder.is_some() { ledger_key::Opener::Writer } else { ledger_key::Opener::Reader };
        let cipher = self.ledger_key(opener).await?;
        let options = MultiOptions {
            database: inc,
            stream: log.as_ref().map_or(rtdb_stream_journal::StreamId(rtdb_lineage::Inc(inc).stream()), LogHandle::stream),
            drift_micros: self.options.drift_micros,
            limits: self.options.limits,
            fold_meta_limits: self.options.fold_meta_limits,
            flush_max_age: self.options.flush_max_age,
            notice_cadence: self.options.notice_cadence,
            cache_bytes: self.options.cache_bytes,
            memory: Arc::clone(&self.options.memory),
            buffers: Arc::clone(&self.buffers),
            stamps: Arc::clone(&self.stamps),
            units: self.units.clone(),
            domain: self.domain.as_str().to_owned(),
            erasure_observer: self.options.erasure_observer.clone(),
            waker: self.waker.clone(),
            obligation_sink: self.obligation_sink.clone(),
            format_gate: self.format_gate.clone(),
            retired_generation_grace: self.options.retired_generation_grace,
            domain_storage: self.clone(),
            iid_key: self.iid_key(inc).await?,
            ledgers: Arc::new(match holder {
                Some(signer) => Ledgers::Holder(HolderLedgers {
                    database: KeyLedger::database(Arc::clone(&self.store), self.domain.as_str(), inc, Arc::clone(&cipher))?,
                    domain: KeyLedger::domain(Arc::clone(&self.store), self.domain.as_str(), cipher)?,
                    grace: self.options.retired_generation_grace,
                    signer,
                }),
                None => Ledgers::Scratch,
            }),
        };
        let keys = DatabaseKeys::new(Arc::clone(&self.keys), inc, crate::head::incarnation(inc));
        let stream = Stream::new(inc, options.stream, log, keys);
        MultiDatabase::open(options, stream, Arc::clone(&self.store), Arc::clone(&self.options.clock), tenure)
    }

    /// The register of `inc`, written as its holder or the collector: its writes prune what they supersede.
    pub(crate) async fn ledger(&self, inc: Uuid) -> Result<KeyLedger> {
        KeyLedger::database(Arc::clone(&self.store), self.domain.as_str(), inc, self.ledger_key(ledger_key::Opener::Reader).await?)
    }

    /// A residence of `inc` that writes once [`MultiDatabase::open_writer`] installs it on a `Hot` head this node's CAS
    /// won: the head's version is its fencing token, and the `Log` in `Won` is the only log it appends to.
    /// `signer` is the node identity's key; it signs the grants the residence commits to its key ledgers.
    pub async fn residence(&self, inc: Uuid, signer: Arc<dyn rtdb_identity::Signer>) -> Result<MultiDatabase> {
        let database = self.open(inc, None, Some(signer), None).await?;
        database.create_keys().await?;
        Ok(database)
    }

    /// The residence of `inc` under the keepers Writer tenure the caller claimed at `epoch`, opened with
    /// `open_from_root`: the claim-based path the test cells still drive, until they move onto `open_writer`.
    #[doc(hidden)]
    pub async fn claimed_residence(&self, inc: Uuid, log: LogHandle, epoch: Epoch, signer: Arc<dyn rtdb_identity::Signer>) -> Result<MultiDatabase> {
        let database = self.open(inc, Some(log), Some(signer), Some(epoch)).await?;
        database.create_keys().await?;
        database.begin_fork(epoch).await?;
        Ok(database)
    }

    /// A reader of `inc` that never appends or creates keys, over what storage holds: it restores, forks and closes
    /// fork edges from `Cold` images, and has no log to open from (`open_from_root` refuses as unavailable).
    pub async fn scratch(&self, inc: Uuid) -> Result<MultiDatabase> {
        self.open(inc, None, None, None).await
    }

    /// A [`Self::scratch`] reader over the keepers log `log`, which `open_from_root` reads the tail of: the claim-based
    /// path the test cells still drive, until they move onto the head register.
    #[doc(hidden)]
    pub async fn scratch_on(&self, inc: Uuid, log: LogHandle) -> Result<MultiDatabase> {
        self.open(inc, Some(log), None, None).await
    }

    /// Removes `inc`'s objects that no remaining root reaches; repeatable. The caller ends the log.
    /// `inc`'s own roots are deregistered at once. A live fork child's pin, which `inc`'s holder
    /// registered with its roots, keeps every page of `inc` the child can name: a pin whose child is neither disposed nor
    /// registered stays registered, and collection deregisters it once the child is either. What those roots reached, pages of `inc`'s parent that only `inc` reached, and published files leave
    /// through `collect`.
    pub async fn dispose(&self, inc: Uuid) -> Result<()> {
        let store = self.store.as_ref();
        store.put(&tombstone(inc)?, bytes::Bytes::new()).await?;
        self.finish_disposal(inc).await?;
        let remaining = self.walk().await?;
        let incarnation: String = crate::head::incarnation(inc).0.iter().map(|byte| format!("{byte:02x}")).collect();
        for prefix in [format!("catalog/{incarnation}"), format!("~rtdb-v1/{}", inc.simple()), format!("db/{inc}")] {
            for object in store.list(Some(&ObjectKey::new(prefix)?)).await? {
                if !remaining.reaches(&object.key) {
                    delete_missing_ok(store, &object.key).await?;
                }
            }
        }
        Ok(())
    }

    /// The newest root object of `db` in this domain's store: a root it cut, or the `ForkRoot` it was born with.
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

/// Every declared loss in the domain: each lost incarnation's successor.
pub(crate) async fn lost_successors(store: &dyn ObjectStore) -> Result<std::collections::BTreeMap<Uuid, Uuid>> {
    let mut links = std::collections::BTreeMap::new();
    for object in store.list(Some(&ObjectKey::new(LOST)?)).await? {
        let Some(from) = object.key.as_str().rsplit('/').next().and_then(|inc| Uuid::try_parse(inc).ok()) else { continue };
        let bytes = store.get_fresh(&object.key).await?;
        let successor = Uuid::from_slice(&bytes)
            .map_err(|_| rtdb_types::Anomaly::fault("rtdb.multi/lost-successor", format!("The successor of {from} is malformed")))?;
        links.insert(from, successor);
    }
    Ok(links)
}

/// The successors `inc`'s declared loss leads to, nearest first: its successor, that one's if it was lost too, and so on.
pub(crate) fn successor_chain(links: &std::collections::BTreeMap<Uuid, Uuid>, inc: Uuid) -> Vec<Uuid> {
    let mut chain = Vec::new();
    let mut at = inc;
    while let Some(next) = links.get(&at).copied() {
        if next == inc || chain.contains(&next) { break; }
        chain.push(next);
        at = next;
    }
    chain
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
