//! One storage domain's objects and keys, and the residences opened over them (SPEC §5.7–§5.9).
//!
//! The store a `DomainStorage` is given is rooted at `data/<domain>/`. Every object key under it already names the
//! incarnation that wrote it, so a fork child reads its parent's objects in place.
//! Collection is one reachability walk from every retained root in the domain: each holder registers its retained
//! roots under `roots/<inc>` at every cut, and each live fork child's pinned root is kept through its marker.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Duration,
};

use bytes::Bytes;
use rtdb_crypt::KeyService;
use rtdb_index::catalog::{BoundedCatalog, root_name};
use rtdb_storage::Error as StorageError;
use rtdb_store::{DatabaseKeys, ObjectKey, ObjectStore};
use rtdb_stream_journal::{Epoch, LogHandle};
use rtdb_types::{Anomaly, Result, Timestamp, kernel::{ObjectRef, Pos}};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::{MultiDatabase, MultiOptions, journal::Stream, multi::fork::ForkMarker};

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
    pub buffers: Arc<rtdb_storage::cache::BufferPool>,
    pub clock: Arc<dyn Fn() -> Timestamp + Send + Sync>,
    /// How long an object stays unreachable before collection deletes it; longer than any flush cut takes to name
    /// the files it wrote in a registered root.
    pub collection_grace: Duration,
}

/// Passive: the domain's collaborators, shared by every residence it opens.
pub struct DomainStorage {
    domain: DomainId,
    store: Arc<dyn ObjectStore>,
    keys: Arc<dyn KeyService>,
    options: DomainOptions,
}

/// What one collection pass did.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct Collected {
    pub reachable: usize,
    pub deleted: usize,
    pub pending: usize,
}

impl DomainStorage {
    pub fn new(domain: DomainId, store: Arc<dyn ObjectStore>, keys: Arc<dyn KeyService>, options: DomainOptions) -> Self {
        Self { domain, store, keys, options }
    }

    pub fn domain(&self) -> DomainId {
        self.domain.clone()
    }

    fn open(&self, inc: Uuid, log: Option<LogHandle>, tenure: Option<Epoch>) -> Result<MultiDatabase> {
        let options = MultiOptions {
            database: inc,
            stream: log.as_ref().map_or(rtdb_stream_journal::StreamId(rtdb_lineage::Inc(inc).stream()), LogHandle::stream),
            drift_micros: self.options.drift_micros,
            limits: self.options.limits,
            fold_meta_limits: self.options.fold_meta_limits,
            flush_max_age: self.options.flush_max_age,
            cache_bytes: self.options.cache_bytes,
            memory: Arc::clone(&self.options.memory),
            buffers: Arc::clone(&self.options.buffers),
        };
        let keys = DatabaseKeys::new(Arc::clone(&self.keys), inc, crate::head::incarnation(inc));
        let stream = Stream::new(inc, options.stream, log, keys);
        MultiDatabase::open(options, stream, Arc::clone(&self.store), Arc::clone(&self.options.clock), tenure)
    }

    /// The residence of `inc` under the Writer tenure the caller claimed at `epoch`. A fork child's first holder
    /// appends its `Forked` basis before the first `open_from_root`.
    pub async fn residence(&self, inc: Uuid, log: LogHandle, epoch: Epoch) -> Result<MultiDatabase> {
        let database = self.open(inc, Some(log), Some(epoch))?;
        database.create_keys().await?;
        if let Some(marker) = ForkMarker::read(self.store.as_ref(), inc).await? {
            database.begin_fork(marker, epoch).await?;
        }
        Ok(database)
    }

    /// A reader of `inc` that never claims, appends or creates keys. Without a log it has no root to open from:
    /// `open_from_root` refuses as unavailable.
    pub async fn scratch(&self, inc: Uuid, log: Option<LogHandle>) -> Result<MultiDatabase> {
        self.open(inc, log, None)
    }

    /// Removes `inc`'s objects, keeping those a live fork child still reaches; repeatable. The caller ends the log.
    /// Published files leave through `collect`, which no longer finds `inc`'s roots.
    pub async fn dispose(&self, inc: Uuid, _log: Option<LogHandle>) -> Result<()> {
        Box::pin(async move {
            let store = self.store.as_ref();
            store.put(&tombstone(inc)?, Bytes::new()).await?;
            delete_missing_ok(store, &roots_key(inc)?).await?;
            let pinned = ForkMarker::all(&self.store).await?.iter().any(|(_, marker)| marker.parent == inc);
            if !pinned {
                let incarnation: String = crate::head::incarnation(inc).0.iter().map(|byte| format!("{byte:02x}")).collect();
                for prefix in [format!("catalog/{incarnation}"), format!("~rtdb-v1/{}", inc.simple()), format!("db/{inc}")] {
                    for object in store.list(Some(&ObjectKey::new(prefix)?)).await? {
                        delete_missing_ok(store, &object.key).await?;
                    }
                }
            }
            let forked_from = ForkMarker::read(store, inc).await?;
            ForkMarker::remove(store, inc).await?;
            if let Some(marker) = forked_from
                && exists(store, &tombstone(marker.parent)?).await?
            {
                self.dispose(marker.parent, None).await?;
            }
            Ok(())
        }).await
    }

    /// One collection pass over the domain's published files: a file no registered or pinned root reaches is
    /// deleted once it has stayed unreachable for `collection_grace`. One collector runs per domain.
    pub async fn collect(&self) -> Result<Collected> {
        let mut roots = Vec::new();
        for object in self.store.list(Some(&ObjectKey::new(ROOTS)?)).await? {
            let Some(inc) = key_uuid(&object.key) else { continue };
            if let Some(registered) = read_roots(self.store.as_ref(), inc).await? {
                roots.extend(registered.into_iter().map(|(through, digest)| root_ref(inc, through, digest)));
            }
        }
        for (_, marker) in ForkMarker::all(&self.store).await? {
            roots.push(root_ref(marker.parent, marker.pin.at, marker.pin.root));
        }
        let reachable = self.reachable(&roots).await?;
        let now = (self.options.clock)().0;
        let grace = i64::try_from(self.options.collection_grace.as_micros()).unwrap_or(i64::MAX);
        let previous = read_candidates(self.store.as_ref()).await?;
        let mut pending = BTreeMap::new();
        let mut deleted = 0;
        for object in self.store.list(Some(&ObjectKey::new(OBJECTS)?)).await? {
            if reachable.contains(&object.key) {
                continue;
            }
            let since = previous.get(object.key.as_str()).copied().unwrap_or(now);
            if now.saturating_sub(since) >= grace {
                delete_missing_ok(self.store.as_ref(), &object.key).await?;
                deleted += 1;
            } else {
                pending.insert(object.key.as_str().to_owned(), since);
            }
        }
        write_candidates(self.store.as_ref(), &pending).await?;
        Ok(Collected { reachable: reachable.len(), deleted, pending: pending.len() })
    }

    async fn reachable(&self, roots: &[ObjectRef]) -> Result<BTreeSet<ObjectKey>> {
        let mut reachable = BTreeSet::new();
        let cache = crate::multi::page_cache(self.options.cache_bytes);
        for root in roots {
            let catalog = BoundedCatalog::install(*root, &self.store, Arc::clone(&cache)).await?;
            let tables: Vec<_> = catalog.tables().cloned().collect();
            for table in tables {
                for descriptor in catalog.tries(&table).await?.descriptors() {
                    for name in descriptor.object_names() {
                        reachable.insert(ObjectKey::new(rtdb_format::keys::published_object_key(name)?)?);
                    }
                }
            }
        }
        Ok(reachable)
    }

    /// Compaction and artefact builds for the domain's holders, over the derived-publication path.
    /// Not yet served: the listener is held, and every connection is closed, until `cancel`.
    pub async fn serve_jobs(
        &self, listener: TcpListener, _tls: Arc<rustls::ServerConfig>, cancel: CancellationToken,
    ) -> Result<()> {
        loop {
            tokio::select! {
                () = cancel.cancelled() => return Ok(()),
                accepted = listener.accept() => {
                    if let Err(error) = accepted {
                        tracing::warn!(%error, "A job connection could not be accepted");
                    }
                }
            }
        }
    }
}

const ROOTS: &str = "roots";
const OBJECTS: &str = "~objects";
const CANDIDATES: &str = "collection/candidates";

fn root_ref(inc: Uuid, through: u64, digest: [u8; 32]) -> ObjectRef {
    ObjectRef { name: root_name(crate::head::incarnation(inc), Pos(through)), digest }
}

fn roots_key(inc: Uuid) -> Result<ObjectKey> {
    Ok(ObjectKey::new(format!("{ROOTS}/{}", inc.simple()))?)
}

fn tombstone(inc: Uuid) -> Result<ObjectKey> {
    Ok(ObjectKey::new(format!("disposed/{}", inc.simple()))?)
}

fn key_uuid(key: &ObjectKey) -> Option<Uuid> {
    key.as_str().rsplit('/').next().and_then(|name| Uuid::try_parse(name).ok())
}

/// Replaces `inc`'s registered roots: each retained root's `through` and top-page digest.
pub(crate) async fn register_roots(store: &dyn ObjectStore, inc: Uuid, roots: &[(u64, [u8; 32])]) -> Result<()> {
    let mut bytes = Vec::with_capacity(roots.len() * 40);
    for (through, digest) in roots {
        bytes.extend_from_slice(&through.to_be_bytes());
        bytes.extend_from_slice(digest);
    }
    store.put(&roots_key(inc)?, bytes.into()).await.map_err(Anomaly::from)
}

async fn read_roots(store: &dyn ObjectStore, inc: Uuid) -> Result<Option<Vec<(u64, [u8; 32])>>> {
    let Some(bytes) = read_optional(store, &roots_key(inc)?).await? else { return Ok(None) };
    if bytes.len() % 40 != 0 {
        return Err(Anomaly::fault("rtdb/root-registry", "A root registry is malformed"));
    }
    Ok(Some(bytes.chunks_exact(40).map(|chunk| {
        let (through, digest) = chunk.split_at(8);
        (u64::from_be_bytes(through.try_into().expect("8 bytes")), digest.try_into().expect("32 bytes"))
    }).collect()))
}

async fn read_candidates(store: &dyn ObjectStore) -> Result<BTreeMap<String, i64>> {
    let Some(bytes) = read_optional(store, &ObjectKey::new(CANDIDATES)?).await? else { return Ok(BTreeMap::new()) };
    let text = std::str::from_utf8(&bytes).map_err(|_| Anomaly::fault("rtdb/collection", "The candidate ledger is malformed"))?;
    text.lines().map(|line| {
        let (since, key) = line.split_once(' ').ok_or_else(|| Anomaly::fault("rtdb/collection", "The candidate ledger is malformed"))?;
        let since = since.parse().map_err(|_| Anomaly::fault("rtdb/collection", "The candidate ledger is malformed"))?;
        Ok((key.to_owned(), since))
    }).collect()
}

async fn write_candidates(store: &dyn ObjectStore, pending: &BTreeMap<String, i64>) -> Result<()> {
    let text: String = pending.iter().map(|(key, since)| format!("{since} {key}\n")).collect();
    store.put(&ObjectKey::new(CANDIDATES)?, text.into()).await.map_err(Anomaly::from)
}

async fn read_optional(store: &dyn ObjectStore, key: &ObjectKey) -> Result<Option<Bytes>> {
    match store.get_fresh(key).await {
        Ok(bytes) => Ok(Some(bytes)),
        Err(StorageError::MissingObject(_)) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

async fn exists(store: &dyn ObjectStore, key: &ObjectKey) -> Result<bool> {
    Ok(read_optional(store, key).await?.is_some())
}

async fn delete_missing_ok(store: &dyn ObjectStore, key: &ObjectKey) -> Result<()> {
    match store.delete(key).await {
        Ok(()) | Err(StorageError::MissingObject(_)) => Ok(()),
        Err(error) => Err(error.into()),
    }
}
