//! One storage domain's objects and keys, and the residences opened over them (SPEC §5.7–§5.9).
//!
//! The store a `DomainStorage` is given is rooted at `data/<domain>/`. Every object key under it already names the
//! incarnation that wrote it, so a fork child reads its parent's objects in place.

use std::{sync::Arc, time::Duration};

use bytes::Bytes;
use rtdb_crypt::KeyService;
use rtdb_storage::Error as StorageError;
use rtdb_store::{DatabaseKeys, ObjectKey, ObjectStore};
use rtdb_stream_journal::{Epoch, LogHandle};
use rtdb_types::{Result, Timestamp};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::{MultiDatabase, MultiOptions, journal::Stream, multi::fork::ForkMarker};

mod collection;
mod versioned;

pub use collection::Collected;
pub(crate) use collection::{register_roots, unregister_roots};
use versioned::delete_missing_ok;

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
    /// Signed time from the cell's keepers (`Keepers::stamp`).
    pub stamps: Arc<dyn crate::StampSource>,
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
            stamps: Arc::clone(&self.options.stamps),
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
            unregister_roots(store, inc).await?;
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

fn tombstone(inc: Uuid) -> Result<ObjectKey> {
    Ok(ObjectKey::new(format!("disposed/{}", inc.simple()))?)
}

async fn exists(store: &dyn ObjectStore, key: &ObjectKey) -> Result<bool> {
    match store.get_fresh(key).await {
        Ok(_) => Ok(true),
        Err(StorageError::MissingObject(_)) => Ok(false),
        Err(error) => Err(error.into()),
    }
}
