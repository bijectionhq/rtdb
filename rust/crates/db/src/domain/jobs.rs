//! A domain worker's side of the job protocol (`rtdb_maintenance::jobs`), and the holder's planning and acceptance.
//!
//! A worker installs the root a request names from the store, read-only: it needs no log, since a job reads only the
//! files a root names. It plans the job again there and builds it with the same compactor a holder would run.
//!
//! For as long as it reads the root, the job holds a ledger session lease on the root and the key generations it
//! names, renewed before it expires. A lease it cannot renew abandons the job, whose outputs no root then reaches.

use std::sync::Arc;

use rtdb_format::keys::CURRENT_STORAGE_VERSION;
use rtdb_index::{
    LiveIndex, PartitionValue, catalog::{BoundedCatalog, Decision, root_name},
    head::HeadState,
};
use rtdb_maintenance::{
    CompactionExecutor, MergeConfig, SegmentCompactor, SnapshotSource, available_jobs,
    jobs::{JobBuilder, JobKind, JobReply, JobRequest, JobRoot, offered_compaction},
};
use rtdb_trie::TrieConfig;
use rtdb_types::{
    Anomaly, AnomalyCategory, Result, StorageEpoch, TransactionKey, TxId, kernel::{ObjectRef, Pos},
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use rtdb_storage::reclaim::key_ledger::{LeasedRoot, SessionLease};
use rtdb_types::{Timestamp, kernel::KeyName};

use super::{DomainStorage, disposed, registered_root};

/// How long one grant of a job's lease lasts; the job renews it every third of that.
const LEASE_MICROS: i64 = 60_000_000;
use crate::MultiDatabase;

/// A fixed partition: the files of the root a job was planned at.
struct AtRoot(Arc<PartitionValue>);
impl SnapshotSource for AtRoot {
    fn snapshot(&self) -> Arc<PartitionValue> { Arc::clone(&self.0) }
}

impl DomainStorage {
    /// The catalog `root` of `inc` names, or `None` once collection has removed it.
    async fn root_catalog(&self, inc: Uuid, root: JobRoot) -> Result<Option<Arc<BoundedCatalog>>> {
        if disposed(self.store.as_ref(), inc).await? { return Ok(None); }
        let name = root_name(crate::head::incarnation(inc), Pos(root.through));
        let cache = crate::multi::page_cache(self.options.cache_bytes, &self.options.memory);
        match BoundedCatalog::install(ObjectRef { name, digest: root.digest }, &self.store, cache).await {
            Ok(catalog) => Ok(Some(Arc::new(catalog))),
            Err(error) if error.category == AnomalyCategory::NotFound => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// The compactions `root` of `inc` offers, as requests a worker can build.
    pub async fn compaction_requests(&self, inc: Uuid, root: JobRoot) -> Result<Vec<JobRequest>> {
        let Some(catalog) = self.root_catalog(inc, root).await? else { return Ok(Vec::new()); };
        Ok(available_jobs(&catalog).await?.iter().map(|job| JobRequest::compaction(*inc.as_bytes(), root, job)).collect())
    }

    async fn build_compaction(
        &self, inc: Uuid, root: JobRoot, table: &rtdb_types::TableRef, output: &str, cancellation: &CancellationToken,
    ) -> Result<Option<rtdb_format::PublishRecord>> {
        let Some(catalog) = self.root_catalog(inc, root).await? else { return Ok(None); };
        let Some(job) = offered_compaction(&catalog, table, output).await? else { return Ok(None); };
        let meta = catalog.fold_meta()?
            .ok_or_else(|| Anomaly::fault("rtdb.jobs/root-meta", "The job's root records no fold metadata"))?;
        let head = HeadState::from_parts(catalog.as_ref().clone(), Arc::new(meta), LiveIndex::new(None, TrieConfig::default()))?
            .make_resident(std::slice::from_ref(table)).await?;
        let flushed = TransactionKey {
            tx_id: TxId(i64::try_from(root.through).map_err(|_| Anomaly::incorrect("rtdb.jobs/root", "The root position overflows"))?),
            system_time: head.cut().system_time,
        };
        let value = PartitionValue::loaded(head.snapshot.trie_catalog().clone(), head.snapshot.table_catalog().clone(),
            Some(flushed), TrieConfig::default());
        let compactor = SegmentCompactor::new(Arc::clone(&self.store), Arc::new(AtRoot(Arc::new(value))),
            Arc::clone(&self.options.memory), CURRENT_STORAGE_VERSION, StorageEpoch(0), MergeConfig::default())?;
        compactor.execute(&job, cancellation).await.map(Some)
    }
}

/// The domain's worker: builds every request against the root it names.
pub(crate) struct DomainJobs<'a>(pub(crate) &'a DomainStorage);

#[async_trait::async_trait]
impl JobBuilder for DomainJobs<'_> {
    async fn build(&self, request: &JobRequest, cancellation: &CancellationToken) -> Result<Option<rtdb_format::PublishRecord>> {
        let inc = Uuid::from_bytes(request.incarnation);
        let JobKind::Compaction { table, output } = &request.job else {
            return Err(Anomaly::unsupported("rtdb.jobs/artefact-unsupported", "This domain's workers have no derived-artefact builders"));
        };
        let storage = self.0;
        let root = request.root;
        let Some(keys) = registered_root(storage.store.as_ref(), inc, root.through, root.digest).await? else { return Ok(None) };
        let session = *Uuid::new_v4().as_bytes();
        storage.lease_session(inc, session, storage.job_lease(inc, root, &keys)).await?;
        // A root unregistered before the lease landed may already be collected.
        let built = if registered_root(storage.store.as_ref(), inc, root.through, root.digest).await?.is_none() {
            Ok(None)
        } else {
            let renewed = async {
                loop {
                    tokio::time::sleep(std::time::Duration::from_micros((LEASE_MICROS / 3) as u64)).await;
                    if let Err(error) = storage.lease_session(inc, session, storage.job_lease(inc, root, &keys)).await {
                        return error;
                    }
                }
            };
            tokio::select! {
                built = storage.build_compaction(inc, root, table, output, cancellation) => built,
                error = renewed => Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.jobs/lease-lost",
                    format!("The job's lease on its root could not be renewed: {}", error.message.as_deref().unwrap_or(&error.code)))),
            }
        };
        if let Err(error) = storage.end_session(inc, session).await {
            tracing::warn!(code = %error.code, "A job's lease could not be ended; it lapses at its expiry");
        }
        built
    }
}

impl DomainStorage {
    fn job_lease(&self, inc: Uuid, root: JobRoot, keys: &[KeyName]) -> SessionLease {
        SessionLease {
            expires: Timestamp((self.options.clock)().0.saturating_add(LEASE_MICROS)),
            roots: [LeasedRoot { inc, through: root.through, digest: root.digest }].into(),
            keys: keys.iter().copied().collect(),
        }
    }
}

impl MultiDatabase {
    /// The root a holder plans jobs at: its newest announced one.
    pub fn job_root(&self) -> Option<JobRoot> {
        self.state().root.as_ref().map(|root| JobRoot { through: root.announce.through.0, digest: root.announce.root })
    }

    /// Decides a worker's reply and appends it through the write pipeline when the catalog applies it.
    /// A stale job's decision (`AlreadyApplied`, `InputNotLive`) is its outcome; a job no longer offered has none.
    pub async fn accept_job(&mut self, reply: JobReply) -> Result<Option<Decision>> {
        match reply {
            JobReply::Built(record) => self.publish_derived(record).await.map(Some),
            JobReply::NotOffered => Ok(None),
        }
    }
}
