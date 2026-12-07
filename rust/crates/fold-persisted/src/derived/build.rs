use std::sync::Arc;

use async_trait::async_trait;
use rtdb_format::log::proto::ArtefactRecord;
use rtdb_format::derived::KindId;
use {rtdb_value::error::{Anomaly, Result}, rtdb_budget::position::{StorageEpoch, StorageVersion}};
use tokio_util::sync::CancellationToken;

use crate::derived::{ArtefactDefinition, ArtefactJob, ArtefactSource, DerivedPublisher};

pub trait ArtefactView: Send + Sync + 'static {
    type Database;
}

pub trait SnapshotSource<S>: Send + Sync {
    fn snapshot(&self) -> Arc<S>;
}

#[async_trait]
pub trait ArtefactBuilder<S: ArtefactView>: Send + Sync {
    fn retire_with_owner(&self, _record: &ArtefactRecord) -> bool { false }

    async fn maintain_independent(&self, _snapshots: &dyn SnapshotSource<S>, _publisher: &dyn ArtefactPublisher,
        _storage: (StorageVersion, StorageEpoch), _cancellation: &CancellationToken) -> Result<()> { Ok(()) }

    /// The definitions in force as of the snapshot; jobs are a function of these and the snapshot's catalog.
    async fn definitions(&self, snapshot: &Arc<S>, cancellation: &CancellationToken) -> Result<Vec<ArtefactDefinition>>;
    /// Includes compatible formats that remain readable while only the active format receives new build jobs.
    fn retained_definitions(&self, definitions: &[ArtefactDefinition]) -> Vec<ArtefactDefinition> { definitions.to_vec() }
    /// Builds `job` over tries published with object names, stores the file under a fresh object, and records it on its
    /// tries through `publisher` as a derived publication planned against the catalog at `base`.
    async fn build_derived(&self, _job: &ArtefactJob, _source: ArtefactSource<'_>, _snapshot: &Arc<S>, _base: rtdb_value::coord::Version,
        _publisher: &dyn DerivedPublisher, _cancellation: &CancellationToken) -> Result<crate::table_catalog::Decision> {
        Err(Anomaly::unsupported("rtdb.maintenance/derived-build", "This artefact kind builds no derived file over a published trie"))
    }
    /// Jobs for artefacts already recorded whose files need building again, taken ahead of the snapshot's ordinary jobs.
    async fn repairs(&self, _snapshot: &Arc<S>, _cancellation: &CancellationToken) -> Result<Vec<ArtefactJob>> { Ok(Vec::new()) }
    /// Completes when the builder has work the lane would otherwise wait for a block to find.
    async fn wait_for_work(&self) { std::future::pending::<()>().await }
}

/// Process-wide counts of refused artefact builds.
pub mod refusals {
    use std::sync::atomic::{AtomicU64, Ordering};

    /// Ordered-index rebuilds refused because the table's live data exceeds the rebuild budget; the table is read
    /// without the index meanwhile.
    pub const ORDERED_INDEX_REBUILD_REFUSED_TOTAL: &str = "rtdb_ordered_index_rebuild_refused_total";

    static ORDERED_INDEX_REBUILD_REFUSED: AtomicU64 = AtomicU64::new(0);

    pub fn ordered_index_rebuild_refused() -> u64 { ORDERED_INDEX_REBUILD_REFUSED.load(Ordering::Relaxed) }
    pub fn record_ordered_index_rebuild_refused() { ORDERED_INDEX_REBUILD_REFUSED.fetch_add(1, Ordering::Relaxed); }
}

/// A kind of artefact a node can build, such as search files; it opens one builder per database.
pub trait ArtefactKind<S: ArtefactView>: Send + Sync {
    fn kind(&self) -> KindId;
    fn builder(&self, database: S::Database) -> Result<Arc<dyn ArtefactBuilder<S>>>;
}

/// Where the lane records the files it builds: every derived publication goes through the writer's catalog.
pub trait ArtefactPublisher: DerivedPublisher {}
impl<T: DerivedPublisher + ?Sized> ArtefactPublisher for T {}
