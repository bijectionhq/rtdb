use std::collections::BTreeMap;
use std::sync::{Arc, atomic::{AtomicU64, Ordering}};
use std::time::Duration;

use async_trait::async_trait;
use rtdb_columnar::MemoryBudget;
use rtdb_format::{PublishRecord, database::proto::{DatabaseConfig, database_config}, keys::TrieKey};
use rtdb_index::{DerivedPublisher, PartitionState, catalog::{BoundedCatalog, Decision, PageCache}, fold_meta::FoldMetaLimits};
use rtdb_maintenance::{ArtefactDriver, ArtefactHandle, CatalogSource, CollectionObserver, CompactionDriver, CompactionExecutor, CompactionHandle, CompactionJob, CompactionPublisher, CycleDriver, CycleHandle, CycleWorker, SegmentCompactor};
use rtdb_index::artefact::{ArtefactBuilder, ArtefactDatabase, ArtefactKind, SnapshotSource};
use rtdb_replication::{PartitionLogs, ProgressMonitor, ReplicationDriver, ReplicationHandle, Role, TermHandle};
use rtdb_query::DatabaseSnapshot;
use rtdb_storage::{HeldView, IoRegion, ObjectStore, cache::{BufferPool, CacheBudget}};
use rtdb_tx::{ResolveContext, TransactionAuthorization};
use rtdb_types::{Anomaly, AnomalyCategory, CatalogCut, ReplicaPosition, Result, SourcePosition, Term, TransactionKey};
use tokio::sync::{RwLock, RwLockReadGuard, RwLockWriteGuard, Semaphore, mpsc, watch};
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

use crate::ordered_index::OrderedIndexMaintenance;

use crate::{Clock, DatabaseCatalog, ExternalSource, ExternalSourceFactory, ExternalSources, NodeOptions, REPLICA_BEHIND, ReplicaReadIndex, ResourceDriver, ResourceFactory, catalog::{CatalogCommand, CatalogEffects}};

pub(crate) mod tokens;

type OrderedIndexCycle = watch::Sender<Option<CycleHandle>>;

/// Cell routing coordinates. The directory epoch identifies the placement
/// session while the application series acquires its own log writer epoch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ApplicationPlacement {
    pub installation: uuid::Uuid,
    pub directory_epoch: u64,
    /// The segment the head CAS at `directory_epoch` installed.
    pub segment: u128,
}

pub(crate) struct PlacedServingAttachment {
    pub driver: Arc<dyn crate::serving::ServingDriver>,
    pub placement: ApplicationPlacement,
    pub token: Arc<crate::PlacementToken>,
    pub budget: Option<(Arc<MemoryBudget>, Arc<rtdb_query::QueryCpu>)>,
}

pub struct Database {
    attachment: u64,
    writes_event_history: bool,
    pub(crate) protected_equality_epoch: uuid::Uuid,
    tokens: Arc<tokens::DatabaseTokens>,
    name: String,
    configuration: DatabaseConfig,
    read_only: bool,
    /// Set when a fold refusal quarantined this database: it serves the state just before the poisoned record, and writes
    /// refuse with the quarantine.
    quarantine: Option<Anomaly>,
    pub(crate) partition: Arc<PartitionState>,
    pub(crate) storage: Arc<BufferPool>,
    pub(crate) resolve: Arc<ResolveContext>,
    /// An installed ordered log serves this database's storage; original custody release is refused on it.
    installed_log: bool,
    pub(crate) logs: Arc<PartitionLogs>,
    pub(crate) replication: ReplicationHandle,
    pub(crate) prepares_local_interactive: bool,
    serving: Option<Arc<dyn crate::serving::ServingDriver>>,
    pub(crate) log_native_sql: bool,
    application_placement: Option<ApplicationPlacement>,
    /// The placement this attachment continues, on a node whose databases are placed.
    placement_token: Option<Arc<crate::PlacementToken>>,
    pub(crate) native_serving_authority: Option<crate::serving::NativeServingAuthority>,
    pub(crate) default_native_handle: Option<rtdb_replication::NativeServingHandle>,
    pub(crate) custody_provider: crate::serving::custody_release::CustodyProviderSlot,
    replica_read_index: Option<Box<dyn ReplicaReadIndex>>,
    pub(crate) await_authority: crate::AwaitAuthority,
    transaction_admission: RwLock<parking_lot::Mutex<Option<SourcePosition>>>,
    submitted_bytes: AtomicU64,
    query_cpu: Option<Arc<rtdb_query::QueryCpu>>,
    fragment_origin: Option<rtdb_query::FragmentOrigin>,
    compaction: Option<CompactionHandle>,
    artefacts: Vec<ArtefactHandle>,
    ordered_cycle: Option<OrderedIndexCycle>,
    cancellation: CancellationToken,
    io: Arc<IoRegion>,
}

impl Database {
    pub fn application_placement(&self) -> Option<ApplicationPlacement> { self.application_placement }
    pub(crate) fn placement_token(&self) -> Option<&Arc<crate::PlacementToken>> { self.placement_token.as_ref() }
    pub fn serving_driver(&self) -> Option<&dyn crate::serving::ServingDriver> { self.serving.as_deref() }

    pub(crate) fn original_custody_carrier_log<'a>(
        &'a self,
        authority: crate::serving::custody_release::CustodyCarrierAuthority,
        writer: crate::serving::custody_release::OriginalWriterPoint,
        original: &'a dyn crate::serving::custody_release::OriginalCarrierObservations,
    ) -> Result<crate::serving::custody_release::AttachedCustodyCarrierLog<'a>> {
        use crate::serving::custody_release::{AttachedCustodyCarrierLog, release_unavailable};
        if self.read_only || self.installed_log || self.cancellation.is_cancelled() {
            return Err(release_unavailable());
        }
        let driver = self.serving_driver().filter(|driver| driver.features().contains(&"transact")).ok_or_else(release_unavailable)?;
        AttachedCustodyCarrierLog::new(driver, authority, writer, original)
    }

    pub async fn wire_database_id(&self) -> Result<uuid::Uuid> { self.tokens.database_id().await }

    pub async fn token_authority(&self) -> Result<rtdb_crypt::tokens::TokenAuthority> {
        if let Some(driver) = self.serving_driver().filter(|driver| !driver.uses_database_tokens()) {
            return driver.token_authority().ok_or_else(|| Anomaly::unsupported(
                "rtdb/token-authority", "This serving driver has no shared token authority",
            ));
        }
        self.tokens.authority().await
    }

    pub fn wire_tokens_supported(&self) -> bool {
        self.serving_driver().filter(|driver| !driver.uses_database_tokens())
            .map_or_else(|| self.tokens.supported(), |driver| driver.token_authority().is_some())
    }

    /// Runs one key reclamation pass on the serving driver.
    #[cfg(feature = "multi")]
    pub async fn reclaim_keys(&self, cancellation: &CancellationToken) -> Result<rtdb_db::ReclaimedKeys> {
        let lifecycle = self.serving_driver().and_then(|driver| driver.lifecycle()).ok_or_else(|| Anomaly::unsupported(
            "rtdb/key-reclamation", "The attachment revokes no custody keys",
        ))?;
        lifecycle.reclaim_keys(cancellation).await
    }

    pub fn wire_linearizable_reads(&self) -> bool {
        self.has_replica_read_index() || (!self.read_only && !self.external_source()
            && !matches!(self.configuration.log, Some(database_config::Log::OtherLog(_))))
    }
    pub fn name(&self) -> &str { &self.name }

    /// The 16-byte id of the database this attachment serves, when a serving driver owns it.
    pub fn database_id(&self) -> Option<[u8; 16]> { self.serving_driver().map(|driver| driver.database_id()) }

    /// The adapter's feed hold on this attachment's database.
    #[cfg(feature = "multi")]
    pub async fn hold_feed(&self, name: String, after: u64, until: rtdb_types::Timestamp, cancellation: &CancellationToken) -> Result<rtdb_index::head::Cut> {
        let lifecycle = self.serving_driver().and_then(|driver| driver.lifecycle())
            .ok_or_else(|| Anomaly::unsupported("rtdb/feed-hold", "This attachment holds no feed"))?;
        lifecycle.hold_feed(name, after, until, cancellation).await
    }

    /// The adapter's erase on this attachment's database.
    #[cfg(feature = "multi")]
    pub async fn erase_rows(&self, request: rtdb_db::EraseRows, cancellation: &CancellationToken) -> Result<rtdb_db::ErasedRows> {
        let lifecycle = self.serving_driver().and_then(|driver| driver.lifecycle())
            .ok_or_else(|| Anomaly::unsupported("rtdb/erase", "This attachment has no erase entry point"))?;
        lifecycle.erase_rows(request, cancellation).await
    }
    /// The adapter's read of byte-table ranges on this attachment's database, with the view that fences its delivery.
    #[cfg(feature = "multi")]
    pub async fn adapter_read(
        &self, ranges: Vec<crate::serving::AdapterRange>, at: Option<u64>, evidence: bool, cancellation: &CancellationToken,
    ) -> Result<(crate::serving::AdapterRows, Arc<rtdb_storage::sealing::PlaintextView>)> {
        let adapter = self.serving_driver().and_then(|driver| driver.adapter())
            .ok_or_else(|| Anomaly::unsupported("rtdb/adapter-read", "This attachment has no adapter read"))?;
        adapter.adapter_read(ranges, at, evidence, cancellation).await
    }

    /// The touches of a byte table's ranges after a feed cursor on this attachment's database, or the marker of the
    /// restore the cursor sits in.
    #[cfg(feature = "multi")]
    pub async fn adapter_changes(
        &self, request: crate::serving::AdapterChangesRequest, cancellation: &CancellationToken,
    ) -> Result<crate::serving::AdapterChanges> {
        let adapter = self.serving_driver().and_then(|driver| driver.adapter())
            .ok_or_else(|| Anomaly::unsupported("rtdb/adapter-changes", "This attachment has no adapter feed"))?;
        adapter.adapter_changes(request, cancellation).await
    }

    /// Waits until this attachment's database applies a position above `observed`.
    #[cfg(feature = "multi")]
    pub async fn adapter_wait_applied(&self, observed: u64, cancellation: &CancellationToken) -> Result<()> {
        let adapter = self.serving_driver().and_then(|driver| driver.adapter())
            .ok_or_else(|| Anomaly::unsupported("rtdb/adapter-changes", "This attachment has no adapter feed"))?;
        adapter.adapter_wait_applied(observed, cancellation).await
    }

    /// The writer an adapter exchange on this attachment binds.
    #[cfg(feature = "multi")]
    pub async fn adapter_writer(&self, cancellation: &CancellationToken) -> Result<rtdb_db::AdapterWriter> {
        let adapter = self.serving_driver().and_then(|driver| driver.adapter())
            .ok_or_else(|| Anomaly::unsupported("rtdb/adapter-submit", "This attachment has no adapter writer"))?;
        adapter.adapter_writer(cancellation).await
    }

    /// The adapter's submit on this attachment's database, under the writer epoch its exchange bound.
    #[cfg(feature = "multi")]
    pub async fn adapter_submit(
        &self, epoch: u64, principal: [u8; 32], submit: rtdb_tx::adapter::Submit, cancellation: &CancellationToken,
    ) -> Result<rtdb_tx::transact::Receipt> {
        let adapter = self.serving_driver().and_then(|driver| driver.adapter())
            .ok_or_else(|| Anomaly::unsupported("rtdb/adapter-submit", "This attachment has no adapter writer"))?;
        adapter.adapter_submit(epoch, principal, submit, cancellation).await
    }

    /// The adapter's handoff of this attachment's writer epoch.
    #[cfg(feature = "multi")]
    pub async fn adapter_handoff(&self, from_epoch: Option<u64>, cancellation: &CancellationToken) -> Result<rtdb_db::AdapterHandoff> {
        let adapter = self.serving_driver().and_then(|driver| driver.adapter())
            .ok_or_else(|| Anomaly::unsupported("rtdb/adapter-handoff", "This attachment has no adapter writer"))?;
        adapter.adapter_handoff(from_epoch, cancellation).await
    }

    /// Distinguishes this attachment from every other attachment this process has opened, including later ones under the same name.
    pub fn attachment(&self) -> u64 { self.attachment }
    pub fn configuration(&self) -> &DatabaseConfig { &self.configuration }
    /// The immutable receipt authority of this live writer attachment.
    pub fn placed_writer_scope(&self) -> Option<rtdb_types::PlacedAttemptScope> {
        match &self.await_authority {
            crate::AwaitAuthority::Live { codec, .. } => Some(codec.scope()),
            _ => None,
        }
    }
    pub fn read_only(&self) -> bool { self.read_only }
    pub fn fragment_origin(&self) -> Option<&rtdb_query::FragmentOrigin> { self.fragment_origin.as_ref() }
    pub fn is_critical(&self) -> bool { self.name == "xtdb" || self.configuration.critical.unwrap_or(false) }
    pub fn startup_replica_target(&self) -> Result<Option<ReplicaPosition>> { self.logs.startup_replica_target() }
    pub fn latest_submitted_position(&self) -> Result<SourcePosition> { self.logs.latest_source_position() }
    pub(crate) async fn await_installed(
        &self, ready: impl Fn(rtdb_replication::InstalledPrefix) -> bool, cancellation: &CancellationToken,
    ) -> Result<ReplicaPosition> {
        let mut status = self.watch_status();
        let waiting = status.wait_for(|status| status.role == Role::Stopped || status.installed.is_some_and(&ready));
        let stopped = || Anomaly::new(AnomalyCategory::Unavailable, rtdb_types::NOT_HELD, format!("This node no longer applies {}", self.name));
        let status = tokio::select! {
            biased;
            _ = cancellation.cancelled() => return Err(Anomaly::new(AnomalyCategory::Interrupted, "xtdb/operation-cancelled", "Operation was cancelled")),
            _ = self.cancellation.cancelled() => return Err(stopped()),
            status = waiting => status.map_err(|_| stopped())?,
        };
        if status.role == Role::Stopped { return Err(stopped()); }
        status.installed.map(|prefix| prefix.replica).ok_or_else(stopped)
    }

    pub(crate) fn replica_read_deployment(&self) -> Option<uuid::Uuid> {
        self.replica_read_index.as_ref()?.deployment()
    }

    pub(crate) fn has_replica_read_index(&self) -> bool {
        self.replica_read_index.is_some()
    }

    pub fn requires_anchored_catalog(&self) -> bool {
        self.replica_read_index.as_ref().is_some_and(|index| index.requires_anchored_catalog())
    }

    pub(crate) async fn hold_current_writer_catalog(&self, snapshot: rtdb_index::Snapshot) -> Result<rtdb_index::Snapshot> {
        if self.read_only || !self.requires_anchored_catalog() || !matches!(self.status().role, Role::Leading(_)) {
            return Ok(snapshot);
        }
        let cut = snapshot.catalog_cut();
        let checkpoint = snapshot.catalog_checkpoint();
        match self.storage.admit_writer_catalog(cut, checkpoint).await? {
            Some(permit) => Ok(snapshot.with_catalog_read(permit)),
            None => Ok(snapshot),
        }
    }

    pub async fn confirm_replica_snapshot(&self, cancellation: &CancellationToken) -> Result<()> {
        if let Some(index) = &self.replica_read_index {
            self.confirm_replica_cut(index.as_ref(), cancellation).await?;
        }
        Ok(())
    }

    pub(crate) async fn capture_current_writer_snapshot(&self, cancellation: &CancellationToken) -> Result<rtdb_index::Snapshot> {
        self.capture_replica_snapshot_at(cancellation, self.requires_anchored_catalog() && !self.read_only).await
    }

    pub(crate) async fn capture_replica_snapshot(&self, cancellation: &CancellationToken) -> Result<rtdb_index::Snapshot> {
        self.capture_replica_snapshot_at(cancellation, false).await
    }

    async fn capture_replica_snapshot_at(&self, cancellation: &CancellationToken, accepts_later_cut: bool) -> Result<rtdb_index::Snapshot> {
        let Some(index) = &self.replica_read_index else { return Ok(self.partition.snapshot()); };
        // The reader can sample again if apply already passed its selection.
        // Each retry is a fresh confirmation within the original invocation.
        for _ in 0..3 {
            let (barrier, position) = self.confirm_replica_cut(index.as_ref(), cancellation).await?;
            let snapshot = match position {
                Some(through) => {
                    let cut = CatalogCut {
                        storage_version: self.logs.storage_version,
                        storage_epoch: self.logs.storage_epoch,
                        replica_epoch: self.logs.replica_epoch,
                        through,
                    };
                    let current = if accepts_later_cut && barrier.certified_read.is_none()
                        && matches!(self.status().role, Role::Leading(_))
                    {
                        self.partition.current_published_snapshot().filter(|snapshot| {
                            snapshot.catalog_cut().is_some_and(|applied| {
                                applied.storage_version == cut.storage_version && applied.storage_epoch == cut.storage_epoch
                                    && applied.replica_epoch == cut.replica_epoch && applied.through >= cut.through
                            })
                        })
                    } else { None };
                    current.or_else(|| self.partition.published_snapshot(cut))
                }
                None => {
                    let floor = CatalogCut {
                        storage_version: self.logs.storage_version,
                        storage_epoch: self.logs.storage_epoch,
                        replica_epoch: self.logs.replica_epoch,
                        through: self.logs.replica_floor()?,
                    };
                    self.partition.published_snapshot(floor)
                        .filter(|snapshot| snapshot.tx_basis().is_none())
                        .or_else(|| Some(self.partition.snapshot()).filter(|snapshot| {
                            crate::read_selection::empty_catalog_matches_cut(snapshot.catalog_cut(), snapshot.tx_basis())
                        }))
                }
            };
            if let Some(snapshot) = snapshot {
                if cancellation.is_cancelled() {
                    return Err(Anomaly::new(AnomalyCategory::Interrupted, "xtdb/operation-cancelled", "Operation was cancelled"));
                }
                if self.cancellation.is_cancelled() { return Err(self.replica_behind()); }
                // The captured catalog is read without registering it: the GC window keeps its files readable.
                return if let Some(read) = &barrier.certified_read {
                    if snapshot.catalog_cut().is_none_or(|cut| cut.through.after_offset(cut.replica_epoch) != read.through) {
                        return Err(self.replica_behind());
                    }
                    read.observe("certified-catalog-capture");
                    Ok(snapshot.with_certified_read(read.clone()))
                } else {
                    Ok(snapshot)
                };
            }
        }
        Err(self.replica_behind())
    }

    fn replica_behind(&self) -> Anomaly {
        Anomaly::new(AnomalyCategory::Unavailable, REPLICA_BEHIND,
            format!("This replica of {} could not establish a fresh snapshot", self.name))
    }

    async fn confirm_replica_cut(&self, read_index: &dyn ReplicaReadIndex, cancellation: &CancellationToken)
        -> Result<(crate::ProtectedReadIndex, Option<ReplicaPosition>)>
    {
        let confirm = async {
            let mut status = self.watch_status();
            let applied = status.borrow().installed.map_or(-1, |prefix| {
                prefix.replica.after_offset(self.logs.replica_epoch)
            });
            let barrier = read_index.protect(rtdb_storage::log::LogOffset(applied)).await
                .map_err(|error| self.replica_behind().with_context("cause", error.code.into()))?;
            let confirmed = if barrier.offset.0 == -1 { None } else {
                Some(ReplicaPosition::from_epoch_offset(self.logs.replica_epoch, barrier.offset.0)?)
            };
            let applied = status.wait_for(|status| status.role == Role::Stopped
                || confirmed.is_none_or(|position| status.installed.is_some_and(|prefix| prefix.replica >= position)));
            let status = tokio::time::timeout(barrier.wait, applied).await
                .map_err(|_| self.replica_behind())?.map_err(|_| self.replica_behind())?;
            if status.role == Role::Stopped { return Err(self.replica_behind()); }
            Ok((barrier, confirmed))
        };
        tokio::select! {
            biased;
            _ = cancellation.cancelled() => Err(Anomaly::new(AnomalyCategory::Interrupted, "xtdb/operation-cancelled", "Operation was cancelled")),
            _ = self.cancellation.cancelled() => Err(self.replica_behind()),
            result = confirm => result,
        }
    }

    pub(crate) async fn await_durable_source(&self, cancellation: &CancellationToken) -> Result<Option<TransactionKey>> {
        if self.external_source() {
            return Err(Anomaly::incorrect("rtdb/source-barrier", "The database ingests transactions outside its source log"));
        }
        let logs = Arc::clone(&self.logs);
        let position = self.io.run_blocking(move || Ok(logs.latest_source_position())).await??;
        self.replication.await_source(position, cancellation).await?;
        Ok(self.progress().current().tx_key)
    }

    pub fn external_source(&self) -> bool { self.configuration.external_source.is_some() }
    pub fn progress(&self) -> &Arc<ProgressMonitor> { self.replication.progress() }
    pub fn status(&self) -> rtdb_replication::DriverStatus { self.replication.status() }
    /// Observes the replication driver's current status and subsequent changes.
    pub fn watch_status(&self) -> watch::Receiver<rtdb_replication::DriverStatus> { self.replication.watch_status() }
    pub fn compaction(&self) -> Option<&CompactionHandle> { self.compaction.as_ref() }
    pub fn live_rows(&self) -> u64 { self.partition.value().live_row_count() }
    pub fn live_batch_bytes(&self) -> u64 { self.partition.value().live_batch_bytes() }
    pub fn cache_bytes(&self) -> u64 { self.storage.pool_retained_bytes() as u64 }
    pub fn observe_query_cpu(&self) -> Option<u64> { self.query_cpu.as_ref()?.observe() }
    pub(crate) fn query_cpu_tracker(&self) -> Option<Arc<rtdb_query::QueryCpu>> {
        self.query_cpu.as_ref().filter(|counter| counter.is_observed()).cloned()
    }
    pub fn submitted_bytes(&self) -> u64 { self.submitted_bytes.load(Ordering::Relaxed) }
    pub(crate) fn record_submission(&self, bytes: u64) { self.submitted_bytes.fetch_add(bytes, Ordering::Relaxed); }
    /// Pauses new user submissions and waits for the admitted ones to apply.
    pub async fn pause_transactions(&self) -> Result<PausedTransactions<'_>> {
        let paused = self.transaction_admission.write().await;
        let latest = *paused.lock();
        if let Some(latest) = latest { self.replication.await_source(latest, &self.cancellation).await?; }
        Ok(PausedTransactions { _admission: paused })
    }
    pub(crate) async fn admit_transaction(&self) -> Result<RwLockReadGuard<'_, parking_lot::Mutex<Option<SourcePosition>>>> {
        let permit = self.transaction_admission.read().await;
        if self.cancellation.is_cancelled() {
            return Err(Anomaly::new(AnomalyCategory::Unavailable, rtdb_types::NOT_HELD, format!("This node no longer holds {}", self.name)));
        }
        Ok(permit)
    }
    /// Publishes a compaction produced elsewhere, as this database's writer.
    pub async fn publish_compaction(&self, publication: PublishRecord) -> Result<Decision> {
        self.require_writable()?;
        self.replication.term().ok_or_else(not_leading)?.publish(publication).await
    }
    pub fn trie_catalog(&self) -> Arc<rtdb_index::TrieCatalog> { Arc::clone(self.partition.value().trie_catalog()) }
    pub fn writes_event_history(&self) -> bool { self.writes_event_history }
    pub fn object_store(&self) -> &Arc<dyn ObjectStore> { self.storage.object_store() }
    /// The database's latest applied state, read with no basis or system-time cap.
    pub fn snapshot(&self) -> rtdb_index::Snapshot { self.partition.snapshot() }
    pub fn storage(&self) -> &Arc<BufferPool> { &self.storage }
    /// Builds every artefact the lanes can currently build, returning once each is published or with the first failure.
    pub async fn build_artefacts(&self) -> Result<()> {
        for lane in &self.artefacts { lane.build_all().await?; }
        if let Some(cycle) = &self.ordered_cycle {
            let mut installed = cycle.subscribe();
            let wait = async {
                let cycle = installed.wait_for(Option::is_some).await.map_err(|_| closed())?;
                cycle.as_ref().cloned().ok_or_else(closed)
            };
            let order = self.cancellation.run_until_cancelled(wait).await.ok_or_else(closed)??;
            order.await_cycle().await?;
        }
        Ok(())
    }
    pub async fn flush(&self) -> Result<SourcePosition> {
        self.require_writable()?;
        self.replication.flush().await
    }
    pub(crate) fn cancel(&self) {
        self.custody_provider.close(&self.cancellation);
    }

    pub(crate) fn custody_provider_lifetime(&self) -> CancellationToken { self.cancellation.child_token() }
    pub(crate) async fn close_io(&self) { self.io.close_and_wait().await; }
    pub(crate) fn require_writable(&self) -> Result<()> {
        if self.cancellation.is_cancelled() { return Err(closed()); }
        if let Some(quarantine) = &self.quarantine { return Err(quarantine.clone()); }
        if self.read_only {
            let message = match self.configuration.log { Some(rtdb_format::database::proto::database_config::Log::LocalLog(_)) => "Cannot write to read-only database log", _ => "Cannot append to read-only database log" };
            return Err(Anomaly::incorrect("xtdb/read-only-database", message).with_context("db-name", self.name.clone().into()));
        }
        Ok(())
    }
}

pub struct PausedTransactions<'a> { _admission: RwLockWriteGuard<'a, parking_lot::Mutex<Option<SourcePosition>>> }

pub(crate) struct DatabaseFactory {
    pub options: NodeOptions,
    pub resources: Arc<dyn ResourceFactory>,
    pub memory: Arc<MemoryBudget>,
    /// The execution budget's child that every query on this node reserves from.
    pub query_memory: Arc<MemoryBudget>,
    pub cache: Arc<CacheBudget>,
    pub clock: Arc<dyn Clock>,
    pub decision_clock: Option<Arc<dyn rtdb_tx::DecisionClock>>,
    pub authorization: Arc<dyn TransactionAuthorization>,
    pub observer: Arc<dyn CollectionObserver>,
    pub execution_observer: Option<Arc<dyn rtdb_observe::ExecutionObserver>>,
    pub tracer: Option<Arc<dyn rtdb_observe::Tracer>>,
    pub external_sources: ExternalSources,
    pub quarantines: Arc<rtdb_replication::Quarantines>,
    pub compaction_relay: Option<Arc<dyn CompactionRelay>>,
    pub world_constraints: Option<Arc<dyn rtdb_tx::WorldConstraintArchive>>,
    pub artefact_kinds: Vec<Arc<dyn ArtefactKind>>,
    pub accelerators: Arc<[Arc<dyn rtdb_query::ScanAccelerator>]>,
    pub compaction_slots: Option<Arc<Semaphore>>,
}

/// Publishes a compaction a read-only database produced through the database's writer, which alone may append it.
#[async_trait]
pub trait CompactionRelay: Send + Sync {
    async fn publish(&self, database: &str, publication: PublishRecord) -> Result<Decision>;
}

struct RelayCompaction { relay: Arc<dyn CompactionRelay>, database: String }
#[async_trait]
impl CompactionPublisher for RelayCompaction {
    async fn publish(&self, publication: PublishRecord) -> Result<Decision> { self.relay.publish(&self.database, publication).await }
}

pub(crate) struct OpenedDatabase {
    pub database: Arc<Database>,
    pub driver: DatabaseDriver,
    pub secondaries: BTreeMap<String, DatabaseConfig>,
}

/// The kernel position just before the record a quarantine names. A poisoned first record leaves `Pos(0)`, the empty
/// database before any record.
fn last_good_position(quarantine: &Anomaly) -> Result<rtdb_types::kernel::Pos> {
    let position = quarantine.context.get("position").and_then(|position| position.as_u64())
        .ok_or_else(|| Anomaly::fault("rtdb.node/quarantine-position", "A quarantine names no poisoned record"))?;
    Ok(rtdb_types::kernel::Pos(position.saturating_sub(1)))
}

impl DatabaseFactory {
    pub(crate) async fn catalog_read_lease(&self, database: &Database) -> Result<Option<Arc<rtdb_storage::ReadLease>>> {
        let objects = database.object_store();
        rtdb_storage::catalog_authority::of(&**objects).catalog_delivery_lease().await
    }

    pub fn validate(&self, name: &str, configuration: &DatabaseConfig) -> Result<()> {
        self.resources.validate(name, configuration)?;
        if self.options.replication.enabled && self.options.replication.may_lead && !self.options.read_only && configuration.mode.unwrap_or(0) != 1 {
            if let Some(source) = &configuration.external_source { self.external_factory(source)?.validate(source)?; }
        }
        Ok(())
    }
    fn external_factory(&self, source: &prost_types::Any) -> Result<Arc<dyn ExternalSourceFactory>> {
        let name = source.type_url.rsplit('/').next().unwrap_or_default();
        self.external_sources.get(name).cloned().ok_or_else(|| Anomaly::incorrect("xtdb.db-catalog/invalid-db-config", format!("No native external-source factory is registered for {}", source.type_url)))
    }
    /// Opens `name`, read-only while a fold refusal quarantines it, and records whether this open was refused.
    pub async fn open(&self, name: String, configuration: DatabaseConfig,
        placed_serving: Option<PlacedServingAttachment>, catalog: Arc<DatabaseCatalog>, commands: mpsc::Sender<CatalogCommand>, parent: &CancellationToken) -> Result<OpenedDatabase> {
        let quarantine = self.quarantines.admit(&name, std::time::Instant::now()).err();
        let database = name.clone();
        let opened = self.open_with(name, configuration, quarantine, placed_serving, catalog, commands, parent).await;
        self.quarantines.observe(&database, &opened.as_ref().map(drop).map_err(Anomaly::clone), std::time::Instant::now());
        opened
    }

    #[allow(clippy::too_many_arguments)]
    async fn open_with(&self, name: String, configuration: DatabaseConfig, quarantine: Option<Anomaly>,
        placed_serving: Option<PlacedServingAttachment>, catalog: Arc<DatabaseCatalog>, commands: mpsc::Sender<CatalogCommand>, parent: &CancellationToken) -> Result<OpenedDatabase> {
        Box::pin(async move {
        self.validate(&name, &configuration)?;
        let replay = match &quarantine { None => rtdb_replication::Replay::All, Some(quarantine) => rtdb_replication::Replay::Through(last_good_position(quarantine)?) };
        let read_only = self.options.read_only || configuration.mode.unwrap_or(0) == 1 || quarantine.is_some();
        let cancellation = parent.child_token();
        let log_cancellation = CancellationToken::new();
        let access = if read_only { crate::LogAccess::ReadOnly } else if self.options.replication.may_lead { crate::LogAccess::ReadWrite } else { crate::LogAccess::SourceWriter };
        let mut resources = self.resources.open_storage(&name, &configuration).await?;
        let sealed_local_erasure = resources.store.local_erasure_custody().is_some();
        let event_history = !read_only && !sealed_local_erasure && self.options.artefact_threads != 0
            && self.artefact_kinds.iter().any(|kind| kind.enables_event_history());
        let native_history = event_history && matches!(&configuration.log, Some(database_config::Log::LocalLog(_)));
        let io = Arc::clone(&resources.io);
        let checkpoint_metadata = resources.checkpoint_metadata.take();
        let recovery_storage = Arc::clone(&resources.store);
        let local_recovery = recovery_storage.local_maintenance_store().filter(|store| rtdb_storage::catalog_authority::of(*store).defers_trie_releases());
        let assembly = Box::pin(async {
            #[cfg(feature = "checkpoint-bench")]
            let memory = self.memory.scope();
            #[cfg(not(feature = "checkpoint-bench"))]
            let memory = Arc::clone(&self.memory);
            let (memory, placement_cpu) = placed_serving.as_ref().and_then(|placed| placed.budget.clone())
                .map_or((memory, None), |(memory, cpu)| (memory, Some(cpu)));
            let storage = Arc::new(BufferPool::with_metadata_budget(Arc::clone(&resources.store), Arc::clone(&self.cache), Arc::clone(&memory)));
            let opened_logs = if native_history || sealed_local_erasure {
                self.resources.open_logs_with_replica_lineage(&name, &configuration, access, log_cancellation.clone(), &resources).await?
            } else {
                self.resources.open_logs(&name, &configuration, access, log_cancellation.clone(), &resources).await?
            };
            if sealed_local_erasure && (opened_logs.placed_transfer.is_some()
                || opened_logs.source.checkpoint_key_retirement().is_none()
                || opened_logs.replica.checkpoint_key_retirement().is_none())
            { return Err(local_erasure_unavailable()); }
            let logs = PartitionLogs::new(opened_logs.source, opened_logs.replica, opened_logs.source_epoch, opened_logs.replica_epoch,
                resources.storage_version, resources.storage_epoch, Arc::clone(&resources.store), Arc::clone(&storage), Arc::clone(&memory))?
                .with_placed_transfer(opened_logs.placed_transfer)?;
            let application_placement = placed_serving.as_ref().map(|attachment| attachment.placement);
            let placement_token = placed_serving.as_ref().map(|attachment| Arc::clone(&attachment.token));
            let log_native_sql = application_placement.is_some() || self.resources.log_native_sql();
            let mut serving = match placed_serving {
                Some(attachment) => Some(attachment.driver),
                None => self.resources.serving_driver(&name, &configuration, &cancellation)?,
            };
            let files = serving.as_ref().and_then(|driver| driver.files());
            let can_attach_native = serving.is_none() && self.options.replication.enabled && configuration.external_source.is_none();
            if sealed_local_erasure && (!can_attach_native || !self.options.default_v1_serving || self.options.owned_relations) {
                return Err(local_erasure_unavailable());
            }
            let native_authority = if can_attach_native {
                self.resources.native_serving_authority(&name, &configuration)?
            } else {
                None
            };
            if sealed_local_erasure && native_authority.is_some() { return Err(local_erasure_unavailable()); }
            let database_id = serving.as_ref().map(|driver| driver.database_id())
                .or_else(|| native_authority.as_ref().map(|authority| authority.database_id))
                .map(uuid::Uuid::from_bytes);
            let tokens = Arc::new(tokens::DatabaseTokens::new(&name, &configuration, read_only, Arc::clone(storage.object_store()),
                self.resources.key_service(), database_id));
            let native_authority = match native_authority {
                None if can_attach_native && self.options.default_v1_serving && name == "xtdb" => {
                    let database = tokens.database_id().await?;
                    let database_id = *database.as_bytes();
                    let checkpoints = self.resources.native_checkpoint_keys().map(|keys|
                        crate::serving::NativeCheckpointAuthority { keys, generation: rtdb_crypt::ServiceGeneration {
                            domain: rtdb_storage::reclaim::names::legacy_database_id(database),
                            generation: tokens::DATA_GENERATION,
                        } });
                    // Source admissions are sealed under a key service, never under a stored secret: without one, only
                    // in-memory storage, whose admissions die with the node, serves.
                    let admission = checkpoints.as_ref().map(|checkpoints| Arc::clone(&checkpoints.keys))
                        .or_else(|| self.resources.key_service())
                        .or_else(|| tokens::volatile(&configuration).then(|| Arc::new(rtdb_crypt::LocalKeyService::default()) as Arc<dyn rtdb_crypt::KeyService>));
                    admission.map(|admission| crate::serving::NativeServingAuthority { database_id, checkpoints, admission })
                }
                authority => authority,
            };
            let database_id = match (&native_authority, &serving) {
                (Some(authority), _) => authority.database_id,
                (None, Some(driver)) => driver.database_id(),
                (None, None) => *tokens.database_id().await?.as_bytes(),
            };
            // Open reads the newest RootPublish at or below the replica head, installs its catalog root and
            // replays at most `U` bytes of log above it, whatever the size of the database.
            let lineage_keys = rtdb_types::LineageKeys::of(&*self.resources.lineage_secrets()?.of(database_id)).await?;
            let recovered = rtdb_replication::open_from_root(&logs, database_id, PageCache::new(memory.scope_with_limit(CATALOG_PAGE_BYTES)), self.options.trie, FoldMetaLimits::default(), lineage_keys, replay, &cancellation).await?;
            #[cfg(feature = "checkpoint-bench")]
            eprintln!("RTDB_CHECKPOINT_RECOVERY_MEMORY {}", serde_json::json!({
                "database": &name,
                "database_allocated_bytes": memory.used_bytes(),
                "node_allocated_bytes": self.memory.used_bytes(),
                "node_limit_bytes": self.memory.limit_bytes(),
            }));
            let secondaries = recovered.partition.value().head()?.meta.attached_databases()
                .map(|(name, configuration)| (name.to_owned(), configuration.clone())).collect::<BTreeMap<_, _>>();
            let partition = Arc::clone(&recovered.partition);
            let opened_catalog = Arc::clone(&recovered.catalog);
            let progress = ProgressMonitor::new(recovered.progress.clone());
            let resolve = Arc::new(ResolveContext {
                footprint_grants: self.options.footprint_grants,
                decision_clock: self.decision_clock.clone(),
                write_event_origins: event_history || !read_only && matches!(&opened_logs.await_authority, crate::AwaitAuthority::Live { .. }),
                owned_witness_scope: match &opened_logs.await_authority {
                    crate::AwaitAuthority::Live { codec, .. } => Some(codec.scope()),
                    _ => None,
                },
                world_constraints: self.world_constraints.clone(),
                database: name.clone(), storage: Arc::clone(&storage), memory: Arc::clone(&memory),
                query_options: self.options.query.clone(),
                scan_accelerators: Arc::clone(&self.accelerators),
                path_extension: Some(Arc::new(rtdb_spatial::SpatialPathExtension)),
                cancellation: cancellation.clone(), default_tz: self.options.default_timezone.clone(), authorization: Arc::clone(&self.authorization),
                execution_observer: self.execution_observer.clone(), tracer: self.tracer.clone() });
            let query_cpu = placement_cpu.or_else(|| catalog.is_placed().then(|| Arc::new(rtdb_query::QueryCpu::default())));
            let effects = Arc::new(CatalogEffects { catalog, commands, primary: name == "xtdb" });
            let mut replication_options = self.options.replication.clone();
            replication_options.may_lead &= !read_only;
            replication_options.external_source = configuration.external_source.is_some();
            replication_options.assertion_interval = assertion_interval(configuration.log.as_ref(), replication_options.assertion_interval);
            // Native serving stamps its transactions on this clock, so it must be the one queries read at.
            let replication_clock = { let clock = Arc::clone(&self.clock); Arc::new(move || clock.now()) };
            let (replication, replica_driver) = ReplicationDriver::new_with_clock(replication_options, Arc::clone(&logs), recovered, progress, Arc::clone(&resolve), effects, cancellation.clone(), replication_clock)?;
            let snapshots: Arc<dyn SnapshotSource> = partition.clone();
            let mut builders = if read_only || sealed_local_erasure || self.options.artefact_threads == 0 { Vec::new() } else {
                let history = self.resources.table_history(&configuration)?;
                self.artefact_kinds.iter().map(|kind| {
                    let clock = Arc::clone(&self.clock);
                    Ok((Arc::clone(kind), kind.builder(ArtefactDatabase { name: name.clone(), store: Arc::clone(&resources.store), storage: Arc::clone(&storage), memory: Arc::clone(&self.memory),
                        history: history.clone(), clock: Arc::new(move || clock.now()) })?))
                }).collect::<Result<Vec<_>>>()?
            };
            let history = if event_history {
                let kind: Arc<dyn ArtefactKind> = Arc::new(rtdb_maintenance::EntityHistoryArtefacts);
                let clock = Arc::clone(&self.clock);
                let builder = kind.builder(ArtefactDatabase { name: name.clone(), store: Arc::clone(&resources.store),
                    storage: Arc::clone(&storage), memory: Arc::clone(&self.memory), history: None, clock: Arc::new(move || clock.now()) })?;
                builders.push((kind, Arc::clone(&builder)));
                Some(builder)
            } else { None };
            let search = builders.iter().find(|(_, builder)| builder.prepares_serving_search()).map(|(_, builder)| Arc::clone(builder));
            let prepares_local_interactive = history.is_none() && search.is_none();
            let mut replica_driver = if !prepares_local_interactive {
                replica_driver.with_serving_search(Arc::new(PrepareSearch { search, history }))
            } else { replica_driver };
            let publisher: Option<Arc<dyn CompactionPublisher>> = match (&self.compaction_relay, read_only) {
                _ if sealed_local_erasure || self.options.compaction_threads == 0 => None,
                (_, false) => Some(Arc::new(PublishCompaction { replication: replication.clone() })),
                (Some(relay), true) => Some(Arc::new(RelayCompaction { relay: Arc::clone(relay), database: name.clone() })),
                (None, true) => None,
            };
            let (compactor, compaction) = match publisher { None => (None, None), Some(publisher) => {
                let executor = Arc::new(TimedCompaction { executor: SegmentCompactor::new(Arc::clone(&resources.store), Arc::clone(&snapshots), Arc::clone(&self.memory), resources.storage_version, resources.storage_epoch, self.options.compaction.clone())?, observer: self.execution_observer.clone() });
                let catalogs = Arc::new(PartitionCatalog { partition: Arc::clone(&partition), opened: Arc::clone(&opened_catalog) });
                let (driver, handle) = CompactionDriver::new(catalogs, executor, publisher, self.options.compaction_threads, self.options.command_capacity, !self.options.automatic_compaction)?;
                let driver = match &self.compaction_slots {
                    Some(slots) => driver.with_job_slots(Arc::clone(slots)),
                    None => driver,
                };
                (Some(driver), Some(handle))
            } };
            let mut artefact_drivers = Vec::new();
            let mut artefacts = Vec::new();
            let mut live_artefacts = Vec::new();
            for (kind, builder) in builders {
                if builder.builds_live_pages() && !builder.prepares_serving_search() { live_artefacts.push(Arc::clone(&builder)); }
                let publisher = Arc::new(PublishArtefacts { replication: replication.clone() });
                let (driver, handle) = ArtefactDriver::new(Arc::clone(&snapshots), builder, publisher, (resources.storage_version, resources.storage_epoch), kind.name(), Arc::clone(&resources.store),
                    self.options.artefact_threads.max(1), self.options.command_capacity, self.options.automatic_artefacts)?;
                artefact_drivers.push(driver);
                artefacts.push(handle);
            }
            let source = if self.options.replication.enabled && self.options.replication.may_lead && !read_only {
                match &configuration.external_source { Some(source) => Some(self.external_factory(source)?.open(source, &name, Arc::clone(&io)).await?), None => None }
            } else { None };
            let ordered_worker = (!read_only && !sealed_local_erasure && self.options.replication.enabled && self.options.replication.may_lead).then(|| Arc::new(OrderedIndexCycleWorker {
                index: OrderedIndexMaintenance::new(name.clone(), Arc::clone(&storage), Arc::clone(&self.memory)),
                storage: Arc::clone(&storage),
                clock: Arc::clone(&self.clock),
                snapshots: Arc::clone(&snapshots),
            }));
            let ordered_cycle = ordered_worker.as_ref().map(|_| watch::channel(None).0);
            let mut maintenance_options = self.options.clone();
            if sealed_local_erasure { maintenance_options.automatic_gc = false; }
            let supervisor = MaintenanceSupervisor { replication: replication.clone(), compaction: compaction.clone(), artefacts: artefacts.clone(),
                options: maintenance_options, source, ordered_worker, ordered_cycle: ordered_cycle.clone() };
            let fragment_origin = resources.fragment_storage.map(|storage| rtdb_query::FragmentOrigin {
                storage, replica_epoch: logs.replica_epoch.0,
            });
            let mut default_native_handle = None;
            if let Some(authority) = &native_authority {
                let mut write_features = rtdb_replication::NATIVE_WRITE_FEATURES.to_vec();
                if sealed_local_erasure { return Err(local_erasure_unavailable()); }
                let handle = replica_driver.attach_native_serving(replication.clone(), authority.clone()).await?;
                if handle.supports_row_custody() && tokens.supports_persistent_custody() {
                    write_features.push(rtdb_tx::transact::ROW_CUSTODY);
                }
                default_native_handle = Some(handle.clone());
                serving = Some(Arc::new(crate::serving::default::DefaultServing {
                    handle, memory: Arc::clone(&self.memory), storage: Arc::clone(&storage),
                    clock: Arc::clone(&self.clock), tokens: Arc::clone(&tokens),
                    writable: !read_only && self.options.replication.may_lead, write_features,
                }));
            }
            static ATTACHMENTS: AtomicU64 = AtomicU64::new(0);
            let database = Arc::new(Database { attachment: ATTACHMENTS.fetch_add(1, Ordering::Relaxed), writes_event_history: event_history, protected_equality_epoch: uuid::Uuid::new_v4(), tokens, name, configuration, read_only, quarantine, partition, storage: files.unwrap_or(storage), resolve,
                installed_log: resources.installed_log, logs, replication, prepares_local_interactive, serving, log_native_sql, application_placement, placement_token, native_serving_authority: native_authority, default_native_handle,
                custody_provider: Default::default(), replica_read_index: opened_logs.replica_read_index,
                await_authority: opened_logs.await_authority,
                transaction_admission: RwLock::default(), submitted_bytes: AtomicU64::new(0),
                query_cpu, fragment_origin, compaction, artefacts, ordered_cycle, cancellation: cancellation.clone(), io: Arc::clone(&io) });
            let driver = DatabaseDriver { database: Arc::clone(&database), replication: replica_driver, compactor,
                artefacts: artefact_drivers, live_artefacts, supervisor, logs: opened_logs.drivers, log_cancellation };
            Ok(OpenedDatabase { database, driver, secondaries })
        });
        let opened = async {
            let hold = match (checkpoint_metadata, local_recovery) {
                (Some(hold), _) => Some(hold),
                (None, Some(store)) => Some(store.hold_recovery_open().await?),
                (None, None) => None,
            };
            match hold {
                Some(hold) => IoRegion::reading(rtdb_storage::HeldView::recovery(hold), assembly).await,
                None => assembly.await,
            }
        }.await;
        if opened.is_err() { io.close_and_wait().await; }
        opened
        }).await
    }
}

struct PrepareSearch { search: Option<Arc<dyn ArtefactBuilder>>, history: Option<Arc<dyn ArtefactBuilder>> }

#[async_trait::async_trait]
impl rtdb_replication::ServingSearchBuilder for PrepareSearch {
    async fn prepare(&self, snapshot: rtdb_index::Snapshot, cancellation: &CancellationToken) -> Result<Option<rtdb_index::ServingSearch>> {
        let Some(search) = &self.search else { return Ok(None); };
        search.prepare_serving_search(snapshot, cancellation).await
    }

    fn logs_deltas(&self) -> bool { self.search.as_ref().is_some_and(|search| search.logs_search_deltas()) }

    async fn prepare_delta(&self, snapshot: rtdb_index::Snapshot, write: Arc<rtdb_index::StagedWrite>, cancellation: &CancellationToken)
        -> Result<Option<rtdb_index::PreparedSearchDelta>> {
        let Some(search) = &self.search else { return Ok(None); };
        search.prepare_search_delta(snapshot, write, cancellation).await
    }

    async fn install_delta(&self, snapshot: rtdb_index::Snapshot, write: &rtdb_index::StagedWrite, delta: Option<rtdb_index::SearchDelta>, cancellation: &CancellationToken)
        -> Result<Option<rtdb_index::ServingSearch>> {
        let Some(search) = &self.search else { return Ok(None); };
        search.install_search_delta(snapshot, write, delta, cancellation).await
    }
}

pub(crate) struct DatabaseDriver {
    database: Arc<Database>,
    replication: ReplicationDriver,
    compactor: Option<CompactionDriver>,
    artefacts: Vec<ArtefactDriver>,
    live_artefacts: Vec<Arc<dyn rtdb_index::artefact::ArtefactBuilder>>,
    supervisor: MaintenanceSupervisor,
    logs: Vec<ResourceDriver>,
    log_cancellation: CancellationToken,
}

impl DatabaseDriver {
    pub async fn run(self) -> Result<()> {
        let mut logs = JoinSet::new();
        for driver in self.logs { logs.spawn(driver); }
        let mut tasks = JoinSet::new();
        tasks.spawn(self.replication.run());
        if let Some(compactor) = self.compactor { tasks.spawn(compactor.run(self.database.cancellation.clone())); }
        for lane in self.artefacts { tasks.spawn(lane.run(self.database.cancellation.clone())); }
        if !self.live_artefacts.is_empty() {
            let database = Arc::clone(&self.database);
            let builders = self.live_artefacts;
            tasks.spawn(async move {
                let mut applied = database.replication.watch_status();
                loop {
                    if database.cancellation.is_cancelled() { return Ok(()); }
                    let partition = database.partition.value();
                    for builder in &builders {
                        if let Err(error) = builder.build_live_pages(&partition, &database.cancellation).await
                            && !database.cancellation.is_cancelled() {
                            tracing::warn!("{} live search coverage: {error}", database.name);
                        }
                    }
                    tokio::select! {
                        _ = database.cancellation.cancelled() => return Ok(()),
                        result = applied.changed() => if result.is_err() { return Ok(()); },
                    }
                }
            });
        }
        tasks.spawn(self.supervisor.run(self.database.cancellation.clone()));
        let failure = tokio::select! {
            biased;
            _ = self.database.cancellation.cancelled() => None,
            result = tasks.join_next() => Some(component_exit(result)),
            result = logs.join_next(), if !logs.is_empty() => Some(component_exit(result)),
        };
        if let Some(error) = failure.as_ref().filter(|error| error.category != AnomalyCategory::Interrupted) {
            self.database.progress().ingestion_failed(error.clone());
        }
        self.database.cancel();
        let mut failure = failure;
        while let Some(result) = tasks.join_next().await {
            if let Err(error) = joined(result) { if failure.is_none() && error.category != AnomalyCategory::Interrupted { failure = Some(error); } }
        }
        self.log_cancellation.cancel();
        while let Some(result) = logs.join_next().await {
            if let Err(error) = joined(result) { if failure.is_none() { failure = Some(error); } }
        }
        if let Some(error) = failure { self.database.progress().ingestion_failed(error.clone()); Err(error) } else { Ok(()) }
    }
}

struct PublishCompaction { replication: ReplicationHandle }
/// Times each completed compaction job into `compactor.job.timer`; the reference stops its job timer only once the job returns.
struct TimedCompaction { executor: SegmentCompactor, observer: Option<Arc<dyn rtdb_observe::ExecutionObserver>> }
#[async_trait]
impl CompactionExecutor for TimedCompaction {
    async fn execute(&self, job: &CompactionJob, cancellation: &CancellationToken) -> Result<PublishRecord> {
        let started = std::time::Instant::now();
        let added = self.executor.execute(job, cancellation).await?;
        if let Some(observer) = &self.observer { observer.record_duration(rtdb_observe::ExecutionTimer::CompactorJob, started.elapsed()); }
        Ok(added)
    }
}

#[async_trait]
impl CompactionPublisher for PublishCompaction {
    async fn publish(&self, publication: PublishRecord) -> Result<Decision> {
        self.replication.term().ok_or_else(not_leading)?.publish(publication).await
    }
}

/// The catalog compaction plans over: the partition's installed head.
struct PartitionCatalog { partition: Arc<PartitionState>, opened: Arc<BoundedCatalog> }
impl CatalogSource for PartitionCatalog {
    fn catalog(&self) -> Arc<BoundedCatalog> {
        self.partition.value().head().map_or_else(|_| Arc::clone(&self.opened), |head| head.catalog)
    }
}
struct PublishArtefacts { replication: ReplicationHandle }
#[async_trait]
impl DerivedPublisher for PublishArtefacts {
    async fn publish_derived(&self, record: PublishRecord) -> Result<Decision> {
        self.replication.term().ok_or_else(not_leading)?.publish_derived(record).await
    }
}
struct TermRegion { term: Term, cancellation: CancellationToken, ordered: Option<CycleHandle>, tasks: JoinSet<Result<()>> }
impl TermRegion {
    async fn join(mut self) -> Result<()> {
        self.cancellation.cancel();
        let mut failure = None;
        while let Some(result) = self.tasks.join_next().await { if let Err(error) = joined(result) { if failure.is_none() { failure = Some(error); } } }
        failure.map_or(Ok(()), Err)
    }
}

struct OrderedIndexCycleWorker {
    index: OrderedIndexMaintenance,
    storage: Arc<BufferPool>,
    clock: Arc<dyn Clock>,
    snapshots: Arc<dyn SnapshotSource>,
}

#[async_trait]
impl CycleWorker for OrderedIndexCycleWorker {
    async fn collect(&self, cancellation: &CancellationToken) -> Result<()> {
        let partition = self.snapshots.snapshot();
        let snapshot = partition.snapshot();
        let read = DatabaseSnapshot::new(vec![partition.read(snapshot.clone())?], Arc::clone(&self.storage));
        let view = HeldView::catalog(self.storage.object_store().as_ref(), partition, snapshot.catalog_cut()).await?;
        IoRegion::reading(view, self.index.refresh(&snapshot, &read, || self.clock.now(), cancellation)).await
    }
}

struct MaintenanceSupervisor {
    replication: ReplicationHandle,
    compaction: Option<CompactionHandle>,
    artefacts: Vec<ArtefactHandle>,
    options: NodeOptions,
    source: Option<Box<dyn ExternalSource>>,
    ordered_worker: Option<Arc<OrderedIndexCycleWorker>>,
    ordered_cycle: Option<OrderedIndexCycle>,
}

impl MaintenanceSupervisor {
    async fn start_term(&mut self, handle: TermHandle, parent: &CancellationToken) -> Result<TermRegion> {
        let cancellation = parent.child_token();
        let source = match &mut self.source {
            Some(source) => Some(source.assign().await?), None => None,
        };
        let mut tasks = JoinSet::new();
        if let Some(source) = source {
            let term = handle.clone();
            let after = self.replication.progress().current().external_token;
            let status = self.replication.watch_status();
            let token = cancellation.clone();
            tasks.spawn(async move { source.run(term, after, status, token).await });
        }
        let ordered = if let Some(worker) = &self.ordered_worker {
            let worker: Arc<dyn CycleWorker> = worker.clone();
            let (driver, handle) = CycleDriver::new(worker, self.options.automatic_artefacts, self.options.command_capacity)?;
            tasks.spawn(driver.run(cancellation.clone()));
            handle.signal();
            Some(handle)
        } else { None };
        if let Some(cycle) = &self.ordered_cycle { cycle.send_replace(ordered.clone()); }
        Ok(TermRegion { term: handle.term(), cancellation, ordered, tasks })
    }
    async fn run(mut self, cancellation: CancellationToken) -> Result<()> {
        let mut status = self.replication.watch_status();
        let mut region: Option<TermRegion> = None;
        let mut adopted = None;
        let result = loop {
            if cancellation.is_cancelled() { break Ok(()); }
            let current = status.borrow_and_update().clone();
            let term = match current.role { Role::Leading(term) => Some(term), _ => None };
            if region.as_ref().map(|region| region.term) != term {
                if let Some(cycle) = &self.ordered_cycle { cycle.send_replace(None); }
                if let Some(previous) = region.take() { if let Err(error) = previous.join().await { if !cancellation.is_cancelled() && error.category != AnomalyCategory::Interrupted { break Err(error); } } }
                if let Some(handle) = self.replication.term() {
                    tokio::select! {
                        biased;
                        _ = cancellation.cancelled() => break Ok(()),
                        changed = status.changed() => { if changed.is_err() { break Err(closed()); } continue; }
                        started = self.start_term(handle, &cancellation) => match started {
                            Ok(next) => region = Some(next),
                            Err(error) => break Err(error),
                        },
                    }
                }
            }
            let next = Some(current.flush_cuts);
            if next != adopted {
                adopted = next;
                if let Some(compaction) = &self.compaction { compaction.signal_block(); }
                for lane in &self.artefacts { lane.signal_block(); }
                if let Some(ordered) = region.as_ref().and_then(|region| region.ordered.as_ref()) { ordered.signal(); }
            }
            tokio::select! {
                biased;
                _ = cancellation.cancelled() => break Ok(()),
                changed = status.changed() => if changed.is_err() { break Err(closed()); },
                result = async { region.as_mut().expect("guarded term region").tasks.join_next().await }, if region.is_some() => break Err(component_exit(result)),
            }
        };
        if let Some(cycle) = &self.ordered_cycle { cycle.send_replace(None); }
        if let Some(region) = region { let drained = region.join().await; if result.is_ok() && !cancellation.is_cancelled() { return drained; } }
        result
    }
}

fn joined(result: std::result::Result<Result<()>, tokio::task::JoinError>) -> Result<()> { result.map_err(|error| Anomaly::fault("rtdb.node/driver-panic", error.to_string()))? }
fn component_exit(result: Option<std::result::Result<Result<()>, tokio::task::JoinError>>) -> Anomaly {
    match result { Some(result) => joined(result).err().unwrap_or_else(|| Anomaly::fault("rtdb.node/driver-ended", "A database driver ended before shutdown")), None => Anomaly::fault("rtdb.node/driver-missing", "A database has no running drivers") }
}
fn closed() -> Anomaly { Anomaly::new(AnomalyCategory::Interrupted, "xtdb/database-closed", "Database is closed") }

/// As the reference's election driver times assertions off the log: a remote log's append-to-visibility time
/// needs ten times an in-process log's interval.
fn assertion_interval(log: Option<&database_config::Log>, in_process: Duration) -> Duration {
    match log {
        None | Some(database_config::Log::InMemoryLog(_) | database_config::Log::LocalLog(_)) => in_process,
        Some(_) => in_process.saturating_mul(10),
    }
}

#[cfg(test)]
mod assertion_interval_tests {
    use super::*;
    use std::time::Duration;
    #[test]
    fn remote_logs_assert_ten_times_less_often_than_in_process_logs() {
        let base = Duration::from_millis(100);
        assert_eq!(assertion_interval(None, base), base);
        assert_eq!(assertion_interval(Some(&database_config::Log::InMemoryLog(Default::default())), base), base);
        assert_eq!(assertion_interval(Some(&database_config::Log::LocalLog(Default::default())), base), base);
        assert_eq!(assertion_interval(Some(&database_config::Log::OtherLog(Default::default())), base), Duration::from_secs(1));
    }
}

fn not_leading() -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, rtdb_types::NOT_HELD, "This node does not lead the database's writer term")
}

/// The decoded catalog leaves one database keeps resident.
const CATALOG_PAGE_BYTES: usize = 64 << 20;

fn local_erasure_unavailable() -> Anomaly {
    Anomaly::unsupported("rtdb/local-erasure-provider", "Sealed Local erasure requires its original Native serving and log providers")
}
