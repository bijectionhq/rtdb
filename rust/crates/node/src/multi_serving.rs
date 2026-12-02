use std::future::Future;
use std::{collections::BTreeSet, net::IpAddr, sync::{Arc, OnceLock, Weak}, time::Duration};

use async_trait::async_trait;
use rtdb_crypt::tokens::TokenAuthority;
use rtdb_db::{ChangeHistory, MultiDatabase, NativeCheckpointInstallation, NativeDependentCarrier, NativeDependentOriginal, PinnedExport, Role, ServingAuthority, WritePipeline};
use rtdb_index::branches::{BranchCut, BranchEffect, BranchIndex, BranchWrite};
use rtdb_index::branches::store::{KeyRange, StorePage, StoreRead, StoreWriterClaim, StoreWriterHandoff, sizes::StorageSizes};
use rtdb_tx::transact::{
    CustodyGroupId, CustodyWriterFence, PHYSICAL_ERASURE, ROW_CUSTODY, Receipt, Transact, TrustedCustodyCommand, workload,
};
use rtdb_types::{
    Anomaly, AnomalyCategory, AnomalyKind, EntityId, MemoryBudget, MemoryReservation, Result, TableRef, Timestamp,
    rtdb_v1::{
        At, Basis, ClaimEvidence, ClaimScope, Layer, MAIN_BRANCH, ManagedCheckpointReservation, ManagedCheckpointTarget,
        NativeCheckpointCustody, NativeCheckpointMember, NativeCustodyFence, NativeDependentCustodyDisposition,
        NativeDependentCustodyEnrollment, NativeDependentCustodyOrder, NativeDependentCustodyScope, NativeDependentRead, NativeDependentSourceGeneration, PinnedCheckpointIdentity,
    },
};
use tokio::{sync::Mutex, time::Instant};
use tokio_util::sync::CancellationToken;

use crate::serving::{
    ChangeGroup, ChangeOrder, ChangePage, Changes, FamilyReviewSelection, QuerySource, QueryView, ROW_VISIBILITY,
    ServingDriver, ServingScope, StoreReadTurn, StoreVersionHoldKey, StoreVersionHoldReply, StoreVersionHoldRequest,
    StoreChangedKeys, StoreChanges, StoreWatch, StoreWatchResult, TimedStoreAppend, TimedStoreReceipt,
    WorkloadReadCut, append_change_rows,
};
use crate::{Database, DatabaseCatalog};

mod ranked;
mod read_fence;
mod sql_runs;
mod view_cache;
mod work_gate;
pub use ranked::MaintenanceSchedule;
pub use work_gate::WriterWorkGate;

pub(crate) struct MultiSqlDelivery {
    pub(crate) catalog: Arc<DatabaseCatalog>,
    pub(crate) attachment: Weak<Database>,
    pub(crate) generation: Option<u64>,
    pub(crate) groups: BTreeSet<CustodyGroupId>,
}

#[async_trait]
impl rtdb_query::QueryDeliveryGuard for MultiSqlDelivery {
    async fn check(&self, cancellation: &CancellationToken) -> Result<()> {
        let attachment = self.attachment.upgrade().ok_or_else(interrupted)?;
        self.catalog.with_current_attachment(&attachment, || Ok(()))?;
        let driver = attachment.serving_driver().ok_or_else(interrupted)?;
        driver.check_read_delivery(self.generation, &self.groups, cancellation).await?;
        self.catalog.with_current_attachment(&attachment, || Ok(()))
    }

    async fn release_permit(&self, cancellation: &CancellationToken) -> Result<Option<rtdb_storage::sealing::ReleasePermit>> {
        let attachment = self.attachment.upgrade().ok_or_else(interrupted)?;
        self.catalog.with_current_attachment(&attachment, || Ok(()))?;
        let driver = attachment.serving_driver().ok_or_else(interrupted)?;
        let permit = driver.release_read(self.generation, &self.groups, cancellation).await?;
        self.catalog.with_current_attachment(&attachment, || Ok(permit))
    }
}

#[async_trait]
impl rtdb_storage::sealing::PlaintextReleaseCheck for MultiSqlDelivery {
    async fn require_current(&self) -> Result<()> {
        rtdb_query::QueryDeliveryGuard::check(self, &CancellationToken::new()).await
    }
}

enum ServingAccess {
    Unscoped,
    Activated(Arc<dyn ServingAuthority>),
    Offline,
}

impl ServingAccess {
    fn activation(&self) -> Option<&dyn ServingAuthority> {
        match self {
            Self::Activated(authority) => Some(authority.as_ref()),
            _ => None,
        }
    }
}

struct FreshViewReply {
    index: BranchIndex,
    generation: u64,
    checkpoint: Option<Arc<rtdb_db::SqlCheckpoint>>,
}

pub struct MultiServing {
    database: Arc<Mutex<MultiDatabase>>,
    generations: rtdb_db::GenerationChecker,
    writes: WritePipeline,
    incarnation: [u8; 16],
    access: ServingAccess,
    funded: OnceLock<rtdb_db::FundedServing>,
    tokens: TokenAuthority,
    features: Vec<&'static str>,
    memory: Arc<MemoryBudget>,
    placement_cpu: Option<Arc<rtdb_query::QueryCpu>>,
    route: Option<Arc<dyn MultiWriteRoute>>,
    ranked_schedule: Mutex<Option<Instant>>,
    reclaimed_page_keys: OnceLock<()>,
    work_gate: Option<Arc<WriterWorkGate>>,
    residence_gate: Option<WriterWorkGate>,
    sql_runs: sql_runs::SqlRuns,
    fresh_views: view_cache::FreshViewCoalescer<Arc<FreshViewReply>>,
    snapshot_cache: view_cache::SnapshotCache,
}

pub struct MultiFollower {
    serving: Arc<MultiServing>,
    owner: Arc<()>,
}

#[derive(Debug)]
pub struct FollowerStoreDelivery {
    basis: Basis,
    generation: u64,
    owner: Weak<()>,
}

impl FollowerStoreDelivery {
    pub fn include(&mut self, other: Self) -> Result<()> {
        if !self.owner.ptr_eq(&other.owner) || self.generation != other.generation
            || self.basis.incarnation() != other.basis.incarnation()
        {
            return Err(interrupted());
        }
        self.basis = self.basis.min(other.basis);
        Ok(())
    }
}

pub struct MultiFollowerProgress {
    pub applied_position: u64,
    pub retained_from: Basis,
    pub writer_head: Basis,
    pub writer_head_position: u64,
}

impl MultiFollower {
    pub fn matches_driver(&self, driver: &dyn ServingDriver) -> bool {
        std::ptr::addr_eq(Arc::as_ptr(&self.serving) as *const dyn ServingDriver, driver)
    }

    pub fn supports_ranked_ivf(&self) -> bool {
        self.serving.supports_ranked_ivf()
    }

    pub async fn read_store(
        &self, read: StoreRead, at: At, now: Timestamp, cancellation: &CancellationToken,
    ) -> Result<(StorePage, FollowerStoreDelivery)> {
        self.serving.serve(async {
            cancellation.run_until_cancelled(async {
                let at = self.confirmed(at).await?;
                let database = self.serving.database.lock().await;
                let (index, generation) = database.follower_view(&self.owner)?;
                require_plain_follower(&index)?;
                if let At::Exactly(basis) = at {
                    index.cut(At::AtLeast(basis))?;
                }
                let page = index.view(rtdb_types::rtdb_v1::MAIN_BRANCH, at, Layer::Merged, now)?.store_page(&read)?;
                database.check_follower_store_basis(&self.owner, page.cut.basis, std::slice::from_ref(&read.range)).await?;
                database.check_generation(generation).await?;
                let delivery = FollowerStoreDelivery { basis: page.cut.basis, generation, owner: Arc::downgrade(&self.owner) };
                Ok((page, delivery))
            }).await.ok_or_else(interrupted)?
        }).await
    }

    pub async fn check_store_delivery(
        &self, delivery: &FollowerStoreDelivery, ranges: &[KeyRange], cancellation: &CancellationToken,
    ) -> Result<()> {
        self.serving.serve(async {
            cancellation.run_until_cancelled(async {
                if !delivery.owner.ptr_eq(&Arc::downgrade(&self.owner)) {
                    return Err(interrupted());
                }
                let database = self.serving.database.lock().await;
                let (index, generation) = database.follower_view(&self.owner)?;
                require_plain_follower(&index)?;
                if generation != delivery.generation
                    || index.head().basis.incarnation() != delivery.basis.incarnation()
                {
                    return Err(interrupted());
                }
                database.check_follower_store_basis(&self.owner, delivery.basis, ranges).await?;
                database.check_generation(generation).await
            }).await.ok_or_else(interrupted)?
        }).await
    }

    pub async fn watch_store(&self, watch: &StoreWatch, cancellation: &CancellationToken) -> Result<(StoreWatchResult, FollowerStoreDelivery)> {
        {
            let (index, _) = self.serving.database.lock().await.follower_view(&self.owner)?;
            require_plain_follower(&index)?;
        }
        let (result, generation) = self.serving.watch_store_with_generation(watch, cancellation).await?;
        let delivery = FollowerStoreDelivery { basis: watch.after, generation, owner: Arc::downgrade(&self.owner) };
        self.check_store_delivery(&delivery, &watch.ranges, cancellation).await?;
        Ok((result, delivery))
    }

    pub async fn changed_store_keys(&self, changes: &StoreChanges, cancellation: &CancellationToken) -> Result<(StoreChangedKeys, FollowerStoreDelivery)> {
        {
            let (index, _) = self.serving.database.lock().await.follower_view(&self.owner)?;
            require_plain_follower(&index)?;
        }
        let (page, generation) = self.serving.changed_store_keys_with_generation(changes, cancellation).await?;
        let delivery = FollowerStoreDelivery { basis: changes.after, generation, owner: Arc::downgrade(&self.owner) };
        self.check_store_delivery(&delivery, changes.ranges(), cancellation).await?;
        Ok((page, delivery))
    }

    pub async fn query_ranked_ivf(&self, source: QuerySource, target: &crate::serving::ranked_ivf::Target,
        now: Timestamp, observe_progress: bool, cancellation: &CancellationToken,
    ) -> Result<(QueryView, crate::serving::ranked_ivf::Catalog, Option<MultiFollowerProgress>)> {
        if !self.supports_ranked_ivf() { return Err(crate::serving::ranked_ivf::unsupported()); }
        let (view, catalog) = self.serving.ranked_query(source, target, now, Some(&self.owner), cancellation).await?;
        let progress = self.progress(view.cut, observe_progress, cancellation).await?;
        Ok((view, catalog, progress))
    }

    pub async fn query_ranked_artefacts(&self, database: &str, source: QuerySource, now: Timestamp,
        observe_progress: bool, cancellation: &CancellationToken,
    ) -> Result<(QueryView, Option<MultiFollowerProgress>)> {
        let view = self.serving.ranked_artefacts(database, source, now, Some(&self.owner), cancellation).await?;
        let progress = self.progress(view.cut, observe_progress, cancellation).await?;
        Ok((view, progress))
    }

    async fn progress(&self, cut: BranchCut, observe: bool, cancellation: &CancellationToken)
        -> Result<Option<MultiFollowerProgress>> {
        self.serving.serve(async {
            if !observe { return Ok(None); }
            cancellation.run_until_cancelled(async {
                let mut database = self.serving.database.lock().await;
                let (index, _) = database.follower_view(&self.owner)?;
                let applied_position = index.applied_position(cut)?;
                let retained_from = index.oldest_retained_cut().basis;
                let (writer_head, writer_head_position) = database.follower_writer_head(&self.owner).await?;
                if writer_head.incarnation() != cut.basis.incarnation() || writer_head_position < applied_position {
                    return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb/follower-progress-unavailable", "The writer head does not cover the selected follower cut"));
                }
                Ok(Some(MultiFollowerProgress { applied_position, retained_from, writer_head, writer_head_position }))
            }).await.ok_or_else(interrupted)?
        }).await
    }

    pub async fn query(
        &self, at: At, now: Timestamp, observe_progress: bool, cancellation: &CancellationToken,
    ) -> Result<(QueryView, Option<MultiFollowerProgress>)> {
        let view = self.query_view(at, now, cancellation).await?;
        let progress = self.progress(view.cut, observe_progress, cancellation).await?;
        Ok((view, progress))
    }

    /// Select a locally retained snapshot for an assigned exact scope.
    pub async fn retained_view(
        &self, basis: Basis, now: Timestamp, cancellation: &CancellationToken,
    ) -> Result<QueryView> {
        self.query_view(At::Exactly(basis), now, cancellation).await
    }

    async fn query_view(
        &self, at: At, now: Timestamp, cancellation: &CancellationToken,
    ) -> Result<QueryView> {
        self.serving.serve(async {
            cancellation.run_until_cancelled(async {
                let at = self.confirmed(at).await?;
                let (index, generation) = self.serving.database.lock().await.follower_view(&self.owner)?;
                require_plain_follower(&index)?;
                match at {
                    At::Exactly(basis) => { index.cut(At::AtLeast(basis))?; }
                    At::Latest | At::AtLeast(_) => (),
                    _ => return Err(Anomaly::unsupported("rtdb/follower-source", "The follower selects Latest, AtLeast or Exactly")),
                }
                let view = index.view(rtdb_types::rtdb_v1::MAIN_BRANCH, at, Layer::Merged, now).map_err(|error| {
                    if error.is(AnomalyKind::UnknownBasis) {
                        Anomaly::new(AnomalyCategory::NotFound, "rtdb/cursor-expired", "The replica has no retained exact cut at this basis")
                    } else { error }
                })?;
                let cut = view.cut();
                let key = view_cache::SnapshotCacheKey {
                    branch: rtdb_types::rtdb_v1::MAIN_BRANCH.into(),
                    cut,
                    layer: Layer::Merged,
                    generation,
                    erased: index.last_erased(),
                };
                let snapshot = self.serving.snapshot_cache.get_or_build(key, &self.serving.memory, || {
                    rtdb_query::branch_snapshot(&view, &self.serving.memory)
                }).await?;
                Ok(QueryView {
                    snapshot, cut, claim: None, custody_groups: BTreeSet::new(),
                    custody_contributors: Some(BTreeSet::new()), scoped_source_basis: None, key_generation: Some(generation),
                })
            }).await.ok_or_else(interrupted)?
        }).await
    }

    pub async fn check_delivery(&self, basis: Basis, generation: u64, now: Timestamp, cancellation: &CancellationToken) -> Result<()> {
        self.serving.serve(async {
            cancellation.run_until_cancelled(async {
                let database = self.serving.database.lock().await;
                let (index, _) = database.follower_view(&self.owner)?;
                require_plain_follower(&index)?;
                index.view(rtdb_types::rtdb_v1::MAIN_BRANCH, At::Exactly(basis), Layer::Merged, now)?;
                database.check_generation(generation).await
            }).await.ok_or_else(interrupted)?
        }).await
    }

    pub async fn check_retained_delivery(&self, generation: u64, cancellation: &CancellationToken) -> Result<()> {
        self.serving.serve(async {
            cancellation.run_until_cancelled(async {
                let database = self.serving.database.lock().await;
                let (index, _) = database.follower_view(&self.owner)?;
                require_plain_follower(&index)?;
                database.check_generation(generation).await
            }).await.ok_or_else(interrupted)?
        }).await
    }
}

fn require_plain_follower(index: &BranchIndex) -> Result<()> {
    index.require_local_custody()?;
    if index.has_custody_groups() || index.has_visibility_history() {
        return Err(Anomaly::unsupported("rtdb/follower-plain", "The follower requires a plain Multi database"));
    }
    Ok(())
}

pub struct ManagedCheckpointRead<'a> {
    pub generation: u64,
    pub branch: &'a str,
    pub table: &'a TableRef,
    pub id: &'a EntityId,
    pub carrier: &'a [u8],
}

/// A trusted host binds each provider to one private catalog reservation.
#[async_trait::async_trait]
pub trait ManagedCheckpointProvider: Send + Sync {
    async fn install(&self, export: &PinnedExport, destination: &MultiServing) -> Result<Basis>;
    async fn recover_installation(&self, destination: &MultiServing) -> Result<Basis>;
    async fn require_read(&self, destination: &Arc<MultiServing>, read: ManagedCheckpointRead<'_>) -> Result<()>;
    async fn release_source(&self, source: &MultiServing) -> Result<()>;
}

/// The runtime mounts the original source authority for one source incarnation.
pub trait ManagedCheckpointSource: Send + Sync {
    fn bind<'a>(
        &'a self,
        reservation: ManagedCheckpointReservation,
        cancellation: &'a CancellationToken,
    ) -> Result<Box<dyn ManagedCheckpointProvider + 'a>>;
}

/// The host can route an already authorized write to the node appointed for this incarnation.
#[async_trait]
pub trait MultiWriteRoute: Send + Sync {
    async fn forward(
        &self, incarnation: [u8; 16], request: &Transact, admission: MultiWriteAdmission<'_>,
    ) -> Result<Option<Receipt>>;

    async fn forward_workload(&self, _incarnation: [u8; 16], _request: workload::Request)
        -> Result<workload::Reply> {
        Err(Anomaly::unsupported("rtdb/managed-workload-route", "The host has no managed workload peer route"))
    }
}

pub enum MultiWriteAdmission<'a> {
    Ordinary(Option<&'a ServingScope>),
    CustodyResponse,
}

impl MultiServing {
    async fn transaction_status(
        &self, key: &[u8], mode: rtdb_tx::transact::ReceiptMode, cancellation: &CancellationToken,
    ) -> Result<Receipt> {
        let point = self.database.lock().await.accepts_checkpoint_status();
        self.serve_transaction(point, Some(cancellation), async {
            cancellation.run_until_cancelled(async {
                if point { self.writes.tx_status_in_mode(key, mode).await }
                else { self.recovered_database().await?.tx_status_in_mode(key, mode).await }
            }).await.ok_or_else(interrupted)?
        }).await
    }

    async fn recovered_database(&self) -> Result<tokio::sync::MutexGuard<'_, MultiDatabase>> {
        loop {
            let database = self.database.lock().await;
            if !database.needs_cold_recovery() { return Ok(database); }
            drop(database);
            self.writes.prepare_state().await?;
        }
    }

    async fn changed_store_keys_with_generation(&self, changes: &StoreChanges, cancellation: &CancellationToken) -> Result<(StoreChangedKeys, u64)> {
        self.serve_after_recovery(Some(cancellation), async {
            cancellation.run_until_cancelled(async {
                let mut database = self.recovered_database().await?;
                let history = database.fresh_history_since(Some(changes.after)).await?;
                history.index.require_local_custody()?;
                if history.index.has_custody_groups() || history.index.has_visibility_history() {
                    return Err(Anomaly::unsupported("rtdb.store/unsupported", "The ordered-bytes store serves only an unlabelled database"));
                }
                history.index.view(MAIN_BRANCH, At::Latest, Layer::Merged, history.now)?;
                history.index.require_store_closure_ready(changes.ranges())?;
                let floor = Basis::new(self.incarnation, history.after_floor);
                let head = Basis::new(self.incarnation, history.through);
                let start = history.groups.partition_point(|group| group.cut.basis <= changes.after);
                let groups = history.groups[start..].iter().map(|group| (group.cut.basis, group.effects.len(), group.store_keys()));
                Ok((changes.page(floor, head, groups)?, history.generation))
            }).await.ok_or_else(interrupted)?
        }).await
    }

    async fn watch_store_with_generation(&self, watch: &StoreWatch, cancellation: &CancellationToken) -> Result<(StoreWatchResult, u64)> {
        self.serve_after_recovery(Some(cancellation), async {
            cancellation.run_until_cancelled(async {
                let mut applied = self.database.lock().await.watch_applied();
                loop {
                    applied.mark_seen();
                    {
                        let mut database = self.recovered_database().await?;
                        let history = database.fresh_history_since(Some(watch.after)).await?;
                        history.index.require_local_custody()?;
                        if history.index.has_custody_groups() || history.index.has_visibility_history() {
                            return Err(Anomaly::unsupported("rtdb.store/unsupported", "The ordered-bytes store serves only an unlabelled database"));
                        }
                        let floor = Basis::new(self.incarnation, history.after_floor);
                        let through = Basis::new(self.incarnation, history.through);
                        history.index.view(MAIN_BRANCH, At::Latest, Layer::Merged, history.now)?;
                        history.index.require_store_closure_ready(&watch.ranges)?;
                        let result = watch.inspect(history.store_touches, floor, through)?;
                        if result.touched.is_some() || Instant::now() >= watch.deadline {
                            return Ok((result, history.generation));
                        }
                    }
                    applied.changed(watch.deadline).await?;
                }
            }).await.ok_or_else(interrupted)?
        }).await
    }

    async fn serve<T>(&self, operation: impl Future<Output = Result<T>>) -> Result<T> {
        let _admitted = self.work_gate.as_ref().map(|gate| gate.enter()).transpose()?;
        self.serve_owned(operation).await
    }

    async fn serve_after_recovery<T>(
        &self, cancellation: Option<&CancellationToken>, operation: impl Future<Output = Result<T>>,
    ) -> Result<T> {
        let _admitted = self.work_gate.as_ref().map(|gate| gate.enter()).transpose()?;
        if self.database.lock().await.needs_cold_recovery() {
            self.serve_owned(async { Ok(()) }).await?;
            let prepare = self.writes.prepare_state();
            match cancellation {
                Some(cancel) => cancel.run_until_cancelled(prepare).await.ok_or_else(interrupted)??,
                None => prepare.await?,
            }
        }
        self.serve_owned(operation).await
    }

    async fn serve_owned<T>(&self, operation: impl Future<Output = Result<T>>) -> Result<T> {
        let _residence = self.residence_gate.as_ref().map(WriterWorkGate::enter).transpose()?;
        self.serve_authorized(operation).await
    }

    async fn serving_permit(&self) -> Result<Option<rtdb_db::ServingPermit>> {
        if let Some(application) = self.funded.get() {
            return application.acquire().await.map(Some);
        }
        match &self.access {
            ServingAccess::Activated(authority) => authority.acquire().await.map(Some),
            ServingAccess::Unscoped => Ok(None),
            ServingAccess::Offline => Err(Anomaly::new(
                AnomalyCategory::Unavailable,
                "rtdb/activation-fenced",
                "The commissioned database is open for offline operations",
            )),
        }
    }

    async fn serve_authorized<T>(&self, operation: impl Future<Output = Result<T>>) -> Result<T> {
        let permit = self.serving_permit().await?;
        let timing = permit.as_ref().map(|permit| (std::time::Instant::now(), permit.remaining().ok()));
        let result = operation.await?;
        if let Some(permit) = permit
            && let Err(error) = permit.check()
        {
            if self.funded.get().is_some() {
                self.serving_permit().await?;
                return Ok(result);
            }
            if let Some((started, initial_window)) = timing {
                tracing::debug!(incarnation = %uuid::Uuid::from_bytes(self.incarnation),
                    ?initial_window, elapsed_micros = started.elapsed().as_micros(),
                    "Activation grant elapsed during the serving turn");
            }
            return Err(error);
        }
        Ok(result)
    }

    fn require_unmanaged_effects(&self) -> Result<()> {
        if !matches!(self.access, ServingAccess::Unscoped) || self.funded.get().is_some() {
            return Err(Anomaly::unsupported(
                "rtdb/activation-effects",
                "This operation requires an effect provider commissioned for database activation",
            ));
        }
        Ok(())
    }

    pub async fn assign_follower(self: &Arc<Self>) -> Result<MultiFollower> {
        let owner = Arc::new(());
        let mut database = self.database.lock().await;
        database.assign_follower(&owner).await?;
        let (index, _) = database.follower_view(&owner)?;
        require_plain_follower(&index)?;
        Ok(MultiFollower { serving: Arc::clone(self), owner })
    }

    pub async fn restored_checkpoint_basis(&self, manifest_digest: [u8; 32]) -> Result<Option<Basis>> {
        self.database.lock().await.restored_checkpoint_basis(manifest_digest).await
    }

    pub async fn portable_backup(&self) -> Result<rtdb_db::PortableBackup> {
        self.recovered_database().await?.portable_backup().await
    }

    pub async fn install_portable_backup(&self, backup: rtdb_db::VerifiedBackup) -> Result<rtdb_db::InstalledBackup> {
        self.database.lock().await.install_portable_backup(backup).await
    }

    /// Installs the backup and writes the recovery custody `Hold` for `operation` beside the restored checkpoint.
    pub async fn install_portable_backup_holding_journal(
        &self, backup: rtdb_db::VerifiedBackup, operation: uuid::Uuid,
    ) -> Result<rtdb_db::InstalledBackup> {
        self.database.lock().await.install_portable_backup_holding_journal(backup, operation).await
    }

    pub async fn installed_backup(&self) -> Result<Option<rtdb_db::InstalledBackup>> {
        self.database.lock().await.installed_backup().await
    }

    /// The journal holds this database has applied and not released.
    pub async fn active_journal_holds(&self) -> Vec<[u8; 16]> {
        self.database.lock().await.journal_holds()
    }

    /// Releases the journal hold `id` as one writer turn, and reports whether it was active.
    pub async fn release_journal_hold(&self, id: [u8; 16]) -> Result<bool> {
        self.writes.release_journal_hold(id).await
    }

    pub async fn pin_managed_checkpoint(
        &self, pin: uuid::Uuid, basis: Basis, target: ManagedCheckpointTarget,
        require_unbound: impl Future<Output = Result<()>> + Send,
    ) -> Result<PinnedCheckpointIdentity> {
        let mut database = self.database.lock().await;
        // The reservation check and pin share the writer lock with release, so a stale retry cannot repin.
        require_unbound.await?;
        database.pin_managed_checkpoint(pin, basis, target).await
    }

    pub async fn require_managed_checkpoint_writer(&self) -> Result<()> {
        self.database.lock().await.require_managed_checkpoint_writer().await
    }

    pub async fn has_native_checkpoint_custody(&self) -> Result<bool> {
        let mut database = self.recovered_database().await?;
        let index = database.fresh_index().await?;
        index.require_local_custody()?;
        Ok(index.has_custody_groups())
    }

    pub async fn claim_native_checkpoint_copy(&self, reservation: ManagedCheckpointReservation) -> Result<NativeCheckpointCustody> {
        self.database.lock().await.claim_native_checkpoint_copy(reservation).await
    }

    pub async fn restore_native_checkpoint(&self, export: &PinnedExport, custody: &NativeCheckpointCustody) -> Result<Basis> {
        Ok(self.database.lock().await.restore_native_checkpoint(export, custody).await?.basis)
    }

    pub async fn record_native_checkpoint_drain(&self, installed: NativeCheckpointInstallation) -> Result<()> {
        self.database.lock().await.record_native_checkpoint_drain(installed).await
    }

    pub async fn native_dependent_custody(
        &self, scope: NativeDependentCustodyScope,
    ) -> Result<Option<(NativeDependentCustodyEnrollment, Option<NativeDependentCustodyDisposition>)>> {
        Ok(self.recovered_database().await?.fresh_index().await?.native_dependent_custody(scope)?
            .map(|(enrollment, disposition)| (enrollment.clone(), disposition.cloned())))
    }

    pub async fn native_dependent_custody_roster(&self, scope: NativeDependentCustodyScope) -> Result<Vec<NativeCheckpointMember>> {
        self.recovered_database().await?.fresh_index().await?.native_dependent_custody_roster(scope)
    }

    pub async fn require_native_dependent_publication(&self, reservation: ManagedCheckpointReservation, basis: Basis) -> Result<()> {
        self.recovered_database().await?.fresh_index().await?.require_native_dependent_publication(reservation, basis)
    }

    pub async fn require_native_dependent_fence(&self, scope: NativeDependentCustodyScope, fence: &NativeCustodyFence) -> Result<()> {
        self.database.lock().await.require_native_dependent_fence(scope, fence).await
    }

    pub async fn native_dependent_custody_status(&self, scope: NativeDependentCustodyScope, fence: &NativeCustodyFence) -> Result<Option<Receipt>> {
        self.database.lock().await.native_dependent_custody_status(scope, fence).await
    }

    pub async fn record_native_dependent_custody(&self, order: NativeDependentCustodyOrder) -> Result<Receipt> {
        self.database.lock().await.record_native_dependent_custody(order).await
    }

    pub async fn record_native_dependent_in_generation(
        &self, order: NativeDependentCustodyOrder, expected: Option<NativeDependentSourceGeneration>,
    ) -> Result<Receipt> {
        self.database.lock().await.record_native_dependent_in_generation(order, expected).await
    }

    pub async fn native_dependent_source_generation(&self, scope: NativeDependentCustodyScope) -> Result<NativeDependentSourceGeneration> {
        self.database.lock().await.native_dependent_source_generation(scope).await
    }

    pub async fn native_checkpoint_installation(&self, reservation: ManagedCheckpointReservation) -> Result<NativeCheckpointInstallation> {
        self.database.lock().await.native_checkpoint_installation(reservation).await
    }

    pub async fn native_dependent_original(
        &self,
        custody: &NativeCheckpointCustody,
        read: &NativeDependentRead,
        writer: &CustodyWriterFence,
    ) -> Result<NativeDependentOriginal> {
        self.require_native_copy_readable(custody).await?;
        self.database.lock().await.native_dependent_original(custody, read, writer).await
    }

    pub async fn native_dependent_carrier(
        &self, custody: &NativeCheckpointCustody, read: &NativeDependentRead,
        writer: &CustodyWriterFence, binding: [u8; 32],
    ) -> Result<NativeDependentCarrier> {
        self.require_native_copy_readable(custody).await?;
        self.database.lock().await.native_dependent_carrier(custody, read, writer, binding).await
    }

    async fn require_native_copy_readable(&self, custody: &NativeCheckpointCustody) -> Result<()> {
        let vault = self.tokens.custody_vault();
        for &(group, _) in &custody.groups {
            vault.check_readable(group).await?;
        }
        Ok(())
    }

    pub async fn native_checkpoint_forward(&self, reservation: ManagedCheckpointReservation) -> Result<Option<(NativeCheckpointCustody, Option<Basis>)>> {
        let (index, generation) = self.recovered_database().await?.fresh_view().await?;
        self.database.lock().await.check_generation(generation).await?;
        Ok(index.native_checkpoint_forward(reservation)?.map(|(custody, terminal)| (custody.clone(), terminal)))
    }

    pub async fn check_native_export_read(&self, custody: &NativeCheckpointCustody, destination: Basis, group: CustodyGroupId, occurrence: [u8; 32]) -> Result<()> {
        let (index, generation) = self.recovered_database().await?.fresh_view().await?;
        index.check_native_export_read(custody, destination, group, occurrence)?;
        let vault = self.tokens.custody_vault();
        for &(group, _) in &custody.groups { vault.check_readable(group).await?; }
        let mut database = self.recovered_database().await?;
        database.fresh_index().await?.check_native_export_read(custody, destination, group, occurrence)?;
        database.check_generation(generation).await
    }

    pub async fn open_managed_checkpoint(&self, reservation: ManagedCheckpointReservation) -> Result<PinnedExport> {
        self.database.lock().await.open_managed_checkpoint(reservation).await
    }

    pub async fn prepare_managed_checkpoint(&self, reservation: ManagedCheckpointReservation) -> Result<()> {
        self.database.lock().await.require_managed_checkpoint_destination(reservation).await
    }

    pub async fn restore_managed_checkpoint(&self, export: &PinnedExport, reservation: ManagedCheckpointReservation) -> Result<BranchCut> {
        self.database.lock().await.restore_managed_checkpoint(export, reservation).await
    }

    pub async fn managed_checkpoint_view(&self, reservation: ManagedCheckpointReservation) -> Result<(Basis, BranchIndex, u64)> {
        self.database.lock().await.require_managed_checkpoint_restore(reservation).await
    }

    pub async fn release_managed_checkpoint(&self, reservation: ManagedCheckpointReservation) -> Result<()> {
        self.database.lock().await.release_managed_checkpoint(reservation).await
    }

    pub fn with_placement_cpu_limit(mut self, millis_per_second: u64) -> Result<Self> {
        self.placement_cpu = Some(rtdb_query::QueryCpu::limited(millis_per_second)?);
        Ok(self)
    }

    pub(crate) fn placement_budget(&self) -> Option<(&Arc<MemoryBudget>, &Arc<rtdb_query::QueryCpu>)> {
        self.placement_cpu.as_ref().map(|cpu| (&self.memory, cpu))
    }

    pub fn query_budget(&self) -> (Arc<MemoryBudget>, Option<Arc<rtdb_query::QueryCpu>>) {
        (Arc::clone(&self.memory), self.placement_cpu.clone())
    }

    pub fn placement_usage(&self) -> (u64, u64, u64) {
        let cpu = self.placement_cpu.as_ref().map_or(0, |cpu| cpu.recent_millis());
        let replay = self.database.try_lock().ok().and_then(|database| database.retained_journal_bytes()).unwrap_or_default();
        (self.memory.peak_bytes() as u64, cpu, replay)
    }

    pub fn new(database: MultiDatabase, memory: Arc<MemoryBudget>) -> Self {
        let database = database.with_manifest_budget(Arc::clone(&memory)).with_sql_checkpoints(Arc::clone(&memory));
        let incarnation = database.incarnation();
        let funded = database.funded_serving().map_or_else(OnceLock::new, OnceLock::from);
        let access = match database.serving_authority() {
            Some(authority) => ServingAccess::Activated(authority),
            None if database.activation_required() => ServingAccess::Offline,
            None => ServingAccess::Unscoped,
        };
        let tokens = database.token_authority();
        let mut features = database.write_features().to_vec();
        if !matches!(access, ServingAccess::Unscoped) || funded.get().is_some() {
            features.retain(|&feature| feature != PHYSICAL_ERASURE && feature != ROW_CUSTODY);
        }
        features.extend([
            "query", "query.track", "query.page", rtdb_types::rtdb_v1::QUERY_WRITTEN_BASIS,
            "query.linearizable", "branch.local-layer", "changes", "changes.progress-only", "transact", "tx-status",
            "sql.history", "sql.search", "sql.search-table", "sql.nearest-table", "sql.cosine-distance",
            rtdb_types::rtdb_v1::CLEAR_RANK_INPUT, rtdb_types::rtdb_v1::RANKED_ARTEFACT_READINESS,
        ]);
        let generations = database.generation_checker();
        let database = Arc::new(Mutex::new(database));
        let writes = WritePipeline::start(Arc::clone(&database));
        Self {
            incarnation,
            access,
            funded,
            tokens,
            features,
            database,
            generations,
            writes,
            memory,
            placement_cpu: None,
            route: None,
            ranked_schedule: Mutex::new(None),
            reclaimed_page_keys: OnceLock::new(),
            work_gate: None,
            residence_gate: None,
            sql_runs: sql_runs::SqlRuns::default(),
            fresh_views: view_cache::FreshViewCoalescer::default(),
            snapshot_cache: view_cache::SnapshotCache::default(),
        }
    }

    pub fn with_writer_work_gate(mut self, gate: Option<Arc<WriterWorkGate>>) -> Self {
        self.work_gate = gate;
        self
    }

    pub fn with_public_serving_authority(mut self, authority: Arc<dyn ServingAuthority>) -> Self {
        self.access = ServingAccess::Activated(authority);
        self
    }

    pub async fn ordered_writer_identity(&self) -> Option<rtdb_db::OrderedWriterIdentity> {
        self.database.lock().await.ordered_writer_identity()
    }

    pub async fn pin_commissioning_proposer(&self, proposer: [u8; 32]) -> Result<()> {
        self.database.lock().await.pin_commissioning_proposer(proposer)
    }

    pub async fn order_writer_roster(&self, operation: u128, roster: rtdb_db::WriterRoster) -> Result<()> {
        self.database.lock().await.order_writer_roster(operation, roster).await
    }

    pub async fn enable_application_funding(&self, commitment: [u8; 32]) -> Result<()> {
        let mut database = self.database.lock().await;
        let admission = database.enable_funded_application_writer(commitment).await?;
        let _ = self.funded.set(admission);
        Ok(())
    }

    pub fn application_funding(&self) -> Option<[u8; 32]> {
        self.funded.get().map(rtdb_db::FundedServing::commitment)
    }

    pub fn application_funding_closed(&self) -> bool {
        self.funded.get().is_some_and(rtdb_db::FundedServing::is_closed)
    }

    pub async fn confirm_application_serving(&self) -> Result<()> {
        self.funded.get().ok_or_else(interrupted)?.acquire().await?.check()
    }

    pub async fn confirm_application_writer(&self) -> Result<u64> {
        let epoch = self.funded.get().ok_or_else(interrupted)?.writer_epoch().await?;
        if self.local_writer_epoch().await != Some(epoch) {
            return Err(Anomaly::new(AnomalyCategory::Unavailable, crate::NOT_HELD, "This node does not hold the current application writer grant"));
        }
        Ok(epoch)
    }

    pub fn with_residence_gate(mut self) -> Self {
        self.residence_gate = Some(WriterWorkGate::default());
        self
    }

    pub async fn drain_residence(&self) -> Result<()> {
        let gate = self.residence_gate.as_ref().ok_or_else(interrupted)?;
        gate.close();
        gate.wait_drained().await;
        self.snapshot_cache.clear();
        Ok(())
    }

    pub async fn close_residence(&self) -> Result<()> {
        self.drain_residence().await?;
        self.shutdown_writer().await
    }

    pub fn with_write_route(mut self, route: Arc<dyn MultiWriteRoute>) -> Self {
        self.route = Some(route);
        self
    }

    async fn fresh_view_coalesced(&self, sql: bool, at: At) -> Result<Arc<FreshViewReply>> {
        let fresh = Box::pin(self.fresh_views.run(sql, |want_checkpoint| {
            Box::pin(async move {
                let mut database = self.recovered_database().await?;
                let (index, generation) = database.fresh_view().await?;
                let checkpoint = if want_checkpoint {
                    database.sql_checkpoint(&self.memory)?.map(Arc::new)
                } else {
                    None
                };
                Ok(Arc::new(FreshViewReply { index, generation, checkpoint }))
            })
        })).await;
        match (at, fresh) {
            (At::Exactly(basis) | At::AtLeast(basis), Err(error)) if error.code == "rtdb/journal-unavailable" => {
                let mut database = self.recovered_database().await?;
                let (index, generation) = database.published_basis_view(basis, error).await?;
                let checkpoint = if sql { database.sql_checkpoint(&self.memory)?.map(Arc::new) } else { None };
                Ok(Arc::new(FreshViewReply { index, generation, checkpoint }))
            }
            (_, result) => result,
        }
    }

    async fn open_query_view(
        &self, mut source: QuerySource, track: bool, sql: bool, now: Timestamp, cancellation: &CancellationToken,
    ) -> Result<(QueryView, Option<Arc<rtdb_storage::cache::BufferPool>>)> {
        if let Some(authority) = self.access.activation() {
            source.at = match source.at {
                At::AtLeast(basis) if basis.incarnation() != self.incarnation => At::AtLeast(cancellation.run_until_cancelled(
                    authority.translate_read_floor(basis)
                ).await.ok_or_else(interrupted)??),
                At::Exactly(basis) if basis.incarnation() != self.incarnation => At::Exactly(cancellation.run_until_cancelled(
                    authority.translate_exact_basis(basis)
                ).await.ok_or_else(interrupted)??),
                at => at,
            };
        }
        if sql && source.branch == MAIN_BRANCH && source.layer == Layer::Merged {
            let cold = self.serve(async {
                cancellation.run_until_cancelled(async {
                    let mut database = self.database.lock().await;
                    let Some((snapshot, storage, cut, generation)) = database.cold_sql_snapshot(source.at, now, &self.memory).await? else {
                        return Ok(None);
                    };
                    drop(database);
                    self.generations.check(generation).await?;
                    Ok(Some((QueryView {
                        snapshot, cut, claim: None, custody_groups: BTreeSet::new(),
                        custody_contributors: Some(BTreeSet::new()), scoped_source_basis: None,
                        key_generation: Some(generation),
                    }, Some(storage))))
                }).await.ok_or_else(interrupted)?
            }).await?;
            if let Some(cold) = cold { return Ok(cold); }
        }
        self.serve_after_recovery(Some(cancellation), async {
            cancellation.run_until_cancelled(async {
                let reply = if sql && source.at == At::Linearizable {
                    let (index, generation, checkpoint) = self.writes.confirmed_sql_view(&self.memory).await?;
                    Arc::new(FreshViewReply { index, generation, checkpoint: checkpoint.map(Arc::new) })
                } else {
                    if source.at == At::Linearizable { self.confirm_linearizable().await?; }
                    self.fresh_view_coalesced(sql, source.at).await?
                };
                let index = &reply.index;
                let generation = reply.generation;
                index.require_local_custody()?;
                let at = if source.at == At::Linearizable { At::Latest } else { source.at };
                let cut = index.view(&source.branch, at, source.layer, now)?.cut();
                let mut storage = None;
                let custody = index.has_custody_groups();
                let (snapshot, custody_groups, custody_contributors) = if custody {
                    self.snapshot_cache.clear();
                    if sql { self.sql_runs.invalidate().await; }
                    let view = index.view(&source.branch, at, source.layer, now)?;
                    crate::serving::custody::snapshot(&view, &self.memory, &self.tokens.custody_vault()).await?
                } else {
                    if sql && reply.checkpoint.is_none() { self.sql_runs.invalidate().await; }
                    let mounted = if let Some(checkpoint) = &reply.checkpoint
                        && cut == index.head() && source.branch == MAIN_BRANCH && source.layer == Layer::Merged
                    {
                        if let Some((primary, backing)) = self.sql_runs.open(checkpoint, &self.memory, cancellation).await? {
                            let view = index.view(&source.branch, at, source.layer, now)?;
                            let suffix = rtdb_query::branch_sql_suffix(&view, &self.memory, checkpoint.cut.basis, &checkpoint.changed)?;
                            storage = Some(backing);
                            Some(suffix.with_primary_base(&primary))
                        } else { None }
                    } else { None };
                    let snapshot = match mounted {
                        Some(snapshot) => {
                            self.snapshot_cache.clear();
                            snapshot
                        }
                        None if !index.has_visibility_history() => {
                            let key = view_cache::SnapshotCacheKey {
                                branch: source.branch.clone(),
                                cut,
                                layer: source.layer,
                                generation,
                                erased: index.last_erased(),
                            };
                            if let Some(hit) = self.snapshot_cache.lookup(&key) {
                                hit
                            } else {
                                let _building = self.snapshot_cache.lock_build().await;
                                if let Some(hit) = self.snapshot_cache.lookup(&key) {
                                    hit
                                } else {
                                    self.snapshot_cache.clear();
                                    let view = index.view(&source.branch, at, source.layer, now)?;
                                    let snapshot = rtdb_query::branch_snapshot(&view, &self.memory)?;
                                    self.snapshot_cache.store(key, &snapshot, &self.memory);
                                    snapshot
                                }
                            }
                        }
                        None => {
                            self.snapshot_cache.clear();
                            let view = index.view(&source.branch, at, source.layer, now)?;
                            rtdb_query::branch_snapshot(&view, &self.memory)?
                        }
                    };
                    (snapshot, BTreeSet::new(), Some(BTreeSet::new()))
                };
                drop(reply);
                let claim = if track {
                    Some(self.tokens.seal_claim(&ClaimEvidence {
                        scope: ClaimScope { branch: source.branch, basis: cut.basis, layer: source.layer },
                        footprint: Default::default(),
                    }).await?)
                } else {
                    None
                };
                self.generations.check(generation).await?;
                Ok((QueryView {
                    snapshot, cut, claim, custody_groups, custody_contributors,
                    scoped_source_basis: None, key_generation: Some(generation),
                }, storage))
            }).await.ok_or_else(interrupted)?
        }).await
    }

    async fn serve_transaction<T>(
        &self, point: bool, cancellation: Option<&CancellationToken>,
        operation: impl Future<Output = Result<T>>,
    ) -> Result<T> {
        if point {
            let _admitted = self.work_gate.as_ref().map(|gate| gate.enter()).transpose()?;
            let _residence = self.residence_gate.as_ref().map(WriterWorkGate::enter).transpose()?;
            self.serve_authorized(async { Ok(()) }).await?;
            let receipt = operation.await?;
            self.serve_authorized(async { Ok(receipt) }).await
        } else {
            self.serve_after_recovery(cancellation, operation).await
        }
    }

    /// Applies the authorized request only under this node's active writer lease.
    /// Peer ingress calls this entry point and cannot submit a second forwarding attempt.
    pub async fn transact_local(
        &self, mut request: Transact, scope: Option<ServingScope>,
    ) -> Result<Receipt> {
        let checkpoint = request.store_append().is_some() && rtdb_types::dst_trace::dev_checkpoint_matches(&request.key);
        let point = scope.is_none() && self.database.lock().await.accepts_checkpoint_point(&request);
        let receipt = self.serve_transaction(point, None, async {
            require_ordinary_request(&request)?;
            if request.uses_custody() || request.uses_erasure() {
                self.require_unmanaged_effects()?;
            }
            if let Some(scope) = scope {
                return self.writes.transact_scoped(request, scope.labels, scope.receipt_namespace).await;
            }
            if request.uses_custody() && self.features().contains(&ROW_CUSTODY) {
                crate::serving::custody::prepare(&mut request, &self.tokens.custody_vault()).await?;
            }
            self.writes.transact(request).await
        }).await?;
        if checkpoint && !receipt.replayed && receipt.outcome == rtdb_tx::transact::Outcome::Then
            && self.checkpoint_journal(1).await?.is_none()
        {
            return Err(Anomaly::fault("rtdb.dst/checkpoint", "The selected Store append did not install a checkpoint"));
        }
        Ok(receipt)
    }

    async fn transact_routed(
        &self, request: Transact, scope: Option<ServingScope>, cancellation: &CancellationToken,
    ) -> Result<Receipt> {
        if self.route.is_none() {
            return cancellation.run_until_cancelled(self.transact_local(request, scope)).await.ok_or_else(interrupted)?;
        }
        let point = scope.is_none() && self.database.lock().await.accepts_checkpoint_point(&request);
        self.serve_transaction(point, Some(cancellation), async {
            require_ordinary_request(&request)?;
            if request.uses_custody() || request.uses_erasure() {
                self.require_unmanaged_effects()?;
            }
            cancellation.run_until_cancelled(async {
                if let Some(route) = &self.route
                    && let Some(receipt) = route.forward(
                        self.incarnation, &request, MultiWriteAdmission::Ordinary(scope.as_ref()),
                    ).await?
                {
                    return Ok(receipt);
                }
                self.transact_local(request, scope).await
            }).await.ok_or_else(interrupted)?
        }).await
    }

    /// Accepts only the narrow ordered response-release command from an admitted peer.
    pub async fn managed_workload_local(&self, request: workload::Request) -> Result<workload::Reply> {
        self.require_unmanaged_effects()?;
        self.serve_after_recovery(None, async {
            if matches!(&request.operation, workload::Operation::Submit {
                authority: workload::Authority::OriginalFamilyWrite { .. } | workload::Authority::ProvisionBranch { .. }, ..
            } | workload::Operation::Status { family: workload::Family::OriginalFamilyWrite, .. }
                | workload::Operation::Settle { family: workload::Family::OriginalFamilyWrite, .. }) {
                return Err(workload::denied());
            }
            self.writes.workload(request).await
        }).await
    }

    pub async fn submit_response_local(&self, request: Transact) -> Result<Receipt> {
        self.require_unmanaged_effects()?;
        self.serve_after_recovery(None, async {
            if !request.is_response_release() {
                return Err(crate::serving::custody_release::release_unavailable());
            }
            self.writes.transact(request).await
        }).await
    }

    pub async fn replay_follower(&self) -> Result<()> {
        self.recovered_database().await?.fresh_index().await?;
        Ok(())
    }

    pub async fn tick(&self, assignment: &dyn rtdb_db::WriterAssignment) -> Result<Role> {
        let database = uuid::Uuid::from_bytes(self.incarnation);
        self.serve_owned(self.writes.tick(rtdb_db::Assigned::resolve(assignment, database))).await
    }

    pub async fn tick_starting_writer(&self, assignment: &dyn rtdb_db::WriterAssignment) -> Result<Role> {
        let _residence = self.residence_gate.as_ref().map(WriterWorkGate::enter).transpose()?;
        let database = uuid::Uuid::from_bytes(self.incarnation);
        self.writes.tick(rtdb_db::Assigned::resolve(assignment, database)).await
    }

    pub async fn shutdown_writer(&self) -> Result<()> {
        self.writes.shutdown().await
    }

    pub async fn shutdown_writer_for_handoff(&self, hold: [u8; 16]) -> Result<rtdb_db::ReleasedHolding> {
        self.writes.shutdown_for_handoff(hold).await
    }

    pub async fn previous_holding_release(&self, hold: [u8; 16]) -> Result<Option<rtdb_db::ReleasedHolding>> {
        self.database.lock().await.previous_holding_release(hold).await
    }

    pub async fn settle_released_holding(&self, release: rtdb_db::ReleasedHolding) -> Result<()> {
        self.writes.settle_released_holding(release).await
    }

    pub async fn confirm_released_holding(&self, hold: [u8; 16]) -> Result<rtdb_db::ReleasedHolding> {
        self.recovered_database().await?.confirm_released_holding(hold).await
    }

    pub async fn local_writer_epoch(&self) -> Option<u64> {
        match self.database.lock().await.role() {
            Role::Follower => None,
            Role::Writer(epoch) => Some(epoch.0),
        }
    }

    pub async fn watch_applied(&self) -> rtdb_db::AppliedWatch {
        self.database.lock().await.watch_applied()
    }

    pub async fn next_deadline(&self, assignment: &dyn rtdb_db::WriterAssignment) -> Option<Duration> {
        self.database.lock().await.next_deadline(assignment)
    }

    pub async fn is_writer(&self) -> bool {
        matches!(self.database.lock().await.role(), Role::Writer(_))
    }

    pub async fn retire_deployment(&self) -> Result<rtdb_db::DeploymentRetirement> {
        self.require_unmanaged_effects()?;
        self.writes.retire_deployment().await
    }

    pub async fn deployment_retirement(&self) -> Result<Option<rtdb_db::DeploymentRetirement>> {
        self.database.lock().await.deployment_retirement().await
    }
}

#[async_trait]
impl ServingDriver for MultiServing {
    fn incarnation(&self) -> [u8; 16] {
        self.incarnation
    }

    fn token_authority(&self) -> Option<TokenAuthority> { Some(self.tokens.clone()) }

    async fn apply_token_key_rotation(&self, generation: u64, unreadable_by: i64) -> Result<()> {
        self.require_unmanaged_effects()?;
        self.serve(async {
            self.database.lock().await.finish_token_rotation(generation, unreadable_by).await
        }).await
    }

    async fn destroy_retired_token_key(&self, generation: u64) -> Result<()> {
        self.require_unmanaged_effects()?;
        self.serve(async {
            self.database.lock().await.destroy_retired_token_key(generation).await
        }).await
    }

    async fn export_checkpoint(&self, pin: uuid::Uuid, basis: Basis, until: Option<Timestamp>, cancellation: &CancellationToken) -> Result<Vec<u8>> {
        self.require_unmanaged_effects()?;
        self.serve(async {
            cancellation.run_until_cancelled(self.writes.export(pin, basis, until)).await.ok_or_else(interrupted)?
        }).await
    }

    async fn open_checkpoint_export(&self, ticket: Vec<u8>, cancellation: &CancellationToken) -> Result<rtdb_db::PinnedExport> {
        self.require_unmanaged_effects()?;
        self.serve(async {
            cancellation.run_until_cancelled(self.writes.open_export(ticket)).await.ok_or_else(interrupted)?
        }).await
    }

    async fn release_checkpoint_export(&self, ticket: Vec<u8>, cancellation: &CancellationToken) -> Result<()> {
        self.require_unmanaged_effects()?;
        self.serve(async {
            cancellation.run_until_cancelled(self.writes.release_export(ticket)).await.ok_or_else(interrupted)?
        }).await
    }

    async fn restore_checkpoint(&self, export: rtdb_db::PinnedExport, cancellation: &CancellationToken) -> Result<BranchCut> {
        self.require_unmanaged_effects()?;
        self.serve(async {
            cancellation.run_until_cancelled(self.writes.restore(export)).await.ok_or_else(interrupted)?
        }).await
    }

    fn features(&self) -> &[&str] {
        &self.features
    }

    fn supports_row_visibility(&self) -> bool { true }

    fn supports_ranked_ivf(&self) -> bool { cfg!(feature = "search") }

    async fn query_ranked_ivf(&self, source: QuerySource, target: &crate::serving::ranked_ivf::Target,
        now: Timestamp, cancellation: &CancellationToken) -> Result<(QueryView, crate::serving::ranked_ivf::Catalog)> {
        self.serve_after_recovery(Some(cancellation), async {
            if !self.supports_ranked_ivf() { return Err(crate::serving::ranked_ivf::unsupported()); }
            self.ranked_query(source, target, now, None, cancellation).await
        }).await
    }

    async fn query_ranked_artefacts(&self, database: &str, source: QuerySource, now: Timestamp,
        cancellation: &CancellationToken) -> Result<QueryView> {
        self.serve_after_recovery(Some(cancellation), async {
            self.ranked_artefacts(database, source, now, None, cancellation).await
        }).await
    }

    async fn query_scoped(&self, source: QuerySource, track: bool, now: Timestamp,
                          scope: &ServingScope, cancellation: &CancellationToken) -> Result<QueryView> {
        self.serve_after_recovery(Some(cancellation), async {
            cancellation.run_until_cancelled(async {
                let deadline = Instant::now() + Duration::from_secs(30);
                let mut applied = self.database.lock().await.watch_applied();
                loop {
                    applied.mark_seen();
                    let (index, generation) = self.recovered_database().await?.fresh_view().await?;
                    index.require_local_custody()?;
                    let vault = index.has_custody_groups().then(|| self.tokens.custody_vault());
                    match scope.query(&index, source.clone(), now, &self.memory, vault.as_ref()).await {
                        Ok((mut view, raw)) => {
                            if track {
                                view.claim = Some(self.tokens.issuer().await?.seal_scoped_claim(raw, &scope.labels).await?);
                            }
                            self.database.lock().await.check_generation(generation).await?;
                            view.key_generation = Some(generation);
                            return Ok(view);
                        }
                        Err(error) if error.is(AnomalyKind::BasisAhead) && Instant::now() < deadline => {
                            applied.changed(deadline).await?;
                        }
                        Err(error) => return Err(error),
                    }
                }
            }).await.ok_or_else(interrupted)?
        }).await
    }

    async fn managed_workload(&self, request: workload::Request,
                              cancellation: &CancellationToken) -> Result<workload::Reply> {
        self.require_unmanaged_effects()?;
        self.serve(async {
            cancellation.run_until_cancelled(async {
                let local = self.managed_workload_local(request.clone()).await;
                if local.as_ref().err().is_some_and(|error| error.is(AnomalyKind::NoWriter))
                    && let Some(route) = &self.route
                {
                    return route.forward_workload(self.incarnation, request).await;
                }
                local
            }).await.ok_or_else(interrupted)?
        }).await
    }

    async fn managed_original_family(&self, request: workload::Request,
                                     cancellation: &CancellationToken) -> Result<workload::Reply> {
        self.require_unmanaged_effects()?;
        self.serve(async {
            match &request.operation {
                workload::Operation::ReadRoot { .. }
                | workload::Operation::Submit {
                    authority: workload::Authority::OriginalFamilyWrite { .. } | workload::Authority::ProvisionBranch { .. }, ..
                }
                | workload::Operation::Status { family: workload::Family::OriginalFamilyWrite, .. } => {}
                _ => return Err(workload::denied()),
            }
            cancellation.run_until_cancelled(self.writes.workload(request)).await.ok_or_else(interrupted)?
        }).await
    }

    async fn query_original_family_review(&self, source: QuerySource, review: FamilyReviewSelection,
        now: Timestamp, cancellation: &CancellationToken) -> Result<QueryView> {
        self.serve(async {
            let At::Exactly(basis) = source.at else { return Err(workload::denied()); };
            if source.layer != Layer::Merged || basis < review.created {
                return Err(workload::denied());
            }
            cancellation.run_until_cancelled(async {
                let (index, generation) = self.recovered_database().await?.fresh_view().await?;
                index.require_local_custody()?;
                if index.has_visibility_history() { return Err(workload::denied()); }
                workload::require_family_branch(&index, &source.branch, review.created, now)?;
                let view = index.view(&source.branch, At::Exactly(basis), Layer::Merged, now)?;
                let (_, _, selected) = index.custody_review_at(&source.branch, basis, review.valid_at, review.group, review.selected)?;
                let target = &selected.target;
                let event = view.row(&target.table, &target.id, review.valid_at).ok_or_else(workload::denied)?;
                if view.custody_event_contributor(&target.table, event) != Some((review.group, review.selected)) {
                    return Err(workload::denied());
                }
                let snapshot = rtdb_query::branch_family_review_snapshot(&view, &self.memory, &target.table, event)?;
                self.database.lock().await.check_generation(generation).await?;
                Ok(QueryView {
                    snapshot, cut: view.cut(), claim: None, scoped_source_basis: None,
                    custody_groups: BTreeSet::from([review.group]), key_generation: Some(generation),
                    custody_contributors: Some(BTreeSet::from([(review.group, review.selected)])),
                })
            }).await.ok_or_else(interrupted)?
        }).await
    }

    async fn transact_scoped(&self, request: Transact, scope: ServingScope,
                             cancellation: &CancellationToken) -> Result<Receipt> {
        self.transact_routed(request, Some(scope), cancellation).await
    }

    async fn managed_appointment_ready(&self, appointment: &workload::ManagedAppointment) -> Result<bool> {
        self.require_unmanaged_effects()?;
        self.recovered_database().await?.managed_appointment_ready(appointment).await
    }

    async fn managed_appointment_status(
        &self, appointment: &workload::ManagedAppointment, key: &[u8], cancellation: &CancellationToken,
    ) -> Result<Receipt> {
        self.serve_after_recovery(Some(cancellation), async {
            cancellation.run_until_cancelled(async {
                self.recovered_database().await?.managed_appointment_status(appointment, key).await
            }).await.ok_or_else(interrupted)?
        }).await
    }

    async fn tx_status_scoped(&self, key: &[u8], scope: &ServingScope,
                              cancellation: &CancellationToken) -> Result<Receipt> {
        self.serve_after_recovery(Some(cancellation), async {
            cancellation.run_until_cancelled(async {
                self.recovered_database().await?.tx_status_scoped(key, scope.transaction_scope()).await
            }).await.ok_or_else(interrupted)?
        }).await
    }

    async fn changes_scoped(&self, request: Changes, scope: &ServingScope,
                            cancellation: &CancellationToken) -> Result<ChangePage> {
        self.serve_after_recovery(Some(cancellation), async {
            cancellation.run_until_cancelled(async {
                let start = Instant::now();
                let mut applied = self.database.lock().await.watch_applied();
                loop {
                    applied.mark_seen();
                    let (index, generation) = self.recovered_database().await?.fresh_view().await?;
                    index.require_local_custody()?;
                    let mut page = scope.changes(&index, &request)?;
                    let remaining = request.wait.saturating_sub(start.elapsed());
                    if !page.groups.is_empty() || request.until.is_some() && page.complete || remaining.is_zero() {
                        self.database.lock().await.check_generation(generation).await?;
                        page.key_generation = Some(generation);
                        if index.has_custody_groups() {
                            return crate::serving::custody::open_changes(&index, &self.tokens.custody_vault(), page).await;
                        }
                        return Ok(page);
                    }
                    applied.changed(Instant::now() + remaining).await?;
                }
            }).await.ok_or_else(interrupted)?
        }).await
    }

    async fn query(
        &self, source: QuerySource, track: bool, now: Timestamp, cancellation: &CancellationToken,
    ) -> Result<QueryView> {
        self.open_query_view(source, track, false, now, cancellation).await.map(|(view, _)| view)
    }

    async fn query_sql(&self, source: QuerySource, now: Timestamp, cancellation: &CancellationToken)
        -> Result<(QueryView, Option<Arc<rtdb_storage::cache::BufferPool>>)> {
        self.open_query_view(source, false, true, now, cancellation).await
    }

    async fn read_store(
        &self, read: rtdb_index::branches::store::StoreRead, at: At, now: Timestamp, cancellation: &CancellationToken,
    ) -> Result<rtdb_index::branches::store::StorePage> {
        self.serve_after_recovery(Some(cancellation), async {
            cancellation.run_until_cancelled(async {
                if at == At::Linearizable { self.confirm_linearizable().await?; }
                let (index, generation) = self.recovered_database().await?.fresh_view().await?;
                if index.has_custody_groups() || index.has_visibility_history() {
                    return Err(Anomaly::unsupported("rtdb.store/unsupported", "The ordered-bytes store serves only an unlabelled database"));
                }
                let at = if at == At::Linearizable { At::Latest } else { at };
                let page = index.view(rtdb_types::rtdb_v1::MAIN_BRANCH, at, Layer::Merged, now)?.store_page(&read)?;
                self.database.lock().await.check_generation(generation).await?;
                Ok(page)
            }).await.ok_or_else(interrupted)?
        }).await
    }

    async fn check_local_store_basis(&self, basis: Basis, ranges: &[KeyRange], cancellation: &CancellationToken, turn: Option<&StoreReadTurn>) -> Result<()> {
        self.serve_after_recovery(Some(cancellation), async {
            cancellation.run_until_cancelled(async {
                self.writes.check_local_store_basis(basis, ranges, turn).await
            }).await.ok_or_else(interrupted)?
        }).await
    }

    async fn enter_local_store_read(&self, at: At, cancellation: &CancellationToken) -> Result<Option<StoreReadTurn>> {
        self.serve_after_recovery(Some(cancellation), async {
            cancellation.run_until_cancelled(async {
                self.recovered_database().await?.enter_local_store_read(at).await.map(Some)
            }).await.ok_or_else(interrupted)?
        }).await
    }

    async fn enter_local_store_watch(&self, after: Basis, cancellation: &CancellationToken) -> Result<Option<StoreReadTurn>> {
        self.serve_after_recovery(Some(cancellation), async {
            cancellation.run_until_cancelled(async {
                self.recovered_database().await?.enter_local_store_watch(after).await.map(Some)
            }).await.ok_or_else(interrupted)?
        }).await
    }

    async fn enter_held_store_read(
        &self, at: At, retention_window: bool, reader: [u8; 32], hold: StoreVersionHoldKey, receiver: rtdb_format::journal::StoreWatchReceiver, cancellation: &CancellationToken,
    ) -> Result<StoreReadTurn> {
        cancellation.run_until_cancelled(self.serve_after_recovery(Some(cancellation), self.writes.enter_held_store_read(at, retention_window, reader, hold, receiver)))
            .await.ok_or_else(interrupted)?
    }

    async fn enter_held_store_watch(
        &self, after: Basis, reader: [u8; 32], hold: StoreVersionHoldKey, receiver: rtdb_format::journal::StoreWatchReceiver, cancellation: &CancellationToken,
    ) -> Result<StoreReadTurn> {
        cancellation.run_until_cancelled(self.serve_after_recovery(Some(cancellation), self.writes.enter_held_store_watch(after, reader, hold, receiver)))
            .await.ok_or_else(interrupted)?
    }

    async fn store_sizes(&self, epoch: Option<u64>, now: Timestamp, cancellation: &CancellationToken) -> Result<StorageSizes> {
        self.serve_after_recovery(Some(cancellation), async {
            cancellation.run_until_cancelled(async {
                let (index, generation) = self.recovered_database().await?.fresh_view().await?;
                let sizes = crate::serving::store_size_snapshot(index, epoch, now, cancellation).await?;
                self.database.lock().await.check_generation(generation).await?;
                Ok(sizes)
            }).await.ok_or_else(interrupted)?
        }).await
    }

    async fn supports_store_purge_floor(&self) -> bool {
        self.serve(async { Ok(self.is_writer().await) }).await.unwrap_or(false)
    }

    async fn supports_store_version_holds(&self) -> bool {
        self.supports_store_purge_floor().await
    }

    async fn store_version_hold(
        &self, reader: [u8; 32], request: StoreVersionHoldRequest, cancellation: &CancellationToken,
    ) -> Result<StoreVersionHoldReply> {
        cancellation.run_until_cancelled(self.serve_after_recovery(Some(cancellation), self.writes.store_version_hold(reader, request)))
            .await.ok_or_else(interrupted)?
    }

    async fn publish_store_purge_floor(
        &self, since: Basis, keep_from: u64, retention_micros: i64, reads: Vec<KeyRange>, writer: StoreWriterClaim,
        memory: Arc<MemoryReservation>, cancellation: &CancellationToken,
    ) -> Result<()> {
        cancellation.run_until_cancelled(self.serve_after_recovery(Some(cancellation),
            self.writes.publish_store_purge_floor(since, keep_from, retention_micros, reads, Some(writer), memory),
        )).await.ok_or_else(interrupted)?
    }

    async fn query_workload_root(
        &self, source: QuerySource, cut: WorkloadReadCut, now: Timestamp, cancellation: &CancellationToken,
    ) -> Result<QueryView> {
        self.serve_after_recovery(Some(cancellation), async {
            cancellation.run_until_cancelled(async {
                let (index, generation) = self.recovered_database().await?.fresh_view().await?;
                index.require_local_custody()?;
                if source.branch != rtdb_types::rtdb_v1::MAIN_BRANCH || source.layer != Layer::Merged
                    || index.has_visibility_history() || cut.basis.incarnation() != self.incarnation
                {
                    return Err(workload::denied());
                }
                let basis = match source.at {
                    At::Exactly(basis) if basis.incarnation() == self.incarnation && basis <= cut.basis => basis,
                    At::AtLeast(basis) if basis.incarnation() == self.incarnation && basis <= cut.basis => cut.basis,
                    At::Linearizable => cut.basis,
                    _ => return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb/basis-ahead",
                        "The requested basis is outside the admitted writer cut").with_kind(AnomalyKind::BasisAhead)),
                };
                let view = index.view(&source.branch, At::Exactly(basis), source.layer, now)?;
                let snapshot = if let Some(groups) = &cut.custody_groups {
                    if !matches!(source.at, At::Exactly(_)) { return Err(workload::denied()); }
                    for group in groups {
                        if !index.custody_group_live(*group)? { return Err(workload::denied()); }
                    }
                    rtdb_query::branch_workload_custody_snapshot(&view, &self.memory, groups)?
                } else {
                    let tables = view.tables().filter(|(table, _)| !index.has_custody_relation(table))
                        .map(|(table, _)| table.clone()).collect();
                    rtdb_query::branch_workload_clear_snapshot(&view, &self.memory, &tables)?
                };
                self.database.lock().await.check_generation(generation).await?;
                Ok(QueryView {
                    snapshot,
                    cut: view.cut(),
                    claim: None,
                    custody_groups: BTreeSet::new(),
                    custody_contributors: Some(BTreeSet::new()),
                    scoped_source_basis: None,
                    key_generation: Some(generation),
                })
            }).await.ok_or_else(interrupted)?
        }).await
    }

    async fn watch_applied(&self) -> Option<rtdb_db::AppliedWatch> {
        Some(self.database.lock().await.watch_applied())
    }

    async fn changes_workload_root(
        &self, mut request: Changes, cut: Basis, cancellation: &CancellationToken,
    ) -> Result<ChangePage> {
        self.serve_after_recovery(Some(cancellation), async {
            cancellation.run_until_cancelled(async {
                let mut database = self.recovered_database().await?;
                let history = database.fresh_history_since(request.after).await?;
                history.index.require_local_custody()?;
                if request.branch != rtdb_types::rtdb_v1::MAIN_BRANCH || history.index.has_visibility_history()
                    || cut.incarnation() != self.incarnation
                    || history.index.has_custody_groups() && (request.tables.is_empty()
                        || request.tables.iter().any(|table| history.index.has_custody_relation(table)))
                {
                    return Err(workload::denied());
                }
                if request.after.is_some_and(|after| after.position() > cut.position()) {
                    return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb/change-basis-ahead",
                        "The changes cursor is beyond the admitted writer cut"));
                }
                let until = request.until;
                request.until = Some(until.map_or(cut, |until| until.min(cut)));
                let mut page = changes_page(&history, &request, self.incarnation)?;
                if until.is_some_and(|until| until > cut) { page.complete = false; }
                page.key_generation = Some(history.generation);
                Ok(page)
            }).await.ok_or_else(interrupted)?
        }).await
    }

    async fn transact(
        &self,
        request: Transact,
        cancellation: &CancellationToken,
    ) -> Result<Receipt> {
        self.transact_routed(request, None, cancellation).await
    }

    async fn supports_timed_store_append(&self) -> bool {
        self.access.activation().is_some()
            && self.database.lock().await.supports_timed_store_append()
    }

    async fn application_query_time(&self) -> Result<Option<Timestamp>> {
        if self.funded.get().is_none() { return Ok(None); }
        self.serve_after_recovery(None, async {
            self.database.lock().await.corroborated_application_time().await.map(Some)
        }).await
    }

    async fn append_timed_store(
        &self, request: TimedStoreAppend, cancellation: &CancellationToken,
    ) -> Result<TimedStoreReceipt> {
        let authority = self.access.activation().ok_or_else(rtdb_tx::transact::funding_kernel_unavailable)?;
        let activation = if self.funded.get().is_some() { Some(authority.acquire().await?) } else { None };
        let receipt = self.serve_after_recovery(Some(cancellation), async {
            cancellation.run_until_cancelled(self.writes.append_timed_store(request))
                .await.ok_or_else(interrupted)?
        }).await?;
        if let Some(activation) = activation { activation.check()?; }
        Ok(receipt)
    }

    async fn check_custody_delivery(&self, groups: &BTreeSet<CustodyGroupId>, cancellation: &CancellationToken) -> Result<()> {
        self.check_read_delivery(None, groups, cancellation).await
    }

    async fn check_read_delivery(&self, generation: Option<u64>, groups: &BTreeSet<CustodyGroupId>, cancellation: &CancellationToken) -> Result<()> {
        self.release_read(generation, groups, cancellation).await.map(drop)
    }

    async fn release_read(
        &self, generation: Option<u64>, groups: &BTreeSet<CustodyGroupId>, cancellation: &CancellationToken,
    ) -> Result<Option<rtdb_storage::sealing::ReleasePermit>> {
        if !groups.is_empty() {
            self.require_unmanaged_effects()?;
        }
        cancellation.run_until_cancelled(async {
            let work = self.work_gate.as_ref().map(|gate| gate.enter()).transpose()?;
            let residence = self.residence_gate.as_ref().map(WriterWorkGate::enter).transpose()?;
            let serving = self.serving_permit().await?;
            let started = std::time::Instant::now();
            if !groups.is_empty() {
                let mut database = self.database.lock().await;
                let index = database.fresh_index().await?;
                index.require_local_custody()?;
                crate::serving::custody::check_delivery(index, &self.tokens.custody_vault(), groups).await?;
            }
            if let Some(generation) = generation {
                self.generations.check(generation).await?;
            }
            if serving.is_none() && work.is_none() && residence.is_none() { return Ok(None); }
            let window = rtdb_storage::sealing::PLAINTEXT_DELIVERY_WINDOW;
            let deadline = if let Some(permit) = &serving {
                let sampled = std::time::Instant::now();
                (sampled + permit.remaining()?).min(started + window)
            } else {
                started + window
            };
            Ok(Some(match serving {
                Some(permit) => rtdb_storage::sealing::ReleasePermit::guarded(deadline, (work, residence), move || permit.check().is_ok()),
                None => rtdb_storage::sealing::ReleasePermit::new(deadline, (work, residence)),
            }))
        }).await.ok_or_else(interrupted)?
    }

    async fn current_custody(&self, cancellation: &CancellationToken) -> Result<BranchIndex> {
        self.require_unmanaged_effects()?;
        self.serve(async {
            cancellation.run_until_cancelled(async {
                let (index, generation) = self.recovered_database().await?.fresh_view().await?;
                index.require_local_custody()?;
                self.database.lock().await.check_generation(generation).await?;
                Ok(index)
            }).await.ok_or_else(interrupted)?
        }).await
    }

    async fn submit_custody_release(&self, command: TrustedCustodyCommand, cancellation: &CancellationToken) -> Result<Receipt> {
        self.require_unmanaged_effects()?;
        self.serve(async {
            let request = command.into_request()?;
            cancellation.run_until_cancelled(async {
                if let Some(route) = &self.route
                    && let Some(receipt) = route.forward(
                        self.incarnation, &request, MultiWriteAdmission::CustodyResponse,
                    ).await?
                {
                    return Ok(receipt);
                }
                self.submit_response_local(request).await
            }).await.ok_or_else(interrupted)?
        }).await
    }

    async fn check_custody_release_delivery(&self, groups: &BTreeSet<CustodyGroupId>, writer: &CustodyWriterFence,
                                            generation: Option<u64>, cancellation: &CancellationToken) -> Result<()> {
        self.require_unmanaged_effects()?;
        self.serve(async {
            cancellation.run_until_cancelled(async {
                let vault = self.tokens.custody_vault();
                for &group in groups { vault.check_readable(group).await?; }
                let mut database = self.recovered_database().await?;
                let (index, current_generation) = database.fresh_view().await?;
                index.require_local_custody()?;
                crate::serving::custody_release::check_release_cut(&index, writer, groups, crate::Clock::now(&crate::SystemClock))?;
                database.check_generation(current_generation).await?;
                if let Some(selected) = generation.filter(|selected| *selected != current_generation) {
                    database.check_generation(selected).await?;
                }
                Ok(())
            }).await.ok_or_else(interrupted)?
        }).await
    }

    async fn reconcile_custody(&self, cancellation: &CancellationToken) -> Result<()> {
        self.require_unmanaged_effects()?;
        cancellation.run_until_cancelled(async {
            let (index, _) = self.recovered_database().await?.fresh_view().await?;
            index.require_local_custody()?;
            crate::serving::custody::reconcile_revocations(&index, &self.tokens.custody_vault(), crate::Clock::now(&crate::SystemClock)).await
        }).await.ok_or_else(interrupted)?
    }

    async fn tx_status(&self, key: &[u8], cancellation: &CancellationToken) -> Result<Receipt> {
        self.transaction_status(key, rtdb_tx::transact::ReceiptMode::Durable, cancellation).await
    }

    async fn bounded_tx_status(&self, key: &[u8], cancellation: &CancellationToken) -> Result<Receipt> {
        self.transaction_status(key, rtdb_tx::transact::ReceiptMode::Bounded, cancellation).await
    }

    async fn original_custody_receipt(&self, key: &[u8], basis: Basis, cancellation: &CancellationToken) -> Result<Receipt> {
        self.serve_after_recovery(Some(cancellation), async {
            cancellation.run_until_cancelled(async {
                self.recovered_database().await?.original_custody_receipt(key, basis).await
            }).await.ok_or_else(interrupted)?
        }).await
    }

    async fn store_writer_handoff_receipt(&self, handoff: StoreWriterHandoff, cancellation: &CancellationToken) -> Result<Receipt> {
        self.serve_after_recovery(Some(cancellation), async {
            cancellation.run_until_cancelled(async {
                self.recovered_database().await?.store_writer_handoff_receipt(handoff).await
            }).await.ok_or_else(interrupted)?
        }).await
    }

    async fn original_writer_receipt(&self, key: &[u8], basis: Basis, cancellation: &CancellationToken) -> Result<Receipt> {
        self.serve_after_recovery(Some(cancellation), async {
            cancellation.run_until_cancelled(async {
                self.recovered_database().await?.original_writer_receipt(key, basis).await
            }).await.ok_or_else(interrupted)?
        }).await
    }

    async fn original_line_creation_receipt(&self, key: &[u8], basis: Basis, cancellation: &CancellationToken) -> Result<Receipt> {
        self.serve_after_recovery(Some(cancellation), async {
            cancellation.run_until_cancelled(async {
                self.recovered_database().await?.original_line_creation_receipt(key, basis).await
            }).await.ok_or_else(interrupted)?
        }).await
    }

    async fn watch_store(&self, watch: &StoreWatch, cancellation: &CancellationToken) -> Result<StoreWatchResult> {
        self.watch_store_with_generation(watch, cancellation).await.map(|(result, _)| result)
    }

    async fn changed_store_keys(&self, changes: &StoreChanges, cancellation: &CancellationToken) -> Result<StoreChangedKeys> {
        self.changed_store_keys_with_generation(changes, cancellation).await.map(|(page, _)| page)
    }

    async fn changes(
        &self,
        request: Changes,
        cancellation: &CancellationToken,
    ) -> Result<ChangePage> {
        self.serve_after_recovery(Some(cancellation), async {
            if request.limit == 0 {
                return Err(Anomaly::incorrect(
                    "rtdb/change-limit",
                    "Changes requires a positive group limit",
                ));
            }
            cancellation
                .run_until_cancelled(async {
                    let start = Instant::now();
                    let mut applied = self.database.lock().await.watch_applied();
                    loop {
                        applied.mark_seen();
                        let mut database = self.recovered_database().await?;
                        let history = database.fresh_history_since(request.after).await?;
                        history.index.require_local_custody()?;
                        let page = changes_page(&history, &request, self.incarnation)?;
                        let remaining = request.wait.saturating_sub(start.elapsed());
                        if !page.groups.is_empty() || request.until.is_some() && page.complete || remaining.is_zero() {
                            let index = history.index.has_custody_groups().then(|| history.index.clone());
                            drop(database);
                            return match index {
                                Some(index) => crate::serving::custody::open_changes(&index, &self.tokens.custody_vault(), page).await,
                                None => Ok(page),
                            };
                        }
                        drop(database);
                        applied.changed(Instant::now() + remaining).await?;
                    }
                })
                .await
                .ok_or_else(interrupted)?
        }).await
    }
}

fn require_ordinary_request(request: &Transact) -> Result<()> {
    if request.contains_response_release() {
        return Err(crate::serving::custody_release::release_unavailable());
    }
    if request.contains_native_custody_transfer() {
        return Err(Anomaly::unsupported("rtdb/native-checkpoint-command", "Native checkpoint custody commands require the installed custody provider"));
    }
    Ok(())
}

fn changes_page(
    history: &ChangeHistory<'_>,
    request: &Changes,
    incarnation: [u8; 16],
) -> Result<ChangePage> {
    let position = |basis: Basis| {
        if basis.incarnation() != incarnation {
            return Err(Anomaly::incorrect(
                "rtdb/foreign-basis",
                "The basis belongs to another database incarnation",
            ));
        }
        Ok(basis.position())
    };
    let floor = history.after_floor;
    let after = request.after.map(position).transpose()?.unwrap_or(0);
    if after < floor {
        return Err(Anomaly::new(
            AnomalyCategory::NotFound,
            "rtdb/cursor-expired",
            "The changes cursor is below the retained floor",
        ));
    }
    let until = request.until.map(position).transpose()?;
    if until.is_some_and(|until| until < after) {
        return Err(Anomaly::incorrect(
            "rtdb/change-range",
            "The change interval is inverted",
        ));
    }
    if after > history.through {
        return Err(Anomaly::new(
            AnomalyCategory::Unavailable,
            "rtdb/change-basis-ahead",
            "The requested basis has not applied",
        ));
    }
    let upper = until.unwrap_or(u64::MAX).min(history.through);
    let index = history.index;
    index.view(&request.branch, At::Latest, Layer::Merged, history.now)?;
    let descending = request.order == ChangeOrder::Descending;
    let groups = history.groups.iter();
    let order: Box<dyn Iterator<Item = _>> = if descending {
        Box::new(groups.rev())
    } else {
        Box::new(groups)
    };
    let mut page = Vec::new();
    let mut next = None;
    for group in order
        .filter(|group| group.cut.basis.position() > after && group.cut.basis.position() <= upper)
    {
        let before = index
            .view(
                &request.branch,
                At::Exactly(group.previous.basis),
                Layer::Merged,
                group.cut.system_time,
            )
            .ok();
        let after = index.view(&request.branch, At::Exactly(group.cut.basis), Layer::Merged, group.cut.system_time).ok();
        let mut rows = Vec::new();
        for effect in &group.effects {
            match effect {
                BranchEffect::Write {
                    branch,
                    table,
                    event,
                } if branch == &request.branch && matches_table(request, table) => {
                    let write = BranchWrite {
                        branch: branch.clone(), table: table.clone(), id: event.id.clone(),
                        valid: Some(event.valid), erased_written_basis: None,
                    };
                    append_change_rows(&mut rows, &write, before.as_ref(), after.as_ref(), request.images)?;
                }
                BranchEffect::Erase { branch, table, id }
                    if branch
                        .as_ref()
                        .is_none_or(|branch| branch == &request.branch)
                        && matches_table(request, table) =>
                {
                    let write = BranchWrite {
                        branch: request.branch.clone(),
                        table: table.clone(),
                        id: id.clone(),
                        valid: None,
                        erased_written_basis: None,
                    };
                    append_change_rows(&mut rows, &write, None, None, request.images)?;
                }
                BranchEffect::RevokeCustodyGroup { group: id } => {
                    for write in index.custody_revocation_writes(*id, group.cut)?.into_iter().filter(|write| {
                        write.branch == request.branch && matches_table(request, &write.table)
                    }) {
                        append_change_rows(&mut rows, &write, None, None, request.images)?;
                    }
                }
                _ => {}
            }
        }
        if rows.is_empty() {
            continue;
        }
        if page.len() == request.limit {
            next = Some(group.cut.basis.position());
            break;
        }
        page.push(ChangeGroup {
            cut: group.cut,
            rows,
        });
    }
    let through = match (descending, next, page.last()) {
        (true, Some(next), _) => next,
        (false, Some(_), Some(group)) => group.cut.basis.position(),
        (true, None, _) => after,
        _ => upper.max(after),
    };
    Ok(ChangePage {
            read_custody: None,
        scoped_custody: None,
        groups: page,
        through: Basis::new(incarnation, through),
        complete: next.is_none() && until.is_none_or(|until| until <= history.through),
        custody_groups: BTreeSet::new(),
        key_generation: Some(history.generation),
    })
}

fn matches_table(request: &Changes, table: &TableRef) -> bool {
    request.tables.is_empty() || request.tables.contains(table)
}

fn interrupted() -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Interrupted,
        "rtdb/request-cancelled",
        "The request was cancelled",
    )
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicI64, Ordering};

    use rtdb_stream_journal::{Genesis, Identity, reference::MemoryJournal};
    use rtdb_tx::transact::TRANSACT_REQUIRES;
    use rtdb_crypt::LocalKms;
    use rtdb_db::MultiOptions;
    use rtdb_query::{
        CatalogSnapshot, DatabaseSnapshot, PreparedQuery, QueryContext, QueryOptions,
    };
    use rtdb_storage::cache::BufferPool;
    use rtdb_store::MemoryStore;
    use rtdb_tx::transact::{Cell, Op, Outcome, Row, Window};
    use rtdb_types::{
        EntityId, Interval, StructFields, Value,
        rtdb_v1::MAIN_BRANCH,
    };
    use uuid::Uuid;

    use super::*;
    use crate::serving::{ChangeImages, ChangeKind};

    fn reference_genesis(incarnation: Uuid) -> Genesis {
        Genesis::new(bytes::Bytes::copy_from_slice(incarnation.as_bytes()))
    }

    fn write(key: u8, title: &str, before: Option<Timestamp>) -> Transact {
        Transact {
            custody_request_digest: None,
            request_memory: None,
            key: vec![key; 16],
            require: vec![],
            window: Window {
                not_before: None,
                before,
            },
            guards: vec![],
            requires: vec![],
            ops: vec![Op::Put {
                branch: MAIN_BRANCH.into(),
                table: TableRef::new("public", "notes"),
                rows: vec![Row {
                    id: EntityId::Integer(1),
                    valid: None,
                    custody_group: None,
                    protected_columns: Vec::new(),
                    custody_payload: None,
                    cells: StructFields::from([(
                        "title".into(),
                        Cell::Value(Value::Utf8(title.into())),
                    )]),
                }],
                if_absent: false,
            }],
            otherwise: vec![],
        }
    }

    #[tokio::test]
    async fn funded_public_serving_uses_application_grants_during_control_outages() {
        use std::sync::atomic::AtomicBool;
        use rtdb_stream_journal::{Epoch, GrantChange, GrantOutcome, StreamJournal, WriterRoster, testing::{Cluster, Options, genesis}};

        struct Activation(Arc<AtomicBool>);
        impl ServingAuthority for Activation {
            fn acquire(&self) -> rtdb_stream_journal::BoxFuture<'_, Result<rtdb_db::ServingPermit>> {
                Box::pin(async {
                    if self.0.load(Ordering::Acquire) {
                        return Err(Anomaly::new(AnomalyCategory::Unavailable, "test/activation-offline", "Activation unavailable"));
                    }
                    rtdb_db::ServingPermit::bounded(Duration::ZERO, Duration::from_secs(30), Arc::new(|| Some(Duration::ZERO)))
                })
            }
        }

        const WORKER: &str = "urn:logkeeper:client:funded-serving-worker";
        const ADMIN: &str = "urn:logkeeper:client:funded-serving-admin";
        let cluster = Cluster::in_memory(Options::new([WORKER, ADMIN])).await.unwrap();
        let genesis = genesis(&cluster, 31);
        let journal = Arc::new(StreamJournal::for_cluster(&cluster, WORKER).unwrap());
        let reserve = Arc::new(journal.new_proposer().unwrap());
        let administrator = StreamJournal::for_cluster(&cluster, ADMIN).unwrap();
        let id = Uuid::from_u128(genesis.stream_id().0);
        let clock = Arc::new(AtomicI64::new(100));
        let activation_offline = Arc::new(AtomicBool::new(false));
        let kms = Arc::new(LocalKms::new(|| 0));
        let store = Arc::new(MemoryStore::default());
        let make = |node, journal: Arc<StreamJournal>| {
            let clock = clock.clone();
            MultiDatabase::new(MultiOptions { database: id, stream: genesis.stream_id(), node,
                lease_micros: 3_000_000, drift_micros: 10_000 }, journal.clone(), store.clone(), kms.clone(),
                Arc::new(move || Timestamp(clock.load(Ordering::Acquire)))).unwrap()
                .with_history_journal(journal).with_stream_genesis(genesis.clone()).unwrap()
                .with_ordered_writer_grants().with_serving_authority(Arc::new(Activation(activation_offline.clone())))
        };
        let primary_node = IpAddr::from([127, 0, 0, 1]);
        let standby_node = IpAddr::from([127, 0, 0, 2]);
        let mut primary = make(primary_node, journal.clone());
        let standby = make(standby_node, reserve);
        primary.create().await.unwrap();
        assert_eq!(primary.tick(&BTreeSet::from([primary_node])).await.unwrap(), Role::Writer(Epoch(1)));
        let funding = [7; 32];
        let roster = WriterRoster::new(primary.ordered_writer_actor().unwrap(), standby.ordered_writer_actor().unwrap(),
            funding, administrator.funding_authority()).unwrap();
        primary.order_writer_roster(11, roster).await.unwrap();
        let memory = MemoryBudget::new(64 << 20);
        let primary = MultiServing::new(primary, memory.clone());
        let standby = MultiServing::new(standby, memory);
        primary.enable_application_funding(funding).await.unwrap();
        assert!(standby.enable_application_funding([8; 32]).await.is_err());
        assert_eq!(standby.application_funding(), None);
        standby.enable_application_funding(funding).await.unwrap();
        assert_eq!(standby.application_funding(), Some(funding));
        let cancellation = CancellationToken::new();
        activation_offline.store(true, Ordering::Release);
        let no_placement = rtdb_db::Assigned { preferred: None, known: false };
        assert_eq!(primary.tick(&no_placement).await.unwrap(), Role::Writer(Epoch(1)));
        let request = write(1, "incumbent", None);
        let initial = primary.transact(request.clone(), &cancellation).await.unwrap();
        assert_eq!(standby.tick(&no_placement).await.unwrap(), Role::Follower);

        clock.store(4_000_000, Ordering::Release);
        assert_eq!(standby.tick(&no_placement).await.unwrap(), Role::Writer(Epoch(2)));
        let retry = standby.transact(request, &cancellation).await.unwrap();
        assert_eq!(initial.basis, retry.basis);
        let newer = standby.transact(write(2, "standby", None), &cancellation).await.unwrap();
        assert!(newer.basis > initial.basis);
        let exact = QuerySource { branch: MAIN_BRANCH.into(), at: At::Exactly(initial.basis), layer: Layer::Merged };
        let cut = administrator.stabilize_writer_grant(genesis.stream_id()).await.unwrap();
        assert!(matches!(administrator.change_writer_grant(&cut, 20, GrantChange::Pause { order: 1 }).await.unwrap(), GrantOutcome::Applied(_)));
        assert!(standby.query(exact.clone(), false, Timestamp(4_000_000), &cancellation).await.is_err());
        let cut = administrator.ordered_writer_cut(genesis.stream_id()).await.unwrap();
        assert!(matches!(administrator.change_writer_grant(&cut, 21, GrantChange::Resume { order: 2, pause: 20 }).await.unwrap(), GrantOutcome::Applied(_)));
        let read = standby.query(exact.clone(), false, Timestamp(4_000_000), &cancellation).await.unwrap();
        assert_eq!(read.cut.basis, initial.basis);
        let delivery = standby.release_read(read.key_generation, &BTreeSet::new(), &cancellation).await.unwrap().unwrap();
        delivery.check().unwrap();
        administrator.close_for(genesis.stream_id(), None, [9; 32]).await.unwrap();
        assert!(standby.query(exact, false, Timestamp(4_000_000), &cancellation).await.is_err());
        assert!(standby.check_read_delivery(read.key_generation, &BTreeSet::new(), &cancellation).await.is_err());
        assert!(delivery.check().is_err());
        assert!(standby.transact(write(3, "after close", None), &cancellation).await.is_err());
    }

    #[tokio::test]
    async fn store_close_fences_delivery_and_scans_around_a_blocked_route() {
        use rtdb_index::branches::store::{Projection, StoreWriterFence, closure_fence::SCAN_PROGRESS};
        use rtdb_tx::transact::{ClosureRoute, FactClosePolicy, Guard, LogicalFactId, StoreAddressClose,
            StoreAppend, StoreClose, StoreFactClose, StoreWrite};

        let journal = MemoryJournal::default();
        let id = Uuid::from_u128(1);
        let store = Arc::new(MemoryStore::default());
        let kms = Arc::new(LocalKms::new(|| 10));
        let memory = MemoryBudget::new(64 << 20);
        let open = |node, identity| MultiDatabase::new(
            MultiOptions { database: id, stream: reference_genesis(id).stream_id(), node, lease_micros: 100, drift_micros: 1 },
            Arc::new(journal.handle(identity)), store.clone(), kms.clone(), Arc::new(|| Timestamp(10)),
        ).unwrap().with_stream_genesis(reference_genesis(id)).unwrap();
        let writer_node = IpAddr::from([127, 0, 0, 1]);
        let mut database = open(writer_node, Identity::from_static("urn:rtdb:test:1"));
        database.create().await.unwrap();
        database.tick(&BTreeSet::from([writer_node])).await.unwrap();
        let writer = MultiServing::new(database, Arc::clone(&memory));
        let follower = Arc::new(MultiServing::new(open(
            IpAddr::from([127, 0, 0, 2]), Identity::from_static("urn:rtdb:test:2"),
        ), Arc::clone(&memory)));
        let cancellation = CancellationToken::new();
        let incarnation = writer.incarnation();
        let fence = StoreWriterFence { epoch: 1, writer: Some([2; 16]) };
        let claim = [3; 16];
        let generation = writer.transact(Transact::claim_store_writer(incarnation, fence, claim), &cancellation)
            .await.unwrap().basis.position();
        let request = |key, op| Transact {
            key: vec![key; 16], require: vec![], window: Window::default(),
            guards: vec![Guard::StoreWriterGeneration { incarnation, fence, generation, claim }],
            ops: vec![op], otherwise: vec![], requires: vec![], custody_request_digest: None, request_memory: None,
        };
        let route = ClosureRoute { partition: [4; 16], world: [0; 16], relation: [5; 16] };
        let key = [&[0, 16][..], &route.partition, &[17, 1]].concat();
        let point = |key: &[u8]| KeyRange { start: key.to_vec(), end: Some([key, &[0]].concat()) };
        let range = point(&key);
        let disjoint = point(&[&[0, 16][..], &[9; 16], &[17, 1]].concat());
        let read = StoreRead { range: range.clone(), after: None, limit: 1, projection: Projection::Values, filter: None, reverse: false };
        let empty = StoreAppend { writes: vec![], bounds: vec![], derives: vec![], window: Window::default(), alternative: None };
        let append = StoreAppend { writes: vec![StoreWrite { key, value: Some(vec![1]), key_stamp: None, value_stamp: None }], ..empty.clone() };
        let first = writer.transact(request(4, Op::Store(append)), &cancellation).await.unwrap().basis;
        let assigned = follower.assign_follower().await.unwrap();
        let turn = writer.enter_local_store_read(At::Exactly(first), &cancellation).await.unwrap().unwrap();
        let (page, delivery) = assigned.read_store(read, At::Exactly(first), Timestamp(10), &cancellation).await.unwrap();
        assert_eq!(page.entries[0].value.as_deref(), Some(&[1][..]));
        let close = StoreAddressClose { family_token: [6; 32], source: route, routes: vec![route], excluded_epochs: vec![] };
        let blocked_route = ClosureRoute { partition: [1; 16], ..route };
        let fact = StoreFactClose { logical_fact_id: LogicalFactId::try_from(format!("a1_{}", "A".repeat(64))).unwrap(),
            source: blocked_route, routes: vec![blocked_route],
            policy: FactClosePolicy::decode(br#"{"hold_window_micros":100,"canonical_label":"public","covering_member_tags":[]}"#).unwrap() };
        let closed = writer.transact(request(5, Op::StoreCloses {
            append: empty, closes: vec![StoreClose::Fact(fact), StoreClose::Address(close)],
        }), &cancellation)
            .await.unwrap().basis;

        let stale = follower.database.lock().await.follower_view(&assigned.owner).unwrap().0.head().basis;
        assert_eq!(stale, first);
        let err = assigned.check_store_delivery(&delivery, std::slice::from_ref(&range), &cancellation).await.unwrap_err();
        assert_eq!(err.code, "rtdb.store/derivative-building");
        assigned.check_store_delivery(&delivery, std::slice::from_ref(&disjoint), &cancellation).await.unwrap();
        let err = writer.check_local_store_basis(first, std::slice::from_ref(&range), &cancellation, Some(&turn)).await.unwrap_err();
        assert_eq!(err.code, "rtdb.store/derivative-building");
        let watch = StoreWatch { ranges: vec![range.clone()], after: first, deadline: Instant::now() };
        assert_eq!(writer.watch_store(&watch, &cancellation).await.unwrap_err().code, "rtdb.store/derivative-building");
        let changes = StoreChanges::new(vec![range], first, closed, None, 1).unwrap();
        assert_eq!(writer.changed_store_keys(&changes, &cancellation).await.err().unwrap().code, "rtdb.store/derivative-building");

        let scan_progress = |route: ClosureRoute| StoreRead {
            range: point(&[SCAN_PROGRESS, &route.partition, &route.world, &route.relation].concat()),
            after: None, limit: 1, projection: Projection::Keys, filter: None, reverse: false,
        };
        let assigned_writer = BTreeSet::from([writer_node]);
        writer.tick(&assigned_writer).await.unwrap();
        writer.writes.prepare_state().await.unwrap();
        let page = writer.read_store(scan_progress(route), At::Latest, Timestamp(10), &cancellation).await.unwrap();
        assert!(page.entries.is_empty());

        writer.tick(&assigned_writer).await.unwrap();
        writer.writes.prepare_state().await.unwrap();
        let progress = writer.read_store(scan_progress(route), At::Latest, Timestamp(10), &cancellation).await.unwrap();
        let scanned_at = progress.entries[0].written;
        assert!(scanned_at > closed);
        let blocked_progress = writer.read_store(scan_progress(blocked_route), At::Latest, Timestamp(10), &cancellation).await.unwrap();
        assert!(blocked_progress.entries.is_empty());
        let progress_watch = StoreWatch { ranges: vec![scan_progress(route).range], after: closed, deadline: Instant::now() };
        let (replayed, _) = assigned.watch_store(&progress_watch, &cancellation).await.unwrap();
        assert_eq!(replayed.touched, Some(scanned_at));
        assert_eq!(writer.watch_store(&watch, &cancellation).await.unwrap_err().code, "rtdb.store/derivative-building");

        for _ in 0..2 {
            writer.tick(&assigned_writer).await.unwrap();
            writer.writes.prepare_state().await.unwrap();
        }
        let progress = writer.read_store(scan_progress(route), At::Latest, Timestamp(10), &cancellation).await.unwrap();
        assert_eq!(progress.entries[0].written, scanned_at);
    }

    #[tokio::test]
    async fn store_watch_and_read_delivery_are_fenced_by_multi_purge() {
        use rtdb_index::branches::store::{Projection, StoreWriterFence};
        use rtdb_tx::transact::{Guard, StoreAppend, StoreWrite};

        let journal = MemoryJournal::default();
        let id = Uuid::from_u128(1);
        let store = Arc::new(MemoryStore::default());
        let kms = Arc::new(LocalKms::new(|| 10));
        let memory = MemoryBudget::new(64 << 20);
        let open = |node, identity| MultiDatabase::new(
            MultiOptions { database: id, stream: reference_genesis(id).stream_id(), node, lease_micros: 100, drift_micros: 1 },
            Arc::new(journal.handle(identity)), store.clone(), kms.clone(), Arc::new(|| Timestamp(10)),
        ).unwrap().with_stream_genesis(reference_genesis(id)).unwrap();
        let writer_node = IpAddr::from([127, 0, 0, 1]);
        let mut database = open(writer_node, Identity::from_static("urn:rtdb:test:1"));
        database.create().await.unwrap();
        database.tick(&BTreeSet::from([writer_node])).await.unwrap();
        let writer = MultiServing::new(database, Arc::clone(&memory));
        let follower = Arc::new(MultiServing::new(open(
            IpAddr::from([127, 0, 0, 2]), Identity::from_static("urn:rtdb:test:2"),
        ), Arc::clone(&memory)));
        let cancellation = CancellationToken::new();
        let store_write = |request_key, key: &[u8], value: &[u8]| Transact {
            custody_request_digest: None,
            request_memory: None,
            key: vec![request_key; 16],
            require: Vec::new(),
            window: Window::default(),
            guards: Vec::new(),
            requires: Vec::new(),
            ops: vec![Op::Store(StoreAppend { alternative: None,
                writes: vec![StoreWrite { key: key.to_vec(), value: Some(value.to_vec()), key_stamp: None, value_stamp: None }],
                bounds: Vec::new(),
                derives: Vec::new(),
                window: Window::default(),
            })],
            otherwise: Vec::new(),
        };
        let first = writer.transact(store_write(1, b"a", b"original"), &cancellation).await.unwrap().basis;
        let assigned = follower.assign_follower().await.unwrap();
        let floor = writer.transact(store_write(2, b"a", b"replacement"), &cancellation).await.unwrap().basis;
        let incarnation = floor.incarnation();
        let fence = StoreWriterFence { epoch: 1, writer: Some([2; 16]) };
        let first_attempt = [3; 16];
        let first_claim = writer.transact(Transact::claim_store_writer(incarnation, fence, first_attempt), &cancellation)
            .await.unwrap().basis;
        let first_writer = StoreWriterClaim { fence, generation: first_claim.position(), claim: first_attempt };
        let guards = || vec![KeyRange { start: b"b".to_vec(), end: Some(b"c".to_vec()) }];
        let reserve = || memory.try_reserve(4096).unwrap();
        let read = || StoreRead {
            range: KeyRange { start: b"a".to_vec(), end: Some(b"b".to_vec()) },
            after: None, limit: 1, projection: Projection::Values, filter: None, reverse: false,
        };
        let original = writer.read_store(read(), At::Exactly(first), Timestamp(100), &cancellation).await.unwrap();
        assert_eq!(original.entries[0].value.as_deref(), Some(b"original".as_slice()));
        assert_eq!(writer.check_local_store_basis(original.cut.basis, &[], &cancellation, None).await.unwrap_err().code,
            "rtdb.store/stale-read-turn");
        assert!(follower.enter_local_store_read(At::Exactly(first), &cancellation).await.is_err());
        let (original, delivery) = assigned.read_store(read(), At::Exactly(first), Timestamp(100), &cancellation).await.unwrap();
        assert_eq!(original.entries[0].value.as_deref(), Some(b"original".as_slice()));
        assigned.check_store_delivery(&delivery, &[], &cancellation).await.unwrap();
        let watch = StoreWatch { ranges: vec![read().range], after: first, deadline: Instant::now() };
        let (changes, watch_delivery) = assigned.watch_store(&watch, &cancellation).await.unwrap();
        assert_eq!(changes.touched, Some(floor));
        assert_eq!(changes.through, floor);
        let (disjoint, _) = assigned.watch_store(&StoreWatch { ranges: guards(), ..watch }, &cancellation).await.unwrap();
        assert_eq!(disjoint.touched, None);
        assert_eq!(disjoint.through, first_claim);

        assert!(!follower.supports_store_purge_floor().await);
        let refusal = follower.publish_store_purge_floor(floor, floor.position(), 0, guards(), first_writer, reserve(), &cancellation)
            .await.unwrap_err();
        assert_eq!(refusal.code, "rtdb/no-writer");
        assert!(writer.supports_store_purge_floor().await);
        let active = writer.enter_local_store_read(At::Exactly(first), &cancellation).await.unwrap().unwrap();
        assert_eq!(active.basis(), first);
        writer.check_local_store_basis(first, &[], &cancellation, Some(&active)).await.unwrap();
        assert_eq!(writer.check_local_store_basis(floor, &[], &cancellation, Some(&active)).await.unwrap_err().code,
            "rtdb.store/stale-read-turn");
        let retained = writer.publish_store_purge_floor(floor, floor.position(), 0, guards(), first_writer, reserve(), &cancellation)
            .await.unwrap_err();
        assert_eq!(retained.code, "rtdb.store/purge-retention");
        drop(active);
        writer.publish_store_purge_floor(floor, floor.position(), 0, guards(), first_writer, reserve(), &cancellation)
            .await.unwrap();

        match writer.enter_local_store_read(At::Exactly(first), &cancellation).await {
            Err(error) => assert_eq!(error.code, "rtdb/cursor-expired"),
            Ok(_) => panic!("the purged basis cannot start another writer read"),
        }
        let old_writer_turn = writer.enter_local_store_read(At::Exactly(floor), &cancellation).await.unwrap().unwrap();
        writer.check_local_store_basis(floor, &[], &cancellation, Some(&old_writer_turn)).await.unwrap();

        let expired = assigned.check_store_delivery(&delivery, &[], &cancellation).await.unwrap_err();
        assert_eq!(expired.code, "rtdb/cursor-expired");
        let expired = assigned.check_store_delivery(&watch_delivery, &[], &cancellation).await.unwrap_err();
        assert_eq!(expired.code, "rtdb/cursor-expired");
        let expired = writer.watch_store(&watch, &cancellation).await.unwrap_err();
        assert_eq!(expired.code, "rtdb/cursor-expired");

        let second_attempt = [4; 16];
        let second_claim = writer.transact(Transact::claim_store_writer(incarnation, fence, second_attempt), &cancellation)
            .await.unwrap().basis;
        let current_writer = StoreWriterClaim { fence, generation: second_claim.position(), claim: second_attempt };
        assert_eq!(writer.check_local_store_basis(floor, &[], &cancellation, Some(&old_writer_turn)).await.unwrap_err().code,
            "rtdb.store/stale-read-turn");
        let current_turn = writer.enter_local_store_read(At::Exactly(floor), &cancellation).await.unwrap().unwrap();
        assert!(!old_writer_turn.same_writer(&current_turn));
        writer.check_local_store_basis(floor, &[], &cancellation, Some(&current_turn)).await.unwrap();
        drop(old_writer_turn);
        drop(current_turn);
        for stale in [first_writer, StoreWriterClaim { claim: first_attempt, ..current_writer }] {
            let refusal = writer.publish_store_purge_floor(floor, floor.position(), 0, guards(), stale, reserve(), &cancellation)
                .await.unwrap_err();
            assert_eq!(refusal.code, "rtdb.store/stale-writer");
        }
        writer.publish_store_purge_floor(floor, floor.position(), 0, guards(), current_writer, reserve(), &cancellation)
            .await.unwrap();

        let expired = writer.read_store(read(), At::Exactly(first), Timestamp(100), &cancellation).await.unwrap_err();
        assert_eq!(expired.code, "rtdb/cursor-expired");
        let expired = assigned.read_store(read(), At::Exactly(first), Timestamp(100), &cancellation).await.unwrap_err();
        assert_eq!(expired.code, "rtdb/cursor-expired");
        let retained = writer.read_store(read(), At::Exactly(floor), Timestamp(100), &cancellation).await.unwrap();
        assert_eq!(retained.entries[0].value.as_deref(), Some(b"replacement".as_slice()));

        let mut write = store_write(3, b"b", b"new");
        write.guards.push(Guard::StoreWriterGeneration {
            incarnation, fence, generation: current_writer.generation, claim: current_writer.claim,
        });
        writer.transact(write, &cancellation).await.unwrap();
        let refusal = writer.publish_store_purge_floor(floor, floor.position(), 0, guards(), current_writer, reserve(), &cancellation)
            .await.unwrap_err();
        assert_eq!(refusal.code, "rtdb.store/purge-guard");
    }

    #[tokio::test]
    async fn assigned_query_uses_the_local_cut_and_reports_a_separate_writer_head() {
        async fn titles(context: &Arc<QueryContext>, sql: &str) -> Vec<Value> {
            let prepared = rtdb_sql::prepare_in(sql, &context.catalog, &Default::default(), &context.memory).unwrap();
            let mut rows = PreparedQuery::from_prepared(prepared, &context.memory).unwrap()
                .execute(Arc::clone(context), Vec::new()).await.unwrap();
            let mut values = Vec::new();
            while let Some(result) = rows.next_batch().await.unwrap() {
                let batch = result.batch();
                for index in 0..batch.num_rows() {
                    values.push(rtdb_columnar::read_value(batch.schema().field(0), batch.column(0).as_ref(), index).unwrap());
                }
            }
            values
        }

        let journal = MemoryJournal::default();
        let id = Uuid::from_u128(1);
        let store = Arc::new(MemoryStore::default());
        let kms = Arc::new(LocalKms::new(|| 10));
        let clock = Arc::new(AtomicI64::new(10));
        let node_clock = {
            let clock = Arc::clone(&clock);
            Arc::new(move || Timestamp(clock.load(Ordering::Relaxed)))
        };
        let memory = MemoryBudget::new(64 << 20);
        let open = |node, identity| MultiDatabase::new(
            MultiOptions { database: id, stream: reference_genesis(id).stream_id(), node, lease_micros: 100, drift_micros: 1 },
            Arc::new(journal.handle(identity)), store.clone(), kms.clone(), node_clock.clone(),
        ).unwrap().with_stream_genesis(reference_genesis(id)).unwrap();
        let writer_node = IpAddr::from([127, 0, 0, 1]);
        let mut writer = open(writer_node, Identity::from_static("urn:rtdb:test:1"));
        writer.create().await.unwrap();
        writer.tick(&BTreeSet::from([writer_node])).await.unwrap();
        let mut initial = write(1, "one", None);
        let Op::Put { rows, .. } = &mut initial.ops[0] else { panic!() };
        rows.push(Row {
            id: EntityId::Integer(2),
            cells: StructFields::from([("title".into(), Cell::Value(Value::Utf8("other".into())))]),
            ..rows[0].clone()
        });
        let first = writer.transact(&initial).await.unwrap();
        let original_index = writer.fresh_index().await.unwrap();
        let original = original_index
            .view(MAIN_BRANCH, At::Exactly(first.basis), Layer::Merged, first.system_time).unwrap();
        let original = rtdb_query::branch_snapshot(&original, &memory).unwrap();
        let follower_node = IpAddr::from([127, 0, 0, 2]);
        let follower = Arc::new(MultiServing::new(open(follower_node, Identity::from_static("urn:rtdb:test:2")), Arc::clone(&memory)));
        let reader = follower.assign_follower().await.unwrap();
        let second = writer.transact(&write(2, "two", Some(Timestamp(20)))).await.unwrap();
        let cancellation = CancellationToken::new();
        let select = |at, progress| reader.query(at, Timestamp(10), progress, &cancellation);
        let read = || StoreRead {
            range: rtdb_index::branches::store::KeyRange { start: Vec::new(), end: None },
            after: None, limit: 1, projection: rtdb_index::branches::store::Projection::Keys,
            filter: None, reverse: false,
        };
        assert_eq!(reader.read_store(read(), At::Latest, Timestamp(10), &cancellation).await.unwrap().0.cut.basis, first.basis);
        assert_eq!(reader.read_store(read(), At::Exactly(second.basis), Timestamp(10), &cancellation).await
            .err().unwrap().code, "rtdb/basis-ahead");

        for selector in [At::AtLeast(second.basis), At::Exactly(second.basis)] {
            assert_eq!(select(selector, false).await.err().unwrap().code, "rtdb/basis-ahead");
        }
        let (local, evidence) = select(At::Latest, true).await.unwrap();
        assert_eq!(local.cut.basis, first.basis);
        let evidence = evidence.unwrap();
        assert_eq!(evidence.writer_head, second.basis);
        assert_eq!(evidence.writer_head_position, evidence.applied_position + 2);
        assert_eq!(select(At::AtLeast(first.basis), false).await.unwrap().0.cut.basis, second.basis);
        assert_eq!(select(At::Exactly(first.basis), false).await.unwrap().0.cut.basis, first.basis);
        let unretained = Basis::new(*id.as_bytes(), evidence.applied_position + 1);
        assert_eq!(select(At::Exactly(unretained), false).await.err().unwrap().code, "rtdb/cursor-expired");
        assert_eq!(select(At::Exactly(Basis::new([5; 16], 0)), false).await.err().unwrap().code, "rtdb/foreign-basis");

        clock.store(200, Ordering::Relaxed);
        assert_eq!(
            select(At::Latest, true).await.err().unwrap().code,
            "rtdb/follower-progress-unavailable",
        );
        let view = reader.retained_view(first.basis, Timestamp(200), &cancellation).await.unwrap();
        assert_eq!(view.cut.basis, first.basis);
        reader.check_retained_delivery(view.key_generation.unwrap(), &cancellation).await.unwrap();
        let storage = Arc::new(BufferPool::new(store.clone(), 1 << 20));
        let context = |snapshot| {
            let catalog = CatalogSnapshot::new("xtdb", std::collections::BTreeMap::from([("xtdb".into(), DatabaseSnapshot {
                partitions: vec![snapshot], storage: Arc::clone(&storage),
            })]), false).unwrap();
            QueryContext::new(catalog, Arc::clone(&memory), first.system_time, "UTC", QueryOptions::default(), &cancellation)
                .unwrap().with_wire_cut(first.system_time, first.system_time.into()).unwrap()
        };
        let original = context(original);
        let snapshot = view.snapshot;
        let retained = context(snapshot);
        retained.retain_wire_scope((Instant::now() + Duration::from_secs(2)).into_std()).await.unwrap();
        for (sql, expected) in [
            ("SELECT title FROM notes WHERE _id = 1", vec![Value::Utf8("one".into())]),
            ("SELECT title FROM notes WHERE _id = 3", vec![]),
            ("SELECT title FROM notes ORDER BY _id LIMIT 1", vec![Value::Utf8("one".into())]),
            ("SELECT title FROM notes ORDER BY _id LIMIT 1 OFFSET 1", vec![Value::Utf8("other".into())]),
        ] {
            let page = retained.for_wire_scope_page(&cancellation);
            assert_eq!(titles(&original, sql).await, expected);
            assert_eq!(titles(&page, sql).await, expected);
        }

        drop(reader);
        let live = BTreeSet::from([follower_node]);
        assert_eq!(writer.tick(&live).await.unwrap(), Role::Follower);
        follower.replay_follower().await.unwrap();
        assert_eq!(follower.database.lock().await.role(), Role::Follower);
        assert!(matches!(follower.tick(&live).await.unwrap(), Role::Writer(_)));
    }

    #[cfg(feature = "search")]
    #[tokio::test]
    async fn multi_ivf_mounts_the_writer_catalogue_and_rebuilds_at_the_restored_basis() {
        use crate::serving::ranked_ivf::{Request, Target};
        use rtdb_index::branches::{RankedIndexDefinition, RankedIndexKind};
        use rtdb_tx::transact::Declaration;

        let journal = MemoryJournal::default();
        let node = IpAddr::from([127, 0, 0, 1]);
        let store = Arc::new(MemoryStore::default());
        let kms = Arc::new(LocalKms::new(|| 10));
        let memory = MemoryBudget::new(64 << 20);
        let cancel = CancellationToken::new();
        let open = |id| MultiDatabase::new(
            MultiOptions { database: Uuid::from_u128(id), stream: reference_genesis(Uuid::from_u128(id)).stream_id(), node, lease_micros: 100, drift_micros: 1 },
            Arc::new(journal.handle(Identity::from_static("urn:rtdb:test:1"))),
            store.clone(), kms.clone(), Arc::new(|| Timestamp(10)),
        ).unwrap().with_stream_genesis(reference_genesis(Uuid::from_u128(id))).unwrap();
        let proposal = open(1);
        proposal.create().await.unwrap();
        let writer = MultiServing::new(proposal, Arc::clone(&memory));
        writer.tick(&BTreeSet::from([node])).await.unwrap();

        let table = TableRef::new("public", "notes");
        let mut declaration = write(1, "", None);
        declaration.ops = vec![Op::Declare {
            table: table.clone(),
            change: Declaration::RankedIndex {
                name: "notes_ivf".into(),
                definition: RankedIndexDefinition {
                    columns: vec!["embedding".into()],
                    kind: RankedIndexKind::Ivf { dimensions: 2, recall_bits: 0.95f64.to_bits() },
                },
            },
        }];
        let declared = writer.transact(declaration, &cancel).await.unwrap();
        assert_eq!(declared.outcome, Outcome::Then);
        let target = Target { table, index: "notes_ivf".into(), generation: declared.basis.position() };
        let mut rows = write(2, "one", None);
        let Op::Put { rows: stored, .. } = &mut rows.ops[0] else { panic!() };
        stored[0].valid = Some(Interval::ALL.into());
        stored[0].cells.insert("embedding".into(), Cell::Value(Value::list(vec![Value::F32(1.0), Value::F32(0.0)])));
        let written = writer.transact(rows, &cancel).await.unwrap();
        assert_eq!(written.outcome, Outcome::Then);
        let source = |basis| QuerySource { branch: MAIN_BRANCH.into(), at: At::Exactly(basis), layer: Layer::Merged };
        assert_eq!(
            writer.query_ranked_ivf(source(written.basis), &target, Timestamp(10), &cancel).await.err().unwrap().code,
            "rtdb.vector/native-uncovered",
        );
        writer.maintain_ranked_catalog(&cancel).await.unwrap();

        let follower = Arc::new(MultiServing::new(open(1), Arc::clone(&memory)));
        let assigned = follower.assign_follower().await.unwrap();
        let (view, physical, progress) = assigned.query_ranked_ivf(
            source(written.basis), &target, Timestamp(10), true, &cancel,
        ).await.unwrap();
        assert_eq!(progress.unwrap().applied_position, written.basis.position());
        let catalog = CatalogSnapshot::new("xtdb", std::collections::BTreeMap::from([("xtdb".into(), DatabaseSnapshot {
            partitions: vec![view.snapshot], storage: physical.mounted_storage().unwrap().clone(),
        })]), false).unwrap();
        let context = QueryContext::new(catalog, Arc::clone(&memory), view.cut.system_time, "UTC", QueryOptions::default(), &cancel)
            .unwrap().with_wire_cut(view.cut.system_time, view.cut.system_time.into()).unwrap();
        let (mut cursor, count, approximate) = physical.execute(context, Request {
            target: target.clone(), valid: Timestamp(10), k: 1, probe: vec![1.0, 0.0], filters: Vec::new(), staged: Vec::new(),
        }).await.unwrap();
        assert_eq!(count, 1);
        assert!(!approximate);
        assert_eq!(cursor.next_batch().await.unwrap().unwrap().batch().num_rows(), 1);
        let (ready, _) = assigned.query_ranked_artefacts("xtdb", source(written.basis), Timestamp(10), false, &cancel).await.unwrap();
        let catalog = CatalogSnapshot::new("xtdb", std::collections::BTreeMap::from([("xtdb".into(), DatabaseSnapshot {
            partitions: vec![ready.snapshot], storage: Arc::new(BufferPool::new(Arc::new(MemoryStore::default()), 1 << 20)),
        })]), false).unwrap();
        let ready_sql = rtdb_sql::prepare_in("SELECT artefacts_ready FROM xt.ranked_indexes", &catalog, &Default::default(), &memory).unwrap();
        let context = QueryContext::new(catalog, Arc::clone(&memory), ready.cut.system_time, "UTC", QueryOptions::default(), &cancel).unwrap();
        let mut readiness = PreparedQuery::from_prepared(ready_sql, &memory).unwrap().execute(context, Vec::new()).await.unwrap();
        let batch = readiness.next_batch().await.unwrap().unwrap();
        assert_eq!(rtdb_columnar::read_value(batch.batch().schema().field(0), batch.batch().column(0).as_ref(), 0).unwrap(), Value::Bool(true));

        let ticket = writer.export_checkpoint(Uuid::from_u128(9), written.basis, None, &cancel).await.unwrap();
        let export = writer.open_checkpoint_export(ticket, &cancel).await.unwrap();
        let destination = open(2);
        destination.create().await.unwrap();
        let destination = MultiServing::new(destination, Arc::clone(&memory));
        destination.tick(&BTreeSet::from([node])).await.unwrap();
        let restored = destination.restore_checkpoint(export, &cancel).await.unwrap();
        assert_eq!(restored.basis.incarnation(), *Uuid::from_u128(2).as_bytes());
        assert!(destination.query_ranked_ivf(source(restored.basis), &target, Timestamp(10), &cancel).await.is_err());
        destination.maintain_ranked_catalog(&cancel).await.unwrap();
        let (view, _) = destination.query_ranked_ivf(source(restored.basis), &target, Timestamp(10), &cancel).await.unwrap();
        assert_eq!(view.cut, restored);
        assert!(destination.query_ranked_ivf(source(written.basis), &target, Timestamp(10), &cancel).await.is_err());
    }

    #[tokio::test]
    async fn multi_serving_uses_the_settled_cut_for_queries_and_change_pages() {
        let journal = MemoryJournal::default();
        let id = Uuid::from_u128(1);
        let node = IpAddr::from([127, 0, 0, 1]);
        let database = MultiDatabase::new(
            MultiOptions {
                database: id,
                stream: reference_genesis(id).stream_id(),
                node,
                lease_micros: 100,
                drift_micros: 1,
            },
            Arc::new(journal.handle(Identity::from_static("urn:rtdb:test:1"))),
            Arc::new(MemoryStore::default()),
            Arc::new(LocalKms::new(|| 10)),
            Arc::new(|| Timestamp(10)),
        )
        .unwrap().with_stream_genesis(reference_genesis(id)).unwrap();
        database.create().await.unwrap();
        let driver = MultiServing::new(database, MemoryBudget::new(64 * 1024 * 1024));
        driver.tick(&BTreeSet::from([node])).await.unwrap();
        let cancel = CancellationToken::new();
        let first = driver
            .transact(write(1, "one", None), &cancel)
            .await
            .unwrap();
        let second = driver
            .transact(write(2, "two", Some(Timestamp(20))), &cancel)
            .await
            .unwrap();
        assert_eq!(second.outcome, Outcome::Then);
        assert_eq!(second.basis.position(), first.basis.position() + 2);
        assert!(driver.tx_status(&[2; 16], &cancel).await.unwrap().replayed);

        let view = driver
            .query(
                QuerySource {
                    branch: MAIN_BRANCH.into(),
                    at: At::Linearizable,
                    layer: Layer::Merged,
                },
                true,
                Timestamp(11),
                &cancel,
            )
            .await
            .unwrap();
        assert_eq!(view.cut.basis, second.basis);
        assert!(view.claim.is_some());
        let storage = Arc::new(BufferPool::new(Arc::new(MemoryStore::default()), 1 << 20));
        let catalog = CatalogSnapshot::new(
            "xtdb",
            std::collections::BTreeMap::from([(
                "xtdb".into(),
                DatabaseSnapshot {
                    partitions: vec![view.snapshot],
                    storage,
                },
            )]),
            false,
        )
        .unwrap();
        let prepared = rtdb_sql::prepare_in(
            "SELECT title FROM notes",
            &catalog,
            &Default::default(),
            &driver.memory,
        )
        .unwrap();
        let context = QueryContext::new(
            catalog,
            Arc::clone(&driver.memory),
            Timestamp(11),
            "UTC",
            QueryOptions::default(),
            &cancel,
        )
        .unwrap();
        let mut cursor = PreparedQuery::from_prepared(prepared, &driver.memory)
            .unwrap()
            .execute(context, Vec::new())
            .await
            .unwrap();
        let result = cursor.next_batch().await.unwrap().unwrap();
        let batch = result.batch();
        assert_eq!(batch.num_rows(), 1);
        assert_eq!(
            rtdb_columnar::read_value(batch.schema().field(0), batch.column(0).as_ref(), 0)
                .unwrap(),
            Value::Utf8("two".into())
        );

        let changes = || Changes {
            branch: MAIN_BRANCH.into(),
            tables: BTreeSet::new(),
            after: Some(first.basis),
            until: Some(second.basis),
            order: ChangeOrder::Ascending,
            images: ChangeImages::Both,
            limit: 1,
            wait: Duration::ZERO,
        };
        let page = driver.changes(changes(), &cancel).await.unwrap();
        assert!(page.complete);
        assert_eq!(page.through, second.basis);
        assert_eq!(page.groups.len(), 1);
        let [closed, opened] = page.groups[0].rows.as_slice() else { panic!("expected a closure and an opening"); };
        assert!(matches!(closed.kind, ChangeKind::Closed));
        assert!(matches!(opened.kind, ChangeKind::Opened));
        assert_eq!(
            closed.before.as_ref().unwrap().cells["title"],
            Value::Utf8("one".into())
        );
        assert_eq!(
            opened.after.as_ref().unwrap().cells["title"],
            Value::Utf8("two".into())
        );

        driver
            .database
            .lock()
            .await
            .checkpoint(vec![])
            .await
            .unwrap();
        let error = driver.changes(changes(), &cancel).await.err().unwrap();
        assert_eq!(error.code, "rtdb/cursor-expired");
        let from_beginning = Changes { after: None, ..changes() };
        let error = driver.changes(from_beginning, &cancel).await.err().unwrap();
        assert_eq!(error.code, "rtdb/cursor-expired");
    }

    #[tokio::test]
    async fn native_sql_reads_checkpoint_runs_with_the_applied_suffix() {
        use std::sync::atomic::{AtomicI64, Ordering};
        use rtdb_storage::{ObjectKey, ObjectStore};

        let journal = MemoryJournal::default();
        let id = Uuid::from_u128(2);
        let node = IpAddr::from([127, 0, 0, 1]);
        let store = Arc::new(MemoryStore::default());
        let kms = Arc::new(LocalKms::new(|| 10));
        let clock = Arc::new(AtomicI64::new(10));
        let open = |identity| {
            let clock = Arc::clone(&clock);
            MultiDatabase::new(
                MultiOptions {
                    database: id, stream: reference_genesis(id).stream_id(), node,
                    lease_micros: 100, drift_micros: 1,
                },
                Arc::new(journal.handle(identity)), store.clone(), kms.clone(), Arc::new(move || Timestamp(clock.load(Ordering::Relaxed))),
            ).unwrap().with_stream_genesis(reference_genesis(id)).unwrap()
        };
        let database = open(Identity::from_static("urn:rtdb:test:1"));
        database.create().await.unwrap();
        let driver = MultiServing::new(database, MemoryBudget::new(64 << 20));
        driver.tick(&BTreeSet::from([node])).await.unwrap();
        let cancel = CancellationToken::new();
        let mut initial = write(1, "checkpoint row", None);
        let Op::Put { rows, .. } = &mut initial.ops[0] else { panic!("expected a put") };
        let mut retained_row = rows[0].clone();
        retained_row.id = EntityId::Integer(2);
        retained_row.cells.insert("title".into(), Cell::Value(Value::Utf8("recover from run".into())));
        rows.push(retained_row);
        let first = driver.transact(initial, &cancel).await.unwrap();
        let source = || QuerySource { branch: MAIN_BRANCH.into(), at: At::Latest, layer: Layer::Merged };
        assert!(driver.query_sql(source(), Timestamp(20), &cancel).await.unwrap().1.is_none());
        let manifest_id = driver.checkpoint_journal(1).await.unwrap().unwrap();

        let read = |view: QueryView, storage: Arc<BufferPool>, statement: &'static str| {
            let memory = Arc::clone(&driver.memory);
            let cancel = cancel.clone();
            async move {
                let catalog = CatalogSnapshot::new("xtdb", std::collections::BTreeMap::from([(
                    "xtdb".into(), DatabaseSnapshot { partitions: vec![view.snapshot], storage },
                )]), false).unwrap();
                let prepared = rtdb_sql::prepare_in(statement, &catalog, &Default::default(), &memory).unwrap();
                let context = QueryContext::new(
                    catalog, Arc::clone(&memory), Timestamp(20), "UTC", QueryOptions::default(), &cancel,
                ).unwrap();
                let mut cursor = PreparedQuery::from_prepared(prepared, &memory).unwrap()
                    .execute(context, Vec::new()).await.unwrap();
                let mut rows = Vec::new();
                while let Some(batch) = cursor.next_batch().await.unwrap() {
                    let batch = batch.batch();
                    for row in 0..batch.num_rows() {
                        rows.push(rtdb_columnar::read_value(batch.schema().field(0), batch.column(0).as_ref(), row).unwrap());
                    }
                }
                rows
            }
        };
        let (point, scan) = tokio::join!(
            driver.query_sql(source(), Timestamp(20), &cancel),
            driver.query_sql(source(), Timestamp(20), &cancel),
        );
        let (mounted, storage) = point.unwrap();
        let storage = storage.unwrap();
        let (scan, shared) = scan.unwrap();
        let shared = shared.unwrap();
        assert!(Arc::ptr_eq(&storage, &shared));
        let table = TableRef::new("public", "notes");
        assert_eq!(mounted.cut.basis, first.basis);
        assert!(mounted.snapshot.iter_segments(&table).all(|segment| segment.row_count() == 0));
        assert!(mounted.snapshot.trie_entries(&table)[0].run_index.is_some());
        let (point, scan) = tokio::join!(
            read(mounted, Arc::clone(&storage), "SELECT title FROM notes WHERE _id = 1"),
            read(scan, shared, "SELECT title FROM notes ORDER BY _id"),
        );
        assert_eq!(point, [Value::Utf8("checkpoint row".into())]);
        assert_eq!(scan, [Value::Utf8("checkpoint row".into()), Value::Utf8("recover from run".into())]);

        let restarted = MultiServing::new(open(Identity::from_static("urn:rtdb:test:2")), Arc::clone(&driver.memory));
        let (replayed, reopened) = restarted.query_sql(source(), Timestamp(20), &cancel).await.unwrap();
        assert_eq!(replayed.cut.basis, first.basis);
        assert_eq!(read(replayed, reopened.unwrap(), "SELECT title FROM notes WHERE _id = 1").await,
            [Value::Utf8("checkpoint row".into())]);

        let next = driver.transact(write(2, "suffix row", None), &cancel).await.unwrap();
        let (latest, retained) = driver.query_sql(source(), Timestamp(20), &cancel).await.unwrap();
        assert_eq!(latest.cut.basis, next.basis);
        let retained = retained.unwrap();
        assert!(Arc::ptr_eq(&storage, &retained));
        assert!(latest.snapshot.iter_segments(&table).next().is_some());
        assert_eq!(read(latest, retained, "SELECT title FROM notes WHERE _id = 1").await,
            [Value::Utf8("suffix row".into())]);

        driver.shutdown_writer().await.unwrap();
        let manifest = rtdb_store::read_manifest(store.as_ref(), kms.as_ref(), manifest_id).await.unwrap();
        let files = manifest.contents().sql.unwrap();
        let seed = ObjectKey::new(files.state.to_string()).unwrap();
        let ciphertext = store.get(&seed).await.unwrap();
        let successor = MultiServing::new(open(Identity::from_static("urn:rtdb:test:3")), Arc::clone(&driver.memory));
        assert!(matches!(successor.tick(&BTreeSet::from([node])).await.unwrap(), rtdb_db::Role::Writer(_)));
        let intermediate = successor.transact(write(4, "successor row", None), &cancel).await.unwrap();
        clock.store(18, Ordering::Relaxed);
        let newest = successor.transact(write(5, "newest row", None), &cancel).await.unwrap();
        let pinned = Timestamp(newest.system_time.0 - 1);
        assert!(pinned > intermediate.system_time);
        store.delete(&seed).await.unwrap();
        clock.store(61, Ordering::Relaxed);
        assert!(matches!(successor.tick(&BTreeSet::from([node])).await.unwrap(), rtdb_db::Role::Writer(_)));

        for (at, expected, title) in [
            (At::AsOf(first.system_time), first.basis, "checkpoint row"),
            (At::AsOf(next.system_time), next.basis, "suffix row"),
            (At::AsOf(pinned), intermediate.basis, "successor row"),
            (At::Exactly(intermediate.basis), intermediate.basis, "successor row"),
            (At::Latest, newest.basis, "newest row"),
        ] {
            let (cold, backing) = successor.query_sql(QuerySource { at, ..source() }, Timestamp(20), &cancel).await.unwrap();
            assert_eq!(cold.cut.basis, expected);
            assert_eq!(read(cold, backing.unwrap(), "SELECT title FROM notes WHERE _id = 1").await,
                [Value::Utf8(title.into())]);
        }
        let older = QuerySource { at: At::AsOf(Timestamp(first.system_time.0 - 1)), ..source() };
        assert!(successor.query_sql(older, Timestamp(20), &cancel).await.err().unwrap()
            .is(rtdb_types::AnomalyKind::MissingObject));
        assert!(successor.database.lock().await.needs_cold_recovery());

        let mut catalog_change = write(3, "new table", None);
        let Op::Put { table, .. } = &mut catalog_change.ops[0] else { panic!("expected a put") };
        *table = TableRef::new("public", "other");
        let unavailable = successor.transact(catalog_change.clone(), &cancel).await.unwrap_err();
        assert!(unavailable.is(rtdb_types::AnomalyKind::MissingObject));
        assert!(successor.query_sql(source(), Timestamp(20), &cancel).await.unwrap().1.is_some());
        store.put(&seed, ciphertext).await.unwrap();

        let run = ObjectKey::new(files.runs.to_string()).unwrap();
        let ciphertext = store.get(&run).await.unwrap();
        store.delete(&run).await.unwrap();
        assert!(successor.transact(catalog_change.clone(), &cancel).await.unwrap_err()
            .is(rtdb_types::AnomalyKind::MissingObject));
        store.put(&run, ciphertext).await.unwrap();
        successor.transact(catalog_change, &cancel).await.unwrap();
        let (latest, storage) = successor.query_sql(source(), Timestamp(20), &cancel).await.unwrap();
        assert!(storage.is_none());
        assert!(latest.snapshot.contains_table(&TableRef::new("public", "other")));
        let storage = Arc::new(BufferPool::new(store, driver.memory.limit_bytes()));
        assert_eq!(read(latest, storage.clone(), "SELECT title FROM notes WHERE _id = 2").await,
            [Value::Utf8("recover from run".into())]);

        struct ExactPredecessor {
            predecessor: Basis,
            successor: Basis,
        }
        impl ServingAuthority for ExactPredecessor {
            fn acquire(&self) -> rtdb_stream_journal::BoxFuture<'_, Result<rtdb_db::ServingPermit>> {
                Box::pin(async {
                    rtdb_db::ServingPermit::bounded(Duration::ZERO, Duration::from_secs(1), Arc::new(|| Some(Duration::ZERO)))
                })
            }

            fn translate_exact_basis(&self, basis: Basis) -> rtdb_stream_journal::BoxFuture<'_, Result<Basis>> {
                Box::pin(async move {
                    assert_eq!(basis, self.predecessor);
                    Ok(self.successor)
                })
            }
        }
        let predecessor = Basis::new([2; 16], intermediate.basis.position());
        let successor = successor.with_public_serving_authority(Arc::new(ExactPredecessor { predecessor, successor: intermediate.basis }));
        let (historical, backing) = successor.query_sql(QuerySource { at: At::Exactly(predecessor), ..source() }, Timestamp(20), &cancel).await.unwrap();
        assert_eq!(historical.cut.basis, intermediate.basis);
        assert_eq!(read(historical, backing.unwrap_or(storage), "SELECT title FROM notes WHERE _id = 1").await,
            [Value::Utf8("successor row".into())]);
    }

    #[tokio::test]
    async fn a_waiting_change_page_answers_when_the_next_write_applies() {
        let journal = MemoryJournal::default();
        let node = IpAddr::from([127, 0, 0, 1]);
        let database = MultiDatabase::new(
            MultiOptions { database: Uuid::from_u128(1), stream: reference_genesis(Uuid::from_u128(1)).stream_id(), node, lease_micros: 100, drift_micros: 1 },
            Arc::new(journal.handle(Identity::from_static("urn:rtdb:test:1"))),
            Arc::new(MemoryStore::default()),
            Arc::new(LocalKms::new(|| 10)),
            Arc::new(|| Timestamp(10)),
        )
        .unwrap().with_stream_genesis(reference_genesis(Uuid::from_u128(1))).unwrap();
        database.create().await.unwrap();
        let driver = Arc::new(MultiServing::new(database, MemoryBudget::new(64 * 1024 * 1024)));
        driver.tick(&BTreeSet::from([node])).await.unwrap();
        let cancel = CancellationToken::new();
        let first = driver.transact(write(1, "one", None), &cancel).await.unwrap();
        let wait = Duration::from_secs(30);
        let request = Changes {
            branch: MAIN_BRANCH.into(), tables: BTreeSet::new(), after: Some(first.basis), until: None,
            order: ChangeOrder::Ascending, images: ChangeImages::Both, limit: 1, wait,
        };
        let waiting = tokio::spawn({
            let (driver, cancel) = (Arc::clone(&driver), cancel.clone());
            async move { driver.changes(request, &cancel).await }
        });
        tokio::task::yield_now().await;
        let second = driver.transact(write(2, "two", None), &cancel).await.unwrap();
        let page = tokio::time::timeout(Duration::from_secs(10), waiting).await
            .expect("the page answers when the write applies, not when the wait runs out").unwrap().unwrap();
        assert_eq!(page.groups.len(), 1);
        assert_eq!(page.through, second.basis);
    }

    #[tokio::test]
    async fn multi_serving_scoped_requires_preserves_projected_coordinates() {
        use rtdb_tx::transact::{Declaration, Guard, REQUIREMENT_FAILED, Version, Visibility};
        use rtdb_types::rtdb_v1::LabelScope;

        let journal = MemoryJournal::default();
        let id = Uuid::from_u128(1);
        let node = IpAddr::from([127, 0, 0, 1]);
        let database = MultiDatabase::new(
            MultiOptions { database: id, stream: reference_genesis(id).stream_id(), node, lease_micros: 100, drift_micros: 1 },
            Arc::new(journal.handle(Identity::from_static("urn:rtdb:test:1"))),
            Arc::new(MemoryStore::default()),
            Arc::new(LocalKms::new(|| 10)), Arc::new(|| Timestamp(10)),
        ).unwrap().with_stream_genesis(reference_genesis(id)).unwrap();
        database.create().await.unwrap();
        let driver = MultiServing::new(database, MemoryBudget::new(64 * 1024 * 1024));
        driver.tick(&BTreeSet::from([node])).await.unwrap();
        assert!(driver.features().contains(&TRANSACT_REQUIRES));
        let cancel = CancellationToken::new();
        let mut declared = write(1, "declaration", None);
        declared.ops = vec![Op::Declare {
            table: TableRef::new("public", "notes"), change: Declaration::Visibility(Visibility { column: "label".into() }),
        }];
        assert_eq!(driver.transact(declared, &cancel).await.unwrap().outcome, Outcome::Then);
        let labelled = |key, label, id| {
            let mut submission = write(key, "row", None);
            let Op::Put { rows, .. } = &mut submission.ops[0] else { unreachable!() };
            rows[0].id = EntityId::Integer(id);
            rows[0].valid = Some(Interval::ALL.into());
            rows[0].cells.insert("label".into(), Cell::Value(Value::Binary(vec![label])));
            submission
        };
        let scope = ServingScope {
            labels: LabelScope { read: BTreeSet::from([vec![1]]), write: BTreeSet::from([vec![1]]) },
            receipt_namespace: [7; 32], custody_evidence: false, hold: None,
        };
        let receipt = driver.transact_scoped(labelled(2, 1, 1), scope.clone(), &cancel).await.unwrap();
        assert_eq!(receipt.outcome, Outcome::Then);
        let raw = driver.transact(labelled(3, 2, 2), &cancel).await.unwrap();
        let source = QuerySource { branch: MAIN_BRANCH.into(), at: At::Linearizable, layer: Layer::Merged };
        let view = driver.query_scoped(source, true, Timestamp(11), &scope, &cancel).await.unwrap();
        assert_eq!(view.cut.basis, receipt.basis);
        assert_ne!(view.cut.basis.incarnation(), raw.basis.incarnation());
        let claim = view.claim.unwrap();
        let changes = || Changes {
            branch: MAIN_BRANCH.into(), tables: BTreeSet::new(), after: Some(receipt.basis), until: None,
            order: ChangeOrder::Ascending, images: ChangeImages::Both, limit: 1, wait: Duration::ZERO,
        };
        let page = driver.changes_scoped(changes(), &scope, &cancel).await.unwrap();
        assert_eq!(page.through, receipt.basis);
        assert!(page.groups.is_empty());
        let status = driver.tx_status_scoped(&[2; 16], &scope, &cancel).await.unwrap();
        assert_eq!(status.basis, receipt.basis);
        assert!(status.replayed);
        assert!(driver.tx_status(&[2; 16], &cancel).await.is_err());

        let version = |id, expect| Guard::Version {
            branch: MAIN_BRANCH.into(), table: TableRef::new("public", "notes"),
            id: EntityId::Integer(id), valid_at: None, expect,
        };
        let mut transaction = labelled(4, 1, 3);
        transaction.require.push(TRANSACT_REQUIRES.into());
        transaction.requires = vec![
            Guard::Unchanged(claim),
            version(1, Version::Written(receipt.basis)),
            version(2, Version::Absent),
        ];
        transaction.guards = vec![version(3, Version::Present)];
        transaction.otherwise = labelled(5, 1, 4).ops;

        let refused = driver.transact_scoped(transaction.clone(), scope.clone(), &cancel).await.unwrap();
        assert_eq!(refused.outcome, Outcome::Refused {
            error: Anomaly::new(AnomalyCategory::Conflict, REQUIREMENT_FAILED, "Requirement 2 failed"),
        });
        assert_eq!(refused.basis, receipt.basis);
        assert_eq!(refused.system_time, receipt.system_time);
        assert!(driver.changes_scoped(changes(), &scope, &cancel).await.unwrap().groups.is_empty());
        let replayed = Receipt { replayed: true, ..refused };
        let retry = driver.transact_scoped(transaction.clone(), scope.clone(), &cancel).await.unwrap();
        assert_eq!(retry, replayed);
        assert_eq!(driver.tx_status_scoped(&transaction.key, &scope, &cancel).await.unwrap(), replayed);
        assert_eq!(driver.tx_status(&transaction.key, &cancel).await.unwrap_err().code, "rtdb/unknown-transaction");

        transaction.key = vec![5; 16];
        transaction.requires.truncate(2);
        let selected = driver.transact_scoped(transaction, scope.clone(), &cancel).await.unwrap();
        assert_eq!(selected.outcome, Outcome::Otherwise { failed: vec![0] });
        let page = driver.changes_scoped(changes(), &scope, &cancel).await.unwrap();
        assert_eq!(page.through, selected.basis);
        let [group] = page.groups.as_slice() else { panic!("expected one change group"); };
        let [row] = group.rows.as_slice() else { panic!("expected one changed row"); };
        assert_eq!(row.id, EntityId::Integer(4));
    }

    #[tokio::test]
    async fn multi_serving_caches_exact_snapshot_invalidates_on_erasure_and_clears_on_drain() {
        async fn open_driver(memory: &Arc<MemoryBudget>, node: IpAddr) -> Arc<MultiServing> {
            let journal = MemoryJournal::default();
            let id = Uuid::from_u128(19);
            let database = MultiDatabase::new(
                MultiOptions { database: id, stream: reference_genesis(id).stream_id(), node, lease_micros: 100, drift_micros: 1 },
                Arc::new(journal.handle(Identity::from_static("urn:rtdb:test:1"))),
                Arc::new(MemoryStore::default()),
                Arc::new(LocalKms::new(|| 10)),
                Arc::new(|| Timestamp(10)),
            ).unwrap().with_stream_genesis(reference_genesis(id)).unwrap();
            database.create().await.unwrap();
            Arc::new(MultiServing::new(database, Arc::clone(memory)).with_residence_gate())
        }

        let node = IpAddr::from([127, 0, 0, 1]);
        let memory = MemoryBudget::new(64 * 1024 * 1024);
        let driver = Box::pin(open_driver(&memory, node)).await;
        driver.tick(&BTreeSet::from([node])).await.unwrap();
        let cancel = CancellationToken::new();

        let first = driver.transact(write(1, "one", None), &cancel).await.unwrap();
        let source = QuerySource { branch: MAIN_BRANCH.into(), at: At::Exactly(first.basis), layer: Layer::Merged };
        {
            let (view1, _) = driver.query_sql(source.clone(), Timestamp(11), &cancel).await.unwrap();
            let (view2, _) = driver.query_sql(source.clone(), Timestamp(11), &cancel).await.unwrap();
            let seg1 = view1.snapshot.segments(&TableRef::new("public", "notes"));
            let seg2 = view2.snapshot.segments(&TableRef::new("public", "notes"));
            assert!(Arc::ptr_eq(&seg1[0], &seg2[0]));
        }

        let mut erase = write(2, "unused", None);
        erase.ops = vec![Op::Erase {
            branch: Some(MAIN_BRANCH.into()),
            table: TableRef::new("public", "notes"),
            ids: vec![EntityId::Integer(1)],
        }];
        driver.transact(erase, &cancel).await.unwrap();
        let erased = driver.query_sql(source, Timestamp(12), &cancel).await.err().expect("erased cut rejected");
        assert_eq!(erased.code, "rtdb/erased-under-view");

        let latest = QuerySource { branch: MAIN_BRANCH.into(), at: At::Latest, layer: Layer::Merged };
        {
            let (after_erase, _) = driver.query_sql(latest, Timestamp(12), &cancel).await.unwrap();
            assert_eq!(after_erase.snapshot.segments(&TableRef::new("public", "notes"))[0].row_count(), 0);
        }
        let retained_before_drain = memory.used_bytes();

        driver.drain_residence().await.unwrap();
        let retained_after_drain = memory.used_bytes();
        assert!(retained_after_drain < retained_before_drain, "drain_residence should drop cached snapshot ({retained_after_drain} < {retained_before_drain})");
    }
}
