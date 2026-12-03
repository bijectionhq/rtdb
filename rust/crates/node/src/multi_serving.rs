use std::future::Future;
use std::{collections::BTreeSet, net::IpAddr, sync::{Arc, Weak}, time::Duration};

use async_trait::async_trait;
use rtdb_crypt::tokens::TokenAuthority;
use rtdb_storage::cache::BufferPool;
use rtdb_db::{DomainStorage, JobDispatcher, LeasedRoot, MultiDatabase, Parked, ReclaimedKeys, Role, SessionLease, WritePipeline};
use rtdb_index::{fold_meta::FoldMeta, head::{Cut, HeadState}};
use rtdb_index::store::{KeyRange, StorePage, StoreRead, StoreWriterClaim, StoreWriterHandoff, sizes::StorageSizes};
use rtdb_tx::transact::{
    CustodyGroupId, CustodyWriterFence, ROW_CUSTODY, Receipt, Transact, TrustedCustodyCommand, workload,
};
use rtdb_types::{
    Anomaly, AnomalyCategory, AnomalyKind, EntityId, MemoryBudget, MemoryReservation, Result, TableRef, Timestamp,
    kernel::KeyName,
    rtdb_v1::{At, Basis, ClaimEvidence},
};
use tokio::{sync::Mutex, time::Instant};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::serving::{
    ChangeGroup, ChangeOrder, ChangePage, Changes, Claim, CustodyScan, DEFAULT_ROOT_LEASE, LeasedHead, NodeRootLeases, QueryHead, QuerySource, QueryView, ROW_VISIBILITY, RootLease, RootLeases,
    ServingDriver, ServingScope, StoreReadTurn, StoreVersionHoldKey, StoreVersionHoldReply, StoreVersionHoldRequest,
    StoreChangedKeys, StoreChanges, StoreWatch, StoreWatchResult, TimedStoreAppend, TimedStoreReceipt,
    WorkloadReadCut, change_page, claim_scope, cut, require_unlabelled_store,
};
use crate::{Database, DatabaseCatalog};

mod derived;
#[cfg(any(test, feature = "testing"))]
pub(crate) mod cell;
mod read_fence;
mod view_cache;
mod work_gate;
pub use work_gate::WriterWorkGate;

pub(crate) struct MultiSqlDelivery {
    pub(crate) catalog: Arc<DatabaseCatalog>,
    pub(crate) attachment: Weak<Database>,
    pub(crate) generation: Option<u64>,
    pub(crate) groups: BTreeSet<CustodyGroupId>,
    pub(crate) root_lease: Option<RootLease>,
}

impl MultiSqlDelivery {
    async fn check_root(&self) -> Result<()> {
        match &self.root_lease {
            Some(lease) => lease.check().await,
            None => Ok(()),
        }
    }
}

#[async_trait]
impl rtdb_query::QueryDeliveryGuard for MultiSqlDelivery {
    async fn check(&self, cancellation: &CancellationToken) -> Result<()> {
        self.check_root().await?;
        let attachment = self.attachment.upgrade().ok_or_else(interrupted)?;
        self.catalog.with_current_attachment(&attachment, || Ok(()))?;
        let driver = attachment.serving_driver().ok_or_else(interrupted)?;
        driver.check_read_delivery(self.generation, &self.groups, cancellation).await?;
        self.catalog.with_current_attachment(&attachment, || Ok(()))
    }

    async fn release_permit(&self, cancellation: &CancellationToken) -> Result<Option<rtdb_storage::sealing::ReleasePermit>> {
        self.check_root().await?;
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

/// Passive value: a head, the key generation it reads with and the root it was built on, read as one, with an instant
/// at which that root was still current.
struct HeadReply {
    head: HeadState,
    generation: u64,
    root: Option<LeasedRoot>,
    known_current: Instant,
}

pub struct MultiServing {
    database: Arc<Mutex<MultiDatabase>>,
    generations: rtdb_db::GenerationChecker,
    writes: Arc<WritePipeline>,
    jobs: std::sync::Mutex<Option<CancellationToken>>,
    incarnation: [u8; 16],
    tokens: TokenAuthority,
    features: Vec<&'static str>,
    memory: Arc<MemoryBudget>,
    storage: Arc<BufferPool>,
    placement_cpu: Option<Arc<rtdb_query::QueryCpu>>,
    route: Option<Arc<dyn MultiWriteRoute>>,
    work_gate: Option<Arc<WriterWorkGate>>,
    residence_gate: Option<WriterWorkGate>,
    heads: view_cache::FreshViewCoalescer<Arc<HeadReply>>,
    exact_mirror: rtdb_db::ExactQuorumMirror,
    quorum_head: view_cache::FreshViewCoalescer<rtdb_db::QuorumHead>,
    root_leases: Option<Arc<NodeRootLeases>>,
    root_lease_length: Duration,
}

/// Passive: the `RootLeases` of one database incarnation, over its storage domain's ledger.
pub struct DomainRootLeases {
    storage: Arc<DomainStorage>,
    inc: Uuid,
}

impl DomainRootLeases {
    pub fn new(storage: Arc<DomainStorage>, inc: Uuid) -> Self {
        Self { storage, inc }
    }
}

#[async_trait]
impl RootLeases for DomainRootLeases {
    async fn lease(&self, session: [u8; 16], lease: SessionLease) -> Result<()> {
        self.storage.lease_session(self.inc, session, lease).await
    }

    async fn end(&self, session: [u8; 16]) -> Result<()> {
        self.storage.end_session(self.inc, session).await
    }

    async fn registered(&self, root: &LeasedRoot) -> Result<bool> {
        self.storage.root_registered(root.inc, root.through, root.digest).await
    }

    fn collection_grace(&self) -> Duration {
        self.storage.collection_grace()
    }

    fn drift(&self) -> Duration {
        self.storage.drift()
    }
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
        &self, read: StoreRead, at: At, _now: Timestamp, cancellation: &CancellationToken,
    ) -> Result<(StorePage, FollowerStoreDelivery)> {
        self.serving.serve(async {
            cancellation.run_until_cancelled(async {
                let at = self.confirmed(at).await?;
                let (head, generation, _lease) = self.leased_follower_head().await?;
                let selected = cut::resolve(&head, &self.serving.storage, at).await?;
                let page = crate::serving::store_page(&head, &self.serving.storage, selected, &read).await?;
                let database = self.serving.database.lock().await;
                database.check_follower_store_basis(&self.owner, page.cut.basis, std::slice::from_ref(&read.range)).await?;
                database.check_generation(generation).await?;
                let delivery = FollowerStoreDelivery { basis: page.cut.basis, generation, owner: Arc::downgrade(&self.owner) };
                Ok((page, delivery))
            }).await.ok_or_else(interrupted)?
        }).await
    }

    async fn follower_head(&self) -> Result<(HeadState, u64)> {
        let (head, generation) = self.serving.database.lock().await.follower_head(&self.owner)?;
        require_plain_follower(&head.meta)?;
        Ok((head, generation))
    }

    /// Unlike the holder's, the root is read under the same lock as the head: the follower's head may lag the holder's
    /// newest root, and replay can move both between two locks.
    async fn leased_follower_head(&self) -> Result<(HeadState, u64, Option<RootLease>)> {
        let read_at = Instant::now();
        let (head, generation, root) = {
            let database = self.serving.database.lock().await;
            let (head, generation) = database.follower_head(&self.owner)?;
            (head, generation, self.serving.leased_root(&database))
        };
        require_plain_follower(&head.meta)?;
        let known_current = match (&self.serving.root_leases, &root) {
            (Some(leases), Some(root)) => leases.confirmed(root).await?,
            _ => read_at,
        };
        let reply = HeadReply { head, generation, root, known_current };
        let lease = self.serving.lease(&reply);
        Ok((reply.head, reply.generation, lease))
    }

    pub async fn check_store_delivery(
        &self, delivery: &FollowerStoreDelivery, ranges: &[KeyRange], cancellation: &CancellationToken,
    ) -> Result<()> {
        self.serving.serve(async {
            cancellation.run_until_cancelled(async {
                if !delivery.owner.ptr_eq(&Arc::downgrade(&self.owner)) {
                    return Err(interrupted());
                }
                let (head, generation) = self.follower_head().await?;
                if generation != delivery.generation
                    || head.cut().basis.incarnation() != delivery.basis.incarnation()
                {
                    return Err(interrupted());
                }
                let database = self.serving.database.lock().await;
                database.check_follower_store_basis(&self.owner, delivery.basis, ranges).await?;
                database.check_generation(generation).await
            }).await.ok_or_else(interrupted)?
        }).await
    }

    pub async fn watch_store(&self, watch: &StoreWatch, cancellation: &CancellationToken) -> Result<(StoreWatchResult, FollowerStoreDelivery)> {
        self.follower_head().await?;
        let (result, generation) = self.serving.watch_store_with_generation(watch, cancellation).await?;
        let delivery = FollowerStoreDelivery { basis: watch.after, generation, owner: Arc::downgrade(&self.owner) };
        self.check_store_delivery(&delivery, &watch.ranges, cancellation).await?;
        Ok((result, delivery))
    }

    pub async fn changed_store_keys(&self, changes: &StoreChanges, cancellation: &CancellationToken) -> Result<(StoreChangedKeys, FollowerStoreDelivery)> {
        self.follower_head().await?;
        let (page, generation) = self.serving.changed_store_keys_with_generation(changes, cancellation).await?;
        let delivery = FollowerStoreDelivery { basis: changes.after, generation, owner: Arc::downgrade(&self.owner) };
        self.check_store_delivery(&delivery, changes.ranges(), cancellation).await?;
        Ok((page, delivery))
    }

    pub async fn query_ranked_ivf(&self, _source: QuerySource, _target: &crate::serving::ranked_ivf::Target,
        _now: Timestamp, _observe_progress: bool, _cancellation: &CancellationToken,
    ) -> Result<(QueryView, crate::serving::ranked_ivf::Catalog, Option<MultiFollowerProgress>)> {
        Err(crate::serving::ranked_ivf::unsupported())
    }

    pub async fn query_ranked_artefacts(&self, _database: &str, source: QuerySource, now: Timestamp,
        observe_progress: bool, cancellation: &CancellationToken,
    ) -> Result<(QueryView, Option<MultiFollowerProgress>)> {
        self.query(source, now, observe_progress, cancellation).await
    }

    async fn progress(&self, cut: Cut, observe: bool, cancellation: &CancellationToken)
        -> Result<Option<MultiFollowerProgress>> {
        self.serving.serve(async {
            if !observe { return Ok(None); }
            cancellation.run_until_cancelled(async {
                let mut database = self.serving.database.lock().await;
                database.follower_head(&self.owner)?;
                let applied_position = cut.basis.position();
                let retained_from = Basis::new(cut.basis.incarnation(), 0);
                let (writer_head, writer_head_position) = database.follower_writer_head(&self.owner).await?;
                if writer_head.incarnation() != cut.basis.incarnation() || writer_head_position < applied_position {
                    return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb/follower-progress-unavailable", "The writer head does not cover the selected follower cut"));
                }
                Ok(Some(MultiFollowerProgress { applied_position, retained_from, writer_head, writer_head_position }))
            }).await.ok_or_else(interrupted)?
        }).await
    }

    pub async fn query(
        &self, source: QuerySource, now: Timestamp, observe_progress: bool, cancellation: &CancellationToken,
    ) -> Result<(QueryView, Option<MultiFollowerProgress>)> {
        let view = self.query_view(source, now, cancellation).await?;
        let progress = self.progress(view.cut, observe_progress, cancellation).await?;
        Ok((view, progress))
    }

    /// Select a locally retained head for an assigned exact scope, whose statements each make their own tables resident.
    pub async fn retained_head(
        &self, basis: Basis, now: Timestamp, cancellation: &CancellationToken,
    ) -> Result<QueryHead> {
        self.serving.serve(async {
            cancellation.run_until_cancelled(async {
                let source = QuerySource::new(At::Exactly(basis), cut::Reads::Unknown);
                let (head, cut, generation, root_lease) = self.select(&source, now).await?;
                let custody_scan = CustodyScan::at(&head.meta, self.serving.tokens.custody_vault());
                Ok(QueryHead { head, cut, custody_groups: BTreeSet::new(), custody_scan, key_generation: Some(generation), root_lease })
            }).await.ok_or_else(interrupted)?
        }).await
    }

    async fn query_view(
        &self, source: QuerySource, now: Timestamp, cancellation: &CancellationToken,
    ) -> Result<QueryView> {
        self.serving.serve(async {
            cancellation.run_until_cancelled(async {
                let (head, selected, generation, root_lease) = self.select(&source, now).await?;
                Ok(QueryView {
                    snapshot: cut::snapshot(&head, selected, &source.reads).await?, cut: selected, claim: None, custody_groups: BTreeSet::new(),
                    custody_contributors: Some(BTreeSet::new()), scoped_source_basis: None, label_filter: None,
                    custody_scan: CustodyScan::at(&head.meta, self.serving.tokens.custody_vault()), key_generation: Some(generation),
                    root_lease,
                })
            }).await.ok_or_else(interrupted)?
        }).await
    }

    async fn select(&self, source: &QuerySource, now: Timestamp) -> Result<(HeadState, Cut, u64, Option<RootLease>)> {
        let at = self.confirmed(source.at).await?;
        if !matches!(at, At::Latest | At::AtLeast(_) | At::Exactly(_)) {
            return Err(Anomaly::unsupported("rtdb/follower-source", "The follower selects Latest, AtLeast or Exactly"));
        }
        let (head, generation, root_lease) = self.leased_follower_head().await?;
        let selected = cut::resolve(&head, &self.serving.storage, at).await?;
        require_history(&head, selected, source)?;
        Ok((head, selected, generation, root_lease))
    }

    pub async fn check_delivery(&self, basis: Basis, generation: u64, _now: Timestamp, cancellation: &CancellationToken) -> Result<()> {
        self.serving.serve(async {
            cancellation.run_until_cancelled(async {
                let (head, _) = self.follower_head().await?;
                cut::exact(&head, &self.serving.storage, basis).await?;
                self.serving.database.lock().await.check_generation(generation).await
            }).await.ok_or_else(interrupted)?
        }).await
    }

    pub async fn check_retained_delivery(&self, generation: u64, cancellation: &CancellationToken) -> Result<()> {
        self.serving.serve(async {
            cancellation.run_until_cancelled(async {
                self.follower_head().await?;
                self.serving.database.lock().await.check_generation(generation).await
            }).await.ok_or_else(interrupted)?
        }).await
    }
}

fn require_plain_follower(meta: &FoldMeta) -> Result<()> {
    meta.require_local_custody()?;
    if meta.has_custody_groups() || meta.has_visibility_history() {
        return Err(Anomaly::unsupported("rtdb/follower-plain", "The follower requires a plain Multi database"));
    }
    Ok(())
}

/// Refuses a cut below `head` that the history floor of `head`'s own image no longer covers.
fn require_history(head: &HeadState, selected: Cut, source: &QuerySource) -> Result<()> {
    if selected == head.cut() || source.continues() { return Ok(()); }
    cut::within_history(selected, head.catalog.fold().read_floor())
}

/// Passive value: what an unscoped read's gates admitted against one head.
struct AdmittedRead {
    selected: Cut,
    root_lease: Option<RootLease>,
    custody_scan: Option<CustodyScan>,
}

pub struct ManagedCheckpointRead<'a> {
    pub generation: u64,
    pub table: &'a TableRef,
    pub id: &'a EntityId,
    pub carrier: &'a [u8],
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
    async fn changed_store_keys_with_generation(&self, changes: &StoreChanges, cancellation: &CancellationToken) -> Result<(StoreChangedKeys, u64)> {
        self.serve(async {
            cancellation.run_until_cancelled(async {
                let (head, generation, _lease) = self.leased(self.current_head()).await?;
                require_unlabelled_store(&head.meta)?;
                let floor = Basis::new(self.incarnation, head.meta.store_history_floor());
                let page = crate::serving::changed_store_keys(&head, &self.storage, &self.memory, crate::serving::batches::Recent::none(), changes, floor).await?;
                Ok((page, generation))
            }).await.ok_or_else(interrupted)?
        }).await
    }

    async fn watch_store_with_generation(&self, watch: &StoreWatch, cancellation: &CancellationToken) -> Result<(StoreWatchResult, u64)> {
        self.serve(async {
            cancellation.run_until_cancelled(async {
                let mut applied = self.database.lock().await.watch_applied();
                loop {
                    applied.mark_seen();
                    let (head, generation, lease) = self.leased(self.current_head()).await?;
                    require_unlabelled_store(&head.meta)?;
                    let floor = Basis::new(self.incarnation, head.meta.store_history_floor());
                    let through = head.cut().basis;
                    crate::serving::require_store_closure_ready(&head, &self.storage, &watch.ranges, watch.after).await?;
                    let touches = crate::serving::store_touches(&head, &self.storage, &self.memory, crate::serving::batches::Recent::none(), watch.after, through).await?;
                    let result = watch.inspect(&touches, floor, through)?;
                    if result.touched.is_some() || Instant::now() >= watch.deadline {
                        return Ok((result, generation));
                    }
                    drop((head, lease));
                    applied.changed(watch.deadline).await?;
                }
            }).await.ok_or_else(interrupted)?
        }).await
    }

    async fn serve<T>(&self, operation: impl Future<Output = Result<T>>) -> Result<T> {
        let _admitted = self.work_gate.as_ref().map(|gate| gate.enter()).transpose()?;
        self.serve_owned(operation).await
    }

    async fn serve_owned<T>(&self, operation: impl Future<Output = Result<T>>) -> Result<T> {
        let _residence = self.residence_gate.as_ref().map(WriterWorkGate::enter).transpose()?;
        operation.await
    }

    pub async fn assign_follower(self: &Arc<Self>) -> Result<MultiFollower> {
        let owner = Arc::new(());
        let mut database = self.database.lock().await;
        database.assign_follower(&owner).await?;
        let (head, _) = database.follower_head(&owner)?;
        require_plain_follower(&head.meta)?;
        Ok(MultiFollower { serving: Arc::clone(self), owner })
    }

    /// The journal holds this database has applied and not released.
    pub async fn active_journal_holds(&self) -> Vec<[u8; 16]> {
        self.database.lock().await.journal_holds()
    }

    /// Releases the journal hold `id` as one writer turn, and reports whether it was active.
    pub async fn release_journal_hold(&self, id: [u8; 16]) -> Result<bool> {
        self.writes.release_journal_hold(id).await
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

    /// The holder this serves; the control plane drives its tenure through it.
    pub fn database(&self) -> &Arc<Mutex<MultiDatabase>> { &self.database }

    pub fn new(database: MultiDatabase, memory: Arc<MemoryBudget>, buffers: Arc<BufferPool>) -> Self {
        let incarnation = database.incarnation();
        let tokens = database.token_authority();
        let mut features = database.write_features().to_vec();
        features.extend([
            "query", "query.track", "query.page", rtdb_types::rtdb_v1::QUERY_WRITTEN_BASIS,
            "query.linearizable", "changes", "changes.progress-only", "transact", "tx-status",
            "sql.history", "sql.search", "sql.search-table", "sql.nearest-table", "sql.cosine-distance",
            rtdb_types::rtdb_v1::CLEAR_RANK_INPUT,
        ]);
        let generations = database.generation_checker();
        let exact_mirror = database.exact_mirror();
        let database = Arc::new(Mutex::new(database));
        let writes = Arc::new(WritePipeline::start(Arc::clone(&database)));
        Self {
            incarnation,
            tokens,
            features,
            database,
            storage: buffers,
            generations,
            writes,
            jobs: Default::default(),
            memory,
            placement_cpu: None,
            route: None,
            work_gate: None,
            residence_gate: None,
            heads: view_cache::FreshViewCoalescer::default(),
            exact_mirror,
            quorum_head: view_cache::FreshViewCoalescer::default(),
            root_leases: None,
            root_lease_length: DEFAULT_ROOT_LEASE,
        }
    }

    /// Guards the root and key generation each read uses; a read still holding them past half the collection grace
    /// leases them through this node's shared session.
    pub fn with_root_leases(mut self, leases: Arc<dyn RootLeases>) -> Self {
        self.root_leases = Some(Arc::new(NodeRootLeases::new(leases, self.root_lease_length)));
        self
    }

    /// Renewed at half this length.
    pub fn with_root_lease_length(mut self, length: Duration) -> Self {
        self.root_lease_length = length;
        self.root_leases = self.root_leases.map(|leases| Arc::new(NodeRootLeases::new(Arc::clone(leases.port()), length)));
        self
    }

    pub fn with_writer_work_gate(mut self, gate: Option<Arc<WriterWorkGate>>) -> Self {
        self.work_gate = gate;
        self
    }

    pub fn with_residence_gate(mut self) -> Self {
        self.residence_gate = Some(WriterWorkGate::default());
        self
    }

    pub async fn drain_residence(&self) -> Result<()> {
        let gate = self.residence_gate.as_ref().ok_or_else(interrupted)?;
        gate.close();
        gate.wait_drained().await;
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

    /// The writer's journal-confirmed head; without a writer lease, this residence's head replayed to the journal.
    async fn current_head(&self) -> Result<HeadReply> {
        match self.confirmed_head().await {
            Err(error) if error.is(AnomalyKind::NoWriter) => {
                let known_current = Instant::now();
                let mut database = self.database.lock().await;
                // `head_at` replays the journal before it answers; the uncapped head is what is wanted.
                let applied = database.head().cut();
                database.head_at(applied).await?;
                let generation = database.generation().ok_or_else(not_open)?;
                Ok(HeadReply { head: database.head(), generation, root: self.leased_root(&database), known_current })
            }
            reply => reply,
        }
    }

    async fn confirmed_head(&self) -> Result<HeadReply> {
        let known_current = Instant::now();
        let (head, generation, root) = self.writes.confirmed_head_with_root().await?;
        let root = self.root_leases.as_ref()
            .and(root)
            .map(|root| LeasedRoot { inc: Uuid::from_bytes(self.incarnation), through: root.through, digest: root.digest });
        Ok(HeadReply { head, generation, root, known_current })
    }

    async fn head_for(&self, at: At) -> Result<HeadReply> {
        match at {
            At::Linearizable => self.linearizable_head().await,
            _ => self.current_head().await,
        }
    }

    /// Flushed files keep every batch, so a change feed reads from position zero.
    fn change_source<'a>(&'a self, head: &'a HeadState, generation: u64) -> crate::serving::ChangeSource<'a> {
        crate::serving::ChangeSource { head, storage: &self.storage, memory: &self.memory, floor: 0, generation: Some(generation), recent: crate::serving::batches::Recent::none() }
    }

    fn leased_root(&self, database: &MultiDatabase) -> Option<LeasedRoot> {
        self.root_leases.as_ref()?;
        database.generation()?;
        database.job_root().map(|root| LeasedRoot { inc: Uuid::from_bytes(self.incarnation), through: root.through, digest: root.digest })
    }

    /// `head` with a guard on its root, for a read that finishes within the call.
    async fn leased(&self, head: impl Future<Output = Result<HeadReply>>) -> Result<(HeadState, u64, Option<RootLease>)> {
        let reply = head.await?;
        let lease = self.lease(&reply);
        Ok((reply.head, reply.generation, lease))
    }

    /// Every holder and follower read is guarded through here, before it reads a file of `reply`'s head. The guard
    /// writes nothing to the ledger unless its holder is still reading past half the collection grace.
    fn lease(&self, reply: &HeadReply) -> Option<RootLease> {
        let leases = self.root_leases.as_ref()?;
        let key = KeyName { domain: reply.head.catalog.incarnation(), generation: reply.generation };
        Some(leases.guard(Claim { root: reply.root, key }, reply.known_current))
    }

    async fn coalesced_head(&self) -> Result<Arc<HeadReply>> {
        Box::pin(self.heads.run(false, |_| {
            Box::pin(async move { self.current_head().await.map(Arc::new) })
        })).await
    }

    /// The head an unscoped read is served from, and what its gates admitted there: the mirrored head where it reads
    /// `source` as the confirmed head would, otherwise the confirmed one.
    async fn admitted_reply(&self, source: &QuerySource) -> Result<(Arc<HeadReply>, AdmittedRead)> {
        if let Some(admitted) = self.mirror_admits(source).await? {
            return Ok(admitted);
        }
        let reply = match source.at {
            At::Linearizable => Arc::new(self.linearizable_head().await?),
            _ => self.coalesced_head().await?,
        };
        let admitted = self.admit_read(&reply, source).await?;
        Ok((reply, admitted))
    }

    /// The mirrored head and what `admit_read` admitted on it, the history floor of the mirror's own image included.
    /// A floor raised past the mirror only makes a cut refusable from then on: the mirror's files still hold every
    /// version at it.
    async fn mirror_admits(&self, source: &QuerySource) -> Result<Option<(Arc<HeadReply>, AdmittedRead)>> {
        let Some(reply) = self.mirrored_head(source.at).await? else { return Ok(None) };
        let admitted = self.admit_read(&reply, source).await?;
        Ok(Some((Arc::new(reply), admitted)))
    }

    /// The committed head, read without the database lock, for an `Exactly` or `AtLeast` read whose basis it covers.
    /// Rows written or floors raised past it leave its cuts as they were, but an erase, a custody revocation or
    /// transfer, or a key destruction there, by this writer or a successor, changes them, so the read then takes the
    /// confirmed path however old its basis.
    async fn mirrored_head(&self, at: At) -> Result<Option<HeadReply>> {
        let (At::Exactly(basis) | At::AtLeast(basis)) = at else { return Ok(None) };
        let known_current = Instant::now();
        let Some(mirrored) = self.exact_mirror.probe(basis) else { return Ok(None) };
        let live = self.quorum_head.run(false, |_| {
            let probe = mirrored.probe.clone();
            async move { probe.head().await }
        }).await?;
        if !live.agrees_through(mirrored.committed_head)? {
            return Ok(None);
        }
        let root = self.root_leases.as_ref()
            .and(mirrored.root)
            .map(|root| LeasedRoot { inc: Uuid::from_bytes(self.incarnation), through: root.through, digest: root.digest });
        Ok(Some(HeadReply { head: mirrored.head, generation: mirrored.generation, root, known_current }))
    }

    /// The gates of an unscoped read, whichever path produced `reply`.
    async fn admit_read(&self, reply: &HeadReply, source: &QuerySource) -> Result<AdmittedRead> {
        reply.head.meta.require_local_custody()?;
        let root_lease = self.lease(reply);
        let selected = cut::resolve(&reply.head, &self.storage, source.at).await?;
        require_history(&reply.head, selected, source)?;
        cut::require_erasures_rewritten(&reply.head, selected, &source.reads).await?;
        Ok(AdmittedRead { selected, root_lease, custody_scan: CustodyScan::at(&reply.head.meta, self.tokens.custody_vault()) })
    }

    async fn open_query_head(&self, at: At, now: Timestamp, cancellation: &CancellationToken) -> Result<QueryHead> {
        self.serve(async {
            cancellation.run_until_cancelled(async {
                let (reply, AdmittedRead { selected, root_lease, custody_scan }) =
                    self.admitted_reply(&QuerySource::new(at, cut::Reads::Unknown)).await?;
                self.generations.check(reply.generation).await?;
                Ok(QueryHead {
                    head: reply.head.clone(), cut: selected, custody_groups: BTreeSet::new(),
                    custody_scan, key_generation: Some(reply.generation),
                    root_lease,
                })
            }).await.ok_or_else(interrupted)?
        }).await
    }

    async fn open_query_view(
        &self, source: QuerySource, track: bool, now: Timestamp, cancellation: &CancellationToken,
    ) -> Result<QueryView> {
        self.serve(async {
            cancellation.run_until_cancelled(async {
                let (reply, admitted) = self.admitted_reply(&source).await?;
                self.open_admitted(reply, admitted, &source, track).await
            }).await.ok_or_else(interrupted)?
        }).await
    }

    #[cfg(test)]
    async fn open_view(&self, reply: Arc<HeadReply>, source: &QuerySource, track: bool) -> Result<QueryView> {
        let admitted = self.admit_read(&reply, source).await?;
        self.open_admitted(reply, admitted, source, track).await
    }

    async fn open_admitted(&self, reply: Arc<HeadReply>, admitted: AdmittedRead, source: &QuerySource, track: bool) -> Result<QueryView> {
        let AdmittedRead { selected, root_lease, custody_scan } = admitted;
        let generation = reply.generation;
        let snapshot = cut::snapshot(&reply.head, selected, &source.reads).await?;
        drop(reply);
        let claim = if track {
            Some(self.tokens.seal_claim(&ClaimEvidence {
                scope: claim_scope(selected.basis),
                footprint: Default::default(),
            }).await?)
        } else {
            None
        };
        self.generations.check(generation).await?;
        Ok(QueryView {
            snapshot, cut: selected, claim, custody_groups: BTreeSet::new(),
            custody_contributors: Some(BTreeSet::new()), scoped_source_basis: None, label_filter: None, custody_scan,
            key_generation: Some(generation),
            root_lease,
        })
    }

    async fn custody_head(&self, cancellation: &CancellationToken) -> Result<HeadReply> {
        self.serve(async {
            cancellation.run_until_cancelled(async {
                let reply = self.current_head().await?;
                reply.head.meta.require_local_custody()?;
                self.database.lock().await.check_generation(reply.generation).await?;
                Ok(reply)
            }).await.ok_or_else(interrupted)?
        }).await
    }

    /// Applies the authorized request only under this node's active writer lease.
    /// Peer ingress calls this entry point and cannot submit a second forwarding attempt.
    pub async fn transact_local(
        &self, mut request: Transact, scope: Option<ServingScope>,
    ) -> Result<Receipt> {
        self.serve(async {
            require_ordinary_request(&request)?;
            if request.uses_custody() || request.uses_erasure() {
            }
            if let Some(scope) = scope {
                return self.writes.transact_scoped(request, scope.labels, scope.receipt_namespace).await;
            }
            if request.uses_custody() && self.features().contains(&ROW_CUSTODY) {
                let HeadReply { head, .. } = self.current_head().await?;
                let vault = self.tokens.custody_vault().with_origins(head.meta.custody_origins());
                crate::serving::custody::prepare(&mut request, &vault).await?;
            }
            self.writes.transact(request).await
        }).await
    }

    async fn transact_routed(
        &self, request: Transact, scope: Option<ServingScope>, cancellation: &CancellationToken,
    ) -> Result<Receipt> {
        if self.route.is_none() {
            return cancellation.run_until_cancelled(self.transact_local(request, scope)).await.ok_or_else(interrupted)?;
        }
        self.serve(async {
            require_ordinary_request(&request)?;
            if request.uses_custody() || request.uses_erasure() {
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
        self.serve(async {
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
        self.serve(async {
            if !request.is_response_release() {
                return Err(crate::serving::custody_release::release_unavailable());
            }
            self.writes.transact(request).await
        }).await
    }

    pub async fn replay_follower(&self) -> Result<()> {
        self.current_head().await.map(drop)
    }

    pub async fn shutdown_writer(&self) -> Result<()> {
        self.stop_jobs();
        self.writes.shutdown().await
    }

    /// Parks the database between ordered writes, after stopping the job loop.
    pub async fn park(&self) -> Result<Parked> {
        self.stop_jobs();
        self.writes.park().await
    }

    /// Plans and dispatches this holder's jobs every `every` until the writer shuts down or parks.
    /// A later call replaces the running loop.
    pub async fn run_jobs(&self, dispatcher: Arc<JobDispatcher>, every: Duration) -> Result<()> {
        if !self.is_writer().await {
            return Err(no_writer());
        }
        let cancellation = CancellationToken::new();
        let (writes, inc, token) = (Arc::clone(&self.writes), Uuid::from_bytes(self.incarnation), cancellation.clone());
        tokio::spawn(async move { dispatcher.run(inc, &writes, every, token).await });
        if let Some(previous) = self.jobs.lock().expect("job loop lock").replace(cancellation) {
            previous.cancel();
        }
        Ok(())
    }

    fn stop_jobs(&self) {
        if let Some(jobs) = self.jobs.lock().expect("job loop lock").take() {
            jobs.cancel();
        }
    }

    /// The journal stream number of this database when this node is its writer.
    pub async fn written_stream(&self) -> Option<u128> {
        let database = self.database.lock().await;
        matches!(database.role(), Role::Writer(_)).then(|| database.journal_stream().0)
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

    pub async fn is_writer(&self) -> bool {
        matches!(self.database.lock().await.role(), Role::Writer(_))
    }
}

#[async_trait]
impl ServingDriver for MultiServing {
    fn incarnation(&self) -> [u8; 16] {
        self.incarnation
    }

    fn token_authority(&self) -> Option<TokenAuthority> { Some(self.tokens.clone()) }

    /// Pins the database at `basis`'s batch time under the pin id until `until`, at most the maximum history window
    /// later, and hands out an export of the pin; the ticket names the pin.
    async fn export_checkpoint(&self, pin: Uuid, basis: Basis, until: Option<Timestamp>, _cancellation: &CancellationToken) -> Result<Vec<u8>> {
        self.serve(async {
            let mut database = self.database.lock().await;
            let time = database.basis_time(basis).await?;
            let name = pin.to_string();
            database.pin_time(&name, time, until.unwrap_or(Timestamp(i64::MAX))).await?;
            database.export_pin(&name).await?.ticket()
        }).await
    }

    async fn release_checkpoint_export(&self, ticket: Vec<u8>, _cancellation: &CancellationToken) -> Result<()> {
        let manifest = rtdb_db::ExportManifest::from_ticket(&ticket)?;
        self.serve(async { self.database.lock().await.release_pin(&manifest.pin).await }).await
    }

    async fn rotate_keys(&self) -> Result<u64> {
        self.serve(async {
            self.database.lock().await.rotate_keys().await.map(|receipt| receipt.generation)
        }).await
    }

    async fn destroy_retired_generation(&self, grant: &rtdb_crypt::DestructionGrant) -> Result<()> {
        self.serve(async {
            self.database.lock().await.destroy_retired_generation(grant).await.map(drop)
        }).await
    }

    fn features(&self) -> &[&str] {
        &self.features
    }

    fn supports_row_visibility(&self) -> bool { true }

    async fn query_scoped(&self, source: QuerySource, track: bool, now: Timestamp,
                          scope: &ServingScope, cancellation: &CancellationToken) -> Result<QueryView> {
        self.serve(async {
            cancellation.run_until_cancelled(async {
                let deadline = Instant::now() + Duration::from_secs(30);
                let mut applied = self.database.lock().await.watch_applied();
                loop {
                    applied.mark_seen();
                    let (head, generation, root_lease) = self.leased(self.current_head()).await?;
                    head.meta.require_local_custody()?;
                    match scope.query(&head, &self.storage, &self.memory, source.clone(), now).await {
                        Ok((mut view, raw)) => {
                            require_history(&head, Cut { basis: raw, system_time: view.cut.system_time }, &source)?;
                            if track {
                                view.claim = Some(self.tokens.issuer().await?.seal_scoped_claim(raw, &scope.labels).await?);
                            }
                            self.database.lock().await.check_generation(generation).await?;
                            view.key_generation = Some(generation);
                            view.root_lease = root_lease;
                            return Ok(view);
                        }
                        Err(error) if error.is(AnomalyKind::BasisAhead) && Instant::now() < deadline => {
                            drop((head, root_lease));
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

    async fn transact_scoped(&self, request: Transact, scope: ServingScope,
                             cancellation: &CancellationToken) -> Result<Receipt> {
        self.transact_routed(request, Some(scope), cancellation).await
    }

    async fn managed_appointment_ready(&self, appointment: &workload::ManagedAppointment) -> Result<bool> {
        self.database.lock().await.managed_appointment_ready(appointment).await
    }

    async fn managed_appointment_status(
        &self, appointment: &workload::ManagedAppointment, key: &[u8], cancellation: &CancellationToken,
    ) -> Result<Receipt> {
        self.serve(async {
            cancellation.run_until_cancelled(async {
                self.database.lock().await.managed_appointment_status(appointment, key).await
            }).await.ok_or_else(interrupted)?
        }).await
    }

    async fn tx_status_scoped(&self, key: &[u8], scope: &ServingScope,
                              cancellation: &CancellationToken) -> Result<Receipt> {
        self.serve(async {
            cancellation.run_until_cancelled(async {
                self.database.lock().await.tx_status_scoped(key, scope.transaction_scope()).await
            }).await.ok_or_else(interrupted)?
        }).await
    }

    async fn changes_scoped(&self, request: Changes, scope: &ServingScope,
                            cancellation: &CancellationToken) -> Result<ChangePage> {
        self.serve(async {
            cancellation.run_until_cancelled(async {
                let start = Instant::now();
                let mut applied = self.database.lock().await.watch_applied();
                loop {
                    applied.mark_seen();
                    let (head, generation, lease) = self.leased(self.current_head()).await?;
                    head.meta.require_local_custody()?;
                    let mut page = scope.changes(self.change_source(&head, generation), &request).await?;
                    if let Some(scan) = CustodyScan::at(&head.meta, self.tokens.custody_vault()) {
                        scan.open_changes(&mut page).await?;
                    }
                    drop((head, lease));
                    let remaining = request.wait.saturating_sub(start.elapsed());
                    if !page.groups.is_empty() || request.until.is_some() && page.complete || remaining.is_zero() {
                        self.database.lock().await.check_generation(generation).await?;
                        page.key_generation = Some(generation);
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
        self.open_query_view(source, track, now, cancellation).await
    }

    async fn query_head(&self, at: At, now: Timestamp, cancellation: &CancellationToken) -> Result<QueryHead> {
        self.open_query_head(at, now, cancellation).await
    }

    async fn read_store(
        &self, read: StoreRead, at: At, _now: Timestamp, cancellation: &CancellationToken,
    ) -> Result<StorePage> {
        self.serve(async {
            cancellation.run_until_cancelled(async {
                let (head, generation, _lease) = self.leased(self.head_for(at)).await?;
                require_unlabelled_store(&head.meta)?;
                let selected = cut::resolve(&head, &self.storage, at).await?;
                let page = crate::serving::store_page(&head, &self.storage, selected, &read).await?;
                self.database.lock().await.check_generation(generation).await?;
                Ok(page)
            }).await.ok_or_else(interrupted)?
        }).await
    }

    async fn check_local_store_basis(&self, basis: Basis, ranges: &[KeyRange], cancellation: &CancellationToken, turn: Option<&StoreReadTurn>) -> Result<()> {
        self.serve(async {
            cancellation.run_until_cancelled(async {
                self.writes.check_local_store_basis(basis, ranges, turn).await
            }).await.ok_or_else(interrupted)?
        }).await
    }

    async fn enter_local_store_read(&self, at: At, cancellation: &CancellationToken) -> Result<Option<StoreReadTurn>> {
        self.serve(async {
            cancellation.run_until_cancelled(async {
                self.database.lock().await.enter_local_store_read(at).await.map(Some)
            }).await.ok_or_else(interrupted)?
        }).await
    }

    async fn enter_local_store_watch(&self, after: Basis, cancellation: &CancellationToken) -> Result<Option<StoreReadTurn>> {
        self.serve(async {
            cancellation.run_until_cancelled(async {
                self.database.lock().await.enter_local_store_watch(after).await.map(Some)
            }).await.ok_or_else(interrupted)?
        }).await
    }

    async fn enter_held_store_read(
        &self, at: At, retention_window: bool, reader: [u8; 32], hold: StoreVersionHoldKey, receiver: rtdb_format::journal::StoreWatchReceiver, cancellation: &CancellationToken,
    ) -> Result<StoreReadTurn> {
        cancellation.run_until_cancelled(self.serve(self.writes.enter_held_store_read(at, retention_window, reader, hold, receiver)))
            .await.ok_or_else(interrupted)?
    }

    async fn enter_held_store_watch(
        &self, after: Basis, reader: [u8; 32], hold: StoreVersionHoldKey, receiver: rtdb_format::journal::StoreWatchReceiver, cancellation: &CancellationToken,
    ) -> Result<StoreReadTurn> {
        cancellation.run_until_cancelled(self.serve(self.writes.enter_held_store_watch(after, reader, hold, receiver)))
            .await.ok_or_else(interrupted)?
    }

    async fn store_sizes(&self, epoch: Option<u64>, now: Timestamp, cancellation: &CancellationToken) -> Result<StorageSizes> {
        self.serve(async {
            cancellation.run_until_cancelled(async {
                let HeadReply { head, generation, .. } = self.current_head().await?;
                let sizes = crate::serving::store_size_snapshot(&head, &self.storage).await?;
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
        cancellation.run_until_cancelled(self.serve(self.writes.store_version_hold(reader, request)))
            .await.ok_or_else(interrupted)?
    }

    async fn publish_store_purge_floor(
        &self, since: Basis, keep_from: u64, retention_micros: i64, reads: Vec<KeyRange>, writer: StoreWriterClaim,
        memory: Arc<MemoryReservation>, cancellation: &CancellationToken,
    ) -> Result<()> {
        cancellation.run_until_cancelled(self.serve(
            self.writes.publish_store_purge_floor(since, keep_from, retention_micros, reads, Some(writer), memory),
        )).await.ok_or_else(interrupted)?
    }

    async fn query_workload_root(
        &self, source: QuerySource, cut: WorkloadReadCut, now: Timestamp, cancellation: &CancellationToken,
    ) -> Result<QueryView> {
        self.serve(async {
            cancellation.run_until_cancelled(async {
                let (head, generation, root_lease) = self.leased(self.current_head()).await?;
                head.meta.require_local_custody()?;
                if head.meta.has_visibility_history() || cut.basis.incarnation() != self.incarnation {
                    return Err(workload::denied());
                }
                let basis = match source.at {
                    At::Exactly(basis) if basis.incarnation() == self.incarnation && basis <= cut.basis => basis,
                    At::AtLeast(basis) if basis.incarnation() == self.incarnation && basis <= cut.basis => cut.basis,
                    At::Linearizable => cut.basis,
                    _ => return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb/basis-ahead",
                        "The requested basis is outside the admitted writer cut").with_kind(AnomalyKind::BasisAhead)),
                };
                let selected = crate::serving::cut::exact(&head, &self.storage, basis).await?;
                require_history(&head, selected, &source)?;
                let snapshot = cut::snapshot(&head, selected, &source.reads).await?;
                self.database.lock().await.check_generation(generation).await?;
                Ok(QueryView {
                    snapshot,
                    cut: selected,
                    claim: None,
                    custody_groups: cut.custody_groups.clone().unwrap_or_default(),
                    custody_contributors: Some(BTreeSet::new()),
                    scoped_source_basis: None, label_filter: None,
                    custody_scan: CustodyScan::at(&head.meta, self.tokens.custody_vault()),
                    key_generation: Some(generation),
                    root_lease,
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
        self.serve(async {
            cancellation.run_until_cancelled(async {
                let (head, generation, _lease) = self.leased(self.current_head()).await?;
                let meta = &head.meta;
                meta.require_local_custody()?;
                if meta.has_visibility_history() || cut.incarnation() != self.incarnation
                    || meta.has_custody_groups() && (request.tables.is_empty()
                        || request.tables.iter().any(|table| meta.has_custody_relation(table)))
                {
                    return Err(workload::denied());
                }
                if request.after.is_some_and(|after| after.position() > cut.position()) {
                    return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb/change-basis-ahead",
                        "The changes cursor is beyond the admitted writer cut"));
                }
                let until = request.until;
                request.until = Some(until.map_or(cut, |until| until.min(cut)));
                let mut page = change_page(self.change_source(&head, generation), &request).await?;
                if until.is_some_and(|until| until > cut) { page.complete = false; }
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
        self.database.lock().await.supports_timed_store_append()
    }

    async fn append_timed_store(
        &self, request: TimedStoreAppend, cancellation: &CancellationToken,
    ) -> Result<TimedStoreReceipt> {
        self.serve(async {
            cancellation.run_until_cancelled(self.writes.append_timed_store(request))
                .await.ok_or_else(interrupted)?
        }).await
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
        cancellation.run_until_cancelled(async {
            let work = self.work_gate.as_ref().map(|gate| gate.enter()).transpose()?;
            let residence = self.residence_gate.as_ref().map(WriterWorkGate::enter).transpose()?;
            let started = std::time::Instant::now();
            if !groups.is_empty() {
                // Unleased: custody delivery checks only the head's fold metadata against the vault.
                let head = self.current_head().await?.head;
                head.meta.require_local_custody()?;
                crate::serving::custody::check_delivery(&head.meta, &self.tokens.custody_vault(), groups).await?;
            }
            if let Some(generation) = generation {
                self.generations.check(generation).await?;
            }
            if work.is_none() && residence.is_none() { return Ok(None); }
            let deadline = started + rtdb_storage::sealing::PLAINTEXT_DELIVERY_WINDOW;
            Ok(Some(rtdb_storage::sealing::ReleasePermit::new(deadline, (work, residence))))
        }).await.ok_or_else(interrupted)?
    }

    /// Unleased: its callers read only the head's fold metadata; one that reads files uses `leased_custody`.
    async fn current_custody(&self, cancellation: &CancellationToken) -> Result<HeadState> {
        self.custody_head(cancellation).await.map(|reply| reply.head)
    }

    async fn leased_custody(&self, cancellation: &CancellationToken) -> Result<LeasedHead> {
        let reply = self.custody_head(cancellation).await?;
        let root_lease = self.lease(&reply);
        Ok(LeasedHead { head: reply.head, root_lease })
    }

    async fn submit_custody_release(&self, command: TrustedCustodyCommand, cancellation: &CancellationToken) -> Result<Receipt> {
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
        self.serve(async {
            cancellation.run_until_cancelled(async {
                // Unleased: the release cut is checked against the head's fold metadata alone.
                let HeadReply { head, generation: current_generation, .. } = self.current_head().await?;
                let vault = self.tokens.custody_vault().with_origins(head.meta.custody_origins());
                for &group in groups { vault.check_readable(group).await?; }
                let database = self.database.lock().await;
                head.meta.require_local_custody()?;
                crate::serving::custody_release::check_release_cut(&head.meta, writer, groups, crate::Clock::now(&crate::SystemClock))?;
                database.check_generation(current_generation).await?;
                if let Some(selected) = generation.filter(|selected| *selected != current_generation) {
                    database.check_generation(selected).await?;
                }
                Ok(())
            }).await.ok_or_else(interrupted)?
        }).await
    }

    async fn reclaim_keys(&self, cancellation: &CancellationToken) -> Result<ReclaimedKeys> {
        self.serve(async {
            cancellation.run_until_cancelled(async {
                self.database.lock().await.reclaim_keys().await
            }).await.ok_or_else(interrupted)?
        }).await
    }

    async fn tx_status(&self, key: &[u8], cancellation: &CancellationToken) -> Result<Receipt> {
        self.serve(async {
            cancellation.run_until_cancelled(async {
                self.database.lock().await.tx_status(key).await
            }).await.ok_or_else(interrupted)?
        }).await
    }

    async fn original_custody_receipt(&self, key: &[u8], basis: Basis, cancellation: &CancellationToken) -> Result<Receipt> {
        self.serve(async {
            cancellation.run_until_cancelled(async {
                self.database.lock().await.original_custody_receipt(key, basis).await
            }).await.ok_or_else(interrupted)?
        }).await
    }

    async fn store_writer_handoff_receipt(&self, handoff: StoreWriterHandoff, cancellation: &CancellationToken) -> Result<Receipt> {
        self.serve(async {
            cancellation.run_until_cancelled(async {
                self.database.lock().await.store_writer_handoff_receipt(handoff).await
            }).await.ok_or_else(interrupted)?
        }).await
    }

    async fn original_writer_receipt(&self, key: &[u8], basis: Basis, cancellation: &CancellationToken) -> Result<Receipt> {
        self.serve(async {
            cancellation.run_until_cancelled(async {
                self.database.lock().await.original_writer_receipt(key, basis).await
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
        self.serve(async {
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
                        let (head, generation, lease) = self.leased(self.current_head()).await?;
                        head.meta.require_local_custody()?;
                        let mut page = change_page(self.change_source(&head, generation), &request).await?;
                        if let Some(scan) = CustodyScan::at(&head.meta, self.tokens.custody_vault()) {
                            scan.open_changes(&mut page).await?;
                        }
                        drop((head, lease));
                        let remaining = request.wait.saturating_sub(start.elapsed());
                        if !page.groups.is_empty() || request.until.is_some() && page.complete || remaining.is_zero() {
                            return Ok(page);
                        }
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



fn no_writer() -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb/no-writer", "This node has no active writer tenure").with_kind(AnomalyKind::NoWriter)
}

fn not_open() -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb/database-unopened", "The database residence has not applied its journal")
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

    use rtdb_tx::transact::TRANSACT_REQUIRES;
    use rtdb_query::{
        CatalogSnapshot, DatabaseSnapshot, PreparedQuery, QueryContext, QueryOptions,
    };
    use rtdb_tx::transact::{Cell, Op, Outcome, Row, Window};
    use rtdb_types::{EntityId, Interval, StructFields, Value};
    use uuid::Uuid;

    use super::*;
    use crate::TestCell;
    use crate::serving::{ChangeImages, ChangeKind, cut::Reads};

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

    #[derive(Clone, Debug, PartialEq)]
    enum Recorded { Lease([u8; 16], SessionLease), End([u8; 16]) }

    /// A ledger that records its writes, over a registry that holds every root or has collected every root.
    struct Recording {
        writes: std::sync::Mutex<Vec<Recorded>>,
        checks: std::sync::atomic::AtomicUsize,
        registered: bool,
        grace: Duration,
    }

    impl Recording {
        fn new(grace: Duration) -> Arc<Self> {
            Arc::new(Self { writes: Default::default(), checks: Default::default(), registered: true, grace })
        }

        fn collected(grace: Duration) -> Arc<Self> {
            Arc::new(Self { writes: Default::default(), checks: Default::default(), registered: false, grace })
        }

        fn writes(&self) -> Vec<Recorded> {
            self.writes.lock().unwrap().clone()
        }

        fn checks(&self) -> usize {
            self.checks.load(Ordering::Relaxed)
        }

        async fn ended(&self, session: [u8; 16]) -> bool {
            tokio::time::timeout(Duration::from_secs(5), async {
                while !self.writes().contains(&Recorded::End(session)) { tokio::task::yield_now().await }
            }).await.is_ok()
        }
    }

    #[async_trait]
    impl RootLeases for Recording {
        async fn lease(&self, session: [u8; 16], lease: SessionLease) -> Result<()> {
            self.writes.lock().unwrap().push(Recorded::Lease(session, lease));
            Ok(())
        }
        async fn end(&self, session: [u8; 16]) -> Result<()> {
            self.writes.lock().unwrap().push(Recorded::End(session));
            Ok(())
        }
        async fn registered(&self, _root: &LeasedRoot) -> Result<bool> {
            self.checks.fetch_add(1, Ordering::Relaxed);
            Ok(self.registered)
        }
        fn collection_grace(&self) -> Duration {
            self.grace
        }
    }

    fn latest() -> QuerySource {
        QuerySource::new(At::Latest, Reads::Tables(vec![TableRef::new("public", "notes")]))
    }

    async fn titles(view: QueryView, cell: &TestCell) -> Vec<Value> {
        let catalog = CatalogSnapshot::new("xtdb", std::collections::BTreeMap::from([("xtdb".into(), DatabaseSnapshot {
            partitions: vec![view.snapshot], storage: Arc::clone(&cell.buffers),
        })]), false).unwrap();
        let prepared = rtdb_sql::prepare_in("SELECT title FROM notes", &catalog, &Default::default(), &cell.memory).unwrap();
        let context = QueryContext::new(catalog, Arc::clone(&cell.memory), view.cut.system_time, "UTC", QueryOptions::default(), &CancellationToken::new())
            .unwrap();
        let mut rows = PreparedQuery::from_prepared(prepared, &cell.memory).unwrap().execute(context, Vec::new()).await.unwrap();
        let mut values = Vec::new();
        while let Some(result) = rows.next_batch().await.unwrap() {
            let batch = result.batch();
            for index in 0..batch.num_rows() {
                values.push(rtdb_columnar::read_value(batch.schema().field(0), batch.column(0).as_ref(), index).unwrap());
            }
        }
        values
    }

    #[tokio::test]
    async fn a_short_read_takes_no_lease_and_survives_a_concurrent_collection() {
        let clock = Arc::new(AtomicI64::new(10));
        let cell = TestCell::new({
            let clock = Arc::clone(&clock);
            Arc::new(move || Timestamp(clock.load(Ordering::Relaxed)))
        });
        let id = Uuid::from_u128(1);
        let log = cell.log(id).await;
        let cancellation = CancellationToken::new();
        let grace = cell.storage().collection_grace();
        let leases = Recording::new(grace);
        let writer = MultiServing::new(cell.writer(id, &log, 1).await, Arc::clone(&cell.memory), Arc::clone(&cell.buffers))
            .with_root_leases(Arc::clone(&leases) as Arc<dyn RootLeases>);
        writer.transact(write(1, "one", None), &cancellation).await.unwrap();
        writer.database().lock().await.retained_root(None).await.unwrap();

        let view = writer.query(latest(), false, Timestamp(10), &cancellation).await.unwrap();
        for (key, title) in [(2, "two"), (3, "three")] {
            writer.transact(write(key, title, None), &cancellation).await.unwrap();
            writer.database().lock().await.retained_root(None).await.unwrap();
        }
        cell.storage().collect().await.unwrap();
        clock.store(10 + i64::try_from(grace.as_micros()).unwrap() - 1, Ordering::Relaxed);
        let (collected, read) = tokio::join!(cell.storage().collect(), titles(view, &cell));
        collected.unwrap();

        assert_eq!(read, vec![Value::Utf8("one".into())]);
        assert!(leases.writes().is_empty(), "a read within half the grace writes nothing to the ledger");
    }

    #[tokio::test]
    async fn many_concurrent_short_reads_make_no_ledger_writes() {
        let cell = TestCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(1);
        let log = cell.log(id).await;
        let cancellation = CancellationToken::new();
        let leases = Recording::new(Duration::from_secs(300));
        let writer = MultiServing::new(cell.writer(id, &log, 1).await, Arc::clone(&cell.memory), Arc::clone(&cell.buffers))
            .with_root_leases(Arc::clone(&leases) as Arc<dyn RootLeases>);
        writer.transact(write(1, "one", None), &cancellation).await.unwrap();
        writer.database().lock().await.retained_root(None).await.unwrap();

        let views = futures::future::join_all((0..32).map(|_| writer.query(latest(), false, Timestamp(10), &cancellation))).await;
        let custody = writer.leased_custody(&cancellation).await.unwrap();
        for view in &views {
            view.as_ref().unwrap().root_lease.as_ref().expect("every read is guarded").check().await.unwrap();
        }
        custody.check().await.unwrap();

        assert!(leases.writes().is_empty());
        assert_eq!(leases.checks(), 0, "a holder's head is current by construction");
    }

    #[tokio::test]
    async fn a_read_still_running_past_half_the_grace_leases_its_root_rechecks_it_and_renews_it() {
        let cell = TestCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(1);
        let log = cell.log(id).await;
        let cancellation = CancellationToken::new();
        let leases = Recording::new(Duration::from_millis(200));
        let writer = MultiServing::new(cell.writer(id, &log, 1).await, Arc::clone(&cell.memory), Arc::clone(&cell.buffers))
            .with_root_leases(Arc::clone(&leases) as Arc<dyn RootLeases>)
            .with_root_lease_length(Duration::from_millis(200));
        writer.transact(write(1, "one", None), &cancellation).await.unwrap();
        let (through, digest) = writer.database().lock().await.retained_root(None).await.unwrap();
        let domain = writer.database().lock().await.head().catalog.incarnation();

        let view = writer.query(latest(), false, Timestamp(10), &cancellation).await.unwrap();
        let lease = view.root_lease.clone().unwrap();
        lease.check().await.unwrap();
        assert_eq!(lease.session(), None);

        tokio::time::sleep(Duration::from_millis(120)).await;
        lease.check().await.unwrap();
        let session = lease.session().expect("past half the grace the read leases");
        let landed = leases.writes();
        let [Recorded::Lease(leased, first)] = landed.as_slice() else { panic!("expected one lease: {landed:?}") };
        assert_eq!(*leased, session);
        assert_eq!(first.roots, BTreeSet::from([LeasedRoot { inc: id, through, digest }]));
        assert_eq!(first.keys, BTreeSet::from([KeyName { domain, generation: view.key_generation.unwrap() }]));
        assert_eq!(leases.checks(), 1, "the lease is followed by a registry check");

        tokio::time::sleep(Duration::from_millis(250)).await;
        let renewed = leases.writes();
        assert!(renewed.len() >= 2, "the lease renews at half its length: {renewed:?}");
        assert!(renewed.iter().all(|entry| matches!(entry, Recorded::Lease(renewal, lease) if *renewal == session && lease.roots == first.roots)));

        drop((view, lease));
        assert!(leases.ended(session).await);
        let ended = leases.writes();
        assert_eq!(ended.last(), Some(&Recorded::End(session)));
        tokio::time::sleep(Duration::from_millis(250)).await;
        assert_eq!(leases.writes().len(), ended.len(), "nothing renews a lease once its last reader drops");
    }

    #[tokio::test]
    async fn a_root_collected_before_a_long_read_leases_it_is_refused_retryably_and_its_lease_ended() {
        let cell = TestCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(1);
        let log = cell.log(id).await;
        let cancellation = CancellationToken::new();
        let leases = Recording::collected(Duration::from_millis(100));
        let writer = MultiServing::new(cell.writer(id, &log, 1).await, Arc::clone(&cell.memory), Arc::clone(&cell.buffers))
            .with_root_leases(Arc::clone(&leases) as Arc<dyn RootLeases>);
        writer.transact(write(1, "one", None), &cancellation).await.unwrap();
        writer.database().lock().await.retained_root(None).await.unwrap();

        let view = writer.query(latest(), false, Timestamp(10), &cancellation).await.unwrap();
        tokio::time::sleep(Duration::from_millis(80)).await;
        let error = view.root_lease.as_ref().unwrap().check().await.unwrap_err();
        assert_eq!(error.code, "rtdb/root-collected");
        assert_eq!(error.category, AnomalyCategory::Unavailable);
        let session = match leases.writes().first() {
            Some(Recorded::Lease(session, _)) => *session,
            other => panic!("expected a lease first: {other:?}"),
        };
        assert!(leases.ended(session).await, "the refused read's lease ends");
    }

    #[tokio::test]
    async fn two_long_reads_of_one_root_share_one_session_that_ends_when_both_drop() {
        let cell = TestCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(1);
        let log = cell.log(id).await;
        let cancellation = CancellationToken::new();
        let leases = Recording::new(Duration::from_millis(100));
        let writer = MultiServing::new(cell.writer(id, &log, 1).await, Arc::clone(&cell.memory), Arc::clone(&cell.buffers))
            .with_root_leases(Arc::clone(&leases) as Arc<dyn RootLeases>);
        writer.transact(write(1, "one", None), &cancellation).await.unwrap();
        writer.database().lock().await.retained_root(None).await.unwrap();

        let first = writer.query(latest(), false, Timestamp(10), &cancellation).await.unwrap().root_lease.unwrap();
        let second = writer.query(latest(), false, Timestamp(10), &cancellation).await.unwrap().root_lease.unwrap();
        tokio::time::sleep(Duration::from_millis(80)).await;
        let (a, b) = tokio::join!(first.check(), second.check());
        a.unwrap();
        b.unwrap();
        let session = first.session().unwrap();
        assert_eq!(second.session(), Some(session));
        assert!(matches!(leases.writes().as_slice(), [Recorded::Lease(leased, _)] if *leased == session));

        drop(first);
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!leases.writes().contains(&Recorded::End(session)), "the second read still holds the session");

        drop(second);
        assert!(leases.ended(session).await);
    }

    #[tokio::test]
    async fn a_follower_read_confirms_its_root_is_registered_without_writing_the_ledger() {
        let cell = TestCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(1);
        let log = cell.log(id).await;
        let cancellation = CancellationToken::new();
        let mut writer = cell.writer(id, &log, 1).await;
        let first = writer.transact(&write(1, "one", None)).await.unwrap();
        writer.retained_root(None).await.unwrap();
        let follower = |leases: &Arc<Recording>| {
            let leases = Arc::clone(leases) as Arc<dyn RootLeases>;
            let cell = &cell;
            let log = &log;
            async move {
                Arc::new(MultiServing::new(cell.reader(id, log).await, Arc::clone(&cell.memory), Arc::clone(&cell.buffers))
                    .with_root_leases(leases)).assign_follower().await.unwrap()
            }
        };

        let leases = Recording::new(Duration::from_secs(300));
        let reader = follower(&leases).await;
        let (view, _) = reader.query(latest(), Timestamp(10), false, &cancellation).await.unwrap();
        let retained = reader.retained_head(first.basis, Timestamp(10), &cancellation).await.unwrap();
        assert!(view.root_lease.is_some() && retained.root_lease.is_some());
        assert!(leases.writes().is_empty());
        assert_eq!(leases.checks(), 1, "a recent confirmation serves the next read");

        let collected = Recording::collected(Duration::from_secs(300));
        let reader = follower(&collected).await;
        let error = reader.query(latest(), Timestamp(10), false, &cancellation).await.err().expect("an unregistered root is not read");
        assert_eq!(error.code, "rtdb/root-collected");
        assert!(collected.writes().is_empty());
    }

    #[tokio::test]
    async fn a_scratch_residence_stays_idle_through_its_derived_pass_and_refuses_writes() {
        let cell = TestCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(1);
        let log = cell.log(id).await;
        let cancellation = CancellationToken::new();
        let writer = MultiServing::new(cell.writer(id, &log, 1).await, Arc::clone(&cell.memory), Arc::clone(&cell.buffers));
        writer.transact(write(1, "one", None), &cancellation).await.unwrap();
        let scratch = MultiServing::new(cell.reader(id, &log).await, Arc::clone(&cell.memory), Arc::clone(&cell.buffers));

        scratch.build_derived(&[], &cancellation).await.unwrap();
        assert_eq!(scratch.transact(write(2, "two", None), &cancellation).await.unwrap_err().code, "rtdb/no-writer");
        scratch.build_derived(&[], &cancellation).await.unwrap();
    }

    struct NoWorkers;

    #[async_trait]
    impl rtdb_db::WorkerDirectory for NoWorkers {
        async fn workers(&self, _: &rtdb_db::DomainId) -> Result<Vec<(rtdb_identity::NodeId, std::net::SocketAddr)>> {
            Ok(Vec::new())
        }
    }

    #[tokio::test]
    async fn a_scratch_residence_refuses_to_run_jobs() {
        let cell = TestCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(1);
        let log = cell.log(id).await;
        let scratch = MultiServing::new(cell.reader(id, &log).await, Arc::clone(&cell.memory), Arc::clone(&cell.buffers));
        let tls = rustls::ClientConfig::builder_with_provider(Arc::new(rustls::crypto::aws_lc_rs::default_provider()))
            .with_safe_default_protocol_versions().unwrap().with_root_certificates(rustls::RootCertStore::empty()).with_no_client_auth();
        let dispatcher = Arc::new(JobDispatcher::new(cell.storage().clone(), Arc::new(NoWorkers), Arc::new(tls)));
        assert_eq!(scratch.run_jobs(dispatcher, Duration::from_secs(30)).await.unwrap_err().code, "rtdb/no-writer");
    }

    #[tokio::test]
    async fn store_close_fences_delivery_and_scans_around_a_blocked_route() {
        use rtdb_index::store::{Projection, StoreWriterFence, closure_fence::SCAN_PROGRESS};
        use rtdb_tx::transact::{ClosureRoute, FactClosePolicy, Guard, LogicalFactId, StoreAddressClose,
            StoreAppend, StoreClose, StoreFactClose, StoreWrite};

        let cell = TestCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(1);
        let log = cell.log(id).await;
        let memory = Arc::clone(&cell.memory);
        let writer = MultiServing::new(cell.writer(id, &log, 1).await, Arc::clone(&memory), Arc::clone(&cell.buffers));
        let follower = Arc::new(MultiServing::new(cell.reader(id, &log).await, Arc::clone(&memory), Arc::clone(&cell.buffers)));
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
        let close = StoreAddressClose { family_token: [6; 32], source: route, routes: vec![route], excluded_epochs: vec![], hold_window_micros: 120_000_000 };
        let blocked_route = ClosureRoute { partition: [1; 16], ..route };
        let fact = StoreFactClose { logical_fact_id: LogicalFactId::try_from(format!("a1_{}", "A".repeat(64))).unwrap(),
            source: blocked_route, routes: vec![blocked_route],
            policy: FactClosePolicy::decode(br#"{"hold_window_micros":100,"canonical_label":"public","covering_member_tags":[]}"#).unwrap() };
        let closed = writer.transact(request(5, Op::StoreCloses {
            append: empty, closes: vec![StoreClose::Fact(fact), StoreClose::Address(close)],
        }), &cancellation)
            .await.unwrap().basis;

        let stale = follower.database.lock().await.follower_head(&assigned.owner).unwrap().0.cut().basis;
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
        writer.writes.prepare_state().await.unwrap();
        let page = writer.read_store(scan_progress(route), At::Latest, Timestamp(10), &cancellation).await.unwrap();
        assert!(page.entries.is_empty());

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
            writer.writes.prepare_state().await.unwrap();
        }
        let progress = writer.read_store(scan_progress(route), At::Latest, Timestamp(10), &cancellation).await.unwrap();
        assert_eq!(progress.entries[0].written, scanned_at);
    }

    #[tokio::test]
    async fn store_watch_and_read_delivery_are_fenced_by_multi_purge() {
        use rtdb_index::store::{Projection, StoreWriterFence};
        use rtdb_tx::transact::{Guard, StoreAppend, StoreWrite};

        let cell = TestCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(1);
        let log = cell.log(id).await;
        let memory = Arc::clone(&cell.memory);
        let writer = MultiServing::new(cell.writer(id, &log, 1).await, Arc::clone(&memory), Arc::clone(&cell.buffers));
        let follower = Arc::new(MultiServing::new(cell.reader(id, &log).await, Arc::clone(&memory), Arc::clone(&cell.buffers)));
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

        let id = Uuid::from_u128(1);
        let clock = Arc::new(AtomicI64::new(10));
        let node_clock = {
            let clock = Arc::clone(&clock);
            Arc::new(move || Timestamp(clock.load(Ordering::Relaxed)))
        };
        let cell = TestCell::new(node_clock);
        let (memory, buffers) = (Arc::clone(&cell.memory), Arc::clone(&cell.buffers));
        let log = cell.log(id).await;
        let mut writer = cell.writer(id, &log, 1).await;
        let mut initial = write(1, "one", None);
        let Op::Put { rows, .. } = &mut initial.ops[0] else { panic!() };
        rows.push(Row {
            id: EntityId::Integer(2),
            cells: StructFields::from([("title".into(), Cell::Value(Value::Utf8("other".into())))]),
            ..rows[0].clone()
        });
        let first = writer.transact(&initial).await.unwrap();
        let notes = || Reads::Tables(vec![TableRef::new("public", "notes")]);
        let original = cut::snapshot(&writer.head(), writer.head().cut(), &notes()).await.unwrap();
        let follower = Arc::new(MultiServing::new(cell.reader(id, &log).await, Arc::clone(&memory), Arc::clone(&buffers)));
        let reader = follower.assign_follower().await.unwrap();
        let second = writer.transact(&write(2, "two", Some(Timestamp(20)))).await.unwrap();
        let cancellation = CancellationToken::new();
        let select = |at, progress| reader.query(QuerySource::new(at, notes()), Timestamp(10), progress, &cancellation);
        let read = || StoreRead {
            range: rtdb_index::store::KeyRange { start: Vec::new(), end: None },
            after: None, limit: 1, projection: rtdb_index::store::Projection::Keys,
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
        let scope = reader.retained_head(first.basis, Timestamp(200), &cancellation).await.unwrap();
        assert_eq!(scope.cut.basis, first.basis);
        reader.check_retained_delivery(scope.key_generation.unwrap(), &cancellation).await.unwrap();
        let storage = Arc::clone(&buffers);
        let context = |snapshot, residency: Option<cut::HeadResidency>| {
            let catalog = CatalogSnapshot::new("xtdb", std::collections::BTreeMap::from([("xtdb".into(), DatabaseSnapshot {
                partitions: vec![snapshot], storage: Arc::clone(&storage),
            })]), false).unwrap();
            let catalog = match residency {
                Some(residency) => catalog.with_statement_residency(Arc::new(residency)),
                None => catalog,
            };
            QueryContext::new(catalog, Arc::clone(&memory), first.system_time, "UTC", QueryOptions::default(), &cancellation)
                .unwrap().with_wire_cut(first.system_time, first.system_time.into()).unwrap()
        };
        let original = context(original, None);
        let unloaded = cut::snapshot(&scope.head, scope.cut, &Reads::Tables(Vec::new())).await.unwrap();
        let retained = context(unloaded, Some(cut::HeadResidency::new(scope, "xtdb")));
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

    }

    #[tokio::test]
    async fn multi_serving_uses_the_settled_cut_for_queries_and_change_pages() {
        let cell = TestCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(1);
        let buffers = Arc::clone(&cell.buffers);
        let log = cell.log(id).await;
        let driver = MultiServing::new(cell.writer(id, &log, 1).await, Arc::clone(&cell.memory), Arc::clone(&buffers));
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
                QuerySource::new(At::Linearizable, Reads::Unknown),
                true,
                Timestamp(11),
                &cancel,
            )
            .await
            .unwrap();
        assert_eq!(view.cut.basis, second.basis);
        assert!(view.claim.is_some());
        let catalog = CatalogSnapshot::new(
            "xtdb",
            std::collections::BTreeMap::from([(
                "xtdb".into(),
                DatabaseSnapshot {
                    partitions: vec![view.snapshot],
                    storage: buffers,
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

    }

    #[tokio::test]
    async fn a_waiting_change_page_answers_when_the_next_write_applies() {
        let cell = TestCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(1);
        let buffers = Arc::clone(&cell.buffers);
        let log = cell.log(id).await;
        let driver = Arc::new(MultiServing::new(cell.writer(id, &log, 1).await, Arc::clone(&cell.memory), Arc::clone(&buffers)));
        let cancel = CancellationToken::new();
        let first = driver.transact(write(1, "one", None), &cancel).await.unwrap();
        let wait = Duration::from_secs(30);
        let request = Changes {
            tables: BTreeSet::new(), after: Some(first.basis), until: None,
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

        let cell = TestCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(1);
        let buffers = Arc::clone(&cell.buffers);
        let log = cell.log(id).await;
        let driver = MultiServing::new(cell.writer(id, &log, 1).await, Arc::clone(&cell.memory), Arc::clone(&buffers));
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
        let source = QuerySource::new(At::Linearizable, Reads::Unknown);
        let view = driver.query_scoped(source, true, Timestamp(11), &scope, &cancel).await.unwrap();
        assert_eq!(view.cut.basis, receipt.basis);
        assert_ne!(view.cut.basis.incarnation(), raw.basis.incarnation());
        let claim = view.claim.unwrap();
        let changes = || Changes {
            tables: BTreeSet::new(), after: Some(receipt.basis), until: None,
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
            table: TableRef::new("public", "notes"),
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

    fn notes_at(at: At) -> QuerySource {
        QuerySource::new(at, Reads::Tables(vec![TableRef::new("public", "notes")]))
    }

    async fn clocked_writer() -> (TestCell, Arc<AtomicI64>, MultiServing) {
        let clock = Arc::new(AtomicI64::new(10));
        let cell = TestCell::new({
            let clock = Arc::clone(&clock);
            Arc::new(move || Timestamp(clock.load(Ordering::Relaxed)))
        });
        let id = Uuid::from_u128(1);
        let log = cell.log(id).await;
        let writer = MultiServing::new(cell.writer(id, &log, 1).await, Arc::clone(&cell.memory), Arc::clone(&cell.buffers));
        (cell, clock, writer)
    }

    #[tokio::test]
    async fn a_historical_read_is_served_from_the_history_floor_on_and_refused_below_it() {
        let (cell, clock, writer) = clocked_writer().await;
        let now = || Timestamp(clock.load(Ordering::Relaxed));
        let cancellation = CancellationToken::new();
        let first = writer.transact(write(1, "one", None), &cancellation).await.unwrap();
        clock.store(20, Ordering::Relaxed);
        let second = writer.transact(write(2, "two", None), &cancellation).await.unwrap();
        writer.database().lock().await.set_history_window(Duration::from_micros(5)).await.unwrap();
        writer.database().lock().await.retained_root(None).await.unwrap();
        let floor = writer.database().lock().await.history_floor();
        assert!(first.system_time < floor && floor <= second.system_time, "the floor trails the root by the window");
        clock.store(30, Ordering::Relaxed);
        writer.transact(write(3, "three", None), &cancellation).await.unwrap();
        clock.store(40, Ordering::Relaxed);

        let view = writer.query(notes_at(At::Exactly(second.basis)), false, now(), &cancellation).await.unwrap();
        assert_eq!(view.cut.basis, second.basis);
        assert_eq!(titles(view, &cell).await, vec![Value::Utf8("two".into())]);
        for at in [At::Exactly(first.basis), At::AsOf(first.system_time)] {
            let refused = writer.query(notes_at(at), false, now(), &cancellation).await.err().unwrap();
            assert_eq!(refused.code, "rtdb/history-window");
            assert_eq!(refused.category, AnomalyCategory::Incorrect);
            assert_eq!(refused.context["earliest-system-time"], floor.0);
        }
        let held = writer.query_head(At::AsOf(first.system_time), now(), &cancellation).await.err().unwrap();
        assert_eq!(held.code, "rtdb/history-window");
    }

    #[tokio::test]
    async fn a_read_six_days_back_is_served_under_the_default_seven_day_window() {
        let (cell, clock, writer) = clocked_writer().await;
        let now = || Timestamp(clock.load(Ordering::Relaxed));
        let cancellation = CancellationToken::new();
        let first = writer.transact(write(1, "one", None), &cancellation).await.unwrap();
        writer.database().lock().await.retained_root(None).await.unwrap();
        let six_days = i64::try_from(Duration::from_secs(6 * 24 * 60 * 60).as_micros()).unwrap();
        clock.store(first.system_time.0 + six_days, Ordering::Relaxed);
        writer.transact(write(2, "two", None), &cancellation).await.unwrap();
        writer.database().lock().await.retained_root(None).await.unwrap();
        assert!(writer.database().lock().await.history_floor() <= first.system_time);

        for at in [At::Exactly(first.basis), At::AsOf(first.system_time)] {
            let view = writer.query(notes_at(at), false, now(), &cancellation).await.unwrap();
            assert_eq!(titles(view, &cell).await, vec![Value::Utf8("one".into())]);
        }
    }

    #[tokio::test]
    async fn a_paged_read_admitted_above_the_history_floor_finishes_its_pages_after_the_floor_passes_it() {
        let (cell, clock, writer) = clocked_writer().await;
        let now = || Timestamp(clock.load(Ordering::Relaxed));
        let cancellation = CancellationToken::new();
        let first = writer.transact(write(1, "one", None), &cancellation).await.unwrap();

        let opened = writer.query(notes_at(At::Exactly(first.basis)), false, now(), &cancellation).await.unwrap();
        let page = rtdb_crypt::tokens::PageToken { basis: opened.cut.basis, clock: first.system_time, offset: 1, request: [7; 32] };
        clock.store(20, Ordering::Relaxed);
        writer.transact(write(2, "two", None), &cancellation).await.unwrap();
        writer.database().lock().await.set_history_window(Duration::from_micros(5)).await.unwrap();
        writer.database().lock().await.retained_root(None).await.unwrap();
        assert!(writer.database().lock().await.history_floor() > first.system_time);

        let reads = || Reads::Tables(vec![TableRef::new("public", "notes")]);
        let next = writer.query(QuerySource::continuing(&page, reads()), false, now(), &cancellation).await.unwrap();
        assert_eq!(next.cut, opened.cut);
        assert_eq!(titles(next, &cell).await, vec![Value::Utf8("one".into())]);
        let fresh = writer.query(QuerySource::new(At::Exactly(page.basis), reads()), false, now(), &cancellation).await.err().unwrap();
        assert_eq!(fresh.code, "rtdb/history-window");
    }

    #[tokio::test]
    async fn a_historical_read_across_a_definition_change_is_served_at_its_cut() {
        let (cell, clock, writer) = clocked_writer().await;
        let now = || Timestamp(clock.load(Ordering::Relaxed));
        let cancellation = CancellationToken::new();
        let first = writer.transact(write(1, "one", None), &cancellation).await.unwrap();
        clock.store(20, Ordering::Relaxed);
        let mut altered = write(2, "declaration", None);
        altered.ops = vec![Op::Declare {
            table: TableRef::new("public", "notes"), change: rtdb_tx::transact::Declaration::Ttl(Some(3_600_000_000)),
        }];
        assert_eq!(writer.transact(altered, &cancellation).await.unwrap().outcome, Outcome::Then);
        clock.store(30, Ordering::Relaxed);
        writer.transact(write(3, "three", None), &cancellation).await.unwrap();
        clock.store(40, Ordering::Relaxed);

        for at in [At::Exactly(first.basis), At::AsOf(first.system_time)] {
            let view = writer.query(notes_at(at), false, now(), &cancellation).await.unwrap();
            assert_eq!(view.cut.basis, first.basis);
            assert_eq!(titles(view, &cell).await, vec![Value::Utf8("one".into())]);
        }
    }

    fn single(key: u8, op: Op) -> Transact {
        Transact { ops: vec![op], ..write(key, "", None) }
    }

    /// The mirrored head a quiet writer serves `at` from, then the confirmed head.
    async fn both_heads(writer: &MultiServing, at: At) -> [Arc<HeadReply>; 2] {
        let mirrored = writer.mirrored_head(at).await.unwrap().expect("a quiet writer's mirror covers the basis");
        [Arc::new(mirrored), writer.coalesced_head().await.unwrap()]
    }

    #[tokio::test]
    async fn a_quiet_writer_serves_exact_and_at_least_reads_from_its_mirrored_head_and_nothing_else() {
        let (_cell, _clock, writer) = clocked_writer().await;
        let cancellation = CancellationToken::new();
        let first = writer.transact(write(1, "one", None), &cancellation).await.unwrap();
        let ahead = Basis::new(first.basis.incarnation(), first.basis.position() + 1);
        for at in [At::Latest, At::Linearizable, At::AsOf(first.system_time), At::Exactly(ahead), At::AtLeast(ahead)] {
            assert!(writer.mirrored_head(at).await.unwrap().is_none(), "{at:?}");
        }
        let [mirrored, confirmed] = both_heads(&writer, At::AtLeast(first.basis)).await;
        assert_eq!(mirrored.head.cut(), confirmed.head.cut());
        assert_eq!(mirrored.generation, confirmed.generation);
        assert_eq!(mirrored.root, confirmed.root);
    }

    #[tokio::test]
    async fn both_heads_refuse_a_cut_below_the_history_floor_and_serve_one_above_it() {
        let (cell, clock, writer) = clocked_writer().await;
        let cancellation = CancellationToken::new();
        let first = writer.transact(write(1, "one", None), &cancellation).await.unwrap();
        clock.store(20, Ordering::Relaxed);
        let second = writer.transact(write(2, "two", None), &cancellation).await.unwrap();
        writer.database().lock().await.set_history_window(Duration::from_micros(5)).await.unwrap();
        writer.database().lock().await.retained_root(None).await.unwrap();
        clock.store(30, Ordering::Relaxed);
        writer.transact(write(3, "three", None), &cancellation).await.unwrap();

        for reply in both_heads(&writer, At::Exactly(first.basis)).await {
            let refused = writer.open_view(reply, &notes_at(At::Exactly(first.basis)), false).await.err().unwrap();
            assert_eq!(refused.code, "rtdb/history-window");
        }
        for reply in both_heads(&writer, At::Exactly(second.basis)).await {
            let view = writer.open_view(reply, &notes_at(At::Exactly(second.basis)), false).await.unwrap();
            assert_eq!(titles(view, &cell).await, vec![Value::Utf8("two".into())]);
        }
    }

    #[tokio::test]
    async fn both_heads_serve_an_old_cut_under_the_definition_in_force_there() {
        let (cell, clock, writer) = clocked_writer().await;
        let cancellation = CancellationToken::new();
        let first = writer.transact(write(1, "one", None), &cancellation).await.unwrap();
        clock.store(20, Ordering::Relaxed);
        let altered = single(2, Op::Declare {
            table: TableRef::new("public", "notes"), change: rtdb_tx::transact::Declaration::Ttl(Some(3_600_000_000)),
        });
        assert_eq!(writer.transact(altered, &cancellation).await.unwrap().outcome, Outcome::Then);
        clock.store(30, Ordering::Relaxed);
        writer.transact(write(3, "three", None), &cancellation).await.unwrap();

        for reply in both_heads(&writer, At::Exactly(first.basis)).await {
            let view = writer.open_view(reply, &notes_at(At::Exactly(first.basis)), false).await.unwrap();
            assert_eq!(view.cut.basis, first.basis);
            assert_eq!(titles(view, &cell).await, vec![Value::Utf8("one".into())]);
        }
    }

    fn note(key: u8, id: i64, title: &str) -> Transact {
        let mut transact = write(key, title, None);
        if let Op::Put { rows, .. } = &mut transact.ops[0] { rows[0].id = EntityId::Integer(id); }
        transact
    }

    fn erase_note(key: u8, id: i64) -> Transact {
        single(key, Op::Erase { table: TableRef::new("public", "notes"), ids: vec![EntityId::Integer(id)] })
    }

    fn no_workers(cell: &TestCell) -> JobDispatcher {
        let tls = rustls::ClientConfig::builder_with_provider(Arc::new(rustls::crypto::aws_lc_rs::default_provider()))
            .with_safe_default_protocol_versions().unwrap().with_root_certificates(rustls::RootCertStore::empty()).with_no_client_auth();
        JobDispatcher::new(cell.storage().clone(), Arc::new(NoWorkers), Arc::new(tls))
    }

    async fn notes_tainted(writer: &MultiServing) -> bool {
        let reply = writer.coalesced_head().await.unwrap();
        reply.head.catalog.tries(&TableRef::new("public", "notes")).await.unwrap().tainted().any(|tainted| tainted)
    }

    /// Runs, in this process, every compaction the writer's newest root offers, which includes the erasure rewrite.
    async fn rewrite_erasures(cell: &TestCell, id: Uuid, writer: &MultiServing) {
        let dispatcher = no_workers(cell);
        let mut database = writer.database().lock().await;
        database.flush().await.unwrap();
        let root = database.job_root().unwrap();
        for request in cell.storage().compaction_requests(id, root).await.unwrap() {
            if let Some(reply @ rtdb_maintenance::jobs::JobReply::Built(_)) = dispatcher.dispatch(request).await.unwrap() {
                database.accept_job(reply).await.unwrap();
            }
        }
    }

    /// A writer that flushed rows 1 ("erased") and 2 ("kept") into a file and then erased row 1, which that file still
    /// holds: the basis of the first write and of the erase.
    async fn erased_in_a_flushed_file() -> (TestCell, Uuid, MultiServing, Basis, Basis) {
        let (cell, _clock, writer) = clocked_writer().await;
        let cancellation = CancellationToken::new();
        let written = writer.transact(note(1, 1, "erased"), &cancellation).await.unwrap().basis;
        writer.transact(note(2, 2, "kept"), &cancellation).await.unwrap();
        writer.database().lock().await.flush().await.unwrap();
        let erased = writer.transact(erase_note(3, 1), &cancellation).await.unwrap().basis;
        assert!(notes_tainted(&writer).await, "the flushed file still holds the erased row");
        (cell, Uuid::from_u128(1), writer, written, erased)
    }

    #[tokio::test]
    async fn a_head_read_masks_an_erased_row_its_unrewritten_file_still_holds() {
        let (cell, _, writer, _, _) = erased_in_a_flushed_file().await;
        let view = writer.query(latest(), false, Timestamp(10), &CancellationToken::new()).await.unwrap();
        assert_eq!(titles(view, &cell).await, vec![Value::Utf8("kept".into())]);
    }

    #[tokio::test]
    async fn an_exact_read_at_or_after_an_erase_masks_the_row_its_unrewritten_file_still_holds() {
        let (cell, _, writer, _, erased) = erased_in_a_flushed_file().await;
        let later = writer.transact(note(4, 3, "later"), &CancellationToken::new()).await.unwrap().basis;
        for basis in [erased, later] {
            for reply in both_heads(&writer, At::Exactly(basis)).await {
                let view = writer.open_view(reply, &notes_at(At::Exactly(basis)), false).await.unwrap();
                let read = titles(view, &cell).await;
                assert!(!read.contains(&Value::Utf8("erased".into())), "{basis:?}: {read:?}");
                assert!(read.contains(&Value::Utf8("kept".into())), "{basis:?}: {read:?}");
            }
        }
    }

    #[tokio::test]
    async fn a_read_before_an_erase_waits_for_its_rewrite_then_reads_the_row_absent() {
        let (cell, id, writer, written, _) = erased_in_a_flushed_file().await;
        for reply in both_heads(&writer, At::Exactly(written)).await {
            let refused = writer.open_view(reply, &notes_at(At::Exactly(written)), false).await.err().unwrap();
            assert_eq!(refused.code, "rtdb/erasure-pending");
        }

        rewrite_erasures(&cell, id, &writer).await;
        assert!(!notes_tainted(&writer).await, "the rewrite replaced every file admitted before the erase");
        for reply in both_heads(&writer, At::Exactly(written)).await {
            let view = writer.open_view(reply, &notes_at(At::Exactly(written)), false).await.unwrap();
            assert_eq!(titles(view, &cell).await, Vec::<Value>::new());
        }
    }

    async fn scanned_titles(view: QueryView, cell: &TestCell) -> Result<Vec<Value>> {
        let catalog = CatalogSnapshot::new("xtdb", std::collections::BTreeMap::from([("xtdb".into(), DatabaseSnapshot {
            partitions: vec![view.snapshot], storage: Arc::clone(&cell.buffers),
        })]), false)?;
        let prepared = rtdb_sql::prepare_in("SELECT title FROM notes", &catalog, &Default::default(), &cell.memory)?;
        let context = QueryContext::new(catalog, Arc::clone(&cell.memory), view.cut.system_time, "UTC", QueryOptions::default(), &CancellationToken::new())?;
        let mut rows = PreparedQuery::from_prepared(prepared, &cell.memory)?.execute(context, Vec::new()).await?;
        let mut values = Vec::new();
        while let Some(result) = rows.next_batch().await? {
            let batch = result.batch();
            for index in 0..batch.num_rows() {
                values.push(rtdb_columnar::read_value(batch.schema().field(0), batch.column(0).as_ref(), index)?);
            }
        }
        Ok(values)
    }

    #[tokio::test]
    async fn a_scan_whose_file_is_deleted_mid_read_restarts_on_the_newer_root_and_returns_the_exact_answer() {
        let raw: Arc<dyn rtdb_store::ObjectStore> = Arc::new(rtdb_store::MemoryStore::default());
        let cell = TestCell::over(Arc::clone(&raw), Arc::new(|| Timestamp(10)),
            Arc::new(crate::FixedStamps { lower: Timestamp(0), upper: Timestamp(1) }));
        let id = Uuid::from_u128(1);
        let log = cell.log(id).await;
        let cancellation = CancellationToken::new();
        let writer = MultiServing::new(cell.writer(id, &log, 1).await, Arc::clone(&cell.memory), Arc::clone(&cell.buffers));
        writer.transact(note(1, 1, "erased"), &cancellation).await.unwrap();
        writer.transact(note(2, 2, "kept"), &cancellation).await.unwrap();
        writer.database().lock().await.flush().await.unwrap();
        writer.transact(erase_note(3, 1), &cancellation).await.unwrap();
        let objects = || async {
            raw.list(Some(&rtdb_store::ObjectKey::new("~objects").unwrap())).await.unwrap().into_iter().map(|object| object.key)
                .collect::<BTreeSet<_>>()
        };
        let mut stale = Some(writer.query(latest(), false, Timestamp(10), &cancellation).await.unwrap());
        let superseded = objects().await;

        rewrite_erasures(&cell, id, &writer).await;
        for key in &superseded {
            raw.delete(key).await.unwrap();
        }
        let mut attempts = 0;
        let read = crate::serving::restart::on_newest_root(|| {
            attempts += 1;
            let stale = stale.take();
            let (writer, cell, cancellation) = (&writer, &cell, &cancellation);
            async move {
                let view = match stale {
                    Some(view) => view,
                    None => writer.query(latest(), false, Timestamp(10), cancellation).await?,
                };
                scanned_titles(view, cell).await
            }
        }).await.unwrap();

        assert_eq!(read, vec![Value::Utf8("kept".into())], "the restarted read answers exactly, from the rewritten file");
        assert_eq!(attempts, 2, "the read on the superseded root lost its file and restarted once");
    }

    #[tokio::test]
    async fn both_heads_read_a_revoked_custody_group_as_revoked_through_a_custody_scan() {
        let cell = TestCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(1);
        let log = cell.log(id).await;
        let mut database = cell.writer(id, &log, 1).await.with_row_custody().unwrap();
        let group = [5; 16];
        database.token_authority().custody_vault().create(group).await.unwrap();
        database.transact(&single(1, Op::CreateCustodyGroup { group })).await.unwrap();
        let written = database.transact(&write(2, "one", None)).await.unwrap();
        let inventory_sha256 = database.head().meta.custody_inventory(group).unwrap().sha256;
        database.transact(&single(3, Op::RevokeCustodyGroup { group, inventory_sha256 })).await.unwrap();
        let writer = MultiServing::new(database, Arc::clone(&cell.memory), Arc::clone(&cell.buffers));

        for reply in both_heads(&writer, At::Exactly(written.basis)).await {
            assert!(!reply.head.meta.custody_group_live(group).unwrap());
            let view = writer.open_view(reply, &notes_at(At::Exactly(written.basis)), false).await.unwrap();
            assert!(view.custody_scan.is_some());
            assert_eq!(titles(view, &cell).await, vec![Value::Utf8("one".into())]);
        }
    }

    #[tokio::test]
    async fn both_heads_give_a_scoped_read_the_same_label_filter() {
        use rtdb_tx::transact::{Declaration, Visibility};
        use rtdb_types::rtdb_v1::LabelScope;

        let cell = TestCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(1);
        let log = cell.log(id).await;
        let writer = MultiServing::new(cell.writer(id, &log, 1).await, Arc::clone(&cell.memory), Arc::clone(&cell.buffers));
        let cancel = CancellationToken::new();
        let declared = single(1, Op::Declare {
            table: TableRef::new("public", "notes"), change: Declaration::Visibility(Visibility { column: "label".into() }),
        });
        assert_eq!(writer.transact(declared, &cancel).await.unwrap().outcome, Outcome::Then);
        let mut labelled = write(2, "row", None);
        let Op::Put { rows, .. } = &mut labelled.ops[0] else { unreachable!() };
        rows[0].cells.insert("label".into(), Cell::Value(Value::Binary(vec![1])));
        let raw = writer.transact(labelled, &cancel).await.unwrap();
        let scope = ServingScope {
            labels: LabelScope { read: BTreeSet::from([vec![1]]), write: BTreeSet::from([vec![1]]) },
            receipt_namespace: [7; 32], custody_evidence: false, hold: None,
        };

        let mut filters = Vec::new();
        for reply in both_heads(&writer, At::Exactly(raw.basis)).await {
            let source = QuerySource::new(At::Latest, Reads::Unknown);
            let (view, basis) = scope.query(&reply.head, &writer.storage, &writer.memory, source, Timestamp(11)).await.unwrap();
            assert_eq!(basis, raw.basis);
            filters.push(format!("{:?}", view.label_filter.expect("a scoped read is label-filtered")));
        }
        assert_eq!(filters[0], filters[1]);
    }

    #[tokio::test]
    async fn both_heads_refuse_a_long_read_of_a_collected_root() {
        let cell = TestCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(1);
        let log = cell.log(id).await;
        let cancellation = CancellationToken::new();
        let leases = Recording::collected(Duration::from_millis(100));
        let writer = MultiServing::new(cell.writer(id, &log, 1).await, Arc::clone(&cell.memory), Arc::clone(&cell.buffers))
            .with_root_leases(Arc::clone(&leases) as Arc<dyn RootLeases>);
        let written = writer.transact(write(1, "one", None), &cancellation).await.unwrap();
        writer.database().lock().await.retained_root(None).await.unwrap();

        for path in 0..2 {
            let reply = both_heads(&writer, At::Exactly(written.basis)).await.into_iter().nth(path).unwrap();
            assert!(reply.root.is_some());
            let view = writer.open_view(reply, &notes_at(At::Exactly(written.basis)), false).await.unwrap();
            tokio::time::sleep(Duration::from_millis(80)).await;
            let error = view.root_lease.as_ref().unwrap().check().await.unwrap_err();
            assert_eq!(error.code, "rtdb/root-collected");
        }
    }

    /// A writer that committed row 1 ("one") and was then superseded by a successor at epoch 2, which writes on while
    /// the first writer's mirror stays where it was: the first writer, the successor and the basis of row 1.
    async fn superseded_writer() -> (TestCell, MultiServing, MultiDatabase, Basis) {
        let cell = TestCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(1);
        let log = cell.log(id).await;
        let writer = MultiServing::new(cell.writer(id, &log, 1).await, Arc::clone(&cell.memory), Arc::clone(&cell.buffers));
        let written = writer.transact(note(1, 1, "one"), &CancellationToken::new()).await.unwrap().basis;
        log.release(rtdb_stream_journal::Epoch(1), None).await.unwrap();
        let successor = cell.writer(id, &log, 2).await;
        (cell, writer, successor, written)
    }

    #[tokio::test]
    async fn an_exact_read_at_an_old_cut_is_served_from_the_mirror_while_the_journal_runs_ahead_with_row_writes() {
        let (cell, writer, mut successor, written) = superseded_writer().await;
        for key in 2..6 {
            successor.transact(&note(key, i64::from(key), "later")).await.unwrap();
        }

        let mirrored = writer.mirrored_head(At::Exactly(written)).await.unwrap().expect("row writes leave the mirror serving");
        assert!(mirrored.head.cut().basis < successor.head().cut().basis, "the journal ran ahead of the mirror");
        let view = writer.open_view(Arc::new(mirrored), &notes_at(At::Exactly(written)), false).await.unwrap();
        assert_eq!(view.cut.basis, written);
        assert_eq!(titles(view, &cell).await, vec![Value::Utf8("one".into())]);
    }

    #[tokio::test]
    async fn an_old_exact_cut_is_served_from_the_mirror_past_flushes_and_a_history_window_narrowing_in_the_tail() {
        let (cell, writer, mut successor, written) = superseded_writer().await;
        successor.set_history_window(Duration::from_micros(1)).await.unwrap();
        for key in 2..6 {
            successor.transact(&note(key, i64::from(key), "later")).await.unwrap();
            successor.flush().await.unwrap();
        }

        let source = notes_at(At::Exactly(written));
        let (reply, admitted) = writer.mirror_admits(&source).await.unwrap()
            .expect("floor raises past the mirror leave it serving");
        assert!(reply.head.cut().basis < successor.head().cut().basis, "the journal ran ahead of the mirror");
        let view = writer.open_admitted(reply, admitted, &source, false).await.unwrap();
        assert_eq!(view.cut.basis, written);
        assert_eq!(titles(view, &cell).await, vec![Value::Utf8("one".into())]);
    }

    #[tokio::test]
    async fn an_exact_cut_the_mirror_still_covers_is_served_from_it_however_far_the_clock_has_run_past_the_window() {
        let (cell, clock, writer) = clocked_writer().await;
        let cancellation = CancellationToken::new();
        let first = writer.transact(write(1, "one", None), &cancellation).await.unwrap();
        writer.database().lock().await.set_history_window(Duration::from_micros(100)).await.unwrap();
        clock.store(first.system_time.0 + 1_000_000, Ordering::Relaxed);
        writer.transact(write(2, "two", None), &cancellation).await.unwrap();

        let source = notes_at(At::Exactly(first.basis));
        let (reply, admitted) = writer.mirror_admits(&source).await.unwrap().expect("a quiet writer's mirror serves");
        let view = writer.open_admitted(reply, admitted, &source, false).await.unwrap();
        assert_eq!(view.cut.basis, first.basis);
        assert_eq!(titles(view, &cell).await, vec![Value::Utf8("one".into())]);
    }

    #[tokio::test]
    async fn an_exact_read_at_an_old_cut_takes_the_confirmed_path_past_an_erase_and_reads_the_row_erased() {
        let (cell, writer, mut successor, written) = superseded_writer().await;
        successor.transact(&erase_note(2, 1)).await.unwrap();
        successor.transact(&note(3, 3, "later")).await.unwrap();

        assert!(writer.mirrored_head(At::Exactly(written)).await.unwrap().is_none());
        let view = writer.query(notes_at(At::Exactly(written)), false, Timestamp(10), &CancellationToken::new()).await.unwrap();
        assert_eq!(view.cut.basis, written);
        assert_eq!(titles(view, &cell).await, Vec::<Value>::new());
    }
}
