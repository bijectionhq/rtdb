use rtdb_index_store::holds::{StoreVersionHoldKey, StoreVersionHoldReply, StoreVersionHoldRequest};
use std::future::Future;
use std::{collections::{BTreeMap, BTreeSet}, net::IpAddr, sync::{Arc, Weak}, time::Duration};

use async_trait::async_trait;
use rtdb_index_store::{StoreChangedKeys, StoreChanges};
use rtdb_session::{AdapterReader, ChangeGroup, ChangeOrder, ChangePage, Changes, Feed, StoreWatch, StoreWatchResult, WorkloadFeed, WorkloadReadCut, Writer};
use rtdb_keys::storage::crypt::tokens::TokenAuthority;
use rtdb_keys::storage::cache::BufferPool;
use rtdb_writer::{JobDispatcher, JobPacing, MultiDatabase, Parked, ReclaimedKeys, Role, WritePipeline};
use rtdb_tx::external_source::{IngestPort, SourceFactories, SourceStart, unknown_source_kind};
use rtdb_index_meta::{erase_inflight::ERASED_SINCE_BASIS, erase_inflight::InflightBasis};
use rtdb_index::head::HeadState;
use rtdb_index_meta::{FoldMeta, SourceBinding, SourceCursor, Cut};
use rtdb_index_store::{KeyRange, StorePage, StoreRead, sizes::StorageSizes};
use rtdb_fold::store_writer::{StoreWriterClaim, StoreWriterHandoff};
use rtdb_tx::transact::{CustodyWriterFence, Outcome, ROW_CUSTODY, Receipt, Transact, TrustedCustodyCommand, workload};
use rtdb_index_meta::CustodyGroupId;
use rtdb_types::{
    Anomaly, AnomalyCategory, AnomalyKind, EntityId, MemoryBudget, MemoryReservation, Result, TableRef, Timestamp,
    rtdb_v1::{At, Basis, ClaimEvidence},
};
use tokio::{sync::Mutex, time::Instant};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::serving::{
    CustodyScan, QueryHead, QueryView, ROW_VISIBILITY,
    Adapter, AttachmentHealth, Custody, Health, Lifecycle, RowVisibility, Workload, ServingDriver, TimedStore, ServingScope, StoreReadTurn, StoreSurface,
    TimedStoreAppend, TimedStoreReceipt,
    change_page, claim_scope, require_unlabelled_store,
};
use rtdb_session::cut::{self, QuerySource};

use crate::{Database, DatabaseCatalog};

mod derived;
mod source_ingest;
use source_ingest::IngestActivity;
mod view_cache;
mod work_gate;
pub use work_gate::WriterWorkGate;

pub(crate) struct MultiSqlDelivery {
    pub(crate) clock: &'static dyn rtdb_types::HostClock,
    pub(crate) catalog: Arc<DatabaseCatalog>,
    pub(crate) name: String,
    pub(crate) attachment: Weak<Database>,
    /// The placement the producing attachment continued.
    pub(crate) token: Arc<crate::PlacementToken>,
    pub(crate) groups: BTreeSet<CustodyGroupId>,
    /// What the read delivers under, where it holds a snapshot of rows.
    pub(crate) inflight: Option<InflightBasis>,
}

impl MultiSqlDelivery {
    /// The attachment that delivers: the producing one while it is current, or the one a reopen replaced it with in
    /// the same placement, waited for up to [`crate::REOPEN_WAIT`]. A roll changes neither masking nor custody, which
    /// production bound; any other attachment, or none, is refused.
    async fn delivering(&self) -> Result<Arc<Database>> {
        if let Some(attachment) = self.attachment.upgrade()
            && self.catalog.with_current_attachment(&attachment, || Ok(())).is_ok()
        {
            return Ok(attachment);
        }
        let token = &self.token;
        let deadline = Instant::from_std(self.clock.runtime_now()) + crate::REOPEN_WAIT;
        loop {
            if let Ok(current) = self.catalog.database(&self.name)
                && current.placement_token().continues(token)
            {
                return Ok(current);
            }
            if !self.catalog.reopen_settled(&self.name, deadline).await { return Err(interrupted()); }
        }
    }
}

#[async_trait]
impl rtdb_query::QueryDeliveryGuard for MultiSqlDelivery {
    async fn check(&self, cancellation: &CancellationToken) -> Result<()> {
        let attachment = self.delivering().await?;
        self.catalog.with_current_attachment(&attachment, || Ok(()))?;
        let driver = attachment.serving_driver();
        driver.check_read_delivery(None, &self.groups, cancellation).await?;
        if let Some(basis) = &self.inflight { driver.check_erased_since(basis, cancellation).await?; }
        self.catalog.with_current_attachment(&attachment, || Ok(()))
    }

    async fn release_permit(&self, cancellation: &CancellationToken) -> Result<Option<rtdb_keys::storage::sealing::ReleasePermit>> {
        let attachment = self.delivering().await?;
        self.catalog.with_current_attachment(&attachment, || Ok(()))?;
        let driver = attachment.serving_driver();
        let permit = driver.release_read(None, &self.groups, cancellation).await?;
        if let Some(basis) = &self.inflight { driver.check_erased_since(basis, cancellation).await?; }
        self.catalog.with_current_attachment(&attachment, || Ok(permit))
    }
}

#[async_trait]
impl rtdb_keys::storage::sealing::PlaintextReleaseCheck for MultiSqlDelivery {
    async fn require_current(&self) -> Result<()> {
        rtdb_query::QueryDeliveryGuard::check(self, &CancellationToken::new()).await
    }
}

pub struct MultiServing {
    clock: &'static dyn rtdb_types::HostClock,
    database: Arc<Mutex<MultiDatabase>>,
    writes: Arc<WritePipeline>,
    jobs: std::sync::Mutex<Option<CancellationToken>>,
    source: std::sync::Mutex<Option<RunningSource>>,
    database_id: [u8; 16],
    tokens: TokenAuthority,
    features: Vec<&'static str>,
    memory: Arc<MemoryBudget>,
    storage: Arc<BufferPool>,
    placement_cpu: Option<Arc<rtdb_query::QueryCpu>>,
    route: Option<Arc<dyn MultiWriteRoute>>,
    work_gate: Option<Arc<WriterWorkGate>>,
    writer_gate: Option<WriterWorkGate>,
    heads: view_cache::FreshViewCoalescer<Arc<HeadState>>,
    exact_mirror: rtdb_index::exact_mirror::ExactQuorumMirror,
    quorum_head: view_cache::FreshViewCoalescer<rtdb_log::QuorumHead>,
}

/// A source command's receipt: refused when the writer refused the command.
fn source_settled(receipt: &Receipt) -> Result<()> {
    match &receipt.outcome {
        Outcome::Then => Ok(()),
        Outcome::Refused { error } => Err(error.clone()),
        other => Err(Anomaly::fault("rtdb/source-command", format!("A source command settled {other:?}"))),
    }
}

/// A writer's running source ingest: what stops it, and the port that remembers its last commit.
struct RunningSource {
    cancellation: CancellationToken,
    activity: Arc<IngestActivity>,
}

pub struct MultiFollower {
    serving: Arc<MultiServing>,
    owner: Arc<()>,
}

#[derive(Debug)]
pub struct FollowerStoreDelivery {
    basis: Basis,
    owner: Weak<()>,
}

impl FollowerStoreDelivery {
    pub fn include(&mut self, other: Self) -> Result<()> {
        if !self.owner.ptr_eq(&other.owner) || self.basis.database_id() != other.basis.database_id() {
            return Err(interrupted());
        }
        self.basis = self.basis.min(other.basis);
        Ok(())
    }

    pub fn include_in(admitted: &mut Option<Self>, read: Self) -> Result<()> {
        match admitted {
            Some(admitted) => admitted.include(read),
            None => {
                *admitted = Some(read);
                Ok(())
            },
        }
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

    pub async fn read_store(
        &self, read: StoreRead, at: At, _now: Timestamp, cancellation: &CancellationToken,
    ) -> Result<(StorePage, FollowerStoreDelivery)> {
        self.serving.serve(async {
            cancellation.run_until_cancelled(async {
                let at = self.confirmed(at).await?;
                let head = self.follower_head().await?;
                let selected = cut::resolve(&head, &self.serving.storage, at).await?;
                let page = crate::serving::store_page(&head, &self.serving.storage, selected, &read).await?;
                self.serving.database.lock().await
                    .check_follower_store_basis(&self.owner, page.cut.basis, std::slice::from_ref(&read.range)).await?;
                let delivery = FollowerStoreDelivery { basis: page.cut.basis, owner: Arc::downgrade(&self.owner) };
                Ok((page, delivery))
            }).await.ok_or_else(interrupted)?
        }).await
    }

    pub async fn read_store_batch(
        &self, reads: &mut (dyn ExactSizeIterator<Item = StoreRead> + Send),
        at: At, now: Timestamp, cancellation: &CancellationToken,
    ) -> Result<(Vec<StorePage>, Option<FollowerStoreDelivery>)> {
        let mut page_at = at;
        let mut pages = Vec::with_capacity(reads.len());
        let mut delivery = None;
        for read in reads {
            let (page, received) = self.read_store(read, page_at, now, cancellation).await?;
            FollowerStoreDelivery::include_in(&mut delivery, received)?;
            page_at = At::Exactly(page.cut.basis);
            pages.push(page);
        }
        Ok((pages, delivery))
    }

    async fn follower_head(&self) -> Result<HeadState> {
        let head = self.serving.database.lock().await.follower_head(&self.owner)?;
        require_plain_follower(&head.meta)?;
        Ok(head)
    }

    pub async fn check_store_delivery(
        &self, delivery: &FollowerStoreDelivery, ranges: &[KeyRange], cancellation: &CancellationToken,
    ) -> Result<()> {
        self.serving.serve(async {
            cancellation.run_until_cancelled(async {
                if !delivery.owner.ptr_eq(&Arc::downgrade(&self.owner)) {
                    return Err(interrupted());
                }
                let head = self.follower_head().await?;
                if head.cut().basis.database_id() != delivery.basis.database_id() {
                    return Err(interrupted());
                }
                self.serving.database.lock().await.check_follower_store_basis(&self.owner, delivery.basis, ranges).await
            }).await.ok_or_else(interrupted)?
        }).await
    }

    pub async fn watch_store(&self, watch: &StoreWatch, cancellation: &CancellationToken) -> Result<(StoreWatchResult, FollowerStoreDelivery)> {
        self.follower_head().await?;
        let result = self.serving.store_watch(watch, cancellation).await?;
        let delivery = FollowerStoreDelivery { basis: watch.after, owner: Arc::downgrade(&self.owner) };
        self.check_store_delivery(&delivery, &watch.ranges, cancellation).await?;
        Ok((result, delivery))
    }

    pub async fn changed_store_keys(&self, changes: &StoreChanges, cancellation: &CancellationToken) -> Result<(StoreChangedKeys, FollowerStoreDelivery)> {
        self.follower_head().await?;
        let page = self.serving.store_changed_keys(changes, cancellation).await?;
        let delivery = FollowerStoreDelivery { basis: changes.after, owner: Arc::downgrade(&self.owner) };
        self.check_store_delivery(&delivery, changes.ranges(), cancellation).await?;
        Ok((page, delivery))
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
                let retained_from = Basis::new(cut.basis.database_id(), 0);
                let (writer_head, writer_head_position) = database.follower_writer_head(&self.owner).await?;
                if writer_head.database_id() != cut.basis.database_id() || writer_head_position < applied_position {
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
                let (head, cut) = self.select(&source, now).await?;
                let custody_scan = CustodyScan::at(&head, self.serving.tokens.custody_vault());
                Ok(QueryHead { head, cut, custody_groups: BTreeSet::new(), custody_scan, key_generation: None })
            }).await.ok_or_else(interrupted)?
        }).await
    }

    async fn query_view(
        &self, source: QuerySource, now: Timestamp, cancellation: &CancellationToken,
    ) -> Result<QueryView> {
        self.serving.serve(async {
            cancellation.run_until_cancelled(async {
                let (head, selected) = self.select(&source, now).await?;
                Ok(QueryView {
                    snapshot: cut::read(&head, selected, &source.reads).await?, cut: selected, claim: None, custody_groups: BTreeSet::new(),
                    custody_contributors: Some(BTreeSet::new()), scoped_source_basis: None, label_filter: None,
                    custody_scan: CustodyScan::at(&head, self.serving.tokens.custody_vault()), key_generation: None,
                })
            }).await.ok_or_else(interrupted)?
        }).await
    }

    async fn select(&self, source: &QuerySource, now: Timestamp) -> Result<(HeadState, Cut)> {
        let at = self.confirmed(source.at).await?;
        if !matches!(at, At::Latest | At::AtLeast(_) | At::Exactly(_)) {
            return Err(Anomaly::unsupported("rtdb/follower-source", "The follower selects Latest, AtLeast or Exactly"));
        }
        let head = self.follower_head().await?;
        let selected = cut::resolve(&head, &self.serving.storage, at).await?;
        Ok((head, selected))
    }

    pub async fn check_delivery(&self, basis: Basis, _now: Timestamp, cancellation: &CancellationToken) -> Result<()> {
        self.serving.serve(async {
            cancellation.run_until_cancelled(async {
                let head = self.follower_head().await?;
                cut::exact(&head, &self.serving.storage, basis).await.map(drop)
            }).await.ok_or_else(interrupted)?
        }).await
    }

    pub async fn check_retained_delivery(&self, cancellation: &CancellationToken) -> Result<()> {
        self.serving.serve(async {
            cancellation.run_until_cancelled(async {
                self.follower_head().await.map(drop)
            }).await.ok_or_else(interrupted)?
        }).await
    }
}

fn require_plain_follower(meta: &FoldMeta) -> Result<()> {
    if meta.custody().has_groups() || meta.definitions().has_visibility_history() {
        return Err(Anomaly::unsupported("rtdb/follower-plain", "The follower requires a plain Multi database"));
    }
    Ok(())
}


/// Passive value: what an unscoped read's gates admitted against one head.
struct AdmittedRead {
    selected: Cut,
    custody_scan: Option<CustodyScan>,
}

/// The host can route an already authorized write to the node appointed for this database id.
/// A route that crosses a process boundary carries the request in [`rtdb_tx::transact::peer`]'s encoding, which keeps
/// the fingerprint the writer decides it under.
#[async_trait]
pub trait MultiWriteRoute: Send + Sync {
    async fn forward(
        &self, database_id: [u8; 16], request: &Transact, admission: MultiWriteAdmission<'_>,
    ) -> Result<Option<Receipt>>;

    async fn forward_workload(&self, _database_id: [u8; 16], _request: workload::Request)
        -> Result<workload::Reply> {
        Err(Anomaly::unsupported("rtdb/managed-workload-route", "The host has no managed workload peer route"))
    }
}

pub enum MultiWriteAdmission<'a> {
    Ordinary(Option<&'a ServingScope>),
    CustodyResponse,
}

impl MultiServing {
    async fn store_changed_keys(&self, changes: &StoreChanges, cancellation: &CancellationToken) -> Result<StoreChangedKeys> {
        self.serve(async {
            cancellation.run_until_cancelled(async {
                let head = self.current_head().await?;
                require_unlabelled_store(&head.meta)?;
                let floor = Basis::new(self.database_id, head.meta.store().history_floor());
                let page = crate::serving::changed_store_keys(&head, &self.storage, &self.memory, changes, floor).await?;
                Ok(page)
            }).await.ok_or_else(interrupted)?
        }).await
    }

    async fn store_watch(&self, watch: &StoreWatch, cancellation: &CancellationToken) -> Result<StoreWatchResult> {
        self.serve(async {
            cancellation.run_until_cancelled(async {
                let mut applied = self.database.lock().await.watch_applied();
                loop {
                    applied.mark_seen();
                    let head = self.current_head().await?;
                    require_unlabelled_store(&head.meta)?;
                    let floor = Basis::new(self.database_id, head.meta.store().history_floor());
                    let through = head.cut().basis;
                    crate::serving::require_store_closure_ready(&head, &self.storage, &watch.ranges, watch.after).await?;
                    let touches = crate::serving::store_touches(&head, &self.storage, &self.memory, watch.after, through).await?;
                    let result = watch.inspect_page(&touches, floor)?;
                    if StoreWatch::answers(&result) || self.runtime_now() >= watch.deadline {
                        return Ok(result);
                    }
                    drop(head);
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
        let _writer = self.writer_gate.as_ref().map(WriterWorkGate::enter).transpose()?;
        operation.await
    }

    pub async fn assign_follower(self: &Arc<Self>) -> Result<MultiFollower> {
        let owner = Arc::new(());
        let mut database = self.database.lock().await;
        database.assign_follower(&owner).await?;
        let head = database.follower_head(&owner)?;
        require_plain_follower(&head.meta)?;
        Ok(MultiFollower { serving: Arc::clone(self), owner })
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
        let replay = self.database.try_lock().ok().and_then(|database| database.retained_log_bytes()).unwrap_or_default();
        (self.memory.peak_bytes() as u64, cpu, replay)
    }

    /// The writer this serves; the control plane drives its writer epoch through it.
    pub fn database(&self) -> &Arc<Mutex<MultiDatabase>> { &self.database }

    fn runtime_now(&self) -> Instant { self.clock.runtime_now().into() }

    /// Serves `database`, reading its files through the database's own pool, confined to its fork family.
    pub fn new(database: MultiDatabase, memory: Arc<MemoryBudget>) -> Self {
        let clock = database.runtime_clock();
        let buffers = database.buffers();
        let database_id = database.database_id();
        let tokens = database.token_authority();
        let mut features = database.write_view().write_features().to_vec();
        features.extend([
            "query", "query.track", "query.page", rtdb_types::rtdb_v1::QUERY_WRITTEN_BASIS,
            "query.linearizable", "changes", "changes.progress-only", "transact", "tx-status",
            "sql.history", "sql.search", "sql.search-table", "sql.nearest-table", "sql.cosine-distance",
            rtdb_types::rtdb_v1::CLEAR_RANK_INPUT,
        ]);
        let exact_mirror = database.exact_mirror();
        let database = Arc::new(Mutex::new(database));
        let writes = Arc::new(WritePipeline::start(Arc::clone(&database)));
        Self {
            clock,
            database_id,
            tokens,
            features,
            database,
            storage: buffers,
            writes,
            jobs: Default::default(),
            source: Default::default(),
            memory,
            placement_cpu: None,
            route: None,
            work_gate: None,
            writer_gate: None,
            heads: view_cache::FreshViewCoalescer::default(),
            exact_mirror,
            quorum_head: view_cache::FreshViewCoalescer::default(),
        }
    }

    pub fn with_writer_work_gate(mut self, gate: Option<Arc<WriterWorkGate>>) -> Self {
        self.work_gate = gate;
        self
    }

    pub fn with_writer_gate(mut self) -> Self {
        self.writer_gate = Some(WriterWorkGate::default());
        self
    }

    pub async fn drain_writer(&self) -> Result<()> {
        let gate = self.writer_gate.as_ref().ok_or_else(interrupted)?;
        gate.close();
        gate.wait_drained().await;
        Ok(())
    }

    pub async fn close_writer(&self) -> Result<()> {
        self.drain_writer().await?;
        self.shutdown_writer().await
    }

    pub fn with_write_route(mut self, route: Arc<dyn MultiWriteRoute>) -> Self {
        self.route = Some(route);
        self
    }

    /// The writer's log-confirmed head; without a writer, this database's head replayed to the log.
    async fn current_head(&self) -> Result<HeadState> {
        match self.confirmed_head().await {
            Err(error) if error.is(AnomalyKind::NoWriter) => {
                let mut database = self.database.lock().await;
                // `head_at` replays the log before it answers; the uncapped head is what is wanted.
                let applied = database.head().cut();
                database.head_at(applied).await?;
                Ok(database.head())
            }
            reply => reply,
        }
    }

    async fn confirmed_head(&self) -> Result<HeadState> {
        self.writes.confirmed_head().await
    }

    async fn head_for(&self, at: At) -> Result<HeadState> {
        match at {
            At::Linearizable => self.linearizable_head().await,
            _ => self.current_head().await,
        }
    }

    /// Flushed files keep every batch, so a change feed reads from position zero.
    fn change_source<'a>(&'a self, head: &'a HeadState) -> crate::serving::ChangeSource<'a> {
        crate::serving::ChangeSource { head, storage: &self.storage, memory: &self.memory, floor: 0, generation: None }
    }

    async fn coalesced_head(&self) -> Result<Arc<HeadState>> {
        Box::pin(self.heads.run(false, |_| {
            Box::pin(async move { self.current_head().await.map(Arc::new) })
        })).await
    }

    /// The head an unscoped read is served from, and what its gates admitted there: the mirrored head where it reads
    /// `source` as the confirmed head would, otherwise the confirmed one.
    async fn admitted_reply(&self, source: &QuerySource) -> Result<(Arc<HeadState>, AdmittedRead)> {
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
    async fn mirror_admits(&self, source: &QuerySource) -> Result<Option<(Arc<HeadState>, AdmittedRead)>> {
        let Some(reply) = self.mirrored_head(source.at).await? else { return Ok(None) };
        let admitted = self.admit_read(&reply, source).await?;
        Ok(Some((Arc::new(reply), admitted)))
    }

    /// The committed head, read without the database lock, for an `Exactly` or `AtLeast` read whose basis it covers.
    /// Rows written or floors raised past it leave its cuts as they were, but an erase, a custody revocation or
    /// transfer there, by this writer or a successor, changes them, and so does an erase an ancestor's ledger gained
    /// since the head read it, so the read then takes the confirmed path however old its basis.
    async fn mirrored_head(&self, at: At) -> Result<Option<HeadState>> {
        let (At::Exactly(basis) | At::AtLeast(basis)) = at else { return Ok(None) };
        let Some(mirrored) = self.exact_mirror.probe(basis) else { return Ok(None) };
        let live = self.quorum_head.run(false, |_| {
            let probe = mirrored.probe.clone();
            async move { probe.quorum_head().await }
        }).await?;
        if !live.agrees_through(mirrored.committed_head)? || !mirrored.ledgers_unchanged().await? {
            return Ok(None);
        }
        Ok(Some(mirrored.head))
    }

    /// The gates of an unscoped read, whichever path produced `head`.
    async fn admit_read(&self, head: &HeadState, source: &QuerySource) -> Result<AdmittedRead> {
        let selected = cut::resolve(head, &self.storage, source.at).await?;
        cut::require_erasures_masked(head, selected, &source.reads).await?;
        Ok(AdmittedRead { selected, custody_scan: CustodyScan::at(&head, self.tokens.custody_vault()) })
    }

    async fn open_query_head(&self, at: At, now: Timestamp, cancellation: &CancellationToken) -> Result<QueryHead> {
        self.serve(async {
            cancellation.run_until_cancelled(async {
                let (head, AdmittedRead { selected, custody_scan }) =
                    self.admitted_reply(&QuerySource::new(at, cut::Reads::Unknown)).await?;
                Ok(QueryHead {
                    head: HeadState::clone(&head), cut: selected, custody_groups: BTreeSet::new(),
                    custody_scan, key_generation: None,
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
    async fn open_view(&self, reply: Arc<HeadState>, source: &QuerySource, track: bool) -> Result<QueryView> {
        let admitted = self.admit_read(&reply, source).await?;
        self.open_admitted(reply, admitted, source, track).await
    }

    async fn open_admitted(&self, reply: Arc<HeadState>, admitted: AdmittedRead, source: &QuerySource, track: bool) -> Result<QueryView> {
        let AdmittedRead { selected, custody_scan } = admitted;
        let snapshot = cut::read(&reply, selected, &source.reads).await?;
        drop(reply);
        let claim = if track {
            Some(self.tokens.seal_claim(&ClaimEvidence {
                scope: claim_scope(selected.basis),
                footprint: Default::default(),
            }).await?)
        } else {
            None
        };
        Ok(QueryView {
            snapshot, cut: selected, claim, custody_groups: BTreeSet::new(),
            custody_contributors: Some(BTreeSet::new()), scoped_source_basis: None, label_filter: None, custody_scan,
            key_generation: None,
        })
    }

    async fn custody_head(&self, cancellation: &CancellationToken) -> Result<HeadState> {
        self.serve(async {
            cancellation.run_until_cancelled(async {
                self.current_head().await
            }).await.ok_or_else(interrupted)?
        }).await
    }

    /// Applies the authorized request only while this node is the database's writer.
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
                let head = self.current_head().await?;
                let vault = self.tokens.custody_vault().with_origins(head.meta.custody().origins());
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
                        self.database_id, &request, MultiWriteAdmission::Ordinary(scope.as_ref()),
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
        self.stop_source();
        self.stop_jobs();
        self.writes.shutdown().await
    }

    /// Advances the Store closure scan by one step that progresses, between ordered writes; the writer tick drives it.
    pub async fn scan_store_closure(&self) -> Result<bool> {
        self.writes.scan_store_closure().await
    }

    /// Parks the database between ordered writes, after stopping its source and its job loop.
    pub async fn park(&self) -> Result<Parked> {
        self.stop_source();
        self.stop_jobs();
        self.writes.park().await
    }

    /// Plans and dispatches this writer's jobs now, then on each notification of `demand`, paced by `pacing`
    /// (`JobDispatcher::run`), until the writer shuts down or parks. A later call replaces the running loop.
    pub async fn run_jobs(&self, dispatcher: Arc<JobDispatcher>, pacing: JobPacing, demand: Arc<tokio::sync::Notify>) -> Result<()> {
        if !self.is_writer().await {
            return Err(no_writer());
        }
        let cancellation = CancellationToken::new();
        let (writes, db_id, token) = (Arc::clone(&self.writes), Uuid::from_bytes(self.database_id), cancellation.clone());
        tokio::spawn(async move { dispatcher.run(db_id, &writes, pacing, &demand, token).await });
        if let Some(previous) = self.jobs.lock().expect("job loop lock").replace(cancellation) {
            previous.cancel();
        }
        Ok(())
    }

    /// Starts ingesting the database's running source, if it runs one, with its kind from `kinds`. A later call replaces
    /// the running ingest. Refuses `rtdb/source-kind` when this node does not register the binding's kind.
    pub async fn run_source(&self, kinds: &SourceFactories) -> Result<bool> {
        if !self.is_writer().await {
            return Err(no_writer());
        }
        let Some((binding, _)) = SourceStart::running(&self.database.lock().await.head().meta) else {
            self.stop_source();
            return Ok(false);
        };
        kinds.get(&binding.kind).ok_or_else(|| unknown_source_kind(&binding.kind))?;
        let running = RunningSource { cancellation: CancellationToken::new(), activity: IngestActivity::new(Arc::clone(&self.writes), self.clock) };
        let port = Arc::clone(&running.activity) as Arc<dyn IngestPort>;
        tokio::spawn(source_ingest::run(
            Uuid::from_bytes(self.database_id), kinds.clone(), Arc::clone(&self.database), port, running.cancellation.clone(),
        ));
        if let Some(previous) = self.source.lock().expect("source lock").replace(running) {
            previous.cancellation.cancel();
        }
        Ok(true)
    }

    /// Whether the database's source committed no batch in the last `after`; true when it runs none. Idle parking
    /// waits for it, so a database parks only once upstream has gone quiet, and its `source` timer polls from there.
    pub fn source_quiet_for(&self, after: Duration) -> bool {
        self.source.lock().expect("source lock").as_ref().is_none_or(|running| running.activity.quiet_for(after))
    }

    /// Binds the database's external source at `cursor`, or from upstream's start when `None`, and starts ingesting it;
    /// a database that already runs one is rebound, and a batch read under the old binding is refused. The binding's
    /// settings are checked by its kind before anything is folded, and a binding from upstream's start records the
    /// high-water mark its kind reads, below which it reads a snapshot. Answers the position of the record that bound
    /// it; a repeat under `retry_key` answers from its receipt, and a refused command is the error.
    pub async fn bind_source(
        &self, kinds: &SourceFactories, retry_key: Vec<u8>, binding: SourceBinding, cursor: Option<SourceCursor>,
    ) -> Result<u64> {
        let kind = kinds.get(&binding.kind).ok_or_else(|| unknown_source_kind(&binding.kind))?;
        kind.validate(&binding.settings)?;
        let snapshot_until = match cursor {
            None => kind.snapshot_until(&binding).await?,
            Some(_) => None,
        };
        let receipt = self.writes.bind_source(retry_key, SourceBinding { snapshot_until, ..binding }, cursor).await?;
        source_settled(&receipt)?;
        self.run_source(kinds).await?;
        Ok(receipt.basis.position())
    }

    /// Stops the database's external source and its ingest; a refused command is the error.
    pub async fn unbind_source(&self, retry_key: Vec<u8>) -> Result<()> {
        let receipt = self.writes.unbind_source(retry_key).await?;
        source_settled(&receipt)?;
        self.stop_source();
        Ok(())
    }

    fn stop_source(&self) {
        if let Some(source) = self.source.lock().expect("source lock").take() {
            source.cancellation.cancel();
        }
    }

    fn stop_jobs(&self) {
        if let Some(jobs) = self.jobs.lock().expect("job loop lock").take() {
            jobs.cancel();
        }
    }

    /// The log stream number of this database when this node is its writer.
    pub async fn written_stream(&self) -> Option<u128> {
        let database = self.database.lock().await;
        matches!(database.role(), Role::Writer(_)).then(|| database.log_number())
    }

    pub async fn local_writer_epoch(&self) -> Option<u64> {
        match self.database.lock().await.role() {
            Role::Follower => None,
            Role::Writer(epoch) => Some(epoch.0),
        }
    }

    pub async fn watch_applied(&self) -> rtdb_log::AppliedWatch {
        self.database.lock().await.watch_applied()
    }

    pub async fn is_writer(&self) -> bool {
        matches!(self.database.lock().await.role(), Role::Writer(_))
    }
}

#[async_trait]
impl ServingDriver for MultiServing {
    fn database_id(&self) -> [u8; 16] {
        self.database_id
    }

    fn token_authority(&self) -> Option<TokenAuthority> { Some(self.tokens.clone()) }

    fn files(&self) -> Option<Arc<BufferPool>> { Some(Arc::clone(&self.storage)) }

    fn features(&self) -> &[&str] {
        &self.features
    }

    fn row_visibility(&self) -> Option<&dyn RowVisibility> { Some(self) }

    fn custody(&self) -> Option<&dyn Custody> { Some(self) }

    fn store(&self) -> Option<&dyn StoreSurface> { Some(self) }

    fn lifecycle(&self) -> Option<&dyn Lifecycle> { Some(self) }

    fn adapter(&self) -> Option<&dyn Adapter> { Some(self) }

    fn workload(&self) -> Option<&dyn Workload> { Some(self) }

    fn writer(&self) -> Option<&dyn Writer> { Some(self) }

    fn feed(&self) -> Option<&dyn Feed> { Some(self) }

    fn timed_store(&self) -> Option<&dyn TimedStore> { Some(self) }

    fn health(&self) -> Option<&dyn Health> { Some(self) }

    async fn query(
        &self, source: QuerySource, track: bool, now: Timestamp, cancellation: &CancellationToken,
    ) -> Result<QueryView> {
        self.open_query_view(source, track, now, cancellation).await
    }

    async fn query_head(&self, at: At, now: Timestamp, cancellation: &CancellationToken) -> Result<QueryHead> {
        self.open_query_head(at, now, cancellation).await
    }

    async fn check_custody_delivery(&self, groups: &BTreeSet<CustodyGroupId>, cancellation: &CancellationToken) -> Result<()> {
        self.check_read_delivery(None, groups, cancellation).await
    }

    async fn check_read_delivery(&self, _generation: Option<u64>, groups: &BTreeSet<CustodyGroupId>, cancellation: &CancellationToken) -> Result<()> {
        self.release_read(None, groups, cancellation).await.map(drop)
    }

    async fn check_erased_since(&self, basis: &InflightBasis, cancellation: &CancellationToken) -> Result<()> {
        cancellation.run_until_cancelled(async {
            let head = self.current_head().await?;
            let (deadline, witnesses) = {
                let database = self.database.lock().await;
                let (current, witnesses) = database.erasure().erase_inflight();
                let Some(missed) = basis.missed(&head, current) else { return Ok(()) };
                let mut bounds = BTreeMap::new();
                for (position, _) in &missed.own {
                    bounds.insert(*position, database.erasure().recorded_inflight(*position).await?);
                }
                (missed.deadline(|position| Ok(bounds[&position]))?, witnesses)
            };
            match rtdb_log::signed_time::fresh(witnesses.as_ref()).await {
                Ok(now) => rtdb_index_meta::erase_inflight::require_within(deadline, now.lower),
                Err(error) => Err(Anomaly::new(AnomalyCategory::Busy, ERASED_SINCE_BASIS, format!(
                    "This work's basis predates an erase whose in-flight deadline is {}, and no keeper witness places it before it ({}): re-open it",
                    deadline.0, error.code))),
            }
        }).await.ok_or_else(interrupted)?
    }

    async fn release_read(
        &self, _generation: Option<u64>, groups: &BTreeSet<CustodyGroupId>, cancellation: &CancellationToken,
    ) -> Result<Option<rtdb_keys::storage::sealing::ReleasePermit>> {
        cancellation.run_until_cancelled(async {
            let work = self.work_gate.as_ref().map(|gate| gate.enter()).transpose()?;
            let writer = self.writer_gate.as_ref().map(WriterWorkGate::enter).transpose()?;
            let started = self.runtime_now();
            if !groups.is_empty() {
                let head = self.current_head().await?;
                crate::serving::custody::check_delivery(&head.meta, &self.tokens.custody_vault(), groups).await?;
            }
            if work.is_none() && writer.is_none() { return Ok(None); }
            let deadline = started + rtdb_keys::storage::sealing::PLAINTEXT_DELIVERY_WINDOW;
            Ok(Some(rtdb_keys::storage::sealing::ReleasePermit::new(deadline, (work, writer), self.clock)))
        }).await.ok_or_else(interrupted)?
    }
}

#[async_trait]
impl Health for MultiServing {
    fn status(&self) -> AttachmentHealth {
        let Ok(database) = self.database.try_lock() else { return AttachmentHealth::Busy };
        if let Some(failure) = database.failure() { return AttachmentHealth::Failed(failure.clone()) }
        match database.role() {
            Role::Writer(epoch) => AttachmentHealth::Writing { writer_epoch: epoch.0, unflushed_bytes: database.write_view().unflushed_bytes() },
            Role::Follower => AttachmentHealth::Following,
        }
    }

    async fn finish_block(&self) -> Result<bool> {
        self.serve(async {
            if !self.is_writer().await { return Ok(false) }
            Ok(self.writes.flush().await?.is_some())
        }).await
    }
}

#[async_trait]
impl Feed for MultiServing {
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
                    let start = self.runtime_now();
                    let mut applied = self.database.lock().await.watch_applied();
                    loop {
                        applied.mark_seen();
                        let head = self.current_head().await?;
                        let mut page = change_page(self.change_source(&head), &request).await?;
                        if let Some(scan) = CustodyScan::at(&head, self.tokens.custody_vault()) {
                            scan.open_changes(&mut page).await?;
                        }
                        drop(head);
                        let remaining = request.wait.saturating_sub(self.runtime_now().saturating_duration_since(start));
                        if !page.groups.is_empty() || page.restored.is_some() || request.until.is_some() && page.complete || remaining.is_zero() {
                            return Ok(page);
                        }
                        applied.changed(self.runtime_now() + remaining).await?;
                    }
                })
                .await
                .ok_or_else(interrupted)?
        }).await
    }
}

#[async_trait]
impl Writer for MultiServing {
    async fn transact(
        &self,
        request: Transact,
        cancellation: &CancellationToken,
    ) -> Result<Receipt> {
        self.transact_routed(request, None, cancellation).await
    }

    async fn tx_status(&self, key: &[u8], cancellation: &CancellationToken) -> Result<Receipt> {
        self.serve(async {
            cancellation.run_until_cancelled(async {
                self.database.lock().await.writes().tx_status(key).await
            }).await.ok_or_else(interrupted)?
        }).await
    }
}

#[async_trait]
impl Workload for MultiServing {
    async fn managed_workload(&self, request: workload::Request,
                              cancellation: &CancellationToken) -> Result<workload::Reply> {
        self.serve(async {
            cancellation.run_until_cancelled(async {
                let local = self.managed_workload_local(request.clone()).await;
                if local.as_ref().err().is_some_and(|error| error.is(AnomalyKind::NoWriter))
                    && let Some(route) = &self.route
                {
                    return route.forward_workload(self.database_id, request).await;
                }
                local
            }).await.ok_or_else(interrupted)?
        }).await
    }

    async fn managed_appointment_ready(&self, appointment: &workload::ManagedAppointment) -> Result<bool> {
        self.database.lock().await.writes().managed_appointment_ready(appointment).await
    }

    async fn managed_appointment_status(
        &self, appointment: &workload::ManagedAppointment, key: &[u8], cancellation: &CancellationToken,
    ) -> Result<Receipt> {
        self.serve(async {
            cancellation.run_until_cancelled(async {
                self.database.lock().await.writes().managed_appointment_status(appointment, key).await
            }).await.ok_or_else(interrupted)?
        }).await
    }

    async fn query_workload_root(
        &self, source: QuerySource, cut: WorkloadReadCut, now: Timestamp, cancellation: &CancellationToken,
    ) -> Result<QueryView> {
        self.serve(async {
            cancellation.run_until_cancelled(async {
                let head = self.current_head().await?;
                if head.meta.definitions().has_visibility_history() || cut.basis.database_id() != self.database_id {
                    return Err(workload::denied());
                }
                let basis = match source.at {
                    At::Exactly(basis) if basis.database_id() == self.database_id && basis <= cut.basis => basis,
                    At::AtLeast(basis) if basis.database_id() == self.database_id && basis <= cut.basis => cut.basis,
                    At::Linearizable => cut.basis,
                    _ => return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb/basis-ahead",
                        "The requested basis is outside the admitted writer cut").with_kind(AnomalyKind::BasisAhead)),
                };
                let selected = rtdb_session::cut::exact(&head, &self.storage, basis).await?;
                let snapshot = cut::read(&head, selected, &source.reads).await?;
                Ok(QueryView {
                    snapshot,
                    cut: selected,
                    claim: None,
                    custody_groups: cut.custody_groups.clone().unwrap_or_default(),
                    custody_contributors: Some(BTreeSet::new()),
                    scoped_source_basis: None, label_filter: None,
                    custody_scan: CustodyScan::at(&head, self.tokens.custody_vault()),
                    key_generation: None,
                })
            }).await.ok_or_else(interrupted)?
        }).await
    }
}

#[async_trait]
impl WorkloadFeed for MultiServing {
    async fn watch_applied(&self) -> rtdb_log::AppliedWatch {
        self.database.lock().await.watch_applied()
    }

    async fn changes_workload_root(
        &self, mut request: Changes, cut: Basis, cancellation: &CancellationToken,
    ) -> Result<ChangePage> {
        self.serve(async {
            cancellation.run_until_cancelled(async {
                let head = self.current_head().await?;
                let meta = &head.meta;
                if meta.definitions().has_visibility_history() || cut.database_id() != self.database_id
                    || meta.custody().has_groups() && (request.tables.is_empty()
                        || request.tables.iter().any(|table| meta.custody().has_relation(table, &head.snapshot.addresses())))
                {
                    return Err(workload::denied());
                }
                if request.after.is_some_and(|after| after.position() > cut.position()) {
                    return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb/change-basis-ahead",
                        "The changes cursor is beyond the admitted writer cut"));
                }
                let until = request.until;
                request.until = Some(until.map_or(cut, |until| until.min(cut)));
                let mut page = change_page(self.change_source(&head), &request).await?;
                if until.is_some_and(|until| until > cut) { page.complete = false; }
                Ok(page)
            }).await.ok_or_else(interrupted)?
        }).await
    }
}

#[async_trait]
impl AdapterReader for MultiServing {
    async fn adapter_read(
        &self, ranges: Vec<rtdb_session::AdapterRange>, at: Option<u64>, evidence: bool, cancellation: &CancellationToken,
    ) -> Result<(rtdb_session::AdapterRows, Arc<rtdb_keys::storage::sealing::PlaintextView>)> {
        use rtdb_keys::storage::{HeldView, IoRegion, ReadLease, sealing::{PLAINTEXT_DELIVERY_WINDOW, PlaintextView}};

        self.serve(async {
            let deadline = self.runtime_now() + PLAINTEXT_DELIVERY_WINDOW;
            let lease = Arc::new(ReadLease::until(deadline.into_std(), self.clock));
            let view = PlaintextView::new(Arc::clone(&self.memory), self.clock);
            let rows = cancellation.run_until_cancelled(view.reading(async {
                let head = Arc::new(self.current_head().await?);
                let held = HeldView::catalog_at(
                    self.storage.object_store().as_ref(), head.clone(),
                    head.snapshot.catalog_cut(), head.snapshot.catalog_checkpoint(),
                ).await?;
                PlaintextView::track_protected_cut(held.clone(), lease.clone())?;
                IoRegion::reading(held, IoRegion::leased(Some(lease), async {
                    let mut rows = rtdb_session::read_adapter_ranges(&head, &self.storage, &ranges, at).await?;
                    let position = rows.cut.basis.position();
                    if evidence && position > 0 {
                        rows.frame_digest = Some(self.database.lock().await.write_view().adapter_frame_digest(position).await?);
                    }
                    Ok::<_, Anomaly>(rows)
                })).await
            })).await.ok_or_else(interrupted)??;
            Ok((rows, view))
        }).await
    }

    async fn adapter_changes(
        &self, request: rtdb_session::AdapterChangesRequest, _cancellation: &CancellationToken,
    ) -> Result<rtdb_session::AdapterChanges> {
        self.serve(async {
            let head = self.current_head().await?;
            rtdb_session::read_adapter_changes(&head, &self.storage, &request).await
        }).await
    }

    async fn adapter_wait_applied(&self, observed: u64, cancellation: &CancellationToken) -> Result<()> {
        cancellation.run_until_cancelled(async {
            let mut applied = self.database.lock().await.watch_applied();
            loop {
                applied.mark_seen();
                if self.current_head().await?.cut().basis.position() > observed { return Ok(()); }
                applied.changed(self.runtime_now() + Duration::from_secs(30)).await?;
            }
        }).await.unwrap_or_else(|| Err(Anomaly::new(AnomalyCategory::Interrupted, "xtdb/operation-cancelled", "Operation was cancelled")))
    }
}

#[async_trait]
impl Adapter for MultiServing {
    async fn adapter_writer(&self, _cancellation: &CancellationToken) -> Result<rtdb_writer::AdapterWriter> {
        self.serve(async { self.database.lock().await.writes().adapter_writer().await }).await
    }

    async fn adapter_submit(
        &self, epoch: u64, principal: [u8; 32], submit: rtdb_tx::adapter::Submit, exact: bool, cancellation: &CancellationToken,
    ) -> Result<(rtdb_tx::transact::Receipt, Option<rtdb_log::WriterSeal>)> {
        self.serve(async {
            cancellation.run_until_cancelled(self.writes.adapter_submit(epoch, principal, submit, exact))
                .await.ok_or_else(interrupted)?
        }).await
    }

    async fn adapter_handoff(&self, from_epoch: Option<u64>, _cancellation: &CancellationToken) -> Result<rtdb_writer::AdapterHandoff> {
        self.serve(async { self.database.lock().await.seat_lifecycle().adapter_handoff(from_epoch).await }).await
    }

    async fn adapter_tip_seal(&self, cancellation: &CancellationToken) -> Result<Option<rtdb_log::WriterSeal>> {
        self.serve(async {
            cancellation.run_until_cancelled(async { self.database.lock().await.write_view().tip_seal().await })
                .await.ok_or_else(interrupted)?
        }).await
    }

    async fn adapter_exact_seal(&self, position: u64, cancellation: &CancellationToken) -> Result<Option<rtdb_log::WriterSeal>> {
        self.serve(async {
            cancellation.run_until_cancelled(async { self.database.lock().await.write_view().exact_seal(position).await })
                .await.ok_or_else(interrupted)?
        }).await
    }

    async fn adapter_scope(&self, writer_epoch: u64) -> Result<()> {
        self.database.lock().await.require_scope(writer_epoch)
    }
}

#[async_trait]
impl TimedStore for MultiServing {
    async fn admits_timed_append(&self) -> bool {
        self.database.lock().await.write_view().supports_timed_store_append()
    }

    async fn append_timed_store(
        &self, request: TimedStoreAppend, cancellation: &CancellationToken,
    ) -> Result<TimedStoreReceipt> {
        self.serve(async {
            cancellation.run_until_cancelled(self.writes.append_timed_store(request))
                .await.ok_or_else(interrupted)?
        }).await
    }
}

#[async_trait]
impl Lifecycle for MultiServing {
    async fn hold_feed(&self, name: String, after: u64, until: Timestamp, _cancellation: &CancellationToken) -> Result<rtdb_index_meta::Cut> {
        self.serve(async { self.database.lock().await.forks().hold_feed(&name, after, until).await }).await
    }

    async fn erase_rows(&self, request: rtdb_tx::adapter::EraseRows, _cancellation: &CancellationToken) -> Result<rtdb_tx::adapter::ErasedRows> {
        self.serve(async { self.database.lock().await.erase_rows(request).await }).await
    }

    async fn orders_writes(&self) -> bool {
        self.serve(async { Ok(self.is_writer().await) }).await.unwrap_or(false)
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

    async fn reclaim_keys(&self, cancellation: &CancellationToken) -> Result<ReclaimedKeys> {
        self.serve(async {
            cancellation.run_until_cancelled(async {
                self.database.lock().await.erasure_work().reclaim_keys().await
            }).await.ok_or_else(interrupted)?
        }).await
    }
}

#[async_trait]
impl StoreSurface for MultiServing {
    async fn read_store(
        &self, read: StoreRead, at: At, _now: Timestamp, cancellation: &CancellationToken,
    ) -> Result<StorePage> {
        self.serve(async {
            cancellation.run_until_cancelled(async {
                let head = self.head_for(at).await?;
                require_unlabelled_store(&head.meta)?;
                let selected = cut::resolve(&head, &self.storage, at).await?;
                self.database.lock().await.store_retention().require_store_basis_retained(selected.basis)?;
                crate::serving::store_page(&head, &self.storage, selected, &read).await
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
                self.database.lock().await.store_retention().enter_local_store_read(at).await.map(Some)
            }).await.ok_or_else(interrupted)?
        }).await
    }

    async fn enter_local_store_watch(&self, after: Basis, cancellation: &CancellationToken) -> Result<Option<StoreReadTurn>> {
        self.serve(async {
            cancellation.run_until_cancelled(async {
                self.database.lock().await.store_retention().enter_local_store_watch(after).await.map(Some)
            }).await.ok_or_else(interrupted)?
        }).await
    }

    async fn enter_held_store_read(
        &self, at: At, retention_window: bool, reader: [u8; 32], hold: StoreVersionHoldKey, receiver: rtdb_format::db_log::StoreWatchReceiver, cancellation: &CancellationToken,
    ) -> Result<StoreReadTurn> {
        cancellation.run_until_cancelled(self.serve(self.writes.enter_held_store_read(at, retention_window, reader, hold, receiver)))
            .await.ok_or_else(interrupted)?
    }

    async fn enter_held_store_watch(
        &self, after: Basis, reader: [u8; 32], hold: StoreVersionHoldKey, receiver: rtdb_format::db_log::StoreWatchReceiver, cancellation: &CancellationToken,
    ) -> Result<StoreReadTurn> {
        cancellation.run_until_cancelled(self.serve(self.writes.enter_held_store_watch(after, reader, hold, receiver)))
            .await.ok_or_else(interrupted)?
    }

    async fn store_sizes(&self, epoch: Option<u64>, now: Timestamp, cancellation: &CancellationToken) -> Result<StorageSizes> {
        self.serve(async {
            cancellation.run_until_cancelled(async {
                let head = self.current_head().await?;
                crate::serving::store_size_snapshot(&head, &self.storage).await
            }).await.ok_or_else(interrupted)?
        }).await
    }

    async fn watch_store(&self, watch: &StoreWatch, cancellation: &CancellationToken) -> Result<StoreWatchResult> {
        self.store_watch(watch, cancellation).await
    }

    async fn changed_store_keys(&self, changes: &StoreChanges, cancellation: &CancellationToken) -> Result<StoreChangedKeys> {
        self.store_changed_keys(changes, cancellation).await
    }
}

#[async_trait]
impl Custody for MultiServing {
    async fn current_custody(&self, cancellation: &CancellationToken) -> Result<HeadState> {
        self.custody_head(cancellation).await
    }

    fn custody_read_resources(&self) -> Option<(&Arc<BufferPool>, &Arc<MemoryBudget>)> {
        Some((&self.storage, &self.memory))
    }

    async fn submit_custody_release(&self, command: TrustedCustodyCommand, cancellation: &CancellationToken) -> Result<Receipt> {
        self.serve(async {
            let request = command.into_request()?;
            cancellation.run_until_cancelled(async {
                if let Some(route) = &self.route
                    && let Some(receipt) = route.forward(
                        self.database_id, &request, MultiWriteAdmission::CustodyResponse,
                    ).await?
                {
                    return Ok(receipt);
                }
                self.submit_response_local(request).await
            }).await.ok_or_else(interrupted)?
        }).await
    }

    async fn check_custody_release_delivery(&self, groups: &BTreeSet<CustodyGroupId>, writer: &CustodyWriterFence,
                                            _generation: Option<u64>, cancellation: &CancellationToken) -> Result<()> {
        self.serve(async {
            cancellation.run_until_cancelled(async {
                let head = self.current_head().await?;
                let vault = self.tokens.custody_vault().with_origins(head.meta.custody().origins());
                for &group in groups { vault.check_readable(group).await?; }
                crate::serving::custody_release::check_release_cut(self, &head, writer, groups, rtdb_session::auth::Clock::now(&self.clock), cancellation).await
            }).await.ok_or_else(interrupted)?
        }).await
    }

    async fn original_custody_receipt(&self, key: &[u8], basis: Basis, cancellation: &CancellationToken) -> Result<Receipt> {
        self.serve(async {
            cancellation.run_until_cancelled(async {
                self.database.lock().await.writes().original_custody_receipt(key, basis).await
            }).await.ok_or_else(interrupted)?
        }).await
    }

    async fn store_writer_handoff_receipt(&self, handoff: StoreWriterHandoff, cancellation: &CancellationToken) -> Result<Receipt> {
        self.serve(async {
            cancellation.run_until_cancelled(async {
                self.database.lock().await.writes().store_writer_handoff_receipt(handoff).await
            }).await.ok_or_else(interrupted)?
        }).await
    }

    async fn original_writer_receipt(&self, key: &[u8], basis: Basis, cancellation: &CancellationToken) -> Result<Receipt> {
        self.serve(async {
            cancellation.run_until_cancelled(async {
                self.database.lock().await.writes().original_writer_receipt(key, basis).await
            }).await.ok_or_else(interrupted)?
        }).await
    }
}

#[async_trait]
impl RowVisibility for MultiServing {
    async fn query_scoped(&self, source: QuerySource, track: bool, now: Timestamp,
                          scope: &ServingScope, cancellation: &CancellationToken) -> Result<QueryView> {
        self.serve(async {
            cancellation.run_until_cancelled(async {
                let deadline = self.runtime_now() + Duration::from_secs(30);
                let mut applied = self.database.lock().await.watch_applied();
                loop {
                    applied.mark_seen();
                    let head = self.current_head().await?;
                    match scope.query(&head, &self.storage, &self.memory, source.clone(), now).await {
                        Ok((mut view, raw)) => {
                            if track {
                                view.claim = Some(self.tokens.issuer().await?.seal_scoped_claim(raw, &scope.labels).await?);
                            }
                            return Ok(view);
                        }
                        Err(error) if error.is(AnomalyKind::BasisAhead) && self.runtime_now() < deadline => {
                            drop(head);
                            applied.changed(deadline).await?;
                        }
                        Err(error) => return Err(error),
                    }
                }
            }).await.ok_or_else(interrupted)?
        }).await
    }

    async fn transact_scoped(&self, request: Transact, scope: ServingScope,
                             cancellation: &CancellationToken) -> Result<Receipt> {
        self.transact_routed(request, Some(scope), cancellation).await
    }

    async fn tx_status_scoped(&self, key: &[u8], scope: &ServingScope,
                              cancellation: &CancellationToken) -> Result<Receipt> {
        self.serve(async {
            cancellation.run_until_cancelled(async {
                self.database.lock().await.writes().tx_status_scoped(key, scope.transaction_scope()).await
            }).await.ok_or_else(interrupted)?
        }).await
    }

    async fn changes_scoped(&self, request: Changes, scope: &ServingScope,
                            cancellation: &CancellationToken) -> Result<ChangePage> {
        self.serve(async {
            cancellation.run_until_cancelled(async {
                let start = self.runtime_now();
                let mut applied = self.database.lock().await.watch_applied();
                loop {
                    applied.mark_seen();
                    let head = self.current_head().await?;
                    let mut page = scope.changes(self.change_source(&head), &request).await?;
                    if let Some(scan) = CustodyScan::at(&head, self.tokens.custody_vault()) {
                        scan.open_changes(&mut page).await?;
                    }
                    drop(head);
                    let remaining = request.wait.saturating_sub(self.runtime_now().saturating_duration_since(start));
                    if !page.groups.is_empty() || page.restored.is_some() || request.until.is_some() && page.complete || remaining.is_zero() {
                        return Ok(page);
                    }
                    applied.changed(self.runtime_now() + remaining).await?;
                }
            }).await.ok_or_else(interrupted)?
        }).await
    }
}

fn require_ordinary_request(request: &Transact) -> Result<()> {
    if request.contains_response_release() {
        return Err(crate::serving::custody_release::release_unavailable());
    }
    Ok(())
}



fn no_writer() -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb/no-writer", "This node has no active writer epoch").with_kind(AnomalyKind::NoWriter)
}

fn interrupted() -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Interrupted,
        "rtdb/request-cancelled",
        "The request was cancelled",
    )
}

impl MultiServing {
    /// Refuses unless this node's state covers every commit now: a writer whose segment a successor fenced, or a
    /// reader that cannot reach the register's committed target, answers `NOT_HELD` rather than serve a stale state.
    /// Answers the cut the fresh round answered at.
    pub async fn confirm_linearizable(&self) -> Result<rtdb_log::FreshCut> {
        self.writes.confirm_read().await.map_err(not_held)
    }

    /// The head covering every commit now.
    async fn linearizable_head(&self) -> Result<HeadState> {
        self.confirmed_head().await.map_err(not_held)
    }
}

fn not_held(error: Anomaly) -> Anomaly {
    if error.is(AnomalyKind::NoWriter) {
        Anomaly::new(AnomalyCategory::Unavailable, rtdb_types::NOT_HELD, "This node no longer holds the database")
    } else {
        error
    }
}

impl MultiFollower {
    /// The selector a follower reads at: `Linearizable` waits for the follower to apply the committed head and then
    /// reads the latest cut.
    async fn confirmed(&self, at: At) -> Result<At> {
        if at != At::Linearizable {
            return Ok(at);
        }
        self.serving.confirm_linearizable().await?;
        Ok(At::Latest)
    }
}

#[cfg(test)]
mod tests {
    use rtdb_store::ObjectStore as _;
    use std::sync::atomic::{AtomicI64, Ordering};

    use rtdb_tx::transact::TRANSACT_REQUIRES;
    use rtdb_query::{
        CatalogSnapshot, DatabaseSnapshot, PreparedQuery, QueryContext, QueryOptions,
    };
    use rtdb_tx::transact::{Cell, Op, Outcome, Row, Window};
    use rtdb_types::{EntityId, Interval, StructFields, Value};
    use uuid::Uuid;

    use super::*;
    use rtdb_testkit::placed::{FixedWitnesses, TestCell};
    use rtdb_session::cut::Reads;
    use rtdb_session::{ChangeImages, ChangeKind};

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

    fn latest() -> QuerySource {
        QuerySource::new(At::Latest, Reads::Tables(vec![TableRef::new("public", "notes")]))
    }

    async fn titles(view: QueryView, cell: &TestCell) -> Vec<Value> {
        let catalog = CatalogSnapshot::new("xtdb", std::collections::BTreeMap::from([("xtdb".into(), DatabaseSnapshot::new(vec![view.snapshot], Arc::clone(&cell.buffers), rtdb_index_reader::open_source))]), false).unwrap();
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
    async fn a_scratch_database_stays_idle_through_its_derived_pass_and_refuses_writes() {
        let cell = TestCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(1);
        cell.create(id).await;
        let cancellation = CancellationToken::new();
        let writer = MultiServing::new(cell.writer(id, 1).await, Arc::clone(&cell.memory));
        writer.transact(write(1, "one", None), &cancellation).await.unwrap();
        let scratch = MultiServing::new(cell.reader(id).await, Arc::clone(&cell.memory));

        scratch.build_derived(&[], &cancellation).await.unwrap();
        assert_eq!(scratch.transact(write(2, "two", None), &cancellation).await.unwrap_err().code, "rtdb/no-writer");
        scratch.build_derived(&[], &cancellation).await.unwrap();
    }

    struct NoWorkers;

    #[async_trait]
    impl rtdb_writer::WorkerDirectory for NoWorkers {
        async fn workers(&self, _: &rtdb_writer::DomainId) -> Result<Vec<(rtdb_identity::NodeId, std::net::SocketAddr)>> {
            Ok(Vec::new())
        }
    }

    #[tokio::test]
    async fn a_scratch_database_refuses_to_run_jobs() {
        let cell = TestCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(1);
        cell.create(id).await;
        let scratch = MultiServing::new(cell.reader(id).await, Arc::clone(&cell.memory));
        let tls = rustls::ClientConfig::builder_with_provider(Arc::new(rustls::crypto::aws_lc_rs::default_provider()))
            .with_safe_default_protocol_versions().unwrap().with_root_certificates(rustls::RootCertStore::empty()).with_no_client_auth();
        let dispatcher = Arc::new(JobDispatcher::new(cell.storage().clone(), Arc::new(NoWorkers), Arc::new(tls)));
        let pacing = JobPacing { every: Duration::from_secs(30), backstop: Duration::from_secs(600) };
        assert_eq!(scratch.run_jobs(dispatcher, pacing, Default::default()).await.unwrap_err().code, "rtdb/no-writer");
    }

    #[tokio::test]
    async fn store_close_fences_delivery_until_the_writer_tick_scans_every_route() {
        use rtdb_index_store::{Projection, closure_fence::SCAN_PROGRESS};
        use rtdb_fold::store_writer::StoreWriterFence;
        use rtdb_tx::transact::{ClosureRoute, FactClosePolicy, Guard, LogicalFactId, StoreAddressClose,
            StoreAppend, StoreClose, StoreFactClose, StoreWrite};

        let cell = TestCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(1);
        cell.create(id).await;
        let memory = Arc::clone(&cell.memory);
        let writer = MultiServing::new(cell.writer(id, 1).await, Arc::clone(&memory));
        let follower = Arc::new(MultiServing::new(cell.reader(id).await, Arc::clone(&memory)));
        let cancellation = CancellationToken::new();
        let database_id = writer.database_id();
        let fence = StoreWriterFence { epoch: 1, writer: Some([2; 16]) };
        let claim = [3; 16];
        let generation = writer.transact(Transact::claim_store_writer(database_id, fence, claim), &cancellation)
            .await.unwrap().basis.position();
        let request = |key, op| Transact {
            key: vec![key; 16], require: vec![], window: Window::default(),
            guards: vec![Guard::StoreWriterGeneration { database_id, fence, generation, claim }],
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
        let fact_route = ClosureRoute { partition: [1; 16], ..route };
        let fact = StoreFactClose { logical_fact_id: LogicalFactId::try_from(format!("a1_{}", "A".repeat(64))).unwrap(),
            source: fact_route, routes: vec![fact_route],
            policy: FactClosePolicy::decode(br#"{"hold_window_micros":100,"canonical_label":"public","covering_member_tags":[]}"#).unwrap() };
        let closed = writer.transact(request(5, Op::StoreCloses {
            append: empty, closes: vec![StoreClose::Fact(fact), StoreClose::Address(close)],
        }), &cancellation)
            .await.unwrap().basis;

        let stale = follower.database.lock().await.follower_head(&assigned.owner).unwrap().cut().basis;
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
        assert!(owes_closure(&writer).await);
        assert!(scan_until_idle(&writer).await > 0);
        let progress = writer.read_store(scan_progress(route), At::Latest, Timestamp(10), &cancellation).await.unwrap();
        let scanned_at = progress.entries[0].written;
        assert!(scanned_at > closed);
        let fact_progress = writer.read_store(scan_progress(fact_route), At::Latest, Timestamp(10), &cancellation).await.unwrap();
        assert!(!fact_progress.entries.is_empty());
        let progress_watch = StoreWatch { ranges: vec![scan_progress(route).range], after: closed, deadline: Instant::now() };
        let (replayed, _) = assigned.watch_store(&progress_watch, &cancellation).await.unwrap();
        assert_eq!(replayed.touched, Some(scanned_at));
        assert!(!owes_closure(&writer).await);
    }

    /// Claims a Store writer on `writer`, writes a key under each of two routes, and closes an address over both.
    async fn close_two_routes(writer: &MultiServing) -> [rtdb_tx::transact::ClosureRoute; 2] {
        use rtdb_fold::store_writer::StoreWriterFence;
        use rtdb_tx::transact::{ClosureRoute, Guard, StoreAddressClose, StoreAppend, StoreWrite};

        let cancellation = CancellationToken::new();
        let database_id = writer.database_id();
        let fence = StoreWriterFence { epoch: 1, writer: Some([2; 16]) };
        let claim = [3; 16];
        let generation = writer.transact(Transact::claim_store_writer(database_id, fence, claim), &cancellation)
            .await.unwrap().basis.position();
        let request = |key, op| Transact {
            key: vec![key; 16], require: vec![], window: Window::default(),
            guards: vec![Guard::StoreWriterGeneration { database_id, fence, generation, claim }],
            ops: vec![op], otherwise: vec![], requires: vec![], custody_request_digest: None, request_memory: None,
        };
        let routes = [4, 7].map(|partition| ClosureRoute { partition: [partition; 16], world: [0; 16], relation: [5; 16] });
        let empty = StoreAppend { writes: vec![], bounds: vec![], derives: vec![], window: Window::default(), alternative: None };
        let writes = routes.iter().map(|route| StoreWrite {
            key: [&[0, 16][..], &route.partition, &[17, 1]].concat(), value: Some(vec![1]), key_stamp: None, value_stamp: None,
        }).collect();
        writer.transact(request(4, Op::Store(StoreAppend { writes, ..empty.clone() })), &cancellation).await.unwrap();
        let close = StoreAddressClose { family_token: [6; 32], source: routes[0], routes: routes.to_vec(), excluded_epochs: vec![],
            hold_window_micros: 120_000_000 };
        writer.transact(request(5, Op::StoreAddressCloses { append: empty, closes: vec![close] }), &cancellation)
            .await.unwrap();
        routes
    }

    async fn scanned(writer: &MultiServing, route: rtdb_tx::transact::ClosureRoute) -> bool {
        use rtdb_index_store::{Projection, closure_fence::SCAN_PROGRESS};

        let key = [SCAN_PROGRESS, &route.partition, &route.world, &route.relation].concat();
        let read = StoreRead { range: KeyRange { start: key.clone(), end: Some([&key[..], &[0]].concat()) },
            after: None, limit: 1, projection: Projection::Keys, filter: None, reverse: false };
        !writer.read_store(read, At::Latest, Timestamp(10), &CancellationToken::new()).await.unwrap().entries.is_empty()
    }

    async fn owes_closure(writer: &MultiServing) -> bool {
        writer.database.lock().await.erasure().obligations().await.unwrap().obligations.iter()
            .any(|obligation| obligation.reason == rtdb_store::directory::obligations::ObligationReason::Closure)
    }

    /// Runs the writer tick's scan until it answers that no step progressed.
    async fn scan_until_idle(writer: &MultiServing) -> usize {
        let mut steps = 0;
        while writer.writes.scan_store_closure().await.unwrap() {
            steps += 1;
            assert!(steps < 32, "a finite closure finishes");
        }
        steps
    }

    #[tokio::test]
    async fn an_idle_writer_finishes_a_store_closure_with_no_further_writes() {
        let cell = TestCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(1);
        cell.create(id).await;
        let writer = MultiServing::new(cell.writer(id, 1).await, Arc::clone(&cell.memory));
        let routes = close_two_routes(&writer).await;
        assert!(owes_closure(&writer).await);

        assert!(scan_until_idle(&writer).await > 0);
        for route in routes {
            assert!(scanned(&writer, route).await);
        }
        assert!(!owes_closure(&writer).await);
    }

    #[tokio::test]
    async fn a_parked_database_with_an_incomplete_store_closure_wakes_and_finishes_it() {
        let cell = TestCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(1);
        cell.create(id).await;
        let writer = MultiServing::new(cell.writer(id, 1).await, Arc::clone(&cell.memory));
        let routes = close_two_routes(&writer).await;

        let parked = writer.park().await.unwrap();
        let due: Vec<_> = parked.obligations.obligations.iter().map(|obligation| obligation.reason).collect();
        assert!(due.contains(&rtdb_store::directory::obligations::ObligationReason::Closure), "{due:?}");

        let woken = MultiServing::new(cell.writer(id, 2).await, Arc::clone(&cell.memory));
        assert!(owes_closure(&woken).await);
        assert!(scan_until_idle(&woken).await > 0);
        for route in routes {
            assert!(scanned(&woken, route).await);
        }
        assert!(!owes_closure(&woken).await);
    }

    #[tokio::test]
    async fn store_watch_and_read_delivery_are_fenced_by_multi_purge() {
        use rtdb_index_store::Projection;
        use rtdb_fold::store_writer::StoreWriterFence;
        use rtdb_tx::transact::{Guard, StoreAppend, StoreWrite};

        let cell = TestCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(1);
        cell.create(id).await;
        let memory = Arc::clone(&cell.memory);
        let writer = MultiServing::new(cell.writer(id, 1).await, Arc::clone(&memory));
        let follower = Arc::new(MultiServing::new(cell.reader(id).await, Arc::clone(&memory)));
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
        let database_id = floor.database_id();
        let fence = StoreWriterFence { epoch: 1, writer: Some([2; 16]) };
        let first_attempt = [3; 16];
        let first_claim = writer.transact(Transact::claim_store_writer(database_id, fence, first_attempt), &cancellation)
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

        assert!(!follower.orders_writes().await);
        let refusal = follower.publish_store_purge_floor(floor, floor.position(), 0, guards(), first_writer, reserve(), &cancellation)
            .await.unwrap_err();
        assert_eq!(refusal.code, "rtdb/no-writer");
        assert!(writer.orders_writes().await);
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
        let second_claim = writer.transact(Transact::claim_store_writer(database_id, fence, second_attempt), &cancellation)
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
            database_id, fence, generation: current_writer.generation, claim: current_writer.claim,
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
        cell.create(id).await;
        let mut writer = cell.writer(id, 1).await;
        let mut initial = write(1, "one", None);
        let Op::Put { rows, .. } = &mut initial.ops[0] else { panic!() };
        rows.push(Row {
            id: EntityId::Integer(2),
            cells: StructFields::from([("title".into(), Cell::Value(Value::Utf8("other".into())))]),
            ..rows[0].clone()
        });
        let first = writer.writes().transact(&initial).await.unwrap();
        let notes = || Reads::Tables(vec![TableRef::new("public", "notes")]);
        let original = cut::read(&writer.head(), writer.head().cut(), &notes()).await.unwrap();
        let follower = Arc::new(MultiServing::new(cell.reader(id).await, Arc::clone(&memory)));
        let reader = follower.assign_follower().await.unwrap();
        let second = writer.writes().transact(&write(2, "two", Some(Timestamp(20)))).await.unwrap();
        let cancellation = CancellationToken::new();
        let select = |at, progress| reader.query(QuerySource::new(at, notes()), Timestamp(10), progress, &cancellation);
        let read = || StoreRead {
            range: rtdb_index_store::KeyRange { start: Vec::new(), end: None },
            after: None, limit: 1, projection: rtdb_index_store::Projection::Keys,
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
        reader.check_retained_delivery(&cancellation).await.unwrap();
        let storage = Arc::clone(&buffers);
        let context = |snapshot, residency: Option<cut::HeadResidency<QueryHead>>| {
            let catalog = CatalogSnapshot::new("xtdb", std::collections::BTreeMap::from([("xtdb".into(), DatabaseSnapshot::new(vec![snapshot], Arc::clone(&storage), rtdb_index_reader::open_source))]), false).unwrap();
            let catalog = match residency {
                Some(residency) => catalog.with_statement_residency(Arc::new(residency)),
                None => catalog,
            };
            QueryContext::new(catalog, Arc::clone(&memory), first.system_time, "UTC", QueryOptions::default(), &cancellation)
                .unwrap().with_wire_cut(first.system_time, first.system_time.into()).unwrap()
        };
        let original = context(original, None);
        let unloaded = cut::read(&scope.head, scope.cut, &Reads::Tables(Vec::new())).await.unwrap();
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
        cell.create(id).await;
        let driver = MultiServing::new(cell.writer(id, 1).await, Arc::clone(&cell.memory));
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
                DatabaseSnapshot::new(vec![view.snapshot], buffers, rtdb_index_reader::open_source),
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
            closed.before.as_ref().unwrap()["title"],
            Value::Utf8("one".into())
        );
        assert_eq!(
            opened.after.as_ref().unwrap()["title"],
            Value::Utf8("two".into())
        );

    }

    #[tokio::test]
    async fn a_waiting_change_page_answers_when_the_next_write_applies() {
        let cell = TestCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(1);
        cell.create(id).await;
        let driver = Arc::new(MultiServing::new(cell.writer(id, 1).await, Arc::clone(&cell.memory)));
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
        use rtdb_tx::transact::{Declaration, Guard, REQUIREMENT_FAILED, Version};
        use rtdb_index_meta::Visibility;
        use rtdb_types::rtdb_v1::LabelScope;

        let cell = TestCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(1);
        cell.create(id).await;
        let driver = MultiServing::new(cell.writer(id, 1).await, Arc::clone(&cell.memory));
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
        assert_ne!(view.cut.basis.database_id(), raw.basis.database_id());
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

    #[tokio::test]
    async fn a_writer_reports_its_epoch_and_unflushed_bytes_and_a_reader_reports_that_it_follows() {
        let cell = TestCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(1);
        cell.create(id).await;
        let writer = MultiServing::new(cell.writer(id, 1).await, Arc::clone(&cell.memory));
        let AttachmentHealth::Writing { unflushed_bytes: before, .. } = writer.status() else { panic!("{:?}", writer.status()) };
        writer.transact(write(1, "one", None), &CancellationToken::new()).await.unwrap();
        let AttachmentHealth::Writing { writer_epoch, unflushed_bytes } = writer.status() else { panic!("{:?}", writer.status()) };
        assert_eq!(Some(writer_epoch), writer.local_writer_epoch().await);
        assert!(unflushed_bytes > before, "a write is unflushed until a cut covers it");
        let reader = MultiServing::new(cell.reader(id).await, Arc::clone(&cell.memory));
        assert_eq!(reader.status(), AttachmentHealth::Following);
        assert!(!reader.finish_block().await.unwrap(), "a follower has no flush to run");
    }

    #[tokio::test]
    async fn a_requested_block_flushes_a_writer_whose_policy_calls_for_a_cut() {
        let (_cell, clock, writer) = clocked_writer().await;
        writer.transact(write(1, "one", None), &CancellationToken::new()).await.unwrap();
        let AttachmentHealth::Writing { unflushed_bytes: before, .. } = writer.status() else { panic!("{:?}", writer.status()) };
        clock.fetch_add(61_000_000, Ordering::Relaxed);
        assert!(writer.finish_block().await.unwrap(), "a write past the flush age is cut");
        let AttachmentHealth::Writing { unflushed_bytes, .. } = writer.status() else { panic!("{:?}", writer.status()) };
        assert!(unflushed_bytes < before, "the cut absorbs the write");
    }

    async fn clocked_writer() -> (TestCell, Arc<AtomicI64>, MultiServing) {
        let clock = Arc::new(AtomicI64::new(10));
        let cell = TestCell::new({
            let clock = Arc::clone(&clock);
            Arc::new(move || Timestamp(clock.load(Ordering::Relaxed)))
        });
        let id = Uuid::from_u128(1);
        cell.create(id).await;
        let writer = MultiServing::new(cell.writer(id, 1).await, Arc::clone(&cell.memory));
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
        writer.database().lock().await.forks().retained_root(None).await.unwrap();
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
        writer.database().lock().await.forks().retained_root(None).await.unwrap();
        let six_days = i64::try_from(Duration::from_secs(6 * 24 * 60 * 60).as_micros()).unwrap();
        clock.store(first.system_time.0 + six_days, Ordering::Relaxed);
        writer.transact(write(2, "two", None), &cancellation).await.unwrap();
        writer.database().lock().await.forks().retained_root(None).await.unwrap();
        assert!(writer.database().lock().await.history_floor() <= first.system_time);

        for at in [At::Exactly(first.basis), At::AsOf(first.system_time)] {
            let view = writer.query(notes_at(at), false, now(), &cancellation).await.unwrap();
            assert_eq!(titles(view, &cell).await, vec![Value::Utf8("one".into())]);
        }
    }

    #[tokio::test]
    async fn a_later_page_below_a_raised_history_floor_is_refused_as_a_fresh_read_is() {
        let (_cell, clock, writer) = clocked_writer().await;
        let now = || Timestamp(clock.load(Ordering::Relaxed));
        let cancellation = CancellationToken::new();
        let first = writer.transact(write(1, "one", None), &cancellation).await.unwrap();

        let opened = writer.query(notes_at(At::Exactly(first.basis)), false, now(), &cancellation).await.unwrap();
        let page = rtdb_keys::storage::crypt::tokens::PageToken { basis: opened.cut.basis, clock: first.system_time, offset: 1, request: [7; 32] };
        clock.store(20, Ordering::Relaxed);
        writer.transact(write(2, "two", None), &cancellation).await.unwrap();
        writer.database().lock().await.set_history_window(Duration::from_micros(5)).await.unwrap();
        writer.database().lock().await.forks().retained_root(None).await.unwrap();
        assert!(writer.database().lock().await.history_floor() > first.system_time);

        let reads = || Reads::Tables(vec![TableRef::new("public", "notes")]);
        for source in [QuerySource::continuing(&page, reads()), QuerySource::new(At::Exactly(page.basis), reads())] {
            let refused = writer.query(source, false, now(), &cancellation).await.err().unwrap();
            assert_eq!(refused.code, "rtdb/history-window");
        }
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
    async fn both_heads(writer: &MultiServing, at: At) -> [Arc<HeadState>; 2] {
        let mirrored = writer.mirrored_head(at).await.unwrap().expect("a quiet writer's mirror covers the basis");
        [Arc::new(mirrored), writer.coalesced_head().await.unwrap()]
    }

    #[tokio::test]
    async fn a_quiet_writer_serves_exact_and_at_least_reads_from_its_mirrored_head_and_nothing_else() {
        let (_cell, _clock, writer) = clocked_writer().await;
        let cancellation = CancellationToken::new();
        let first = writer.transact(write(1, "one", None), &cancellation).await.unwrap();
        let ahead = Basis::new(first.basis.database_id(), first.basis.position() + 1);
        for at in [At::Latest, At::Linearizable, At::AsOf(first.system_time), At::Exactly(ahead), At::AtLeast(ahead)] {
            assert!(writer.mirrored_head(at).await.unwrap().is_none(), "{at:?}");
        }
        let [mirrored, confirmed] = both_heads(&writer, At::AtLeast(first.basis)).await;
        assert_eq!(mirrored.cut(), confirmed.cut());
    }

    #[tokio::test]
    async fn both_heads_refuse_a_cut_below_the_history_floor_and_serve_one_above_it() {
        let (cell, clock, writer) = clocked_writer().await;
        let cancellation = CancellationToken::new();
        let first = writer.transact(write(1, "one", None), &cancellation).await.unwrap();
        clock.store(20, Ordering::Relaxed);
        let second = writer.transact(write(2, "two", None), &cancellation).await.unwrap();
        writer.database().lock().await.set_history_window(Duration::from_micros(5)).await.unwrap();
        writer.database().lock().await.forks().retained_root(None).await.unwrap();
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
        single(key, Op::Erase { table: TableRef::new("public", "notes"), ids: vec![EntityId::Integer(id)], permit_digest: None })
    }

    fn no_workers(cell: &TestCell) -> JobDispatcher {
        let tls = rustls::ClientConfig::builder_with_provider(Arc::new(rustls::crypto::aws_lc_rs::default_provider()))
            .with_safe_default_protocol_versions().unwrap().with_root_certificates(rustls::RootCertStore::empty()).with_no_client_auth();
        JobDispatcher::new(cell.storage().clone(), Arc::new(NoWorkers), Arc::new(tls))
    }

    async fn notes_tainted(writer: &MultiServing) -> bool {
        let reply = writer.coalesced_head().await.unwrap();
        reply.catalog.tries(&TableRef::new("public", "notes")).await.unwrap().tainted().any(|tainted| tainted)
    }

    async fn notes_revoked(writer: &MultiServing) -> bool {
        let reply = writer.coalesced_head().await.unwrap();
        reply.catalog.tries(&TableRef::new("public", "notes")).await.unwrap().revoked().contains(&true)
    }

    /// Runs, in this process, every compaction the writer's newest root offers, which includes the erasure rewrite.
    async fn rewrite_erasures(cell: &TestCell, id: Uuid, writer: &MultiServing) {
        let dispatcher = no_workers(cell);
        let mut database = writer.database().lock().await;
        database.forks().retained_root(None).await.unwrap();
        let root = database.flush_read().job_root().unwrap();
        for request in cell.storage().compaction_requests(id, root).await.unwrap() {
            if let Some(reply @ rtdb_maintenance::jobs::JobReply::Built(_)) = dispatcher.dispatch(request.clone()).await.unwrap() {
                database.flush_writer().accept_job(&request, reply).await.unwrap();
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
        writer.database().lock().await.forks().retained_root(None).await.unwrap();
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
    async fn a_read_before_an_erase_reads_the_row_absent_before_its_rewrite() {
        let (cell, _, writer, written, _) = erased_in_a_flushed_file().await;
        for reply in both_heads(&writer, At::Exactly(written)).await {
            let view = writer.open_view(reply, &notes_at(At::Exactly(written)), false).await.unwrap();
            assert_eq!(titles(view, &cell).await, Vec::<Value>::new());
        }
        assert!(notes_tainted(&writer).await, "the rewrite has not run");
    }

    #[tokio::test]
    async fn a_read_before_an_erase_its_masks_do_not_hold_is_refused_while_a_file_holds_the_row() {
        let (_cell, _, writer, written, _) = erased_in_a_flushed_file().await;
        let head = writer.coalesced_head().await.unwrap();
        let reads = cut::Reads::Tables(vec![TableRef::new("public", "notes")]);
        let below = cut::exact(&head, &writer.storage, written).await.unwrap();
        cut::require_erasures_masked(&head, below, &reads).await.unwrap();
        let unread = head.with_lineage_erasures(rtdb_fold::erase_mask::LineageErasures::none());
        assert_eq!(cut::require_erasures_masked(&unread, below, &reads).await.unwrap_err().code, "rtdb/erasure-pending");
        cut::require_erasures_masked(&unread, unread.cut(), &reads).await.unwrap();
    }

    /// Keeper witnesses signing `[lower, lower + 1]`, with `lower` moved by the test.
    struct MovingWitnesses(Arc<AtomicI64>);

    #[async_trait]
    impl rtdb_log::WitnessSource for MovingWitnesses {
        async fn time_witness(&self, challenge: [u8; 32]) -> Result<rtdb_log::SignedTime> {
            let lower = Timestamp(self.0.load(Ordering::Relaxed));
            Ok(rtdb_log::SignedTime { challenge, lower, upper: Timestamp(lower.0 + 1) })
        }
    }

    #[tokio::test]
    async fn a_stream_crossing_an_erases_in_flight_deadline_is_refused_and_then_re_bases() {
        let witnessed = Arc::new(AtomicI64::new(0));
        let cell = TestCell::over(
            Arc::new(rtdb_testkit::memory_store::MemoryStore::default()), Arc::new(|| Timestamp(10)), Arc::new(MovingWitnesses(Arc::clone(&witnessed))),
        );
        let id = Uuid::from_u128(1);
        cell.create(id).await;
        let writer = MultiServing::new(cell.writer(id, 1).await, Arc::clone(&cell.memory));
        let cancellation = CancellationToken::new();
        writer.transact(note(1, 1, "erased"), &cancellation).await.unwrap();
        let streaming = writer.query(latest(), false, Timestamp(10), &cancellation).await.unwrap();
        let basis = InflightBasis::of(&streaming.snapshot);
        writer.check_erased_since(&basis, &cancellation).await.unwrap();

        let t_e = writer.transact(erase_note(2, 1), &cancellation).await.unwrap().system_time;
        let deadline = rtdb_index_meta::erase_inflight::EraseInflight::DEFAULT.deadline(t_e);
        witnessed.store(deadline.0, Ordering::Relaxed);
        writer.check_erased_since(&basis, &cancellation).await.expect("a read finishing within the deadline is served");
        witnessed.store(deadline.0 + 1, Ordering::Relaxed);
        let refused = writer.check_erased_since(&basis, &cancellation).await.unwrap_err();
        assert_eq!((refused.code.as_str(), refused.category), (ERASED_SINCE_BASIS, AnomalyCategory::Busy));

        let rebased = writer.query(latest(), false, Timestamp(10), &cancellation).await.unwrap();
        writer.check_erased_since(&InflightBasis::of(&rebased.snapshot), &cancellation).await
            .expect("a stream re-based past the erase holds it");
        assert_eq!(titles(rebased, &cell).await, Vec::<Value>::new());
    }

    #[tokio::test]
    async fn a_read_of_a_transactions_own_writes_is_held_to_the_in_flight_bound_of_the_snapshot_it_opened_at() {
        let witnessed = Arc::new(AtomicI64::new(0));
        let cell = TestCell::over(
            Arc::new(rtdb_testkit::memory_store::MemoryStore::default()), Arc::new(|| Timestamp(10)), Arc::new(MovingWitnesses(Arc::clone(&witnessed))),
        );
        let id = Uuid::from_u128(1);
        cell.create(id).await;
        let writer = MultiServing::new(cell.writer(id, 1).await, Arc::clone(&cell.memory));
        let cancellation = CancellationToken::new();
        writer.transact(note(1, 1, "erased"), &cancellation).await.unwrap();
        let opened = writer.query(linearizable(), false, Timestamp(10), &cancellation).await.unwrap().snapshot;
        let predecessor = opened.snapshot().tx_basis().unwrap();
        let own = rtdb_types::TransactionKey { tx_id: rtdb_types::TxId(predecessor.tx_id.0 + 1), system_time: Timestamp(predecessor.system_time.0 + 1) };
        let buffer = rtdb_index_live::TransactionBuffer::new(opened.snapshot().clone(), own, Arc::clone(&cell.memory)).unwrap();
        let basis = InflightBasis::of(&rtdb_index::read::with_own_writes(&opened, &buffer).unwrap());

        let t_e = writer.transact(erase_note(2, 1), &cancellation).await.unwrap().system_time;
        let deadline = rtdb_index_meta::erase_inflight::EraseInflight::DEFAULT.deadline(t_e);
        witnessed.store(deadline.0, Ordering::Relaxed);
        writer.check_erased_since(&basis, &cancellation).await.expect("a transaction read delivered within the deadline is served");
        witnessed.store(deadline.0 + 1, Ordering::Relaxed);
        let refused = writer.check_erased_since(&basis, &cancellation).await.unwrap_err();
        assert_eq!((refused.code.as_str(), refused.category), (ERASED_SINCE_BASIS, AnomalyCategory::Busy));
    }

    #[tokio::test]
    async fn an_erase_is_held_to_the_in_flight_bound_it_recorded_after_the_cell_raises_it() {
        use rtdb_index_meta::{erase_inflight::ERASE_REWRITE_BOUND, erase_inflight::EraseInflight};
        let witnessed = Arc::new(AtomicI64::new(0));
        let cell = TestCell::over(
            Arc::new(rtdb_testkit::memory_store::MemoryStore::default()), Arc::new(|| Timestamp(10)), Arc::new(MovingWitnesses(Arc::clone(&witnessed))),
        );
        let id = Uuid::from_u128(1);
        cell.create(id).await;
        let writer = MultiServing::new(cell.writer(id, 1).await, Arc::clone(&cell.memory));
        let cancellation = CancellationToken::new();
        writer.transact(note(1, 1, "erased"), &cancellation).await.unwrap();
        let streaming = writer.query(latest(), false, Timestamp(10), &cancellation).await.unwrap();
        let basis = InflightBasis::of(&streaming.snapshot);
        let t_e = writer.transact(erase_note(2, 1), &cancellation).await.unwrap().system_time;

        let raised = cell.with_erase_inflight(EraseInflight::new(EraseInflight::MAX, ERASE_REWRITE_BOUND).unwrap());
        let failed_over = MultiServing::new(raised.writer(id, 2).await, Arc::clone(&cell.memory));
        let recorded = EraseInflight::DEFAULT.deadline(t_e);
        witnessed.store(recorded.0, Ordering::Relaxed);
        failed_over.check_erased_since(&basis, &cancellation).await.expect("work within the recorded bound is served");
        witnessed.store(recorded.0 + 1, Ordering::Relaxed);
        let refused = failed_over.check_erased_since(&basis, &cancellation).await.unwrap_err();
        assert_eq!((refused.code.as_str(), refused.category), (ERASED_SINCE_BASIS, AnomalyCategory::Busy),
            "a later raise of the cell's bound does not extend an erase recorded before it");
    }

    /// Every title a change page over all of `driver`'s history shows, in its before and after images.
    async fn imaged_titles(driver: &MultiServing) -> Result<Vec<Value>> {
        let request = Changes {
            tables: BTreeSet::new(), after: None, until: None, order: ChangeOrder::Ascending,
            images: ChangeImages::Both, limit: 64, wait: Duration::ZERO,
        };
        let page = driver.changes(request, &CancellationToken::new()).await?;
        Ok(page.groups.iter().flat_map(|group| &group.rows)
            .flat_map(|row| row.before.iter().chain(&row.after))
            .filter_map(|image| image.get("title").cloned())
            .collect())
    }

    #[tokio::test]
    async fn a_change_page_shows_no_image_of_an_erased_row() {
        let (_cell, _clock, writer) = clocked_writer().await;
        let cancellation = CancellationToken::new();
        writer.transact(note(1, 1, "pii"), &cancellation).await.unwrap();
        writer.transact(note(2, 2, "kept"), &cancellation).await.unwrap();
        writer.transact(erase_note(3, 1), &cancellation).await.unwrap();
        assert_eq!(imaged_titles(&writer).await.unwrap(), vec![Value::Utf8("kept".into())]);
    }

    #[tokio::test]
    async fn a_change_page_from_before_an_erase_shows_no_image_of_the_row_before_its_rewrite() {
        let (_cell, _, writer, _, _) = erased_in_a_flushed_file().await;
        assert_eq!(imaged_titles(&writer).await.unwrap(), vec![Value::Utf8("kept".into())]);
        assert!(notes_tainted(&writer).await, "the rewrite has not run");
    }

    #[tokio::test]
    async fn a_fork_childs_read_from_before_its_parents_erase_reads_the_row_absent() {
        let (cell, clock, parent) = clocked_writer().await;
        let (parent_id, child_id) = (Uuid::from_u128(1), Uuid::from_u128(2));
        let cancellation = CancellationToken::new();
        let shared = parent.transact(note(1, 1, "pii"), &cancellation).await.unwrap().basis;
        parent.transact(note(2, 2, "kept"), &cancellation).await.unwrap();
        let mut parent = parent.database().lock().await;
        let (at, root) = parent.forks().retained_root(None).await.unwrap();
        parent.forks().fork(rtdb_types::lineage::LineageDbId(child_id), at).await.unwrap();
        cell.logs().bear_fork(child_id, parent_id, at, root, rtdb_index::placed_roots::ForkCut::Head, rtdb_index_meta::DEFAULT_HISTORY_WINDOW).await.unwrap();
        let child = MultiServing::new(cell.writer(child_id, 1).await, Arc::clone(&cell.memory));
        clock.store(20, Ordering::Relaxed);
        let own = child.transact(note(3, 3, "own"), &cancellation).await.unwrap().basis;

        clock.store(30, Ordering::Relaxed);
        parent.writes().transact(&erase_note(4, 1)).await.unwrap();
        cell.past_lease();
        child.transact(note(5, 4, "later"), &cancellation).await.unwrap();
        child.coalesced_head().await.unwrap();
        for reply in both_heads(&child, At::Exactly(own)).await {
            let view = child.open_view(reply, &notes_at(At::Exactly(own)), false).await.unwrap();
            let mut read = titles(view, &cell).await;
            read.sort_by_key(|title| format!("{title:?}"));
            assert_eq!(read, vec![Value::Utf8("kept".into()), Value::Utf8("own".into())]);
        }
        let before_fork = Basis::new(own.database_id(), shared.position());
        for reply in both_heads(&child, At::Exactly(before_fork)).await {
            let view = child.open_view(reply, &notes_at(At::Exactly(before_fork)), false).await.unwrap();
            assert_eq!(titles(view, &cell).await, Vec::<Value>::new(), "the parent's row, as of the write that put it");
        }
        let imaged = imaged_titles(&child).await.unwrap();
        assert!(!imaged.contains(&Value::Utf8("pii".into())), "{imaged:?}");
    }

    #[tokio::test]
    async fn a_fork_child_reads_its_row_of_a_group_its_parent_revoked_after_the_fork_as_absent_with_or_without_opening_it() {
        let cell = TestCell::new(Arc::new(|| Timestamp(10)));
        let (parent_id, child_id) = (Uuid::from_u128(1), Uuid::from_u128(2));
        cell.create(parent_id).await;
        let parent = MultiServing::new(cell.writer(parent_id, 1).await.with_row_custody().unwrap(), Arc::clone(&cell.memory));
        let cancellation = CancellationToken::new();
        let group = [5; 16];
        parent.database().lock().await.token_authority().custody_vault().create(group).await.unwrap();
        parent.transact(single(1, Op::CreateCustodyGroup { group }), &cancellation).await.unwrap();
        parent.transact(note(2, 2, "kept"), &cancellation).await.unwrap();
        let mut parent = parent.database().lock().await;
        let (at, root) = parent.forks().retained_root(None).await.unwrap();
        parent.forks().fork(rtdb_types::lineage::LineageDbId(child_id), at).await.unwrap();
        cell.logs().bear_fork(child_id, parent_id, at, root, rtdb_index::placed_roots::ForkCut::Head, rtdb_index_meta::DEFAULT_HISTORY_WINDOW).await.unwrap();
        let child = MultiServing::new(cell.writer(child_id, 1).await.with_row_custody().unwrap(), Arc::clone(&cell.memory));
        let mut protected = note(3, 1, "revoked");
        let Op::Put { rows, .. } = &mut protected.ops[0] else { unreachable!() };
        rows[0].custody_group = Some(group);
        rows[0].protected_columns = vec!["secret".into()];
        rows[0].cells.insert("secret".into(), Cell::Value(Value::Utf8("sealed".into())));
        child.transact(protected, &cancellation).await.unwrap();

        let inventory_sha256 = parent.head().meta.custody_inventory(group).unwrap().sha256;
        parent.writes().transact(&single(4, Op::RevokeCustodyGroup { group, inventory_sha256 })).await.unwrap();
        cell.past_lease();
        let view = child.query(latest(), false, Timestamp(10), &cancellation).await.unwrap();
        let installed = view.custody_scan.clone().expect("the child holds custody groups");
        let mut read = titles(view, &cell).await;
        read.sort_by_key(|title| format!("{title:?}"));
        assert_eq!(read, vec![Value::Utf8("kept".into())], "without an opener");

        let view = child.query(latest(), false, Timestamp(10), &cancellation).await.unwrap();
        let catalog = CatalogSnapshot::new("xtdb", std::collections::BTreeMap::from([("xtdb".into(), DatabaseSnapshot::new(vec![view.snapshot], Arc::clone(&cell.buffers), rtdb_index_reader::open_source))]), false).unwrap();
        let prepared = rtdb_sql::prepare_in("SELECT title FROM notes", &catalog, &Default::default(), &cell.memory).unwrap();
        let context = QueryContext::new(catalog, Arc::clone(&cell.memory), view.cut.system_time, "UTC", QueryOptions::default(), &cancellation).unwrap();
        let context = installed.install("xtdb", context).unwrap();
        let mut rows = PreparedQuery::from_prepared(prepared, &cell.memory).unwrap().execute(context, Vec::new()).await.unwrap();
        let mut opened = 0;
        while let Some(result) = rows.next_batch().await.unwrap() { opened += result.batch().num_rows(); }
        assert_eq!(opened, 1, "through the opener, the revoked row is dropped rather than refused");
    }

    #[tokio::test]
    async fn a_fork_childs_mirror_reads_its_row_of_a_group_its_parent_revoked_after_the_mirror_as_absent() {
        let cell = TestCell::new(Arc::new(|| Timestamp(10)));
        let (parent_id, child_id) = (Uuid::from_u128(1), Uuid::from_u128(2));
        cell.create(parent_id).await;
        let parent = MultiServing::new(cell.writer(parent_id, 1).await.with_row_custody().unwrap(), Arc::clone(&cell.memory));
        let cancellation = CancellationToken::new();
        let group = [5; 16];
        parent.database().lock().await.token_authority().custody_vault().create(group).await.unwrap();
        parent.transact(single(1, Op::CreateCustodyGroup { group }), &cancellation).await.unwrap();
        parent.transact(note(2, 2, "kept"), &cancellation).await.unwrap();
        let mut parent = parent.database().lock().await;
        let (at, root) = parent.forks().retained_root(None).await.unwrap();
        parent.forks().fork(rtdb_types::lineage::LineageDbId(child_id), at).await.unwrap();
        cell.logs().bear_fork(child_id, parent_id, at, root, rtdb_index::placed_roots::ForkCut::Head, rtdb_index_meta::DEFAULT_HISTORY_WINDOW).await.unwrap();
        let child = MultiServing::new(cell.writer(child_id, 1).await.with_row_custody().unwrap(), Arc::clone(&cell.memory));
        let mut protected = note(3, 1, "revoked");
        let Op::Put { rows, .. } = &mut protected.ops[0] else { unreachable!() };
        rows[0].custody_group = Some(group);
        rows[0].protected_columns = vec!["secret".into()];
        rows[0].cells.insert("secret".into(), Cell::Value(Value::Utf8("sealed".into())));
        let written = child.transact(protected, &cancellation).await.unwrap().basis;
        let mirrored = child.mirrored_head(At::Exactly(written)).await.unwrap().expect("a quiet writer's mirror covers the basis");
        let view = child.open_view(Arc::new(mirrored), &notes_at(At::Exactly(written)), false).await.unwrap();
        assert!(titles(view, &cell).await.contains(&Value::Utf8("revoked".into())));

        let inventory_sha256 = parent.head().meta.custody_inventory(group).unwrap().sha256;
        parent.writes().transact(&single(4, Op::RevokeCustodyGroup { group, inventory_sha256 })).await.unwrap();
        cell.past_lease();
        assert!(child.mirrored_head(At::Exactly(written)).await.unwrap().is_none(), "the parent's revocation counts as masking past the mirror");
        let view = child.query(notes_at(At::Exactly(written)), false, Timestamp(10), &cancellation).await.unwrap();
        assert_eq!(titles(view, &cell).await, vec![Value::Utf8("kept".into())]);
    }

    #[tokio::test]
    async fn a_fork_child_reads_a_row_of_a_group_its_parent_revoked_before_the_fork_as_absent_without_opening_it() {
        let cell = TestCell::new(Arc::new(|| Timestamp(10)));
        let (parent_id, child_id) = (Uuid::from_u128(1), Uuid::from_u128(2));
        cell.create(parent_id).await;
        let parent = MultiServing::new(cell.writer(parent_id, 1).await.with_row_custody().unwrap(), Arc::clone(&cell.memory));
        let cancellation = CancellationToken::new();
        let group = [5; 16];
        parent.database().lock().await.token_authority().custody_vault().create(group).await.unwrap();
        parent.transact(single(1, Op::CreateCustodyGroup { group }), &cancellation).await.unwrap();
        let mut protected = note(2, 1, "revoked");
        let Op::Put { rows, .. } = &mut protected.ops[0] else { unreachable!() };
        rows[0].custody_group = Some(group);
        rows[0].protected_columns = vec!["secret".into()];
        rows[0].cells.insert("secret".into(), Cell::Value(Value::Utf8("sealed".into())));
        parent.transact(protected, &cancellation).await.unwrap();
        parent.transact(note(3, 2, "kept"), &cancellation).await.unwrap();
        let mut parent = parent.database().lock().await;
        let inventory_sha256 = parent.head().meta.custody_inventory(group).unwrap().sha256;
        parent.writes().transact(&single(4, Op::RevokeCustodyGroup { group, inventory_sha256 })).await.unwrap();
        let (at, root) = parent.forks().retained_root(None).await.unwrap();
        parent.forks().fork(rtdb_types::lineage::LineageDbId(child_id), at).await.unwrap();
        cell.logs().bear_fork(child_id, parent_id, at, root, rtdb_index::placed_roots::ForkCut::Head, rtdb_index_meta::DEFAULT_HISTORY_WINDOW).await.unwrap();
        let child = MultiServing::new(cell.writer(child_id, 1).await.with_row_custody().unwrap(), Arc::clone(&cell.memory));
        let own = child.transact(note(5, 3, "own"), &cancellation).await.unwrap().basis;

        for reply in both_heads(&child, At::Exactly(own)).await {
            let view = child.open_view(reply, &notes_at(At::Exactly(own)), false).await.unwrap();
            let mut read = titles(view, &cell).await;
            read.sort_by_key(|title| format!("{title:?}"));
            assert_eq!(read, vec![Value::Utf8("kept".into()), Value::Utf8("own".into())]);
        }
    }

    #[tokio::test]
    async fn a_read_below_a_revocation_its_files_are_not_yet_rewritten_for_is_served_with_the_row_absent() {
        let cell = TestCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(1);
        cell.create(id).await;
        let writer = MultiServing::new(cell.writer(id, 1).await.with_row_custody().unwrap(), Arc::clone(&cell.memory));
        let cancellation = CancellationToken::new();
        let group = [5; 16];
        writer.database().lock().await.token_authority().custody_vault().create(group).await.unwrap();
        writer.transact(single(1, Op::CreateCustodyGroup { group }), &cancellation).await.unwrap();
        let mut protected = note(2, 1, "revoked");
        let Op::Put { rows, .. } = &mut protected.ops[0] else { unreachable!() };
        rows[0].custody_group = Some(group);
        rows[0].protected_columns = vec!["secret".into()];
        rows[0].cells.insert("secret".into(), Cell::Value(Value::Utf8("sealed".into())));
        let written = writer.transact(protected, &cancellation).await.unwrap().basis;
        writer.database().lock().await.forks().retained_root(None).await.unwrap();
        let mut database = writer.database().lock().await;
        let inventory_sha256 = database.head().meta.custody_inventory(group).unwrap().sha256;
        database.writes().transact(&single(3, Op::RevokeCustodyGroup { group, inventory_sha256 })).await.unwrap();
        drop(database);
        assert!(notes_revoked(&writer).await, "the revocation tainted the flushed file holding the row");

        let view = writer.query(notes_at(At::Exactly(written)), false, Timestamp(10), &cancellation).await.unwrap();
        assert_eq!(titles(view, &cell).await, Vec::<Value>::new());
    }

    #[tokio::test]
    async fn a_fork_childs_change_page_shows_no_image_of_a_row_its_parent_erased_after_the_fork() {
        let (cell, clock, parent) = clocked_writer().await;
        let (parent_id, child_id) = (Uuid::from_u128(1), Uuid::from_u128(2));
        let cancellation = CancellationToken::new();
        parent.transact(note(1, 2, "kept"), &cancellation).await.unwrap();
        let mut parent = parent.database().lock().await;
        let (at, root) = parent.forks().retained_root(None).await.unwrap();
        parent.forks().fork(rtdb_types::lineage::LineageDbId(child_id), at).await.unwrap();
        cell.logs().bear_fork(child_id, parent_id, at, root, rtdb_index::placed_roots::ForkCut::Head, rtdb_index_meta::DEFAULT_HISTORY_WINDOW).await.unwrap();
        let child = MultiServing::new(cell.writer(child_id, 1).await, Arc::clone(&cell.memory));
        clock.store(20, Ordering::Relaxed);
        child.transact(note(2, 1, "pii"), &cancellation).await.unwrap();
        let pii = Value::Utf8("pii".into());
        assert!(imaged_titles(&child).await.unwrap().contains(&pii), "the child's own row before the erase");

        clock.store(30, Ordering::Relaxed);
        parent.writes().transact(&erase_note(3, 1)).await.unwrap();
        cell.past_lease();
        let titles = imaged_titles(&child).await.unwrap();
        assert!(!titles.contains(&pii), "{titles:?}");
    }

    #[tokio::test]
    async fn a_fork_childs_mirror_reads_a_row_its_parent_erased_after_the_fork_as_absent() {
        let (cell, clock, parent) = clocked_writer().await;
        let (parent_id, child_id) = (Uuid::from_u128(1), Uuid::from_u128(2));
        let cancellation = CancellationToken::new();
        parent.transact(note(1, 2, "kept"), &cancellation).await.unwrap();
        let mut parent = parent.database().lock().await;
        let (at, root) = parent.forks().retained_root(None).await.unwrap();
        parent.forks().fork(rtdb_types::lineage::LineageDbId(child_id), at).await.unwrap();
        cell.logs().bear_fork(child_id, parent_id, at, root, rtdb_index::placed_roots::ForkCut::Head, rtdb_index_meta::DEFAULT_HISTORY_WINDOW).await.unwrap();
        let child = MultiServing::new(cell.writer(child_id, 1).await, Arc::clone(&cell.memory));
        clock.store(20, Ordering::Relaxed);
        let written = child.transact(note(2, 1, "pii"), &cancellation).await.unwrap().basis;
        let mirrored = child.mirrored_head(At::Exactly(written)).await.unwrap().expect("a quiet writer's mirror covers the basis");
        let view = child.open_view(Arc::new(mirrored), &notes_at(At::Exactly(written)), false).await.unwrap();
        assert!(titles(view, &cell).await.contains(&Value::Utf8("pii".into())));

        clock.store(30, Ordering::Relaxed);
        parent.writes().transact(&erase_note(3, 1)).await.unwrap();
        cell.past_lease();
        assert!(child.mirrored_head(At::Exactly(written)).await.unwrap().is_none(), "the parent's erase counts as masking past the mirror");
        let view = child.query(notes_at(At::Exactly(written)), false, Timestamp(30), &cancellation).await.unwrap();
        assert!(!titles(view, &cell).await.contains(&Value::Utf8("pii".into())));
        let mirrored = child.mirrored_head(At::Exactly(written)).await.unwrap().expect("the confirmed read refreshed the mirror's ledgers");
        let view = child.open_view(Arc::new(mirrored), &notes_at(At::Exactly(written)), false).await.unwrap();
        assert!(!titles(view, &cell).await.contains(&Value::Utf8("pii".into())));
    }

    /// A parent and its fork child, whose leases on the parent's masking mark start half a key lease after its leases on
    /// the keys of the rows it inherits: the child reads the rows, then re-reads the parent's mark afresh with a flush.
    async fn a_child_whose_key_leases_end_before_its_mark_lease(custody: bool)
        -> (TestCell, MultiServing, MultiServing) {
        use rtdb_keys::keyrings::L_KEY;
        let cell = TestCell::new(Arc::new(|| Timestamp(10)));
        let (parent_id, child_id) = (Uuid::from_u128(1), Uuid::from_u128(2));
        cell.create(parent_id).await;
        let parent = cell.writer(parent_id, 1).await;
        let parent = MultiServing::new(if custody { parent.with_row_custody().unwrap() } else { parent }, Arc::clone(&cell.memory));
        let cancellation = CancellationToken::new();
        let group = [5; 16];
        if custody {
            parent.database().lock().await.token_authority().custody_vault().create(group).await.unwrap();
            parent.transact(single(1, Op::CreateCustodyGroup { group }), &cancellation).await.unwrap();
        } else {
            parent.transact(note(1, 1, "pii"), &cancellation).await.unwrap();
        }
        parent.transact(note(2, 2, "kept"), &cancellation).await.unwrap();
        let (at, root) = parent.database().lock().await.forks().retained_root(None).await.unwrap();
        parent.database().lock().await.forks().fork(rtdb_types::lineage::LineageDbId(child_id), at).await.unwrap();
        cell.logs().bear_fork(child_id, parent_id, at, root, rtdb_index::placed_roots::ForkCut::Head, rtdb_index_meta::DEFAULT_HISTORY_WINDOW).await.unwrap();
        let child = cell.writer(child_id, 1).await;
        let child = MultiServing::new(if custody { child.with_row_custody().unwrap() } else { child }, Arc::clone(&cell.memory));
        if custody {
            let mut protected = note(3, 1, "revoked");
            let Op::Put { rows, .. } = &mut protected.ops[0] else { unreachable!() };
            rows[0].custody_group = Some(group);
            rows[0].protected_columns = vec!["secret".into()];
            rows[0].cells.insert("secret".into(), Cell::Value(Value::Utf8("sealed".into())));
            child.transact(protected, &cancellation).await.unwrap();
        }
        child.transact(note(4, 3, "own"), &cancellation).await.unwrap();
        let view = child.query(latest(), false, Timestamp(10), &cancellation).await.unwrap();
        assert_eq!(opened_titles(view, &cell).await.unwrap().len(), 3, "the child leases the keys of every row it reads");
        cell.advance_lease(L_KEY / 2);
        child.database().lock().await.forks().retained_root(None).await.unwrap();
        (cell, parent, child)
    }

    /// The titles `view` reads through a buffer pool of its own, opening its sealed rows.
    async fn opened_titles(view: QueryView, cell: &TestCell) -> Result<Vec<Value>> {
        let installed = view.custody_scan.clone();
        let catalog = CatalogSnapshot::new("xtdb", std::collections::BTreeMap::from([("xtdb".into(), DatabaseSnapshot::new(vec![view.snapshot], cell.storage().unshared_buffers(1 << 20), rtdb_index_reader::open_source))]), false)?;
        let prepared = rtdb_sql::prepare_in("SELECT title FROM notes", &catalog, &Default::default(), &cell.memory)?;
        let context = QueryContext::new(catalog, Arc::clone(&cell.memory), view.cut.system_time, "UTC", QueryOptions::default(), &CancellationToken::new())?;
        let context = match installed { Some(scan) => scan.install("xtdb", context)?, None => context };
        let mut rows = PreparedQuery::from_prepared(prepared, &cell.memory)?.execute(context, Vec::new()).await?;
        let mut values = Vec::new();
        while let Some(result) = rows.next_batch().await? {
            let batch = result.batch();
            for index in 0..batch.num_rows() {
                values.push(rtdb_columnar::read_value(batch.schema().field(0), batch.column(0).as_ref(), index)?);
            }
        }
        values.sort_by_key(|title| format!("{title:?}"));
        Ok(values)
    }

    #[tokio::test]
    async fn a_child_whose_key_lease_ends_before_its_mark_lease_reads_a_row_its_parent_erased_and_punctured_as_absent() {
        use rtdb_keys::keyrings::L_KEY;
        let (cell, parent, child) = a_child_whose_key_leases_end_before_its_mark_lease(false).await;
        let cancellation = CancellationToken::new();
        parent.transact(erase_note(5, 1), &cancellation).await.unwrap();
        let outcome = cell.collector().run_erasures(Uuid::from_u128(1)).await.unwrap().into_values().next().unwrap();
        assert!(outcome.punctured > 0, "the erase punctured the file the child inherits: {outcome:?}");
        cell.advance_lease(L_KEY / 2);
        let view = child.query(latest(), false, Timestamp(10), &cancellation).await.unwrap();
        assert_eq!(opened_titles(view, &cell).await.unwrap(), vec![Value::Utf8("kept".into()), Value::Utf8("own".into())]);
    }

    #[tokio::test]
    async fn a_child_whose_key_lease_ends_before_its_mark_lease_reads_its_row_of_a_group_its_parent_revoked_as_absent() {
        use rtdb_keys::keyrings::L_KEY;
        let (cell, parent, child) = a_child_whose_key_leases_end_before_its_mark_lease(true).await;
        let cancellation = CancellationToken::new();
        let mut parent = parent.database().lock().await;
        let inventory_sha256 = parent.head().meta.custody_inventory([5; 16]).unwrap().sha256;
        parent.writes().transact(&single(5, Op::RevokeCustodyGroup { group: [5; 16], inventory_sha256 })).await.unwrap();
        drop(parent);
        cell.advance_lease(L_KEY / 2);
        let view = child.query(latest(), false, Timestamp(10), &cancellation).await.unwrap();
        assert_eq!(opened_titles(view, &cell).await.unwrap(), vec![Value::Utf8("kept".into()), Value::Utf8("own".into())]);
    }

    #[tokio::test]
    async fn a_read_at_a_cut_before_its_parent_revoked_and_destroyed_a_group_reads_the_groups_rows_as_absent() {
        use rtdb_keys::keyrings::L_KEY;
        let (cell, parent, child) = a_child_whose_key_leases_end_before_its_mark_lease(true).await;
        let cancellation = CancellationToken::new();
        let before = child.query(latest(), false, Timestamp(10), &cancellation).await.unwrap().cut;
        let mut parent = parent.database().lock().await;
        let inventory_sha256 = parent.head().meta.custody_inventory([5; 16]).unwrap().sha256;
        parent.writes().transact(&single(5, Op::RevokeCustodyGroup { group: [5; 16], inventory_sha256 })).await.unwrap();
        assert!(parent.token_authority().custody_vault().destroyed([5; 16]).await.unwrap(), "the revocation destroyed the key at once");
        drop(parent);
        cell.advance_lease(L_KEY / 2);
        let notes = || Reads::Tables(vec![TableRef::new("public", "notes")]);
        for at in [At::Exactly(before.basis), At::AsOf(before.system_time)] {
            let view = child.query(QuerySource::new(at, notes()), false, Timestamp(10), &cancellation).await.unwrap();
            assert_eq!(opened_titles(view, &cell).await.unwrap(), vec![Value::Utf8("kept".into()), Value::Utf8("own".into())],
                "a read held at {at:?}, from before the revocation, masks the group's rows rather than erroring");
        }
    }

    #[tokio::test]
    async fn a_childs_row_whose_key_its_parent_destroyed_without_revoking_its_group_still_refuses_unit_unreadable() {
        use rtdb_keys::keyrings::L_KEY;
        let (cell, parent, child) = a_child_whose_key_leases_end_before_its_mark_lease(true).await;
        let cancellation = CancellationToken::new();
        parent.database().lock().await.token_authority().custody_vault().revoke([5; 16]).await.unwrap();
        cell.advance_lease(L_KEY / 2);
        let view = child.query(latest(), false, Timestamp(10), &cancellation).await.unwrap();
        assert_eq!(opened_titles(view, &cell).await.unwrap_err().code, rtdb_index_meta::UNIT_UNREADABLE);
    }

    /// Scans through a buffer pool of its own, so that no page an earlier read cached hides a deleted file.
    async fn scanned_titles(view: QueryView, cell: &TestCell) -> Result<Vec<Value>> {
        let catalog = CatalogSnapshot::new("xtdb", std::collections::BTreeMap::from([("xtdb".into(), DatabaseSnapshot::new(vec![view.snapshot], cell.storage().unshared_buffers(1 << 20), rtdb_index_reader::open_source))]), false)?;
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
        let raw: Arc<dyn rtdb_keys::storage::ObjectStore> = Arc::new(rtdb_testkit::memory_store::MemoryStore::default());
        let cell = TestCell::over(Arc::clone(&raw), Arc::new(|| Timestamp(10)),
            Arc::new(FixedWitnesses { lower: Timestamp(0), upper: Timestamp(1) }));
        let id = Uuid::from_u128(1);
        cell.create(id).await;
        let cancellation = CancellationToken::new();
        let writer = MultiServing::new(cell.writer(id, 1).await, Arc::clone(&cell.memory));
        writer.transact(note(1, 1, "erased"), &cancellation).await.unwrap();
        writer.transact(note(2, 2, "kept"), &cancellation).await.unwrap();
        writer.database().lock().await.forks().retained_root(None).await.unwrap();
        writer.transact(erase_note(3, 1), &cancellation).await.unwrap();
        let objects = || async {
            raw.list(Some(&rtdb_types::store::ObjectKey::new("~objects").unwrap())).await.unwrap().into_iter().map(|object| object.key)
                .collect::<BTreeSet<_>>()
        };
        let mut stale = Some(writer.query(latest(), false, Timestamp(10), &cancellation).await.unwrap());
        let superseded = objects().await;

        rewrite_erasures(&cell, id, &writer).await;
        for key in &superseded {
            raw.delete(key).await.unwrap();
        }
        let mut attempts = 0;
        let read = rtdb_session::restart::on_newest_root(|| {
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
        cell.create(id).await;
        let mut database = cell.writer(id, 1).await.with_row_custody().unwrap();
        let group = [5; 16];
        database.token_authority().custody_vault().create(group).await.unwrap();
        database.writes().transact(&single(1, Op::CreateCustodyGroup { group })).await.unwrap();
        let written = database.writes().transact(&write(2, "one", None)).await.unwrap();
        let inventory_sha256 = database.head().meta.custody_inventory(group).unwrap().sha256;
        database.writes().transact(&single(3, Op::RevokeCustodyGroup { group, inventory_sha256 })).await.unwrap();
        let writer = MultiServing::new(database, Arc::clone(&cell.memory));

        for reply in both_heads(&writer, At::Exactly(written.basis)).await {
            assert!(!reply.meta.custody().group_live(group).unwrap());
            let view = writer.open_view(reply, &notes_at(At::Exactly(written.basis)), false).await.unwrap();
            assert!(view.custody_scan.is_some());
            assert_eq!(titles(view, &cell).await, vec![Value::Utf8("one".into())]);
        }
    }

    #[tokio::test]
    async fn both_heads_give_a_scoped_read_the_same_label_filter() {
        use rtdb_tx::transact::Declaration;
        use rtdb_index_meta::Visibility;
        use rtdb_types::rtdb_v1::LabelScope;

        let cell = TestCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(1);
        cell.create(id).await;
        let writer = MultiServing::new(cell.writer(id, 1).await, Arc::clone(&cell.memory));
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
            let (view, basis) = scope.query(&reply, &writer.storage, &writer.memory, source, Timestamp(11)).await.unwrap();
            assert_eq!(basis, raw.basis);
            filters.push(format!("{:?}", view.label_filter.expect("a scoped read is label-filtered")));
        }
        assert_eq!(filters[0], filters[1]);
    }

    /// A writer that committed row 1 ("one") and was then superseded by a successor on another node, which writes on while
    /// the first writer's mirror stays where it was: the first writer, the successor and the basis of row 1.
    async fn superseded_writer() -> (TestCell, MultiServing, MultiDatabase, Basis) {
        let cell = TestCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(1);
        cell.create(id).await;
        let writer = MultiServing::new(cell.writer(id, 1).await, Arc::clone(&cell.memory));
        let written = writer.transact(note(1, 1, "one"), &CancellationToken::new()).await.unwrap().basis;
        let successor = cell.writer(id, 2).await;
        (cell, writer, successor, written)
    }

    #[tokio::test]
    async fn an_exact_read_at_an_old_cut_is_served_from_the_mirror_while_the_log_runs_ahead_with_row_writes() {
        let (cell, writer, mut successor, written) = superseded_writer().await;
        for key in 2..6 {
            successor.writes().transact(&note(key, i64::from(key), "later")).await.unwrap();
        }

        let mirrored = writer.mirrored_head(At::Exactly(written)).await.unwrap().expect("row writes leave the mirror serving");
        assert!(mirrored.cut().basis < successor.head().cut().basis, "the log ran ahead of the mirror");
        let view = writer.open_view(Arc::new(mirrored), &notes_at(At::Exactly(written)), false).await.unwrap();
        assert_eq!(view.cut.basis, written);
        assert_eq!(titles(view, &cell).await, vec![Value::Utf8("one".into())]);
    }

    #[tokio::test]
    async fn an_old_exact_cut_is_served_from_the_mirror_past_flushes_and_a_history_window_narrowing_in_the_tail() {
        let (cell, writer, mut successor, written) = superseded_writer().await;
        successor.set_history_window(Duration::from_micros(1)).await.unwrap();
        for key in 2..6 {
            successor.writes().transact(&note(key, i64::from(key), "later")).await.unwrap();
            successor.flush_writer().flush().await.unwrap();
        }

        let source = notes_at(At::Exactly(written));
        let (reply, admitted) = writer.mirror_admits(&source).await.unwrap()
            .expect("floor raises past the mirror leave it serving");
        assert!(reply.cut().basis < successor.head().cut().basis, "the log ran ahead of the mirror");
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
        successor.writes().transact(&erase_note(2, 1)).await.unwrap();
        successor.writes().transact(&note(3, 3, "later")).await.unwrap();

        assert!(writer.mirrored_head(At::Exactly(written)).await.unwrap().is_none());
        let view = writer.query(notes_at(At::Exactly(written)), false, Timestamp(10), &CancellationToken::new()).await.unwrap();
        assert_eq!(view.cut.basis, written);
        assert_eq!(titles(view, &cell).await, Vec::<Value>::new());
    }

    fn linearizable() -> QuerySource {
        QuerySource::new(At::Linearizable, Reads::Unknown)
    }

    /// Node 1 writes `id`, then node 2 takes it over and writes too: the deposed writer and its successor.
    async fn deposed_writer(cell: &TestCell, id: Uuid) -> (MultiServing, MultiServing, Basis) {
        let serving = |database| MultiServing::new(database, Arc::clone(&cell.memory));
        cell.create(id).await;
        let cancellation = CancellationToken::new();
        let db_writer = serving(cell.writer(id, 1).await);
        let first = db_writer.transact(note(1, 1, "one"), &cancellation).await.unwrap().basis;
        let view = db_writer.query(linearizable(), false, Timestamp(1000), &cancellation).await.unwrap();
        assert_eq!(view.cut.basis, first, "a linearizable read is served while the writer holds");
        let successor = serving(cell.writer(id, 2).await);
        let second = successor.transact(note(2, 2, "two"), &cancellation).await.unwrap().basis;
        (db_writer, successor, second)
    }

    /// Forwards to another node's writer through the peer encoding.
    struct PeerRoute(Arc<MultiServing>);

    #[async_trait]
    impl MultiWriteRoute for PeerRoute {
        async fn forward(&self, _database_id: [u8; 16], request: &Transact, _admission: MultiWriteAdmission<'_>) -> Result<Option<Receipt>> {
            let received = rtdb_tx::transact::peer::decode(&rtdb_tx::transact::peer::encode(request)?)?;
            self.0.transact(received, &CancellationToken::new()).await.map(Some)
        }
    }

    #[tokio::test]
    async fn a_resend_through_a_remote_writer_is_answered_the_decided_outcome() {
        let cell = TestCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(9);
        cell.create(id).await;
        let writer = Arc::new(MultiServing::new(cell.writer(id, 1).await, Arc::clone(&cell.memory)));
        let reader = MultiServing::new(cell.reader(id).await, Arc::clone(&cell.memory)).with_write_route(Arc::new(PeerRoute(Arc::clone(&writer))));
        let cancellation = CancellationToken::new();
        let fingerprinted = |title: &str, fingerprint: [u8; 32]| Transact { custody_request_digest: Some(fingerprint), ..note(3, 1, title) };
        let decided = reader.transact(fingerprinted("first", [5; 32]), &cancellation).await.unwrap();
        assert_eq!(decided.outcome, Outcome::Then);
        let answered = reader.transact(fingerprinted("resolved again", [5; 32]), &cancellation).await.unwrap();
        assert_eq!((answered.basis, &answered.outcome, answered.replayed), (decided.basis, &Outcome::Then, true),
            "a resend resolved afresh under the same key and fingerprint is answered the decided outcome");
        let refused = reader.transact(fingerprinted("another", [6; 32]), &cancellation).await.unwrap_err();
        assert_eq!(refused.code, "rtdb/idempotency-key", "another fingerprint under the key is refused");
    }

    #[tokio::test]
    async fn a_deposed_writer_refuses_a_linearizable_read_instead_of_serving_it_stale() {
        let cell = TestCell::new(Arc::new(|| Timestamp(10)));
        let cancellation = CancellationToken::new();
        let (db_writer, successor, second) = deposed_writer(&cell, Uuid::from_u128(7)).await;
        let refusal = db_writer.query(linearizable(), false, Timestamp(1000), &cancellation).await.err().unwrap();
        assert_eq!(refusal.code, rtdb_types::NOT_HELD, "the deposed writer does not answer from its stale state");
        let store = StoreRead {
            range: KeyRange { start: Vec::new(), end: None },
            after: None, limit: 1, projection: rtdb_index_store::Projection::Keys, filter: None, reverse: false,
        };
        assert_eq!(db_writer.read_store(store, At::Linearizable, Timestamp(1000), &cancellation).await.err().unwrap().code,
            rtdb_types::NOT_HELD, "the byte store is fenced the same way");
        let view = successor.query(linearizable(), false, Timestamp(1000), &cancellation).await.unwrap();
        assert_eq!(view.cut.basis, second, "the new writer serves its own commit");
    }

    #[tokio::test]
    async fn a_deposed_writer_cannot_commit_once_another_member_takes_over() {
        let cell = TestCell::new(Arc::new(|| Timestamp(10)));
        let cancellation = CancellationToken::new();
        let (db_writer, successor, second) = deposed_writer(&cell, Uuid::from_u128(7)).await;
        let refused = db_writer.transact(note(99, 99, "deposed"), &cancellation).await;
        assert!(refused.is_err(), "a deposed writer's write does not commit: {refused:?}");
        let view = successor.query(linearizable(), false, Timestamp(1000), &cancellation).await.unwrap();
        assert_eq!(view.cut.basis, second, "the deposed writer's writes are visible nowhere");
    }

    #[tokio::test]
    async fn adapter_empty_read_keeps_a_bounded_delivery_view() {
        let cell = TestCell::new(Arc::new(|| Timestamp(100)));
        let id = Uuid::from_u128(1);
        cell.create(id).await;
        let driver = MultiServing::new(cell.writer(id, 1).await, Arc::clone(&cell.memory));
        let ranges = vec![rtdb_session::AdapterRange {
            table: TableRef::new("public", "bytes"), start: Vec::new(), end: None, after: None, reverse: false, limit: None,
        }];
        let (read, view) = driver.adapter_read(ranges, None, true, &CancellationToken::new()).await.unwrap();
        assert_eq!(read.ranges, vec![rtdb_session::AdapterPage { rows: vec![], resume: None }]);
        let grant = view.grant().await.unwrap();
        assert!(grant.is_bounded());
        grant.check().unwrap();
    }

    /// A byte-table writer that flushes after each of its writes but the last, so that each earlier write lands in a
    /// file of its own and the last stays live. The clock passes the cell's flush age before each flush, so every flush
    /// cuts, and nothing compacts: the cell runs no compaction job.
    async fn byte_table(writes: &[(&[u8], Option<&[u8]>)]) -> (TestCell, MultiServing) {
        use bytes::Bytes;
        use rtdb_tx::adapter;

        let clock = Arc::new(AtomicI64::new(100));
        let cell = TestCell::new({
            let clock = Arc::clone(&clock);
            Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
        });
        let id = Uuid::from_u128(1);
        cell.create(id).await;
        let mut writer = cell.writer(id, 1).await;
        let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
        for (index, (key, value)) in writes.iter().enumerate() {
            let key = adapter::Key { table: TableRef::new("public", "bytes"), bytes: Bytes::copy_from_slice(key) };
            let op = match value {
                Some(value) => adapter::Op::Put { key, value: Bytes::copy_from_slice(value) },
                None => adapter::Op::Delete(key),
            };
            let submit = adapter::Submit {
                database_id: adapter::log_database_id(writer.database_id()).0,
                retry_key: (index as u64 + 1).to_be_bytes().repeat(2),
                requested: Timestamp(clock.fetch_add(10, Ordering::SeqCst) + 10),
                guards: vec![],
                ops: vec![op],
                alternative: None,
            };
            writer.writes().adapter_submit(epoch, [4; 32], submit).await.unwrap();
            if index + 1 < writes.len() {
                clock.fetch_add(61_000_000, Ordering::SeqCst);
                assert!(writer.flush_writer().flush().await.unwrap().is_some(), "a write past the flush age is flushed");
            }
        }
        let driver = MultiServing::new(writer, Arc::clone(&cell.memory));
        (cell, driver)
    }

    fn byte_range(start: &[u8], end: Option<&[u8]>, after: Option<&[u8]>, reverse: bool, limit: usize) -> rtdb_session::AdapterRange {
        rtdb_session::AdapterRange {
            table: TableRef::new("public", "bytes"), start: start.to_vec(), end: end.map(<[u8]>::to_vec),
            after: after.map(<[u8]>::to_vec), reverse, limit: std::num::NonZeroUsize::new(limit),
        }
    }

    fn page_keys(page: &rtdb_session::AdapterPage) -> Vec<Vec<u8>> {
        page.rows.iter().map(|(key, _, _)| key.clone()).collect()
    }

    #[tokio::test]
    async fn a_narrow_adapter_range_decodes_fewer_pages_than_a_wide_one() {
        let keys: [&[u8]; 8] = [b"a", b"b", b"c", b"d", b"e", b"f", b"g", b"h"];
        let (_cell, driver) = byte_table(&keys.map(|key| (key, Some(&b"v"[..])))).await;
        let cancel = CancellationToken::new();
        let table = TableRef::new("public", "bytes");
        let (narrow, _) = driver.adapter_read(vec![byte_range(b"b", Some(b"c"), None, false, 0)], None, false, &cancel).await.unwrap();
        assert_eq!(page_keys(&narrow.ranges[0]), vec![b"b".to_vec()]);
        let (wide, _) = driver.adapter_read(vec![byte_range(b"", None, None, false, 0)], None, false, &cancel).await.unwrap();
        assert_eq!(page_keys(&wide.ranges[0]).len(), keys.len());
        let (narrow, wide) = (narrow.work[&table], wide.work[&table]);
        assert_eq!(wide.scan.map(|scan| scan.files), Some(keys.len() as u64 - 1), "each flushed write is a file of its own");
        assert_eq!(narrow.scan, wide.scan, "a complete scan reads the same population whatever the range");
        assert_eq!(wide.scan.and_then(|scan| scan.versions), Some(keys.len() as u64));
        assert!(narrow.ordered.pages < wide.ordered.pages, "{narrow:?} {wide:?}");
        assert!(narrow.ordered.versions < wide.ordered.versions, "{narrow:?} {wide:?}");

        let (limited, _) = driver.adapter_read(vec![byte_range(b"", None, None, false, 2)], None, false, &cancel).await.unwrap();
        assert!(limited.work[&table].ordered.pages < wide.ordered.pages, "a limited page stops seeking once it is full");
    }

    #[tokio::test]
    async fn adapter_range_pages_match_a_full_scan_over_generated_ranges() {
        let alphabet: [&[u8]; 6] = [b"", b"a", b"b", b"bb", b"c", b"d"];
        let (even, odd): (&[u8], &[u8]) = (b"even", b"odd");
        let mut writes = Vec::<(&[u8], Option<&[u8]>)>::new();
        for (index, key) in [b"a" as &[u8], b"ab", b"b", b"ba", b"bb", b"c", b"ca", b"d"].into_iter().enumerate() {
            writes.push((key, Some(if index % 2 == 0 { even } else { odd })));
        }
        writes.push((b"ba", None));
        writes.push((b"c", Some(b"again")));
        writes.push((b"ab", None));
        writes.push((b"e", Some(b"live")));
        let (_cell, driver) = byte_table(&writes).await;
        let cancel = CancellationToken::new();
        let (whole, _) = driver.adapter_read(vec![byte_range(b"", None, None, false, 0)], None, false, &cancel).await.unwrap();
        let scanned = whole.ranges[0].rows.clone();
        assert_eq!(scanned.len(), 7, "eight keys and a live one, two of them deleted");

        let mut state = 0x9e37_79b9_7f4a_7c15u64;
        let mut next = |bound: usize| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state % bound as u64) as usize
        };
        for _ in 0..64 {
            let start = alphabet[next(alphabet.len())];
            let end = [None, Some(alphabet[next(alphabet.len())])][next(2)];
            let after = [None, Some(alphabet[next(alphabet.len())])][next(2)];
            let reverse = next(2) == 1;
            let limit = next(4);
            let range = byte_range(start, end, after, reverse, limit);
            let mut expected = scanned.iter()
                .filter(|(key, _, _)| key.as_slice() >= start && end.is_none_or(|end| end.is_empty() || key.as_slice() < end))
                .filter(|(key, _, _)| after.is_none_or(|after| if reverse { key.as_slice() < after } else { key.as_slice() > after }))
                .cloned()
                .collect::<Vec<_>>();
            if reverse { expected.reverse(); }
            let resume = (limit > 0 && expected.len() > limit).then(|| expected[limit - 1].0.clone());
            if limit > 0 { expected.truncate(limit); }
            let (read, _) = driver.adapter_read(vec![range.clone()], None, false, &cancel).await.unwrap();
            assert_eq!(read.ranges[0], rtdb_session::AdapterPage { rows: expected, resume }, "{range:?}");
        }
    }

    #[tokio::test]
    async fn an_adapter_page_resumes_after_its_last_key_in_either_direction() {
        let keys: [&[u8]; 5] = [b"a", b"b", b"c", b"d", b"e"];
        let (_cell, driver) = byte_table(&keys.map(|key| (key, Some(&b"v"[..])))).await;
        let cancel = CancellationToken::new();
        for reverse in [false, true] {
            let mut after = None::<Vec<u8>>;
            let mut seen = Vec::new();
            loop {
                let range = byte_range(b"", None, after.as_deref(), reverse, 2);
                let (read, _) = driver.adapter_read(vec![range], None, false, &cancel).await.unwrap();
                let page = &read.ranges[0];
                assert!(page.rows.len() <= 2);
                seen.extend(page_keys(page));
                match &page.resume {
                    Some(resume) => {
                        assert_eq!(Some(resume), seen.last(), "a page resumes after its last row");
                        after = Some(resume.clone());
                    }
                    None => break,
                }
            }
            let mut expected = keys.map(<[u8]>::to_vec).to_vec();
            if reverse { expected.reverse(); }
            assert_eq!(seen, expected, "the pages partition the range in order, reverse: {reverse}");
        }
    }

    #[tokio::test]
    async fn adapter_changes_page_across_a_flush_and_mark_a_cursor_inside_a_restore() {
        use bytes::Bytes;
        use rtdb_tx::adapter;
        use rtdb_session::{AdapterChange, AdapterChanges, AdapterChangesRequest};

        let clock = Arc::new(AtomicI64::new(100));
        let cell = TestCell::new({
            let clock = Arc::clone(&clock);
            Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
        });
        let id = Uuid::from_u128(1);
        cell.create(id).await;
        let mut writer = cell.writer(id, 1).await;
        let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
        let table = TableRef::new("public", "bytes");
        async fn put(writer: &mut MultiDatabase, clock: &AtomicI64, epoch: u64, retry: u8, value: &'static [u8]) -> rtdb_tx::transact::Receipt {
            let requested = Timestamp(clock.fetch_add(10, Ordering::SeqCst) + 10);
            let submit = adapter::Submit {
                database_id: adapter::log_database_id(writer.database_id()).0,
                retry_key: vec![retry; 16],
                requested,
                guards: vec![],
                ops: vec![adapter::Op::Put {
                    key: adapter::Key { table: TableRef::new("public", "bytes"), bytes: Bytes::from_static(b"k") },
                    value: Bytes::from_static(value),
                }],
                alternative: None,
            };
            writer.writes().adapter_submit(epoch, [4; 32], submit).await.unwrap()
        }
        let first = put(&mut writer, &clock, epoch, 1, b"one").await;
        writer.flush_writer().flush().await.unwrap();
        let second = put(&mut writer, &clock, epoch, 2, b"two").await;
        writer.flush_writer().flush().await.unwrap();

        let driver = MultiServing::new(writer, Arc::clone(&cell.memory));
        let cancel = CancellationToken::new();
        let request = |after, scope| AdapterChangesRequest { table: table.clone(), ranges: vec![], after, through: None, scope };
        let AdapterChanges::Touches { touches, through, .. } = driver.adapter_changes(request(0, None), &cancel).await.unwrap() else {
            panic!("no restore lies under the cursor")
        };
        assert_eq!(through, second.basis.position());
        let changes = touches.iter().map(|touch| (touch.at, touch.change.clone())).collect::<Vec<_>>();
        assert_eq!(changes, vec![
            (first.basis.position(), AdapterChange::Put(b"one".to_vec())),
            (second.basis.position(), AdapterChange::Put(b"two".to_vec())),
        ], "the flushed write and the live one, each at its position");
        assert!(touches.iter().all(|touch| touch.visible && !touch.withheld && touch.latest_erasure.is_none()));

        let outside = rtdb_types::rtdb_v1::LabelScope { read: BTreeSet::from([vec![1]]), ..Default::default() };
        let AdapterChanges::Touches { touches: scoped, .. } = driver.adapter_changes(request(0, Some(outside)), &cancel).await.unwrap() else {
            panic!("no restore lies under the cursor")
        };
        assert_eq!(scoped.len(), touches.len());
        assert!(scoped.iter().all(|touch| !touch.visible), "a scope that cannot read the unlabelled byte table sees none of its touches");

        let range = rtdb_session::AdapterRange {
            table: table.clone(), start: Vec::new(), end: None, after: None, reverse: false, limit: None,
        };
        let (read, _) = driver.adapter_read(vec![range], None, true, &cancel).await.unwrap();
        assert!(read.frame_digest.is_some(), "the cut's frame digest is delivered as its evidence");
        let origins = read.ranges[0].rows.iter().map(|(key, _, origin)| (key.clone(), *origin)).collect::<Vec<_>>();
        assert_eq!(origins, vec![(b"k".to_vec(), rtdb_session::AdapterOrigin { database: None, position: second.basis.position() })],
            "the visible version's own write position");

        driver.database.lock().await.forks().restore_to(first.system_time, None).await.unwrap();
        let restored = driver.adapter_changes(request(second.basis.position(), None), &cancel).await.unwrap();
        let AdapterChanges::Restored { cap, at, .. } = restored else { panic!("a cursor in the undone interval reads its marker: {restored:?}") };
        assert!(cap <= second.basis.position() && second.basis.position() < at, "{cap} {at}");

        clock.store(10_000, Ordering::SeqCst);
        driver.database.lock().await.set_history_window(std::time::Duration::from_micros(5)).await.unwrap();
        driver.database.lock().await.forks().retained_root(None).await.unwrap();
        let expired = driver.adapter_changes(request(first.basis.position(), None), &cancel).await.unwrap();
        let AdapterChanges::Expired { floor, floor_time, last_restore } = expired else { panic!("a cursor below the floor expires: {expired:?}") };
        assert!(floor > first.basis.position());
        assert!(floor_time.is_none_or(|time| time > first.system_time), "the floor's batch time is above the expired cursor's");
        match last_restore {
            Some(restore) => assert_eq!((restore.cap, restore.at), (cap, at), "the restore whose record lies at or below the floor"),
            None => assert!(at > floor, "only a restore above the floor is left for the feed to report"),
        }
    }

    #[tokio::test]
    async fn adapter_changes_deliver_an_erase_that_hides_every_put_of_its_key_without_the_key() {
        use bytes::Bytes;
        use rtdb_tx::adapter;
        use rtdb_session::{AdapterChange, AdapterChanges, AdapterChangesRequest};

        let clock = Arc::new(AtomicI64::new(100));
        let cell = TestCell::new({
            let clock = Arc::clone(&clock);
            Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
        });
        let id = Uuid::from_u128(1);
        cell.create(id).await;
        let mut writer = cell.writer(id, 1).await;
        let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
        let table = TableRef::new("public", "bytes");
        writer.writes().transact(&single(2, Op::Declare { table: table.clone(), change: rtdb_tx::transact::Declaration::Erasable })).await.unwrap();
        clock.store(110, Ordering::SeqCst);
        let submit = adapter::Submit {
            database_id: adapter::log_database_id(writer.database_id()).0,
            retry_key: vec![1; 16],
            requested: Timestamp(110),
            guards: vec![],
            ops: [(&b"erased"[..], &b"pii"[..]), (&b"kept"[..], &b"live"[..])].into_iter().map(|(key, value)| adapter::Op::Put {
                key: adapter::Key { table: table.clone(), bytes: Bytes::from_static(key) }, value: Bytes::from_static(value),
            }).collect(),
            alternative: None,
        };
        let written = writer.writes().adapter_submit(epoch, [4; 32], submit).await.unwrap().basis.position();
        clock.store(120, Ordering::SeqCst);
        let erase = Op::Erase { table: table.clone(), ids: vec![EntityId::Binary(b"erased".to_vec())], permit_digest: None };
        let erased = writer.writes().transact(&single(3, erase)).await.unwrap().basis.position();

        let driver = &MultiServing::new(writer, Arc::clone(&cell.memory));
        let cancel = &CancellationToken::new();
        let changes = |ranges| async move {
            let request = AdapterChangesRequest { table: TableRef::new("public", "bytes"), ranges, after: written, through: None, scope: None };
            let AdapterChanges::Touches { touches, .. } = driver.adapter_changes(request, cancel).await.unwrap() else {
                panic!("no restore lies under the cursor")
            };
            touches.into_iter().map(|touch| (touch.at, touch.key, touch.change)).collect::<Vec<_>>()
        };
        assert_eq!(changes(vec![]).await, vec![
            (erased, Vec::new(), AdapterChange::Erase { end: None }),
            (erased, b"kept".to_vec(), AdapterChange::Put(b"live".to_vec())),
        ], "the whole table is erased and its kept key put again");
        assert_eq!(changes(vec![(b"erased".to_vec(), Some(b"erased\0".to_vec()))]).await,
            vec![(erased, b"erased".to_vec(), AdapterChange::Erase { end: Some(b"erased\0".to_vec()) })],
            "a range of the one key is delivered that key's erase");
        assert_eq!(changes(vec![(b"kept".to_vec(), Some(b"kept\0".to_vec()))]).await, Vec::new(),
            "a range of another key is told nothing");
    }

    struct Placed;
    impl rtdb_tx::TransactionAuthorization for Placed { fn check_role_membership(&self, _: &str, _: Option<&str>) -> Result<()> { Ok(()) } }
    impl rtdb_maintenance::CollectionObserver for Placed { fn table_failed(&self, _: Option<&rtdb_types::TableRef>, _: &Anomaly) {} }
    impl rtdb_plan::CatalogUsers for Placed {
        fn users(&self) -> Result<rtdb_observe::CatalogRows<rtdb_plan::CatalogUser>> { Ok(rtdb_observe::CatalogRows::new(Vec::new(), Arc::new(()))) }
        fn is_superuser(&self, _: &str) -> bool { false }
    }
    impl rtdb_observe::CatalogMetrics for Placed {
        fn metrics(&self) -> Result<rtdb_observe::CatalogRows<rtdb_observe::CatalogMetric>> { Ok(rtdb_observe::CatalogRows::new(Vec::new(), Arc::new(()))) }
    }

    /// Attaches a reader of `db_id` to `node` as `name`, as the head CAS to `version` installing `segment` placed it.
    async fn attach(node: &crate::Node, cell: &TestCell, name: &str, db_id: Uuid, version: u64, segment: u128) -> Arc<Database> {
        let serving = Arc::new(MultiServing::new(cell.reader(db_id).await, Arc::clone(&cell.memory)));
        let permit = node.try_reserve_placed_open().unwrap().unwrap();
        let placement = crate::ApplicationPlacement { installation: db_id, directory_epoch: version, segment };
        node.attach_multi(name.into(), serving, placement, permit).await.unwrap()
    }

    #[tokio::test]
    async fn sql_delivery_continues_onto_a_reopened_attachment_and_refuses_one_placed_afresh() {
        let services = crate::NodeServices::local(Arc::new(Placed), Arc::new(Placed), Arc::new(Placed), crate::process_clock());
        let (node, driver) = crate::Node::open(crate::NodeOptions::default(), services)
            .await.unwrap();
        tokio::spawn(driver.run());
        let cell = TestCell::new(Arc::new(|| Timestamp(10)));
        let db_id = Uuid::from_u128(7);
        cell.create(db_id).await;
        let produced = attach(&node, &cell, "tenant", db_id, 2, 1).await;
        let delivery = |attachment: &Arc<Database>| MultiSqlDelivery {
            clock: node.runtime_clock(),
            catalog: Arc::clone(node.catalog()), name: "tenant".into(), attachment: Arc::downgrade(attachment),
            token: Arc::clone(attachment.placement_token()), groups: BTreeSet::new(), inflight: None,
        };
        let under_a = delivery(&produced);
        assert!(Arc::ptr_eq(&under_a.delivering().await.unwrap(), &produced), "the producing attachment delivers while current");

        let reopened = {
            let _reopen = node.reopen("tenant");
            node.detach_local("tenant".into()).await.unwrap();
            attach(&node, &cell, "tenant", db_id, 3, 2).await
        };
        assert!(Arc::ptr_eq(&under_a.delivering().await.unwrap(), &reopened), "a reopen continues the placement it was produced in");

        node.detach_local("tenant".into()).await.unwrap();
        let placed_afresh = attach(&node, &cell, "tenant", db_id, 4, 3).await;
        assert!(!placed_afresh.placement_token().continues(reopened.placement_token()));
        assert_eq!(under_a.delivering().await.err().map(|error| error.code), Some("rtdb/request-cancelled".into()),
            "an attachment placed afresh, as a park and a wake leave it, does not deliver what the old placement produced");
    }
}
