mod work_gate;

use rtdb_tx::transaction_api::workload::denied as workload_denied;
use rtdb_store::hold::{StoreVersionHoldKey, StoreVersionHoldReply, StoreVersionHoldRequest};
use std::future::Future;
use std::{collections::BTreeSet, net::IpAddr, sync::{Arc, Weak}, time::Duration};

use async_trait::async_trait;
use crate::connection::Writer;
use crate::feeds::{
    AdapterReader, ChangeGroup, ChangeOrder, ChangePage, ChangeSource, Changes, FollowerStoreDelivery, MultiFollowerProgress,
    StoreChangedKeys, StoreChanges, StoreWatch, StreamFeed, WorkloadReadCut, change_page, merged_change_page,
};
use rtdb_cell::database_handle::transaction::OrderedReceipt;
use rtdb_cell::database_handle::managed_workload;
use rtdb_cell::database_handle::store_reads::StoreWatchResult;
use rtdb_cell::database_handle::read_tokens::ReadTokens;
use rtdb_cell::database_handle::read_files::DatabaseFiles;
use rtdb_cell::database_handle::{AttachmentHealth, DatabaseHandle, maintenance::DatabaseMaintenance, read_progress::InflightBasis};
use rtdb_cell::database_handle::{read_capture::CapturedHead, sharded_read, transaction::OrderedTransaction};
use rtdb_value::coord::TimedCut as Cut;
use rtdb_format::log_record::shard::ShardId;
use rtdb_store::read::{KeyRange, StorePage, StoreRead};
use rtdb_cell::database_handle::store_reads::StoreSizes;
use rtdb_store::writer::{StoreWriterClaim, StoreWriterHandoff};
use rtdb_fold_persisted::custody_release::{CustodyWriterFence, TrustedCustodyCommand};
use rtdb_fold_persisted::custody_release::CustodyGroupId;
use {
    rtdb_value::{error::{Anomaly, AnomalyCategory, AnomalyKind, Result}, id::{EntityId, TableRef}, timestamp::Timestamp, coord::Cut as Basis},
    rtdb_budget::memory::{MemoryBudget, MemoryReservation},
    rtdb_log::selection::At,
    rtdb_keys::claims::ClaimEvidence,
};
use tokio::{sync::OwnedRwLockReadGuard, time::Instant};
use tokio_util::sync::CancellationToken;
use work_gate::WriterWorkGate;

use crate::custody::release::CustodyOrdering;
use rtdb_cell::database_handle::{history::StoreReadTurn, store_reads::{require_unlabelled_store, store_page, store_size_snapshot}};
use rtdb_cell::database_handle::{read_progress::AppliedProgress, timed_store::{TimedStoreReceipt, TimedStoreRequest}};
use rtdb_cell::AdapterLifecycle;
use crate::{Adapter, custody::CustodyScan, QueryHead, QueryView, ServingScope, cut::{self, QuerySource}};


pub struct Attachment {
    clock: &'static dyn rtdb_budget::runtime::HostClock,
    handle: Arc<DatabaseHandle>,
    database_id: [u8; 16],
    capability_scope: Option<(String, Vec<u8>)>,
    access: Option<rtdb_store::directory::registers::named::TenantAccess>,
    tokens: ReadTokens,
    memory: Arc<MemoryBudget>,
    storage: DatabaseFiles,
    writer_gate: WriterGate,
}

enum WriterGate {
    Ungated,
    #[cfg_attr(not(test), allow(dead_code, reason = "Shared mode is exercised by the serving tests"))]
    Shared(Arc<WriterWorkGate>),
    Owned(WriterWorkGate),
}

impl WriterGate {
    fn enter(&self) -> Result<Option<OwnedRwLockReadGuard<()>>> {
        match self {
            Self::Ungated => Ok(None),
            Self::Shared(gate) => gate.enter().map(Some),
            Self::Owned(gate) => gate.enter().map(Some),
        }
    }
}

pub struct MultiFollower {
    serving: Arc<Attachment>,
    owner: Arc<()>,
}

impl MultiFollower {
    pub fn matches_attachment(&self, attachment: &Attachment) -> bool {
        std::ptr::eq(Arc::as_ptr(&self.serving), attachment)
    }

    pub async fn read_store(
        &self, read: StoreRead, at: At, _now: Timestamp, cancellation: &CancellationToken,
    ) -> Result<(StorePage, FollowerStoreDelivery)> {
        self.serving.serve(async {
            cancellation.run_until_cancelled(async {
                let at = self.confirmed(at).await?;
                let head = self.follower_head().await?;
                let selected = rtdb_cell::database_handle::read_capture::resolve(&head, &self.serving.storage, at).await?;
                let page = store_page(&head, &self.serving.storage, selected, &read).await?;
                self.serving.handle.check_follower_store_basis(&self.owner, page.cut.basis, std::slice::from_ref(&read.range)).await?;
                let delivery = FollowerStoreDelivery::new(page.cut.basis, &self.owner);
                Ok((page, delivery))
            }).await.ok_or_else(interrupted)?
        }).await
    }

    pub async fn read_store_batch(
        &self, reads: &mut (dyn ExactSizeIterator<Item = StoreRead> + Send),
        at: At, now: Timestamp, cancellation: &CancellationToken,
    ) -> Result<(Vec<StorePage>, Option<FollowerStoreDelivery>)> {
        crate::feeds::read_follower_store_batch(reads, at, |read, at| {
            self.read_store(read, at, now, cancellation)
        }).await
    }

    async fn follower_head(&self) -> Result<CapturedHead> {
        self.serving.handle.follower_head(&self.owner).await
    }

    pub async fn check_store_delivery(
        &self, delivery: &FollowerStoreDelivery, ranges: &[KeyRange], cancellation: &CancellationToken,
    ) -> Result<()> {
        self.serving.serve(async {
            cancellation.run_until_cancelled(async {
                if !delivery.belongs_to(&self.owner) {
                    return Err(interrupted());
                }
                let head = self.follower_head().await?;
                if head.cut().basis.database_id() != delivery.basis().database_id() {
                    return Err(interrupted());
                }
                self.serving.handle.check_follower_store_basis(&self.owner, delivery.basis(), ranges).await
            }).await.ok_or_else(interrupted)?
        }).await
    }

    pub async fn watch_store(&self, watch: &StoreWatch, cancellation: &CancellationToken) -> Result<(StoreWatchResult, FollowerStoreDelivery)> {
        self.follower_head().await?;
        let result = self.serving.store_watch(watch, cancellation).await?;
        let delivery = FollowerStoreDelivery::new(watch.after, &self.owner);
        self.check_store_delivery(&delivery, &watch.ranges, cancellation).await?;
        Ok((result, delivery))
    }

    pub async fn changed_store_keys(&self, changes: &StoreChanges, cancellation: &CancellationToken) -> Result<(StoreChangedKeys, FollowerStoreDelivery)> {
        self.follower_head().await?;
        let page = self.serving.store_changed_keys(changes, cancellation).await?;
        let delivery = FollowerStoreDelivery::new(changes.after, &self.owner);
        self.check_store_delivery(&delivery, changes.ranges(), cancellation).await?;
        Ok((page, delivery))
    }

    async fn progress(&self, cut: Cut, observe: bool, cancellation: &CancellationToken)
        -> Result<Option<MultiFollowerProgress>> {
        self.serving.serve(async {
            if !observe { return Ok(None); }
            cancellation.run_until_cancelled(async {
                let (writer_head, writer_head_position) = self.serving.handle.follower_progress(&self.owner).await?;
                Ok(Some(MultiFollowerProgress::selected(cut, writer_head, writer_head_position)?))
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
                let (head, selection) = self.select(&source, now).await?;
                let custody_scan = CustodyScan::at(&head, self.serving.tokens.custody_keys());
                Ok(match selection {
                    Selection::Head(cut) =>
                        QueryHead { head, cut, custody_groups: BTreeSet::new(), custody_scan, key_generation: None, shards: None },
                    Selection::Shards(cuts) => QueryHead {
                        head: cuts.primary().map_or(head, |part| part.head.clone()), cut: cuts.cut,
                        custody_groups: BTreeSet::new(), custody_scan, key_generation: None, shards: Some(Arc::new(cuts)),
                    },
                })
            }).await.ok_or_else(interrupted)?
        }).await
    }

    async fn query_view(
        &self, source: QuerySource, now: Timestamp, cancellation: &CancellationToken,
    ) -> Result<QueryView> {
        self.serving.serve(async {
            cancellation.run_until_cancelled(async {
                let (head, selection) = self.select(&source, now).await?;
                let (snapshot, selected) = match selection {
                    Selection::Head(selected) => (cut::read(&head, selected, &source.reads).await?, selected),
                    Selection::Shards(cuts) => (cuts.read(&cut::tables(&head, &source.reads)?).await?, cuts.cut),
                };
                Ok(QueryView {
                    snapshot, cut: selected, claim: None, custody_groups: BTreeSet::new(),
                    custody_contributors: Some(BTreeSet::new()), scoped_source_basis: None, label_filter: None,
                    custody_scan: CustodyScan::at(&head, self.serving.tokens.custody_keys()), key_generation: None,
                })
            }).await.ok_or_else(interrupted)?
        }).await
    }

    /// Home's head at the follower and what `source` selects there. Across shards (SHARD-v1 §4) home's multiplexed
    /// log holds every shard's stream, so the follower folds each shard's head from it beside home's, routes `source`
    /// as the writer does, and reads where every touched shard is complete ([`sharded_read::complete_cuts`]).
    async fn select(&self, source: &QuerySource, now: Timestamp) -> Result<(CapturedHead, Selection)> {
        let at = self.confirmed(source.at).await?;
        if !matches!(at, At::Latest | At::AtLeast(_) | At::Exactly(_)) {
            return Err(Anomaly::unsupported("rtdb/follower-source", "The follower selects Latest, AtLeast or Exactly"));
        }
        let head = self.follower_head().await?;
        let placement = head.shard_placement();
        if placement.shards().any(|shard| shard != ShardId::HOME && !placement.ranges_of(shard).is_empty()) {
            let parts = self.serving.handle.follower_shard_heads(&self.owner).await?;
            let every = parts.iter().map(|part| part.shard).collect();
            let touched = cut::route(&head, &source.reads, &every)?;
            let parts = parts.into_iter().filter(|part| touched.contains(&part.shard)).collect();
            let cuts = sharded_read::complete_cuts(parts, &self.serving.storage, at).await?;
            return Ok((head, Selection::Shards(cuts)));
        }
        let selected = rtdb_cell::database_handle::read_capture::resolve(&head, &self.serving.storage, at).await?;
        Ok((head, Selection::Head(selected)))
    }

    /// Whether the follower can read exactly at `basis`. Across shards (SHARD-v1 §4) a basis is a version of the
    /// shared order, which may be another shard's write above home's head, so it is delivered once every shard is
    /// complete through it (V5, [`sharded_read::complete_cuts`]) and refused `rtdb.shard/incomplete` until then.
    pub async fn check_delivery(&self, basis: Basis, _now: Timestamp, cancellation: &CancellationToken) -> Result<()> {
        self.serving.serve(async {
            cancellation.run_until_cancelled(async {
                let head = self.follower_head().await?;
                let placement = head.shard_placement();
                if placement.shards().any(|shard| shard != ShardId::HOME && !placement.ranges_of(shard).is_empty()) {
                    let parts = self.serving.handle.follower_shard_heads(&self.owner).await?;
                    return sharded_read::complete_cuts(parts, &self.serving.storage, At::Exactly(basis)).await.map(drop);
                }
                rtdb_cell::database_handle::read_capture::exact(&head, &self.serving.storage, basis).await.map(drop)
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

/// What a follower's read selected: a cut of home's head at one shard, every touched shard's cut across shards.
enum Selection {
    Head(Cut),
    Shards(sharded_read::ShardCuts),
}

/// Passive value: what an unscoped read's gates admitted against one head.
struct AdmittedRead {
    selected: Cut,
    custody_scan: Option<CustodyScan>,
}

impl Attachment {
    async fn store_changed_keys(&self, changes: &StoreChanges, cancellation: &CancellationToken) -> Result<StoreChangedKeys> {
        self.serve(async {
            cancellation.run_until_cancelled(async {
                let head = self.current_head().await?;
                require_unlabelled_store(&head)?;
                let floor = Basis::new(self.database_id, head.store_history_floor());
                let page = crate::feeds::changed_store_keys(&head, &self.storage, &self.memory, changes, floor).await?;
                Ok(page)
            }).await.ok_or_else(interrupted)?
        }).await
    }

    async fn store_watch(&self, watch: &StoreWatch, cancellation: &CancellationToken) -> Result<StoreWatchResult> {
        self.serve(watch.poll_attachment(
            self.watch_applied(), || self.current_head(), || self.runtime_now(), interrupted,
            &self.storage, &self.memory, self.database_id, cancellation,
        )).await
    }

    async fn serve<T>(&self, operation: impl Future<Output = Result<T>>) -> Result<T> {
        let _admitted = self.writer_gate.enter()?;
        operation.await
    }

    pub async fn assign_follower(self: &Arc<Self>) -> Result<MultiFollower> {
        let owner = Arc::new(());
        self.handle.assign_follower(&owner).await?;
        Ok(MultiFollower { serving: Arc::clone(self), owner })
    }

    /// The writer this serves; the control plane drives its writer epoch through it.
    pub fn maintenance(&self) -> DatabaseMaintenance<'_> { self.handle.maintenance() }

    pub fn handle(&self) -> &DatabaseHandle { &self.handle }

    fn runtime_now(&self) -> Instant { self.clock.runtime_now().into() }

    /// Serves `database`, reading its files through the database's own pool, confined to its fork family.
    pub fn new(handle: impl Into<Arc<DatabaseHandle>>, memory: Arc<MemoryBudget>) -> Self {
        let handle = handle.into();
        let clock = handle.runtime_clock();
        let buffers = handle.files();
        let database_id = handle.database_id();
        let tokens = handle.read_tokens();
        Self {
            clock,
            database_id,
            tokens,
            handle,
            storage: buffers,
            capability_scope: None,
            access: None,
            memory,
            writer_gate: WriterGate::Ungated,
        }
    }

    pub fn with_capability_scope(mut self, pool: String, feed_key: Vec<u8>) -> Self {
        self.capability_scope = Some((pool, feed_key));
        self
    }

    pub fn with_tenant_access(mut self, access: Option<rtdb_store::directory::registers::named::TenantAccess>) -> Self {
        self.access = access;
        self
    }

    pub fn with_writer_gate(mut self) -> Self {
        self.writer_gate = WriterGate::Owned(WriterWorkGate::default());
        self
    }

    pub async fn drain_writer(&self) -> Result<()> {
        let WriterGate::Owned(gate) = &self.writer_gate else { return Err(interrupted()); };
        gate.close();
        gate.wait_drained().await;
        Ok(())
    }

    pub async fn close_writer(&self) -> Result<()> {
        self.drain_writer().await?;
        self.handle.shutdown_writer().await
    }

    async fn current_head(&self) -> Result<CapturedHead> {
        self.handle.current_head().await
    }

    async fn head_for(&self, at: At) -> Result<CapturedHead> {
        match at {
            At::Linearizable => self.linearizable_head().await,
            _ => self.current_head().await,
        }
    }

    /// Flushed files keep every batch, so a change feed reads from position zero.
    fn change_source<'a>(&'a self, head: &'a CapturedHead) -> ChangeSource<'a> {
        ChangeSource { head, storage: &self.storage, memory: &self.memory, floor: 0, generation: None }
    }

    /// The head an unscoped read is served from, and what its gates admitted there: the mirrored head where it reads
    /// `source` as the confirmed head would, otherwise the confirmed one.
    async fn admitted_reply(&self, source: &QuerySource) -> Result<(Arc<CapturedHead>, AdmittedRead)> {
        if let Some(admitted) = self.mirror_admits(source).await? {
            return Ok(admitted);
        }
        let reply = match source.at {
            At::Linearizable => Arc::new(self.linearizable_head().await?),
            _ => self.handle.coalesced_head().await?,
        };
        let admitted = self.admit_read(&reply, source).await?;
        Ok((reply, admitted))
    }

    /// The mirrored head and what `admit_read` admitted on it, the history floor of the mirror's own image included.
    /// A floor raised past the mirror only makes a cut refusable from then on: the mirror's files still hold every
    /// version at it.
    async fn mirror_admits(&self, source: &QuerySource) -> Result<Option<(Arc<CapturedHead>, AdmittedRead)>> {
        let Some(reply) = self.handle.mirrored_head(source.at).await? else { return Ok(None) };
        let admitted = self.admit_read(&reply, source).await?;
        Ok(Some((Arc::new(reply), admitted)))
    }

    /// The gates of an unscoped read, whichever path produced `head`.
    async fn admit_read(&self, head: &CapturedHead, source: &QuerySource) -> Result<AdmittedRead> {
        let selected = rtdb_cell::database_handle::read_capture::resolve(head, &self.storage, source.at).await?;
        cut::require_erasures_masked(head, selected, &source.reads).await?;
        Ok(AdmittedRead { selected, custody_scan: CustodyScan::at(&head, self.tokens.custody_keys()) })
    }

    async fn open_query_head(&self, at: At, now: Timestamp, cancellation: &CancellationToken) -> Result<QueryHead> {
        self.serve(async {
            cancellation.run_until_cancelled(async {
                if let Some(head) = self.open_sharded_head(at).await? {
                    return Ok(head);
                }
                let (head, AdmittedRead { selected, custody_scan }) =
                    self.admitted_reply(&QuerySource::new(at, cut::Reads::Unknown)).await?;
                Ok(QueryHead {
                    head: head.as_ref().clone(), cut: selected, custody_groups: BTreeSet::new(),
                    custody_scan, key_generation: None, shards: None,
                })
            }).await.ok_or_else(interrupted)?
        }).await
    }

    async fn open_query_view(
        &self, source: QuerySource, track: bool, now: Timestamp, cancellation: &CancellationToken,
    ) -> Result<QueryView> {
        self.serve(async {
            cancellation.run_until_cancelled(async {
                if let Some(view) = self.open_sharded(&source, track).await? {
                    return Ok(view);
                }
                let (reply, admitted) = self.admitted_reply(&source).await?;
                self.open_admitted(reply, admitted, &source, track).await
            }).await.ok_or_else(interrupted)?
        }).await
    }

    /// A read of a database this node writes across shards (SHARD-v1 §4), `None` at one shard, whose reads take
    /// today's path. Routed against home's head, the shards it touches answer at one version `v_r`, each part at its
    /// own last batch at or below it, and their rows are unioned: one shard where `PLACE BY` predicates bound every
    /// scan to its places, every shard where none does.
    async fn open_sharded(&self, source: &QuerySource, track: bool) -> Result<Option<QueryView>> {
        let Some(reads) = self.handle.shard_reads().await? else { return Ok(None) };
        let home = self.sharded_home(source.at).await?;
        let shards = cut::route(&home, &source.reads, &reads.every_shard())?;
        let cuts = sharded_read::select(&reads, &shards, &self.storage, source.at).await?;
        let tables = cut::tables(&home, &source.reads)?;
        cuts.require_erasures_masked(&tables).await?;
        let snapshot = cuts.read(&tables).await?;
        let custody_scan = CustodyScan::at(&home, self.tokens.custody_keys());
        drop(home);
        Ok(Some(QueryView {
            snapshot, cut: cuts.cut, claim: self.view_claim(cuts.cut, track).await?, custody_groups: BTreeSet::new(),
            custody_contributors: Some(BTreeSet::new()), scoped_source_basis: None, label_filter: None, custody_scan,
            key_generation: None,
        }))
    }

    /// Home's head a read across shards routes and answers its catalog against: the writer's own for a linearizable
    /// read, the coalesced one otherwise.
    async fn sharded_home(&self, at: At) -> Result<Arc<CapturedHead>> {
        match at {
            At::Linearizable => Ok(Arc::new(self.linearizable_head().await?)),
            _ => self.handle.coalesced_head().await,
        }
    }

    /// The query head of a capture of a database this node writes across shards (SHARD-v1 §4), `None` at one shard.
    /// A capture's statements are not known when it opens, so it holds every shard's cut at one version `v_r`, each
    /// statement making its tables resident at every part's own cut, and its catalog answered from the primary part.
    async fn open_sharded_head(&self, at: At) -> Result<Option<QueryHead>> {
        let Some(reads) = self.handle.shard_reads().await? else { return Ok(None) };
        let home = self.sharded_home(at).await?;
        let cuts = sharded_read::select(&reads, &reads.every_shard(), &self.storage, at).await?;
        cuts.require_erasures_masked(&cut::tables(&home, &cut::Reads::Unknown)?).await?;
        let custody_scan = CustodyScan::at(&home, self.tokens.custody_keys());
        let head = cuts.primary().map_or_else(|| home.as_ref().clone(), |part| part.head.clone());
        drop(home);
        Ok(Some(QueryHead {
            head, cut: cuts.cut, custody_groups: BTreeSet::new(), custody_scan, key_generation: None,
            shards: Some(Arc::new(cuts)),
        }))
    }

    async fn view_claim(&self, selected: Cut, track: bool) -> Result<Option<rtdb_keys::claims::Claim>> {
        if !track { return Ok(None); }
        Ok(Some(self.tokens.seal_claim(&ClaimEvidence {
            scope: rtdb_keys::claims::claim_scope(selected.basis),
            footprint: Default::default(),
        }).await?))
    }

    #[cfg(test)]
    async fn open_view(&self, reply: Arc<CapturedHead>, source: &QuerySource, track: bool) -> Result<QueryView> {
        let admitted = self.admit_read(&reply, source).await?;
        self.open_admitted(reply, admitted, source, track).await
    }

    async fn open_admitted(&self, reply: Arc<CapturedHead>, admitted: AdmittedRead, source: &QuerySource, track: bool) -> Result<QueryView> {
        let AdmittedRead { selected, custody_scan } = admitted;
        let snapshot = cut::read(&reply, selected, &source.reads).await?;
        drop(reply);
        let claim = self.view_claim(selected, track).await?;
        Ok(QueryView {
            snapshot, cut: selected, claim, custody_groups: BTreeSet::new(),
            custody_contributors: Some(BTreeSet::new()), scoped_source_basis: None, label_filter: None, custody_scan,
            key_generation: None,
        })
    }

    async fn custody_head(&self, cancellation: &CancellationToken) -> Result<CapturedHead> {
        self.serve(async {
            cancellation.run_until_cancelled(async {
                self.current_head().await
            }).await.ok_or_else(interrupted)?
        }).await
    }

    pub async fn replay_follower(&self) -> Result<()> {
        self.current_head().await.map(drop)
    }

    /// The log stream number of this database when this node is its writer.
    pub async fn written_stream(&self) -> Option<u128> {
        self.handle.written_stream().await
    }

    pub async fn local_writer_epoch(&self) -> Option<u64> {
        self.handle.local_writer_epoch().await
    }

    pub async fn watch_applied(&self) -> AppliedProgress {
        self.handle.watch_applied().await
    }

    pub async fn is_writer(&self) -> bool {
        self.handle.is_writer().await
    }
}

impl Attachment {
    pub fn database_id(&self) -> [u8; 16] {
        self.database_id
    }

    pub fn capability_scope(&self) -> Option<(&str, &[u8])> {
        self.capability_scope.as_ref().map(|(pool, key)| (pool.as_str(), key.as_slice()))
    }

    pub fn authorize_provisioned(&self, principal: Option<&str>) -> Result<()> {
        if self.access.as_ref().is_none_or(|access| access.admits(principal)) {
            return Ok(());
        }
        Err(Anomaly::new(rtdb_value::error::AnomalyCategory::Forbidden, "xtdb.authz/database-not-granted",
            "The authenticated principal has no grant for this database"))
    }

    pub fn files(&self) -> &DatabaseFiles { &self.storage }

    pub fn read_tokens(&self) -> ReadTokens { self.tokens.clone() }

    pub fn query(&self) -> QueryPort<'_> { QueryPort(self) }

    pub fn write(&self) -> WritePort<'_> { WritePort(self) }

    pub fn feed(&self) -> FeedPort<'_> { FeedPort(self) }

    pub fn store(&self) -> StorePort<'_> { StorePort(self) }

    pub fn custody(&self) -> CustodyPort<'_> { CustodyPort(self) }

    pub fn lifecycle(&self) -> LifecyclePort<'_> { LifecyclePort(self) }

    pub fn health(&self) -> HealthPort<'_> { HealthPort(self) }
}

#[derive(Clone, Copy)]
pub struct QueryPort<'a>(&'a Attachment);

#[derive(Clone, Copy)]
pub struct WritePort<'a>(&'a Attachment);

#[derive(Clone, Copy)]
pub struct FeedPort<'a>(&'a Attachment);

#[derive(Clone, Copy)]
pub struct StorePort<'a>(&'a Attachment);

#[derive(Clone, Copy)]
pub struct CustodyPort<'a>(&'a Attachment);

#[derive(Clone, Copy)]
pub struct LifecyclePort<'a>(&'a Attachment);

#[derive(Clone, Copy)]
pub struct HealthPort<'a>(&'a Attachment);

impl QueryPort<'_> {
    pub async fn open(
        &self, source: QuerySource, track: bool, now: Timestamp, cancellation: &CancellationToken,
    ) -> Result<QueryView> {
        self.0.open_query_view(source, track, now, cancellation).await
    }

    pub async fn head(&self, at: At, now: Timestamp, cancellation: &CancellationToken) -> Result<QueryHead> {
        self.0.open_query_head(at, now, cancellation).await
    }

    pub async fn check_read_delivery(&self, _generation: Option<u64>, groups: &BTreeSet<CustodyGroupId>, cancellation: &CancellationToken) -> Result<()> {
        self.release_read(None, groups, cancellation).await.map(drop)
    }

    pub async fn check_erased_since(&self, basis: &InflightBasis, cancellation: &CancellationToken) -> Result<()> {
        cancellation.run_until_cancelled(async {
            let head = self.0.current_head().await?;
            self.0.handle.check_erased_since(&head, basis).await
        }).await.ok_or_else(interrupted)?
    }

    pub async fn release_read(
        &self, _generation: Option<u64>, groups: &BTreeSet<CustodyGroupId>, cancellation: &CancellationToken,
    ) -> Result<Option<rtdb_keys::plaintext_delivery::ReleasePermit>> {
        cancellation.run_until_cancelled(async {
            let admitted = self.0.writer_gate.enter()?;
            let started = self.0.runtime_now();
            if !groups.is_empty() {
                let head = self.0.current_head().await?;
                self.0.tokens.custody_keys().check_delivery(&head, groups).await?;
            }
            Ok(admitted.map(|hold| rtdb_cell::database_handle::delivery::release_permit(started, hold, self.0.clock)))
        }).await.ok_or_else(interrupted)?
    }
}

impl HealthPort<'_> {
    pub fn status(&self) -> AttachmentHealth {
        self.0.handle.status()
    }

    pub async fn finish_block(&self) -> Result<bool> {
        self.0.serve(self.0.handle.finish_block()).await
    }
}

impl FeedPort<'_> {
    pub async fn changes(
        &self,
        request: Changes,
        cancellation: &CancellationToken,
    ) -> Result<ChangePage> {
        self.0.serve(async {
            request.require_limit()?;
            let request = &request;
            if let Some(reads) = self.0.handle.shard_reads().await? {
                // Any shard's progress wakes the poll: home's applied position, or a shard writer applying a version.
                let reads = &reads;
                let watch = async move { self.0.watch_applied().await.with_shards(reads.readers.values().cloned()) };
                return request.poll_attachment(watch, || self.0.runtime_now(), cancellation, interrupted,
                    || async move { self.merged_changes(reads, request).await }).await;
            }
            request.poll_attachment(self.0.watch_applied(), || self.0.runtime_now(), cancellation, interrupted, || async move {
                let head = self.0.current_head().await?;
                let mut page = change_page(self.0.change_source(&head), request).await?;
                if let Some(scan) = CustodyScan::at(&head, self.0.tokens.custody_keys()) {
                    scan.open_changes(&mut page).await?;
                }
                Ok(page)
            }).await
        }).await
    }

    /// A page of the feed of a database this node writes across shards (SHARD-v1 §4): every shard's stream read at one
    /// version `v_r`, home's first, each contributing above the version it was born at, merged by version under
    /// version cursors, which resume across a split and a merge alike.
    async fn merged_changes(&self, reads: &sharded_read::ShardReads, request: &Changes) -> Result<ChangePage> {
        let fresh = reads.fresh(&reads.every_shard(), None).await?;
        let heads: Vec<(u64, CapturedHead)> = fresh.heads.into_iter()
            .map(|part| (reads.born(part.shard).0, CapturedHead::from(part.head))).collect();
        let streams: Vec<StreamFeed<'_>> = heads.iter()
            .map(|(born, head)| StreamFeed { source: self.0.change_source(head), born: *born, complete: fresh.version.0 })
            .collect();
        let mut page = merged_change_page(&streams, request).await?;
        if let Some(scan) = heads.first().and_then(|(_, home)| CustodyScan::at(home, self.0.tokens.custody_keys())) {
            scan.open_changes(&mut page).await?;
        }
        Ok(page)
    }

    pub async fn changes_with_delivery(
        &self, request: Changes, context: crate::StatementRead, cancellation: &CancellationToken,
    ) -> Result<(ChangePage, crate::StatementRead)> {
        let context = context.with_plaintext();
        let page = context.0.reading(self.changes(request, cancellation)).await?;
        Ok((page, context))
    }
}

impl WritePort<'_> {
    pub async fn transact(
        &self,
        request: OrderedTransaction,
        cancellation: &CancellationToken,
    ) -> Result<OrderedReceipt> {
        cancellation.run_until_cancelled(self.0.serve(async {
            request.ordinary()?;
            self.0.handle.transact(request).await
        })).await.ok_or_else(interrupted)?
    }

    pub async fn transact_at_epoch(
        &self, request: OrderedTransaction, epoch: u64, expiry: Timestamp, cancellation: &CancellationToken,
    ) -> Result<OrderedReceipt> {
        self.0.serve(async {
            cancellation.run_until_cancelled(self.0.handle.transact_at_epoch(request, epoch, expiry))
                .await.ok_or_else(interrupted)?
        }).await
    }

    pub async fn tx_status(&self, key: &[u8], cancellation: &CancellationToken) -> Result<OrderedReceipt> {
        self.0.serve(async {
            cancellation.run_until_cancelled(async {
                self.0.handle.tx_status(key).await
            }).await.ok_or_else(interrupted)?
        }).await
    }

    /// The receipt under `key` its request anchored at `anchor`, read at the shard owning that place (SHARD-v1 §7).
    pub async fn tx_status_at(
        &self, key: &[u8], anchor: rtdb_value::id::Place, cancellation: &CancellationToken,
    ) -> Result<OrderedReceipt> {
        self.0.serve(async {
            cancellation.run_until_cancelled(async {
                self.0.handle.tx_status_at(key, anchor).await
            }).await.ok_or_else(interrupted)?
        }).await
    }

    /// The receipt under `key` its request anchored at the place a client's `anchor` names (SHARD-v1 §7, native
    /// `TxStatus`): the place is keyed by the database's lineage, then read as [`Self::tx_status_at`].
    pub async fn tx_status_anchored(
        &self, key: &[u8], anchor: &rtdb_tx::transaction_api::request::Anchor, cancellation: &CancellationToken,
    ) -> Result<OrderedReceipt> {
        self.0.serve(async {
            cancellation.run_until_cancelled(async {
                self.0.handle.tx_status_anchored(key, anchor).await
            }).await.ok_or_else(interrupted)?
        }).await
    }

    pub fn features(&self) -> &'static [&'static str] { self.0.handle.write_features() }

    pub async fn order_store_writer(
        &self, command: rtdb_cell::database_handle::store_writer::StoreWriterCommand, database: [u8; 16],
        memory: Arc<MemoryReservation>, cancellation: &CancellationToken,
    ) -> Result<rtdb_cell::database_handle::store_writer::StoreWriterSettlement> {
        self.transact(command.transaction(database, memory), cancellation).await.map(Into::into)
    }
}

#[async_trait]
impl Writer for WritePort<'_> {
    async fn transact(&self, request: OrderedTransaction, cancellation: &CancellationToken) -> Result<OrderedReceipt> {
        self.transact(request, cancellation).await
    }

    async fn tx_status(&self, key: &[u8], cancellation: &CancellationToken) -> Result<OrderedReceipt> {
        self.tx_status(key, cancellation).await
    }

    async fn tx_status_at(&self, key: &[u8], anchor: rtdb_value::id::Place, cancellation: &CancellationToken) -> Result<OrderedReceipt> {
        self.tx_status_at(key, anchor, cancellation).await
    }
}

impl WritePort<'_> {
    pub async fn managed_workload(&self, request: managed_workload::Request,
                              cancellation: &CancellationToken) -> Result<managed_workload::Reply> {
        self.0.serve(async {
            cancellation.run_until_cancelled(self.0.handle.workload(request)).await.ok_or_else(interrupted)?
        }).await
    }

    pub async fn managed_appointment_ready(&self, appointment: &managed_workload::ManagedAppointment) -> Result<bool> {
        self.0.handle.managed_appointment_ready(appointment).await
    }

    pub async fn managed_appointment_status(
        &self, appointment: &managed_workload::ManagedAppointment, key: &[u8], cancellation: &CancellationToken,
    ) -> Result<OrderedReceipt> {
        self.0.serve(async {
            cancellation.run_until_cancelled(async {
                self.0.handle.managed_appointment_status(appointment, key).await
            }).await.ok_or_else(interrupted)?
        }).await
    }
}

impl QueryPort<'_> {
    pub async fn query_workload_root(
        &self, source: QuerySource, cut: WorkloadReadCut, now: Timestamp, cancellation: &CancellationToken,
    ) -> Result<QueryView> {
        self.0.serve(async {
            cancellation.run_until_cancelled(async {
                let head = self.0.current_head().await?;
                if head.has_label_history() || cut.basis.database_id() != self.0.database_id {
                    return Err(workload_denied());
                }
                let basis = match source.at {
                    At::Exactly(basis) if basis.database_id() == self.0.database_id && basis <= cut.basis => basis,
                    At::AtLeast(basis) if basis.database_id() == self.0.database_id && basis <= cut.basis => cut.basis,
                    At::Linearizable => cut.basis,
                    _ => return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb/basis-ahead",
                        "The requested basis is outside the admitted writer cut").with_kind(AnomalyKind::BasisAhead)),
                };
                let selected = rtdb_cell::database_handle::read_capture::exact(&head, &self.0.storage, basis).await?;
                let snapshot = cut::read(&head, selected, &source.reads).await?;
                Ok(QueryView {
                    snapshot,
                    cut: selected,
                    claim: None,
                    custody_groups: cut.custody_groups.clone().unwrap_or_default(),
                    custody_contributors: Some(BTreeSet::new()),
                    scoped_source_basis: None, label_filter: None,
                    custody_scan: CustodyScan::at(&head, self.0.tokens.custody_keys()),
                    key_generation: None,
                })
            }).await.ok_or_else(interrupted)?
        }).await
    }
}

impl FeedPort<'_> {
    pub async fn watch_applied(&self) -> AppliedProgress {
        self.0.watch_applied().await
    }

    pub async fn changes_workload_root(
        &self, mut request: Changes, cut: Basis, cancellation: &CancellationToken,
    ) -> Result<ChangePage> {
        self.0.serve(async {
            cancellation.run_until_cancelled(async {
                let head = self.0.current_head().await?;
                if head.has_label_history() || cut.database_id() != self.0.database_id
                    || head.feeds_custody_tables(&request.tables)
                {
                    return Err(workload_denied());
                }
                if request.after.is_some_and(|after| after.position() > cut.position()) {
                    return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb/change-basis-ahead",
                        "The changes cursor is beyond the admitted writer cut"));
                }
                let until = request.until;
                request.until = Some(until.map_or(cut, |until| until.min(cut)));
                let mut page = change_page(self.0.change_source(&head), &request).await?;
                if until.is_some_and(|until| until > cut) { page.complete = false; }
                Ok(page)
            }).await.ok_or_else(interrupted)?
        }).await
    }
}

#[async_trait]
impl AdapterReader for Attachment {
    async fn adapter_read(
        &self, ranges: Vec<crate::feeds::AdapterRange>, at: Option<u64>, evidence: crate::feeds::AdapterReadEvidence, cancellation: &CancellationToken,
    ) -> Result<(crate::feeds::AdapterRows, Arc<dyn crate::feeds::AdapterReadDelivery>)> {
        use crate::feeds::{AdapterReadEvidence::{self, Digest, Exact}, read_adapter_ranges_at};
        self.serve(async {
            let (rows, view) = cancellation.run_until_cancelled(
                self.handle.protected_answer(Arc::clone(&self.memory), |head| async move {
                    let cut = rtdb_cell::database_handle::ordered_reads::adapter_read_cut(&head, &self.storage, at).await?;
                    let register = match at {
                        Some(position) => head.census_register_at(position).clone(),
                        None => head.census_register().clone(),
                    };
                    let position = cut.basis.position();
                    let (frame_digest, exact_seal) = if position == 0 {
                        (None, None)
                    } else {
                        match evidence {
                            AdapterReadEvidence::None => (None, None),
                            Digest => (Some(self.handle.adapter_frame_digest(position).await?), None),
                            Exact => self.handle.adapter_cut_evidence(position).await?
                                .map_or((None, None), |(digest, seal)| (Some(digest), Some(seal))),
                        }
                    };
                    let rows = read_adapter_ranges_at(&head, &self.storage, &ranges, cut, register).await?;
                    Ok::<_, Anomaly>(crate::feeds::AdapterRows { frame_digest, exact_seal, ..rows })
                }),
            ).await.ok_or_else(interrupted)??;
            Ok((rows, view as Arc<dyn crate::feeds::AdapterReadDelivery>))
        }).await
    }

    async fn adapter_changes(
        &self, request: crate::feeds::AdapterChangesRequest, _cancellation: &CancellationToken,
    ) -> Result<crate::feeds::AdapterChanges> {
        self.serve(async {
            let head = self.current_head().await?;
            crate::feeds::read_adapter_changes(&head, &self.storage, &request).await
        }).await
    }

    async fn adapter_wait_applied(&self, observed: u64, cancellation: &CancellationToken) -> Result<()> {
        cancellation.run_until_cancelled(async {
            let mut applied = self.handle.watch_applied().await;
            loop {
                applied.mark_seen();
                if self.current_head().await?.cut().basis.position() > observed { return Ok(()); }
                applied.changed(self.runtime_now() + Duration::from_secs(30)).await?;
            }
        }).await.unwrap_or_else(|| Err(Anomaly::new(AnomalyCategory::Interrupted, "xtdb/operation-cancelled", "Operation was cancelled")))
    }
}

impl crate::AdapterAttachment for Attachment {
    fn database_id(&self) -> [u8; 16] { self.database_id }
    fn adapter(&self) -> &dyn Adapter { self }
}

#[async_trait]
impl Adapter for Attachment {
    async fn adapter_writer(&self, _cancellation: &CancellationToken) -> Result<rtdb_tx::adapter_request::AdapterWriter> {
        self.serve(async { self.handle.adapter_writer().await }).await
    }

    async fn adapter_submit(
        &self, epoch: u64, principal: [u8; 32], submit: rtdb_tx::adapter_request::Submit, seal: rtdb_tx::adapter_request::SubmitSeal,
        grant_expiry: Option<Timestamp>, cancellation: &CancellationToken,
    ) -> Result<(rtdb_tx::adapter_request::AdapterReceipt, Option<rtdb_log::writer_seal::WriterSeal>)> {
        self.serve(async {
            cancellation.run_until_cancelled(self.handle.adapter_submit(epoch, principal, submit, seal, grant_expiry))
                .await.ok_or_else(interrupted)?
        }).await
    }

    async fn adapter_handoff(&self, from_epoch: Option<u64>, _cancellation: &CancellationToken) -> Result<rtdb_tx::adapter_request::AdapterHandoff> {
        self.serve(async { self.handle.adapter_handoff(from_epoch).await }).await
    }

    async fn adapter_tip_seal(&self, cancellation: &CancellationToken) -> Result<Option<rtdb_log::writer_seal::WriterSeal>> {
        self.serve(async {
            cancellation.run_until_cancelled(async { self.handle.adapter_tip_seal().await })
                .await.ok_or_else(interrupted)?
        }).await
    }

    async fn adapter_exact_seal(&self, position: u64, cancellation: &CancellationToken) -> Result<Option<rtdb_log::writer_seal::WriterSeal>> {
        self.serve(async {
            cancellation.run_until_cancelled(self.handle.adapter_exact_seal(position)).await.ok_or_else(interrupted)?
        }).await
    }

    async fn adapter_scope(&self, writer_epoch: u64, pool: Option<&str>) -> Result<()> {
        self.handle.adapter_scope(writer_epoch, pool).await
    }
}

impl StorePort<'_> {
    pub async fn admits_timed_append(&self) -> bool {
        self.0.handle.admits_timed_append().await
    }

    pub async fn append_timed_store(
        &self, request: TimedStoreRequest, cancellation: &CancellationToken,
    ) -> Result<TimedStoreReceipt> {
        self.0.serve(async {
            cancellation.run_until_cancelled(self.0.handle.append_timed_store(request))
                .await.ok_or_else(interrupted)?
        }).await
    }
}

#[async_trait]
impl AdapterLifecycle for Attachment {
    async fn hold_feed(&self, name: String, after: u64, until: Timestamp, _cancellation: &CancellationToken) -> Result<rtdb_value::coord::TimedCut> {
        self.serve(async { self.handle.hold_feed(&name, after, until).await }).await
    }

    async fn release_pin(&self, name: String, _cancellation: &CancellationToken) -> Result<()> {
        self.serve(async { self.maintenance().release_pin(&name).await }).await
    }

    async fn erase_rows(&self, request: rtdb_tx::adapter_erase::EraseRows, _cancellation: &CancellationToken) -> Result<rtdb_tx::adapter_erase::ErasedRows> {
        self.serve(async { self.handle.erase_rows(request).await }).await
    }

}

impl LifecyclePort<'_> {
    pub async fn orders_writes(&self) -> bool {
        self.0.serve(async { Ok(self.0.is_writer().await) }).await.unwrap_or(false)
    }

    pub async fn store_version_hold(
        &self, reader: [u8; 32], request: StoreVersionHoldRequest, cancellation: &CancellationToken,
    ) -> Result<StoreVersionHoldReply> {
        cancellation.run_until_cancelled(self.0.serve(self.0.handle.store_version_hold(reader, request)))
            .await.ok_or_else(interrupted)?
    }

    pub async fn publish_store_purge_floor(
        &self, since: Basis, keep_from: u64, retention_micros: i64, reads: Vec<KeyRange>, writer: StoreWriterClaim,
        memory: Arc<MemoryReservation>, cancellation: &CancellationToken,
    ) -> Result<()> {
        cancellation.run_until_cancelled(self.0.serve(
            self.0.handle.publish_store_purge_floor(since, keep_from, retention_micros, reads, writer, memory),
        )).await.ok_or_else(interrupted)?
    }

    pub async fn reclaim_keys(&self, cancellation: &CancellationToken) -> Result<Vec<CustodyGroupId>> {
        self.0.serve(async {
            cancellation.run_until_cancelled(async {
                self.0.handle.reclaim_keys().await
            }).await.ok_or_else(interrupted)?
        }).await
    }
}

impl StorePort<'_> {
    pub async fn read_store(
        &self, read: StoreRead, at: At, _now: Timestamp, cancellation: &CancellationToken,
    ) -> Result<StorePage> {
        self.0.serve(async {
            cancellation.run_until_cancelled(async {
                let head = self.0.head_for(at).await?;
                require_unlabelled_store(&head)?;
                let selected = rtdb_cell::database_handle::read_capture::resolve(&head, &self.0.storage, at).await?;
                self.0.handle.require_store_basis_retained(selected.basis).await?;
                store_page(&head, &self.0.storage, selected, &read).await
            }).await.ok_or_else(interrupted)?
        }).await
    }

    pub async fn check_local_store_basis(&self, basis: Basis, ranges: &[KeyRange], cancellation: &CancellationToken, turn: Option<&StoreReadTurn>) -> Result<()> {
        self.0.serve(async {
            cancellation.run_until_cancelled(async {
                self.0.handle.check_local_store_basis(basis, ranges, turn).await
            }).await.ok_or_else(interrupted)?
        }).await
    }

    pub async fn enter_local_store_read(&self, at: At, cancellation: &CancellationToken) -> Result<StoreReadTurn> {
        self.0.serve(async {
            cancellation.run_until_cancelled(async {
                self.0.handle.enter_local_store_read(at).await
            }).await.ok_or_else(interrupted)?
        }).await
    }

    pub async fn enter_local_store_watch(&self, after: Basis, cancellation: &CancellationToken) -> Result<StoreReadTurn> {
        self.0.serve(async {
            cancellation.run_until_cancelled(async {
                self.0.handle.enter_local_store_watch(after).await
            }).await.ok_or_else(interrupted)?
        }).await
    }

    pub async fn enter_held_store_read(
        &self, at: At, retention_window: bool, reader: [u8; 32], hold: StoreVersionHoldKey, receiver: rtdb_store::hold::StoreWatchReceiver, cancellation: &CancellationToken,
    ) -> Result<StoreReadTurn> {
        cancellation.run_until_cancelled(self.0.serve(self.0.handle.enter_held_store_read(at, retention_window, reader, hold, receiver)))
            .await.ok_or_else(interrupted)?
    }

    pub async fn enter_held_store_watch(
        &self, after: Basis, reader: [u8; 32], hold: StoreVersionHoldKey, receiver: rtdb_store::hold::StoreWatchReceiver, cancellation: &CancellationToken,
    ) -> Result<StoreReadTurn> {
        cancellation.run_until_cancelled(self.0.serve(self.0.handle.enter_held_store_watch(after, reader, hold, receiver)))
            .await.ok_or_else(interrupted)?
    }

    pub async fn store_sizes(&self, epoch: Option<u64>, now: Timestamp, cancellation: &CancellationToken) -> Result<StoreSizes> {
        self.0.serve(async {
            cancellation.run_until_cancelled(async {
                let head = self.0.current_head().await?;
                store_size_snapshot(&head, &self.0.storage).await
            }).await.ok_or_else(interrupted)?
        }).await
    }

    pub async fn watch_store(&self, watch: &StoreWatch, cancellation: &CancellationToken) -> Result<StoreWatchResult> {
        self.0.store_watch(watch, cancellation).await
    }

    pub async fn changed_store_keys(&self, changes: &StoreChanges, cancellation: &CancellationToken) -> Result<StoreChangedKeys> {
        self.0.store_changed_keys(changes, cancellation).await
    }

    pub async fn read_store_batch(
        &self, reads: &mut (dyn ExactSizeIterator<Item = StoreRead> + Send),
        mut at: At, now: Timestamp, cancellation: &CancellationToken,
    ) -> Result<Vec<StorePage>> {
        let mut pages = Vec::with_capacity(reads.len());
        for read in reads {
            let page = self.read_store(read, at, now, cancellation).await?;
            at = At::Exactly(page.cut.basis);
            pages.push(page);
        }
        Ok(pages)
    }

    pub async fn read_store_batch_in_turn(
        &self, reads: &mut (dyn ExactSizeIterator<Item = StoreRead> + Send),
        at: At, now: Timestamp, retained: Option<StoreReadTurn>, cancellation: &CancellationToken,
    ) -> Result<(Vec<StorePage>, StoreReadTurn)> {
        let hold = match retained {
            Some(turn) => turn,
            None => self.enter_local_store_read(at, cancellation).await?,
        };
        let at = At::Exactly(hold.basis());
        let pages = self.read_store_batch(reads, at, now, cancellation).await?;
        Ok((pages, hold))
    }

    pub async fn watch_store_in_turn(
        &self, watch: &mut StoreWatch, turn: Option<&StoreReadTurn>, cancellation: &CancellationToken,
    ) -> Result<StoreWatchResult> {
        if let Some(turn) = turn.filter(|turn| turn.delivery_deadline().is_some()) {
            self.check_local_store_basis(watch.after, &watch.ranges, cancellation, Some(turn)).await?;
            watch.deadline = turn.bound_watch_deadline(watch.deadline)?;
        }
        self.watch_store(watch, cancellation).await
    }
}

#[async_trait]
impl CustodyOrdering for Attachment {
    fn database_id(&self) -> [u8; 16] { self.database_id() }

    async fn query(&self, source: QuerySource, track: bool, now: Timestamp, cancellation: &CancellationToken) -> Result<QueryView> {
        self.open_query_view(source, track, now, cancellation).await
    }

    async fn check_read_delivery(&self, _generation: Option<u64>, groups: &BTreeSet<CustodyGroupId>, cancellation: &CancellationToken) -> Result<()> {
        QueryPort(self).release_read(None, groups, cancellation).await.map(drop)
    }

    async fn current_custody(&self, cancellation: &CancellationToken) -> Result<CapturedHead> {
        self.custody_head(cancellation).await
    }

    fn custody_read_resources(&self) -> (&DatabaseFiles, &Arc<MemoryBudget>) {
        (&self.storage, &self.memory)
    }

    async fn submit_custody_release(&self, command: TrustedCustodyCommand, cancellation: &CancellationToken) -> Result<OrderedReceipt> {
        self.serve(async {
            let request = rtdb_cell::database_handle::transaction::custody_command(command)?;
            cancellation.run_until_cancelled(self.handle.submit_response(request)).await.ok_or_else(interrupted)?
        }).await
    }

    async fn check_custody_release_delivery(&self, groups: &BTreeSet<CustodyGroupId>, writer: &CustodyWriterFence,
                                            _generation: Option<u64>, cancellation: &CancellationToken) -> Result<()> {
        self.serve(async {
            cancellation.run_until_cancelled(async {
                let head = self.current_head().await?;
                self.tokens.custody_keys().check_release(&head, groups).await?;
                crate::custody::release::check_release_cut(self, &head, writer, groups, rtdb_auth::Clock::now(&self.clock), cancellation).await
            }).await.ok_or_else(interrupted)?
        }).await
    }

    async fn original_custody_receipt(&self, key: &[u8], basis: Basis, cancellation: &CancellationToken) -> Result<OrderedReceipt> {
        self.serve(async {
            cancellation.run_until_cancelled(async {
                self.handle.original_custody_receipt(key, basis).await
            }).await.ok_or_else(interrupted)?
        }).await
    }

    async fn original_writer_receipt(&self, key: &[u8], basis: Basis, cancellation: &CancellationToken) -> Result<OrderedReceipt> {
        self.serve(async {
            cancellation.run_until_cancelled(async {
                self.handle.original_writer_receipt(key, basis).await
            }).await.ok_or_else(interrupted)?
        }).await
    }
}

impl<'a> CustodyPort<'a> {
    pub fn holds_rows(&self) -> bool { self.0.handle.supports_row_custody() }

    pub async fn current_custody(&self, cancellation: &CancellationToken) -> Result<CapturedHead> {
        self.0.current_custody(cancellation).await
    }

    pub(crate) fn attachment(&self) -> &'a Attachment { self.0 }
}

impl StorePort<'_> {
    pub async fn store_writer_handoff_receipt(&self, handoff: StoreWriterHandoff, cancellation: &CancellationToken) -> Result<rtdb_cell::database_handle::store_writer::StoreWriterSettlement> {
        self.0.serve(async {
            cancellation.run_until_cancelled(async {
                self.0.handle.store_writer_handoff_receipt(handoff).await
            }).await.ok_or_else(interrupted)?
        }).await
    }
}

impl QueryPort<'_> {
    pub async fn query_scoped(&self, source: QuerySource, track: bool, now: Timestamp,
                          scope: &ServingScope, cancellation: &CancellationToken) -> Result<QueryView> {
        self.0.serve(async {
            cancellation.run_until_cancelled(async {
                let deadline = self.0.runtime_now() + Duration::from_secs(30);
                let mut applied = self.0.handle.watch_applied().await;
                loop {
                    applied.mark_seen();
                    let head = self.0.current_head().await?;
                    match scope.query(&head, &self.0.storage, &self.0.memory, source.clone(), now).await {
                        Ok((view, raw)) => {
                            let claim = if track {
                                Some(self.0.tokens.seal_scoped_claim(raw, &scope.labels).await?)
                            } else {
                                None
                            };
                            return Ok(QueryView {
                                snapshot: view.snapshot, cut: view.cut, claim,
                                custody_groups: BTreeSet::new(), custody_contributors: Some(BTreeSet::new()),
                                scoped_source_basis: Some(raw), label_filter: Some(view.labels),
                                custody_scan: None, key_generation: None,
                            });
                        }
                        Err(error) if error.is(AnomalyKind::BasisAhead) && self.0.runtime_now() < deadline => {
                            drop(head);
                            applied.changed(deadline).await?;
                        }
                        Err(error) => return Err(error),
                    }
                }
            }).await.ok_or_else(interrupted)?
        }).await
    }
}

impl WritePort<'_> {
    pub async fn transact_scoped(&self, request: OrderedTransaction, scope: ServingScope,
                             cancellation: &CancellationToken) -> Result<OrderedReceipt> {
        cancellation.run_until_cancelled(self.0.serve(async {
            request.ordinary()?;
            self.0.handle.transact_scoped(request, scope.labels, scope.receipt_namespace).await
        })).await.ok_or_else(interrupted)?
    }

    pub async fn tx_status_scoped(&self, key: &[u8], scope: &ServingScope,
                              cancellation: &CancellationToken) -> Result<OrderedReceipt> {
        self.0.serve(async {
            cancellation.run_until_cancelled(async {
                self.0.handle.tx_status_scoped(key, &scope.labels, scope.receipt_namespace).await
            }).await.ok_or_else(interrupted)?
        }).await
    }
}

impl FeedPort<'_> {
    pub async fn changes_scoped(&self, request: Changes, scope: &ServingScope,
                            cancellation: &CancellationToken) -> Result<ChangePage> {
        self.0.serve(async {
            let request = &request;
            request.poll_attachment(self.0.watch_applied(), || self.0.runtime_now(), cancellation, interrupted, || async move {
                let head = self.0.current_head().await?;
                let mut page = scope.changes(self.0.change_source(&head), request).await?;
                if let Some(scan) = CustodyScan::at(&head, self.0.tokens.custody_keys()) {
                    scan.open_changes(&mut page).await?;
                }
                Ok(page)
            }).await
        }).await
    }
}

fn interrupted() -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Interrupted,
        "rtdb/request-cancelled",
        "The request was cancelled",
    )
}

impl Attachment {
    /// Refuses unless this node's state covers every commit now.
    pub async fn confirm_linearizable(&self) -> Result<()> {
        self.handle.confirm_linearizable().await
    }

    async fn linearizable_head(&self) -> Result<CapturedHead> {
        self.handle.linearizable_head().await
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
    use rtdb_fold_persisted::meta::erase_inflight::ERASED_SINCE_BASIS;
    use rtdb_store::ObjectStore as _;
    use std::sync::atomic::{AtomicI64, Ordering};
    use rtdb_writer::{JobDispatcher, JobPacing, MultiDatabase};

    use rtdb_tx::transaction_api::TRANSACT_REQUIRES;
    use rtdb_query::{CatalogSnapshot, DatabaseSnapshot, PreparedQuery, QueryContext, QueryOptions};
    use rtdb_tx::transact::{Cell, Op, Row, Transact, Window};
    use rtdb_tx::transaction_api::settlement::Outcome;
    use rtdb_value::{id::EntityId, time::Interval, ordered::StructFields, value::Value};
    use uuid::Uuid;

    use super::*;
    use rtdb_testkit::placed::{FixedWitnesses, TestCell};
    use crate::cut::Reads;
    use crate::{feeds::{ChangeImages, ChangeKind}};

    fn write(key: u8, title: &str, before: Option<Timestamp>) -> Transact {
        Transact {
            custody_request_digest: None,
            request_memory: None, anchor: Default::default(),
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
        let catalog = CatalogSnapshot::new("xtdb", std::collections::BTreeMap::from([("xtdb".into(), DatabaseSnapshot::new(vec![view.snapshot.into_engine_read()], Arc::clone(&cell.buffers), rtdb_query::open_source))]), false).unwrap();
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
    async fn an_owned_writer_gate_drains_after_read_delivery() {
        let cell = TestCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(1);
        cell.create(id).await;
        let writer = Attachment::new(DatabaseHandle::open(cell.writer(id, 1).await), Arc::clone(&cell.memory))
            .with_writer_gate();
        let groups = BTreeSet::new();
        let cancellation = CancellationToken::new();
        let permit = writer.query().release_read(None, &groups, &cancellation).await.unwrap().unwrap();

        let drain = writer.drain_writer();
        tokio::pin!(drain);
        assert!(futures::poll!(drain.as_mut()).is_pending());
        assert!(matches!(writer.query().release_read(None, &groups, &cancellation).await,
            Err(error) if error.code == "rtdb.multi/owned-writer-closing"));

        drop(permit);
        drain.await.unwrap();
    }

    #[tokio::test]
    async fn a_shared_writer_gate_remains_open_until_its_owner_closes_it() {
        let cell = TestCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(1);
        cell.create(id).await;
        let writer = Attachment::new(DatabaseHandle::open(cell.writer(id, 1).await), Arc::clone(&cell.memory));
        let groups = BTreeSet::new();
        let cancellation = CancellationToken::new();
        assert!(writer.query().release_read(None, &groups, &cancellation).await.unwrap().is_none());

        let gate = Arc::new(WriterWorkGate::default());
        let writer = Attachment { writer_gate: WriterGate::Shared(Arc::clone(&gate)), ..writer };
        assert!(writer.drain_writer().await.is_err());
        assert!(writer.query().release_read(None, &groups, &cancellation).await.unwrap().is_some());

        gate.close();
        assert!(matches!(writer.query().release_read(None, &groups, &cancellation).await,
            Err(error) if error.code == "rtdb.multi/owned-writer-closing"));
    }

    #[tokio::test]
    async fn a_scratch_database_stays_idle_through_its_derived_pass_and_refuses_writes() {
        let cell = TestCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(1);
        cell.create(id).await;
        let cancellation = CancellationToken::new();
        let writer = Attachment::new(DatabaseHandle::open(cell.writer(id, 1).await), Arc::clone(&cell.memory));
        writer.write().transact(write(1, "one", None).into(), &cancellation).await.unwrap();
        let scratch = Attachment::new(DatabaseHandle::open(cell.reader(id).await), Arc::clone(&cell.memory));

        scratch.handle().build_derived(&[], &cancellation).await.unwrap();
        assert_eq!(scratch.write().transact(write(2, "two", None).into(), &cancellation).await.unwrap_err().code, "rtdb/no-writer");
        scratch.handle().build_derived(&[], &cancellation).await.unwrap();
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
        let scratch = Attachment::new(DatabaseHandle::open(cell.reader(id).await), Arc::clone(&cell.memory));
        let tls = rustls::ClientConfig::builder_with_provider(Arc::new(rustls::crypto::aws_lc_rs::default_provider()))
            .with_safe_default_protocol_versions().unwrap().with_root_certificates(rustls::RootCertStore::empty()).with_no_client_auth();
        let dispatcher = Arc::new(JobDispatcher::new(cell.storage().clone(), Arc::new(NoWorkers), Arc::new(tls)));
        let pacing = JobPacing { every: Duration::from_secs(30), backstop: Duration::from_secs(600) };
        assert_eq!(scratch.handle().run_jobs(dispatcher, pacing, Default::default()).await.unwrap_err().code, "rtdb/no-writer");
    }

    #[tokio::test]
    async fn store_close_fences_delivery_until_the_writer_tick_scans_every_route() {
        use rtdb_store::read::Projection;
        use rtdb_fold_persisted::store::{closure_fence::SCAN_PROGRESS};
        use rtdb_store::writer::StoreWriterFence;
        use rtdb_store::append::StoreWrite;
        use rtdb_tx::transact::{ClosureRoute, FactClosePolicy, Guard, LogicalFactId, StoreAddressClose, StoreAppend, StoreClose, StoreFactClose};

        let cell = TestCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(1);
        cell.create(id).await;
        let memory = Arc::clone(&cell.memory);
        let writer = Attachment::new(DatabaseHandle::open(cell.writer(id, 1).await), Arc::clone(&memory));
        let follower = Arc::new(Attachment::new(DatabaseHandle::open(cell.reader(id).await), Arc::clone(&memory)));
        let cancellation = CancellationToken::new();
        let database_id = writer.database_id();
        let fence = StoreWriterFence { epoch: 1, writer: Some([2; 16]) };
        let claim = [3; 16];
        let generation = writer.write().transact(Transact::claim_store_writer(database_id, fence, claim).into(), &cancellation)
            .await.unwrap().basis.position();
        let request = |key, op| Transact {
            key: vec![key; 16], require: vec![], window: Window::default(),
            guards: vec![Guard::StoreWriterGeneration { database_id, fence, generation, claim }],
            ops: vec![op], otherwise: vec![], requires: vec![], custody_request_digest: None, request_memory: None, anchor: Default::default(),
        };
        let route = ClosureRoute { partition: [4; 16], world: [0; 16], relation: [5; 16] };
        let key = [&[0, 16][..], &route.partition, &[17, 1]].concat();
        let point = |key: &[u8]| KeyRange { start: key.to_vec(), end: Some([key, &[0]].concat()) };
        let range = point(&key);
        let disjoint = point(&[&[0, 16][..], &[9; 16], &[17, 1]].concat());
        let read = StoreRead { range: range.clone(), after: None, limit: 1, projection: Projection::Values, filter: None, reverse: false };
        let empty = StoreAppend { writes: vec![], bounds: vec![], derives: vec![], window: Window::default(), alternative: None };
        let append = StoreAppend { writes: vec![StoreWrite { key, value: Some(vec![1]), key_stamp: None, value_stamp: None }], ..empty.clone() };
        let first = writer.write().transact(request(4, Op::Store(append)).into(), &cancellation).await.unwrap().basis;
        let assigned = follower.assign_follower().await.unwrap();
        let turn = writer.store().enter_local_store_read(At::Exactly(first), &cancellation).await.unwrap();
        let (page, delivery) = assigned.read_store(read, At::Exactly(first), Timestamp(10), &cancellation).await.unwrap();
        assert_eq!(page.entries[0].value.as_deref(), Some(&[1][..]));
        let close = StoreAddressClose { family_token: [6; 32], source: route, routes: vec![route], excluded_epochs: vec![], hold_window_micros: 120_000_000 };
        let fact_route = ClosureRoute { partition: [1; 16], ..route };
        let fact = StoreFactClose { logical_fact_id: LogicalFactId::try_from(format!("a1_{}", "A".repeat(64))).unwrap(),
            source: fact_route, routes: vec![fact_route],
            policy: FactClosePolicy::decode(br#"{"hold_window_micros":100,"canonical_label":"public","covering_member_tags":[]}"#).unwrap() };
        let closed = writer.write().transact(request(5, Op::StoreCloses {
            append: empty, closes: vec![StoreClose::Fact(fact), StoreClose::Address(close)],
        }).into(), &cancellation)
            .await.unwrap().basis;

        let stale = follower.handle.follower_head(&assigned.owner).await.unwrap().cut().basis;
        assert_eq!(stale, first);
        let err = assigned.check_store_delivery(&delivery, std::slice::from_ref(&range), &cancellation).await.unwrap_err();
        assert_eq!(err.code, "rtdb.store/derivative-building");
        assigned.check_store_delivery(&delivery, std::slice::from_ref(&disjoint), &cancellation).await.unwrap();
        let err = writer.store().check_local_store_basis(first, std::slice::from_ref(&range), &cancellation, Some(&turn)).await.unwrap_err();
        assert_eq!(err.code, "rtdb.store/derivative-building");
        let watch = StoreWatch { ranges: vec![range.clone()], after: first, deadline: Instant::now() };
        assert_eq!(writer.store().watch_store(&watch, &cancellation).await.unwrap_err().code, "rtdb.store/derivative-building");
        let changes = StoreChanges::new(vec![range], first, closed, None, 1).unwrap();
        assert_eq!(writer.store().changed_store_keys(&changes, &cancellation).await.err().unwrap().code, "rtdb.store/derivative-building");

        let scan_progress = |route: ClosureRoute| StoreRead {
            range: point(&[SCAN_PROGRESS, &route.partition, &route.world, &route.relation].concat()),
            after: None, limit: 1, projection: Projection::Keys, filter: None, reverse: false,
        };
        assert!(owes_closure(&writer).await);
        assert!(scan_until_idle(&writer).await > 0);
        let progress = writer.store().read_store(scan_progress(route), At::Latest, Timestamp(10), &cancellation).await.unwrap();
        let scanned_at = progress.entries[0].written;
        assert!(scanned_at > closed);
        let fact_progress = writer.store().read_store(scan_progress(fact_route), At::Latest, Timestamp(10), &cancellation).await.unwrap();
        assert!(!fact_progress.entries.is_empty());
        let progress_watch = StoreWatch { ranges: vec![scan_progress(route).range], after: closed, deadline: Instant::now() };
        let (replayed, _) = assigned.watch_store(&progress_watch, &cancellation).await.unwrap();
        assert_eq!(replayed.touched, Some(scanned_at));
        assert!(!owes_closure(&writer).await);
    }

    /// Claims a Store writer on `writer`, writes a key under each of two routes, and closes an address over both.
    async fn close_two_routes(writer: &Attachment) -> [rtdb_tx::transact::ClosureRoute; 2] {
        use rtdb_store::writer::StoreWriterFence;
        use rtdb_store::append::StoreWrite;
        use rtdb_tx::transact::{ClosureRoute, Guard, StoreAddressClose, StoreAppend};

        let cancellation = CancellationToken::new();
        let database_id = writer.database_id();
        let fence = StoreWriterFence { epoch: 1, writer: Some([2; 16]) };
        let claim = [3; 16];
        let generation = writer.write().transact(Transact::claim_store_writer(database_id, fence, claim).into(), &cancellation)
            .await.unwrap().basis.position();
        let request = |key, op| Transact {
            key: vec![key; 16], require: vec![], window: Window::default(),
            guards: vec![Guard::StoreWriterGeneration { database_id, fence, generation, claim }],
            ops: vec![op], otherwise: vec![], requires: vec![], custody_request_digest: None, request_memory: None, anchor: Default::default(),
        };
        let routes = [4, 7].map(|partition| ClosureRoute { partition: [partition; 16], world: [0; 16], relation: [5; 16] });
        let empty = StoreAppend { writes: vec![], bounds: vec![], derives: vec![], window: Window::default(), alternative: None };
        let writes = routes.iter().map(|route| StoreWrite {
            key: [&[0, 16][..], &route.partition, &[17, 1]].concat(), value: Some(vec![1]), key_stamp: None, value_stamp: None,
        }).collect();
        writer.write().transact(request(4, Op::Store(StoreAppend { writes, ..empty.clone() })).into(), &cancellation).await.unwrap();
        let close = StoreAddressClose { family_token: [6; 32], source: routes[0], routes: routes.to_vec(), excluded_epochs: vec![],
            hold_window_micros: 120_000_000 };
        writer.write().transact(request(5, Op::StoreAddressCloses { append: empty, closes: vec![close] }).into(), &cancellation)
            .await.unwrap();
        routes
    }

    async fn scanned(writer: &Attachment, route: rtdb_tx::transact::ClosureRoute) -> bool {
        use rtdb_store::read::Projection;
        use rtdb_fold_persisted::store::{closure_fence::SCAN_PROGRESS};

        let key = [SCAN_PROGRESS, &route.partition, &route.world, &route.relation].concat();
        let read = StoreRead { range: KeyRange { start: key.clone(), end: Some([&key[..], &[0]].concat()) },
            after: None, limit: 1, projection: Projection::Keys, filter: None, reverse: false };
        !writer.store().read_store(read, At::Latest, Timestamp(10), &CancellationToken::new()).await.unwrap().entries.is_empty()
    }

    async fn owes_closure(writer: &Attachment) -> bool {
        writer.maintenance().obligations().await.unwrap().obligations.iter()
            .any(|obligation| obligation.reason == rtdb_store::directory::obligations::ObligationReason::Closure)
    }

    /// Runs the writer tick's scan until it answers that no step progressed.
    async fn scan_until_idle(writer: &Attachment) -> usize {
        let mut steps = 0;
        while writer.handle().scan_store_closure().await.unwrap() {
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
        let writer = Attachment::new(DatabaseHandle::open(cell.writer(id, 1).await), Arc::clone(&cell.memory));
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
        let writer = Attachment::new(DatabaseHandle::open(cell.writer(id, 1).await), Arc::clone(&cell.memory));
        let routes = close_two_routes(&writer).await;

        let parked = writer.handle().park().await.unwrap();
        let due: Vec<_> = parked.obligations.obligations.iter().map(|obligation| obligation.reason).collect();
        assert!(due.contains(&rtdb_store::directory::obligations::ObligationReason::Closure), "{due:?}");

        let woken = Attachment::new(DatabaseHandle::open(cell.writer(id, 2).await), Arc::clone(&cell.memory));
        assert!(owes_closure(&woken).await);
        assert!(scan_until_idle(&woken).await > 0);
        for route in routes {
            assert!(scanned(&woken, route).await);
        }
        assert!(!owes_closure(&woken).await);
    }

    #[tokio::test]
    async fn store_watch_and_read_delivery_are_fenced_by_multi_purge() {
        use rtdb_store::read::Projection;
        use rtdb_store::writer::StoreWriterFence;
        use rtdb_store::append::StoreWrite;
        use rtdb_tx::transact::{Guard, StoreAppend};

        let cell = TestCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(1);
        cell.create(id).await;
        let memory = Arc::clone(&cell.memory);
        let writer = Attachment::new(DatabaseHandle::open(cell.writer(id, 1).await), Arc::clone(&memory));
        let follower = Arc::new(Attachment::new(DatabaseHandle::open(cell.reader(id).await), Arc::clone(&memory)));
        let cancellation = CancellationToken::new();
        let store_write = |request_key, key: &[u8], value: &[u8]| Transact {
            custody_request_digest: None,
            request_memory: None, anchor: Default::default(),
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
        let first = writer.write().transact(store_write(1, b"a", b"original").into(), &cancellation).await.unwrap().basis;
        let assigned = follower.assign_follower().await.unwrap();
        let floor = writer.write().transact(store_write(2, b"a", b"replacement").into(), &cancellation).await.unwrap().basis;
        let database_id = floor.database_id();
        let fence = StoreWriterFence { epoch: 1, writer: Some([2; 16]) };
        let first_attempt = [3; 16];
        let first_claim = writer.write().transact(Transact::claim_store_writer(database_id, fence, first_attempt).into(), &cancellation)
            .await.unwrap().basis;
        let first_writer = StoreWriterClaim { fence, generation: first_claim.position(), claim: first_attempt };
        let guards = || vec![KeyRange { start: b"b".to_vec(), end: Some(b"c".to_vec()) }];
        let reserve = || memory.try_reserve(4096).unwrap();
        let read = || StoreRead {
            range: KeyRange { start: b"a".to_vec(), end: Some(b"b".to_vec()) },
            after: None, limit: 1, projection: Projection::Values, filter: None, reverse: false,
        };
        let original = writer.store().read_store(read(), At::Exactly(first), Timestamp(100), &cancellation).await.unwrap();
        assert_eq!(original.entries[0].value.as_deref(), Some(b"original".as_slice()));
        assert_eq!(writer.store().check_local_store_basis(original.cut.basis, &[], &cancellation, None).await.unwrap_err().code,
            "rtdb.store/stale-read-turn");
        assert!(follower.store().enter_local_store_read(At::Exactly(first), &cancellation).await.is_err());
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

        assert!(!follower.lifecycle().orders_writes().await);
        let refusal = follower.lifecycle().publish_store_purge_floor(floor, floor.position(), 0, guards(), first_writer, reserve(), &cancellation)
            .await.unwrap_err();
        assert_eq!(refusal.code, "rtdb/no-writer");
        assert!(writer.lifecycle().orders_writes().await);
        let active = writer.store().enter_local_store_read(At::Exactly(first), &cancellation).await.unwrap();
        assert_eq!(active.basis(), first);
        writer.store().check_local_store_basis(first, &[], &cancellation, Some(&active)).await.unwrap();
        assert_eq!(writer.store().check_local_store_basis(floor, &[], &cancellation, Some(&active)).await.unwrap_err().code,
            "rtdb.store/stale-read-turn");
        let retained = writer.lifecycle().publish_store_purge_floor(floor, floor.position(), 0, guards(), first_writer, reserve(), &cancellation)
            .await.unwrap_err();
        assert_eq!(retained.code, "rtdb.store/purge-retention");
        drop(active);
        writer.lifecycle().publish_store_purge_floor(floor, floor.position(), 0, guards(), first_writer, reserve(), &cancellation)
            .await.unwrap();

        assert_eq!(writer.handle().require_store_basis_retained(first).await.unwrap_err().code, "rtdb/cursor-expired");
        match writer.store().enter_local_store_read(At::Exactly(first), &cancellation).await {
            Err(error) => assert_eq!(error.code, "rtdb/cursor-expired"),
            Ok(_) => panic!("the purged basis cannot start another writer read"),
        }
        let old_writer_turn = writer.store().enter_local_store_read(At::Exactly(floor), &cancellation).await.unwrap();
        writer.store().check_local_store_basis(floor, &[], &cancellation, Some(&old_writer_turn)).await.unwrap();

        let expired = assigned.check_store_delivery(&delivery, &[], &cancellation).await.unwrap_err();
        assert_eq!(expired.code, "rtdb/cursor-expired");
        let expired = assigned.check_store_delivery(&watch_delivery, &[], &cancellation).await.unwrap_err();
        assert_eq!(expired.code, "rtdb/cursor-expired");
        let expired = writer.store().watch_store(&watch, &cancellation).await.unwrap_err();
        assert_eq!(expired.code, "rtdb/cursor-expired");

        let second_attempt = [4; 16];
        let second_claim = writer.write().transact(Transact::claim_store_writer(database_id, fence, second_attempt).into(), &cancellation)
            .await.unwrap().basis;
        let current_writer = StoreWriterClaim { fence, generation: second_claim.position(), claim: second_attempt };
        assert_eq!(writer.store().check_local_store_basis(floor, &[], &cancellation, Some(&old_writer_turn)).await.unwrap_err().code,
            "rtdb.store/stale-read-turn");
        let current_turn = writer.store().enter_local_store_read(At::Exactly(floor), &cancellation).await.unwrap();
        assert!(!old_writer_turn.same_writer(&current_turn));
        writer.store().check_local_store_basis(floor, &[], &cancellation, Some(&current_turn)).await.unwrap();
        drop(old_writer_turn);
        drop(current_turn);
        for stale in [first_writer, StoreWriterClaim { claim: first_attempt, ..current_writer }] {
            let refusal = writer.lifecycle().publish_store_purge_floor(floor, floor.position(), 0, guards(), stale, reserve(), &cancellation)
                .await.unwrap_err();
            assert_eq!(refusal.code, "rtdb.store/stale-writer");
        }
        writer.lifecycle().publish_store_purge_floor(floor, floor.position(), 0, guards(), current_writer, reserve(), &cancellation)
            .await.unwrap();

        let expired = writer.store().read_store(read(), At::Exactly(first), Timestamp(100), &cancellation).await.unwrap_err();
        assert_eq!(expired.code, "rtdb/cursor-expired");
        let expired = assigned.read_store(read(), At::Exactly(first), Timestamp(100), &cancellation).await.unwrap_err();
        assert_eq!(expired.code, "rtdb/cursor-expired");
        let retained = writer.store().read_store(read(), At::Exactly(floor), Timestamp(100), &cancellation).await.unwrap();
        assert_eq!(retained.entries[0].value.as_deref(), Some(b"replacement".as_slice()));

        let mut write = store_write(3, b"b", b"new");
        write.guards.push(Guard::StoreWriterGeneration {
            database_id, fence, generation: current_writer.generation, claim: current_writer.claim,
        });
        writer.write().transact(write.into(), &cancellation).await.unwrap();
        let refusal = writer.lifecycle().publish_store_purge_floor(floor, floor.position(), 0, guards(), current_writer, reserve(), &cancellation)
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
        let first = writer.apply_transaction(&initial).await.unwrap();
        let notes = || Reads::Tables(vec![TableRef::new("public", "notes")]);
        let original = cut::read(&writer.head().into(), writer.head().cut(), &notes()).await.unwrap();
        let follower = Arc::new(Attachment::new(DatabaseHandle::open(cell.reader(id).await), Arc::clone(&memory)));
        let reader = follower.assign_follower().await.unwrap();
        let second = writer.apply_transaction(&write(2, "two", Some(Timestamp(20)))).await.unwrap();
        let cancellation = CancellationToken::new();
        let select = |at, progress| reader.query(QuerySource::new(at, notes()), Timestamp(10), progress, &cancellation);
        let read = || StoreRead {
            range: rtdb_store::read::KeyRange { start: Vec::new(), end: None },
            after: None, limit: 1, projection: rtdb_store::read::Projection::Keys,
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
        let context = |snapshot: rtdb_cell::database_handle::read_capture::DatabaseRead, residency: Option<cut::HeadResidency<QueryHead>>| {
            let catalog = CatalogSnapshot::new("xtdb", std::collections::BTreeMap::from([("xtdb".into(), DatabaseSnapshot::new(vec![snapshot.into_engine_read()], Arc::clone(&storage), rtdb_query::open_source))]), false).unwrap();
            let catalog = match residency {
                Some(residency) => catalog.with_statement_residency(Arc::new(residency)),
                None => catalog,
            };
            QueryContext::new(catalog, Arc::clone(&memory), first.system_time, "UTC", QueryOptions::default(), &cancellation)
                .unwrap().with_wire_cut(first.system_time, first.system_time.into()).unwrap()
        };
        let original = context(original, None);
        let unloaded = scope.head.read(scope.cut, &[]).await.unwrap();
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
        let driver = Attachment::new(DatabaseHandle::open(cell.writer(id, 1).await), Arc::clone(&cell.memory));
        let cancel = CancellationToken::new();
        let first = driver
            .write().transact(write(1, "one", None).into(), &cancel)
            .await
            .unwrap();
        let second = driver
            .write().transact(write(2, "two", Some(Timestamp(20))).into(), &cancel)
            .await
            .unwrap();
        assert_eq!(second.outcome, Outcome::Then);
        assert_eq!(second.basis.position(), first.basis.position() + 2);
        assert!(driver.write().tx_status(&[2; 16], &cancel).await.unwrap().replayed);

        let view = driver
            .query().open(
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
                DatabaseSnapshot::new(vec![view.snapshot.into_engine_read()], buffers, rtdb_query::open_source),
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
        let page = driver.feed().changes(changes(), &cancel).await.unwrap();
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
        let driver = Arc::new(Attachment::new(DatabaseHandle::open(cell.writer(id, 1).await), Arc::clone(&cell.memory)));
        let cancel = CancellationToken::new();
        let first = driver.write().transact(write(1, "one", None).into(), &cancel).await.unwrap();
        let wait = Duration::from_secs(30);
        let request = Changes {
            tables: BTreeSet::new(), after: Some(first.basis), until: None,
            order: ChangeOrder::Ascending, images: ChangeImages::Both, limit: 1, wait,
        };
        let waiting = tokio::spawn({
            let (driver, cancel) = (Arc::clone(&driver), cancel.clone());
            async move { driver.feed().changes(request, &cancel).await }
        });
        tokio::task::yield_now().await;
        let second = driver.write().transact(write(2, "two", None).into(), &cancel).await.unwrap();
        let page = tokio::time::timeout(Duration::from_secs(10), waiting).await
            .expect("the page answers when the write applies, not when the wait runs out").unwrap().unwrap();
        assert_eq!(page.groups.len(), 1);
        assert_eq!(page.through, second.basis);
    }

    #[tokio::test]
    async fn multi_serving_scoped_requires_preserves_projected_coordinates() {
        use rtdb_tx::transact::{Declaration, Guard, Version};
        use rtdb_tx::transaction_api::REQUIREMENT_FAILED;
        use rtdb_fold_persisted::meta::Visibility;
        use rtdb_budget::kernel::LabelScope;

        let cell = TestCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(1);
        cell.create(id).await;
        let driver = Attachment::new(DatabaseHandle::open(cell.writer(id, 1).await), Arc::clone(&cell.memory));
        assert!(driver.write().features().contains(&TRANSACT_REQUIRES));
        let cancel = CancellationToken::new();
        let mut declared = write(1, "declaration", None);
        declared.ops = vec![Op::Declare {
            table: TableRef::new("public", "notes"), change: Declaration::Visibility(Visibility { column: "label".into() }),
        }];
        assert_eq!(driver.write().transact(declared.into(), &cancel).await.unwrap().outcome, Outcome::Then);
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
        let receipt = driver.write().transact_scoped(labelled(2, 1, 1).into(), scope.clone(), &cancel).await.unwrap();
        assert_eq!(receipt.outcome, Outcome::Then);
        let raw = driver.write().transact(labelled(3, 2, 2).into(), &cancel).await.unwrap();
        let source = QuerySource::new(At::Linearizable, Reads::Unknown);
        let view = driver.query().query_scoped(source, true, Timestamp(11), &scope, &cancel).await.unwrap();
        assert_eq!(view.cut.basis, receipt.basis);
        assert_ne!(view.cut.basis.database_id(), raw.basis.database_id());
        let claim = view.claim.unwrap();
        let changes = || Changes {
            tables: BTreeSet::new(), after: Some(receipt.basis), until: None,
            order: ChangeOrder::Ascending, images: ChangeImages::Both, limit: 1, wait: Duration::ZERO,
        };
        let page = driver.feed().changes_scoped(changes(), &scope, &cancel).await.unwrap();
        assert_eq!(page.through, receipt.basis);
        assert!(page.groups.is_empty());
        let status = driver.write().tx_status_scoped(&[2; 16], &scope, &cancel).await.unwrap();
        assert_eq!(status.basis, receipt.basis);
        assert!(status.replayed);
        assert!(driver.write().tx_status(&[2; 16], &cancel).await.is_err());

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

        let refused = driver.write().transact_scoped(transaction.clone().into(), scope.clone(), &cancel).await.unwrap();
        assert_eq!(refused.outcome, Outcome::Refused {
            error: Anomaly::new(AnomalyCategory::Conflict, REQUIREMENT_FAILED, "Requirement 2 failed"),
        });
        assert_eq!(refused.basis, receipt.basis);
        assert_eq!(refused.system_time, receipt.system_time);
        assert!(driver.feed().changes_scoped(changes(), &scope, &cancel).await.unwrap().groups.is_empty());
        let mut replayed = refused;
        replayed.replayed = true;
        let retry = driver.write().transact_scoped(transaction.clone().into(), scope.clone(), &cancel).await.unwrap();
        assert_eq!(retry, replayed);
        assert_eq!(driver.write().tx_status_scoped(&transaction.key, &scope, &cancel).await.unwrap(), replayed);
        assert_eq!(driver.write().tx_status(&transaction.key, &cancel).await.unwrap_err().code, "rtdb/unknown-transaction");

        transaction.key = vec![5; 16];
        transaction.requires.truncate(2);
        let selected = driver.write().transact_scoped(transaction.into(), scope.clone(), &cancel).await.unwrap();
        assert_eq!(selected.outcome, Outcome::Otherwise { failed: vec![0] });
        let page = driver.feed().changes_scoped(changes(), &scope, &cancel).await.unwrap();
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
        let writer = Attachment::new(DatabaseHandle::open(cell.writer(id, 1).await), Arc::clone(&cell.memory));
        let AttachmentHealth::Writing { unflushed_bytes: before, .. } = writer.health().status() else { panic!("{:?}", writer.health().status()) };
        writer.write().transact(write(1, "one", None).into(), &CancellationToken::new()).await.unwrap();
        let AttachmentHealth::Writing { writer_epoch, unflushed_bytes } = writer.health().status() else { panic!("{:?}", writer.health().status()) };
        assert_eq!(Some(writer_epoch), writer.local_writer_epoch().await);
        assert!(unflushed_bytes > before, "a write is unflushed until a cut covers it");
        let reader = Attachment::new(DatabaseHandle::open(cell.reader(id).await), Arc::clone(&cell.memory));
        assert_eq!(reader.health().status(), AttachmentHealth::Following);
        assert!(!reader.health().finish_block().await.unwrap(), "a follower has no flush to run");
    }

    #[tokio::test]
    async fn a_requested_block_flushes_a_writer_whose_policy_calls_for_a_cut() {
        let (_cell, clock, writer) = clocked_writer().await;
        writer.write().transact(write(1, "one", None).into(), &CancellationToken::new()).await.unwrap();
        let AttachmentHealth::Writing { unflushed_bytes: before, .. } = writer.health().status() else { panic!("{:?}", writer.health().status()) };
        clock.fetch_add(61_000_000, Ordering::Relaxed);
        assert!(writer.health().finish_block().await.unwrap(), "a write past the flush age is cut");
        let AttachmentHealth::Writing { unflushed_bytes, .. } = writer.health().status() else { panic!("{:?}", writer.health().status()) };
        assert!(unflushed_bytes < before, "the cut absorbs the write");
    }

    async fn clocked_writer() -> (TestCell, Arc<AtomicI64>, Attachment) {
        let clock = Arc::new(AtomicI64::new(10));
        let cell = TestCell::new({
            let clock = Arc::clone(&clock);
            Arc::new(move || Timestamp(clock.load(Ordering::Relaxed)))
        });
        let id = Uuid::from_u128(1);
        cell.create(id).await;
        let writer = Attachment::new(DatabaseHandle::open(cell.writer(id, 1).await), Arc::clone(&cell.memory));
        (cell, clock, writer)
    }

    #[tokio::test]
    async fn a_historical_read_is_served_from_the_history_floor_on_and_refused_below_it() {
        let (cell, clock, writer) = clocked_writer().await;
        let now = || Timestamp(clock.load(Ordering::Relaxed));
        let cancellation = CancellationToken::new();
        let first = writer.write().transact(write(1, "one", None).into(), &cancellation).await.unwrap();
        clock.store(20, Ordering::Relaxed);
        let second = writer.write().transact(write(2, "two", None).into(), &cancellation).await.unwrap();
        writer.maintenance().set_history_window(Duration::from_micros(5)).await.unwrap();
        writer.maintenance().retained_root(None).await.unwrap();
        let floor = writer.maintenance().history_floor().await.unwrap();
        assert!(first.system_time < floor && floor <= second.system_time, "the floor trails the root by the window");
        clock.store(30, Ordering::Relaxed);
        writer.write().transact(write(3, "three", None).into(), &cancellation).await.unwrap();
        clock.store(40, Ordering::Relaxed);

        let view = writer.query().open(notes_at(At::Exactly(second.basis)), false, now(), &cancellation).await.unwrap();
        assert_eq!(view.cut.basis, second.basis);
        assert_eq!(titles(view, &cell).await, vec![Value::Utf8("two".into())]);
        for at in [At::Exactly(first.basis), At::AsOf(first.system_time)] {
            let refused = writer.query().open(notes_at(at), false, now(), &cancellation).await.err().unwrap();
            assert_eq!(refused.code, "rtdb/history-window");
            assert_eq!(refused.category, AnomalyCategory::Incorrect);
            assert_eq!(refused.context["earliest-system-time"], floor.0);
        }
        let held = writer.query().head(At::AsOf(first.system_time), now(), &cancellation).await.err().unwrap();
        assert_eq!(held.code, "rtdb/history-window");
    }

    #[tokio::test]
    async fn a_read_six_days_back_is_served_under_the_default_seven_day_window() {
        let (cell, clock, writer) = clocked_writer().await;
        let now = || Timestamp(clock.load(Ordering::Relaxed));
        let cancellation = CancellationToken::new();
        let first = writer.write().transact(write(1, "one", None).into(), &cancellation).await.unwrap();
        writer.maintenance().retained_root(None).await.unwrap();
        let six_days = i64::try_from(Duration::from_secs(6 * 24 * 60 * 60).as_micros()).unwrap();
        clock.store(first.system_time.0 + six_days, Ordering::Relaxed);
        writer.write().transact(write(2, "two", None).into(), &cancellation).await.unwrap();
        writer.maintenance().retained_root(None).await.unwrap();
        assert!(writer.maintenance().history_floor().await.unwrap() <= first.system_time);

        for at in [At::Exactly(first.basis), At::AsOf(first.system_time)] {
            let view = writer.query().open(notes_at(at), false, now(), &cancellation).await.unwrap();
            assert_eq!(titles(view, &cell).await, vec![Value::Utf8("one".into())]);
        }
    }

    #[tokio::test]
    async fn a_later_page_below_a_raised_history_floor_is_refused_as_a_fresh_read_is() {
        let (_cell, clock, writer) = clocked_writer().await;
        let now = || Timestamp(clock.load(Ordering::Relaxed));
        let cancellation = CancellationToken::new();
        let first = writer.write().transact(write(1, "one", None).into(), &cancellation).await.unwrap();

        let opened = writer.query().open(notes_at(At::Exactly(first.basis)), false, now(), &cancellation).await.unwrap();
        let page = rtdb_keys::read_tokens::PageToken { basis: opened.cut.basis, clock: first.system_time, offset: 1, request: [7; 32] };
        clock.store(20, Ordering::Relaxed);
        writer.write().transact(write(2, "two", None).into(), &cancellation).await.unwrap();
        writer.maintenance().set_history_window(Duration::from_micros(5)).await.unwrap();
        writer.maintenance().retained_root(None).await.unwrap();
        assert!(writer.maintenance().history_floor().await.unwrap() > first.system_time);

        let reads = || Reads::Tables(vec![TableRef::new("public", "notes")]);
        for source in [QuerySource::continuing(&page, reads()), QuerySource::new(At::Exactly(page.basis), reads())] {
            let refused = writer.query().open(source, false, now(), &cancellation).await.err().unwrap();
            assert_eq!(refused.code, "rtdb/history-window");
        }
    }

    #[tokio::test]
    async fn a_historical_read_across_a_definition_change_is_served_at_its_cut() {
        let (cell, clock, writer) = clocked_writer().await;
        let now = || Timestamp(clock.load(Ordering::Relaxed));
        let cancellation = CancellationToken::new();
        let first = writer.write().transact(write(1, "one", None).into(), &cancellation).await.unwrap();
        clock.store(20, Ordering::Relaxed);
        let mut altered = write(2, "declaration", None);
        altered.ops = vec![Op::Declare {
            table: TableRef::new("public", "notes"), change: rtdb_tx::transact::Declaration::Ttl(Some(3_600_000_000)),
        }];
        assert_eq!(writer.write().transact(altered.into(), &cancellation).await.unwrap().outcome, Outcome::Then);
        clock.store(30, Ordering::Relaxed);
        writer.write().transact(write(3, "three", None).into(), &cancellation).await.unwrap();
        clock.store(40, Ordering::Relaxed);

        for at in [At::Exactly(first.basis), At::AsOf(first.system_time)] {
            let view = writer.query().open(notes_at(at), false, now(), &cancellation).await.unwrap();
            assert_eq!(view.cut.basis, first.basis);
            assert_eq!(titles(view, &cell).await, vec![Value::Utf8("one".into())]);
        }
    }

    fn single(key: u8, op: Op) -> Transact {
        Transact { ops: vec![op], ..write(key, "", None) }
    }

    /// The mirrored head a quiet writer serves `at` from, then the confirmed head.
    async fn both_heads(writer: &Attachment, at: At) -> [Arc<CapturedHead>; 2] {
        let mirrored = writer.handle.mirrored_head(at).await.unwrap().expect("a quiet writer's mirror covers the basis");
        [Arc::new(mirrored), writer.handle.coalesced_head().await.unwrap()]
    }

    #[tokio::test]
    async fn a_quiet_writer_serves_exact_and_at_least_reads_from_its_mirrored_head_and_nothing_else() {
        let (_cell, _clock, writer) = clocked_writer().await;
        let cancellation = CancellationToken::new();
        let first = writer.write().transact(write(1, "one", None).into(), &cancellation).await.unwrap();
        let ahead = Basis::new(first.basis.database_id(), first.basis.position() + 1);
        for at in [At::Latest, At::Linearizable, At::AsOf(first.system_time), At::Exactly(ahead), At::AtLeast(ahead)] {
            assert!(writer.handle.mirrored_head(at).await.unwrap().is_none(), "{at:?}");
        }
        let [mirrored, confirmed] = both_heads(&writer, At::AtLeast(first.basis)).await;
        assert_eq!(mirrored.cut(), confirmed.cut());
    }

    #[tokio::test]
    async fn both_heads_refuse_a_cut_below_the_history_floor_and_serve_one_above_it() {
        let (cell, clock, writer) = clocked_writer().await;
        let cancellation = CancellationToken::new();
        let first = writer.write().transact(write(1, "one", None).into(), &cancellation).await.unwrap();
        clock.store(20, Ordering::Relaxed);
        let second = writer.write().transact(write(2, "two", None).into(), &cancellation).await.unwrap();
        writer.maintenance().set_history_window(Duration::from_micros(5)).await.unwrap();
        writer.maintenance().retained_root(None).await.unwrap();
        clock.store(30, Ordering::Relaxed);
        writer.write().transact(write(3, "three", None).into(), &cancellation).await.unwrap();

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
        let first = writer.write().transact(write(1, "one", None).into(), &cancellation).await.unwrap();
        clock.store(20, Ordering::Relaxed);
        let altered = single(2, Op::Declare {
            table: TableRef::new("public", "notes"), change: rtdb_tx::transact::Declaration::Ttl(Some(3_600_000_000)),
        });
        assert_eq!(writer.write().transact(altered.into(), &cancellation).await.unwrap().outcome, Outcome::Then);
        clock.store(30, Ordering::Relaxed);
        writer.write().transact(write(3, "three", None).into(), &cancellation).await.unwrap();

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

    async fn fixture_custody_vault(cell: &TestCell, attachment: &Attachment) -> rtdb_unit_store::crypt::CustodyVault {
        cell.storage().reader_database(Uuid::from_bytes(attachment.database_id())).await.unwrap().token_authority().custody_vault()
    }

    async fn notes_tainted(writer: &Attachment) -> bool {
        writer.handle.coalesced_head().await.unwrap();
        let reply = writer.maintenance().applied_head().await.unwrap();
        reply.catalog.tries(&TableRef::new("public", "notes")).await.unwrap().tainted().any(|tainted| tainted)
    }

    async fn notes_revoked(writer: &Attachment) -> bool {
        writer.handle.coalesced_head().await.unwrap();
        let reply = writer.maintenance().applied_head().await.unwrap();
        reply.catalog.tries(&TableRef::new("public", "notes")).await.unwrap().revoked().contains(&true)
    }

    /// Runs, in this process, every compaction the writer's newest root offers, which includes the erasure rewrite.
    async fn rewrite_erasures(cell: &TestCell, id: Uuid, writer: &Attachment) {
        let dispatcher = no_workers(cell);
        let maintenance = writer.maintenance();
        maintenance.retained_root(None).await.unwrap();
        let root = maintenance.job_root().await.unwrap();
        for request in cell.storage().compaction_requests(id, root).await.unwrap() {
            if let Some(reply @ rtdb_maintenance::jobs::JobReply::Built(_)) = dispatcher.dispatch(request.clone()).await.unwrap() {
                maintenance.accept_job(request, reply).await.unwrap();
            }
        }
    }

    /// A writer that flushed rows 1 ("erased") and 2 ("kept") into a file and then erased row 1, which that file still
    /// holds: the basis of the first write and of the erase.
    async fn erased_in_a_flushed_file() -> (TestCell, Uuid, Attachment, Basis, Basis) {
        let (cell, _clock, writer) = clocked_writer().await;
        let cancellation = CancellationToken::new();
        let written = writer.write().transact(note(1, 1, "erased").into(), &cancellation).await.unwrap().basis;
        writer.write().transact(note(2, 2, "kept").into(), &cancellation).await.unwrap();
        writer.maintenance().retained_root(None).await.unwrap();
        let erased = writer.write().transact(erase_note(3, 1).into(), &cancellation).await.unwrap().basis;
        assert!(notes_tainted(&writer).await, "the flushed file still holds the erased row");
        (cell, Uuid::from_u128(1), writer, written, erased)
    }

    #[tokio::test]
    async fn a_head_read_masks_an_erased_row_its_unrewritten_file_still_holds() {
        let (cell, _, writer, _, _) = erased_in_a_flushed_file().await;
        let view = writer.query().open(latest(), false, Timestamp(10), &CancellationToken::new()).await.unwrap();
        assert_eq!(titles(view, &cell).await, vec![Value::Utf8("kept".into())]);
    }

    #[tokio::test]
    async fn an_exact_read_at_or_after_an_erase_masks_the_row_its_unrewritten_file_still_holds() {
        let (cell, _, writer, _, erased) = erased_in_a_flushed_file().await;
        let later = writer.write().transact(note(4, 3, "later").into(), &CancellationToken::new()).await.unwrap().basis;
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
        let head = writer.handle.coalesced_head().await.unwrap();
        let reads = cut::Reads::Tables(vec![TableRef::new("public", "notes")]);
        let below = rtdb_cell::database_handle::read_capture::exact(&head, &writer.storage, written).await.unwrap();
        cut::require_erasures_masked(&head, below, &reads).await.unwrap();
        let unread = writer.maintenance().applied_head().await.unwrap().with_lineage_erasures(rtdb_fold_core::erase_mask::LineageErasures::none());
        assert_eq!(cut::require_erasures_masked(&unread.clone().into(), below, &reads).await.unwrap_err().code, "rtdb/erasure-pending");
        cut::require_erasures_masked(&unread.clone().into(), unread.cut(), &reads).await.unwrap();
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
        let writer = Attachment::new(DatabaseHandle::open(cell.writer(id, 1).await), Arc::clone(&cell.memory));
        let cancellation = CancellationToken::new();
        writer.write().transact(note(1, 1, "erased").into(), &cancellation).await.unwrap();
        let streaming = writer.query().open(latest(), false, Timestamp(10), &cancellation).await.unwrap();
        let basis = InflightBasis::of(&streaming.snapshot);
        writer.query().check_erased_since(&basis, &cancellation).await.unwrap();

        let t_e = writer.write().transact(erase_note(2, 1).into(), &cancellation).await.unwrap().system_time;
        let deadline = rtdb_fold_persisted::meta::erase_inflight::EraseInflight::DEFAULT.deadline(t_e);
        witnessed.store(deadline.0, Ordering::Relaxed);
        writer.query().check_erased_since(&basis, &cancellation).await.expect("a read finishing within the deadline is served");
        witnessed.store(deadline.0 + 1, Ordering::Relaxed);
        let refused = writer.query().check_erased_since(&basis, &cancellation).await.unwrap_err();
        assert_eq!((refused.code.as_str(), refused.category), (ERASED_SINCE_BASIS, AnomalyCategory::Busy));

        let rebased = writer.query().open(latest(), false, Timestamp(10), &cancellation).await.unwrap();
        writer.query().check_erased_since(&InflightBasis::of(&rebased.snapshot), &cancellation).await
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
        let writer = Attachment::new(DatabaseHandle::open(cell.writer(id, 1).await), Arc::clone(&cell.memory));
        let cancellation = CancellationToken::new();
        writer.write().transact(note(1, 1, "erased").into(), &cancellation).await.unwrap();
        let opened = writer.query().open(linearizable(), false, Timestamp(10), &cancellation).await.unwrap().snapshot;
        let predecessor = opened.tx_basis().unwrap();
        let own = rtdb_value::position::TransactionKey { tx_id: rtdb_value::position::TxId(predecessor.tx_id.0 + 1), system_time: Timestamp(predecessor.system_time.0 + 1) };
        let buffer = rtdb_fold_persisted::live::TransactionBuffer::new(opened.engine_read().snapshot().clone(), own, Arc::clone(&cell.memory)).unwrap();
        let basis = InflightBasis::of(&rtdb_fold_persisted::read::with_own_writes(opened.engine_read(), &buffer).unwrap());

        let t_e = writer.write().transact(erase_note(2, 1).into(), &cancellation).await.unwrap().system_time;
        let deadline = rtdb_fold_persisted::meta::erase_inflight::EraseInflight::DEFAULT.deadline(t_e);
        witnessed.store(deadline.0, Ordering::Relaxed);
        writer.query().check_erased_since(&basis, &cancellation).await.expect("a transaction read delivered within the deadline is served");
        witnessed.store(deadline.0 + 1, Ordering::Relaxed);
        let refused = writer.query().check_erased_since(&basis, &cancellation).await.unwrap_err();
        assert_eq!((refused.code.as_str(), refused.category), (ERASED_SINCE_BASIS, AnomalyCategory::Busy));
    }

    #[tokio::test]
    async fn an_erase_is_held_to_the_in_flight_bound_it_recorded_after_the_cell_raises_it() {
        use rtdb_fold_persisted::meta::{erase_inflight::ERASE_REWRITE_BOUND, erase_inflight::EraseInflight};
        let witnessed = Arc::new(AtomicI64::new(0));
        let cell = TestCell::over(
            Arc::new(rtdb_testkit::memory_store::MemoryStore::default()), Arc::new(|| Timestamp(10)), Arc::new(MovingWitnesses(Arc::clone(&witnessed))),
        );
        let id = Uuid::from_u128(1);
        cell.create(id).await;
        let writer = Attachment::new(DatabaseHandle::open(cell.writer(id, 1).await), Arc::clone(&cell.memory));
        let cancellation = CancellationToken::new();
        writer.write().transact(note(1, 1, "erased").into(), &cancellation).await.unwrap();
        let streaming = writer.query().open(latest(), false, Timestamp(10), &cancellation).await.unwrap();
        let basis = InflightBasis::of(&streaming.snapshot);
        let t_e = writer.write().transact(erase_note(2, 1).into(), &cancellation).await.unwrap().system_time;

        let raised = cell.with_erase_inflight(EraseInflight::new(EraseInflight::MAX, ERASE_REWRITE_BOUND).unwrap());
        let failed_over = Attachment::new(DatabaseHandle::open(raised.writer(id, 2).await), Arc::clone(&cell.memory));
        let recorded = EraseInflight::DEFAULT.deadline(t_e);
        witnessed.store(recorded.0, Ordering::Relaxed);
        failed_over.query().check_erased_since(&basis, &cancellation).await.expect("work within the recorded bound is served");
        witnessed.store(recorded.0 + 1, Ordering::Relaxed);
        let refused = failed_over.query().check_erased_since(&basis, &cancellation).await.unwrap_err();
        assert_eq!((refused.code.as_str(), refused.category), (ERASED_SINCE_BASIS, AnomalyCategory::Busy),
            "a later raise of the cell's bound does not extend an erase recorded before it");
    }

    /// Every title a change page over all of `driver`'s history shows, in its before and after images.
    async fn imaged_titles(driver: &Attachment) -> Result<Vec<Value>> {
        let request = Changes {
            tables: BTreeSet::new(), after: None, until: None, order: ChangeOrder::Ascending,
            images: ChangeImages::Both, limit: 64, wait: Duration::ZERO,
        };
        let page = driver.feed().changes(request, &CancellationToken::new()).await?;
        Ok(page.groups.iter().flat_map(|group| &group.rows)
            .flat_map(|row| row.before.iter().chain(&row.after))
            .filter_map(|image| image.get("title").cloned())
            .collect())
    }

    #[tokio::test]
    async fn a_change_page_shows_no_image_of_an_erased_row() {
        let (_cell, _clock, writer) = clocked_writer().await;
        let cancellation = CancellationToken::new();
        writer.write().transact(note(1, 1, "pii").into(), &cancellation).await.unwrap();
        writer.write().transact(note(2, 2, "kept").into(), &cancellation).await.unwrap();
        writer.write().transact(erase_note(3, 1).into(), &cancellation).await.unwrap();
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
        let shared = parent.write().transact(note(1, 1, "pii").into(), &cancellation).await.unwrap().basis;
        parent.write().transact(note(2, 2, "kept").into(), &cancellation).await.unwrap();
        let (at, root) = parent.maintenance().retained_root(None).await.unwrap();
        parent.maintenance().fork_at(rtdb_value::lineage::LineageDbId(child_id), at).await.unwrap();
        cell.logs().bear_fork(child_id, parent_id, at, root, rtdb_fold_persisted::placed_roots::ForkCut::Head, rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW).await.unwrap();
        let child = Attachment::new(DatabaseHandle::open(cell.writer(child_id, 1).await), Arc::clone(&cell.memory));
        clock.store(20, Ordering::Relaxed);
        let own = child.write().transact(note(3, 3, "own").into(), &cancellation).await.unwrap().basis;

        clock.store(30, Ordering::Relaxed);
        parent.handle.transact(erase_note(4, 1).into()).await.unwrap();
        cell.past_lease();
        child.write().transact(note(5, 4, "later").into(), &cancellation).await.unwrap();
        child.handle.coalesced_head().await.unwrap();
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
        let parent = Attachment::new(DatabaseHandle::open(cell.writer(parent_id, 1).await.with_row_custody().unwrap()), Arc::clone(&cell.memory));
        let cancellation = CancellationToken::new();
        let group = [5; 16];
        fixture_custody_vault(&cell, &parent).await.create(group).await.unwrap();
        parent.write().transact(single(1, Op::CreateCustodyGroup { group }).into(), &cancellation).await.unwrap();
        parent.write().transact(note(2, 2, "kept").into(), &cancellation).await.unwrap();
        let (at, root) = parent.maintenance().retained_root(None).await.unwrap();
        parent.maintenance().fork_at(rtdb_value::lineage::LineageDbId(child_id), at).await.unwrap();
        cell.logs().bear_fork(child_id, parent_id, at, root, rtdb_fold_persisted::placed_roots::ForkCut::Head, rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW).await.unwrap();
        let child = Attachment::new(DatabaseHandle::open(cell.writer(child_id, 1).await.with_row_custody().unwrap()), Arc::clone(&cell.memory));
        let mut protected = note(3, 1, "revoked");
        let Op::Put { rows, .. } = &mut protected.ops[0] else { unreachable!() };
        rows[0].custody_group = Some(group);
        rows[0].protected_columns = vec!["secret".into()];
        rows[0].cells.insert("secret".into(), Cell::Value(Value::Utf8("sealed".into())));
        child.write().transact(protected.into(), &cancellation).await.unwrap();

        let inventory_sha256 = parent.maintenance().applied_head().await.unwrap().meta.custody_inventory(group).unwrap().sha256;
        parent.handle.transact(single(4, Op::RevokeCustodyGroup { group, inventory_sha256 }).into()).await.unwrap();
        cell.past_lease();
        let view = child.query().open(latest(), false, Timestamp(10), &cancellation).await.unwrap();
        let installed = view.custody_scan.clone().expect("the child holds custody groups");
        let mut read = titles(view, &cell).await;
        read.sort_by_key(|title| format!("{title:?}"));
        assert_eq!(read, vec![Value::Utf8("kept".into())], "without an opener");

        let view = child.query().open(latest(), false, Timestamp(10), &cancellation).await.unwrap();
        let catalog = CatalogSnapshot::new("xtdb", std::collections::BTreeMap::from([("xtdb".into(), DatabaseSnapshot::new(vec![view.snapshot.into_engine_read()], Arc::clone(&cell.buffers), rtdb_query::open_source))]), false).unwrap();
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
        let parent = Attachment::new(DatabaseHandle::open(cell.writer(parent_id, 1).await.with_row_custody().unwrap()), Arc::clone(&cell.memory));
        let cancellation = CancellationToken::new();
        let group = [5; 16];
        fixture_custody_vault(&cell, &parent).await.create(group).await.unwrap();
        parent.write().transact(single(1, Op::CreateCustodyGroup { group }).into(), &cancellation).await.unwrap();
        parent.write().transact(note(2, 2, "kept").into(), &cancellation).await.unwrap();
        let (at, root) = parent.maintenance().retained_root(None).await.unwrap();
        parent.maintenance().fork_at(rtdb_value::lineage::LineageDbId(child_id), at).await.unwrap();
        cell.logs().bear_fork(child_id, parent_id, at, root, rtdb_fold_persisted::placed_roots::ForkCut::Head, rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW).await.unwrap();
        let child = Attachment::new(DatabaseHandle::open(cell.writer(child_id, 1).await.with_row_custody().unwrap()), Arc::clone(&cell.memory));
        let mut protected = note(3, 1, "revoked");
        let Op::Put { rows, .. } = &mut protected.ops[0] else { unreachable!() };
        rows[0].custody_group = Some(group);
        rows[0].protected_columns = vec!["secret".into()];
        rows[0].cells.insert("secret".into(), Cell::Value(Value::Utf8("sealed".into())));
        let written = child.write().transact(protected.into(), &cancellation).await.unwrap().basis;
        let mirrored = child.handle.mirrored_head(At::Exactly(written)).await.unwrap().expect("a quiet writer's mirror covers the basis");
        let view = child.open_view(Arc::new(mirrored), &notes_at(At::Exactly(written)), false).await.unwrap();
        assert!(titles(view, &cell).await.contains(&Value::Utf8("revoked".into())));

        let inventory_sha256 = parent.maintenance().applied_head().await.unwrap().meta.custody_inventory(group).unwrap().sha256;
        parent.handle.transact(single(4, Op::RevokeCustodyGroup { group, inventory_sha256 }).into()).await.unwrap();
        cell.past_lease();
        assert!(child.handle.mirrored_head(At::Exactly(written)).await.unwrap().is_none(), "the parent's revocation counts as masking past the mirror");
        let view = child.query().open(notes_at(At::Exactly(written)), false, Timestamp(10), &cancellation).await.unwrap();
        assert_eq!(titles(view, &cell).await, vec![Value::Utf8("kept".into())]);
    }

    #[tokio::test]
    async fn a_fork_child_reads_a_row_of_a_group_its_parent_revoked_before_the_fork_as_absent_without_opening_it() {
        let cell = TestCell::new(Arc::new(|| Timestamp(10)));
        let (parent_id, child_id) = (Uuid::from_u128(1), Uuid::from_u128(2));
        cell.create(parent_id).await;
        let parent = Attachment::new(DatabaseHandle::open(cell.writer(parent_id, 1).await.with_row_custody().unwrap()), Arc::clone(&cell.memory));
        let cancellation = CancellationToken::new();
        let group = [5; 16];
        fixture_custody_vault(&cell, &parent).await.create(group).await.unwrap();
        parent.write().transact(single(1, Op::CreateCustodyGroup { group }).into(), &cancellation).await.unwrap();
        let mut protected = note(2, 1, "revoked");
        let Op::Put { rows, .. } = &mut protected.ops[0] else { unreachable!() };
        rows[0].custody_group = Some(group);
        rows[0].protected_columns = vec!["secret".into()];
        rows[0].cells.insert("secret".into(), Cell::Value(Value::Utf8("sealed".into())));
        parent.write().transact(protected.into(), &cancellation).await.unwrap();
        parent.write().transact(note(3, 2, "kept").into(), &cancellation).await.unwrap();
        let inventory_sha256 = parent.maintenance().applied_head().await.unwrap().meta.custody_inventory(group).unwrap().sha256;
        parent.handle.transact(single(4, Op::RevokeCustodyGroup { group, inventory_sha256 }).into()).await.unwrap();
        let (at, root) = parent.maintenance().retained_root(None).await.unwrap();
        parent.maintenance().fork_at(rtdb_value::lineage::LineageDbId(child_id), at).await.unwrap();
        cell.logs().bear_fork(child_id, parent_id, at, root, rtdb_fold_persisted::placed_roots::ForkCut::Head, rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW).await.unwrap();
        let child = Attachment::new(DatabaseHandle::open(cell.writer(child_id, 1).await.with_row_custody().unwrap()), Arc::clone(&cell.memory));
        let own = child.write().transact(note(5, 3, "own").into(), &cancellation).await.unwrap().basis;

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
        let writer = Attachment::new(DatabaseHandle::open(cell.writer(id, 1).await.with_row_custody().unwrap()), Arc::clone(&cell.memory));
        let cancellation = CancellationToken::new();
        let group = [5; 16];
        fixture_custody_vault(&cell, &writer).await.create(group).await.unwrap();
        writer.write().transact(single(1, Op::CreateCustodyGroup { group }).into(), &cancellation).await.unwrap();
        let mut protected = note(2, 1, "revoked");
        let Op::Put { rows, .. } = &mut protected.ops[0] else { unreachable!() };
        rows[0].custody_group = Some(group);
        rows[0].protected_columns = vec!["secret".into()];
        rows[0].cells.insert("secret".into(), Cell::Value(Value::Utf8("sealed".into())));
        let written = writer.write().transact(protected.into(), &cancellation).await.unwrap().basis;
        writer.maintenance().retained_root(None).await.unwrap();
        let inventory_sha256 = writer.maintenance().applied_head().await.unwrap().meta.custody_inventory(group).unwrap().sha256;
        writer.handle.transact(single(3, Op::RevokeCustodyGroup { group, inventory_sha256 }).into()).await.unwrap();
        assert!(notes_revoked(&writer).await, "the revocation tainted the flushed file holding the row");

        let view = writer.query().open(notes_at(At::Exactly(written)), false, Timestamp(10), &cancellation).await.unwrap();
        assert_eq!(titles(view, &cell).await, Vec::<Value>::new());
    }

    #[tokio::test]
    async fn a_fork_childs_change_page_shows_no_image_of_a_row_its_parent_erased_after_the_fork() {
        let (cell, clock, parent) = clocked_writer().await;
        let (parent_id, child_id) = (Uuid::from_u128(1), Uuid::from_u128(2));
        let cancellation = CancellationToken::new();
        parent.write().transact(note(1, 2, "kept").into(), &cancellation).await.unwrap();
        let (at, root) = parent.maintenance().retained_root(None).await.unwrap();
        parent.maintenance().fork_at(rtdb_value::lineage::LineageDbId(child_id), at).await.unwrap();
        cell.logs().bear_fork(child_id, parent_id, at, root, rtdb_fold_persisted::placed_roots::ForkCut::Head, rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW).await.unwrap();
        let child = Attachment::new(DatabaseHandle::open(cell.writer(child_id, 1).await), Arc::clone(&cell.memory));
        clock.store(20, Ordering::Relaxed);
        child.write().transact(note(2, 1, "pii").into(), &cancellation).await.unwrap();
        let pii = Value::Utf8("pii".into());
        assert!(imaged_titles(&child).await.unwrap().contains(&pii), "the child's own row before the erase");

        clock.store(30, Ordering::Relaxed);
        parent.handle.transact(erase_note(3, 1).into()).await.unwrap();
        cell.past_lease();
        let titles = imaged_titles(&child).await.unwrap();
        assert!(!titles.contains(&pii), "{titles:?}");
    }

    #[tokio::test]
    async fn a_fork_childs_mirror_reads_a_row_its_parent_erased_after_the_fork_as_absent() {
        let (cell, clock, parent) = clocked_writer().await;
        let (parent_id, child_id) = (Uuid::from_u128(1), Uuid::from_u128(2));
        let cancellation = CancellationToken::new();
        parent.write().transact(note(1, 2, "kept").into(), &cancellation).await.unwrap();
        let (at, root) = parent.maintenance().retained_root(None).await.unwrap();
        parent.maintenance().fork_at(rtdb_value::lineage::LineageDbId(child_id), at).await.unwrap();
        cell.logs().bear_fork(child_id, parent_id, at, root, rtdb_fold_persisted::placed_roots::ForkCut::Head, rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW).await.unwrap();
        let child = Attachment::new(DatabaseHandle::open(cell.writer(child_id, 1).await), Arc::clone(&cell.memory));
        clock.store(20, Ordering::Relaxed);
        let written = child.write().transact(note(2, 1, "pii").into(), &cancellation).await.unwrap().basis;
        let mirrored = child.handle.mirrored_head(At::Exactly(written)).await.unwrap().expect("a quiet writer's mirror covers the basis");
        let view = child.open_view(Arc::new(mirrored), &notes_at(At::Exactly(written)), false).await.unwrap();
        assert!(titles(view, &cell).await.contains(&Value::Utf8("pii".into())));

        clock.store(30, Ordering::Relaxed);
        parent.handle.transact(erase_note(3, 1).into()).await.unwrap();
        cell.past_lease();
        assert!(child.handle.mirrored_head(At::Exactly(written)).await.unwrap().is_none(), "the parent's erase counts as masking past the mirror");
        let view = child.query().open(notes_at(At::Exactly(written)), false, Timestamp(30), &cancellation).await.unwrap();
        assert!(!titles(view, &cell).await.contains(&Value::Utf8("pii".into())));
        let mirrored = child.handle.mirrored_head(At::Exactly(written)).await.unwrap().expect("the confirmed read refreshed the mirror's ledgers");
        let view = child.open_view(Arc::new(mirrored), &notes_at(At::Exactly(written)), false).await.unwrap();
        assert!(!titles(view, &cell).await.contains(&Value::Utf8("pii".into())));
    }

    /// A parent and its fork child, whose leases on the parent's masking mark start half a key lease after its leases on
    /// the keys of the rows it inherits: the child reads the rows, then re-reads the parent's mark afresh with a flush.
    async fn a_child_whose_key_leases_end_before_its_mark_lease(custody: bool)
        -> (TestCell, Attachment, Attachment) {
        use rtdb_unit_store::keyrings::L_KEY;
        let cell = TestCell::new(Arc::new(|| Timestamp(10)));
        let (parent_id, child_id) = (Uuid::from_u128(1), Uuid::from_u128(2));
        cell.create(parent_id).await;
        let parent = cell.writer(parent_id, 1).await;
        let parent = Attachment::new(DatabaseHandle::open(if custody { parent.with_row_custody().unwrap() } else { parent }), Arc::clone(&cell.memory));
        let cancellation = CancellationToken::new();
        let group = [5; 16];
        if custody {
            fixture_custody_vault(&cell, &parent).await.create(group).await.unwrap();
            parent.write().transact(single(1, Op::CreateCustodyGroup { group }).into(), &cancellation).await.unwrap();
        } else {
            parent.write().transact(note(1, 1, "pii").into(), &cancellation).await.unwrap();
        }
        parent.write().transact(note(2, 2, "kept").into(), &cancellation).await.unwrap();
        let (at, root) = parent.maintenance().retained_root(None).await.unwrap();
        parent.maintenance().fork_at(rtdb_value::lineage::LineageDbId(child_id), at).await.unwrap();
        cell.logs().bear_fork(child_id, parent_id, at, root, rtdb_fold_persisted::placed_roots::ForkCut::Head, rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW).await.unwrap();
        let child = cell.writer(child_id, 1).await;
        let child = Attachment::new(DatabaseHandle::open(if custody { child.with_row_custody().unwrap() } else { child }), Arc::clone(&cell.memory));
        if custody {
            let mut protected = note(3, 1, "revoked");
            let Op::Put { rows, .. } = &mut protected.ops[0] else { unreachable!() };
            rows[0].custody_group = Some(group);
            rows[0].protected_columns = vec!["secret".into()];
            rows[0].cells.insert("secret".into(), Cell::Value(Value::Utf8("sealed".into())));
            child.write().transact(protected.into(), &cancellation).await.unwrap();
        }
        child.write().transact(note(4, 3, "own").into(), &cancellation).await.unwrap();
        let view = child.query().open(latest(), false, Timestamp(10), &cancellation).await.unwrap();
        assert_eq!(opened_titles(view, &cell).await.unwrap().len(), 3, "the child leases the keys of every row it reads");
        cell.advance_lease(L_KEY / 2);
        child.maintenance().retained_root(None).await.unwrap();
        (cell, parent, child)
    }

    /// The titles `view` reads through a buffer pool of its own, opening its sealed rows.
    async fn opened_titles(view: QueryView, cell: &TestCell) -> Result<Vec<Value>> {
        let installed = view.custody_scan.clone();
        let catalog = CatalogSnapshot::new("xtdb", std::collections::BTreeMap::from([("xtdb".into(), DatabaseSnapshot::new(vec![view.snapshot.into_engine_read()], cell.storage().unshared_buffers(1 << 20), rtdb_query::open_source))]), false)?;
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
        use rtdb_unit_store::keyrings::L_KEY;
        let (cell, parent, child) = a_child_whose_key_leases_end_before_its_mark_lease(false).await;
        let cancellation = CancellationToken::new();
        parent.write().transact(erase_note(5, 1).into(), &cancellation).await.unwrap();
        let outcome = cell.collector().run_erasures(Uuid::from_u128(1)).await.unwrap().into_values().next().unwrap();
        assert!(outcome.punctured > 0, "the erase punctured the file the child inherits: {outcome:?}");
        cell.advance_lease(L_KEY / 2);
        let view = child.query().open(latest(), false, Timestamp(10), &cancellation).await.unwrap();
        assert_eq!(opened_titles(view, &cell).await.unwrap(), vec![Value::Utf8("kept".into()), Value::Utf8("own".into())]);
    }

    #[tokio::test]
    async fn a_child_whose_key_lease_ends_before_its_mark_lease_reads_its_row_of_a_group_its_parent_revoked_as_absent() {
        use rtdb_unit_store::keyrings::L_KEY;
        let (cell, parent, child) = a_child_whose_key_leases_end_before_its_mark_lease(true).await;
        let cancellation = CancellationToken::new();
        let inventory_sha256 = parent.maintenance().applied_head().await.unwrap().meta.custody_inventory([5; 16]).unwrap().sha256;
        parent.handle.transact(single(5, Op::RevokeCustodyGroup { group: [5; 16], inventory_sha256 }).into()).await.unwrap();
        cell.advance_lease(L_KEY / 2);
        let view = child.query().open(latest(), false, Timestamp(10), &cancellation).await.unwrap();
        assert_eq!(opened_titles(view, &cell).await.unwrap(), vec![Value::Utf8("kept".into()), Value::Utf8("own".into())]);
    }

    #[tokio::test]
    async fn a_read_at_a_cut_before_its_parent_revoked_and_destroyed_a_group_reads_the_groups_rows_as_absent() {
        use rtdb_unit_store::keyrings::L_KEY;
        let (cell, parent, child) = a_child_whose_key_leases_end_before_its_mark_lease(true).await;
        let cancellation = CancellationToken::new();
        let before = child.query().open(latest(), false, Timestamp(10), &cancellation).await.unwrap().cut;
        let inventory_sha256 = parent.maintenance().applied_head().await.unwrap().meta.custody_inventory([5; 16]).unwrap().sha256;
        parent.handle.transact(single(5, Op::RevokeCustodyGroup { group: [5; 16], inventory_sha256 }).into()).await.unwrap();
        assert!(fixture_custody_vault(&cell, &parent).await.destroyed([5; 16]).await.unwrap(), "the revocation destroyed the key at once");
        cell.advance_lease(L_KEY / 2);
        let notes = || Reads::Tables(vec![TableRef::new("public", "notes")]);
        for at in [At::Exactly(before.basis), At::AsOf(before.system_time)] {
            let view = child.query().open(QuerySource::new(at, notes()), false, Timestamp(10), &cancellation).await.unwrap();
            assert_eq!(opened_titles(view, &cell).await.unwrap(), vec![Value::Utf8("kept".into()), Value::Utf8("own".into())],
                "a read held at {at:?}, from before the revocation, masks the group's rows rather than erroring");
        }
    }

    #[tokio::test]
    async fn a_childs_row_whose_key_its_parent_destroyed_without_revoking_its_group_still_refuses_unit_unreadable() {
        use rtdb_unit_store::keyrings::L_KEY;
        let (cell, parent, child) = a_child_whose_key_leases_end_before_its_mark_lease(true).await;
        let cancellation = CancellationToken::new();
        fixture_custody_vault(&cell, &parent).await.revoke([5; 16]).await.unwrap();
        cell.advance_lease(L_KEY / 2);
        let view = child.query().open(latest(), false, Timestamp(10), &cancellation).await.unwrap();
        assert_eq!(opened_titles(view, &cell).await.unwrap_err().code, rtdb_fold_persisted::meta::UNIT_UNREADABLE);
    }

    /// Scans through a buffer pool of its own, so that no page an earlier read cached hides a deleted file.
    async fn scanned_titles(view: QueryView, cell: &TestCell) -> Result<Vec<Value>> {
        let catalog = CatalogSnapshot::new("xtdb", std::collections::BTreeMap::from([("xtdb".into(), DatabaseSnapshot::new(vec![view.snapshot.into_engine_read()], cell.storage().unshared_buffers(1 << 20), rtdb_query::open_source))]), false)?;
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
        let raw: Arc<dyn rtdb_unit_store::ObjectStore> = Arc::new(rtdb_testkit::memory_store::MemoryStore::default());
        let cell = TestCell::over(Arc::clone(&raw), Arc::new(|| Timestamp(10)),
            Arc::new(FixedWitnesses { lower: Timestamp(0), upper: Timestamp(1) }));
        let id = Uuid::from_u128(1);
        cell.create(id).await;
        let cancellation = CancellationToken::new();
        let writer = Attachment::new(DatabaseHandle::open(cell.writer(id, 1).await), Arc::clone(&cell.memory));
        writer.write().transact(note(1, 1, "erased").into(), &cancellation).await.unwrap();
        writer.write().transact(note(2, 2, "kept").into(), &cancellation).await.unwrap();
        writer.maintenance().retained_root(None).await.unwrap();
        writer.write().transact(erase_note(3, 1).into(), &cancellation).await.unwrap();
        let objects = || async {
            raw.list(Some(&rtdb_store::key::ObjectKey::new("~objects").unwrap())).await.unwrap().into_iter().map(|object| object.key)
                .collect::<BTreeSet<_>>()
        };
        let mut stale = Some(writer.query().open(latest(), false, Timestamp(10), &cancellation).await.unwrap());
        let superseded = objects().await;

        rewrite_erasures(&cell, id, &writer).await;
        for key in &superseded {
            raw.delete(key).await.unwrap();
        }
        let mut attempts = 0;
        let read = crate::restart::on_newest_root(|| {
            attempts += 1;
            let stale = stale.take();
            let (writer, cell, cancellation) = (&writer, &cell, &cancellation);
            async move {
                let view = match stale {
                    Some(view) => view,
                    None => writer.query().open(latest(), false, Timestamp(10), cancellation).await?,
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
        let database = cell.writer(id, 1).await.with_row_custody().unwrap();
        let group = [5; 16];
        database.token_authority().custody_vault().create(group).await.unwrap();
        let writer = Attachment::new(DatabaseHandle::open(database), Arc::clone(&cell.memory));
        writer.handle.transact(single(1, Op::CreateCustodyGroup { group }).into()).await.unwrap();
        let written = writer.handle.transact(write(2, "one", None).into()).await.unwrap();
        let inventory_sha256 = writer.maintenance().applied_head().await.unwrap().meta.custody_inventory(group).unwrap().sha256;
        writer.handle.transact(single(3, Op::RevokeCustodyGroup { group, inventory_sha256 }).into()).await.unwrap();

        for reply in both_heads(&writer, At::Exactly(written.basis)).await {
            assert_eq!(reply.require_live_custody_group(group).unwrap_err().code, rtdb_keys::plaintext_delivery::erased_under_view().code);
            let view = writer.open_view(reply, &notes_at(At::Exactly(written.basis)), false).await.unwrap();
            assert!(view.custody_scan.is_some());
            assert_eq!(titles(view, &cell).await, vec![Value::Utf8("one".into())]);
        }
    }

    #[tokio::test]
    async fn both_heads_give_a_scoped_read_the_same_label_filter() {
        use rtdb_tx::transact::Declaration;
        use rtdb_fold_persisted::meta::Visibility;
        use rtdb_budget::kernel::LabelScope;

        let cell = TestCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(1);
        cell.create(id).await;
        let writer = Attachment::new(DatabaseHandle::open(cell.writer(id, 1).await), Arc::clone(&cell.memory));
        let cancel = CancellationToken::new();
        let declared = single(1, Op::Declare {
            table: TableRef::new("public", "notes"), change: Declaration::Visibility(Visibility { column: "label".into() }),
        });
        assert_eq!(writer.write().transact(declared.into(), &cancel).await.unwrap().outcome, Outcome::Then);
        let mut labelled = write(2, "row", None);
        let Op::Put { rows, .. } = &mut labelled.ops[0] else { unreachable!() };
        rows[0].cells.insert("label".into(), Cell::Value(Value::Binary(vec![1])));
        let raw = writer.write().transact(labelled.into(), &cancel).await.unwrap();
        let scope = ServingScope {
            labels: LabelScope { read: BTreeSet::from([vec![1]]), write: BTreeSet::from([vec![1]]) },
            receipt_namespace: [7; 32], custody_evidence: false, hold: None,
        };

        let mut filters = Vec::new();
        for reply in both_heads(&writer, At::Exactly(raw.basis)).await {
            let source = QuerySource::new(At::Latest, Reads::Unknown);
            let (view, basis) = scope.query(&reply, &writer.storage, &writer.memory, source, Timestamp(11)).await.unwrap();
            assert_eq!(basis, raw.basis);
            filters.push(format!("{:?}", view.labels));
        }
        assert_eq!(filters[0], filters[1]);
    }

    /// A writer that committed row 1 ("one") and was then superseded by a successor on another node, which writes on while
    /// the first writer's mirror stays where it was: the first writer, the successor and the basis of row 1.
    async fn superseded_writer() -> (TestCell, Attachment, MultiDatabase, Basis) {
        let cell = TestCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(1);
        cell.create(id).await;
        let writer = Attachment::new(DatabaseHandle::open(cell.writer(id, 1).await), Arc::clone(&cell.memory));
        let written = writer.write().transact(note(1, 1, "one").into(), &CancellationToken::new()).await.unwrap().basis;
        let successor = cell.writer(id, 2).await;
        (cell, writer, successor, written)
    }

    #[tokio::test]
    async fn an_exact_read_at_an_old_cut_is_served_from_the_mirror_while_the_log_runs_ahead_with_row_writes() {
        let (cell, writer, mut successor, written) = superseded_writer().await;
        for key in 2..6 {
            successor.apply_transaction(&note(key, i64::from(key), "later")).await.unwrap();
        }

        let mirrored = writer.handle.mirrored_head(At::Exactly(written)).await.unwrap().expect("row writes leave the mirror serving");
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
            successor.apply_transaction(&note(key, i64::from(key), "later")).await.unwrap();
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
        let first = writer.write().transact(write(1, "one", None).into(), &cancellation).await.unwrap();
        writer.maintenance().set_history_window(Duration::from_micros(100)).await.unwrap();
        clock.store(first.system_time.0 + 1_000_000, Ordering::Relaxed);
        writer.write().transact(write(2, "two", None).into(), &cancellation).await.unwrap();

        let source = notes_at(At::Exactly(first.basis));
        let (reply, admitted) = writer.mirror_admits(&source).await.unwrap().expect("a quiet writer's mirror serves");
        let view = writer.open_admitted(reply, admitted, &source, false).await.unwrap();
        assert_eq!(view.cut.basis, first.basis);
        assert_eq!(titles(view, &cell).await, vec![Value::Utf8("one".into())]);
    }

    #[tokio::test]
    async fn an_exact_read_at_an_old_cut_takes_the_confirmed_path_past_an_erase_and_reads_the_row_erased() {
        let (cell, writer, mut successor, written) = superseded_writer().await;
        successor.apply_transaction(&erase_note(2, 1)).await.unwrap();
        successor.apply_transaction(&note(3, 3, "later")).await.unwrap();

        assert!(writer.handle.mirrored_head(At::Exactly(written)).await.unwrap().is_none());
        let view = writer.query().open(notes_at(At::Exactly(written)), false, Timestamp(10), &CancellationToken::new()).await.unwrap();
        assert_eq!(view.cut.basis, written);
        assert_eq!(titles(view, &cell).await, Vec::<Value>::new());
    }

    fn linearizable() -> QuerySource {
        QuerySource::new(At::Linearizable, Reads::Unknown)
    }

    /// Node 1 writes `id`, then node 2 takes it over and writes too: the deposed writer and its successor.
    async fn deposed_writer(cell: &TestCell, id: Uuid) -> (Attachment, Attachment, Basis) {
        let serving = |database| Attachment::new(DatabaseHandle::open(database), Arc::clone(&cell.memory));
        cell.create(id).await;
        let cancellation = CancellationToken::new();
        let db_writer = serving(cell.writer(id, 1).await);
        let first = db_writer.write().transact(note(1, 1, "one").into(), &cancellation).await.unwrap().basis;
        let view = db_writer.query().open(linearizable(), false, Timestamp(1000), &cancellation).await.unwrap();
        assert_eq!(view.cut.basis, first, "a linearizable read is served while the writer holds");
        let successor = serving(cell.writer(id, 2).await);
        let second = successor.write().transact(note(2, 2, "two").into(), &cancellation).await.unwrap().basis;
        (db_writer, successor, second)
    }

    #[tokio::test]
    async fn a_resend_to_the_writer_with_the_same_fingerprint_returns_the_decided_outcome() {
        let cell = TestCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(9);
        cell.create(id).await;
        let writer = Attachment::new(DatabaseHandle::open(cell.writer(id, 1).await), Arc::clone(&cell.memory));
        let cancellation = CancellationToken::new();
        let fingerprinted = |title: &str, fingerprint: [u8; 32]| Transact { custody_request_digest: Some(fingerprint), ..note(3, 1, title) };
        let decided = writer.write().transact(fingerprinted("first", [5; 32]).into(), &cancellation).await.unwrap();
        assert_eq!(decided.outcome, Outcome::Then);
        let answered = writer.write().transact(fingerprinted("resolved again", [5; 32]).into(), &cancellation).await.unwrap();
        assert_eq!((answered.basis, &answered.outcome, answered.replayed), (decided.basis, &Outcome::Then, true),
            "a resend resolved afresh under the same key and fingerprint is answered the decided outcome");
        let refused = writer.write().transact(fingerprinted("another", [6; 32]).into(), &cancellation).await.unwrap_err();
        assert_eq!(refused.code, "rtdb/idempotency-key", "another fingerprint under the key is refused");
    }

    #[tokio::test]
    async fn a_deposed_writer_refuses_a_linearizable_read_instead_of_serving_it_stale() {
        let cell = TestCell::new(Arc::new(|| Timestamp(10)));
        let cancellation = CancellationToken::new();
        let (db_writer, successor, second) = deposed_writer(&cell, Uuid::from_u128(7)).await;
        let refusal = db_writer.query().open(linearizable(), false, Timestamp(1000), &cancellation).await.err().unwrap();
        assert_eq!(refusal.code, rtdb_value::error::NOT_HELD, "the deposed writer does not answer from its stale state");
        let store = StoreRead {
            range: KeyRange { start: Vec::new(), end: None },
            after: None, limit: 1, projection: rtdb_store::read::Projection::Keys, filter: None, reverse: false,
        };
        assert_eq!(db_writer.store().read_store(store, At::Linearizable, Timestamp(1000), &cancellation).await.err().unwrap().code,
            rtdb_value::error::NOT_HELD, "the byte store is fenced the same way");
        let view = successor.query().open(linearizable(), false, Timestamp(1000), &cancellation).await.unwrap();
        assert_eq!(view.cut.basis, second, "the new writer serves its own commit");
    }

    #[tokio::test]
    async fn a_deposed_writer_cannot_commit_once_another_member_takes_over() {
        let cell = TestCell::new(Arc::new(|| Timestamp(10)));
        let cancellation = CancellationToken::new();
        let (db_writer, successor, second) = deposed_writer(&cell, Uuid::from_u128(7)).await;
        let refused = db_writer.write().transact(note(99, 99, "deposed").into(), &cancellation).await;
        assert!(refused.is_err(), "a deposed writer's write does not commit: {refused:?}");
        let view = successor.query().open(linearizable(), false, Timestamp(1000), &cancellation).await.unwrap();
        assert_eq!(view.cut.basis, second, "the deposed writer's writes are visible nowhere");
    }

    #[tokio::test]
    async fn adapter_empty_read_keeps_a_bounded_delivery_view() {
        let cell = TestCell::new(Arc::new(|| Timestamp(100)));
        let id = Uuid::from_u128(1);
        cell.create(id).await;
        let driver = Attachment::new(DatabaseHandle::open(cell.writer(id, 1).await), Arc::clone(&cell.memory));
        let ranges = vec![crate::feeds::AdapterRange {
            table: TableRef::new("public", "bytes"), start: Vec::new(), end: None, after: None, reverse: false, limit: None,
        }];
        let (read, view) = driver.adapter_read(ranges, None, crate::feeds::AdapterReadEvidence::Digest, &CancellationToken::new()).await.unwrap();
        assert_eq!(read.cut.basis.database_id(), *id.as_bytes());
        assert_eq!(read.ranges, vec![crate::feeds::AdapterPage { rows: vec![], resume: None }]);
        let grant = view.grant(&CancellationToken::new()).await.unwrap();
        assert!(grant.is_bounded());
        grant.transport().check().unwrap();
    }

    /// A byte-table writer that flushes after each of its writes but the last, so that each earlier write lands in a
    /// file of its own and the last stays live. The clock passes the cell's flush age before each flush, so every flush
    /// cuts, and nothing compacts: the cell runs no compaction job.
    async fn byte_table(writes: &[(&[u8], Option<&[u8]>)]) -> (TestCell, Attachment) {
        use bytes::Bytes;
        use rtdb_tx::adapter_request as adapter;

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
                database_id: rtdb_budget::kernel::log_database_id(writer.database_id()).0,
                retry_key: (index as u64 + 1).to_be_bytes().repeat(2),
                requested: Timestamp(clock.fetch_add(10, Ordering::SeqCst) + 10),
                guards: vec![],
                ops: vec![op],
                alternative: None,
                anchor: None,
            };
            writer.writes().adapter_submit(epoch, [4; 32], submit).await.unwrap();
            if index + 1 < writes.len() {
                clock.fetch_add(61_000_000, Ordering::SeqCst);
                assert!(writer.flush_writer().flush().await.unwrap().is_some(), "a write past the flush age is flushed");
            }
        }
        let driver = Attachment::new(DatabaseHandle::open(writer), Arc::clone(&cell.memory));
        (cell, driver)
    }

    fn byte_range(start: &[u8], end: Option<&[u8]>, after: Option<&[u8]>, reverse: bool, limit: usize) -> crate::feeds::AdapterRange {
        crate::feeds::AdapterRange {
            table: TableRef::new("public", "bytes"), start: start.to_vec(), end: end.map(<[u8]>::to_vec),
            after: after.map(<[u8]>::to_vec), reverse, limit: std::num::NonZeroUsize::new(limit),
        }
    }

    fn page_keys(page: &crate::feeds::AdapterPage) -> Vec<Vec<u8>> {
        page.rows.iter().map(|(key, _, _)| key.clone()).collect()
    }

    #[tokio::test]
    async fn a_narrow_adapter_range_decodes_fewer_pages_than_a_wide_one() {
        let keys: [&[u8]; 8] = [b"a", b"b", b"c", b"d", b"e", b"f", b"g", b"h"];
        let (_cell, driver) = byte_table(&keys.map(|key| (key, Some(&b"v"[..])))).await;
        let cancel = CancellationToken::new();
        let table = TableRef::new("public", "bytes");
        let (narrow, _) = driver.adapter_read(vec![byte_range(b"b", Some(b"c"), None, false, 0)], None, crate::feeds::AdapterReadEvidence::None, &cancel).await.unwrap();
        assert_eq!(page_keys(&narrow.ranges[0]), vec![b"b".to_vec()]);
        let (wide, _) = driver.adapter_read(vec![byte_range(b"", None, None, false, 0)], None, crate::feeds::AdapterReadEvidence::None, &cancel).await.unwrap();
        assert_eq!(page_keys(&wide.ranges[0]).len(), keys.len());
        let (narrow, wide) = (narrow.work[&table], wide.work[&table]);
        assert_eq!(wide.scan.map(|scan| scan.files), Some(keys.len() as u64 - 1), "each flushed write is a file of its own");
        assert_eq!(narrow.scan, wide.scan, "a complete scan reads the same population whatever the range");
        assert_eq!(wide.scan.and_then(|scan| scan.versions), Some(keys.len() as u64));
        assert!(narrow.ordered_pages < wide.ordered_pages, "{narrow:?} {wide:?}");
        assert!(narrow.ordered_versions < wide.ordered_versions, "{narrow:?} {wide:?}");

        let (limited, _) = driver.adapter_read(vec![byte_range(b"", None, None, false, 2)], None, crate::feeds::AdapterReadEvidence::None, &cancel).await.unwrap();
        assert!(limited.work[&table].ordered_pages < wide.ordered_pages, "a limited page stops seeking once it is full");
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
        let (whole, _) = driver.adapter_read(vec![byte_range(b"", None, None, false, 0)], None, crate::feeds::AdapterReadEvidence::None, &cancel).await.unwrap();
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
            let (read, _) = driver.adapter_read(vec![range.clone()], None, crate::feeds::AdapterReadEvidence::None, &cancel).await.unwrap();
            assert_eq!(read.ranges[0], crate::feeds::AdapterPage { rows: expected, resume }, "{range:?}");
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
                let (read, _) = driver.adapter_read(vec![range], None, crate::feeds::AdapterReadEvidence::None, &cancel).await.unwrap();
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
    async fn an_exact_adapter_read_proves_a_cold_restore_marker() {
        use crate::feeds::AdapterReadEvidence::Exact;

        let cell = TestCell::new(Arc::new(|| Timestamp(100)));
        let id = Uuid::from_u128(1);
        cell.create(id).await;
        let mut writer = cell.writer(id, 1).await;
        let kept = writer.apply_transaction(&note(1, 1, "kept")).await.unwrap();
        writer.apply_transaction(&note(2, 2, "undone")).await.unwrap();
        let parked = writer.seat_lifecycle().park_cold().await.unwrap();
        let cold = writer.seat_lifecycle().seal_parked(parked).await.unwrap();
        let log = cell.logs().database_log(Arc::new(cell.logs().handle(1)), id);
        let mut restorer = cell.storage().reader_database(id).await.unwrap();
        let (restored, _) = restorer.forks().restore_cold(&log, kept.system_time, cold.version).await.unwrap();
        let marker = restored.value.recorded().0;
        assert!(marker > cold.value.recorded().0);

        let reader = Attachment::new(DatabaseHandle::open(cell.reader(id).await), Arc::clone(&cell.memory));
        let cancel = CancellationToken::new();
        let (read, _) = reader.adapter_read(vec![], Some(marker), Exact, &cancel).await.unwrap();
        let seal = read.exact_seal.unwrap();
        assert!(read.frame_digest.is_some());
        assert_eq!(seal.genesis.base.0, marker);
        assert!(seal.seal.unwrap().verifies_batch(&seal.genesis.header()));
        assert_eq!(reader.adapter_exact_seal(marker, &cancel).await.unwrap(), Some(seal));
        let (read, _) = reader.adapter_read(vec![], Some(kept.basis.position()), Exact, &cancel).await.unwrap();
        assert!(read.exact_seal.is_some());
    }

    #[tokio::test]
    async fn adapter_readback_keeps_exact_rows_and_receipt_across_a_pinned_segment_drop() {
        use bytes::Bytes;
        use crate::feeds::AdapterReadEvidence::Exact;
        use rtdb_tx::adapter_request::{self as adapter, Evidence, Key, Op, Value as AdapterValue};

        let clock = Arc::new(AtomicI64::new(100));
        let cell = TestCell::new({
            let clock = Arc::clone(&clock);
            Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
        });
        let id = Uuid::from_u128(1);
        cell.create(id).await;
        let mut writer = cell.writer(id, 1).await;
        writer.set_history_window(Duration::from_micros(1)).await.unwrap();
        let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
        let driver = Attachment::new(DatabaseHandle::open(writer), Arc::clone(&cell.memory));
        let cancel = CancellationToken::new();
        let table = TableRef::new("public", "bytes");
        let principal = [4; 32];
        let request = |retry, micros, value: &'static [u8]| adapter::Submit {
            database_id: rtdb_budget::kernel::log_database_id(*id.as_bytes()).0,
            retry_key: vec![retry; 16],
            requested: Timestamp(micros),
            guards: vec![],
            ops: vec![Op::Put {
                key: Key { table: table.clone(), bytes: Bytes::from_static(b"k") },
                value: Bytes::from_static(value),
            }],
            alternative: None,
            anchor: None,
        };
        let initial = request(1, 100, b"one");
        let (first, original) = driver.adapter_submit(epoch, principal, initial.clone(), rtdb_tx::adapter_request::SubmitSeal::Exact, None, &cancel).await.unwrap();
        let Some(Evidence::Applied { batch_digest, .. }) = &first.adapter else { panic!("the batch applied") };
        let position = first.basis.position();
        let range = byte_range(b"k", Some(b"k\0"), None, false, 1);
        let (live, _) = driver.adapter_read(vec![range.clone()], Some(position), Exact, &cancel).await.unwrap();
        assert_eq!(first.system_time, live.cut.system_time);
        let live_digest = live.frame_digest.expect("the committed frame has a digest");
        assert_ne!(live_digest, *batch_digest);
        assert_eq!(driver.adapter_exact_seal(position, &cancel).await.unwrap(), original);
        assert_eq!(live.exact_seal, original);
        driver.maintenance().flush().await.unwrap();
        driver.maintenance().pin_time("original", first.system_time, Timestamp(10_000)).await.unwrap();

        clock.store(1_000, Ordering::SeqCst);
        driver.adapter_submit(epoch, principal, request(2, 1_000, b"two"), rtdb_tx::adapter_request::SubmitSeal::Exact, None, &cancel).await.unwrap();
        let log = cell.logs().database_log(Arc::new(cell.logs().handle(1)), id);
        let segment = log.head().await.unwrap().value.segment().unwrap();
        let cold = driver.maintenance().park_cold().await.unwrap();
        assert!(log.segments.read(&segment, segment.genesis.base, 1).await.is_ok());
        log.maintenance.drop_segment(&segment, cold.value.checkpoint().unwrap()).await.unwrap();
        assert!(log.segments.read(&segment, segment.genesis.base, 1).await.is_err());

        let mut writer = cell.writer(id, 2).await;
        let next_epoch = writer.writes().adapter_writer().await.unwrap().epoch;
        let reopened = Attachment::new(DatabaseHandle::open(writer), Arc::clone(&cell.memory));
        let (replay, seal) = reopened.adapter_submit(next_epoch, principal, initial, rtdb_tx::adapter_request::SubmitSeal::Exact, None, &cancel).await.unwrap();
        // The receipt no longer carries a replay flag: a replay is the first receipt again.
        assert_eq!((replay.basis, replay.adapter), (first.basis, first.adapter.clone()));
        assert_eq!(seal, original);

        let (read, _) = reopened.adapter_read(vec![range.clone()], Some(position), Exact, &cancel).await.unwrap();
        assert_eq!(read.frame_digest, Some(live_digest));
        assert_eq!(read.exact_seal, original);
        assert_eq!(read.ranges[0].rows[0].1, AdapterValue::Bytes(Bytes::from_static(b"one")));

        reopened.maintenance().release_pin("original").await.unwrap();
        clock.store(2_000, Ordering::SeqCst);
        reopened.adapter_submit(next_epoch, principal, request(3, 2_000, b"three"), rtdb_tx::adapter_request::SubmitSeal::Exact, None, &cancel).await.unwrap();
        reopened.maintenance().flush().await.unwrap();
        let refused = reopened.adapter_read(vec![range], Some(position), Exact, &cancel).await.err().unwrap();
        assert_eq!(refused.code, rtdb_value::error::CUT_RETIRED);
    }

    #[tokio::test]
    async fn adapter_changes_page_across_a_flush_and_mark_a_cursor_inside_a_restore() {
        use bytes::Bytes;
        use rtdb_tx::adapter_request as adapter;
        use crate::{feeds::{AdapterChange, AdapterChanges, AdapterChangesRequest}};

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
                database_id: rtdb_budget::kernel::log_database_id(writer.database_id()).0,
                retry_key: vec![retry; 16],
                requested,
                guards: vec![],
                ops: vec![adapter::Op::Put {
                    key: adapter::Key { table: TableRef::new("public", "bytes"), bytes: Bytes::from_static(b"k") },
                    value: Bytes::from_static(value),
                }],
                alternative: None,
                anchor: None,
            };
            writer.writes().adapter_submit(epoch, [4; 32], submit).await.unwrap()
        }
        let first = put(&mut writer, &clock, epoch, 1, b"one").await;
        writer.flush_writer().flush().await.unwrap();
        let second = put(&mut writer, &clock, epoch, 2, b"two").await;
        writer.flush_writer().flush().await.unwrap();

        let driver = Attachment::new(DatabaseHandle::open(writer), Arc::clone(&cell.memory));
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

        let outside = rtdb_budget::kernel::LabelScope { read: BTreeSet::from([vec![1]]), ..Default::default() };
        let AdapterChanges::Touches { touches: scoped, .. } = driver.adapter_changes(request(0, Some(outside)), &cancel).await.unwrap() else {
            panic!("no restore lies under the cursor")
        };
        assert_eq!(scoped.len(), touches.len());
        assert!(scoped.iter().all(|touch| !touch.visible), "a scope that cannot read the unlabelled byte table sees none of its touches");

        let range = crate::feeds::AdapterRange {
            table: table.clone(), start: Vec::new(), end: None, after: None, reverse: false, limit: None,
        };
        let (read, _) = driver.adapter_read(vec![range], None, crate::feeds::AdapterReadEvidence::Digest, &cancel).await.unwrap();
        assert!(read.frame_digest.is_some(), "the cut's frame digest is delivered as its evidence");
        let origins = read.ranges[0].rows.iter().map(|(key, _, origin)| (key.clone(), *origin)).collect::<Vec<_>>();
        assert_eq!(origins, vec![(b"k".to_vec(), crate::feeds::AdapterOrigin { database: None, position: second.basis.position() })],
            "the visible version's own write position");

        driver.maintenance().restore_to(first.system_time, None).await.unwrap();
        let restored = driver.adapter_changes(request(second.basis.position(), None), &cancel).await.unwrap();
        let AdapterChanges::Restored { cap, at, .. } = restored else { panic!("a cursor in the undone interval reads its marker: {restored:?}") };
        assert!(cap <= second.basis.position() && second.basis.position() < at, "{cap} {at}");

        clock.store(10_000, Ordering::SeqCst);
        driver.maintenance().set_history_window(std::time::Duration::from_micros(5)).await.unwrap();
        driver.maintenance().retained_root(None).await.unwrap();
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
        use rtdb_tx::adapter_request as adapter;
        use crate::{feeds::{AdapterChange, AdapterChanges, AdapterChangesRequest}};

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
        writer.apply_transaction(&single(2, Op::Declare { table: table.clone(), change: rtdb_tx::transact::Declaration::Erasable })).await.unwrap();
        clock.store(110, Ordering::SeqCst);
        let submit = adapter::Submit {
            database_id: rtdb_budget::kernel::log_database_id(writer.database_id()).0,
            retry_key: vec![1; 16],
            requested: Timestamp(110),
            guards: vec![],
            ops: [(&b"erased"[..], &b"pii"[..]), (&b"kept"[..], &b"live"[..])].into_iter().map(|(key, value)| adapter::Op::Put {
                key: adapter::Key { table: table.clone(), bytes: Bytes::from_static(key) }, value: Bytes::from_static(value),
            }).collect(),
            alternative: None,
            anchor: None,
        };
        let written = writer.writes().adapter_submit(epoch, [4; 32], submit).await.unwrap().basis.position();
        clock.store(120, Ordering::SeqCst);
        let erase = Op::Erase { table: table.clone(), ids: vec![EntityId::Binary(b"erased".to_vec())], permit_digest: None };
        let erased = writer.apply_transaction(&single(3, erase)).await.unwrap().basis.position();

        let driver = &Attachment::new(DatabaseHandle::open(writer), Arc::clone(&cell.memory));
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

    #[tokio::test]
    async fn adapter_changes_refuse_below_the_pinned_floor_and_mask_erased_deletes() {
        use bytes::Bytes;
        use rtdb_tx::adapter_request as adapter;
        use crate::feeds::{AdapterChange, AdapterChanges, AdapterChangesRequest, read_adapter_changes_from_floor};

        let clock = Arc::new(AtomicI64::new(100));
        let cell = TestCell::new({
            let clock = Arc::clone(&clock);
            Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
        });
        let id = Uuid::from_u128(2);
        cell.create(id).await;
        let mut writer = cell.writer(id, 1).await;
        let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
        let table = TableRef::new("public", "bytes");
        writer.apply_transaction(&single(2, Op::Declare { table: table.clone(), change: rtdb_tx::transact::Declaration::Erasable })).await.unwrap();
        let database_id = rtdb_budget::kernel::log_database_id(writer.database_id()).0;
        let submit = |retry: u8, micros: i64, ops| adapter::Submit {
            database_id,
            retry_key: vec![retry; 16],
            requested: Timestamp(micros),
            guards: vec![],
            ops,
            alternative: None,
            anchor: None,
        };
        clock.store(110, Ordering::SeqCst);
        let put_erased = writer.writes().adapter_submit(epoch, [4; 32], submit(1, 110, vec![adapter::Op::Put {
            key: adapter::Key { table: table.clone(), bytes: Bytes::from_static(b"secret") },
            value: Bytes::from_static(b"pii"),
        }])).await.unwrap().basis.position();
        clock.store(120, Ordering::SeqCst);
        let deleted_erased = writer.writes().adapter_submit(epoch, [4; 32], submit(2, 120, vec![adapter::Op::Delete(
            adapter::Key { table: table.clone(), bytes: Bytes::from_static(b"secret") },
        )])).await.unwrap().basis.position();
        clock.store(130, Ordering::SeqCst);
        let kept_put = writer.writes().adapter_submit(epoch, [4; 32], submit(3, 130, vec![adapter::Op::Put {
            key: adapter::Key { table: table.clone(), bytes: Bytes::from_static(b"kept") },
            value: Bytes::from_static(b"live"),
        }])).await.unwrap().basis.position();
        clock.store(140, Ordering::SeqCst);
        let erase = Op::Erase { table: table.clone(), ids: vec![EntityId::Binary(b"secret".to_vec())], permit_digest: None };
        let _erased = writer.apply_transaction(&single(4, erase)).await.unwrap().basis.position();

        let handle = DatabaseHandle::open(writer);
        let head = handle.current_head().await.unwrap();
        let files = handle.files();
        let request = |after, through| AdapterChangesRequest {
            table: table.clone(), ranges: Vec::new(), after, through, scope: None,
        };
        let AdapterChanges::Expired { floor, .. } =
            read_adapter_changes_from_floor(&head, &files, &request(0, None), deleted_erased).await.unwrap()
        else {
            panic!("cursor zero below a positive pinned floor must expire");
        };
        assert_eq!(floor, deleted_erased);
        let AdapterChanges::Expired { floor, .. } =
            read_adapter_changes_from_floor(&head, &files, &request(put_erased, None), deleted_erased).await.unwrap()
        else {
            panic!("cursor strictly below the pinned floor must expire");
        };
        assert_eq!(floor, deleted_erased);

        let AdapterChanges::Touches { touches, .. } =
            read_adapter_changes_from_floor(&head, &files, &request(0, Some(kept_put)), 0).await.unwrap()
        else {
            panic!("expected masked changes through kept_put");
        };
        assert_eq!(
            touches.into_iter().map(|touch| (touch.at, touch.key, touch.change)).collect::<Vec<_>>(),
            vec![(kept_put, b"kept".to_vec(), AdapterChange::Put(b"live".to_vec()))],
            "both the put and delete of an erased key are masked even when the erase lies past through",
        );
    }

    #[tokio::test]
    async fn adapter_read_reports_genesis_census_register_identity() {
        use rtdb_fold_persisted::{meta::DEFAULT_HISTORY_WINDOW, placed_roots::ColdImage};
        use rtdb_format::census::{CensusGroup, CensusRegister};

        let cell = TestCell::new(Arc::new(|| Timestamp(100)));
        let id = Uuid::from_u128(101);
        let register = CensusRegister::new(3, vec![
            CensusGroup { name: "data".into(), prefix: b"d/".to_vec() },
            CensusGroup { name: "search".into(), prefix: b"s/".to_vec() },
        ]).unwrap();
        let birth = ColdImage::empty_birth(DEFAULT_HISTORY_WINDOW, None, register.clone()).unwrap();
        cell.logs().bear(id, &birth).await.unwrap();

        let reader = Attachment::new(DatabaseHandle::open(cell.reader(id).await), Arc::clone(&cell.memory));
        let cancel = CancellationToken::new();
        for at in [None, Some(0)] {
            let (read, _) = reader.adapter_read(vec![], at, crate::feeds::AdapterReadEvidence::None, &cancel).await.unwrap();
            assert_eq!(read.cut.basis.position(), 0);
            assert_eq!(read.register.version(), register.version());
            assert_eq!(read.register.digest(), register.digest());
        }
    }

    #[tokio::test]
    async fn adapter_read_tracks_census_register_identity_across_edits_and_historical_cuts() {
        use rtdb_fold_persisted::{meta::DEFAULT_HISTORY_WINDOW, placed_roots::ColdImage};
        use rtdb_format::census::{CensusGroup, CensusRegister};

        let clock = Arc::new(AtomicI64::new(100));
        let cell = TestCell::new({
            let clock = Arc::clone(&clock);
            Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
        });
        let id = Uuid::from_u128(102);
        let r1 = CensusRegister::new(1, vec![CensusGroup { name: "a".into(), prefix: b"a/".to_vec() }]).unwrap();
        let r2 = CensusRegister::new(2, vec![CensusGroup { name: "b".into(), prefix: b"b/".to_vec() }]).unwrap();
        let r3 = CensusRegister::new(3, vec![CensusGroup { name: "c".into(), prefix: b"c/".to_vec() }]).unwrap();
        let birth = ColdImage::empty_birth(DEFAULT_HISTORY_WINDOW, None, r1.clone()).unwrap();
        cell.logs().bear(id, &birth).await.unwrap();

        let mut writer = cell.writer(id, 1).await;
        let cut1 = writer.apply_transaction(&note(1, 1, "before-edit")).await.unwrap();
        let reader = Attachment::new(DatabaseHandle::open(cell.reader(id).await), Arc::clone(&cell.memory));
        let cancel = CancellationToken::new();

        // Reader before the first edit observes R1 at head.
        let (before, _) = reader.adapter_read(vec![], None, crate::feeds::AdapterReadEvidence::None, &cancel).await.unwrap();
        assert_eq!(before.cut.basis.position(), cut1.basis.position());
        assert_eq!((before.register.version(), before.register.digest()), (r1.version(), r1.digest()));

        // Edit to R2: the same reader now sees R2 at head, and R1 at the pre-edit cut.
        writer.edit_census_register(r2.clone()).await.unwrap();
        let (after_edit_head, _) = reader.adapter_read(vec![], None, crate::feeds::AdapterReadEvidence::None, &cancel).await.unwrap();
        assert_eq!((after_edit_head.register.version(), after_edit_head.register.digest()), (r2.version(), r2.digest()));
        let (at_cut1_before_tx2, _) = reader.adapter_read(vec![], Some(cut1.basis.position()), crate::feeds::AdapterReadEvidence::None, &cancel).await.unwrap();
        assert_eq!((at_cut1_before_tx2.register.version(), at_cut1_before_tx2.register.digest()), (r1.version(), r1.digest()));

        // Commit tx2 under R2, then edit to R3 and commit tx3 under R3.
        clock.store(200, Ordering::SeqCst);
        let cut2 = writer.apply_transaction(&note(2, 2, "under-r2")).await.unwrap();
        writer.edit_census_register(r3.clone()).await.unwrap();
        clock.store(300, Ordering::SeqCst);
        let cut3 = writer.apply_transaction(&note(3, 3, "under-r3")).await.unwrap();

        for (at, expected) in [
            (Some(cut1.basis.position()), &r1),
            (Some(cut2.basis.position()), &r2),
            (Some(cut3.basis.position()), &r3),
            (None, &r3),
        ] {
            let (read, _) = reader.adapter_read(vec![], at, crate::feeds::AdapterReadEvidence::None, &cancel).await.unwrap();
            assert_eq!((read.register.version(), read.register.digest()), (expected.version(), expected.digest()));
        }
    }

    #[tokio::test]
    async fn adapter_read_inherits_census_register_identity_for_native_and_filtered_forks() {
        use rtdb_fold_persisted::{
            meta::DEFAULT_HISTORY_WINDOW, persisted::history::ForkFrom, placed_roots::{ColdImage, put_birth_root},
        };
        use rtdb_format::census::{CensusGroup, CensusRegister};
        use rtdb_value::lineage::ForkFilter;

        let clock = Arc::new(AtomicI64::new(100));
        let cell = TestCell::new({
            let clock = Arc::clone(&clock);
            Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
        });
        let parent_id = Uuid::from_u128(103);
        let native_before_edit = Uuid::from_u128(104);
        let native_at_head = Uuid::from_u128(105);
        let filtered_before_edit = Uuid::from_u128(106);
        let filtered_after_edit = Uuid::from_u128(107);

        let r1 = CensusRegister::new(1, vec![CensusGroup { name: "a".into(), prefix: b"a/".to_vec() }]).unwrap();
        let r2 = CensusRegister::new(2, vec![CensusGroup { name: "b".into(), prefix: b"b/".to_vec() }]).unwrap();
        let birth = ColdImage::empty_birth(DEFAULT_HISTORY_WINDOW, None, r1.clone()).unwrap();
        cell.logs().bear(parent_id, &birth).await.unwrap();

        let mut parent = cell.writer(parent_id, 1).await;
        let cut1 = parent.apply_transaction(&note(1, 1, "first")).await.unwrap();
        parent.edit_census_register(r2.clone()).await.unwrap();
        clock.store(200, Ordering::SeqCst);
        let cut2 = parent.apply_transaction(&note(2, 2, "second")).await.unwrap();
        let parked = parent.seat_lifecycle().park_cold().await.unwrap();
        parent.seat_lifecycle().seal_parked(parked).await.unwrap();

        let mut parent_reader = cell.storage().reader_database(parent_id).await.unwrap();
        let cancel = CancellationToken::new();

        // Native fork at the pre-edit cut inherits R1.
        let origin = parent_reader.forks().cold_fork_point(native_before_edit, ForkFrom::Position(cut1.basis.position())).await.unwrap();
        let cold = parent_reader.forks().shared_birth(native_before_edit, &origin, DEFAULT_HISTORY_WINDOW).await.unwrap();
        put_birth_root(cell.storage().store().as_ref(), native_before_edit, &cold).await.unwrap();
        cell.logs().database_log(Arc::new(cell.logs().handle(1)), native_before_edit)
            .adopt_fork(cold.root, cold.basis).await.unwrap();
        let reader = Attachment::new(DatabaseHandle::open(cell.reader(native_before_edit).await), Arc::clone(&cell.memory));
        let (read, _) = reader.adapter_read(vec![], None, crate::feeds::AdapterReadEvidence::None, &cancel).await.unwrap();
        assert_eq!((read.register.version(), read.register.digest()), (r1.version(), r1.digest()));

        // Native fork at head inherits R2 and keeps R1 at the inherited pre-edit cut.
        let origin = parent_reader.forks().cold_fork_point(native_at_head, ForkFrom::Head).await.unwrap();
        let cold = parent_reader.forks().shared_birth(native_at_head, &origin, DEFAULT_HISTORY_WINDOW).await.unwrap();
        put_birth_root(cell.storage().store().as_ref(), native_at_head, &cold).await.unwrap();
        cell.logs().database_log(Arc::new(cell.logs().handle(1)), native_at_head)
            .adopt_fork(cold.root, cold.basis).await.unwrap();
        let reader = Attachment::new(DatabaseHandle::open(cell.reader(native_at_head).await), Arc::clone(&cell.memory));
        let (head_read, _) = reader.adapter_read(vec![], None, crate::feeds::AdapterReadEvidence::None, &cancel).await.unwrap();
        assert_eq!((head_read.register.version(), head_read.register.digest()), (r2.version(), r2.digest()));
        let (past_read, _) = reader.adapter_read(vec![], Some(cut1.basis.position()), crate::feeds::AdapterReadEvidence::None, &cancel).await.unwrap();
        assert_eq!((past_read.register.version(), past_read.register.digest()), (r1.version(), r1.digest()));

        // Filtered fork at the pre-edit cut inherits R1; filtered fork at the post-edit cut inherits R2.
        let filter = ForkFilter::range(b"a/".to_vec(), Some(b"z/".to_vec())).unwrap();
        for (child, cut, expected) in [
            (filtered_before_edit, cut1, &r1),
            (filtered_after_edit, cut2, &r2),
        ] {
            let origin = parent_reader.forks().cold_fork_point(child, ForkFrom::Position(cut.basis.position())).await.unwrap();
            let at = rtdb_value::coord::TimedCut { basis: cut.basis, system_time: cut.system_time };
            let birth = parent_reader.forks().filtered_birth(child, &origin, DEFAULT_HISTORY_WINDOW, &filter, at).await.unwrap();
            put_birth_root(cell.storage().store().as_ref(), child, &birth).await.unwrap();
            cell.logs().database_log(Arc::new(cell.logs().handle(1)), child)
                .adopt_fork(birth.root, birth.basis).await.unwrap();
            let reader = Attachment::new(DatabaseHandle::open(cell.reader(child).await), Arc::clone(&cell.memory));
            let (read, _) = reader.adapter_read(vec![], None, crate::feeds::AdapterReadEvidence::None, &cancel).await.unwrap();
            assert_eq!((read.register.version(), read.register.digest()), (expected.version(), expected.digest()));
        }
    }

    #[tokio::test]
    async fn adapter_read_preserves_census_register_identity_across_restores() {
        use rtdb_fold_persisted::{meta::DEFAULT_HISTORY_WINDOW, placed_roots::ColdImage};
        use rtdb_format::census::{CensusGroup, CensusRegister};

        let clock = Arc::new(AtomicI64::new(100));
        let cell = TestCell::new({
            let clock = Arc::clone(&clock);
            Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
        });
        let id = Uuid::from_u128(108);
        let r1 = CensusRegister::new(1, vec![CensusGroup { name: "a".into(), prefix: b"a/".to_vec() }]).unwrap();
        let r2 = CensusRegister::new(2, vec![CensusGroup { name: "b".into(), prefix: b"b/".to_vec() }]).unwrap();
        let r3 = CensusRegister::new(3, vec![CensusGroup { name: "c".into(), prefix: b"c/".to_vec() }]).unwrap();
        let birth = ColdImage::empty_birth(DEFAULT_HISTORY_WINDOW, None, r1.clone()).unwrap();
        cell.logs().bear(id, &birth).await.unwrap();

        let mut writer = cell.writer(id, 1).await;
        let cut1 = writer.apply_transaction(&note(1, 1, "first")).await.unwrap();
        writer.edit_census_register(r2.clone()).await.unwrap();
        clock.store(200, Ordering::SeqCst);
        let cut2 = writer.apply_transaction(&note(2, 2, "second")).await.unwrap();
        writer.edit_census_register(r3.clone()).await.unwrap();
        clock.store(300, Ordering::SeqCst);
        writer.apply_transaction(&note(3, 3, "third")).await.unwrap();

        let reader = Attachment::new(DatabaseHandle::open(cell.reader(id).await), Arc::clone(&cell.memory));
        let cancel = CancellationToken::new();

        writer.forks().restore_to(cut2.system_time, None).await.unwrap();
        let (head_after_first, _) = reader.adapter_read(vec![], None, crate::feeds::AdapterReadEvidence::None, &cancel).await.unwrap();
        assert_eq!((head_after_first.register.version(), head_after_first.register.digest()), (r3.version(), r3.digest()));
        let (at_cut1, _) = reader.adapter_read(vec![], Some(cut1.basis.position()), crate::feeds::AdapterReadEvidence::None, &cancel).await.unwrap();
        assert_eq!((at_cut1.register.version(), at_cut1.register.digest()), (r1.version(), r1.digest()));

        let parked = writer.seat_lifecycle().park_cold().await.unwrap();
        let cold = writer.seat_lifecycle().seal_parked(parked).await.unwrap();
        let log = cell.logs().database_log(Arc::new(cell.logs().handle(1)), id);
        let mut restorer = cell.storage().reader_database(id).await.unwrap();
        let (restored, _) = restorer.forks().restore_cold(&log, cut1.system_time, cold.version).await.unwrap();
        let marker = restored.value.recorded().0;
        let cold_reader = Attachment::new(DatabaseHandle::open(cell.reader(id).await), Arc::clone(&cell.memory));
        for at in [None, Some(marker), Some(cut1.basis.position())] {
            let (read, _) = cold_reader.adapter_read(vec![], at, crate::feeds::AdapterReadEvidence::None, &cancel).await.unwrap();
            let expected = if at == Some(cut1.basis.position()) { &r1 } else { &r3 };
            assert_eq!((read.register.version(), read.register.digest()), (expected.version(), expected.digest()));
        }
    }

    #[tokio::test]
    async fn undone_positions_refuse_cut_undone_across_reads_and_nested_restores() {
        use bytes::Bytes;
        use rtdb_fold_persisted::meta::FoldMetaView as _;
        use rtdb_tx::adapter_request::{self as adapter, Value as AdapterValue};
        use crate::feeds::{AdapterRange, AdapterReadEvidence};

        let clock = Arc::new(AtomicI64::new(100));
        let cell = TestCell::new({
            let clock = Arc::clone(&clock);
            Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
        });
        let id = Uuid::from_u128(91);
        cell.create(id).await;
        let mut writer = cell.writer(id, 1).await;
        let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
        let table = TableRef::new("public", "bytes");
        async fn put(writer: &mut MultiDatabase, clock: &AtomicI64, epoch: u64, retry: u8, value: &'static [u8]) -> rtdb_tx::transact::Receipt {
            let requested = Timestamp(clock.fetch_add(100, Ordering::SeqCst) + 100);
            let submit = adapter::Submit {
                database_id: rtdb_budget::kernel::log_database_id(writer.database_id()).0,
                retry_key: vec![retry; 16],
                requested,
                guards: vec![],
                ops: vec![adapter::Op::Put {
                    key: adapter::Key { table: TableRef::new("public", "bytes"), bytes: Bytes::from_static(b"k") },
                    value: Bytes::from_static(value),
                }],
                alternative: None,
                anchor: None,
            };
            writer.writes().adapter_submit(epoch, [4; 32], submit).await.unwrap()
        }
        async fn value_at(reader: &Attachment, table: &TableRef, at: Option<u64>, cancel: &CancellationToken) -> rtdb_value::error::Result<AdapterValue> {
            let range = AdapterRange {
                table: table.clone(), start: Vec::new(), end: None, after: None, reverse: false, limit: None,
            };
            let (page, _) = reader.adapter_read(vec![range], at, AdapterReadEvidence::None, cancel).await?;
            Ok(page.ranges[0].rows[0].1.clone())
        }

        let first = put(&mut writer, &clock, epoch, 1, b"one").await;
        writer.flush_writer().flush().await.unwrap();
        let second = put(&mut writer, &clock, epoch, 2, b"two").await;
        writer.flush_writer().flush().await.unwrap();
        let third = put(&mut writer, &clock, epoch, 3, b"three").await;
        writer.flush_writer().flush().await.unwrap();

        let reader = Attachment::new(DatabaseHandle::open(cell.reader(id).await), Arc::clone(&cell.memory));
        let cancel = CancellationToken::new();

        // Before any restore, reads at p1, p2, p3 each return S_p.
        assert_eq!(value_at(&reader, &table, Some(first.basis.position()), &cancel).await.unwrap(), AdapterValue::Bytes(Bytes::from_static(b"one")));
        assert_eq!(value_at(&reader, &table, Some(second.basis.position()), &cancel).await.unwrap(), AdapterValue::Bytes(Bytes::from_static(b"two")));
        assert_eq!(value_at(&reader, &table, Some(third.basis.position()), &cancel).await.unwrap(), AdapterValue::Bytes(Bytes::from_static(b"three")));

        // First in-place restore back to `second`: positions in (second, m1) become undone.
        writer.forks().restore_to(second.system_time, None).await.unwrap();
        let m1 = writer.head().meta.restores().last().unwrap().at;
        assert_eq!(writer.head().meta.restores().last().unwrap().previous_marker, None);
        assert!(second.basis.position() < third.basis.position() && third.basis.position() < m1);

        let handle1 = DatabaseHandle::open(cell.reader(id).await);
        let head1 = handle1.coalesced_head().await.unwrap();
        let files1 = handle1.files();
        let exact_refused = rtdb_cell::database_handle::read_capture::exact(&head1, &files1, third.basis).await.unwrap_err();
        assert_eq!(exact_refused.code, rtdb_value::error::CUT_UNDONE);
        assert_eq!(rtdb_cell::database_handle::read_capture::resolve(&head1, &files1, At::AsOf(first.system_time)).await.unwrap().basis, first.basis);
        assert_eq!(rtdb_cell::database_handle::read_capture::resolve(&head1, &files1, At::AsOf(second.system_time)).await.unwrap().basis, second.basis);

        let reader_after_first = Attachment::new(handle1, Arc::clone(&cell.memory));
        let refused = value_at(&reader_after_first, &table, Some(third.basis.position()), &cancel).await.unwrap_err();
        assert_eq!(refused.code, rtdb_value::error::CUT_UNDONE, "after restore, reading p in (cap, marker) refuses Undone and never returns S_cap");
        assert_eq!(refused.context["restored-marker"], m1);
        assert_eq!(refused.context["cap-position"], second.basis.position());

        // Positions at or below cap read the exact same state before and after, across exact and as-of reads.
        assert_eq!(value_at(&reader_after_first, &table, Some(first.basis.position()), &cancel).await.unwrap(), AdapterValue::Bytes(Bytes::from_static(b"one")));
        assert_eq!(value_at(&reader_after_first, &table, Some(second.basis.position()), &cancel).await.unwrap(), AdapterValue::Bytes(Bytes::from_static(b"two")));
        assert_eq!(value_at(&reader_after_first, &table, None, &cancel).await.unwrap(), AdapterValue::Bytes(Bytes::from_static(b"two")));
        assert_eq!(value_at(&reader_after_first, &table, Some(m1), &cancel).await.unwrap(), AdapterValue::Bytes(Bytes::from_static(b"two")));

        // Write above m1, then apply a second nested restore back to `first`.
        let fourth = put(&mut writer, &clock, epoch, 4, b"four").await;
        writer.flush_writer().flush().await.unwrap();
        writer.forks().restore_to(first.system_time, None).await.unwrap();
        let m2 = writer.head().meta.restores().last().unwrap().at;
        assert_eq!(writer.head().meta.restores().last().unwrap().previous_marker, Some(m1), "nested restore links its predecessor marker");

        let handle2 = DatabaseHandle::open(cell.reader(id).await);
        let head2 = handle2.coalesced_head().await.unwrap();
        let files2 = handle2.files();
        for undone_pos in [second.basis.position(), third.basis.position(), m1, fourth.basis.position()] {
            let exact_err = rtdb_cell::database_handle::read_capture::exact(
                &head2, &files2, Basis::new(first.basis.database_id(), undone_pos),
            ).await.unwrap_err();
            assert_eq!(exact_err.code, rtdb_value::error::CUT_UNDONE);
        }
        assert_eq!(rtdb_cell::database_handle::read_capture::resolve(&head2, &files2, At::AsOf(first.system_time)).await.unwrap().basis, first.basis);

        let reader_after_second = Attachment::new(handle2, Arc::clone(&cell.memory));
        for undone_pos in [second.basis.position(), third.basis.position(), m1, fourth.basis.position()] {
            let err = value_at(&reader_after_second, &table, Some(undone_pos), &cancel).await.unwrap_err();
            assert_eq!(err.code, rtdb_value::error::CUT_UNDONE, "nested restore refuses pos {undone_pos}");
            assert_eq!(err.context["restored-marker"], m2);
            assert_eq!(err.context["cap-position"], first.basis.position());
        }
        assert_eq!(value_at(&reader_after_second, &table, Some(first.basis.position()), &cancel).await.unwrap(), AdapterValue::Bytes(Bytes::from_static(b"one")));
        assert_eq!(value_at(&reader_after_second, &table, None, &cancel).await.unwrap(), AdapterValue::Bytes(Bytes::from_static(b"one")));
        assert_eq!(value_at(&reader_after_second, &table, Some(m2), &cancel).await.unwrap(), AdapterValue::Bytes(Bytes::from_static(b"one")));
    }

}
