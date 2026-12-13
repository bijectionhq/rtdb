//! Kernel-facing serving for a placed database.

mod work_gate;
mod family_member;
mod owner_counters;
pub use owner_counters::CounterCoverage;
pub use family_member::{
    CROSS_POOL, FamilyPointGrant, FamilySubjectGrant, FamilySubjectHistory, MemberRead, MemberSubjectPage,
    MemberSubjectPosition, MemberSubjectWork,
};
pub use work_gate::WriterWorkGate;

use rtdb_shard::CapturedPlacement as _;
use rtdb_typed::{filter::WitnessSelection, summary_witness::SummaryWitness};
use std::future::Future;
use std::{collections::BTreeSet, sync::Arc, time::Duration};

use rtdb_budget::memory::MemoryBudget;
use rtdb_format::log_record::shard::ShardId;
use rtdb_value::{
    coord::{Cut as Basis, TimedCut as Cut, Version},
    error::{Anomaly, Result},
    id::{EntityId, TableRef},
    labels::ReaderScope,
    timestamp::Timestamp,
};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::{
    AttachmentHealth, DatabaseHandle, MinCut, ReplicaCut, ReplicaRead,
    feeds::{ChangePage, ChangeSource, Changes, MultiFollowerProgress, StreamFeed, change_page, merged_change_page},
    held_read::HeldRead,
    read_capture::CapturedHead,
    read_files::DatabaseFiles,
    read_progress::{AppliedProgress, FeedActivity, FeedAdvance, FeedFamilyBasis, FeedTouch, FeedWatch, InflightBasis},
    read_selector::{ReadPoint, ReadSelector},
    read_tokens::ReadTokens,
    sharded_read,
    transaction::{AnchorRouter, OrderedReceipt, OrderedTransaction},
};
use work_gate::{GateEntry, WritePermit, closing_anomaly};


/// A named local attachment that supplies a placed database to kernel-facing services.
pub trait ServingAttachment: crate::attached::LocalAttachment {
    fn placed(&self) -> &HostedDatabase;
}

/// A provider of the current attachment for requests that need only its serving ports.
pub trait ServingCatalog: Send + Sync {
    fn serving(&self, name: &str) -> Result<Arc<dyn ServingAttachment>>;
    fn serving_database(&self, database: [u8; 16]) -> Option<Arc<dyn ServingAttachment>>;
    fn require_current(&self, attachment: &Arc<dyn ServingAttachment>) -> Result<()>;
}

impl<A: ServingAttachment> ServingCatalog for crate::attached::LocalCatalog<A> {
    fn serving(&self, name: &str) -> Result<Arc<dyn ServingAttachment>> {
        self.database(name).map(|attachment| attachment as Arc<dyn ServingAttachment>)
    }

    fn serving_database(&self, database: [u8; 16]) -> Option<Arc<dyn ServingAttachment>> {
        self.open_database_map().values().find(|attachment| attachment.placed().database_id() == database)
            .map(|attachment| Arc::clone(attachment) as Arc<dyn ServingAttachment>)
    }

    fn require_current(&self, attachment: &Arc<dyn ServingAttachment>) -> Result<()> {
        self.with_current_attachment(attachment, || Ok(()))
    }
}

/// Checks a placed request against live access, its capability and its current catalog attachment.
pub fn check_attachment(
    attachment: &dyn ServingAttachment,
    principal: Option<&str>,
    check_capability: impl FnOnce() -> Result<()>,
    cancellation: &CancellationToken,
    require_current: impl FnOnce() -> Result<()>,
) -> Result<()> {
    attachment.placed().authorize_provisioned(principal)?;
    check_capability()?;
    if cancellation.is_cancelled() {
        return Err(interrupted());
    }
    require_current().map_err(|_| {
        Anomaly::from_code(crate::errors::UNAVAILABLE, "Database attachment changed during the request")
    })
}

/// Rechecks the speculative answer's admitted generation, floor and committed mask.
pub(crate) struct SpeculativeReadRelease {
    database: Arc<crate::DatabaseHandle>,
    generation: rtdb_value::coord::SpeculativeGeneration,
    position: u64,
    epoch: Option<u64>,
    pool: Option<String>,
    report: rtdb_typed::read::ReadReport,
    mask: [u8; 32],
}

impl crate::delivery::PlaintextReleaseCheck for SpeculativeReadRelease {
    fn require_current(&self) -> std::pin::Pin<Box<dyn Future<Output = Result<()>> + Send + '_>> {
        Box::pin(async {
            let current = self.database.admit_speculative_read(self.generation, self.position, self.epoch, self.pool.as_deref()).await?;
            if current.family_closure().read_fingerprint() != self.mask {
                self.report.observe_cover(current.family_closure().admitted_custody_edeps().max())?;
                return Err(Anomaly::from_code(rtdb_fold_core::errors::ERASED_SINCE_BASIS,
                    "The speculative read missed a committed erasure; re-open it"));
            }
            Ok(())
        })
    }
}

const SHARD_READ_WAIT: std::time::Duration = std::time::Duration::from_secs(30);

#[derive(Clone, Copy)]
enum TypedCut {
    /// The writer's head, confirmed linearizable before it is captured.
    Head,
    /// One exact applied position.
    Exact(u64),
    /// The admitted head at or above a min cut.
    AtLeast(MinCut),
    /// One exact position a followed replica answers once it has applied it.
    ExactApplied(MinCut),
    /// A head cut home certified on its database-wide version line.
    Certified(MinCut),
}

/// One version of the database line for all witnesses on a feed page.
pub struct AdapterWitnessHead {
    head: CapturedHead,
    cut: Cut,
    placed: Option<PlacedWitnessCut>,
}

struct PlacedWitnessCut {
    reads: rtdb_shard::ShardReads,
    source: rtdb_shard::SectionSource,
    _home: rtdb_shard::PinnedCut,
}

impl PlacedWitnessCut {
    async fn pin_membership_union(
        &self, witness: &rtdb_index::witness::WitnessEvidence<WitnessSelection, SummaryWitness>,
        locate: &(dyn Fn(&TableRef, &[u8]) -> rtdb_value::id::Place + Sync), registry: &mut dyn rtdb_shard::RegistryAdmission,
        cut: Cut, report: &rtdb_typed::read::ReadReport,
    ) -> Result<rtdb_shard::PinnedCut> {
        let at = cut.basis.version();
        let since = witness.cut().basis.position().min(at.0);
        let data = witness.selection().table.table_ref();
        let registry_places = witness.footprint().memberships()
            .map(|membership| locate(&membership.section.table, &membership.place)).collect();
        let registry_pin = self.reads.pin_cut_for(&registry_places, at).await?;
        let mut owners: BTreeSet<_> = registry_pin.shards().collect();
        let mut discovery = vec![registry_pin];
        for membership in witness.footprint().memberships() {
            let pin = self.reads.pin_cut_for_membership(
                &self.source, &data, &witness.selection().places, Some(membership), locate, &mut *registry, since, at, report,
            ).await?;
            if pin.time(&self.source).await? != cut.system_time { return Err(missing_witness_owner()); }
            owners.extend(pin.shards());
            discovery.push(pin);
        }
        let pin = self.reads.pin_cut(&owners, at).await?;
        pin.require_held()?;
        drop(discovery);
        Ok(pin)
    }
}

impl AdapterWitnessHead {
    pub fn placed_from(&self) -> Option<u64> {
        self.head.placed_from()
    }

    pub fn cut(&self) -> Cut { self.cut }

    pub fn lineage_keys(&self) -> &rtdb_keys::lineage::LineageKeys { self.head.state().snapshot().lineage_keys() }

    pub fn incarnation(&self) -> u64 { self.head.incarnation_at(self.cut.basis.position()) }

    pub fn check_answer_erasure(&self, erasure: &rtdb_typed::recorded_answer::AnswerErasure) -> Result<()> {
        self.head.fold().check_answer_erasure(erasure)
    }

    /// The deciding predecessor must be visible and in this incarnation before it can authorize a reservation.
    pub fn reservation_incarnation(&self, basis: Basis) -> Option<u64> {
        if basis.database_id() != self.cut.basis.database_id() || basis.position() > self.cut.basis.position() {
            return None;
        }
        let incarnation = self.head.incarnation_at(basis.position());
        (incarnation == self.incarnation()).then_some(incarnation)
    }
}

/// Access to one published attachment.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AttachmentAccess {
    Open,
    Granted(crate::attached::TenantAccess),
}

impl AttachmentAccess {
    pub fn is_hidden(&self) -> bool {
        matches!(self, Self::Granted(crate::attached::TenantAccess::Hidden))
    }

    pub fn admits(&self, principal: Option<&str>) -> bool {
        match self {
            Self::Open => true,
            Self::Granted(access) => access.admits(principal),
        }
    }
}

impl Default for AttachmentAccess {
    fn default() -> Self {
        Self::Granted(crate::attached::TenantAccess::Hidden)
    }
}

/// The operator's policy for databases without a provisioned tenant grant.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum UnprovisionedAccess {
    #[default]
    Deny,
    Open,
    /// An in-process installation can grant unprovisioned attachments to one trusted account.
    Principal(&'static str),
}

impl UnprovisionedAccess {
    pub fn attachment(self, tenant: Option<crate::attached::TenantAccess>) -> AttachmentAccess {
        match (tenant, self) {
            (Some(tenant), _) => AttachmentAccess::Granted(tenant),
            (None, Self::Deny) => AttachmentAccess::default(),
            (None, Self::Open) => AttachmentAccess::Open,
            (None, Self::Principal(principal)) => AttachmentAccess::Granted(crate::attached::TenantAccess::Granted {
                principals: [principal.to_owned()].into(),
            }),
        }
    }
}

#[cfg(test)]
mod attachment_access_tests {
    use super::*;
    use crate::attached::TenantAccess;

    #[test]
    fn missing_tenant_access_denies_by_default_and_explicit_grants_take_priority() {
        assert!(!AttachmentAccess::default().admits(Some("rtdb")));
        assert!(!UnprovisionedAccess::default().attachment(None).admits(Some("rtdb")));
        assert!(UnprovisionedAccess::Open.attachment(None).admits(None));
        assert!(!UnprovisionedAccess::Open.attachment(Some(TenantAccess::Hidden)).admits(Some("rtdb")));

        let granted = TenantAccess::Granted { principals: ["tenant".to_owned()].into() };
        for fallback in [UnprovisionedAccess::Deny, UnprovisionedAccess::Open, UnprovisionedAccess::Principal("rtdb")] {
            let access = fallback.attachment(Some(granted.clone()));
            assert!(access.admits(Some("tenant")));
            assert!(!access.admits(Some("rtdb")));
            assert!(!access.admits(None));
        }
        let embedded = UnprovisionedAccess::Principal("rtdb").attachment(None);
        assert!(embedded.admits(Some("rtdb")));
        assert!(!embedded.admits(None));
    }
}

/// Live Monitor Object holding an attachment's current access policy; read on every admission.
pub struct AccessRegister {
    current: parking_lot::RwLock<AttachmentAccess>,
}

impl AccessRegister {
    pub fn new(access: AttachmentAccess) -> Arc<Self> {
        Arc::new(Self {
            current: parking_lot::RwLock::new(access),
        })
    }

    pub fn update(&self, access: AttachmentAccess) {
        *self.current.write() = access;
    }

    pub fn admits(&self, principal: Option<&str>) -> bool {
        self.current.read().admits(principal)
    }
}

/// Reader visibility and the identity that may start a Mark round under epoch-free authority.
#[derive(Clone, Copy)]
pub struct AdapterReadAuthority<'a> {
    pub scope: &'a ReaderScope,
    pub mark_principal: Option<[u8; 32]>,
}

impl<'a> From<&'a ReaderScope> for AdapterReadAuthority<'a> {
    fn from(scope: &'a ReaderScope) -> Self { Self { scope, mark_principal: None } }
}

pub struct HostedDatabase {
    monotonic: Arc<dyn rtdb_effects::Monotonic>,
    handle: Arc<DatabaseHandle>,
    database_id: [u8; 16],
    capability_scope: Option<(String, Vec<u8>)>,
    anchor_router: Option<Arc<dyn AnchorRouter>>,
    access: Arc<AccessRegister>,
    tokens: ReadTokens,
    memory: Arc<MemoryBudget>,
    storage: DatabaseFiles,
    writer_gate: Option<Arc<WriterWorkGate>>,
}

impl HostedDatabase {
    /// Captures the scoped registry dependencies of an indexed Changes selection at its complete basis.
    pub async fn adapter_indexed_interest(
        &self, selection: rtdb_typed::interest::IndexedSelection, at: u64, positioned: bool, now: Timestamp,
        scope: &ReaderScope, cancellation: &CancellationToken, report: &rtdb_typed::read::ReadReport,
    ) -> Result<rtdb_typed::interest::WitnessInterest> {
        self.serve(async {
            cancellation.run_until_cancelled(async {
                let admission = self.handle.admit_replica_read(Some(at)).await?;
                let admission = &admission;
                let ((interest, _owner_pin), delivery) = self.handle.protected_answer(Arc::clone(&self.memory), admission,
                    self.handle.current_head(), None, None, |head, read_ctx| async move {
                        let storage = self.storage.with_read_context(&read_ctx);
                        let cut = crate::ordered_reads::adapter_read_cut(&head, &storage, Some(at)).await?;
                        admission.require_cut(cut.basis.position())?;
                        let owners = if !head.fold().meta.placed() { None }
                            else { self.handle.shard_reads_under(admission).await? };
                        crate::feeds::capture_indexed_interest(&head, &storage, cut, scope,
                            owners.as_ref().map(|reads| (reads, admission)), selection, positioned, now, report).await
                    }).await?;
                let _grant = delivery.grant().await?;
                Ok(interest)
            }).await.ok_or_else(interrupted)?
        }).await
    }

    pub async fn serve<T>(&self, operation: impl Future<Output = Result<T>>) -> Result<T> {
        let _admitted = self.enter()?;
        operation.await
    }

    /// The follower read API of this attachment, whose database must be followed ([`DatabaseHandle::follow`]).
    pub fn follower(self: &Arc<Self>) -> Result<HostedFollower> {
        self.handle.require_follows()?;
        Ok(HostedFollower { serving: Arc::clone(self) })
    }

    /// The writer this serves; the control plane drives its writer epoch through it.
    pub fn handle(&self) -> &DatabaseHandle { &self.handle }

    pub fn runtime_now(&self) -> Instant { self.monotonic.now().into_tokio() }

    /// Serves `database`, reading its files through the database's own pool, confined to its fork family.
    pub fn new(handle: impl Into<Arc<DatabaseHandle>>, memory: Arc<MemoryBudget>) -> Self {
        let handle = handle.into();
        let monotonic = handle.monotonic();
        let buffers = handle.files();
        let database_id = handle.database_id();
        let tokens = handle.read_tokens();
        Self {
            monotonic,
            database_id,
            tokens,
            handle,
            storage: buffers,
            capability_scope: None,
            anchor_router: None,
            access: AccessRegister::new(AttachmentAccess::default()),
            memory,
            writer_gate: None,
        }
    }

    pub fn with_capability_scope(mut self, pool: String, feed_key: Vec<u8>) -> Self {
        self.capability_scope = Some((pool, feed_key));
        self
    }

    pub fn with_anchor_router(mut self, router: Option<Arc<dyn AnchorRouter>>) -> Self {
        self.anchor_router = router;
        self
    }

    fn anchor_route(&self) -> Option<(&dyn AnchorRouter, &str)> {
        self.anchor_router.as_deref().zip(self.capability_scope().map(|(pool, _)| pool))
    }

    pub async fn transact(&self, request: OrderedTransaction) -> Result<OrderedReceipt> {
        self.handle.transact_via(request, self.anchor_route()).await
    }

    pub async fn tx_status_at(&self, key: &[u8], namespace: Option<[u8; 32]>, place: rtdb_value::id::Place) -> Result<OrderedReceipt> {
        self.handle.tx_status_at_via(key, namespace, place, self.anchor_route()).await
    }

    pub async fn tx_status_anchored(&self, key: &[u8], namespace: Option<[u8; 32]>, anchor: &rtdb_tx::transaction_api::request::Anchor) -> Result<OrderedReceipt> {
        self.handle.tx_status_anchored_via(key, namespace, anchor, self.anchor_route()).await
    }

    pub fn with_attachment_access(mut self, access: AttachmentAccess) -> Self {
        self.access = AccessRegister::new(access);
        self
    }

    pub fn with_access_register(mut self, register: Arc<AccessRegister>) -> Self {
        self.access = register;
        self
    }

    pub fn with_writer_gate(mut self, gate: Arc<WriterWorkGate>) -> Self {
        self.writer_gate = Some(gate);
        self
    }

    fn enter(&self) -> Result<Option<WritePermit>> {
        match self.writer_gate.as_deref().map(WriterWorkGate::enter) {
            None => Ok(None),
            Some(GateEntry::Admitted(permit)) => Ok(Some(permit)),
            Some(GateEntry::Closing) => Err(closing_anomaly()),
        }
    }

    pub fn memory(&self) -> &Arc<MemoryBudget> { &self.memory }

    pub async fn current_head(&self) -> Result<CapturedHead> {
        self.handle.current_head().await
    }

    pub async fn head_for(&self, at: ReadSelector) -> Result<CapturedHead> {
        if at.is_linearizable() {
            self.linearizable_head().await
        } else {
            self.current_head().await
        }
    }

    /// Flushed files keep every batch, so a change feed reads from position zero.
    pub fn change_source<'a>(&'a self, head: &'a CapturedHead) -> ChangeSource<'a> {
        ChangeSource { head, storage: &self.storage, memory: &self.memory, floor: 0, generation: None }
    }

    fn change_source_with<'a>(&'a self, head: &'a CapturedHead, storage: &'a DatabaseFiles) -> ChangeSource<'a> {
        ChangeSource { head, storage, memory: &self.memory, floor: 0, generation: None }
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

impl HostedDatabase {
    pub fn database_id(&self) -> [u8; 16] {
        self.database_id
    }

    pub fn capability_scope(&self) -> Option<(&str, &[u8])> {
        self.capability_scope.as_ref().map(|(pool, key)| (pool.as_str(), key.as_slice()))
    }

    pub fn authorize_provisioned(&self, principal: Option<&str>) -> Result<()> {
        if self.access.admits(principal) {
            return Ok(());
        }
        Err(Anomaly::from_code(
            crate::errors::DATABASE_NOT_GRANTED,
            "The authenticated principal has no grant for this database",
        ))
    }

    pub fn files(&self) -> &DatabaseFiles { &self.storage }

    pub fn read_tokens(&self) -> ReadTokens { self.tokens.clone() }

    pub fn adapter_lifecycle(&self) -> AdapterLifecyclePort<'_> { AdapterLifecyclePort(self) }

    pub fn lifecycle(&self) -> LifecyclePort<'_> { LifecyclePort(self) }

    pub fn health(&self) -> HealthPort<'_> { HealthPort(self) }
}

#[derive(Clone, Copy)]
pub struct LifecyclePort<'a>(&'a HostedDatabase);

#[derive(Clone, Copy)]
pub struct HealthPort<'a>(&'a HostedDatabase);

/// The adapter's lifecycle verbs on one catalog attachment: feed holds, pin release, floor raises and erase status. Only a catalog
/// attachment hands one out (`crate::node_runtime::Database::adapter_lifecycle`); a pool reader has none.
pub struct AdapterLifecyclePort<'a>(&'a HostedDatabase);

impl AdapterLifecyclePort<'_> {
    /// The adapter's feed hold: a pin of the database's history from the batch at `after` until `until`.
    pub async fn pin_feed(&self, name: String, after: u64, until: Timestamp, cancellation: &CancellationToken) -> Result<rtdb_value::coord::TimedCut> {
        self.0.pin_feed(name, after, until, cancellation).await
    }

    pub async fn update_cursor_pin(
        &self, name: String, command: rtdb_history::history_pin::CursorPinCommand,
    ) -> Result<rtdb_history::history_pin::CursorPinGrant> {
        self.0.serve(self.0.handle.update_cursor_pin(name, command)).await
    }

    /// Release a feed pin by its scoped name. Releasing an absent pin succeeds.
    pub async fn release_pin(&self, name: String, cancellation: &CancellationToken) -> Result<()> {
        self.0.release_pin(name, cancellation).await
    }

    /// Raises the database's history floor to the batch at `requested`, clamped below what still reads it.
    pub async fn raise_floor(&self, requested: u64, cancellation: &CancellationToken) -> Result<rtdb_tx::floor::FloorRaise> {
        self.0.raise_floor(requested, cancellation).await
    }

    /// The state of the erase the batch at `position` recorded; a position not yet applied is refused not found.
    /// The held-copy count is read from the erase's own batch.
    pub async fn erase_status(&self, position: u64, cancellation: &CancellationToken) -> Result<rtdb_typed::purge::ErasureState> {
        self.0.erase_status(position, cancellation).await
    }
}

impl HostedDatabase {
    pub async fn check_read_delivery(&self, _generation: Option<u64>, cancellation: &CancellationToken) -> Result<()> {
        self.release_read(None, cancellation).await.map(drop)
    }

    pub async fn check_erased_since(&self, basis: &InflightBasis, cancellation: &CancellationToken) -> Result<()> {
        cancellation.run_until_cancelled(async {
            let head = self.current_head().await?;
            self.handle.check_erased_since(&head, basis).await
        }).await.ok_or_else(interrupted)?
    }

    pub async fn release_read(
        &self, _generation: Option<u64>, cancellation: &CancellationToken,
    ) -> Result<Option<crate::delivery::ReleasePermit>> {
        cancellation.run_until_cancelled(async {
            let admitted = self.enter()?;
            let monotonic = self.handle.monotonic();
            let started = monotonic.now();
            Ok(admitted.map(|permit| crate::delivery::release_permit(started, permit.into_guard(), monotonic)))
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

impl HostedDatabase {
    pub async fn changes(
        &self,
        request: Changes,
        cancellation: &CancellationToken,
    ) -> Result<ChangePage> {
        self.changes_with_storage(request, &self.storage, &ReaderScope::Unrestricted, cancellation).await
    }

    pub async fn changes_with_storage(
        &self,
        request: Changes,
        storage: &DatabaseFiles,
        scope: &ReaderScope,
        cancellation: &CancellationToken,
    ) -> Result<ChangePage> {
        self.serve(async {
            request.require_limit()?;
            let request = &request;
            if let Some(reads) = self.handle.shard_reads().await? {
                let reads = &reads;
                // SHARD-v2 §3: home writes its backstop Mark while this feed is registered; a feed that cannot reach home
                // is no worse off than one unregistered, which still asks for a Mark on demand.
                let _registered = reads.attach().await.ok();
                let watch = async move { self.watch_applied().await.with_shards(reads.readers.values().cloned()) };
                return request.poll_attachment(watch, || self.runtime_now(), cancellation, interrupted,
                    || async move { self.merged_changes(reads, request, storage, scope).await }).await;
            }
            request.poll_attachment(self.watch_applied(), || self.runtime_now(), cancellation, interrupted, || async move {
                let head = self.admitted_feed_head().await?;
                let page = change_page(self.change_source_with(&head, storage), request, scope).await?;
                self.handle.require_current_family(&InflightBasis::of(&head)).await?;
                Ok(page)
            }).await
        }).await
    }

    /// A page of the feed of a database this node writes across shards (SHARD-v1 §4): every shard's stream read at one
    /// version `v_r`, home's first, each contributing above the version it was born at, merged by version under
    /// version cursors, which resume across a split and a merge alike.
    async fn merged_changes(
        &self, reads: &sharded_read::ShardReads, request: &Changes, storage: &DatabaseFiles, scope: &ReaderScope,
    ) -> Result<ChangePage> {
        let fresh = reads.fresh(&reads.every_shard(), None).await?;
        let heads: Vec<(u64, CapturedHead)> = fresh.heads.into_iter()
            .map(|part| (reads.born(part.shard).0, CapturedHead::from(part.head))).collect();
        let streams: Vec<StreamFeed<'_>> = heads.iter()
            .map(|(born, head)| StreamFeed { source: self.change_source_with(head, storage), born: *born, complete: fresh.version.0 })
            .collect();
        merged_change_page(&streams, request, scope, |after, through| reads.placement.changes(after, through)).await
    }

}

fn global_generations_at(
    meta: &rtdb_fold_persisted::history::DbHead, cut: Cut, records: &[rtdb_typed::submit::GlobalRef],
) -> rtdb_typed::submit::GlobalGenerationsAt {
    let version = cut.basis.version();
    rtdb_typed::submit::GlobalGenerationsAt {
        cut,
        incarnation: rtdb_typed::fence::FenceIncarnation {
            database: rtdb_value::coord::DatabaseId(cut.basis.database_id()),
            marker: Version(meta.incarnation_at(version.0)),
        },
        entries: records.iter().map(|record| (record.clone(), meta.global_generation_at(record, version))).collect(),
    }
}

/// The adapter's typed reads of this attachment's database: its queries at the head or at an applied position, the
/// row changes after a feed cursor, a table's definition, and the wait for a later applied position.
impl HostedDatabase {
    /// The adapter's typed queries at the writer's head or at an applied position, with the plaintext view that
    /// fences their delivery. A head read is linearizable: it is captured only after the writer confirms its applied
    /// head holds every commit acknowledged before the call, and a followed attachment refuses it
    /// ([`DatabaseHandle::confirm_head_read`]).
    pub async fn adapter_read<'a>(
        &self, queries: Vec<rtdb_typed::query::Query>, at: Option<u64>, evidence: crate::feeds::AdapterReadEvidence, authority: impl Into<AdapterReadAuthority<'a>>, cancellation: &CancellationToken, work: impl Into<rtdb_typed::read::ReadReport>,
    ) -> Result<(crate::feeds::AdapterRows, Arc<dyn crate::feeds::AdapterReadDelivery>)> {
        let at = at.map_or(TypedCut::Head, TypedCut::Exact);
        self.typed_read(queries, &[], at, evidence, authority.into(), cancellation, work.into()).await
    }

    /// Captures a page from Home and the progress to wait on if there are no selected changes yet.
    pub async fn named_global_changes(
        &self, keys: &BTreeSet<Vec<u8>>,
        after: Option<rtdb_typed::submit::global_changes::Cursor>, scope: &ReaderScope,
    ) -> Result<(rtdb_typed::submit::global_changes::Page, AppliedProgress)> {
        use rtdb_typed::submit::global_changes::require_scope;
        use rtdb_value::coord::Version;
        require_scope(scope)?;
        self.serve(async {
            let progress = self.watch_applied().await;
            if let Some(reads) = self.handle.shard_reads().await? {
                let home = reads.readers.get(&ShardId::HOME).ok_or_else(|| Anomaly::from_code(
                    rtdb_writer::errors::INCOMPLETE, "Home is not serving named global changes"))?;
                let progress = progress.with_shards([home.clone()]);
                let admission = self.handle.admit_replica_read(None).await?;
                let floor = Version(admission.floor_in_force().unwrap_or(0));
                let page = home.named_global_changes(keys, floor, after).await?;
                return Ok((page, progress));
            }
            let head = self.linearizable_head().await?;
            // If placement started during head capture, reopen through the Home stream publication.
            if head.fold().meta.placed() {
                return Err(Anomaly::from_code(rtdb_writer::errors::INCOMPLETE, "Home placement changed during the subscription read"));
            }
            let admission = self.handle.admit_replica_read(None).await?;
            let birth = head.fold().meta.inherited_birth_version().unwrap_or_default();
            let floor = Version(admission.floor_in_force().unwrap_or(0)).max(birth);
            let page = head.fold().meta.named_global_changes(keys, floor, after)?;
            Ok((page, progress))
        }).await
    }

    /// Projects the global register at the ordinary evidenced read cut.
    pub async fn adapter_read_global_generations(
        &self, records: &[rtdb_typed::submit::GlobalRef], at: Option<u64>,
        authority: AdapterReadAuthority<'_>, cancellation: &CancellationToken,
    ) -> Result<(crate::feeds::AdapterRows, Arc<dyn crate::feeds::AdapterReadDelivery>)> {
        if *authority.scope != ReaderScope::Unrestricted {
            use rtdb_value::error::{ForbiddenKind, Kind};
            return Err(Anomaly::from_code(Kind::Forbidden(ForbiddenKind::PermissionDenied).code(),
                "Global generations require unrestricted database read authority"));
        }
        let at = at.map_or(TypedCut::Head, TypedCut::Exact);
        self.typed_read(Vec::new(), records, at, crate::feeds::AdapterReadEvidence::Exact, authority, cancellation, Default::default()).await
    }

    /// Reads one retained place page under the same capture and delivery admission as typed rows.
    pub async fn place_census(
        &self, request: rtdb_typed::place_census::Request, scope: &ReaderScope, cancellation: &CancellationToken,
        report: &rtdb_typed::read::ReadReport,
    ) -> Result<(rtdb_typed::place_census::ObservedPage, Arc<dyn crate::feeds::AdapterReadDelivery>)> {
        use rtdb_typed::place_census::Start;

        self.serve(async {
            cancellation.run_until_cancelled(async {
                request.check_limit()?;
                let (at, cursor) = match request.start {
                    Start::Head => {
                        self.handle.confirm_head_read().await?;
                        (None, None)
                    }
                    Start::At(at) => (Some(at), None),
                    Start::Resume(token) => {
                        let cursor = self.tokens.open_place_census_cursor(&token).await?;
                        let at = if request.hold.is_some() {
                            self.handle.confirm_head_read().await?;
                            None
                        } else {
                            Some(cursor.cut.basis.position())
                        };
                        (at, Some(cursor))
                    }
                };
                let admission = self.handle.admit_replica_read(at).await?;
                let admission = &admission;
                let (page, delivery) = self.handle.protected_answer(Arc::clone(&self.memory), admission,
                    self.handle.current_head(), None, Some(report), |head, read_ctx| async move {
                        let storage = self.storage.with_read_context(&read_ctx);
                        let cut = crate::ordered_reads::adapter_read_cut(&head, &storage, at).await?;
                        admission.require_cut(cut.basis.position())?;
                        // R77 at N > 1: a placed database's census is read across every owner under one pinned cut, each page of a
                        // census under a named hold (R81) at a fresh one.
                        let owners = if !head.fold().meta.placed() {
                            None
                        } else {
                            self.handle.shard_reads().await?
                        };
                        crate::place_census::page(&head, &storage, &self.tokens, scope, request.table,
                            cut, cursor, request.limit, request.hold, owners.as_ref(), report).await
                    }).await?;
                Ok((page, delivery as Arc<dyn crate::feeds::AdapterReadDelivery>))
            }).await.ok_or_else(interrupted)?
        }).await
    }

    /// Every query answered at the database's admitted cut, at or above `min_cut`: a followed database's applied head
    /// once its replica applied the cut, waiting for it until the cut's deadline, or the writer's head. Refused
    /// `rtdb/basis-ahead` when the head is still below the cut; never answered below it.
    pub async fn adapter_read_at_least<'a>(
        &self, queries: Vec<rtdb_typed::query::Query>, min_cut: MinCut, evidence: crate::feeds::AdapterReadEvidence,
        authority: impl Into<AdapterReadAuthority<'a>>, cancellation: &CancellationToken, work: impl Into<rtdb_typed::read::ReadReport>,
    ) -> Result<(crate::feeds::AdapterRows, Arc<dyn crate::feeds::AdapterReadDelivery>)> {
        self.typed_read(queries, &[], TypedCut::AtLeast(min_cut), evidence, authority.into(), cancellation, work.into()).await
    }

    /// Every query of a bounded read a followed replica serves (`read`), answered at the replica's admitted cut at or
    /// above its min cut, or at its exact position, once the replica has applied that cut, waiting for it until
    /// `until`. Refused `rtdb/basis-ahead` while the replica is still below it; never answered at the replica's own head.
    pub async fn adapter_read_replica<'a>(
        &self, queries: Vec<rtdb_typed::query::Query>, read: ReplicaRead, until: rtdb_effects::Tick,
        evidence: crate::feeds::AdapterReadEvidence, authority: impl Into<AdapterReadAuthority<'a>>, cancellation: &CancellationToken, work: impl Into<rtdb_typed::read::ReadReport>,
    ) -> Result<(crate::feeds::AdapterRows, Arc<dyn crate::feeds::AdapterReadDelivery>)> {
        let min_cut = MinCut { position: read.applied_through(), until };
        let at = match read.cut() {
            ReplicaCut::AtLeast(_) => TypedCut::AtLeast(min_cut),
            ReplicaCut::Exact(_) => TypedCut::ExactApplied(min_cut),
            ReplicaCut::Certified(basis) => {
                self.handle.require_follows()?;
                if basis.database_id() != self.database_id() {
                    return Err(Anomaly::from_code(rtdb_fold_persisted::errors::FOREIGN_BASIS, "The read index belongs to another database"));
                }
                TypedCut::Certified(min_cut)
            }
        };
        self.typed_read(queries, &[], at, evidence, authority.into(), cancellation, work.into()).await
    }

    /// Answers at the existing writer snapshot without waiting for its staged writes to apply.
    pub async fn adapter_read_speculative(
        &self, queries: Vec<rtdb_typed::query::Query>, epoch: Option<u64>, pool: Option<&str>,
        scope: &ReaderScope, cancellation: &CancellationToken, work: impl Into<rtdb_typed::read::ReadReport>,
    ) -> Result<(crate::feeds::AdapterRows, Arc<dyn crate::feeds::AdapterReadDelivery>, rtdb_value::coord::SpeculativeGeneration, u64)> {
        let work = work.into();
        let work = &work;
        self.serve(async {
            cancellation.run_until_cancelled(async {
                if self.handle.follows() { return Err(rtdb_writer::adapter_submit::not_seat()); }
                if queries.iter().flat_map(|query| query.predicates()).any(|predicate| predicate.has_membership()) {
                    return Err(Anomaly::from_code(rtdb_typed::errors::INVALID_PREDICATE, "An indexed place set requires a committed read"));
                }
                let (head, generation, position) = self.handle.writes.speculative_head()?;
                let admission = self.handle.admit_speculative_read(generation, position, epoch, pool).await?;
                let release = SpeculativeReadRelease {
                    database: Arc::clone(&self.handle), generation, position, epoch, pool: pool.map(str::to_owned),
                    report: work.clone(),
                    mask: admission.family_closure().read_fingerprint(),
                };
                let capture = std::future::ready(Ok(CapturedHead::from(head)));
                let (rows, view) = self.handle.protected_answer(Arc::clone(&self.memory), &admission, capture, Some(release), None, |head, read_ctx| async move {
                    let storage = self.storage.with_read_context(&read_ctx);
                    let cut = crate::ordered_reads::adapter_read_cut(&head, &storage, None).await?;
                    let register = head.census_register().clone();
                    let rows = crate::feeds::read_typed_at(&head, &storage, &queries, cut, register, scope, None, false, None, work).await;
                    if rows.is_err() && work.enabled()
                        && let Err(error) = self.handle.check_current_family(&InflightBasis::of(head.as_ref()), Some(work)).await
                    {
                        work.discard();
                        return Err(error);
                    }
                    rows
                }).await?;
                Ok((rows, view as Arc<dyn crate::feeds::AdapterReadDelivery>, generation, position))
            }).await.ok_or_else(interrupted)?
        }).await
    }

    async fn typed_read(
        &self, queries: Vec<rtdb_typed::query::Query>, globals: &[rtdb_typed::submit::GlobalRef],
        at: TypedCut, evidence: crate::feeds::AdapterReadEvidence,
        authority: AdapterReadAuthority<'_>, cancellation: &CancellationToken, work: rtdb_typed::read::ReadReport,
    ) -> Result<(crate::feeds::AdapterRows, Arc<dyn crate::feeds::AdapterReadDelivery>)> {
        use crate::feeds::{AdapterReadEvidence, read_typed_at};
        let strict_scan = queries.iter().any(rtdb_typed::query::Query::is_strict_scan);
        if strict_scan && (queries.len() != 1 || !globals.is_empty()) {
            return Err(Anomaly::from_code(rtdb_typed::errors::INVALID_PREDICATE, "A strict scan is the only query of its Read"));
        }
        let work = &work;
        self.serve(async {
            let (rows, view) = cancellation.run_until_cancelled(async {
                let at = if matches!(at, TypedCut::Head)
                    && let Some(reads) = self.handle.shard_reads().await?.filter(|reads| reads.placement.first_place() > 0)
                {
                    let version = self.handle.mark_rounds.certify_for(&reads, authority.mark_principal).await?;
                    let until = self.monotonic.now().saturating_add(SHARD_READ_WAIT);
                    TypedCut::Certified(MinCut { position: version.0, until })
                } else {
                    at
                };
                let admission = match at {
                    TypedCut::Head => {
                        self.handle.confirm_head_read().await?;
                        self.handle.admit_replica_read(None).await?
                    }
                    TypedCut::Exact(position) => self.handle.admit_replica_read(Some(position)).await?,
                    TypedCut::AtLeast(min_cut) | TypedCut::ExactApplied(min_cut) | TypedCut::Certified(min_cut) => {
                        let admission = self.handle.admit_replica_read(Some(min_cut.position)).await?;
                        self.handle.admitted_head(min_cut.position, min_cut.until).await?;
                        admission
                    }
                };
                let admission = &admission;
                let capture = self.handle.current_head();
                self.handle.protected_answer(Arc::clone(&self.memory), admission, capture, None, Some(work), |head, read_ctx| async move {
                    let storage = self.storage.with_read_context(&read_ctx);
                    let exact = match at {
                        TypedCut::Head => None,
                        TypedCut::Exact(position) | TypedCut::ExactApplied(MinCut { position, .. }) | TypedCut::Certified(MinCut { position, .. }) => Some(position),
                        TypedCut::AtLeast(min_cut) => {
                            min_cut.admits(&head)?;
                            None
                        }
                    };
                    let cut = crate::ordered_reads::adapter_read_cut(&head, &storage, exact).await?;
                    let register = match exact {
                        Some(position) => head.census_register_at(position).clone(),
                        None => head.census_register().clone(),
                    };
                    let position = cut.basis.position();
                    admission.require_cut(position)?;
                    let placed_from = head.placed_from();
                    let certified = placed_from.is_some_and(|first| position >= first)
                        && (strict_scan || evidence != AdapterReadEvidence::None);
                    let needs_shards = !strict_scan && head.fold().meta.placed() && queries.iter().any(|query| {
                        query.predicate.has_membership() || rtdb_typed::read::is_ranked_query(query)
                            || (query.predicate.table.is_legal_hold() && rtdb_typed::read::query_unit(query).is_some())
                            || !head.row_iids(&query.predicate.table.table_ref()).class().is_home()
                    });
                    let required = || Anomaly::from_code(rtdb_history::errors::CERTIFICATE_REQUIRED, "The selected cut has no verifying certificate")
                        .with_context("cut", position.into());
                    let mut shard_reads = if needs_shards || certified {
                        self.handle.shard_reads_under(admission).await?
                    } else { None };
                    if strict_scan && certified {
                        let reads = shard_reads.as_ref().ok_or_else(required)?;
                        self.handle.mark_rounds.mark_for(reads, cut.basis.version(), authority.mark_principal).await?;
                        shard_reads = Some(self.handle.shard_reads_under(admission).await?.ok_or_else(required)?);
                    }
                    let shard_read = shard_reads.as_ref().map(|reads| (reads, admission));
                    let rows = if strict_scan {
                        if position == 0 { return Err(required()); }
                        crate::feeds::read_strict_scan_at(
                            &head, &storage, &queries[0], cut, register, authority.scope, shard_read, work,
                        ).await
                    } else {
                        read_typed_at(
                            &head, &storage, &queries, cut, register, authority.scope, shard_read, true, Some(&self.tokens), work,
                        ).await
                    };
                    if rows.is_err() && work.enabled()
                        && let Err(error) = self.handle.check_current_family(&InflightBasis::of(head.as_ref()), Some(work)).await
                    {
                        work.discard();
                        return Err(error);
                    }
                    let mut rows = rows?;
                    rows.placed_from = placed_from;
                    let position = rows.cut.basis.position();
                    if certified {
                        let version = rows.cut.basis.version();
                        if !strict_scan {
                            let reads = shard_reads.as_ref().ok_or_else(required)?;
                            self.handle.mark_rounds.mark_for(reads, version, authority.mark_principal).await?;
                            shard_reads = self.handle.shard_reads_under(admission).await?;
                            rows.read_bindings = crate::feeds::certificate_bindings(&head, &queries, rows.cut)?;
                        }
                        let reads = shard_reads.as_ref().ok_or_else(required)?;
                        let (tables, windows) = rtdb_typed::read::ReadBinding::coverage(&rows.read_bindings);
                        let selection = rtdb_history::certificate::Selection { tables, windows };
                        let kind = match at {
                            TypedCut::Exact(_) | TypedCut::ExactApplied(_)
                                if rtdb_typed::read::ReadBinding::all_cell_bound(&rows.read_bindings) =>
                                rtdb_history::certificate::ReadKind::Pinned,
                            TypedCut::Exact(_) | TypedCut::ExactApplied(_) => rtdb_history::certificate::ReadKind::Exact,
                            _ => rtdb_history::certificate::ReadKind::Head,
                        };
                        let database = uuid::Uuid::from_bytes(self.handle.database_id());
                        let incarnation = head.placement_view().incarnation_position();
                        let scanned = rows.scan.as_ref().map(|scan| scan.window);
                        let certificate = reads.authenticated_evidence(database, version, &selection, &kind, scanned, incarnation).await
                            .map_err(|error| {
                                tracing::debug!(%error, "The admitted placed cut has no verifying certificate");
                                required()
                            })?;
                        if queries.is_empty() && kind == rtdb_history::certificate::ReadKind::Head {
                            rows.ack_roster = Some(reads.ack_roster_evidence(&certificate)?);
                        }
                        if !globals.is_empty() {
                            let home = reads.pin_cut(&BTreeSet::from([ShardId::HOME]), version).await?;
                            home.require_held()?;
                            let held = home.part(ShardId::HOME).ok_or_else(required)?;
                            rows.global_generations = Some(global_generations_at(&held.head().meta, rows.cut, globals));
                        }
                        rows.certificate = Some(certificate);
                    } else if position != 0 && (strict_scan || evidence != AdapterReadEvidence::None) {
                        let exact = self.handle.adapter_cut_evidence(position).await?
                            .ok_or_else(|| Anomaly::from_code(rtdb_writer::errors::CUT_UNSEALABLE, "The cut's Exact frame is unavailable")
                                .with_context("position", position.into()))?;
                        if exact.frame.opening.header.requires_extension() {
                            return Err(Anomaly::from_code(rtdb_history::errors::CERTIFICATE_REQUIRED, "The Exact frame belongs to a placed stream")
                                .with_context("cut", position.into()));
                        }
                        rows.frame_digest = Some(exact.digest());
                        rows.exact_seal = Some(exact.witness);
                        rows.frame = Some(exact.frame);
                    }
                    if !certified && !globals.is_empty() {
                        rows.global_generations = Some(global_generations_at(&head.fold().meta, rows.cut, globals));
                    }
                    Ok::<_, Anomaly>(rows)
                }).await
            }).await.ok_or_else(interrupted)??;
            Ok((rows, view as Arc<dyn crate::feeds::AdapterReadDelivery>))
        }).await
    }

    /// Certifies a pool reader at the current home, retaining the single-log read index for a Never database.
    pub async fn adapter_read_index(
        &self, scope: Option<rtdb_typed::read::ReadIndexScope>, principal: Option<[u8; 32]>,
    ) -> Result<rtdb_value::coord::Cut> {
        self.serve(async {
            let reads = self.handle.shard_reads().await?;
            match reads.filter(|reads| reads.placement.first_place() > 0) {
                Some(reads) => {
                    let (epoch, pool) = match scope.as_ref() {
                        Some(scope) => (scope.epoch.0, scope.pool.as_deref()),
                        None => (self.handle.adapter_writer().await?.epoch, None),
                    };
                    self.handle.adapter_scope(epoch, pool).await?;
                    let version = self.handle.mark_rounds.certify_for(&reads, principal).await?;
                    self.handle.adapter_scope(epoch, pool).await?;
                    Ok(rtdb_value::coord::Cut::new(self.database_id, version.0))
                }
                None => self.handle.certify_read_index(scope).await.map(rtdb_writer::ReadIndex::basis),
            }
        }).await
    }

    /// Authenticates an admitted adapter cut under home's durable Mark, carried opaque to the transport edge.
    pub async fn adapter_evidence(
        &self, position: u64, selection: &rtdb_history::certificate::Selection, kind: &rtdb_history::certificate::ReadKind,
        principal: Option<[u8; 32]>,
    ) -> Result<rtdb_history::evidence::PlacedEvidence> {
        self.serve(async {
            let admission = self.handle.admit_replica_read(Some(position)).await?;
            let version = rtdb_value::coord::Version(position);
            let required = || Anomaly::from_code(rtdb_history::errors::CERTIFICATE_REQUIRED, "The selected placed cut has no verifying certificate")
                .with_context("cut", position.into());
            let mut reads = self.handle.shard_reads_under(&admission).await?.ok_or_else(required)?;
            if reads.placement.mark_w().unwrap_or(0) < position {
                self.handle.mark_rounds.mark_for(&reads, version, principal).await?;
                reads = self.handle.shard_reads_under(&admission).await?.ok_or_else(required)?;
            }
            let incarnation = reads.placement.incarnation_position();
            reads.authenticated_evidence(uuid::Uuid::from_bytes(self.handle.database_id()), version, selection, kind, None, incarnation).await
                .map_err(|error| {
                    tracing::debug!(%error, "The adapter cut has no verifying certificate");
                    required()
                })
        }).await
    }

    /// The retained Exact anchor used by a single-log adapter reply.
    pub async fn adapter_cut_frame(&self, position: u64) -> Result<Option<rtdb_log::sealed_frame::SealedFrame>> {
        self.serve(self.handle.adapter_cut_evidence(position)).await
    }

    /// The typed row changes of the selected tables after a feed cursor, or the marker of the restore the cursor sits
    /// in.
    pub async fn adapter_changes(
        &self, request: crate::feeds::AdapterChangesRequest, _cancellation: &CancellationToken,
    ) -> Result<crate::feeds::AdapterChanges> {
        self.serve(async {
            let head = self.current_head().await?;
            // The changes of a table placed across shards lie at its owners: the feed merges every owner's by version.
            if head.fold().meta.placed() && !head.row_iids(&request.table).class().is_home() {
                return self.merged_adapter_changes(&request, &head).await;
            }
            let admission = self.handle.admit_replica_read(None).await?;
            let head = admission.mask(&head);
            let page = crate::feeds::read_adapter_changes_from_floor(
                &head, &self.storage, &request, admission.floor_in_force().unwrap_or(0),
            ).await?;
            self.handle.require_current_family(&InflightBasis::of(&head)).await?;
            Ok(page)
        }).await
    }

    /// Reads a captured lane using the never-placed owner's signed postings and ordinary read admission.
    pub async fn adapter_keyed_changes(
        &self, request: crate::feeds::AdapterChangesRequest, place: &[u8], key: &rtdb_typed::changes::KeySelector,
        lane: &rtdb_typed::changes::lanes::Lane<rtdb_typed::changes::WriterChangeCursor>,
        cancellation: &CancellationToken,
    ) -> Result<crate::feeds::AdapterChanges> {
        self.serve(async {
            cancellation.run_until_cancelled(async {
                let head = self.current_head().await?;
                let admission = self.handle.admit_replica_read(None).await?;
                let head = admission.mask(&head);
                let keyed_basis = InflightBasis::of(&head);
                let page = crate::feeds::read_adapter_keyed_changes(
                    &head, &self.storage, &request, admission.floor_in_force().unwrap_or(0), place, key, lane,
                ).await?;
                self.handle.require_current_family(&keyed_basis).await?;
                Ok(page)
            }).await.ok_or_else(interrupted)?
        }).await
    }

    /// Resolves the exact cursor revision named by a live keyed interest.
    pub async fn open_reaction_lane(
        &self, address: rtdb_typed::submit::reaction::ReactionAddress, principal: rtdb_value::hash::Digest,
        guard: rtdb_typed::changes::lanes::LaneGuard,
    ) -> Result<(rtdb_typed::changes::KeySelector, rtdb_typed::changes::lanes::Lane<rtdb_typed::changes::WriterChangeCursor>)> {
        self.serve(self.handle.writes.open_reaction_lane(address, principal, guard)).await
    }

    pub async fn lookup_reaction_layout(&self, id: uuid::Uuid, principal: [u8; 32]) -> Result<rtdb_tx::transact::LayoutRead> {
        self.serve(self.handle.writes.lookup_reaction_layout(id, principal)).await
    }

    /// Reads the current lane of a pending keyed reaction firing from the attached writer.
    pub async fn reaction_lane_for_firing(
        &self, firing: rtdb_typed::submit::reaction::ReactionFiring, principal: rtdb_value::hash::Digest,
    ) -> Result<rtdb_typed::submit::reaction::ReactionLaneLookup<rtdb_typed::changes::WriterChangeCursor>> {
        self.serve(async {
            let head = self.current_head().await?;
            if head.placed_from().is_none() {
                return self.handle.writes.reaction_lane_for_firing(firing, principal).await;
            }
            let readers = async || self.handle.shard_reads().await?.ok_or_else(|| Anomaly::from_code(
                rtdb_history::errors::CERTIFICATE_REQUIRED, "A placed reaction lane requires certified owner readers",
            ));
            let reads = readers().await?;
            reads.reaction_lane_for_firing(&self.handle.mark_rounds, &firing, principal, readers).await
        }).await
    }

    /// Checks the current signed-history enrollment for a standalone declared-column filter.
    pub async fn require_declared_key_history(
        &self, table: rtdb_value::id::TableRef, key: rtdb_typed::changes::KeySelector, predecessor: rtdb_value::coord::Version,
    ) -> Result<()> {
        self.serve(self.handle.writes.require_declared_key_history(table, key, predecessor)).await
    }

    /// Admits the signed receipt history needed by a never-placed keyed interest.
    pub async fn require_keyed_history(&self) -> Result<()> {
        use rtdb_fold_persisted::sections::RowAddresses;
        use rtdb_value::schema::Schema;
        self.serve(async {
            let head = self.current_head().await?;
            if head.fold().meta.placed() || !head.fold().meta.admitted_schemas().schemas()
                .any(|(family, id)| family == RowAddresses::NAME && id == RowAddresses::ID)
            {
                return Err(Anomaly::from_code(rtdb_writer::errors::INCOMPLETE, "Keyed Changes requires complete signed receipt history"));
            }
            Ok(())
        }).await
    }

    /// The typed change feed of a table placed across shards (SHARD-v2): every shard's stream read complete through one
    /// version (home's Mark, V5'), with touches read from their original owners or from the current custodians of carried
    /// history, merged by version, and the placement changes of the window beside them.
    async fn merged_adapter_changes(&self, request: &crate::feeds::AdapterChangesRequest, home: &CapturedHead) -> Result<crate::feeds::AdapterChanges> {
        use rtdb_format::log_record::shard::ShardId;
        let reads = self.handle.shard_reads().await?.ok_or_else(|| Anomaly::from_code(
            rtdb_writer::errors::INCOMPLETE, "No reader of every shard runs on this node for the feed of a placed table",
        ))?;
        // SHARD-v2 section 3: home writes its backstop Mark while a feed is registered, as the SQL feed asks.
        let _registered = reads.attach().await.ok();
        let admission = self.handle.admit_replica_read(None).await?;
        let row_iids = home.row_iids(&request.table);
        // SHARD-v2 R58: a feed over explicit places is bounded by those places' owners alone, and an idle owner advances by
        // observation: it is complete through the newest durable Mark once home's accounting lists no grant of it unframed
        // (V5'), with nothing written. A feed over keys, or of the whole table, follows every shard as before.
        let selected: Option<std::collections::BTreeSet<rtdb_value::id::Place>> = rtdb_value::place::places_of_ranges(&request.ranges)
            .map(|names| names.into_iter().map(|name| row_iids.place(&rtdb_value::id::EntityId::Binary(name))).collect());
        let after = rtdb_value::coord::Version(request.after);
        let window_end = rtdb_value::coord::Version(reads.placement.version().max(request.after));
        let mut scope = reads.owners_of_places(selected.as_ref(), after, window_end)?;
        if selected.is_none() {
            for change in reads.placement.changes(after.0, window_end.0) {
                scope.extend(change.from);
            }
        }
        let carried: BTreeSet<_> = scope.iter().copied()
            .filter(|giver| !reads.readers.contains_key(giver) && reads.history_carried(*giver))
            .collect();
        let scoped = scope != reads.every_shard();
        let basis = if scoped { reads.placement.mark_w().map(rtdb_value::coord::Version) } else { None };
        let through_all = reads.fresh(&scope, basis).await?;
        let mut heads = Vec::with_capacity(through_all.heads.len());
        for part in through_all.heads {
            let head = CapturedHead::from(part.head);
            // SHARD-v2 R52: every owner, home included, reads under this read's committed family mask, never a resolution.
            let head = admission.admit_owner(&head);
            heads.push((part.shard, head));
        }
        let owners: Vec<_> = heads.iter().map(|(shard, head)| crate::feeds::OwnerFeed { shard: *shard, head }).collect();
        // Home's own head holds the restores and the floor, read as home published it where home is not an owner of the feed.
        let home_head = match heads.iter().find(|(shard, _)| *shard == ShardId::HOME) {
            Some((_, head)) => head.clone(),
            None => admission.mask(home),
        };
        let line = HomeLine { reads: &reads };
        let owns = |shard: ShardId, touch: &crate::feeds::AdapterTouch| -> Result<bool> {
            // A touch of no place (a range erase named by no key) is home's alone.
            let Some((name, _)) = rtdb_value::place::split_key(&touch.key) else { return Ok(shard == ShardId::HOME) };
            // Row-scoped (SHARD-v2 R57): the touch belongs to one cell. When its original owner retired, the current
            // owner serves the adopted copy at the original position, even on a page ending before the handoff.
            let locality = rtdb_value::id::EntityId::Binary(name.to_vec());
            let cell = row_iids.cell(&rtdb_value::id::EntityId::Binary(touch.key.clone()), Some(&locality)).ok_or_else(|| {
                Anomaly::from_code(rtdb_fold_persisted::errors::PLACEMENT_LOCALITY, "A touch of a placed table names no row place")
            })?;
            let original = reads.owner_at(cell, rtdb_value::coord::Version(touch.at))?.shard;
            let owner = if carried.contains(&original) {
                reads.owner_at(cell, window_end)?.shard
            } else {
                original
            };
            Ok(owner == shard)
        };
        let page = crate::feeds::read_adapter_changes_merged(
            &home_head, &owners, scoped.then_some(&line as &dyn crate::feeds::LineClock), &self.storage, request, through_all.version.0, owns,
            &reads.placement.view(), admission.floor_in_force().unwrap_or(0),
        ).await?;
        self.handle.require_current_family(&InflightBasis::of(&home_head)).await?;
        Ok(page)
    }

    pub async fn live_feed_hold(&self, name: &str, after: u64) -> Result<rtdb_index::witness::PlaceCensusHold> {
        self.serve(async {
            let time = self.handle.writes.keeper_time().await?.witness().await?;
            self.handle.linearizable_head().await?.named_feed_hold(name, after, time.lower())
        }).await
    }

    pub async fn admitted_feed_head(&self) -> Result<CapturedHead> {
        let head = self.current_head().await?;
        Ok(self.handle.admit_replica_read(None).await?.mask(&head))
    }

    pub async fn adapter_witness_head(&self) -> Result<AdapterWitnessHead> {
        self.serve(async {
            let head = self.admitted_feed_head().await?;
            if !head.fold().meta.placed() {
                return Ok(AdapterWitnessHead { cut: head.cut(), head, placed: None });
            }
            let reads = self.handle.shard_reads().await?.ok_or_else(missing_witness_owner)?;
            let at = reads.readers.get(&ShardId::HOME).ok_or_else(missing_witness_owner)?.certify_cut().await?;
            let source = rtdb_shard::SectionSource::new(
                Arc::clone(self.storage.engine_files()), Arc::clone(self.storage.engine_files().read_memory()),
            );
            let home = reads.pin_cut(&BTreeSet::from([ShardId::HOME]), at).await?;
            home.require_held()?;
            let head = CapturedHead::from(home.part(ShardId::HOME).ok_or_else(missing_witness_owner)?.head().clone());
            let cut = Cut { basis: Basis::new(head.cut().basis.database_id(), at.0), system_time: home.time(&source).await? };
            Ok(AdapterWitnessHead { head, cut, placed: Some(PlacedWitnessCut { reads, source, _home: home }) })
        }).await
    }

    pub async fn adapter_changes_progress(
        &self, observed: &AdapterWitnessHead, after: u64, include_after: bool, through: Option<u64>,
    ) -> Result<crate::feeds::AdapterChanges> {
        let line = observed.placed.as_ref().map(|placed| (placed as &dyn crate::feeds::LineClock, observed.cut));
        let floor = observed.placed.as_ref().and_then(|placed| placed.reads.floor_in_force()).map_or(0, |floor| floor.position);
        self.serve(crate::feeds::read_adapter_progress(&observed.head, &self.storage, after, include_after, through, floor, line)).await
    }

    /// One activity window at the same judged cut, before selecting which witnesses to evaluate.
    pub async fn adapter_witness_activity(&self, observed: &AdapterWitnessHead, after: u64) -> FeedActivity {
        use crate::read_progress::router_rows_changed;

        let mut activity = FeedActivity::default();
        let through = observed.cut.basis.position();
        if through <= after { return activity; }
        let mut heads = vec![observed.head.state().clone()];
        if let Some(placed) = &observed.placed {
            match placed.reads.fresh(&placed.reads.every_shard(), Some(Version(through))).await {
                Ok(fresh) => heads.extend(fresh.heads.into_iter().filter(|part| part.shard != ShardId::HOME).map(|part| part.head)),
                Err(_) => activity.require_judgment(),
            }
        }
        for head in heads {
            activity.add_applied(&head, after, through);
            if activity.is_uncertain() { break; }
            if router_rows_changed(&head, after) {
                match self.feed_router_places(&head, after, through).await {
                    Ok(places) => {
                        let keys = head.snapshot().lineage_keys();
                        for (table, place) in places {
                            let place = keys.change_place(&table, &place);
                            activity.record(FeedTouch::Place(table, place));
                        }
                    }
                    Err(_) => activity.require_judgment(),
                }
            }
        }
        activity
    }

    pub async fn adapter_live_witness(
        &self, observed: &AdapterWitnessHead, witness: &rtdb_index::witness::WitnessEvidence<WitnessSelection, SummaryWitness>,
        scope: &rtdb_value::labels::ReaderScope, now: Timestamp, report: &rtdb_typed::read::ReadReport,
    ) -> Result<(rtdb_tx::transact::LiveWitness, Option<u64>)> {
        self.serve(async {
            let head = &observed.head;
            let mut memberships = witness.footprint().memberships().peekable();
            // R86: named and dynamic places require every owner at the judged cut.
            let requires_owners = memberships.peek().is_some() || !witness.selection().places.is_empty()
                || !witness.selection().families.is_empty();
            let Some(placed) = observed.placed.as_ref().filter(|_| requires_owners) else {
                let dependency = head.owner_read_evidence().edep_at(observed.cut.basis.version())?;
                if observed.placed.is_some() {
                    report.observe_placed_edep(dependency)?;
                } else {
                    report.observe_cover(dependency)?;
                }
                let judged = head.live_witness(&self.storage, witness, scope, now).await?;
                return Ok((judged, dependency));
            };
            witness.check_context(observed.cut.basis.database_id(), observed.incarnation(), scope)?;
            let tables: Vec<_> = std::iter::once(witness.selection().table.table_ref())
                .chain(memberships.map(|membership| membership.section.table.clone())).collect();
            let locate = |table: &TableRef, name: &[u8]| head.row_iids(table).place(&EntityId::Binary(name.to_vec()));
            // The registry's reader scope applies while the witness's members are discovered (ix-placeset).
            let mut budget = self.storage.read_budget()?;
            let definitions = crate::feeds::registry_definitions(head, &self.storage, observed.cut, &mut budget).await?;
            let mut registry = crate::feeds::ScopedRegistry {
                storage: &self.storage, scope, definitions: &definitions, cut: observed.cut, budget: &mut budget,
            };
            let pin = if witness.selection().families.is_empty() && witness.footprint().memberships().nth(1).is_some() {
                placed.pin_membership_union(witness, &locate, &mut registry, observed.cut, report).await?
            } else {
                placed.reads.pin_cut_for_witness(&placed.source, witness, &locate, &mut registry, observed.cut.basis.version(), report).await?
            };
            if pin.time(&placed.source).await? != observed.cut.system_time {
                return Err(missing_witness_owner());
            }
            for part in pin.parts() {
                let part = part.head();
                let cut = Cut { basis: Basis::new(part.cut().basis.database_id(), pin.version().0), ..observed.cut };
                rtdb_fold_persisted::read::check_erasure_pending(part, cut, &tables).await?;
            }
            // R86: clock-only expiry across owners is judged at the caller's admitted instant where no newer commit advanced the
            // pinned line past it.
            let judged = placed.reads.live_witness_at(&pin, &placed.source, witness, scope, &locate, now).await?;
            self.handle.require_current_family(&InflightBasis::of(head)).await?;
            report.observe_placed_edep(pin.erasure_dependency()?)?;
            Ok((judged, report.evidence().cover))
        }).await
    }

    /// The definition of a typed table at the head; an undefined table is refused `UNKNOWN_TABLE`.
    pub async fn adapter_definition(
        &self, table: &rtdb_typed::model::TableName, _cancellation: &CancellationToken,
    ) -> Result<rtdb_typed::model::Defined> {
        self.serve(async {
            let head = self.current_head().await?;
            crate::feeds::read_definition(&head, &self.storage, table).await
        }).await
    }

    /// Takes the initial family mask before the first page of a live feed.
    pub async fn adapter_feed_family_basis(&self) -> Result<Option<FeedFamilyBasis>> {
        self.serve(async {
            let head = self.current_head().await?;
            let meta = &head.fold().meta;
            if meta.ancestors().is_empty() && meta.succeeds_loss().is_none() {
                return Ok(None);
            }
            Ok(Some(FeedFamilyBasis(self.handle.observe_family_mask().await?)))
        }).await
    }

    pub async fn adapter_feed_family_advanced(&self, basis: &FeedFamilyBasis) -> Result<bool> {
        self.serve(async {
            let masks = self.handle.observe_family_mask().await?;
            Ok(masks.inherited_unit_masks_advanced_since(&basis.0))
        }).await
    }

    /// Waits for a watched applied touch, a progress boundary, or a new ancestor mask.
    pub async fn adapter_wait_applied(
        &self, observed: u64, witnessed: Option<u64>, through: Option<u64>, watch: &FeedWatch,
        require_control_progress: bool, family: Option<&FeedFamilyBasis>, cancellation: &CancellationToken,
    ) -> Result<FeedAdvance> {
        cancellation.run_until_cancelled(async {
            let opening = self.current_head().await?;
            let placed = watch.has_placed_table(opening.state());
            let shards = if placed || witnessed.is_some() { self.handle.shard_reads().await? } else { None };
            let _registered = match &shards {
                Some(reads) => Some(reads.attach().await?),
                None => None,
            };
            let mut applied = self.handle.watch_applied().await;
            if let Some(reads) = &shards {
                applied = applied.with_shards(reads.readers.values().cloned());
            }
            let control_progress = require_control_progress || watch.control_progress;
            let watch = watch.applied(opening.state());
            let mut scanned = observed.min(witnessed.unwrap_or(observed));
            let mut owners = std::collections::BTreeMap::new();
            loop {
                applied.mark_seen();
                if let Some(basis) = family && self.adapter_feed_family_advanced(basis).await? {
                    return Ok(FeedAdvance::FamilyMaskAdvanced);
                }
                let head = self.current_head().await?;
                let local = head.cut().basis.position();
                let fold = head.state();
                if local > observed && (
                    control_progress || through.is_some_and(|through| local >= through)
                        || head.raised_floor().is_some_and(|floor| observed < floor.position)
                        || fold.meta.restores().last().is_some_and(|restore| restore.at > observed)
                        || fold.meta.routing_generation().unwrap_or_default() > observed
                        || (placed && shards.is_none())
                ) {
                    return Ok(FeedAdvance::Applied);
                }
                if watch.touched(fold, scanned, local) || self.applied_router_touches(&watch, fold, scanned, local).await {
                    return Ok(FeedAdvance::Applied);
                }
                scanned = scanned.max(local);
                if let Some(reads) = &shards {
                    let mark = fold.meta.placement_view().mark_w().unwrap_or(local);
                    for (&shard, reader) in &reads.readers {
                        if shard == ShardId::HOME { continue; }
                        let seen = owners.entry(shard).or_insert(observed.min(witnessed.unwrap_or(observed)));
                        if let Some(head) = reader.head() {
                            let available = head.cut().basis.position().min(mark);
                            if watch.touched(&head, *seen, available)
                                || self.applied_router_touches(&watch, &head, *seen, available).await
                            {
                                return Ok(FeedAdvance::Applied);
                            }
                            *seen = (*seen).max(available);
                        }
                    }
                }
                applied.changed(self.runtime_now() + Duration::from_secs(30)).await?;
            }
        }).await.unwrap_or_else(|| Err(Anomaly::from_code(crate::errors::OPERATION_CANCELLED, "Operation was cancelled")))
    }

    async fn applied_router_touches(
        &self, watch: &crate::read_progress::AppliedFeedWatch<'_>, head: &rtdb_fold_persisted::HeadState, after: u64, through: u64,
    ) -> bool {
        if through <= after || !watch.watches_router() || !crate::read_progress::router_rows_changed(head, after) {
            return false;
        }
        self.feed_router_places(head, after, through).await.map_or(true, |places| places.into_iter().any(|(table, place)| {
            watch.observes(&table, Some(head.snapshot().lineage_keys().change_place(&table, &place)))
        }))
    }

    async fn feed_router_places(
        &self, head: &rtdb_fold_persisted::HeadState, after: u64, through: u64,
    ) -> Result<BTreeSet<(TableRef, Vec<u8>)>> {
        self.serve(rtdb_tx::typed::routers::changed_router_places(
            head, self.storage.engine_files(), Version(after), head.cut(), Version(through),
        )).await
    }

    /// Waits until this database's writer raises the restorable floor above `observed`, including a raise before the
    /// call, and answers the raised floor position. A followed database's floor is raised by its writer elsewhere, so a
    /// wait here never ends; a writer that stops is refused as the writer is.
    pub async fn adapter_wait_floor_raised(&self, observed: u64, cancellation: &CancellationToken) -> Result<u64> {
        cancellation.run_until_cancelled(async {
            let Some(mut floor) = self.handle.watch_restorable_floor() else { return std::future::pending().await };
            loop {
                let raised = *floor.borrow_and_update();
                if raised > observed { return Ok(raised); }
                floor.changed().await.map_err(|_| rtdb_log::no_writer())?;
            }
        }).await.unwrap_or_else(|| Err(Anomaly::from_code(crate::errors::OPERATION_CANCELLED, "Operation was cancelled")))
    }
}

/// The byte-table adapter's exchange with this attachment's database: the writer an exchange binds, and submits and
/// handoffs under the writer epoch it bound.
impl HostedDatabase {
    /// The database's immutable birth feed key, when this attachment knows it: a capability whose coverage is feed-key
    /// ranges admits the database only when the ranges contain it.
    pub fn feed_key(&self) -> Option<&[u8]> { self.capability_scope.as_ref().map(|(_, key)| key.as_slice()) }

    /// The writer an adapter exchange binds: the log and writer epoch this database appends under.
    pub async fn adapter_writer(&self, _cancellation: &CancellationToken) -> Result<rtdb_typed::submit::AdapterWriter> {
        self.serve(async { self.handle.adapter_writer().await }).await
    }

    pub async fn adapter_speculative_writer(
        &self, pool: Option<&str>,
    ) -> Result<rtdb_typed::submit::AdapterWriter> {
        self.serve(self.handle.writes.bind_speculative_writer(pool)).await
    }

    /// The adapter's submit, under the writer epoch its exchange bound. An Exact request returns its own frame with its
    /// inclusion proof under the original seal of its batch.
    pub async fn adapter_submit(
        &self, epoch: u64, principal: [u8; 32], submit: rtdb_typed::submit::Submit, seal: rtdb_typed::submit::SubmitSeal,
        grant: Option<rtdb_typed::submit::SubmitGrant>, visibility: rtdb_value::labels::DecisionVisibility,
        cancellation: &CancellationToken,
    ) -> Result<(rtdb_typed::submit::AdapterReceipt, Option<rtdb_log::sealed_frame::SealedFrame>)> {
        self.adapter_submit_ordered(epoch, principal, submit, seal, grant, visibility, Default::default(), None, None, Default::default(), None, None, cancellation).await
    }

    pub async fn adapter_submit_ordered(
        &self, epoch: u64, principal: [u8; 32], submit: rtdb_typed::submit::Submit, seal: rtdb_typed::submit::SubmitSeal,
        grant: Option<rtdb_typed::submit::SubmitGrant>, visibility: rtdb_value::labels::DecisionVisibility,
        turn: rtdb_typed::reservation::Turn, work: Option<rtdb_typed::submit::SubmitWork>, progress: Option<crate::SubmitProgress>,
        fences: rtdb_tx::transact::FencePremises, custody_edep: Option<u64>,
        descendant_reader: Option<Arc<dyn rtdb_typed::erase::binding::DescendantBindingReader>>,
        cancellation: &CancellationToken,
    ) -> Result<(rtdb_typed::submit::AdapterReceipt, Option<rtdb_log::sealed_frame::SealedFrame>)> {
        self.serve(async {
            cancellation.run_until_cancelled(self.handle.adapter_submit_ordered(epoch, principal, submit, seal, grant, visibility, turn, work, progress, fences, custody_edep, descendant_reader))
                .await.ok_or_else(interrupted)?
        }).await
    }

    pub async fn redeem_adapter_conflict(
        &self, epoch: u64, conflict: rtdb_typed::reservation::AfterConflict,
        deadline: Timestamp, cancellation: &CancellationToken,
    ) -> Result<rtdb_typed::reservation::Grant> {
        self.serve(async {
            cancellation.run_until_cancelled(self.handle.redeem_adapter_conflict(epoch, conflict, deadline))
                .await.ok_or_else(interrupted)?
        }).await
    }

    pub async fn require_dedicated_turn(&self, epoch: u64, cancellation: &CancellationToken) -> Result<()> {
        self.serve(async {
            cancellation.run_until_cancelled(self.handle.require_dedicated_turn(epoch))
                .await.ok_or_else(interrupted)?
        }).await
    }

    pub async fn adapter_stage_publication(
        &self, writer: rtdb_typed::submit::AdapterWriter, grant: Option<rtdb_typed::submit::SubmitGrant>,
        id: rtdb_tx::publication::PublicationId,
        key: rtdb_tx::publication::PartKey, expected: Option<rtdb_value::hash::Digest>, part: rtdb_tx::publication::Part,
        cancellation: &CancellationToken,
    ) -> Result<rtdb_writer::publication::StagedPart> {
        let admission = rtdb_writer::publication::PublicationAdmission { writer, grant };
        self.serve(async {
            cancellation.run_until_cancelled(self.handle.stage_publication(admission, id, key, expected, part))
                .await.ok_or_else(interrupted)?
        }).await
    }

    pub async fn adapter_publish(
        &self, writer: rtdb_typed::submit::AdapterWriter, grant: Option<rtdb_typed::submit::SubmitGrant>,
        id: rtdb_tx::publication::PublicationId,
        manifest: rtdb_value::hash::Digest, terminal: Option<&rtdb_tx::publication::Part>, within: Option<rtdb_typed::submit::HistoryWindow>,
        visibility: rtdb_value::labels::DecisionVisibility, seal: rtdb_typed::submit::SubmitSeal,
        turn: rtdb_typed::reservation::Turn, require_turn_support: bool, custody_edep: Option<u64>,
        descendant_reader: Option<Arc<dyn rtdb_typed::erase::binding::DescendantBindingReader>>,
        cancellation: &CancellationToken,
    ) -> Result<(rtdb_typed::submit::AdapterReceipt, Option<rtdb_log::sealed_frame::SealedFrame>)> {
        let admission = rtdb_writer::publication::PublicationAdmission { writer, grant };
        self.serve(async {
            cancellation.run_until_cancelled(self.handle.publish_publication(admission, id, manifest, terminal, within, visibility, seal, turn, require_turn_support, custody_edep, descendant_reader))
                .await.ok_or_else(interrupted)?
        }).await
    }

    pub async fn adapter_abandon(
        &self, writer: rtdb_typed::submit::AdapterWriter, grant: Option<rtdb_typed::submit::SubmitGrant>,
        id: rtdb_tx::publication::PublicationId,
        manifest: rtdb_value::hash::Digest, cancellation: &CancellationToken,
    ) -> Result<u64> {
        let admission = rtdb_writer::publication::PublicationAdmission { writer, grant };
        self.serve(async {
            cancellation.run_until_cancelled(self.handle.abandon_publication(admission, id, manifest))
                .await.ok_or_else(interrupted)?
        }).await
    }

    /// The adapter's handoff of the writer epoch from `from_epoch`.
    pub async fn adapter_handoff(&self, from_epoch: Option<u64>, _cancellation: &CancellationToken) -> Result<rtdb_typed::submit::AdapterHandoff> {
        self.serve(async { self.handle.adapter_handoff(from_epoch).await }).await
    }

    /// Reads the original committing frame of an anchored adapter receipt.
    pub async fn recover_adapter_receipt_at(
        &self, key: &[u8], anchor: rtdb_value::id::Place, fingerprint: [u8; 32], cancellation: &CancellationToken,
    ) -> Result<OrderedReceipt> {
        self.serve(async {
            cancellation.run_until_cancelled(self.handle.recover_adapter_receipt_at(key, anchor, fingerprint))
                .await.ok_or_else(interrupted)?
        }).await
    }

    pub async fn reopen_adapter_frame(
        &self, receipt: OrderedReceipt, cancellation: &CancellationToken,
    ) -> Result<Option<rtdb_log::sealed_frame::SealedFrame>> {
        self.serve(async {
            cancellation.run_until_cancelled(self.handle.reopen_adapter_frame(receipt)).await.ok_or_else(interrupted)?
        }).await
    }

    /// The writer's seal of its committed tip, with its segment's genesis; `None` where this node does not write the
    /// database.
    pub async fn adapter_tip_seal(&self, cancellation: &CancellationToken) -> Result<Option<rtdb_log::writer_seal::WriterSeal>> {
        self.serve(async {
            cancellation.run_until_cancelled(async { self.handle.adapter_tip_seal().await })
                .await.ok_or_else(interrupted)?
        }).await
    }

    /// The exact seal of the batch holding `position`, from the writer, keepers or retained evidence. A position
    /// without a committed frame is refused `CUT_UNSEALABLE`.
    pub async fn adapter_exact_seal(&self, position: u64, cancellation: &CancellationToken) -> Result<Option<rtdb_log::writer_seal::WriterSeal>> {
        self.serve(async {
            cancellation.run_until_cancelled(self.handle.adapter_exact_seal(position)).await.ok_or_else(interrupted)?
        }).await
    }

    /// Checks the exact writer epoch, reporting scope changes and suspensions before serving the call.
    pub async fn adapter_scope(&self, writer_epoch: u64, pool: Option<&str>) -> Result<()> {
        self.handle.adapter_scope(writer_epoch, pool).await
    }
}

/// The adapter's lifecycle verbs on this attachment's database, served only through a catalog attachment's
/// [`AdapterLifecyclePort`] (`crate::node_runtime::Database::adapter_lifecycle`), never on a pool reader.
impl HostedDatabase {
    async fn pin_feed(&self, name: String, after: u64, until: Timestamp, _cancellation: &CancellationToken) -> Result<rtdb_value::coord::TimedCut> {
        self.serve(async { self.handle.pin_feed(&name, after, until).await }).await
    }

    async fn release_pin(&self, name: String, _cancellation: &CancellationToken) -> Result<()> {
        self.serve(async { self.handle.release_pin(&name).await }).await
    }

    async fn raise_floor(&self, requested: u64, _cancellation: &CancellationToken) -> Result<rtdb_tx::floor::FloorRaise> {
        self.serve(async { self.handle.raise_floor(requested).await }).await
    }

    async fn erase_status(&self, position: u64, _cancellation: &CancellationToken) -> Result<rtdb_typed::purge::ErasureState> {
        self.serve(async {
            let head = self.current_head().await?;
            let current = head.cut();
            if position == 0 || position > current.basis.position() {
                return Err(Anomaly::from_code(crate::errors::UNKNOWN_ERASURE, "No erase is recorded at this position"));
            }
            if let Some(retired) = self.handle.retired_erase_status(position).await? {
                return Ok(retired);
            }
            let erased = rtdb_value::coord::Cut::new(current.basis.database_id(), position);
            let held = self.erase_held(&head, position).await?;
            self.handle.erase_status(erased, &head, held).await
        }).await
    }

}

impl HostedDatabase {
    /// The `sys.held` copies the batch at `position` put, or none once that batch is no longer retained.
    async fn erase_held(&self, head: &CapturedHead, position: u64) -> Result<Option<u64>> {
        let request = crate::feeds::AdapterChangesRequest {
            table: rtdb_typed::model::legal_hold_definition().table.table_ref(),
            ranges: Vec::new(),
            after: position - 1,
            after_event: None,
            scan_events: None,
            through: Some(position),
            scope: ReaderScope::Unrestricted,
        };
        Ok(match crate::feeds::read_adapter_changes(head, &self.storage, &request).await? {
            crate::feeds::AdapterChanges::Touches { touches, .. } => Some(
                touches.iter().filter(|touch| touch.at == position && matches!(touch.change, crate::feeds::AdapterChange::Put { .. })).count() as u64,
            ),
            crate::feeds::AdapterChanges::Restored { .. } | crate::feeds::AdapterChanges::Expired { .. } => None,
        })
    }
}

impl LifecyclePort<'_> {
    pub async fn orders_writes(&self) -> bool {
        self.0.serve(async { Ok(self.0.is_writer().await) }).await.unwrap_or(false)
    }
}

fn interrupted() -> Anomaly {
    Anomaly::from_code(crate::errors::REQUEST_CANCELLED, "The request was cancelled")
}

impl HostedDatabase {
    /// Refuses unless this node's state covers every commit now.
    pub async fn confirm_linearizable(&self) -> Result<()> {
        self.handle.confirm_linearizable().await
    }

    pub async fn linearizable_head(&self) -> Result<CapturedHead> {
        self.handle.linearizable_head().await
    }

    /// The committed fence register and incarnation at one certified head on the database line.
    pub async fn confirmed_fences(&self) -> Result<(
        Cut, rtdb_typed::fence::FenceIncarnation, rtdb_typed::fence::FenceRegister,
    )> {
        let head = self.linearizable_head().await?;
        let (cut, head) = if !head.fold().meta.placed() {
            (head.cut(), head)
        } else {
            let witnessed = self.adapter_witness_head().await?;
            (witnessed.cut, witnessed.head)
        };
        let meta = &head.state().meta;
        Ok((cut, meta.fence_incarnation(), meta.fence_floors().clone()))
    }
}

/// The follower read API of an attachment whose database is followed: reads admitted at the replica's applied head.
pub struct HostedFollower {
    serving: Arc<HostedDatabase>,
}

impl HostedFollower {
    pub fn placed(&self) -> &HostedDatabase { self.serving.as_ref() }

    pub fn matches_attachment(&self, attachment: &HostedDatabase) -> bool {
        std::ptr::eq(Arc::as_ptr(&self.serving), attachment)
    }

    fn follower_head(&self) -> Result<CapturedHead> {
        self.serving.handle.follower_head()
    }

    pub async fn progress(&self, cut: Cut, observe: bool, cancellation: &CancellationToken)
        -> Result<Option<MultiFollowerProgress>> {
        self.serving.serve(async {
            if !observe { return Ok(None); }
            cancellation.run_until_cancelled(async {
                let (writer_head, writer_head_position) = self.serving.handle.follower_progress().await?;
                Ok(Some(MultiFollowerProgress::selected(cut, writer_head, writer_head_position)?))
            }).await.ok_or_else(interrupted)?
        }).await
    }

    /// Admits the selected cut at the replica, asking the caller which of the captured shards it needs.
    pub async fn admit(
        &self, at: ReadSelector, cancellation: &CancellationToken,
        select: impl FnOnce(&CapturedHead, BTreeSet<ShardId>) -> Result<BTreeSet<ShardId>> + Send,
    ) -> Result<HeldRead> {
        self.serving.serve(async {
            cancellation.run_until_cancelled(self.admitted(at, select)).await.ok_or_else(interrupted)?
        }).await
    }

    /// At a sharded cut, every selected stream is complete through one version.
    async fn admitted(
        &self, at: ReadSelector, select: impl FnOnce(&CapturedHead, BTreeSet<ShardId>) -> Result<BTreeSet<ShardId>>,
    ) -> Result<HeldRead> {
        let at = self.confirmed(at).await?;
        if !matches!(at.point, ReadPoint::Head | ReadPoint::Exact(_)) {
            return Err(Anomaly::from_code(crate::errors::FOLLOWER_SOURCE, "The follower selects Latest, AtLeast or Exactly"));
        }
        let admission = self.serving.handle.admit_replica_read(at.required_basis().map(|basis| basis.position())).await?;
        let head = admission.mask(&self.follower_head()?);
        if head.state().meta.placed_decide().has_placed_owners() {
            let parts = self.serving.handle.follower_shard_heads().await?;
            let every: BTreeSet<ShardId> = parts.iter().map(|part| part.shard).collect();
            let touched = select(&head, every)?;
            let parts = parts.into_iter().filter(|part| touched.contains(&part.shard)).collect();
            let cuts = sharded_read::complete_cuts(parts, &self.serving.storage, at, &admission).await?;
            admission.require_cut(cuts.cut.basis.position())?;
            // SHARD-v2 ix-cut: the cut is held by one read lease at home, as a pinned cut over a remote owner is.
            let cuts = match self.serving.handle.home_port() {
                Some(home) => cuts.leased(&home).await,
                None => cuts,
            };
            return cuts.admitted().map(HeldRead::from);
        }
        let selected = crate::read_capture::resolve(&head, &self.serving.storage, at).await?;
        admission.require_cut(selected.basis.position())?;
        HeldRead::at(&head, selected)
    }

    /// Whether the follower can read exactly at `basis`. Across shards (SHARD-v1 §4) a basis is a version of the
    /// shared order, which may be another shard's write above home's head, so it is delivered once every shard is
    /// complete through it (V5, [`sharded_read::complete_cuts`]) and refused `rtdb.shard/incomplete` until then.
    pub async fn check_delivery(&self, basis: Basis, _now: Timestamp, cancellation: &CancellationToken) -> Result<()> {
        self.serving.serve(async {
            cancellation.run_until_cancelled(async {
                let admission = self.serving.handle.admit_replica_read(Some(basis.position())).await?;
                let head = admission.mask(&self.follower_head()?);
                if head.state().meta.placed_decide().has_placed_owners() {
                    let parts = self.serving.handle.follower_shard_heads().await?;
                    return sharded_read::complete_cuts(parts, &self.serving.storage, ReadSelector::exact(basis), &admission).await.map(drop);
                }
                crate::read_capture::exact(&head, &self.serving.storage, basis).await.map(drop)
            }).await.ok_or_else(interrupted)?
        }).await
    }

    pub async fn check_retained_delivery(&self, cancellation: &CancellationToken) -> Result<()> {
        self.serving.serve(async {
            cancellation.run_until_cancelled(async {
                self.follower_head().map(drop)
            }).await.ok_or_else(interrupted)?
        }).await
    }
}

impl HostedFollower {
    /// The selector a follower reads at: `Linearizable` waits for the follower to apply the committed head and then
    /// reads the latest cut.
    async fn confirmed(&self, at: ReadSelector) -> Result<ReadSelector> {
        if !at.is_linearizable() {
            return Ok(at);
        }
        self.serving.confirm_linearizable().await?;
        Ok(ReadSelector { point: ReadPoint::Head, ..at })
    }
}

/// Home's clock over the version line for a feed that reads some owners only (SHARD-v2 R58): the time home granted at a version,
/// whichever stream holds the batch there, as a pinned cut reads it (`ShardReader::cut_time`).
struct HomeLine<'a> {
    reads: &'a rtdb_shard::ShardReads,
}

fn missing_witness_owner() -> Anomaly {
    Anomaly::from_code(rtdb_writer::errors::INCOMPLETE, "The owners of the witnessed cut are incomplete")
}

#[async_trait::async_trait]
impl crate::feeds::LineClock for PlacedWitnessCut {
    async fn time_at(&self, version: u64) -> Result<Option<Timestamp>> {
        let pin = self.reads.pin_cut(&BTreeSet::from([ShardId::HOME]), Version(version)).await?;
        pin.require_held()?;
        Ok(Some(pin.time(&self.source).await?))
    }
}

#[async_trait::async_trait]
impl crate::feeds::LineClock for HomeLine<'_> {
    async fn time_at(&self, version: u64) -> Result<Option<Timestamp>> {
        match self.reads.readers.values().next() {
            Some(reader) => reader.cut_time(rtdb_value::coord::Version(version)).await,
            None => Ok(None),
        }
    }
}
