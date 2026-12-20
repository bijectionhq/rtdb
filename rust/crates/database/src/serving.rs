//! Kernel-facing serving for a placed database.

mod work_gate;
mod family_member;
mod owner_counters;
pub use owner_counters::CounterCoverage;
pub use family_member::{
    FamilyPointGrant, FamilySubjectGrant, FamilySubjectHistory, MemberRead, MemberSubjectPage,
    MemberSubjectPosition, MemberSubjectWork,
};
pub use work_gate::WriterWorkGate;

use rtdb_typed::{filter::WitnessSelection, summary_witness::SummaryWitness};
use std::future::Future;
use std::{collections::BTreeSet, sync::Arc, time::Duration};

use rtdb_budget::memory::MemoryBudget;
use rtdb_value::{
    coord::{Cut as Basis, TimedCut as Cut, Version},
    error::{Anomaly, Result},
    id::{EntityId, TableRef},
    labels::ReaderScope,
    timestamp::Timestamp,
};
use rtdb_domain::{
    names::CellName,
    tenant::TenantMember,
};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::{
    AttachmentHealth, DatabaseHandle, MinCut, ReplicaCut, ReplicaRead, Source,
    feeds::{ChangePage, ChangeSource, Changes, MultiFollowerProgress, change_page},
    held_read::HeldRead,
    read_capture::CapturedHead,
    read_files::DatabaseFiles,
    read_progress::{AppliedProgress, FeedActivity, FeedAdvance, FeedFamilyBasis, FeedTouch, FeedWatch, InflightBasis, ReadCutProgress, READ_CUT_WAIT},
    read_selector::{ReadPoint, ReadSelector},
    read_tokens::ReadTokens,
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
    principal: Option<TenantMember<'_>>,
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
    /// A prefix selected by a writer certificate over the authenticated relay.
    CertifiedApplied(MinCut),
}

/// One version of the database line for all witnesses on a feed page.
pub struct AdapterWitnessHead {
    head: CapturedHead,
    cut: Cut,
}



impl AdapterWitnessHead {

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
    Closed,
    Restricted { realm: CellName, identities: rtdb_domain::tenant::TenantSelectors, ceilings: rtdb_domain::tenant::ExplicitCeilings },
}

impl AttachmentAccess {
    pub fn from_birth(realm: CellName, tenant: crate::attached::TenantAccess) -> Self {
        match tenant {
            crate::attached::TenantAccess::Hidden => Self::Closed,
            crate::attached::TenantAccess::Open => Self::Open,
            crate::attached::TenantAccess::Restricted { identities, ceilings } => Self::Restricted { realm, identities, ceilings },
        }
    }

    /// The birth's explicit Erase and Export extensions, under which a capability is authorized at this attachment.
    pub fn explicit_ceilings(&self) -> &rtdb_domain::tenant::ExplicitCeilings {
        static NONE: rtdb_domain::tenant::ExplicitCeilings = rtdb_domain::tenant::ExplicitCeilings::NONE;
        match self {
            Self::Restricted { ceilings, .. } => ceilings,
            Self::Open | Self::Closed => &NONE,
        }
    }

    pub fn is_hidden(&self) -> bool {
        matches!(self, Self::Closed)
    }

    pub fn contains_audience(&self, audience: &rtdb_domain::tenant::TenantSelectors) -> bool {
        match self {
            Self::Open => true,
            Self::Restricted { identities, .. } =>
                identities.contains_audience(audience),
            Self::Closed => false,
        }
    }

    pub fn admits(&self, principal: Option<TenantMember<'_>>) -> bool {
        match self {
            Self::Open => true,
            Self::Closed => false,
            Self::Restricted { realm, identities, .. } => principal.is_some_and(|member| identities.admits(realm, member)),
        }
    }
}

impl Default for AttachmentAccess {
    fn default() -> Self {
        Self::Closed
    }
}

#[cfg(test)]
mod attachment_access_tests {
    use super::*;
    use crate::attached::TenantAccess;

    #[test]
    fn missing_tenant_access_denies_by_default_and_explicit_grants_take_priority() {
        let realm = CellName::try_from("cell".to_owned()).unwrap();
        let other = CellName::try_from("other".to_owned()).unwrap();
        let key = [5; 32];
        let member = Some(TenantMember::CapabilityKey { cell: &realm, key_digest: key });
        let identities = rtdb_domain::tenant::TenantSelectors::try_from([
            rtdb_domain::tenant::TenantSelector::CapabilityKey { cell: realm.clone(), key_digest: key },
        ].into_iter().collect::<BTreeSet<_>>()).unwrap();
        let access = AttachmentAccess::from_birth(realm.clone(), TenantAccess::restricted(identities, Default::default()));
        assert!(access.admits(member));
        assert!(!access.admits(None));
        assert!(!access.admits(Some(TenantMember::Local { subject: "cell", incarnation: rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]) })));
        assert!(!access.admits(Some(TenantMember::CapabilityKey { cell: &other, key_digest: key })));
        assert!(!access.admits(Some(TenantMember::CapabilityKey { cell: &realm, key_digest: [6; 32] })));
        assert!(!AttachmentAccess::default().admits(member));
        assert!(!AttachmentAccess::from_birth(realm.clone(), TenantAccess::Hidden).admits(member));
        let identities = rtdb_domain::tenant::TenantSelectors::provision(
            rtdb_domain::tenant::TenantSelector::Local { realm: realm.clone(), subject: "tenant".to_owned(), incarnation: rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]) },
            None,
        ).unwrap();
        assert!(!AttachmentAccess::from_birth(realm.clone(), TenantAccess::restricted(identities, Default::default())).admits(member));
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

/// A typed read at a committed cut: its answers, the view that fences their delivery, and the structural epochs of the
/// head that answered it, which commits made since cannot retire.
pub struct CommittedRead {
    pub rows: crate::feeds::AdapterRows,
    pub delivery: Arc<dyn crate::feeds::AdapterReadDelivery>,
    pub epochs: rtdb_fold_persisted::history::StructuralEpochView,
    /// Structural epochs observed during the pre-scan epoch check when an expectation was supplied.
    pub observed_epochs: Option<rtdb_value::epochs::ObservedEpochs>,
}

/// The outcome of a committed typed read that may carry a pre-scan structural epoch expectation.
pub enum CommittedReadOutcome {
    /// The read's structural epoch expectation (if any) matched at `cut`, and the queries ran.
    Read(CommittedRead),
    /// The pre-scan structural epoch check mismatched at `cut`; zero queries or data pages were read.
    EpochMismatch {
        cut: Cut,
        mismatch: rtdb_value::epochs::EpochMismatch,
        history_truncated: bool,
        delivery: Arc<dyn crate::feeds::AdapterReadDelivery>,
    },
    /// The pre-scan structural epoch check refused the expectation at `cut` (`Unsupported` or `CutRetired`);
    /// zero queries or data pages were read.
    EpochRefused {
        cut: Cut,
        refusal: Anomaly,
        delivery: Arc<dyn crate::feeds::AdapterReadDelivery>,
    },
}

impl CommittedReadOutcome {
    fn into_read(self) -> CommittedRead {
        match self {
            Self::Read(read) => read,
            Self::EpochMismatch { .. } | Self::EpochRefused { .. } => {
                unreachable!("an unconstrained typed read never refuses an epoch expectation")
            }
        }
    }
}

impl CommittedRead {
    /// The answers alone, for a caller that carries no epoch expectation.
    fn into_answer(self) -> (crate::feeds::AdapterRows, Arc<dyn crate::feeds::AdapterReadDelivery>) { (self.rows, self.delivery) }
}

/// One bounded, disclosure-safe multiway join-order planning answer paired with its
/// admitted cut, custody erasure dependency, replica route indicator, and plaintext delivery fence.
pub struct PlannedJoinOrder {
    pub cut: Cut,
    pub choice: rtdb_typed::planning::PlanChoice<Vec<usize>>,
    pub delivery: Arc<dyn crate::feeds::AdapterReadDelivery>,
    pub custody_edep: Option<u64>,
    pub served_by_replica: bool,
}

/// Sealed serving role of a placed database handle.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ServingRole {
    /// Standard node serving reads and (when seated as writer) writes.
    #[default]
    ReadWrite,
    /// Stateless read-only analytical reader holding no writer tenure or Logkeeper write seat.
    /// Executes cut-pinned reads under an isolated analytical `MemoryBudget` and refuses all writes.
    StatelessAnalytical,
}

pub struct HostedDatabase {
    monotonic: Arc<dyn logkeeper_contract::effects::Monotonic>,
    handle: Arc<DatabaseHandle>,
    database_id: [u8; 16],
    capability_scope: Option<(String, Vec<u8>)>,
    anchor_router: Option<Arc<dyn AnchorRouter>>,
    access: AttachmentAccess,
    tokens: ReadTokens,
    memory: Arc<MemoryBudget>,
    storage: DatabaseFiles,
    writer_gate: Option<Arc<WriterWorkGate>>,
    role: ServingRole,
    instant_series: Arc<rtdb_fold_persisted::persisted::timeseries_store::InstantSeriesCatalog>,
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
                let (interest, delivery) = self.handle.protected_answer(Arc::clone(&self.memory), admission,
                    self.handle.current_head(), None, None, |head, read_ctx| async move {
                        let storage = self.storage.with_read_context(&read_ctx);
                        let cut = crate::ordered_reads::adapter_read_cut(&head, &storage, Some(at)).await?;
                        admission.require_cut(cut.basis.position())?;
                        crate::feeds::capture_indexed_interest(&head, &storage, cut, scope,
                            selection, positioned, now, report).await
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

    /// Conservative X-7 keeper clock uncertainty bounds (`policy_floor ∪ observed_clock_bounds`)
    /// governing this hosted database's serving reads and pins.
    pub fn fleet_clock_bounds(&self) -> Option<rtdb_value::lapse::ClockBounds> {
        self.handle.fleet_clock_bounds()
    }

    pub fn runtime_now(&self) -> Instant { tokio::time::Instant::from_std(self.monotonic.now().into_std()) }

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
            access: AttachmentAccess::default(),
            memory,
            writer_gate: None,
            role: ServingRole::ReadWrite,
            instant_series: Arc::new(rtdb_fold_persisted::persisted::timeseries_store::InstantSeriesCatalog::new()),
        }
    }

    /// Configures the sealed serving role (`ReadWrite` or `StatelessAnalytical`).
    pub fn with_serving_role(mut self, role: ServingRole) -> Self {
        self.role = role;
        self
    }

    pub fn serving_role(&self) -> ServingRole { self.role }

    pub fn is_stateless_analytical(&self) -> bool {
        self.role == ServingRole::StatelessAnalytical
    }

    /// Refuses any write or mutation on a stateless analytical reader handle.
    pub fn require_writable(&self) -> Result<()> {
        if self.is_stateless_analytical() {
            return Err(analytical_read_only_refusal());
        }
        Ok(())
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

    pub async fn tx_status_at(&self, key: &rtdb_value::retry_identity::RetryIdentity, namespace: Option<[u8; 32]>, place: rtdb_value::id::Place) -> Result<OrderedReceipt> {
        self.handle.tx_status_at_via(key, namespace, place, self.anchor_route()).await
    }

    pub async fn tx_status_anchored(&self, key: &rtdb_value::retry_identity::RetryIdentity, namespace: Option<[u8; 32]>, anchor: &rtdb_tx::transaction_api::request::Anchor) -> Result<OrderedReceipt> {
        self.handle.tx_status_anchored_via(key, namespace, anchor, self.anchor_route()).await
    }

    pub fn with_attachment_access(mut self, access: AttachmentAccess) -> Self {
        self.access = access;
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

    /// The feed projects from the captured head under its admitted history floor.
    pub fn change_source<'a>(&'a self, head: &'a CapturedHead, floor: u64) -> ChangeSource<'a> {
        self.change_source_with(head, &self.storage, floor)
    }

    fn change_source_with<'a>(&'a self, head: &'a CapturedHead, storage: &'a DatabaseFiles, floor: u64) -> ChangeSource<'a> {
        ChangeSource { head, storage, memory: &self.memory, floor, generation: None }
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

    /// Admits a statement cut, waiting on progress within the statement read bound if it is ahead.
    pub async fn admit_statement_cut<T, F>(
        &self, cancellation: &CancellationToken, try_cut: impl FnMut() -> F,
    ) -> Result<T>
    where
        F: Future<Output = Result<T>>,
    {
        self.admit_statement_cut_within(READ_CUT_WAIT, cancellation, try_cut).await
    }

    /// Admits a statement cut, waiting at most `wait` for applied progress when it is ahead.
    pub async fn admit_statement_cut_within<T, F>(
        &self, wait: Duration, cancellation: &CancellationToken, try_cut: impl FnMut() -> F,
    ) -> Result<T>
    where
        F: Future<Output = Result<T>>,
    {
        self.serve(async {
            cancellation.run_until_cancelled(self.wait_for_statement_cut(wait, try_cut)).await.ok_or_else(interrupted)?
        }).await
    }

    async fn wait_for_statement_cut<T, F>(&self, wait: Duration, try_cut: impl FnMut() -> F) -> Result<T>
    where
        F: Future<Output = Result<T>>,
    {
        let mut applied = match &self.handle.source {
            Source::Followed(followed) => ReadCutProgress::Replica(followed.replica.watch_head()),
            Source::Viewed(_) => ReadCutProgress::Fixed,
            Source::Seat => ReadCutProgress::Attachment(self.watch_applied().await),
        };
        applied.admit(self.monotonic.as_ref(), wait, try_cut).await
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

    /// The birth's explicit Erase and Export extensions, under which a capability is authorized here.
    pub fn explicit_ceilings(&self) -> &rtdb_domain::tenant::ExplicitCeilings {
        self.access.explicit_ceilings()
    }

    pub fn authorize_provisioned(&self, principal: Option<TenantMember<'_>>) -> Result<()> {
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

    /// Native `RTDBTS02` instant-series (`valid: "instant"`) catalog backing this hosted database.
    pub fn instant_series(&self) -> &rtdb_fold_persisted::persisted::timeseries_store::InstantSeriesCatalog {
        &self.instant_series
    }

    /// Configures a pre-populated or restored [`rtdb_fold_persisted::persisted::timeseries_store::InstantSeriesCatalog`].
    pub fn with_instant_series(
        mut self,
        catalog: Arc<rtdb_fold_persisted::persisted::timeseries_store::InstantSeriesCatalog>,
    ) -> Self {
        self.instant_series = catalog;
        self
    }

    /// Captures a consistent durable [`rtdb_fold_persisted::persisted::timeseries_store::InstantSeriesManifest`]
    /// snapshot for checkpoint persistence.
    pub fn instant_series_manifest(&self) -> rtdb_fold_persisted::persisted::timeseries_store::InstantSeriesManifest {
        self.instant_series.snapshot_manifest()
    }

    /// Installs a durably recovered [`rtdb_fold_persisted::persisted::timeseries_store::InstantSeriesManifest`].
    pub fn restore_instant_series_manifest(
        &self,
        manifest: rtdb_fold_persisted::persisted::timeseries_store::InstantSeriesManifest,
    ) {
        self.instant_series.restore_manifest(manifest);
    }

    /// Deterministically replays durable [`rtdb_fold_persisted::persisted::timeseries_store::InstantSeriesDelta`] records.
    pub fn replay_instant_series_deltas(
        &self,
        deltas: &[rtdb_fold_persisted::persisted::timeseries_store::InstantSeriesDelta],
    ) -> Result<()> {
        self.instant_series.replay_deltas(deltas)
    }

    /// Synchronizes the live instant-series catalog from the durable `DbHead` manifest.
    pub async fn sync_instant_series_from_head(&self) -> Result<()> {
        self.serve(async {
            let head = self.current_head().await?;
            self.instant_series.restore_manifest(head.fold().meta.instant_series().clone());
            Ok(())
        })
        .await
    }

    /// Persists one native columnar [`rtdb_format::timeseries::TimeSeriesBlock`] (`RTDBTS02`) at MVCC
    /// `committed_at` with salted [`rtdb_format::zone_map::PageZoneMap`] metadata.
    pub async fn write_instant_series_block(
        &self,
        key: rtdb_fold_persisted::persisted::timeseries_store::InstantSeriesKey,
        block: &rtdb_format::timeseries::TimeSeriesBlock,
        committed_at: Version,
        labels: &[&[u8]],
        units: &[[u8; 32]],
    ) -> Result<rtdb_fold_persisted::persisted::timeseries_store::InstantSeriesWriteReceipt> {
        self.require_writable()?;
        self.serve(async {
            self.instant_series
                .write_block(self.storage.engine_files(), key, block, committed_at, labels, units)
                .await
        })
        .await
    }

    /// Persists an Arrow [`arrow_array::RecordBatch`] directly into a native `RTDBTS02` block at `committed_at`.
    #[allow(clippy::too_many_arguments)]
    pub async fn write_instant_series_batch(
        &self,
        key: rtdb_fold_persisted::persisted::timeseries_store::InstantSeriesKey,
        batch: &arrow_array::RecordBatch,
        ts_col: &str,
        value_col: &str,
        committed_at: Version,
        labels: &[&[u8]],
        units: &[[u8; 32]],
    ) -> Result<rtdb_fold_persisted::persisted::timeseries_store::InstantSeriesWriteReceipt> {
        self.require_writable()?;
        self.serve(async {
            self.instant_series
                .write_record_batch(
                    self.storage.engine_files(),
                    key,
                    batch,
                    ts_col,
                    value_col,
                    committed_at,
                    labels,
                    units,
                )
                .await
        })
        .await
    }

    /// Persists a multi-column Arrow [`arrow_array::RecordBatch`] measurement bundle into `RTDBTS02` at `committed_at`.
    #[allow(clippy::too_many_arguments)]
    pub async fn write_instant_series_bundle(
        &self,
        key: rtdb_fold_persisted::persisted::timeseries_store::InstantSeriesKey,
        batch: &arrow_array::RecordBatch,
        ts_col: &str,
        value_cols: &[&str],
        committed_at: Version,
        labels: &[&[u8]],
        units: &[[u8; 32]],
    ) -> Result<rtdb_fold_persisted::persisted::timeseries_store::InstantSeriesWriteReceipt> {
        self.require_writable()?;
        self.serve(async {
            self.instant_series
                .write_record_batch_bundle(
                    self.storage.engine_files(),
                    key,
                    batch,
                    ts_col,
                    value_cols,
                    committed_at,
                    labels,
                    units,
                )
                .await
        })
        .await
    }

    /// O(log N) MVCC point lookup at timestamp `t` as of `cut` on a `valid: "instant"` series with
    /// automatic O(1) zone-map pruning constructed from `scope` and active lineage closed erasure units.
    pub async fn point_instant_series(
        &self,
        key: &rtdb_fold_persisted::persisted::timeseries_store::InstantSeriesKey,
        t: i64,
        cut: Version,
        scope: &ReaderScope,
        stats: Option<&mut rtdb_fold_persisted::persisted::ZoneMapPruningStats>,
    ) -> Result<Option<rtdb_format::timeseries::TimeSeriesValue>> {
        self.serve(async {
            let head = self.current_head().await?;
            let closed_units = closed_erasure_units_from_head(&head);
            let query = crate::feeds::AdapterRows::instant_series_zone_map_query(
                scope,
                rtdb_typed::filter::ValidSelect::All,
                closed_units,
            );
            let Some(store) = self.resolved_instant_series_store(&head, key) else {
                return Ok(None);
            };
            store
                .point_at_query(self.storage.engine_files(), &self.memory, t, cut, &query, stats)
                .await
        })
        .await
    }

    /// MVCC inclusive range scan `[t0, t1]` as of `cut` on a `valid: "instant"` series with automatic
    /// O(1) zone-map pruning constructed from `scope`, `valid`, and active lineage closed erasure units.
    #[allow(clippy::too_many_arguments)]
    pub async fn range_scan_instant_series(
        &self,
        key: &rtdb_fold_persisted::persisted::timeseries_store::InstantSeriesKey,
        t0: i64,
        t1: i64,
        cut: Version,
        valid: rtdb_typed::filter::ValidSelect,
        scope: &ReaderScope,
        stats: Option<&mut rtdb_fold_persisted::persisted::ZoneMapPruningStats>,
    ) -> Result<Vec<(i64, Option<rtdb_format::timeseries::TimeSeriesValue>)>> {
        self.serve(async {
            let head = self.current_head().await?;
            let closed_units = closed_erasure_units_from_head(&head);
            let query = crate::feeds::AdapterRows::instant_series_zone_map_query(
                scope,
                valid,
                closed_units,
            );
            let Some(store) = self.resolved_instant_series_store(&head, key) else {
                return Ok(Vec::new());
            };
            store
                .range_scan_query(self.storage.engine_files(), &self.memory, t0, t1, cut, &query, stats)
                .await
        })
        .await
    }

    /// MVCC inclusive range scan `[t0, t1]` as of `cut` returning live Arrow [`arrow_array::RecordBatch`]es directly.
    #[allow(clippy::too_many_arguments)]
    pub async fn range_scan_instant_series_batches(
        &self,
        key: &rtdb_fold_persisted::persisted::timeseries_store::InstantSeriesKey,
        t0: i64,
        t1: i64,
        cut: Version,
        value_col_name: &str,
        valid: rtdb_typed::filter::ValidSelect,
        scope: &ReaderScope,
        stats: Option<&mut rtdb_fold_persisted::persisted::ZoneMapPruningStats>,
    ) -> Result<Vec<arrow_array::RecordBatch>> {
        self.serve(async {
            let head = self.current_head().await?;
            let closed_units = closed_erasure_units_from_head(&head);
            let query = crate::feeds::AdapterRows::instant_series_zone_map_query(
                scope,
                valid,
                closed_units,
            );
            let Some(store) = self.resolved_instant_series_store(&head, key) else {
                return Ok(Vec::new());
            };
            store
                .range_scan_record_batches(
                    self.storage.engine_files(),
                    &self.memory,
                    t0,
                    t1,
                    cut,
                    value_col_name,
                    &query,
                    stats,
                )
                .await
        })
        .await
    }

    /// MVCC inclusive range scan `[t0, t1]` as of `cut` returning multi-column `RTDBTS02` Arrow [`arrow_array::RecordBatch`]es.
    #[allow(clippy::too_many_arguments)]
    pub async fn range_scan_instant_series_bundle(
        &self,
        key: &rtdb_fold_persisted::persisted::timeseries_store::InstantSeriesKey,
        t0: i64,
        t1: i64,
        cut: Version,
        projection: Option<&[&str]>,
        valid: rtdb_typed::filter::ValidSelect,
        scope: &ReaderScope,
        stats: Option<&mut rtdb_fold_persisted::persisted::ZoneMapPruningStats>,
    ) -> Result<Vec<arrow_array::RecordBatch>> {
        self.serve(async {
            let head = self.current_head().await?;
            let closed_units = closed_erasure_units_from_head(&head);
            let query = crate::feeds::AdapterRows::instant_series_zone_map_query(
                scope,
                valid,
                closed_units,
            );
            let Some(store) = self.resolved_instant_series_store(&head, key) else {
                return Ok(Vec::new());
            };
            store
                .range_scan_bundle_batches(
                    self.storage.engine_files(),
                    &self.memory,
                    t0,
                    t1,
                    cut,
                    projection,
                    &query,
                    stats,
                )
                .await
        })
        .await
    }

    /// Batch-retracts `timestamps` at MVCC `committed_at` across intersecting `RTDBTS02` blocks via
    /// cut-stamped Roaring retraction deltas with zero per-point marker-row fan-out.
    pub async fn retract_instant_series_batch(
        &self,
        key: &rtdb_fold_persisted::persisted::timeseries_store::InstantSeriesKey,
        timestamps: &[i64],
        committed_at: Version,
    ) -> Result<rtdb_fold_persisted::persisted::timeseries_store::InstantSeriesRetractReceipt> {
        self.require_writable()?;
        self.serve(async {
            self.instant_series
                .retract_batch(self.storage.engine_files(), &self.memory, key, timestamps, committed_at)
                .await
        })
        .await
    }

    /// Range-retracts all timestamps in inclusive `[t0, t1]` at MVCC `committed_at` across intersecting `RTDBTS02` blocks.
    pub async fn retract_instant_series_range(
        &self,
        key: &rtdb_fold_persisted::persisted::timeseries_store::InstantSeriesKey,
        t0: i64,
        t1: i64,
        committed_at: Version,
    ) -> Result<rtdb_fold_persisted::persisted::timeseries_store::InstantSeriesRetractReceipt> {
        self.require_writable()?;
        self.serve(async {
            self.instant_series
                .retract_range(self.storage.engine_files(), &self.memory, key, t0, t1, committed_at)
                .await
        })
        .await
    }

    /// Compacts instant-series retraction deltas at or below `floor` into base roaring bitmaps.
    pub fn compact_instant_series_through(
        &self,
        floor: Version,
    ) -> Result<rtdb_fold_persisted::persisted::timeseries_store::InstantSeriesDelta> {
        self.require_writable()?;
        Ok(self.instant_series.compact_through(floor))
    }

    fn resolved_instant_series_store(
        &self,
        head: &CapturedHead,
        key: &rtdb_fold_persisted::persisted::timeseries_store::InstantSeriesKey,
    ) -> Option<rtdb_fold_persisted::persisted::timeseries_store::PersistedTimeSeriesStore> {
        let durable = head.fold().meta.instant_series().series_store(key);
        let live_manifest = self.instant_series.snapshot_manifest();
        let live = live_manifest.series_store(key);
        match (durable, live) {
            (Some(d), Some(l)) => Some(d.merge_with(l)),
            (Some(d), None) => Some(d.clone()),
            (None, Some(l)) => Some(l.clone()),
            (None, None) => None,
        }
    }
}

fn closed_erasure_units_from_head(head: &CapturedHead) -> Vec<[u8; 32]> {
    let erasures = head.fold().snapshot().lineage_erasures();
    if erasures.has_closed_units() {
        erasures.closed_units().collect()
    } else {
        Vec::new()
    }
}

#[derive(Clone, Copy)]
pub struct LifecyclePort<'a>(&'a HostedDatabase);

#[derive(Clone, Copy)]
pub struct HealthPort<'a>(&'a HostedDatabase);

/// The adapter's lifecycle verbs on one catalog attachment: feed holds, pin release, floor raises and erase status. Only a catalog
/// attachment hands one out (`crate::node_runtime::Database::adapter_lifecycle`); a pool reader has none.
pub struct AdapterLifecyclePort<'a>(&'a HostedDatabase);

impl AdapterLifecyclePort<'_> {
    /// The adapter's feed hold: a pin of the database's history from the batch at `after` until `until`, counted in the
    /// register class its holder declared.
    pub async fn pin_feed(
        &self, name: String, after: u64, until: Timestamp, class: rtdb_history::history_pin::PinClass,
        terms: rtdb_history::history_pin::PinTerms, cancellation: &CancellationToken,
    ) -> Result<rtdb_value::coord::TimedCut> {
        self.0.pin_feed(name, after, until, class, terms, cancellation).await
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

    /// A submission's definite refusal with no receipt settles the pins armed on it and fences its key
    /// (`HistoryPinRequestRefused`). `false` when a receipt of the key recorded them first: the key applied after all.
    pub async fn refuse_pin_request(&self, transaction_key: Vec<u8>, _cancellation: &CancellationToken) -> Result<bool> {
        self.0.serve(async { self.0.handle.refuse_pin_request(&transaction_key).await }).await
    }

    /// The database's pin register at a fresh keeper witness: each class's budget and its live members, and each asked
    /// quota account's (`ReadPinRegister`).
    pub async fn pin_register(
        &self, asked: &[rtdb_history::history_pin::PinAccountAsked], cancellation: &CancellationToken,
    ) -> Result<rtdb_history::history_pin::PinRegister> {
        self.0.pin_register(asked, cancellation).await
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
    ) -> Result<Option<crate::delivery::ReleaseHold>> {
        cancellation.run_until_cancelled(async {
            let admitted = self.enter()?;
            let monotonic = self.handle.monotonic();
            let started = monotonic.now();
            Ok(admitted.map(|permit| crate::delivery::release_hold(started, permit.into_guard(), monotonic)))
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
            request.poll_attachment(self.watch_applied(), || self.runtime_now(), cancellation, interrupted, || async move {
                let (head, floor) = self.admitted_change_head().await?;
                let page = change_page(self.change_source_with(&head, storage, floor), request, scope).await?;
                self.handle.require_current_family(&InflightBasis::of(&head)).await?;
                Ok(page)
            }).await
        }).await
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
        self.typed_read(queries, &[], at, evidence, authority.into(), cancellation, work.into(), false, None).await.map(CommittedRead::into_answer)
    }

    /// Zero-copy columnar variant of [`Self::adapter_read`] used by wire protocol serving.
    pub async fn adapter_read_columnar<'a>(
        &self, queries: Vec<rtdb_typed::query::Query>, at: Option<u64>, evidence: crate::feeds::AdapterReadEvidence, authority: impl Into<AdapterReadAuthority<'a>>, cancellation: &CancellationToken, work: impl Into<rtdb_typed::read::ReadReport>,
    ) -> Result<CommittedRead> {
        self.adapter_read_columnar_bounded(queries, at, evidence, authority, cancellation, work, None, None, true)
            .await
            .map(CommittedReadOutcome::into_read)
    }

    /// Columnar typed read honoring an optional caller `max_page_bytes` output ceiling, pre-scan epoch expectation,
    /// and whether to record answers for `Guard::Answer` / `HeldAnswers`.
    #[allow(clippy::too_many_arguments)]
    pub async fn adapter_read_columnar_bounded<'a>(
        &self, queries: Vec<rtdb_typed::query::Query>, at: Option<u64>, evidence: crate::feeds::AdapterReadEvidence,
        authority: impl Into<AdapterReadAuthority<'a>>, cancellation: &CancellationToken, work: impl Into<rtdb_typed::read::ReadReport>,
        max_page_bytes: Option<u64>, expect_epochs: Option<&rtdb_value::epochs::EpochExpectation>,
        record_answers: bool,
    ) -> Result<CommittedReadOutcome> {
        let at = at.map_or(TypedCut::Head, TypedCut::Exact);
        self.typed_read_with_epochs(queries, &[], at, evidence, authority.into(), cancellation, work.into(), true, max_page_bytes, expect_epochs, record_answers).await
    }

    /// Plan a bounded multiway join order directly against cut-consistent snapshot
    /// statistics under the same capture and delivery fencing as typed reads.
    /// Returns only the admitted cut, validated permutation + disclosure-sanitized [`PlanReceipt`],
    /// custody dependency, replica route flag, and plaintext delivery handle; zero raw table
    /// counts or sketches leave the engine.
    pub async fn plan_join_order(
        &self,
        at: Option<u64>,
        request: &rtdb_typed::planning::JoinOrderPlanRequest,
        scope: &ReaderScope,
        cancellation: &CancellationToken,
        report: &rtdb_typed::read::ReadReport,
    ) -> Result<PlannedJoinOrder> {
        let cut = at.map_or(TypedCut::Head, TypedCut::Exact);
        self.plan_join_order_cut(cut, request, scope, cancellation, report).await
    }

    /// Plan a bounded multiway join order at or above `min_cut`, waiting up to `min_cut.until`.
    pub async fn plan_join_order_at_least(
        &self,
        min_cut: MinCut,
        request: &rtdb_typed::planning::JoinOrderPlanRequest,
        scope: &ReaderScope,
        cancellation: &CancellationToken,
        report: &rtdb_typed::read::ReadReport,
    ) -> Result<PlannedJoinOrder> {
        self.plan_join_order_cut(TypedCut::AtLeast(min_cut), request, scope, cancellation, report).await
    }

    /// Plan a bounded multiway join order on a followed replica (`ReplicaRead`), waiting up to `until`.
    pub async fn plan_join_order_replica(
        &self,
        read: ReplicaRead,
        until: logkeeper_contract::effects::Tick,
        request: &rtdb_typed::planning::JoinOrderPlanRequest,
        scope: &ReaderScope,
        cancellation: &CancellationToken,
        report: &rtdb_typed::read::ReadReport,
    ) -> Result<PlannedJoinOrder> {
        let min_cut = MinCut { position: read.applied_through(), until };
        let at = match read.cut() {
            ReplicaCut::AtLeast(_) => TypedCut::AtLeast(min_cut),
            ReplicaCut::Exact(_) => TypedCut::ExactApplied(min_cut),
            ReplicaCut::Certified(basis) => {
                if basis.database_id() != self.database_id() {
                    return Err(Anomaly::from_code(
                        rtdb_fold_persisted::errors::FOREIGN_BASIS,
                        "The read index belongs to another database",
                    ));
                }
                self.handle.push_certified(basis.position())?;
                TypedCut::CertifiedApplied(min_cut)
            }
        };
        self.plan_join_order_cut(at, request, scope, cancellation, report).await
    }

    async fn plan_join_order_cut(
        &self,
        at: TypedCut,
        request: &rtdb_typed::planning::JoinOrderPlanRequest,
        scope: &ReaderScope,
        cancellation: &CancellationToken,
        report: &rtdb_typed::read::ReadReport,
    ) -> Result<PlannedJoinOrder> {
        let may_probe = request.may_probe_stats(request.stats_access(scope))?;
        self.serve(async {
            cancellation.run_until_cancelled(async {
                let (admission, captured_head) = match at {
                    TypedCut::Head => {
                        let head = self.handle.confirm_head_read_captured().await?;
                        let admission = self.handle.admit_replica_read(None).await?;
                        (admission, Some(head))
                    }
                    TypedCut::Exact(position) => (self.handle.admit_replica_read(Some(position)).await?, None),
                    TypedCut::AtLeast(min_cut) | TypedCut::ExactApplied(min_cut) | TypedCut::CertifiedApplied(min_cut) => {
                        let admission = self.handle.admit_replica_read(Some(min_cut.position)).await?;
                        let head = self.handle.admitted_head(min_cut.position, min_cut.until).await?;
                        (admission, Some(head))
                    }
                };
                let admission = &admission;
                let capture = async {
                    match captured_head {
                        Some(head) => Ok(head),
                        None => self.handle.current_head().await,
                    }
                };
                let ((cut, choice, custody_edep), delivery) = self.handle.protected_answer(
                    Arc::clone(&self.memory),
                    admission,
                    capture,
                    None,
                    Some(report),
                    |head, read_ctx| async move {
                        let storage = self.storage.with_read_context(&read_ctx);
                        let exact = match at {
                            TypedCut::Head => None,
                            TypedCut::Exact(position)
                            | TypedCut::ExactApplied(MinCut { position, .. })
                            | TypedCut::CertifiedApplied(MinCut { position, .. }) => Some(position),
                            TypedCut::AtLeast(min_cut) => {
                                min_cut.admits(&head)?;
                                None
                            }
                        };
                        let cut = crate::ordered_reads::adapter_read_cut(&head, &storage, exact).await?;
                        let position = cut.basis.position();
                        admission.require_cut(position)?;
                        report.observe_cover(head.owner_read_evidence().edep_at(cut.basis.version())?)?;
                        let definitions = if may_probe {
                            let mut budget = storage.read_budget()?;
                            Some(crate::feeds::registry_definitions(&head, &storage, cut, &mut budget).await?)
                        } else {
                            None
                        };
                        let choice = crate::feeds::plan_join_order_at(
                            &head,
                            position,
                            definitions.as_ref(),
                            request,
                            scope,
                        )?;
                        Ok((cut, choice, report.evidence().cover))
                    },
                ).await?;
                Ok(PlannedJoinOrder {
                    cut,
                    choice,
                    delivery: delivery as Arc<dyn crate::feeds::AdapterReadDelivery>,
                    custody_edep,
                    served_by_replica: !self.handle.is_seat(),
                })
            }).await.ok_or_else(interrupted)?
        }).await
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
            let head = self.linearizable_head().await?;
            let admission = self.handle.admit_replica_read(None).await?;
            let birth = head.fold().meta.inherited_birth_version().unwrap_or_default();
            let floor = Version(admission.floor_in_force()).max(birth);
            let page = head.fold().meta.named_global_changes_through(keys, floor, after, head.fold().applied_version())?;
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
        self.typed_read(Vec::new(), records, at, crate::feeds::AdapterReadEvidence::Exact, authority, cancellation, Default::default(), false, None).await.map(CommittedRead::into_answer)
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
                let (at, cursor, captured_head) = match request.start {
                    Start::Head => {
                        let head = self.handle.confirm_head_read_captured().await?;
                        (None, None, Some(head))
                    }
                    Start::At(at) => (Some(at), None, None),
                    Start::Resume(token) => {
                        let cursor = self.tokens.open_place_census_cursor(&token).await?;
                        let (at, head) = if request.hold.is_some() {
                            (None, Some(self.handle.confirm_head_read_captured().await?))
                        } else {
                            (Some(cursor.cut.basis.position()), None)
                        };
                        (at, Some(cursor), head)
                    }
                };
                let admission = self.handle.admit_replica_read(at).await?;
                let admission = &admission;
                let capture = async {
                    match captured_head {
                        Some(head) => Ok(head),
                        None => self.handle.current_head().await,
                    }
                };
                let (page, delivery) = self.handle.protected_answer(Arc::clone(&self.memory), admission,
                    capture, None, Some(report), |head, read_ctx| async move {
                        let storage = self.storage.with_read_context(&read_ctx);
                        let cut = crate::ordered_reads::adapter_read_cut(&head, &storage, at).await?;
                        admission.require_cut(cut.basis.position())?;
                        crate::place_census::page(&head, &storage, &self.tokens, scope, request.table,
                            cut, cursor, request.limit, request.hold, report).await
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
        self.typed_read(queries, &[], TypedCut::AtLeast(min_cut), evidence, authority.into(), cancellation, work.into(), false, None).await.map(CommittedRead::into_answer)
    }

    pub async fn adapter_read_at_least_columnar<'a>(
        &self, queries: Vec<rtdb_typed::query::Query>, min_cut: MinCut, evidence: crate::feeds::AdapterReadEvidence,
        authority: impl Into<AdapterReadAuthority<'a>>, cancellation: &CancellationToken, work: impl Into<rtdb_typed::read::ReadReport>,
    ) -> Result<CommittedRead> {
        self.adapter_read_at_least_columnar_bounded(queries, min_cut, evidence, authority, cancellation, work, None, None, true)
            .await
            .map(CommittedReadOutcome::into_read)
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn adapter_read_at_least_columnar_bounded<'a>(
        &self, queries: Vec<rtdb_typed::query::Query>, min_cut: MinCut, evidence: crate::feeds::AdapterReadEvidence,
        authority: impl Into<AdapterReadAuthority<'a>>, cancellation: &CancellationToken, work: impl Into<rtdb_typed::read::ReadReport>,
        max_page_bytes: Option<u64>, expect_epochs: Option<&rtdb_value::epochs::EpochExpectation>,
        record_answers: bool,
    ) -> Result<CommittedReadOutcome> {
        self.typed_read_with_epochs(queries, &[], TypedCut::AtLeast(min_cut), evidence, authority.into(), cancellation, work.into(), true, max_page_bytes, expect_epochs, record_answers).await
    }

    /// Every query of a bounded read a followed replica serves (`read`), answered at the replica's admitted cut at or
    /// above its min cut, or at its exact position, once the replica has applied that cut, waiting for it until
    /// `until`. Refused `rtdb/basis-ahead` while the replica is still below it; never answered at the replica's own head.
    pub async fn adapter_read_replica<'a>(
        &self, queries: Vec<rtdb_typed::query::Query>, read: ReplicaRead, until: logkeeper_contract::effects::Tick,
        evidence: crate::feeds::AdapterReadEvidence, authority: impl Into<AdapterReadAuthority<'a>>, cancellation: &CancellationToken, work: impl Into<rtdb_typed::read::ReadReport>,
    ) -> Result<CommittedRead> {
        self.adapter_read_replica_mode(queries, read, until, evidence, authority.into(), cancellation, work.into(), true, None, None, true)
            .await
            .map(CommittedReadOutcome::into_read)
    }

    pub async fn adapter_read_replica_columnar<'a>(
        &self, queries: Vec<rtdb_typed::query::Query>, read: ReplicaRead, until: logkeeper_contract::effects::Tick,
        evidence: crate::feeds::AdapterReadEvidence, authority: impl Into<AdapterReadAuthority<'a>>, cancellation: &CancellationToken, work: impl Into<rtdb_typed::read::ReadReport>,
    ) -> Result<CommittedRead> {
        self.adapter_read_replica_mode(queries, read, until, evidence, authority.into(), cancellation, work.into(), true, None, None, true)
            .await
            .map(CommittedReadOutcome::into_read)
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn adapter_read_replica_bounded<'a>(
        &self, queries: Vec<rtdb_typed::query::Query>, read: ReplicaRead, until: logkeeper_contract::effects::Tick,
        evidence: crate::feeds::AdapterReadEvidence, authority: impl Into<AdapterReadAuthority<'a>>, cancellation: &CancellationToken,
        work: impl Into<rtdb_typed::read::ReadReport>, max_page_bytes: Option<u64>,
        expect_epochs: Option<&rtdb_value::epochs::EpochExpectation>,
        record_answers: bool,
    ) -> Result<CommittedReadOutcome> {
        self.adapter_read_replica_mode(queries, read, until, evidence, authority.into(), cancellation, work.into(), true, max_page_bytes, expect_epochs, record_answers).await
    }

    #[allow(clippy::too_many_arguments)]
    async fn adapter_read_replica_mode(
        &self, queries: Vec<rtdb_typed::query::Query>, read: ReplicaRead, until: logkeeper_contract::effects::Tick,
        evidence: crate::feeds::AdapterReadEvidence, authority: AdapterReadAuthority<'_>, cancellation: &CancellationToken, work: rtdb_typed::read::ReadReport,
        prefer_columnar: bool, max_page_bytes: Option<u64>, expect_epochs: Option<&rtdb_value::epochs::EpochExpectation>,
        record_answers: bool,
    ) -> Result<CommittedReadOutcome> {
        let min_cut = MinCut { position: read.applied_through(), until };
        let at = match read.cut() {
            ReplicaCut::AtLeast(_) => TypedCut::AtLeast(min_cut),
            ReplicaCut::Exact(_) => TypedCut::ExactApplied(min_cut),
            ReplicaCut::Certified(basis) => {
                if basis.database_id() != self.database_id() {
                    return Err(Anomaly::from_code(rtdb_fold_persisted::errors::FOREIGN_BASIS, "The read index belongs to another database"));
                }
                self.handle.push_certified(basis.position())?;
                TypedCut::CertifiedApplied(min_cut)
            }
        };
        self.typed_read_with_epochs(queries, &[], at, evidence, authority, cancellation, work, prefer_columnar, max_page_bytes, expect_epochs, record_answers).await
    }

    /// Answers at the existing writer snapshot without waiting for its staged writes to apply.
    pub async fn adapter_read_speculative(
        &self, queries: Vec<rtdb_typed::query::Query>, epoch: Option<u64>, pool: Option<&str>,
        scope: &ReaderScope, cancellation: &CancellationToken, work: impl Into<rtdb_typed::read::ReadReport>,
    ) -> Result<(crate::feeds::AdapterRows, Arc<dyn crate::feeds::AdapterReadDelivery>, rtdb_value::coord::SpeculativeGeneration, u64)> {
        self.adapter_read_speculative_mode(queries, epoch, pool, scope, cancellation, work.into(), false, None).await
    }

    pub async fn adapter_read_speculative_columnar(
        &self, queries: Vec<rtdb_typed::query::Query>, epoch: Option<u64>, pool: Option<&str>,
        scope: &ReaderScope, cancellation: &CancellationToken, work: impl Into<rtdb_typed::read::ReadReport>,
    ) -> Result<(crate::feeds::AdapterRows, Arc<dyn crate::feeds::AdapterReadDelivery>, rtdb_value::coord::SpeculativeGeneration, u64)> {
        self.adapter_read_speculative_mode(queries, epoch, pool, scope, cancellation, work.into(), true, None).await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn adapter_read_speculative_columnar_bounded(
        &self, queries: Vec<rtdb_typed::query::Query>, epoch: Option<u64>, pool: Option<&str>,
        scope: &ReaderScope, cancellation: &CancellationToken, work: impl Into<rtdb_typed::read::ReadReport>,
        max_page_bytes: Option<u64>,
    ) -> Result<(crate::feeds::AdapterRows, Arc<dyn crate::feeds::AdapterReadDelivery>, rtdb_value::coord::SpeculativeGeneration, u64)> {
        self.adapter_read_speculative_mode(queries, epoch, pool, scope, cancellation, work.into(), true, max_page_bytes).await
    }

    #[allow(clippy::too_many_arguments)]
    async fn adapter_read_speculative_mode(
        &self, queries: Vec<rtdb_typed::query::Query>, epoch: Option<u64>, pool: Option<&str>,
        scope: &ReaderScope, cancellation: &CancellationToken, work: rtdb_typed::read::ReadReport,
        prefer_columnar: bool, max_page_bytes: Option<u64>,
    ) -> Result<(crate::feeds::AdapterRows, Arc<dyn crate::feeds::AdapterReadDelivery>, rtdb_value::coord::SpeculativeGeneration, u64)> {
        let work = &work;
        self.serve(async {
            cancellation.run_until_cancelled(async {
                if !self.handle.is_seat() { return Err(rtdb_writer::adapter_submit::not_seat()); }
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
                    // The writer's row cut includes the speculative suffix and excludes control-only log positions.
                    let cut = head.cut();
                    let register = head.census_register().clone();
                    let options = crate::feeds::TypedReadOptions { prefer_columnar, max_page_bytes, ..Default::default() };
                    let rows = crate::feeds::read_typed_at(&head, &storage, &queries, cut, register, scope, options, None, work).await;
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

    #[allow(clippy::too_many_arguments)]
    async fn typed_read(
        &self, queries: Vec<rtdb_typed::query::Query>, globals: &[rtdb_typed::submit::GlobalRef],
        at: TypedCut, evidence: crate::feeds::AdapterReadEvidence,
        authority: AdapterReadAuthority<'_>, cancellation: &CancellationToken, work: rtdb_typed::read::ReadReport,
        prefer_columnar: bool, max_page_bytes: Option<u64>,
    ) -> Result<CommittedRead> {
        self.typed_read_with_epochs(queries, globals, at, evidence, authority, cancellation, work, prefer_columnar, max_page_bytes, None, true)
            .await
            .map(CommittedReadOutcome::into_read)
    }

    #[allow(clippy::too_many_arguments)]
    async fn typed_read_with_epochs(
        &self, queries: Vec<rtdb_typed::query::Query>, globals: &[rtdb_typed::submit::GlobalRef],
        at: TypedCut, evidence: crate::feeds::AdapterReadEvidence,
        authority: AdapterReadAuthority<'_>, cancellation: &CancellationToken, work: rtdb_typed::read::ReadReport,
        prefer_columnar: bool, max_page_bytes: Option<u64>,
        expect_epochs: Option<&rtdb_value::epochs::EpochExpectation>,
        record_answers: bool,
    ) -> Result<CommittedReadOutcome> {
        use crate::feeds::{AdapterReadEvidence, read_typed_at};
        enum TypedReadInner {
            Read {
                rows: crate::feeds::AdapterRows,
                epochs: rtdb_fold_persisted::history::StructuralEpochView,
                observed_epochs: Option<rtdb_value::epochs::ObservedEpochs>,
            },
            EpochMismatch {
                cut: Cut,
                mismatch: rtdb_value::epochs::EpochMismatch,
                history_truncated: bool,
            },
            EpochRefused {
                cut: Cut,
                refusal: Anomaly,
            },
        }
        let strict_scan = queries.iter().any(rtdb_typed::query::Query::is_strict_scan);
        if strict_scan && (queries.len() != 1 || !globals.is_empty()) {
            return Err(Anomaly::from_code(rtdb_typed::errors::INVALID_PREDICATE, "A strict scan is the only query of its Read"));
        }
        let work = &work;
        self.serve(async {
            let (inner, view) = cancellation.run_until_cancelled(async {
                let (admission, captured_head) = match at {
                    TypedCut::Head => {
                        let head = self.handle.confirm_head_read_captured().await?;
                        let admission = self.handle.admit_replica_read(None).await?;
                        (admission, Some(head))
                    }
                    TypedCut::Exact(position) => (self.handle.admit_replica_read(Some(position)).await?, None),
                    TypedCut::AtLeast(min_cut) | TypedCut::ExactApplied(min_cut) | TypedCut::CertifiedApplied(min_cut) => {
                        let admission = self.handle.admit_replica_read(Some(min_cut.position)).await?;
                        let head = self.handle.admitted_head(min_cut.position, min_cut.until).await?;
                        (admission, Some(head))
                    }
                };
                let admission = &admission;
                let capture = async {
                    match captured_head {
                        Some(head) => Ok(head),
                        None => self.handle.current_head().await,
                    }
                };
                self.handle.protected_answer(Arc::clone(&self.memory), admission, capture, None, Some(work), |head, read_ctx| async move {
                    let storage = self.storage.with_read_context(&read_ctx);
                    let exact = match at {
                        TypedCut::Head => None,
                        TypedCut::Exact(position) | TypedCut::ExactApplied(MinCut { position, .. })
                        | TypedCut::CertifiedApplied(MinCut { position, .. }) => Some(position),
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
                    // Pre-scan structural epoch pushdown: evaluate the caller's epoch expectation at `cut`
                    // immediately after head capture and cut admission, BEFORE any query execution or page I/O.
                    let epochs = head.fold().meta.index().structural_epoch_view();
                    let observed_epochs = if let Some(expected) = expect_epochs {
                        match epochs.check_at(cut.basis.version(), expected) {
                            Ok(observed) => observed,
                            Err(rtdb_value::epochs::EpochRefusal::Mismatch(mismatch)) => {
                                return Ok::<_, Anomaly>(TypedReadInner::EpochMismatch {
                                    cut,
                                    mismatch,
                                    history_truncated: epochs.history_truncated(),
                                });
                            }
                            Err(rtdb_value::epochs::EpochRefusal::Refused(refusal)) => {
                                return Ok::<_, Anomaly>(TypedReadInner::EpochRefused { cut, refusal });
                            }
                        }
                    } else {
                        None
                    };
                    let required = || Anomaly::from_code(rtdb_history::errors::CERTIFICATE_REQUIRED, "The selected cut has no verifying certificate")
                        .with_context("cut", position.into());
                    let rows = if strict_scan {
                        if position == 0 { return Err(required()); }
                        crate::feeds::read_strict_scan_at(
                            &head, &storage, &queries[0], cut, register, authority.scope, work,
                        ).await
                    } else {
                        let options = crate::feeds::TypedReadOptions {
                            record_answers, prefer_columnar, require_audit_proof: evidence == AdapterReadEvidence::Audit, max_page_bytes,
                        };
                        read_typed_at(
                            &head, &storage, &queries, cut, register, authority.scope, options, Some(&self.tokens), work,
                        ).await
                    };
                    if rows.is_err() && work.enabled()
                        && let Err(error) = self.handle.check_current_family(&InflightBasis::of(head.as_ref()), Some(work)).await
                    {
                        work.discard();
                        return Err(error);
                    }
                    let mut rows = rows?;
                    let meta = &head.fold().meta;
                    // An ahead replica can answer the older prefix, but its current
                    // erasure view need not describe that prefix's structural state.
                    let current = match at {
                        TypedCut::Head => true,
                        TypedCut::CertifiedApplied(certified) => certified.position == head.cut().basis.position()
                            && rows.cut.basis.position() == certified.position,
                        TypedCut::Exact(_) | TypedCut::ExactApplied(_) | TypedCut::AtLeast(_) => false,
                    };
                    if current && meta.ancestors().is_empty() && meta.succeeds_loss().is_none() {
                        rows.head_epoch = Some(crate::epochs::ObservedEpochs(rows.cut.basis.position()));
                    }
                    let position = rows.cut.basis.position();
                    if position != 0 && (strict_scan || evidence != AdapterReadEvidence::None) {
                        let exact = self.handle.adapter_acknowledged_cut_evidence(position).await?
                            .ok_or_else(|| Anomaly::from_code(rtdb_writer::errors::SEAL_UNAVAILABLE, "The cut's Exact frame is unavailable")
                                .with_context("position", position.into()))?;
                        if exact.frame.opening.header.requires_extension() {
                            return Err(Anomaly::from_code(rtdb_history::errors::CERTIFICATE_REQUIRED, "The Exact frame belongs to a placed stream")
                                .with_context("cut", position.into()));
                        }
                        rows.frame_digest = Some(exact.digest());
                        rows.exact_seal = Some(exact.witness);
                        rows.frame = Some(exact.frame);
                    }
                    if evidence == AdapterReadEvidence::Audit {
                        rows.audit = Some(self.build_read_audit_evidence(&head, &storage, &rows).await?);
                    }
                    if !globals.is_empty() {
                        rows.global_generations = Some(global_generations_at(&head.fold().meta, rows.cut, globals));
                    }
                    Ok::<_, Anomaly>(TypedReadInner::Read { rows, epochs, observed_epochs })
                }).await
            }).await.ok_or_else(interrupted)??;
            Ok(match inner {
                TypedReadInner::Read { rows, epochs, observed_epochs } => {
                    CommittedReadOutcome::Read(CommittedRead { rows, delivery: view, epochs, observed_epochs })
                }
                TypedReadInner::EpochMismatch { cut, mismatch, history_truncated } => {
                    CommittedReadOutcome::EpochMismatch { cut, mismatch, history_truncated, delivery: view }
                }
                TypedReadInner::EpochRefused { cut, refusal } => {
                    CommittedReadOutcome::EpochRefused { cut, refusal, delivery: view }
                }
            })
        }).await
    }

    /// Builds opt-in keyless [`rtdb_history::audit::ReadAuditEvidence`] for every returned row.
    /// Invoked ONLY when `AdapterReadEvidence::Audit` is requested; normal reads never call this.
    async fn build_read_audit_evidence(
        &self,
        head: &CapturedHead,
        storage: &DatabaseFiles,
        rows: &crate::feeds::AdapterRows,
    ) -> Result<rtdb_history::audit::ReadAuditEvidence> {
        use std::collections::BTreeMap;
        use rtdb_fold_persisted::persisted::{DataProjection, PageReader, read_metadata};
        use rtdb_format::{batch::EventBatch, page_directory::event_batch_audit_leaves};
        use rtdb_history::{
            audit::{
                CatalogPathProof, IndexedRowAuditProof, LiveRowProof, PageRowProof, ReadAuditEvidence,
                RowAuditProof, audit_row_leaf,
            },
            certificate::SealedFrame as HistorySealedFrame,
            merkle::{RangeProof, TreeRoot},
        };
        use rtdb_typed::{query::Answer, read::AdapterOrigin};
        use sha2::{Digest as _, Sha256};

        let position = rows.cut.basis.position();
        let cut_frame = if position != 0 {
            let seal = rows.exact_seal.as_ref().and_then(|w| w.seal).ok_or_else(|| {
                Anomaly::from_code(rtdb_writer::errors::SEAL_UNAVAILABLE, "The cut's Exact seal is unavailable")
                    .with_context("position", position.into())
            })?;
            let genesis = rows.exact_seal.as_ref().map(|w| w.genesis.clone()).ok_or_else(|| {
                Anomaly::from_code(rtdb_writer::errors::SEAL_UNAVAILABLE, "The cut's segment genesis is unavailable")
                    .with_context("position", position.into())
            })?;
            let frame = rows.frame.as_ref().ok_or_else(|| {
                Anomaly::from_code(rtdb_writer::errors::SEAL_UNAVAILABLE, "The cut's Exact frame opening is unavailable")
                    .with_context("position", position.into())
            })?;
            Some(Box::new(HistorySealedFrame {
                genesis,
                seal,
                opening: frame.opening.clone(),
                path: frame.path.clone(),
            }))
        } else {
            None
        };

        // Extract every returned row across all answers in exact response order.
        struct PendingRow {
            answer_index: u32,
            row_ordinal: u32,
            table: TableRef,
            origin_version: u64,
            canonical_bytes: Vec<u8>,
        }
        let mut pending: Vec<PendingRow> = Vec::new();
        for (answer_idx, answer) in rows.answers.iter().enumerate() {
            let answer_index = u32::try_from(answer_idx).map_err(|_| {
                Anomaly::from_code(rtdb_history::errors::CERTIFICATE_INVALID, "Answer index exceeds u32")
            })?;
            let table = answer.def.table.table_ref();
            if let Some(columnar) = rows.columnar_answers.get(&answer_idx) {
                for row_idx in 0..columnar.batch.num_rows() {
                    let row_ordinal = u32::try_from(row_idx).map_err(|_| {
                        Anomaly::from_code(rtdb_history::errors::CERTIFICATE_INVALID, "Row ordinal exceeds u32")
                    })?;
                    let (origin_version, canonical_bytes) =
                        crate::feeds::AdapterRows::canonical_columnar_row_bytes(&columnar.batch, row_idx)?;
                    pending.push(PendingRow {
                        answer_index,
                        row_ordinal,
                        table: table.clone(),
                        origin_version,
                        canonical_bytes,
                    });
                }
            } else {
                let mut extracted: Vec<(&rtdb_typed::model::Row, AdapterOrigin)> = Vec::new();
                match &answer.answer {
                    Answer::Rows { rows, .. } | Answer::SectionRows { rows, .. } => {
                        for (row, origin) in rows {
                            extracted.push((row, *origin));
                        }
                    }
                    Answer::Ranked(page) | Answer::Nearest { page, .. } => {
                        for ((row, origin), _score) in &page.rows {
                            extracted.push((row, *origin));
                        }
                    }
                    _ => {}
                }
                for (row_idx, (row, origin)) in extracted.into_iter().enumerate() {
                    let row_ordinal = u32::try_from(row_idx).map_err(|_| {
                        Anomaly::from_code(rtdb_history::errors::CERTIFICATE_INVALID, "Row ordinal exceeds u32")
                    })?;
                    let origin_version = match origin {
                        AdapterOrigin::Committed { position, .. } => position,
                        AdapterOrigin::Staged => {
                            return Err(Anomaly::from_code(
                                rtdb_history::errors::CERTIFICATE_INVALID,
                                "Staged rows cannot be audited",
                            ));
                        }
                    };
                    let canonical_bytes = crate::feeds::AdapterRows::canonical_typed_row_bytes(
                        row,
                        origin_version,
                    );
                    pending.push(PendingRow {
                        answer_index,
                        row_ordinal,
                        table: table.clone(),
                        origin_version,
                        canonical_bytes,
                    });
                }
            }
        }

        // First try to resolve persisted proofs from V2 audited PageDirectories + BoundedCatalog paths.
        let mut persisted_proofs: BTreeMap<usize, PageRowProof> = BTreeMap::new();
        let mut checked_tables: BTreeSet<TableRef> = BTreeSet::new();
        let catalog = head.state().catalog();
        let snapshot = head.state().snapshot();
        let cut_lsn = rtdb_value::coord::Lsn(position);
        let buf_pool = storage.engine_files();
        for table in pending.iter().map(|p| p.table.clone()).collect::<Vec<_>>() {
            if !checked_tables.insert(table.clone()) {
                continue;
            }
            for trie in snapshot.trie_entries(&table) {
                let Ok(Some(catalog_path)) = catalog.catalog_proof_for(&table, trie.data.name, cut_lsn).await else {
                    continue;
                };
                let Ok(metadata) = read_metadata(buf_pool, trie.metadata_key(), Some(trie), &self.memory).await else {
                    continue;
                };
                let Ok(mut reader) = PageReader::for_trie(buf_pool, trie)
                    .and_then(|r| r.with_metadata(&metadata, false, &self.memory))
                else {
                    continue;
                };
                let Some(directory) = reader.opened().and_then(|o| o.layout.directory.clone()) else {
                    continue;
                };
                let Some(dir_audit) = directory.audit() else {
                    continue;
                };
                for page in 0..dir_audit.pages.len() {
                    let unmatched: Vec<usize> = pending
                        .iter()
                        .enumerate()
                        .filter(|(idx, row)| row.table == table && !persisted_proofs.contains_key(idx))
                        .map(|(idx, _)| idx)
                        .collect();
                    if unmatched.is_empty() {
                        break;
                    }
                    let Ok((batch, _charge)) = reader.decode_event_page(page, &self.memory, DataProjection::Full, true).await else {
                        continue;
                    };
                    let Ok(events) = EventBatch::new(batch) else { continue; };
                    let page_salt = dir_audit.pages[page].page_salt;
                    let Ok(leaves) = event_batch_audit_leaves(&events, &page_salt) else { continue; };
                    let Ok(page_index) = u32::try_from(page) else { continue; };
                    for pending_idx in unmatched {
                        let canonical = &pending[pending_idx].canonical_bytes;
                        for (row_idx, &leaf) in leaves.iter().enumerate() {
                            let Ok(row_index) = u32::try_from(row_idx) else { continue; };
                            if audit_row_leaf(&page_salt, row_index, canonical) == leaf
                                && let Ok(Some(parts)) = directory.page_audit_proof(page, &leaves, row_index)
                            {
                                let catalog_path: CatalogPathProof = catalog_path.clone();
                                persisted_proofs.insert(
                                    pending_idx,
                                    PageRowProof {
                                        row_index,
                                        page_salt: parts.page_salt,
                                        row_root: parts.row_root,
                                        row_proof: parts.row_proof,
                                        page_index,
                                        page_digest: parts.page_digest,
                                        dir_salt: parts.dir_salt,
                                        dir_tree: parts.dir_tree,
                                        dir_proof: parts.dir_proof,
                                        catalog_path,
                                    },
                                );
                                break;
                            }
                        }
                    }
                }
            }
        }

        // Remaining rows are proved via their authenticated `_origin` SealedFrame + salted row Merkle proof.
        let mut live_groups: BTreeMap<u64, Vec<usize>> = BTreeMap::new();
        for (idx, row) in pending.iter().enumerate() {
            if !persisted_proofs.contains_key(&idx) {
                live_groups.entry(row.origin_version).or_default().push(idx);
            }
        }
        let mut live_proofs: BTreeMap<usize, LiveRowProof> = BTreeMap::new();
        let cut_digest = rows.frame_digest.unwrap_or([0u8; 32]);
        for (origin_version, indices) in live_groups {
            let exact = self
                .handle
                .adapter_acknowledged_cut_evidence(origin_version)
                .await?
                .ok_or_else(|| {
                    Anomaly::from_code(
                        rtdb_writer::errors::SEAL_UNAVAILABLE,
                        "The row origin's Exact frame is unavailable",
                    )
                    .with_context("position", origin_version.into())
                })?;
            let seal = exact.witness.seal.ok_or_else(|| {
                Anomaly::from_code(
                    rtdb_writer::errors::SEAL_UNAVAILABLE,
                    "The row origin's Exact seal is unavailable",
                )
                .with_context("position", origin_version.into())
            })?;
            let origin_digest = exact.digest();
            let origin_frame = HistorySealedFrame {
                genesis: exact.witness.genesis,
                seal,
                opening: exact.frame.opening,
                path: exact.frame.path,
            };
            let mut salt_hasher = Sha256::new_with_prefix(b"rtdb/audit-live-row-salt/v1\0");
            salt_hasher.update(cut_digest);
            salt_hasher.update(origin_digest);
            salt_hasher.update(origin_version.to_be_bytes());
            let row_salt: [u8; 32] = salt_hasher.finalize().into();

            let mut leaves = Vec::with_capacity(indices.len());
            for (local_idx, &pending_idx) in indices.iter().enumerate() {
                let row_index = u32::try_from(local_idx).map_err(|_| {
                    Anomaly::from_code(rtdb_history::errors::CERTIFICATE_INVALID, "Live audit row index exceeds u32")
                })?;
                leaves.push(audit_row_leaf(&row_salt, row_index, &pending[pending_idx].canonical_bytes));
            }
            let row_root = TreeRoot::of(&leaves);
            for (local_idx, &pending_idx) in indices.iter().enumerate() {
                let row_index = u32::try_from(local_idx).map_err(|_| {
                    Anomaly::from_code(rtdb_history::errors::CERTIFICATE_INVALID, "Live audit row index exceeds u32")
                })?;
                let row_proof = RangeProof::prove(&leaves, u64::from(row_index), 1).ok_or_else(|| {
                    Anomaly::from_code(rtdb_history::errors::CERTIFICATE_INVALID, "Failed to build live row proof")
                })?;
                live_proofs.insert(
                    pending_idx,
                    LiveRowProof {
                        row_index,
                        row_salt,
                        row_root,
                        row_proof,
                        origin_frame: Box::new(origin_frame.clone()),
                        record_opening: None,
                    },
                );
            }
        }

        let mut row_proofs = Vec::with_capacity(pending.len());
        for (idx, row) in pending.iter().enumerate() {
            let proof = if let Some(persisted) = persisted_proofs.remove(&idx) {
                RowAuditProof::Persisted(persisted)
            } else {
                let live = live_proofs.remove(&idx).ok_or_else(|| {
                    Anomaly::from_code(rtdb_history::errors::CERTIFICATE_INVALID, "Missing audit proof for returned row")
                })?;
                RowAuditProof::Live(live)
            };
            row_proofs.push(IndexedRowAuditProof {
                answer_index: row.answer_index,
                row_ordinal: row.row_ordinal,
                proof,
            });
        }

        Ok(ReadAuditEvidence {
            cut_frame,
            quorum_anchor: None,
            row_proofs,
        })
    }

    /// Certifies a pool reader at the current home, retaining the single-log read index for a Never database.
    pub async fn adapter_read_index(
        &self, scope: Option<rtdb_typed::read::ReadIndexScope>, _principal: Option<[u8; 32]>,
    ) -> Result<rtdb_value::coord::Cut> {
        self.serve(self.handle.certify_read_index(scope)).await
    }


    /// The retained Exact anchor used by a single-log adapter reply.
    pub async fn adapter_cut_frame(&self, position: u64) -> Result<Option<rtdb_log::sealed_frame::SealedFrame>> {
        self.serve(self.handle.adapter_acknowledged_cut_evidence(position)).await
    }

    /// The typed row changes of the selected tables after a feed cursor, or the marker of the restore the cursor sits
    /// in.
    pub async fn adapter_changes(
        &self, request: crate::feeds::AdapterChangesRequest, _cancellation: &CancellationToken,
    ) -> Result<crate::feeds::AdapterChanges> {
        self.serve(async {
            let head = self.current_head().await?;
            let admission = self.handle.admit_replica_read(None).await?;
            let head = admission.mask(&head);
            let page = crate::feeds::read_adapter_changes_from_floor(
                &head, &self.storage, &request, admission.floor_in_force(),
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
                    &head, &self.storage, &request, admission.floor_in_force(), place, key, lane,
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
        self.serve(self.handle.writes.reaction_lane_for_firing(firing, principal)).await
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


    /// The keeper witness a routed answer of this database carries (Lean `Logkeeper.WitnessedTime.Relay`): a fresh
    /// round joined after this call, so it began after the request that asked for the answer arrived, read once it
    /// ended, with `cutoff`'s remaining window capped from its floor ([`crate::delivery::DeliveryCutoff::relay_witness`]).
    /// Refused when no witness can be taken: a routed answer without one is never sent.
    pub async fn relay_witness(&self, cutoff: &crate::delivery::DeliveryCutoff) -> Result<crate::delivery::RelayWitness> {
        let (floor, ceiling) = self.keeper_round().await?;
        cutoff.relay_witness(floor, ceiling).ok_or_else(|| {
            Anomaly::from_code(crate::errors::ANSWER_EGRESS, "The answer's delivery window has no time left to route")
        })
    }

    /// A fresh keeper witness `(floor, ceiling)` of this database's log, µs, of a round joined after this call: what a
    /// routed answer read here caps its window from once the read is done.
    pub async fn keeper_round(&self) -> Result<(i64, i64)> {
        self.serve(async {
            let now = self.handle.writes.keeper_time().await?.witness().await?;
            Ok((now.lower().0, now.upper().0))
        }).await
    }

    /// A fresh keeper witness's true-time lower bound (X-7): the only time a live feed lapses a clock premise at.
    pub async fn adapter_witnessed_lower(&self) -> Result<Timestamp> {
        self.serve(async {
            Ok(self.handle.writes.keeper_time().await?.witness().await?.lower())
        }).await
    }

    pub async fn live_feed_hold(&self, name: &str, after: u64) -> Result<rtdb_index_witness::witness::PlaceCensusHold> {
        self.serve(async {
            let time = self.handle.writes.keeper_time().await?.witness().await?;
            self.handle.linearizable_head().await?.named_feed_hold(name, after, time.lower())
        }).await
    }

    pub async fn admitted_feed_head(&self) -> Result<CapturedHead> {
        Ok(self.admitted_change_head().await?.0)
    }

    /// The SQL change feed's masked head and the live floor governing its cursor.
    pub async fn admitted_change_head(&self) -> Result<(CapturedHead, u64)> {
        let head = self.current_head().await?;
        let admission = self.handle.admit_replica_read(None).await?;
        Ok((admission.mask(&head), admission.floor_in_force()))
    }

    pub async fn adapter_witness_head(&self) -> Result<AdapterWitnessHead> {
        self.serve(async {
            let head = self.admitted_feed_head().await?;
            Ok(AdapterWitnessHead { cut: head.cut(), head })
        }).await
    }

    pub async fn adapter_changes_progress(
        &self, observed: &AdapterWitnessHead, after: u64, include_after: bool, through: Option<u64>,
    ) -> Result<crate::feeds::AdapterChanges> {
        self.serve(crate::feeds::read_adapter_progress(&observed.head, &self.storage, after, include_after, through, 0, None)).await
    }

    /// One activity window at the same judged cut, before selecting which witnesses to evaluate.
    pub async fn adapter_witness_activity(&self, observed: &AdapterWitnessHead, after: u64) -> FeedActivity {
        use crate::read_progress::router_rows_changed;

        let mut activity = FeedActivity::default();
        let through = observed.cut.basis.position();
        if through <= after { return activity; }
        for head in [observed.head.state().clone()] {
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
        &self, observed: &AdapterWitnessHead, witness: &rtdb_index_witness::witness::WitnessEvidence<WitnessSelection, SummaryWitness>,
        scope: &rtdb_value::labels::ReaderScope, now: Timestamp, report: &rtdb_typed::read::ReadReport,
    ) -> Result<(rtdb_tx::transact::LiveWitness, Option<u64>)> {
        self.serve(async {
            let head = &observed.head;
            let dependency = head.owner_read_evidence().edep_at(observed.cut.basis.version())?;
            report.observe_cover(dependency)?;
            let judged = head.live_witness(&self.storage, witness, scope, now).await?;
            Ok((judged, dependency))
        }).await
    }

    /// The timed cut of the commit at `at`, at or below the judged head: where an invalidation it caused is stamped.
    pub async fn adapter_witness_cause(&self, observed: &AdapterWitnessHead, at: Version) -> Result<Cut> {
        self.serve(async {
            let system_time = match at {
                at if at == observed.cut.basis.version() => observed.cut.system_time,
                Version(0) => Timestamp::MIN,
                at => self.storage.batch_time(&observed.head, at.0).await?,
            };
            Ok(Cut { basis: Basis::new(observed.cut.basis.database_id(), at.0), system_time })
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
        family: Option<&FeedFamilyBasis>, cancellation: &CancellationToken,
    ) -> Result<FeedAdvance> {
        cancellation.run_until_cancelled(async {
            let opening = self.current_head().await?;
            let mut applied = self.handle.watch_applied().await;
            let control_progress = watch.control_progress;
            let watch = watch.applied(opening.state());
            let mut scanned = observed.min(witnessed.unwrap_or(observed));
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
                ) {
                    return Ok(FeedAdvance::Applied);
                }
                if watch.touched(fold, scanned, local) || self.applied_router_touches(&watch, fold, scanned, local).await {
                    return Ok(FeedAdvance::Applied);
                }
                scanned = scanned.max(local);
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

    pub async fn adapter_submit_writer(&self) -> Result<rtdb_typed::submit::AdapterWriter> {
        self.serve(async { self.handle.writes.bind_submit_writer() }).await
    }

    /// The adapter's submit, under the writer epoch its exchange bound. An Exact request returns its own frame with its
    /// inclusion proof under the original seal of its batch.
    pub async fn adapter_submit(
        &self, epoch: u64, principal: [u8; 32], submit: rtdb_typed::submit::Submit, seal: rtdb_typed::submit::SubmitSeal,
        grant: Option<rtdb_typed::submit::SubmitGrant>, visibility: rtdb_value::labels::DecisionVisibility,
        cancellation: &CancellationToken,
    ) -> Result<(rtdb_typed::submit::AdapterReceipt, Option<rtdb_log::sealed_frame::SealedFrame>)> {
        self.adapter_submit_ordered(epoch, principal, submit, seal, grant, visibility, Default::default(), None, Default::default(), Default::default(), None, None, None, cancellation).await
    }

    pub async fn adapter_submit_ordered(
        &self, epoch: u64, principal: [u8; 32], submit: rtdb_typed::submit::Submit, seal: rtdb_typed::submit::SubmitSeal,
        grant: Option<rtdb_typed::submit::SubmitGrant>, visibility: rtdb_value::labels::DecisionVisibility,
        turn: rtdb_typed::reservation::Turn, work: Option<rtdb_typed::submit::SubmitWork>, options: rtdb_tx::adapter::AdapterSubmitOptions,
        fences: rtdb_tx::transact::FencePremises, custody_edep: Option<u64>,
        write_admission: Option<rtdb_domain::admission::WriteAdmission>,
        descendant_reader: Option<Arc<dyn rtdb_typed::erase::binding::DescendantBindingReader>>,
        cancellation: &CancellationToken,
    ) -> Result<(rtdb_typed::submit::AdapterReceipt, Option<rtdb_log::sealed_frame::SealedFrame>)> {
        self.serve(async {
            cancellation.run_until_cancelled(self.handle.adapter_submit_ordered(epoch, principal, submit, seal, grant, visibility, turn, work, options, fences, custody_edep, write_admission, descendant_reader))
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
        write_admission: Option<rtdb_domain::admission::WriteAdmission>,
        generation_lease: Option<rtdb_typed::generation_floor::GenerationLease>,
        descendant_reader: Option<Arc<dyn rtdb_typed::erase::binding::DescendantBindingReader>>,
        cancellation: &CancellationToken,
    ) -> Result<(rtdb_typed::submit::AdapterReceipt, Option<rtdb_log::sealed_frame::SealedFrame>)> {
        let admission = rtdb_writer::publication::PublicationAdmission { writer, grant };
        self.serve(async {
            cancellation.run_until_cancelled(self.handle.publish_publication(admission, id, manifest, terminal, within, visibility, seal, turn, require_turn_support, custody_edep, write_admission, generation_lease, descendant_reader))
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
        &self, key: &rtdb_value::retry_identity::RetryIdentity, anchor: rtdb_value::id::Place, fingerprint: [u8; 32], cancellation: &CancellationToken,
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

    /// The original seal authenticating the frame at `position`, read from the log or its archive.
    /// A position without a committed frame is refused `CUT_UNSEALABLE`.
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
    async fn pin_feed(
        &self, name: String, after: u64, until: Timestamp, class: rtdb_history::history_pin::PinClass,
        terms: rtdb_history::history_pin::PinTerms, _cancellation: &CancellationToken,
    ) -> Result<rtdb_value::coord::TimedCut> {
        self.serve(async { self.handle.pin_feed(&name, after, until, class, terms).await }).await
    }

    async fn release_pin(&self, name: String, _cancellation: &CancellationToken) -> Result<()> {
        self.serve(async { self.handle.release_pin(&name).await }).await
    }

    /// Reads the register from the linearizable head, judged at a fresh keeper witness like every retention decision.
    async fn pin_register(
        &self, asked: &[rtdb_history::history_pin::PinAccountAsked], _cancellation: &CancellationToken,
    ) -> Result<rtdb_history::history_pin::PinRegister> {
        self.serve(async {
            let witnessed = self.handle.writes.keeper_time().await?.witness().await?.lower();
            Ok(self.handle.linearizable_head().await?.pin_register(asked, witnessed))
        }).await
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
            columns: None, table: rtdb_typed::model::legal_hold_definition().table.table_ref(),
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
        let cut = head.cut();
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

    pub async fn progress(&self, cut: Basis, observe: bool, cancellation: &CancellationToken)
        -> Result<Option<MultiFollowerProgress>> {
        self.serving.serve(async {
            if !observe { return Ok(None); }
            cancellation.run_until_cancelled(async {
                let (writer_head, writer_head_position) = self.serving.handle.follower_progress().await?;
                Ok(Some(MultiFollowerProgress::selected(cut, writer_head, writer_head_position)?))
            }).await.ok_or_else(interrupted)?
        }).await
    }

    /// Admits the selected cut at the replica.
    pub async fn admit(&self, at: ReadSelector, cancellation: &CancellationToken) -> Result<HeldRead> {
        self.serving.serve(async {
            cancellation.run_until_cancelled(self.admitted(at)).await.ok_or_else(interrupted)?
        }).await
    }

    async fn admitted(&self, at: ReadSelector) -> Result<HeldRead> {
        let at = self.confirmed(at).await?;
        if !matches!(at.point, ReadPoint::Head | ReadPoint::Exact(_)) {
            return Err(Anomaly::from_code(crate::errors::FOLLOWER_SOURCE, "The follower selects Latest, AtLeast or Exactly"));
        }
        self.serving.wait_for_statement_cut(READ_CUT_WAIT, || async {
            let admission = self.serving.handle.admit_replica_read(at.required_basis().map(|basis| basis.position())).await?;
            let head = admission.mask(&self.follower_head()?);
            let selected = crate::read_capture::admit(&head, &self.serving.storage, at).await?;
            admission.require_cut(selected.cut().basis.position())?;
            Ok(HeldRead::from(selected))
        }).await
    }

    /// Refuses delivery when the selected basis is no longer readable.
    pub async fn check_delivery(&self, basis: Basis, _now: Timestamp, cancellation: &CancellationToken) -> Result<()> {
        self.serving.serve(async {
            cancellation.run_until_cancelled(async {
                let admission = self.serving.handle.admit_replica_read(Some(basis.position())).await?;
                let head = admission.mask(&self.follower_head()?);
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

/// Constructs a storage [`rtdb_format::batch::EventBatch`] directly from a validated
/// [`rtdb_typed::submit::ColumnarSubmitBatch`]'s Arrow column arrays without materializing
/// per-row `Row`s or `BTreeMap`s.
pub fn columnar_submit_to_event_batch(
    submit: &rtdb_typed::submit::ColumnarSubmitBatch,
    def: &rtdb_typed::model::TableDef,
    commit_time: Timestamp,
    basis: Basis,
    mut iid_for_key: impl FnMut(&[u8]) -> rtdb_value::id::Iid,
    memory: &Arc<MemoryBudget>,
) -> Result<rtdb_format::batch::EventBatch> {
    use arrow_array::{
        Array, ArrayRef, BinaryArray, ListArray, StructArray,
        TimestampMicrosecondArray,
        builder::{BinaryBuilder, ListBuilder},
    };
    use arrow_schema::{DataType, Field, Fields, TimeUnit as ArrowTimeUnit};
    use rtdb_format::{
        SystemColumn,
        batch::{EventBatch, build_event_batch, owned_put_batch},
    };
    use rtdb_typed::model::{
        EXPIRES, ID, MAX_KEY_BYTES, MAX_ROW_UNITS, PLACE, UNITS, ValidTime, WRITTEN_COLUMN,
    };
    use rtdb_value::time::{EventHeader, EventOp, Interval};
    use rtdb_value::unit_digest::GenerationUnit;

    let invalid = |msg: &str| {
        Anomaly::from_code(
            rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid).code(),
            msg,
        )
    };

    let num_rows = submit.len();
    if num_rows == 0 {
        let empty = build_event_batch(&[], None, None)?;
        return EventBatch::new(empty);
    }

    // 1. Validate schema conformance directly against `def` at column level (zero per-row BTreeMap).
    for col in &submit.layout().columns {
        if col.name == WRITTEN_COLUMN {
            continue;
        }
        let Some(declared) = def.column(&col.name) else {
            return Err(invalid("submitted column is not declared by table"));
        };
        if !column_type_compatible(&col.ty, &declared.ty) {
            return Err(invalid("submitted column type does not match table definition"));
        }
    }

    // Helper to obtain a single concatenated Arrow array for column index `col_idx` (zero-copy for 1 batch).
    let batches = submit.batches();
    let collect_column = |col_idx: usize| -> Result<ArrayRef> {
        let non_empty: Vec<&dyn Array> = batches
            .iter()
            .filter(|b| b.num_rows() > 0)
            .map(|b| b.column(col_idx).as_ref())
            .collect();
        if non_empty.len() == 1 {
            let first_batch = batches.iter().find(|b| b.num_rows() > 0).expect("non-empty batch");
            Ok(Arc::clone(first_batch.column(col_idx)))
        } else {
            arrow_select::concat::concat(&non_empty)
                .map_err(|_| invalid("failed to concatenate submitted Arrow columns"))
        }
    };

    // 2. Validate system columns and build EventHeaders + `_id` storage keys directly from Arrow arrays.
    let ids_arr = collect_column(submit.id_column_index())?;
    let places_arr = collect_column(submit.place_column_index())?;
    let units_arr = collect_column(submit.units_column_index())?;
    let valid_from_arr = submit
        .valid_from_column_index()
        .map(collect_column)
        .transpose()?;
    let valid_to_arr = submit
        .valid_to_column_index()
        .map(collect_column)
        .transpose()?;
    let expires_arr = submit
        .expires_column_index()
        .map(collect_column)
        .transpose()?;

    let ids = ids_arr
        .as_any()
        .downcast_ref::<BinaryArray>()
        .ok_or_else(|| invalid("missing binary _id column"))?;
    let places = places_arr
        .as_any()
        .downcast_ref::<BinaryArray>()
        .ok_or_else(|| invalid("missing binary _place column"))?;
    let units_list = units_arr
        .as_any()
        .downcast_ref::<ListArray>()
        .ok_or_else(|| invalid("missing list _units column"))?;
    let valid_from = valid_from_arr
        .as_ref()
        .map(|a| {
            a.as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .ok_or_else(|| invalid("_valid_from is not a timestamp"))
        })
        .transpose()?;
    let valid_to = valid_to_arr
        .as_ref()
        .map(|a| {
            a.as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .ok_or_else(|| invalid("_valid_to is not a timestamp"))
        })
        .transpose()?;
    let expires = expires_arr
        .as_ref()
        .map(|a| {
            a.as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .ok_or_else(|| invalid("_expires is not a timestamp"))
        })
        .transpose()?;

    if !def.expires && expires.is_some_and(|e| e.null_count() < num_rows) {
        return Err(invalid("table has no lifetime"));
    }

    let mut headers = Vec::with_capacity(num_rows);
    let mut storage_keys = BinaryBuilder::with_capacity(num_rows, num_rows * 32);
    let mut normalized_units = ListBuilder::new(BinaryBuilder::new())
        .with_field(Arc::new(Field::new("$data$", DataType::Binary, false)));

    let units_values = units_list
        .values()
        .as_any()
        .downcast_ref::<BinaryArray>()
        .ok_or_else(|| invalid("row units are not binary"))?;
    let units_offsets = units_list.value_offsets();

    for row in 0..num_rows {
        let id = ids.value(row);
        let place = places.value(row);
        if id.is_empty()
            || id.len() > MAX_KEY_BYTES
            || place.is_empty()
            || place.len() > MAX_KEY_BYTES
        {
            return Err(invalid("row has an invalid id or place"));
        }

        // Deduplicate & sort units per row (matching Row.units BTreeSet semantics) and check bounds.
        let mut row_units = BTreeSet::new();
        if !units_list.is_null(row) {
            let start = units_offsets[row] as usize;
            let end = units_offsets[row + 1] as usize;
            for u_idx in start..end {
                if !units_values.is_null(u_idx) {
                    let unit = units_values.value(u_idx);
                    if unit.is_empty() || unit.len() > MAX_KEY_BYTES {
                        return Err(invalid("row has an invalid unit"));
                    }
                    row_units.insert(unit);
                }
            }
        }
        let mut protections = BTreeSet::new();
        let mut ordinary = 0usize;
        for unit in &row_units {
            if let Some(generation) = GenerationUnit::from_unit(unit) {
                if !protections.insert(generation.protection) {
                    return Err(invalid("row attaches duplicate generation protection"));
                }
            } else {
                ordinary += 1;
            }
        }
        if protections.len() > MAX_ROW_UNITS || ordinary > MAX_ROW_UNITS {
            return Err(invalid("row exceeds admitted unit cap"));
        }
        for unit in row_units {
            normalized_units.values().append_value(unit);
        }
        normalized_units.append(true);

        let vf = valid_from.and_then(|a| (!a.is_null(row)).then(|| a.value(row)));
        let vt = valid_to.and_then(|a| (!a.is_null(row)).then(|| a.value(row)));
        let valid_time = if def.valid_time {
            let from = vf.unwrap_or(commit_time.0);
            let valid = ValidTime::new(from, vt)
                .ok_or_else(|| invalid("row valid time is empty"))?;
            Interval::new(Timestamp(valid.from), Timestamp(valid.to.unwrap_or(i64::MAX)))?
        } else if vf.is_none() && vt.is_none() {
            Interval::ALL
        } else {
            return Err(invalid("table has no valid time"));
        };

        let key = rtdb_value::place::row_key(place, id);
        let iid = iid_for_key(&key);
        storage_keys.append_value(&key);
        headers.push(EventHeader {
            iid,
            system_from: commit_time,
            valid_time,
            op: EventOp::Put,
            commit_position: 0,
            position: None,
        });
    }

    // 3. Build storage put document StructArray directly from Arrow column arrays.
    let mut doc_fields: Vec<Arc<Field>> = Vec::with_capacity(def.columns.len() + 5);
    let mut doc_columns: Vec<ArrayRef> = Vec::with_capacity(def.columns.len() + 5);

    if def.expires
        && let Some(exp_col) = expires_arr
        && exp_col.null_count() < num_rows
    {
        let utc_exp = exp_col
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .ok_or_else(|| invalid("_expires is not a timestamp"))?
            .clone()
            .with_timezone("UTC");
        doc_fields.push(Arc::new(Field::new(
            EXPIRES,
            DataType::Timestamp(ArrowTimeUnit::Microsecond, Some("UTC".into())),
            utc_exp.null_count() != 0,
        )));
        doc_columns.push(Arc::new(utc_exp));
    }

    doc_fields.push(Arc::new(Field::new(PLACE, DataType::Binary, false)));
    doc_columns.push(places_arr);

    let units_col: ArrayRef = Arc::new(normalized_units.finish());
    doc_fields.push(Arc::new(Field::new(
        UNITS,
        units_col.data_type().clone(),
        false,
    )));
    doc_columns.push(units_col);

    for declared in &def.columns {
        if declared.name == WRITTEN_COLUMN {
            continue;
        }
        match submit.declared_column_index(&declared.name) {
            None => {
                if !declared.nullable {
                    return Err(invalid("non-nullable column is missing"));
                }
            }
            Some((col_idx, _)) => {
                let col = collect_column(col_idx)?;
                if !declared.nullable && col.null_count() != 0 {
                    return Err(invalid("non-nullable column contains null"));
                }
                if col.null_count() == num_rows {
                    continue;
                }
                let normalized = normalize_storage_column(&declared.ty, col)?;
                doc_fields.push(Arc::new(Field::new(
                    &declared.name,
                    normalized.data_type().clone(),
                    normalized.null_count() != 0,
                )));
                doc_columns.push(normalized);
            }
        }
    }

    let id_col: ArrayRef = Arc::new(storage_keys.finish());
    doc_fields.push(Arc::new(Field::new(ID, DataType::Binary, false)));
    doc_columns.push(id_col);

    let basis_bytes = basis.to_bytes();
    let basis_col: ArrayRef = Arc::new(
        std::iter::repeat_n(Some(basis_bytes.as_slice()), num_rows).collect::<BinaryArray>(),
    );
    doc_fields.push(Arc::new(Field::new(
        SystemColumn::WrittenBasis.name(),
        DataType::Binary,
        false,
    )));
    doc_columns.push(basis_col);

    let documents = StructArray::try_new(Fields::from(doc_fields), doc_columns, None)
        .map_err(|_| invalid("submitted columns do not form a valid storage document struct"))?;

    let funded = owned_put_batch(Arc::new(documents), &headers, None, memory)?;
    EventBatch::new(funded.as_record_batch().clone())
}

fn column_type_compatible(submitted: &rtdb_typed::model::ColumnType, declared: &rtdb_typed::model::ColumnType) -> bool {
    use rtdb_typed::model::ColumnType;
    match (submitted, declared) {
        (ColumnType::Decimal { scale: s1, .. }, ColumnType::Decimal { scale: s2, .. }) => s1 == s2,
        (ColumnType::Binary, ColumnType::Id) | (ColumnType::Id, ColumnType::Binary) => true,
        (ColumnType::List(a), ColumnType::List(b)) => column_type_compatible(a, b),
        (ColumnType::Struct(a), ColumnType::Struct(b)) => {
            a.iter().all(|fa| {
                b.iter()
                    .find(|fb| fb.name == fa.name)
                    .is_some_and(|fb| column_type_compatible(&fa.ty, &fb.ty))
            })
        }
        _ => submitted == declared,
    }
}

fn normalize_storage_column(
    ty: &rtdb_typed::model::ColumnType,
    col: arrow_array::ArrayRef,
) -> Result<arrow_array::ArrayRef> {
    use arrow_array::{Array, Decimal128Array, TimestampMicrosecondArray};
    use rtdb_typed::model::{ColumnType, MAX_DECIMAL_PRECISION};

    let invalid = |msg: &str| {
        Anomaly::from_code(
            rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid).code(),
            msg,
        )
    };
    match ty {
        ColumnType::Decimal { precision, scale } => {
            let dec = col
                .as_any()
                .downcast_ref::<Decimal128Array>()
                .ok_or_else(|| invalid("decimal column is not Decimal128"))?;
            let limit = 10u128.pow(u32::from(*precision));
            for i in 0..dec.len() {
                if !dec.is_null(i) && dec.value(i).unsigned_abs() >= limit {
                    return Err(invalid("decimal value exceeds declared column precision"));
                }
            }
            let normalized = dec
                .clone()
                .with_precision_and_scale(MAX_DECIMAL_PRECISION, *scale as i8)
                .map_err(|_| invalid("invalid decimal scale for storage"))?;
            Ok(Arc::new(normalized))
        }
        ColumnType::Timestamp => {
            let ts = col
                .as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .ok_or_else(|| invalid("timestamp column is not TimestampMicrosecond"))?
                .clone()
                .with_timezone("UTC");
            Ok(Arc::new(ts))
        }
        _ => Ok(col),
    }
}

#[cfg(test)]
mod columnar_submit_tests {
    use arrow_array::{
        ArrayRef, BinaryArray, BooleanArray, Decimal128Array, FixedSizeListArray, Float32Array,
        Float64Array, Int64Array, ListArray, RecordBatch, StringArray, StructArray,
        TimestampMicrosecondArray,
        builder::{BinaryBuilder, ListBuilder},
    };
    use arrow_buffer::{NullBuffer, OffsetBuffer};
    use arrow_schema::{DataType, Field, Fields, Schema, TimeUnit};
    use rtdb_format::batch::{EventBatch, build_event_batch};
    use rtdb_typed::{
        model::{
            ColumnDef, ColumnType, Defined, EXPIRES, FieldType, ID, PLACE, TableDef, TableName,
            UNITS, VALID_FROM, VALID_TO, ValidTime,
        },
        submit::ColumnarSubmitBatch,
    };
    use rtdb_value::{
        coord::Cut as Basis,
        id::Iid,
        time::Interval,
        timestamp::Timestamp,
    };

    use super::*;

    #[test]
    fn columnar_submit_to_event_batch_matches_row_based_event_batch_bit_for_bit() {
        let def = TableDef {
            table: TableName::new("app", "events").unwrap(),
            columns: vec![
                ColumnDef { name: "flag".into(), ty: ColumnType::Bool, nullable: false, backfill: None },
                ColumnDef { name: "count".into(), ty: ColumnType::Int64, nullable: true, backfill: None },
                ColumnDef { name: "ratio".into(), ty: ColumnType::Float64, nullable: true, backfill: None },
                ColumnDef { name: "price".into(), ty: ColumnType::Decimal { precision: 18, scale: 2 }, nullable: true, backfill: None },
                ColumnDef { name: "label".into(), ty: ColumnType::Utf8, nullable: true, backfill: None },
                ColumnDef { name: "raw".into(), ty: ColumnType::Binary, nullable: true, backfill: None },
                ColumnDef { name: "ref_id".into(), ty: ColumnType::Id, nullable: true, backfill: None },
                ColumnDef { name: "seen".into(), ty: ColumnType::Timestamp, nullable: true, backfill: None },
                ColumnDef { name: "embed".into(), ty: ColumnType::Vector { dims: 2 }, nullable: true, backfill: None },
                ColumnDef { name: "loc".into(), ty: ColumnType::Point, nullable: true, backfill: None },
                ColumnDef { name: "tags".into(), ty: ColumnType::List(Box::new(ColumnType::Utf8)), nullable: true, backfill: None },
                ColumnDef {
                    name: "meta".into(),
                    ty: ColumnType::Struct(vec![
                        FieldType { name: "k".into(), ty: ColumnType::Utf8, nullable: true },
                        FieldType { name: "v".into(), ty: ColumnType::Int64, nullable: true },
                    ]),
                    nullable: true,
                    backfill: None,
                },
            ],
            indexes: Vec::new(),
            valid_time: true,
            expires: true,
            place_by: None,
            domain: None,
        };
        let defined = Defined::fresh(def.clone());

        let utc = Some(Arc::from("UTC"));
        let ts_type = DataType::Timestamp(TimeUnit::Microsecond, utc.clone());
        let point_fields = Fields::from(vec![
            Field::new("lon", DataType::Float64, false),
            Field::new("lat", DataType::Float64, false),
        ]);
        let meta_fields = Fields::from(vec![
            Field::new("k", DataType::Utf8, true),
            Field::new("v", DataType::Int64, true),
        ]);
        let schema = Arc::new(Schema::new(vec![
            Field::new(ID, DataType::Binary, false),
            Field::new(PLACE, DataType::Binary, false),
            Field::new(UNITS, DataType::List(Arc::new(Field::new("item", DataType::Binary, false))), false),
            Field::new(VALID_FROM, ts_type.clone(), true),
            Field::new(VALID_TO, ts_type.clone(), true),
            Field::new(EXPIRES, ts_type.clone(), true),
            Field::new("flag", DataType::Boolean, false),
            Field::new("count", DataType::Int64, true),
            Field::new("ratio", DataType::Float64, true),
            Field::new("price", DataType::Decimal128(18, 2), true),
            Field::new("label", DataType::Utf8, true),
            Field::new("raw", DataType::Binary, true),
            Field::new("ref_id", DataType::Binary, true)
                .with_metadata([("rtdb.typed".to_owned(), "id".to_owned())].into()),
            Field::new("seen", ts_type.clone(), true),
            Field::new("embed", DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, false)), 2), true),
            Field::new("loc", DataType::Struct(point_fields.clone()), true)
                .with_metadata([("rtdb.typed".to_owned(), "point".to_owned())].into()),
            Field::new("tags", DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))), true),
            Field::new("meta", DataType::Struct(meta_fields.clone()), true),
        ]));

        let mut units_builder = ListBuilder::new(BinaryBuilder::new())
            .with_field(Arc::new(Field::new("item", DataType::Binary, false)));
        // Include duplicate units to verify deduplication equivalence with Row.units BTreeSet.
        units_builder.values().append_value(b"unit-b-00");
        units_builder.values().append_value(b"unit-a-00");
        units_builder.values().append_value(b"unit-a-00");
        units_builder.append(true);
        units_builder.append(true);

        let vec_items = Arc::new(Float32Array::from(vec![0.25f32, 0.75, 0.0, 0.0]));
        let embed = FixedSizeListArray::try_new(
            Arc::new(Field::new("item", DataType::Float32, false)),
            2,
            vec_items,
            Some(NullBuffer::from(vec![true, false])),
        )
        .unwrap();
        let loc = StructArray::try_new(
            point_fields,
            vec![
                Arc::new(Float64Array::from(vec![2.35, 0.0])) as ArrayRef,
                Arc::new(Float64Array::from(vec![48.85, 0.0])) as ArrayRef,
            ],
            Some(NullBuffer::from(vec![true, false])),
        )
        .unwrap();
        let tags = ListArray::try_new(
            Arc::new(Field::new("item", DataType::Utf8, true)),
            OffsetBuffer::from_lengths([2usize, 0]),
            Arc::new(StringArray::from(vec![Some("alpha"), Some("beta")])),
            Some(NullBuffer::from(vec![true, false])),
        )
        .unwrap();
        let meta = StructArray::try_new(
            meta_fields,
            vec![
                Arc::new(StringArray::from(vec![Some("env"), None])) as ArrayRef,
                Arc::new(Int64Array::from(vec![Some(9), None])) as ArrayRef,
            ],
            Some(NullBuffer::from(vec![true, false])),
        )
        .unwrap();

        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(BinaryArray::from_iter_values([b"id-1".as_slice(), b"id-2".as_slice()])),
                Arc::new(BinaryArray::from_iter_values([b"place-1".as_slice(), b"place-2".as_slice()])),
                Arc::new(units_builder.finish()),
                Arc::new(TimestampMicrosecondArray::from(vec![Some(100), None]).with_timezone("UTC")),
                Arc::new(TimestampMicrosecondArray::from(vec![Some(500), None]).with_timezone("UTC")),
                Arc::new(TimestampMicrosecondArray::from(vec![Some(900), None]).with_timezone("UTC")),
                Arc::new(BooleanArray::from(vec![true, false])),
                Arc::new(Int64Array::from(vec![Some(42), None])),
                Arc::new(Float64Array::from(vec![Some(3.5), None])),
                Arc::new(Decimal128Array::from(vec![Some(12345), None]).with_precision_and_scale(18, 2).unwrap()),
                Arc::new(StringArray::from(vec![Some("hello"), None])),
                Arc::new(BinaryArray::from_iter([Some(b"\x01\x02".as_slice()), None])),
                Arc::new(BinaryArray::from_iter([Some(b"ref-99".as_slice()), None])),
                Arc::new(TimestampMicrosecondArray::from(vec![Some(123456), None]).with_timezone("UTC")),
                Arc::new(embed),
                Arc::new(loc),
                Arc::new(tags),
                Arc::new(meta),
            ],
        )
        .unwrap();

        let columnar = ColumnarSubmitBatch::from_batches(&schema, vec![batch]).unwrap();
        let commit_time = Timestamp(200);
        let basis = Basis::new([7; 16], 11);
        let memory = Arc::new(MemoryBudget::new(64 * 1024 * 1024));
        let iid_fn = |key: &[u8]| {
            let mut bytes = [0u8; 16];
            let n = key.len().min(16);
            bytes[..n].copy_from_slice(&key[..n]);
            Iid(bytes)
        };

        // Build EventBatch directly via zero-BTreeMap columnar path.
        let columnar_eb = columnar_submit_to_event_batch(
            &columnar,
            &def,
            commit_time,
            basis,
            iid_fn,
            &memory,
        )
        .unwrap();

        // Build equivalent EventBatch via row-based SubmitRow -> Row -> cells::cells path.
        let mut row_events = Vec::new();
        let mut put_fields = rtdb_value::ordered::StructFields::new();
        for i in 0..columnar.len() {
            let (mut row, valid_from) = columnar.row_image(i).unwrap();
            assert_eq!(columnar.row_charged_bytes(i).unwrap(), row.charged_bytes());
            row.valid = ValidTime::new(valid_from.unwrap_or(commit_time.0), row.valid.to).unwrap();
            let key = rtdb_value::place::row_key(&row.place, &row.id);
            let mut stored_cells = rtdb_tx::typed::cells::cells(&row).unwrap();
            stored_cells.insert(ID.to_owned(), rtdb_value::value::Value::Binary(key.clone()));
            stored_cells.insert(
                rtdb_format::SystemColumn::WrittenBasis.name().to_owned(),
                rtdb_value::value::Value::Binary(basis.to_bytes().to_vec()),
            );
            let doc_types = stored_cells
                .iter()
                .map(|(k, v)| (k.clone(), v.logical_type()))
                .collect();
            put_fields = rtdb_format::relation_types::merge_column_types(&put_fields, &doc_types);
            let valid_time = Interval::new(
                Timestamp(row.valid.from),
                Timestamp(row.valid.to.unwrap_or(i64::MAX)),
            )
            .unwrap();
            row_events.push(rtdb_format::event::StoredEvent {
                admission: None,
                position: None,
                origin: None,
                entity_key: None,
                iid: iid_fn(&key),
                system_from: commit_time,
                commit_position: 0,
                valid_time,
                operation: rtdb_format::event::StoredOperation::Put(stored_cells),
                recency: None,
            });
        }
        let row_eb = EventBatch::new(build_event_batch(&row_events, Some(put_fields), None).unwrap()).unwrap();

        assert_eq!(columnar_eb.len(), row_eb.len());
        for i in 0..columnar_eb.len() {
            let col_ev = columnar_eb.borrow_event(i).unwrap();
            let row_ev = row_eb.borrow_event(i).unwrap();
            assert_eq!(col_ev.header(), row_ev.header());
            let key = rtdb_tx::typed::cells::event_binary(&col_ev, ID).unwrap();
            assert_eq!(key, rtdb_tx::typed::cells::event_binary(&row_ev, ID).unwrap());
            assert_eq!(
                rtdb_tx::typed::cells::event_written_basis(&col_ev),
                rtdb_tx::typed::cells::event_written_basis(&row_ev),
            );
            let decoded_col = rtdb_tx::typed::cells::event_row(&defined, &col_ev, key).unwrap();
            let decoded_row = rtdb_tx::typed::cells::event_row(&defined, &row_ev, key).unwrap();
            assert_eq!(decoded_col, decoded_row);
        }
    }

    #[tokio::test]
    async fn database_instant_series_dispatch_round_trips_1000_point_batch_retraction_with_mvcc_and_durability() {
        use std::collections::BTreeMap;
        use rtdb_fold_persisted::{
            BaseHead, HeadExtension,
            history::DbHead,
            persisted::{
                ZoneMapPruningStats,
                timeseries_store::{InstantSeriesCatalog, InstantSeriesKey, InstantSeriesManifest},
            },
        };
        use rtdb_format::timeseries::{TimeSeriesBlock, TimeSeriesColumn, TimeSeriesValue};
        use rtdb_typed::{filter::ValidSelect, model::ValidTime};
        use rtdb_unit_store::cache::BufferPool;
        use rtdb_value::labels::LabelScope;

        let storage = DatabaseFiles::from(Arc::new(BufferPool::new(
            rtdb_unit_store::memory::writer(),
            16 << 20,
            rtdb_effects::system::monotonic(),
        )));
        let memory = MemoryBudget::new(32 << 20);
        let catalog = InstantSeriesCatalog::new();
        let table = TableRef::new("metrics", "telemetry_instant");
        let key = InstantSeriesKey::new(table.clone(), b"eu-west".to_vec(), b"node-7".to_vec());

        let mut delta_log = Vec::new();
        let mut reference = BTreeMap::<i64, i64>::new();
        let block_salts: [[u8; 32]; 4] = [[0x11; 32], [0x22; 32], [0x33; 32], [0x44; 32]];
        for b in 0..4usize {
            let mut ts = Vec::with_capacity(1_000);
            let mut vals = Vec::with_capacity(1_000);
            for i in 0..1_000usize {
                let idx = b * 1_000 + i;
                let t = 1_800_000_000_000_000i64 + (idx as i64) * 500;
                let v = (idx as i64) * 7 + 13;
                ts.push(t);
                vals.push(v);
                reference.insert(t, v);
            }
            let block = TimeSeriesBlock::from_i64(ts, vals).unwrap();
            let label = format!("tier-{b}");
            let receipt = catalog
                .write_block_with_salt(
                    storage.engine_files(),
                    key.clone(),
                    &block,
                    Version((b + 1) as u64),
                    &block_salts[b],
                    &[label.as_bytes()],
                    &[],
                )
                .await
                .unwrap();
            delta_log.push(receipt.delta);
        }

        // Companion multi-column RTDBTS02 measurement bundle written at Version(5).
        let aux_key = InstantSeriesKey::new(table.clone(), b"eu-west".to_vec(), b"node-8".to_vec());
        let aux_block = TimeSeriesBlock::from_columns(
            vec![100, 200, 300],
            vec![
                ("temp".to_owned(), TimeSeriesColumn::Float64(vec![20.5, 21.5, 22.5])),
                ("load".to_owned(), TimeSeriesColumn::Int64(vec![11, 22, 33])),
            ],
        )
        .unwrap();
        let aux_receipt = catalog
            .write_block(storage.engine_files(), aux_key.clone(), &aux_block, Version(5), &[b"aux"], &[])
            .await
            .unwrap();
        delta_log.push(aux_receipt.delta);
        assert_eq!(
            catalog
                .point_at(
                    storage.engine_files(),
                    &memory,
                    &aux_key,
                    100,
                    Version(4),
                    &rtdb_format::zone_map::ZoneMapQuery::unrestricted(),
                    None,
                )
                .await
                .unwrap(),
            None,
            "block created at Version(5) is invisible at cut Version(4)"
        );
        assert_eq!(
            catalog
                .point_at(
                    storage.engine_files(),
                    &memory,
                    &aux_key,
                    100,
                    Version(5),
                    &rtdb_format::zone_map::ZoneMapQuery::unrestricted(),
                    None,
                )
                .await
                .unwrap(),
            Some(TimeSeriesValue::Float64(20.5))
        );

        let all_ts: Vec<i64> = reference.keys().copied().collect();

        // Scoped read constructs ZoneMapQuery via AdapterRows::instant_series_zone_map_query and skips 3/4 blocks.
        let scope_t1 = ReaderScope::scoped(LabelScope {
            read: BTreeSet::from([b"tier-1".to_vec()]),
            write: BTreeSet::new(),
        });
        let zm_q = crate::feeds::AdapterRows::instant_series_zone_map_query(
            &scope_t1,
            ValidSelect::All,
            Vec::new(),
        );
        let mut stats = ZoneMapPruningStats::default();
        let t1_rows = catalog
            .range_scan(storage.engine_files(), &memory, &key, all_ts[0], *all_ts.last().unwrap(), Version(5), &zm_q, Some(&mut stats))
            .await
            .unwrap();
        assert_eq!(t1_rows.len(), 1_000);
        assert_eq!(stats.pages_skipped_label, 3);
        assert_eq!(stats.pages_decoded, 1);

        // Valid-time window query prunes non-overlapping blocks.
        let valid_win = ValidSelect::Overlaps(ValidTime::new(all_ts[2_100], Some(all_ts[2_250])).unwrap());
        let win_q = crate::feeds::AdapterRows::instant_series_zone_map_query(
            &ReaderScope::Unrestricted,
            valid_win,
            Vec::new(),
        );
        let mut win_stats = ZoneMapPruningStats::default();
        let win_batches = catalog
            .range_scan_record_batches(
                storage.engine_files(),
                &memory,
                &key,
                all_ts[0],
                *all_ts.last().unwrap(),
                Version(5),
                "reading",
                &win_q,
                Some(&mut win_stats),
            )
            .await
            .unwrap();
        assert_eq!(win_batches.iter().map(|b| b.num_rows()).sum::<usize>(), 150);
        assert_eq!(win_stats.pages_skipped_valid_time, 3);
        assert_eq!(win_stats.pages_decoded, 1);

        // 1,000-point batch retraction at Version(8) via Roaring cut-stamped deltas.
        let pre_retract_ref = reference.clone();
        let retract_ts: Vec<i64> = (0..1_000).map(|i| all_ts[i * 4 + 1]).collect();
        let retract_receipt = catalog
            .retract_batch(storage.engine_files(), &memory, &key, &retract_ts, Version(8))
            .await
            .unwrap();
        assert_eq!(retract_receipt.retracted_rows, 1_000);
        delta_log.extend(retract_receipt.deltas);
        for t in &retract_ts {
            reference.remove(t);
        }

        // MVCC snapshot isolation: cut = Version(5) sees all 4,000 rows; cut = Version(8) sees 3,000 rows.
        assert_eq!(catalog.series_stats_at(&key, Version(5)).unwrap().live_rows, 4_000);
        assert_eq!(catalog.series_stats_at(&key, Version(8)).unwrap().live_rows, 3_000);

        // Durable persistence through DbHead checkpoint + open preserves exact MVCC state!
        let mut head = DbHead::genesis([0x42; 16]);
        for delta in &delta_log {
            head = head.apply_instant_series_delta(delta).unwrap();
        }
        let inventory = BaseHead.inventory().unwrap();
        let checkpoint = BaseHead.checkpoint(&head, &inventory).unwrap();
        let recovered_head = BaseHead.open(&checkpoint, &inventory, Version(8)).unwrap();
        assert_eq!(recovered_head.instant_series(), &catalog.snapshot_manifest());
        let reloaded = InstantSeriesCatalog::from_manifest(recovered_head.instant_series().clone());
        assert_eq!(InstantSeriesManifest::replay(&delta_log).unwrap(), reloaded.snapshot_manifest());

        let all_q = crate::feeds::AdapterRows::instant_series_zone_map_query(
            &ReaderScope::Unrestricted,
            ValidSelect::All,
            Vec::new(),
        );
        // Historical read on the reloaded catalog at Version(5) still sees pre-retraction points.
        let got_v5 = reloaded
            .range_scan(storage.engine_files(), &memory, &key, all_ts[0], *all_ts.last().unwrap(), Version(5), &all_q, None)
            .await
            .unwrap();
        assert_eq!(got_v5.len(), pre_retract_ref.len());

        // Current read on the reloaded catalog at Version(8) matches post-retraction BTreeMap identically.
        let got_v8: Vec<(i64, i64)> = reloaded
            .range_scan(storage.engine_files(), &memory, &key, all_ts[0], *all_ts.last().unwrap(), Version(8), &all_q, None)
            .await
            .unwrap()
            .into_iter()
            .map(|(t, v)| match v {
                Some(TimeSeriesValue::Int64(x)) => (t, x),
                other => panic!("unexpected value {other:?}"),
            })
            .collect();
        let expected: Vec<(i64, i64)> = reference.into_iter().collect();
        assert_eq!(got_v8, expected);

        // Projected multi-column bundle scan on the reloaded catalog.
        let bundle_batches = reloaded
            .range_scan_bundle_batches(storage.engine_files(), &memory, &aux_key, 100, 300, Version(8), Some(&["load"]), &all_q, None)
            .await
            .unwrap();
        assert_eq!(bundle_batches.len(), 1);
        assert_eq!(bundle_batches[0].num_columns(), 2);
        assert_eq!(bundle_batches[0].schema().field(1).name(), "load");
        assert_eq!(bundle_batches[0].num_rows(), 3);
    }
}

fn analytical_read_only_refusal() -> Anomaly {
    Anomaly::from_code(
        crate::errors::FOLLOWER_SOURCE,
        "Stateless analytical reader holds no writer tenure and refuses writes",
    )
}

#[cfg(test)]
mod analytical_role_tests {
    use super::*;

    #[test]
    fn stateless_analytical_serving_role_refuses_writes() {
        assert_eq!(ServingRole::default(), ServingRole::ReadWrite);
        let err = analytical_read_only_refusal();
        assert_eq!(err.code, crate::errors::FOLLOWER_SOURCE);
    }
}
