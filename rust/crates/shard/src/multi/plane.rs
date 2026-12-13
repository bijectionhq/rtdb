//! The shard runtime as the writer's [`Plane`] (SHARD-v2 §2): what the pipeline of a seated writer asks of it, and the
//! handle through which a caller reaches the runtime of a database.

use std::{collections::{BTreeMap, BTreeSet}, num::NonZeroU32, sync::Arc};

use async_trait::async_trait;
use logkeeper_contract::Lsn;
use rtdb_fold_core::erasure::{LedgerMark, LineageErasures};
use rtdb_fold_persisted::{catalog::Admission, head::HeadState};
use rtdb_fold_persisted::sections::HistoryFloorRaised;
use rtdb_format::log_record::shard::{PlaceRange, ShardId};
use rtdb_shard_proof::record::{PlacedRecord as Record, LossRefutation, ShardRecord};
use rtdb_log::{no_writer, restorable_floor::RestorableFloor};
use rtdb_tx::{
    floor::{FloorClamp, FloorHolder, FloorRaise},
    request::FamilyResolution,
    transact::{GuardedWrite, Receipt, TransactState, read_until},
    typed::routers::RouterCommit,
};
use rtdb_index::{generation::RouterRetirement, kept_total::KeptTotalIdentity};
use rtdb_value::{coord::{DatabaseId, Version}, error::{Anomaly, Result}, timestamp::Timestamp};
use tokio::sync::{Notify, mpsc, oneshot};
use uuid::Uuid;

use rtdb_writer::{
    DatabaseOpener, WriterCore, WriterHandle,
    plane::{CursorCover, CursorPinOrder, HoldBound, Plane, PlaneAnswer, PlaneRequest},
    reclaim::{ShardEvidence, WriterReclaim},
    turns::TurnAuthority,
    writer::{Origin, Reply, SealJob},
};
use crate::{
    DeadlineSink, Handoff, LogShardDatabases, MarkVector, Marks, SeatCandidates, SeatIntents, SeatedFactory,
    SectionSource, ShardReads, ShardRequest, ShardServing, Sharded,
    ShardReply,
    HomeTurns,
    multi::own::own_db::OwnDbCore, owner::actor::runtime::RuntimeCore, multi::remote::seated::SeatedCore, multi::sharded::ShardedCore, multi::remote::stream_merge::MergeCore,
};

/// The shard runtime of a node: what a database's writer starts when it runs more than one shard (SHARD-v2 R4).
/// The node seats one with every database it opens, N = 1 included, where it starts nothing.
#[derive(Clone, Default)]
pub struct ShardPlane {
    /// The node this runtime runs on, which the seat of a shard it runs in this process is recorded under. `None`, which
    /// tests and a process of no pool use, runs every shard in this process.
    pub node: Option<String>,
    /// The node's shard peer front, opened for a database as it wakes with a shard seated on another node.
    pub serving: Option<Arc<dyn ShardServing>>,
    /// The node's private seat journal: a split that seats a shard on another node appends its intent here before the `Place`.
    pub seat_intents: Option<Arc<dyn SeatIntents>>,
    /// The pool's live data-plane nodes, which home's failover timer chooses a successor from.
    pub seat_candidates: Option<Arc<dyn SeatCandidates>>,
}

/// A request of the runtime's handle, carried to the writer's task.
pub(crate) enum Request {
    ShardReads,
    WitnessOwnerCounters,
    FollowerShardHeads(Arc<()>),
    CertificateLogs,
    Start(NonZeroU32),
    Placement(PlaneRequest),
    /// Runs the scoped-erase job a due names on its owner's writer (SHARD-v2 §5.1 R56).
    ScopeJob { due: rtdb_writer::due::PlacedScopeJobDue, jobs: crate::ScopeJobs },
    CloseHoldFences,
    /// Declares owners lost while home survives and restores the database in place to their cut (SHARD-v2 R60 §2, S4).
    DeclareOwnersLost(Vec<crate::OwnerLoss>),
    /// Rewinds the database of shards in place to an exact version of home's line (SHARD-v2 R60 §4).
    RestoreToVersion(Version, [u8; 32], Option<u64>),
}

/// The answer to a [`Request`].
pub(crate) enum Answer {
    ShardReads(Option<ShardReads>),
    OwnerCountersWitnessed,
    FollowerShardHeads((Vec<(ShardId, HeadState, Version)>, Marks)),
    CertificateLogs(Arc<dyn crate::CertificateFrames>),
    Started,
    Placement(PlaneAnswer),
    ScopeJob(crate::JobsReport),
    HoldFencesStanding(bool),
    OwnersLost(OwnerLossBatch),
    RestoredToVersion(crate::RestoredShards),
}

/// Keeper's outcome for one physical owner in a batch.
#[derive(Debug)]
pub enum OwnerLossOutcome {
    Declared { successor: uuid::Uuid },
    Refuted { cause: LossRefutation, error: Anomaly },
    Unreachable(Anomaly),
}

/// Per-owner loss evidence is returned even if the in-place restore still needs a retry.
#[derive(Debug)]
pub struct OwnerLossBatch {
    pub owners: BTreeMap<ShardId, OwnerLossOutcome>,
    pub restoration: Result<Option<crate::RestoredShards>>,
}

impl OwnerLossBatch {
    /// Projects an exact single-owner request, including the successor the caller named.
    pub fn into_owner_restore(mut self, shard: ShardId, requested_successor: uuid::Uuid) -> Result<crate::RestoredShards> {
        match self.owners.remove(&shard) {
            Some(OwnerLossOutcome::Declared { successor }) if successor == requested_successor => self.into_restore(),
            Some(OwnerLossOutcome::Declared { .. }) => Err(Anomaly::from_code(rtdb_log::errors::DATABASE_ENDED,
                "The owner's database has ended with a different loss successor").with_context("shard", shard.0.into())),
            Some(OwnerLossOutcome::Refuted { error, .. } | OwnerLossOutcome::Unreachable(error)) => Err(error),
            None => Err(Anomaly::from_code(crate::errors::TOPOLOGY_INVALID,
                "The loss receipt has no outcome for the requested owner").with_context("shard", shard.0.into())),
        }
    }

    pub fn into_restore(self) -> Result<crate::RestoredShards> {
        if let Some(restored) = self.restoration? {
            return Ok(restored);
        }
        Err(self.owners.into_values().find_map(|outcome| match outcome {
            OwnerLossOutcome::Refuted { error, .. } | OwnerLossOutcome::Unreachable(error) => Some(error),
            OwnerLossOutcome::Declared { .. } => None,
        }).unwrap_or_else(|| Anomaly::from_code(crate::errors::TOPOLOGY_INVALID, "No owner is declared lost")))
    }
}

pub(crate) fn no_runtime() -> Anomaly {
    Anomaly::from_code(rtdb_writer::errors::SHARD_UNSUPPORTED, "The database runs one shard: no shard runtime is running")
}

#[cfg(test)]
impl ShardPlane {
    /// Builds the Home fixture used by tests that order a Prepare directly.
    pub(crate) async fn start_fixture(&self, core: &mut WriterCore, capacity: NonZeroU32) -> Result<()> {
        if core.sharded().is_none() {
            core.set_shards(capacity);
            core.start_shards(self).await?;
        }
        Ok(())
    }
}

#[async_trait]
impl Plane for ShardPlane {
    fn frame_agreement(&self, head: &rtdb_fold_persisted::history::DbHead) -> Option<&'static dyn rtdb_writer::record_protection::FrameAgreement> {
        use rtdb_writer::runtime::RuntimeCodecs as _;
        head.placed().then(|| super::ShardRuntimeCodecs.agreement())
    }

    fn placed_from(&self, head: &rtdb_fold_persisted::history::DbHead) -> Option<Version> {
        use rtdb_writer::runtime::RuntimeCodecs as _;
        super::ShardRuntimeCodecs.placed_from(head)
    }

    fn continuing_appender(&self, head: &rtdb_fold_persisted::history::DbHead) -> Option<&'static dyn rtdb_writer::plane::ContinuingAppender> {
        use rtdb_writer::runtime::RuntimeCodecs as _;
        if head.placed() { super::ShardRuntimeCodecs.appender(head) } else { None }
    }

    fn placed_replay(&self) -> Option<&'static dyn rtdb_tx::replay::PlacedReplay> {
        use rtdb_writer::runtime::RuntimeCodecs as _;
        Some(super::ShardRuntimeCodecs.replay())
    }

    async fn continue_replay(
        &self, log: &rtdb_log::segment_log::SegmentLog, catalogs: &rtdb_fold_persisted::catalog::roots::Catalogs, retention: std::time::Duration,
        at: logkeeper_contract::Lsn, through: logkeeper_contract::Lsn, kind: rtdb_log::segment_log::ExtensionKind, resume: rtdb_tx::replay::Committed,
    ) -> std::result::Result<rtdb_tx::replay::Committed, rtdb_tx::replay::ReplayError> {
        use rtdb_writer::runtime::RuntimeCodecs as _;
        super::ShardRuntimeCodecs.resume(log, catalogs, retention, at, through, kind, resume).await
    }

    async fn scan_first_open(
        &self, core: &WriterCore, log: &rtdb_log::DatabaseLog, home: Option<&rtdb_log::segment_log::SegmentLog>,
        checkpoint: &rtdb_tx::replay::Committed, end: logkeeper_contract::Lsn,
    ) -> Result<()> {
        core.scan_xact_open(log, home, checkpoint, end).await
    }

    async fn checked_read_floor(&self, core: &WriterCore, log: &rtdb_log::DatabaseLog) -> Result<Option<Version>> {
        core.checked_read_floor(log).await
    }

    async fn start(&self, core: &mut WriterCore, shards: NonZeroU32) -> Result<()> {
        let capacity = match core.sharded() {
            Some(running) => running.placement().capacity(),
            None => core.state().transactions.head().meta.shard_placement().capacity(),
        };
        let Some(capacity) = capacity else {
            core.request_shard_capacity(shards);
            return Ok(());
        };
        if shards > capacity {
            return Err(Anomaly::from_code(crate::errors::RUNTIME_RUNNING, "Home's Prepare recorded fewer shards than asked"));
        }
        if core.sharded().is_some() {
            return Ok(());
        }
        core.set_shards(capacity);
        core.start_shards(self).await
    }

    fn home_head(&self, core: &WriterCore) -> Option<HeadState> { core.sharded().and_then(|sharded| sharded.home_head()) }

    fn home_epoch(&self, core: &WriterCore) -> Option<u64> { core.sharded().map(|sharded| sharded.home().home_epoch().0) }

    async fn drain_fence_lineage(
        &self, core: &mut WriterCore, namespace: rtdb_typed::fence::FenceNamespace, rebuild: Uuid,
    ) -> Result<Lsn> {
        core.sharded().ok_or_else(no_runtime)?.home().drain_fence_lineage(namespace, rebuild).await
    }

    async fn resume_fence_lineage(
        &self, core: &mut WriterCore, namespace: rtdb_typed::fence::FenceNamespace, rebuild: Uuid,
    ) -> Result<()> {
        core.sharded().ok_or_else(no_runtime)?.home().resume_fence_lineage(namespace, rebuild)
    }

    async fn ingest_principal_revocations(
        &self, core: &mut WriterCore, observed: &rtdb_value::principal_revocation::PrincipalRevocations,
    ) -> Result<()> {
        let placed = core.sharded_or_refuse()?;
        placed.rest().await?;
        let head = placed.home_head().ok_or_else(no_runtime)?;
        if let Some(edit) = head.meta.principal_revocations().delta(observed)? {
            let sections = rtdb_tx::transact::trust_only_entry(&edit)?;
            placed.home().begin_global_after_slot(sections).await?.commit().await?;
            placed.rest().await?;
        }
        Ok(())
    }

    fn pinned_floor_time(&self, core: &WriterCore) -> Option<Timestamp> {
        core.sharded().and_then(|sharded| sharded.pinned_floor_time(ShardId::HOME))
    }

    fn erasures(&self, core: &WriterCore, erased: Arc<LineageErasures>, mark: Option<LedgerMark>) {
        if let Some(sharded) = core.sharded() { sharded.erasures(erased, mark); }
    }

    fn tick(&self, core: &mut WriterCore) -> Arc<Notify> {
        match core.plane_state_mut().and_then(|state| state.downcast_mut::<Sharded>()) {
            Some(sharded) => {
                sharded.resume();
                sharded.flush_due()
            }
            None => Arc::new(Notify::new()),
        }
    }

    async fn write(&self, core: &mut WriterCore, seal_jobs: &mpsc::UnboundedSender<SealJob>, request: GuardedWrite, origin: Origin) {
        shard_write(core, seal_jobs, request, origin).await
    }

    /// Orders a reaction edit across its custody owners (SHARD-v2 R73): admitted as the single-shard writer admits it, then
    /// routed as any write, where the shard writer decides it alone and runs it as one `Xact` over every custody owner
    /// ([`crate::owner::writer`]'s `cross_participants`). Each owner's append projects its own share: the coordinator's guards the
    /// cursor and refuses a stale one before the `Xact` commits, and each participant's copy covers its own custody slots,
    /// so a logical cursor spanning owners advances all of them at the one version, or none.
    async fn write_reaction(&self, core: &mut WriterCore, seal_jobs: &mpsc::UnboundedSender<SealJob>, request: GuardedWrite, origin: Origin) {
        if core.options().row_deadline_store.is_none() {
            return origin.refuse(Anomaly::from_code(rtdb_writer::errors::ROW_DEADLINE_TIMER, "Reaction edits require a durable deadline index"));
        }
        if request.read_scope() != Some(&rtdb_value::labels::ReaderScope::Unrestricted) {
            return origin.refuse(Anomaly::from_code(
                rtdb_value::error::Kind::Forbidden(rtdb_value::error::ForbiddenKind::PermissionDenied).code(),
                "Reaction edits require unrestricted database read authority"));
        }
        shard_write(core, seal_jobs, request, origin).await
    }

    async fn seal(&self, core: &mut WriterCore, receipt: Receipt) -> Result<(Receipt, Option<rtdb_log::sealed_frame::SealedFrame>)> {
        core.shard_seal(receipt).await
    }

    async fn flush(&self, core: &mut WriterCore) -> Result<Option<Lsn>> { core.shard_flush().await }

    async fn enforce_flush(&self, core: &mut WriterCore) -> Result<()> { core.shard_enforce_flush().await }

    async fn merge_for_park(&self, core: &mut WriterCore) -> Result<()> { core.merge_shards_for_park().await }

    async fn edit_census(&self, core: &mut WriterCore, declaration: rtdb_format::census::CensusRegister) -> Result<()> {
        core.edit_sharded_census(declaration).await
    }

    async fn resolve_family(&self, core: &mut WriterCore, resolution: &FamilyResolution) -> Result<Receipt> {
        core.resolve_sharded_family(resolution).await
    }

    async fn lineage_mask(
        &self, core: &mut WriterCore, erases: Vec<([u8; 16], u64)>, masks: &LineageErasures,
        subjects: rtdb_fold_persisted::history::MaskedTextSubjects,
    ) -> Result<()> {
        let erases = erases.into_iter().map(|(database, version)| (DatabaseId(database), Version(version))).collect();
        core.apply_sharded_lineage_mask(erases, masks, subjects).await
    }

    async fn raise_floor(&self, core: &mut WriterCore, requested: u64) -> Result<FloorRaise> { raise_floor_sharded(core, Version(requested)).await }

    async fn collection_evidence(&self, core: &WriterCore, reclaim: &dyn WriterReclaim) -> Vec<ShardEvidence> {
        match core.sharded() {
            Some(sharded) => {
                // Home's newest checkpoint, which a merged giver's disposal waits on (SHARD-v2 R60 P1 §4 P2′); unknown keeps every giver.
                let checkpoint = rtdb_fold_persisted::durable_roots::newest_checkpointed_frontier(core.unit_store().as_ref(), core.options().database)
                    .await.unwrap_or_else(|error| {
                        tracing::warn!(code = %error.code.name, "Home's newest checkpoint was not read; merged givers are kept this pass");
                        None
                    });
                sharded.collect_own_databases(core.options().database, checkpoint, reclaim).await;
                sharded.collection_evidence().await
            }
            None => Vec::new(),
        }
    }

    async fn dispose_lost_owners(&self, core: &WriterCore, reclaim: &dyn WriterReclaim) {
        if let Err(error) = crate::multi::loss::home_loss::disposal::dispose_lost_owners(core, reclaim).await {
            tracing::warn!(code = %error.code.name, database = %core.options().database, "Could not drive a lost home's retired owners to disposal");
        }
    }

    async fn ledger_erase(&self, core: &mut WriterCore, receipt: Receipt) -> Result<Receipt> {
        core.ledger_sharded_erase(receipt).await
    }

    async fn calibrate_routers(&self, core: &mut WriterCore) -> Result<usize> {
        core.sharded_or_refuse()?.calibrate_routers(&|| false).await
    }

    async fn retire_routers(
        &self, core: &mut WriterCore, erased_at: Version, issuer: Uuid, members: &BTreeSet<Uuid>, models: &BTreeSet<rtdb_value::id::Iid>,
    ) -> Result<BTreeSet<RouterRetirement>> {
        core.sharded_or_refuse()?.retire_routers(erased_at, issuer, members, models).await
    }

    async fn confirm_kept_totals(
        &self, core: &mut WriterCore, erased_at: Version, issuer: Uuid, members: &BTreeSet<Uuid>, carried: &BTreeSet<KeptTotalIdentity>,
    ) -> Result<BTreeSet<KeptTotalIdentity>> {
        core.sharded_or_refuse()?.confirm_kept_totals(erased_at, issuer, members, carried).await
    }

    async fn fence_owners(
        &self, core: &mut WriterCore, erased_at: Version, issuer: Uuid, members: &BTreeSet<Uuid>,
    ) -> Result<BTreeSet<rtdb_fold_persisted::ledger::erase_ledger::OwnerFence>> {
        core.sharded_or_refuse()?.fence_owners(erased_at, issuer, members).await
    }

    async fn log_purges(
        &self, core: &mut WriterCore, erased_at: Version, issuer: Uuid, units: &BTreeSet<[u8; 32]>,
        owed: &std::collections::BTreeMap<Uuid, BTreeSet<[u8; 16]>>,
    ) -> Result<BTreeSet<rtdb_fold_persisted::ledger::erase_ledger::PurgeMark>> {
        core.sharded_or_refuse()?.log_purges(erased_at, issuer, units, owed).await
    }

    async fn commit_router(&self, core: &mut WriterCore, planned: LedgerMark, request: RouterCommit) -> Result<Receipt> {
        core.sharded_or_refuse()?.commit_router(planned, request).await
    }

    async fn tx_status_at(
        &self, core: &mut WriterCore, key: &[u8], namespace: Option<[u8; 32]>, anchor: rtdb_value::id::Place, wanted: rtdb_tx::transact::ReceiptMatch,
    ) -> Result<Option<Receipt>> {
        let owner = core.sharded().map(|sharded| sharded.reads())
            .map(|reads| (reads.placement.owner(anchor.anchor_cell()).shard, reads))
            .filter(|(shard, _)| *shard != ShardId::HOME);
        let Some((shard, reads)) = owner else { return Ok(None) };
        let first = BTreeSet::from([TransactState::anchored_receipt_read_key(key, namespace, anchor)]);
        let not_serving = || Anomaly::from_code(rtdb_writer::errors::INCOMPLETE,
            "No writer of the shard owning the receipt's anchor place serves here").with_context("shard", shard.0.into());
        let reader = reads.readers.get(&shard).ok_or_else(not_serving)?;
        reader.fresh(None).await?;
        let head = reader.head().ok_or_else(not_serving)?;
        let memory = Arc::clone(&core.options().memory);
        let mut admission = Admission::read(&memory)?;
        let state = crate::write::receipt::placed_state(head, memory).with_adapter_receipt_retention(core.options().adapter_receipt_retention);
        let receipt = read_until(state.head(), &core.buffers(), &mut admission, first,
            |set| state.anchored_tx_status(set, key, namespace, anchor, wanted)).await?.0;
        Ok(Some(receipt))
    }

    async fn shard_heads_through(&self, core: &WriterCore, home: &HeadState, end: Lsn, through: Version) -> Result<Vec<HeadState>> {
        let placement = home.meta.shard_placement();
        let mut heads = Vec::new();
        for shard in placement.shards().filter(|shard| !placement.ranges_of(*shard).is_empty()) {
            heads.push(core.shard_head_through(home, end, shard, through).await?.0);
        }
        Ok(heads)
    }

    async fn family_hold_owner_heads(
        &self, capture: &rtdb_writer::erasure::FamilyCapture, log: &rtdb_log::segment_log::SegmentLog, home: &HeadState, end: Lsn,
        instance: &rtdb_unit_store::crypt::lineage::hold_fence::FenceInstance,
    ) -> Result<Vec<HeadState>> {
        crate::multi::family_hold::placed_capture_heads(capture, log, home, end, instance).await
    }

    async fn family_hold_undone_owner_heads(
        &self, capture: &rtdb_writer::erasure::FamilyCapture, log: &rtdb_log::segment_log::SegmentLog, before: &HeadState,
        through: Lsn, restore_at: Version,
    ) -> Result<Vec<HeadState>> {
        crate::multi::family_hold::undone_owner_heads(capture, log, before, through, restore_at).await
    }

    async fn family_hold_giver_heads(
        &self, capture: &rtdb_writer::erasure::FamilyCapture, log: &rtdb_log::segment_log::SegmentLog, home: &HeadState,
    ) -> Result<Vec<HeadState>> {
        crate::multi::family_hold::issuer_giver_heads(capture, log, home).await
    }

    async fn family_hold_settle_owners(
        &self, capture: &rtdb_writer::erasure::FamilyCapture, log: &rtdb_log::segment_log::SegmentLog, home: &HeadState,
        instance: &rtdb_unit_store::crypt::lineage::hold_fence::FenceInstance,
    ) -> Result<()> {
        crate::multi::family_hold::settle_owner_streams(capture, log, home, instance).await
    }

    async fn cursor_pin(&self, core: &WriterCore, name: &str, order: CursorPinOrder) -> Result<()> {
        let Some(sharded) = core.sharded() else { return Ok(()) };
        let home = sharded.home();
        match order {
            CursorPinOrder::Enroll { enrollment, after, window } => home.hold_cursor(name, enrollment, after, window),
            CursorPinOrder::Acknowledge { enrollment, after } => home.advance_cursor(name, enrollment, after).map(drop),
        }
    }

    async fn cursor_cover(&self, core: &WriterCore, after: Version) -> Result<CursorCover> {
        let Some(sharded) = core.sharded() else { return Ok(CursorCover::local()) };
        let source = SectionSource::new(core.buffers(), Arc::clone(&core.options().memory));
        sharded.cover_cursor(&source, after).await
    }

    async fn hold_bound(&self, core: &WriterCore, after: Version) -> Result<HoldBound> {
        let Some(sharded) = core.sharded() else { return Ok(HoldBound::local()) };
        let home = sharded.home();
        // The retained certified cut bounds `after`, certified anew by home itself, not through any owner's reader (R49, R76).
        let mut certified = home.marked_through();
        if after > certified {
            certified = home.certified_cut().await?;
        }
        if after > certified {
            return Err(rtdb_fold_persisted::persisted::history::basis_retired());
        }
        sharded.reads().require_retired_history_through(after)?;
        Ok(HoldBound { certified: Some(certified), time: home.cut_time(after) })
    }

    async fn named_floors(&self, core: &mut WriterCore) -> Result<()> {
        if core.sharded().is_none() {
            return Ok(());
        }
        let head = core.head();
        let floors = crate::NamedFloors::of(&head.meta, Version(head.cut().basis.position()));
        core.sharded_or_refuse()?.spread_named_floors(floors).await
    }

    async fn turns(&self, core: &mut WriterCore) -> Result<Arc<dyn TurnAuthority>> {
        // One path at every N: home's durable book where shards run, the writer's own book at N = 1.
        Ok(match core.sharded() {
            Some(sharded) => Arc::new(HomeTurns::new(Arc::clone(sharded.home()))),
            None => core.local_turns(),
        })
    }

    async fn publication(
        &self, core: &mut WriterCore, ground: rtdb_writer::publication::StagingGround, op: rtdb_writer::publication::PublicationOp,
    ) -> Result<rtdb_writer::publication::PublicationAnswer> {
        use rtdb_writer::publication::{PublicationAnswer, PublicationOp};

        let buffers = core.buffers();
        let guards = crate::multi::sharded::GuardKeys { database: core.options().database, tokens: core.token_keys() };
        let sharded = core.sharded_or_refuse()?;
        sharded.rest().await?;
        match op {
            PublicationOp::Stage { id, key, expected, part, protected } => {
                if part.stage_lease().is_some() {
                    sharded.discard_lapsed_staged(&ground, &buffers).await?;
                }
                sharded.stage_part(&ground, &buffers, &id, key, expected, part, protected).await.map(PublicationAnswer::Staged)
            }
            PublicationOp::Abandon { id, manifest, witnessed_lo, expires_at } => {
                sharded.abandon_across(&ground, &buffers, &id, manifest, witnessed_lo, expires_at).await.map(PublicationAnswer::Abandoned)
            }
            PublicationOp::Publish { id, manifest, tail, within, visibility, expiry, turn, custody_edep, adoption } => {
                let mut request = sharded.prepare_publish_across(
                    &ground, &buffers, &guards, &id, manifest, tail, within, visibility, expiry, turn, custody_edep,
                ).await?;
                let transact = request.transact().clone().with_binding_adoption(adoption);
                *request.transact_mut() = core.erasure().admit_erase_ancestry(&transact).await?;
                // §2.10-H.2.9: a Publish carrying a hold erase is coordinated like any client hold erase; its coordinator owns the
                // instance, and its acknowledgement waits for the mark as every erase's does.
                let counter_home = counter_home(core, &request);
                let receipt = order_shard_request(core, request).await;
                let receipt = match receipt {
                    Ok(receipt) if receipt.erasure.is_some() => core.ledger_sharded_erase(receipt).await,
                    other => other,
                };
                let receipt = core.sharded_or_refuse()?.finish_publish_across(&ground, &buffers, receipt).await?;
                if let Some(home) = counter_home {
                    home.publish_owner_counter_advance(&receipt).await?;
                }
                Ok(PublicationAnswer::Published(receipt))
            }
        }
    }

    fn retirement_owners(&self, core: &WriterCore) -> Result<Vec<rtdb_maintenance::jobs::RetirementOwner>> {
        use rtdb_maintenance::jobs::RetirementOwner;
        let home = core.flush_read().job_root();
        let mut owners = vec![home.map_or(RetirementOwner::Unavailable(ShardId::HOME), RetirementOwner::Local)];
        if let Some(sharded) = core.sharded() {
            owners.extend(sharded.retirement_owners(home));
        }
        Ok(owners)
    }

    fn owner_job_roots(&self, core: &WriterCore, horizon: Timestamp, epoch: u64) -> Vec<rtdb_maintenance::jobs::JobRoot> {
        core.sharded().map(|sharded| sharded.owner_job_roots(horizon, epoch)).unwrap_or_default()
    }

    async fn restore(&self, core: &mut WriterCore, time: Timestamp, keep_undone: Option<String>) -> Result<rtdb_writer::Restored> {
        core.restore_shards(time, keep_undone).await
    }

    fn erasure_owners(&self, head: &HeadState) -> Result<rtdb_writer::due::ErasureOwners> {
        let placement = head.meta.shard_placement();
        let streams: std::collections::BTreeMap<_, _> = placement.own_streams()
            .map(|(shard, stream)| (stream.database(), shard)).collect();
        let sharded = !streams.is_empty() || placement.shards().any(|shard| shard != ShardId::HOME);
        let placed = if sharded { placement.version() } else { 0 };
        Ok(rtdb_writer::due::ErasureOwners { sharded, placed, streams })
    }

    fn erasure_owner_databases(&self, head: &HeadState) -> Result<Vec<Uuid>> {
        Ok(head.meta.shard_placement().own_streams().map(|(_, stream)| stream.database()).collect())
    }

    fn scopes_erasure(&self, head: &HeadState) -> bool {
        head.meta.shard_placement().scopes_erasure()
    }

    fn home_holds_history(&self, head: &HeadState) -> bool {
        crate::home_holds_history(head)
    }

    fn fork_places_owners(&self, head: &HeadState) -> Result<bool> {
        let placement = head.meta.shard_placement();
        Ok(placement.shards().any(|shard| shard != ShardId::HOME && !placement.ranges_of(shard).is_empty())
            || !head.catalog().shard_roots().is_empty())
    }

    fn fork_referenced_owners(&self, head: &HeadState) -> Result<Vec<Uuid>> {
        let owners = head.meta.shard_placement().owner_databases();
        Ok(owners.current.into_iter().chain(owners.retired).collect())
    }

    async fn compose_fork(
        &self, core: &mut WriterCore, child: Uuid, from: rtdb_fold_persisted::persisted::history::ForkFrom,
    ) -> Result<rtdb_writer::ComposedChild> {
        core.shard_fork_birth(child, from).await
    }

    async fn admit_placed_fork_layouts(
        &self, core: &WriterCore, composed: &rtdb_writer::ComposedChild,
        filter: Option<&rtdb_history::fork_filter::ForkFilter>,
    ) -> Result<()> {
        let home = self.home_head(core).unwrap_or_else(|| core.durable_transactions().head().clone());
        crate::database_runtime::require_placed_birth_layouts(core, home, composed, filter).await
    }

    async fn fork_point(
        &self, core: &mut WriterCore, from: rtdb_fold_persisted::persisted::history::ForkFrom,
    ) -> Result<rtdb_writer::ShardedPoint> {
        core.shard_fork_point(from).await
    }

    async fn pin_fork(&self, core: &mut WriterCore, pinned: rtdb_history::lineage::ForkPinned) -> Result<()> {
        core.shard_pin_fork(pinned).await
    }

    async fn listed_cut(
        &self, core: &WriterCore, from: rtdb_fold_persisted::persisted::history::ForkFrom,
    ) -> Result<rtdb_value::coord::TimedCut> {
        core.shard_listed_cut(from).await
    }

    async fn compose_listed(
        &self, core: &mut WriterCore, child: Uuid, from: rtdb_fold_persisted::persisted::history::ForkFrom, root: (rtdb_value::coord::Lsn, [u8; 32]),
    ) -> Result<rtdb_writer::ComposedChild> {
        core.shard_compose_listed(child, from, root).await
    }

    async fn compose_successor(
        &self, core: &mut WriterCore, lost: rtdb_writer::plane::LostHome,
    ) -> Result<Option<rtdb_writer::plane::ComposedSuccessor>> {
        crate::multi::loss::home_loss::compose_successor(core, lost).await
    }

    async fn require_unplaced_since(&self, core: &WriterCore, log: &rtdb_log::DatabaseLog, after: logkeeper_contract::Lsn) -> Result<()> {
        crate::multi::loss::home_loss::require_unplaced_since(core, log, after).await
    }

    async fn publish_owner_job(
        &self, core: &mut WriterCore, owner: ShardId, request: rtdb_fold_persisted::catalog::PublicationRequest, horizon: Timestamp,
    ) -> Result<rtdb_fold_persisted::catalog::Decision> {
        let (record, planned) = request.into_planned()?;
        crate::multi::sharded::owner_jobs::publish_owner_job(core, owner, record, planned, horizon).await
    }

    async fn call(&self, core: &mut WriterCore, request: PlaneRequest) -> Result<PlaneAnswer> {
        let request = request.downcast::<Request>().map_err(|_| no_runtime())?;
        let answer = match *request {
            Request::WitnessOwnerCounters => {
                let home = Arc::clone(core.sharded_or_refuse()?.home());
                home.witness_owner_counters().await?;
                Answer::OwnerCountersWitnessed
            }
            Request::ShardReads => Answer::ShardReads(core.sharded().map(|sharded| sharded.reads())),
            Request::FollowerShardHeads(owner) => Answer::FollowerShardHeads(follower_shard_heads(core, &owner).await?),
            Request::CertificateLogs => Answer::CertificateLogs(core.shard_databases()?),
            Request::Start(shards) => {
                self.start(core, shards).await?;
                Answer::Started
            }
            Request::Placement(request) => Answer::Placement(Sharded::placement_control(self, core, request).await?),
            Request::DeclareOwnersLost(losses) => Answer::OwnersLost(core.declare_owners_lost(losses).await?),
            Request::RestoreToVersion(version, retry_digest, custody_edep) => Answer::RestoredToVersion(core.restore_shards_to(version, retry_digest, custody_edep).await?),
            Request::ScopeJob { due, jobs } => Answer::ScopeJob(core.run_fired_scope_job(&due, &jobs).await?),
            Request::CloseHoldFences => Answer::HoldFencesStanding(core.close_hold_fences().await?),
        };
        Ok(Box::new(answer))
    }
}

/// The runtime's side of a writer's handle: the calls a caller makes on a database's writer that only a database of shards
/// answers. Each travels to the writer's task and runs between two of its own requests.
#[async_trait]
pub trait WriterShards {
    /// The read side of the database's shard runtime (SHARD-v1 §4), taken between two of its requests: `None` for a
    /// database of one shard, without a hop through the pipeline, and while no runtime runs.
    async fn shard_reads(&self) -> Result<Option<ShardReads>>;

    async fn witness_owner_counters(&self) -> Result<()>;

    /// The assigned follower's head of every shard, home's first, each with the version through which it reached that
    /// shard's stream, and the newest Mark the follower folded ([`follower_shard_heads`]).
    async fn follower_shard_heads(&self, owner: &Arc<()>) -> Result<(Vec<(ShardId, HeadState, Version)>, Marks)>;

    /// The passive log and archive source a replica uses to certify placed cuts.
    async fn certificate_logs(&self) -> Result<Arc<dyn crate::CertificateFrames>>;

    /// Starts the shard runtime for a database of `shards` shards, home included ([`Plane::start`]).
    async fn start_shards_with(&self, shards: NonZeroU32) -> Result<()>;

    /// Whether the shard runtime runs (the database has more than one shard).
    fn is_sharded(&self) -> bool;

    /// Splits `places` off `giver` to the new shard `receiver`, whose writer runs in this process.
    async fn split_shard(&self, giver: ShardId, receiver: ShardId, places: Vec<PlaceRange>) -> Result<Handoff>;

    /// Splits `places` off `giver` to the new shard `receiver`: its writer runs on `node` (another node, which the `Place`
    /// seats it on) or, with `None` or this node's own, in this process. The receiver's database is new with each `Prepare`
    /// (SHARD-v2 §2). Idempotent: asked again, it answers the handoff of the `Place` it made.
    async fn split_shard_to(
        &self, giver: ShardId, receiver: ShardId, places: Vec<PlaceRange>, node: Option<String>, capacity: NonZeroU32,
    ) -> Result<Handoff>;

    /// Merges `shard` back into home, answering the version of the `Place` that gave its places back: idempotent.
    async fn merge_shard(&self, shard: ShardId) -> Result<Version>;

    /// Declares `losses`, owners whose databases' keepers are gone, lost while home survives (SHARD-v2 R60 §2, S4): the whole
    /// database restores in place to their cut and each lost owner continues in its successor. The receipt includes each owner's
    /// Keeper outcome and the result of the restore. A repeat finishes a procedure a failure left standing.
    async fn declare_owners_lost(&self, losses: Vec<crate::OwnerLoss>) -> Result<OwnerLossBatch>;

    /// Rewinds the database of shards in place to `version`, an exact version of home's line (SHARD-v2 R60 §4), and publishes the
    /// restore marker: the lifecycle Rewind of a database of more than one shard. Answers the receipt's cut, undone interval, causes
    /// and the marker's home LSN; a version at or above the line's head undoes nothing and answers no marker. A database of one shard
    /// restores its own log: refused.
    async fn restore_shards_to(&self, version: Version, retry_digest: [u8; 32], custody_edep: Option<u64>) -> Result<crate::RestoredShards>;

    /// Runs `due`, a scoped-erase job its owner owes (SHARD-v2 §5.1 R56), over `jobs`, on the owner's writer: what the due runner
    /// asks when the due fires. A database of one shard owes none and answers an empty report.
    async fn run_scope_job(&self, due: rtdb_writer::due::PlacedScopeJobDue, jobs: crate::ScopeJobs) -> Result<crate::JobsReport>;

    /// Visits the legal-hold fences issued by this writer and reports whether any stand.
    async fn close_issued_hold_fences(&self) -> Result<bool>;
}

async fn ask(writer: &WriterHandle, request: Request) -> Result<Answer> {
    let answer = writer.plane_call(Box::new(request)).await?;
    answer.downcast::<Answer>().map(|answer| *answer).map_err(|_| no_runtime())
}

pub(crate) async fn ask_placement(writer: &WriterHandle, request: PlaneRequest) -> Result<PlaneAnswer> {
    match ask(writer, Request::Placement(request)).await? {
        Answer::Placement(answer) => Ok(answer),
        _ => Err(no_runtime()),
    }
}

#[async_trait]
impl WriterShards for WriterHandle {
    async fn shard_reads(&self) -> Result<Option<ShardReads>> {
        if !self.plane_running() {
            return Ok(None);
        }
        match ask(self, Request::ShardReads).await? {
            Answer::ShardReads(reads) => Ok(reads),
            _ => Err(no_runtime()),
        }
    }

    async fn witness_owner_counters(&self) -> Result<()> {
        match ask(self, Request::WitnessOwnerCounters).await? {
            Answer::OwnerCountersWitnessed => Ok(()),
            _ => Err(no_runtime()),
        }
    }

    async fn follower_shard_heads(&self, owner: &Arc<()>) -> Result<(Vec<(ShardId, HeadState, Version)>, Marks)> {
        match ask(self, Request::FollowerShardHeads(Arc::clone(owner))).await? {
            Answer::FollowerShardHeads(heads) => Ok(heads),
            _ => Err(no_runtime()),
        }
    }

    async fn certificate_logs(&self) -> Result<Arc<dyn crate::CertificateFrames>> {
        match ask(self, Request::CertificateLogs).await? {
            Answer::CertificateLogs(logs) => Ok(logs),
            _ => Err(no_runtime()),
        }
    }

    async fn start_shards_with(&self, shards: NonZeroU32) -> Result<()> {
        ask(self, Request::Start(shards)).await?;
        Ok(())
    }

    fn is_sharded(&self) -> bool { self.plane_running() }

    async fn split_shard(&self, giver: ShardId, receiver: ShardId, places: Vec<PlaceRange>) -> Result<Handoff> {
        Sharded::split_control(self, giver, receiver, places, None, None).await
    }

    async fn split_shard_to(
        &self, giver: ShardId, receiver: ShardId, places: Vec<PlaceRange>, node: Option<String>, capacity: NonZeroU32,
    ) -> Result<Handoff> {
        Sharded::split_control(self, giver, receiver, places, node, Some(capacity)).await
    }

    async fn merge_shard(&self, shard: ShardId) -> Result<Version> {
        Sharded::merge_control(self, shard).await
    }

    async fn declare_owners_lost(&self, losses: Vec<crate::OwnerLoss>) -> Result<OwnerLossBatch> {
        if !self.plane_running() {
            return Err(no_runtime());
        }
        match ask(self, Request::DeclareOwnersLost(losses)).await? {
            Answer::OwnersLost(restored) => Ok(restored),
            _ => Err(no_runtime()),
        }
    }

    async fn restore_shards_to(&self, version: Version, retry_digest: [u8; 32], custody_edep: Option<u64>) -> Result<crate::RestoredShards> {
        if !self.plane_running() {
            return Err(no_runtime());
        }
        match ask(self, Request::RestoreToVersion(version, retry_digest, custody_edep)).await? {
            Answer::RestoredToVersion(restored) => Ok(restored),
            _ => Err(no_runtime()),
        }
    }

    async fn run_scope_job(&self, due: rtdb_writer::due::PlacedScopeJobDue, jobs: crate::ScopeJobs) -> Result<crate::JobsReport> {
        if !self.plane_running() {
            return Ok(crate::JobsReport::default());
        }
        match ask(self, Request::ScopeJob { due, jobs }).await? {
            Answer::ScopeJob(report) => Ok(report),
            _ => Err(no_runtime()),
        }
    }

    async fn close_issued_hold_fences(&self) -> Result<bool> {
        if !self.plane_running() {
            return Ok(false);
        }
        match ask(self, Request::CloseHoldFences).await? {
            Answer::HoldFencesStanding(standing) => Ok(standing),
            _ => Err(no_runtime()),
        }
    }
}

/// What a writer of a shard of `db_id` that runs on another node than the database's home is built from (SHARD-v2 R4):
/// the database's claim keys, buffers and erase ledgers, over a reader core that holds no seat.
pub async fn seated_factory(opener: &DatabaseOpener, db_id: Uuid) -> Result<SeatedFactory> {
    opener.reader_state(db_id).await.map(|core| core.seated_factory())
}

/// The own databases of `db_id`'s shards on Logkeeper, siblings of `home`, the database's log, for a node that runs a shard
/// whose home is elsewhere (SHARD-v2 R4): each frame is sealed under the database's record protection, as home's.
pub async fn shard_databases(opener: &DatabaseOpener, db_id: Uuid, home: rtdb_log::DatabaseLog) -> Result<Arc<LogShardDatabases>> {
    let protection = Arc::new(opener.record_protection(db_id).await?.with_agreement(&crate::write::agreement::PlacedAgreement));
    let settings = opener.settings();
    let monotonic = Arc::clone(&settings.monotonic);
    let keys = opener.lineage_keys(db_id).await?;
    let deadlines = opener.row_deadline_store().cloned().map(|objects| DeadlineSink::new(
        objects, Arc::clone(&settings.memory), opener.due_reporter().cloned(), rtdb_store::register::Db(db_id), keys,
    ));
    let owners = opener.owner_pool_resolver().cloned().unwrap_or_else(|| Arc::new(home.pool()));
    let archive = opener.archive_source(db_id).await?;
    Ok(Arc::new(LogShardDatabases::new(
        home, owners, Arc::clone(opener.store()), protection, Arc::new(move || monotonic.now().into_std()), settings.limits.unpublished_bytes,
        archive, settings.erase_ledger_bytes,
    ).with_deadlines(deadlines)
        .with_hold_lease(settings.hold_lease, opener.masking_marks().cloned(), opener.reader_state(db_id).await?.family_ancestors())
        .with_census_fence_reader(opener.census_fence_reader().cloned())))
}

/// [`WriterCore::raise_floor`] of a database of more than one shard. Over writers at rest: clamps `requested` by every
/// shard's pins and home's holds; logs one global `HistoryFloorRaised` and waits for every shard's acknowledgement
/// ([`Sharded::raise_floor_global`]); raises home's and each shard database's restorable floor; and publishes home's
/// flush root and each shard's trim root, which record the floor as their `writer_history_floor`.
pub(crate) async fn raise_floor_sharded(core: &mut WriterCore, requested: Version) -> Result<FloorRaise> {
    let writer_epoch = core.authority()?;
    core.sharded_or_refuse()?.rest().await?;
    let head = core.sharded().and_then(|sharded| sharded.home_head()).ok_or_else(no_writer)?;
    if requested > head.cut().basis.version() {
        return Err(Anomaly::from_code(rtdb_writer::errors::FLOOR_PAST_HEAD, "A history floor is raised to a batch at or below the head"));
    }
    // Each shard clamps by its own holds: home by its pins, scoped holds, pinned cuts and fork pins, every other shard
    // by its read pins. One version line, so the clamps compare as they are, and the lowest is where the raise goes.
    let mut clamp = core.floor_clamp(&head).await?;
    for (shard, at) in core.sharded().map(Sharded::shard_pins).unwrap_or_default() {
        if clamp.is_none_or(|held| at < Version(held.at)) {
            clamp = Some(FloorClamp { holder: FloorHolder::PinnedCut, at: at.0, shard: Some(shard.0) });
        }
    }
    // SHARD-v2 R60 RC5: no raise passes an owner's durable root, which a declared loss of that owner may cut back to.
    if let Some((shard, at)) = core.sharded_or_refuse()?.owner_root_floor(requested).await?
        && clamp.is_none_or(|held| at < Version(held.at))
    {
        clamp = Some(FloorClamp { holder: FloorHolder::OwnerRoot, at: at.0, shard: (shard != ShardId::HOME).then_some(shard.0) });
    }
    let buffers = core.buffers();
    let normalised = core.sharded().ok_or_else(no_writer)?.select_placed_floor(requested, clamp, &buffers).await?;
    let (raised_to, recorded_time, clamp) = normalised.unwrap_or_else(|| {
        let clamp = clamp.filter(|clamp| Version(clamp.at) < requested);
        (clamp.map_or(requested, |clamp| Version(clamp.at)), None, clamp)
    });
    let in_force = core.sharded().ok_or_else(no_writer)?.home().restorable_version().await?;
    if raised_to > in_force && head.meta.raised_floor().is_none_or(|raised| raised_to > Version(raised.position)) {
        let time = if let Some(time) = recorded_time {
            time
        } else {
            let reads = core.sharded().ok_or_else(no_writer)?.reads();
            let source = SectionSource::new(core.buffers(), Arc::clone(&core.options().memory));
            let cut = reads.pin_cut(&BTreeSet::from([ShardId::HOME]), raised_to).await?;
            cut.time(&source).await?
        };
        let section = rtdb_value::schema::Framed::encode(&HistoryFloorRaised { position: raised_to, time: time.0 })?
            .into_untyped();
        core.sharded_or_refuse()?.raise_floor_global(rtdb_history::Entry::new(vec![section])?).await?;
    } else {
        // A repeat after an interrupted raise: the record is logged, so it is acknowledged and published again.
        core.sharded_or_refuse()?.acknowledge_globals().await?;
    }
    let head = core.sharded().and_then(|sharded| sharded.home_head()).ok_or_else(no_writer)?;
    if let Some(raised) = head.meta.raised_floor() {
        let version = Version(raised.position);
        let floor = RestorableFloor { position: version.0, time_micros: Some(raised.time.0) };
        let home_rose = core.flush_read().raise_restorable_floor_to(writer_epoch, floor).await?;
        let shards_rose = core.sharded_or_refuse()?.raise_shard_floors(version).await?;
        // A held answer lasts while its cut is retained (SHARD-v2 R42): the raise lapses every owner's holds below it with home's.
        let home_database = core.options().database;
        core.sharded_or_refuse()?.retire_held_answers(home_database, version).await?;
        if home_rose || shards_rose {
            // Home's flush root and each shard's trim root are published the way a database of one shard publishes a
            // raise (`publish_raised_floor`): their next roots record the floors just raised.
            core.sharded_or_refuse()?.flush_all().await?;
        }
    }
    let log = &core.segment_log().seat().ok_or_else(no_writer)?.log;
    let observed = log.observe_head().await.map_err(rtdb_log::log_error)?;
    let history = rtdb_log::restorable_floor::RetainedHistory::from_head(&observed.head).map_err(rtdb_log::log_error)?;
    let floor = history.in_force;
    if history.collected_before < floor.position {
        core.flush_read().report_collection().await?;
    }
    Ok(FloorRaise { requested: requested.0, raised_to: raised_to.0, floor, clamp })
}


/// An ordinary or admitted transaction on a database of shards: the authenticated caller's visibility travels in
/// `request` to the shard writer, whose decision, and a cross-shard coordinator's reads of every other shard, refuse a row
/// it hides (SHARD-v2 §4). An erase by unit is acknowledged only once its ledger entry is written and its family-resolution
/// due is armed from it (SHARD-v2 R5c), as the unsharded path does before it answers.
///
/// A hold erase takes this same path (§2.10-H.2.1): its coordinator runs the hold instance inside its turn, a retry is answered
/// from the receipt there (H.2.8), and the front rests no lane for it.
pub(crate) async fn shard_ordinary(database: &mut WriterCore, request: ShardRequest, reply: Reply<Receipt>) {
    if !request.transact().uses_erasure() {
        return database.shard_dispatch(request, ShardReply::Receipt(reply));
    }
    let answered = order_shard_request(database, request).await;
    let result = match answered {
        Ok(receipt) if receipt.erasure.is_some() => database.ledger_sharded_erase(receipt).await,
        other => other,
    };
    drop(reply.send(result));
}

fn counter_home(core: &WriterCore, request: &ShardRequest) -> Option<Arc<crate::multi::home::Home>> {
    request.transact().adapter_submit().filter(|(_, submit)| submit.has_owner_counter_effects())?;
    Some(Arc::clone(core.sharded()?.home()))
}

async fn order_shard_request(database: &mut WriterCore, request: ShardRequest) -> Result<Receipt> {
    let (reply, answer) = oneshot::channel();
    database.shard_dispatch(request, ShardReply::Receipt(reply));
    answer.await.map_err(|_| rtdb_writer::writer::pipeline_closed())?
}

/// Routes a queued write of a database of more than one shard to the queues of its shard writers, each running as its
/// own task and answering for itself (SHARD-v1 §3): a scoped write is refused, a serving write is checked against its
/// grant at home's writer epoch, and a typed submit runs under its epoch with the seal it asked for.
pub(crate) async fn shard_write(database: &mut WriterCore, seal_jobs: &mpsc::UnboundedSender<SealJob>, request: GuardedWrite, origin: Origin) {
    match origin {
        Origin::Scoped(_, reply) => {
            let _ = reply.send(Err(Anomaly::from_code(rtdb_writer::errors::SHARD_UNSUPPORTED,
                "A database of shards runs no scoped transaction in stage 1")));
        }
        Origin::Local(reply) => shard_ordinary(database, ShardRequest::Plain(request), reply).await,
        Origin::Admitted { visibility, namespace, reply } => {
            let request = match namespace {
                Some(namespace) => ShardRequest::native(request, visibility, namespace),
                None => ShardRequest::admitted(request, visibility),
            };
            shard_ordinary(database, request, reply).await;
        }
        Origin::Serving { epoch, expiry, reply } => {
            match database.shard_granted(epoch, expiry, rtdb_writer::writer::granted_kind(&request, false)).await {
                Ok(()) if request.hold_units().is_some() =>
                    shard_ordinary(database, ShardRequest::Granted { transact: request, expiry }, reply).await,
                Ok(()) => database.shard_dispatch(ShardRequest::Granted { transact: request, expiry }, ShardReply::Receipt(reply)),
                Err(error) => drop(reply.send(Err(error))),
            }
        }
        Origin::Typed { epoch, grant, seal, reply, .. } => {
            use super::sharded::submission::{AdapterOrder, shard_adapter};
            let settles_hold = request.hold_units().is_some();
            let request = match shard_adapter(database, epoch, request, grant).await {
                Ok(AdapterOrder::Fresh(request)) => request,
                Ok(AdapterOrder::Retained(receipt)) => {
                    let result = async {
                        let receipt = if settles_hold && receipt.erasure.is_some() {
                            database.ledger_sharded_erase(receipt).await?
                        } else {
                            receipt
                        };
                        if seal == rtdb_typed::submit::SubmitSeal::Exact {
                            database.shard_seal(receipt).await
                        } else {
                            Ok((receipt, None))
                        }
                    }.await;
                    return drop(reply.send(result));
                }
                Err(error) => return drop(reply.send(Err(error))),
            };
            // A hold erase is coordinated as any erase (§2.10-H.2.1) and acknowledged once its entry is written and its mark passed
            // it (K8), as before the switch.
            if request.transact().hold_units().is_some() {
                let receipt = match order_shard_request(database, request).await {
                    Ok(receipt) if receipt.erasure.is_some() => database.ledger_sharded_erase(receipt).await,
                    other => other,
                };
                let result = match receipt {
                    Ok(receipt) if seal == rtdb_typed::submit::SubmitSeal::Exact => database.shard_seal(receipt).await,
                    Ok(receipt) => Ok((receipt, None)),
                    Err(error) => Err(error),
                };
                return drop(reply.send(result));
            }
            let counter_home = counter_home(database, &request);
            let (receipt, answer) = oneshot::channel();
            database.shard_dispatch(request, ShardReply::Receipt(receipt));
            let answer = async move {
                let receipt = answer.await.unwrap_or_else(|_| Err(rtdb_writer::writer::pipeline_closed()))?;
                if let Some(home) = counter_home {
                    home.publish_owner_counter_advance(&receipt).await?;
                }
                Ok(receipt)
            };
            match seal {
                rtdb_typed::submit::SubmitSeal::ReceiptOnly => {
                    drop(tokio::spawn(async move { drop(reply.send(answer.await.map(|receipt| (receipt, None)))) }));
                }
                rtdb_typed::submit::SubmitSeal::Exact => {
                    // The actor does not wait for the answer: the submit is queued at its lane and the actor returns, so
                    // concurrent Exact submits group at the lane. The task follows durability, then hands the receipt
                    // back to the actor, which seals it (`shard_seal`) and answers.
                    let seal_jobs = seal_jobs.clone();
                    drop(tokio::spawn(async move {
                        match answer.await {
                            Ok(receipt) => {
                                if let Err(closed) = seal_jobs.send((receipt, reply)) {
                                    let (_, reply) = closed.0;
                                    drop(reply.send(Err(no_writer())));
                                }
                            }
                            Err(error) => drop(reply.send(Err(error))),
                        }
                    }));
                }
            }
        }
    }
}

/// The assigned follower's head of every shard (SHARD-v1 §4), home's first: at one shard home's alone;
/// across shards, beside home's, each shard home's placement gives places, folded from its root and its own
/// database's frames through the follower's prefix ([`WriterCore::shard_head_through`]).
///
/// Beside each head, the version through which the follower reached that shard's stream (V5', SHARD-v2 §3): the last
/// version of its own stream the follower read through its prefix, its root's frontier for a stream it holds no frame
/// of above it, or the version of its newest fence. Home's is its last frame that is no Mark: a Mark that lists home
/// at `v` does not stand in for the copy it waits for. Beside the heads, the newest Mark the follower folded, whose
/// vector of last grants says through which version each shard's reach proves it complete.
pub(crate) async fn follower_shard_heads(
    core: &mut WriterCore, owner: &Arc<()>,
) -> Result<(Vec<(ShardId, HeadState, Version)>, Marks)> {
    use rtdb_format::log_record::shard::ShardId;
    use rtdb_shard_proof::record::{PlacedRecord as Record, ShardRecord};
    let state = core.follower_state(owner)?;
    let (end, home) = (state.head, state.transactions.head().clone());
    let through = state.stream.version(end)?;
    // Home's replay reads every frame of home's log, so it knows its stream's last version that is no Mark.
    let mut home_streamed = Version(0);
    for (index, record) in state.records.iter().enumerate().rev() {
        if !matches!(Record::open_opaque(record)?, Record::Shard(ShardRecord::Mark { .. }))
            && let Some(version) = state.home.version(logkeeper_contract::Lsn(state.floor.0 + index as u64))
        {
            home_streamed = version;
            break;
        }
    }
    let placement = home.meta.shard_placement().clone();
    let marks = Marks::newest(MarkVector::of_placement(&placement));
    let shards: Vec<ShardId> = placement.shards()
        .filter(|shard| *shard != ShardId::HOME && !placement.ranges_of(*shard).is_empty()).collect();
    let mut heads = vec![(ShardId::HOME, core.erasure().masked(&home), home_streamed)];
    for shard in shards {
        let (head, streamed) = core.shard_head_through(&home, end, shard, through).await?;
        let reached = streamed.max(Version(placement.fenced_through(shard)));
        heads.push((shard, core.erasure().masked(&head), reached));
    }
    Ok((heads, marks))
}


