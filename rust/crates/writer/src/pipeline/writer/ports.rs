use rtdb_erase_ledger::looked_up::OwnAnswers;
use std::{sync::Arc, time::Duration};

use logkeeper_contract::{Checkpoint, Head, HeadVersion, Lsn, RootBasis, SegmentRef, TenureEvidence, TenureSigner, Versioned};
use rtdb_fold_persisted::history::DbHead;
use rtdb_fold_persisted::{census::Aggregate, persisted::{history::{ForkFrom, RestorableRange}}, durable_roots::ColdImage};
use crate::recovery::{Withdrawn, Won};
use rtdb_catalog::Decision;
use rtdb_history::lineage::restore::RestoreScopeChange;
use rtdb_log::{DatabaseLog, FreshProbe, region_answer::RegionServed, restorable_floor::RestorableFloor, scoped_head::HeadObservation, sealed_frame::{CommittedTip, SealedFrame},
    writer_seal::WriterSeal};
use rtdb_maintenance::jobs::{JobReply, JobRequest, JobRoot};
use rtdb_history::history_pin::{CursorPinCommand, CursorPinGrant, HistoryPinState, PinClass};
use rtdb_history::commit_proof::CommitRequirement;
use rtdb_tx::publication::{Part, PartKey, PublicationId, StoredPartBody};
use rtdb_typed::{
    changes::{KeySelector, WriterChangeCursor, lanes::{Lane, LaneGuard}},
    submit::{HistoryWindow, reaction::{MemberStart, MemberWake, ReactionAddress, ReactionFiring, ReactionLaneLookup}},
};
use rtdb_value::coord::TerminalCut;
use rtdb_store::{fork_upload::staging::WritingForkStaging};
use crate::due::{Disposition, DueSet, ReportPosition};
use {
    rtdb_history::fork_filter::ForkFilter,
    rtdb_typed::submit::{AdapterHandoff, AdapterWriter},
    rtdb_value::{coord::{TimedCut as Cut, Version, WriterEpoch}, timestamp::Timestamp},
};

use super::*;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod ports_step;
use super::super::flush::{ForkScan, JobCheckpoint, JobRootImage, MaterializedFork, SegmentScan};
use crate::{
    ColdParked, Drained, EquivocationReport, ChildBasis, PinnedRoot, Narrowing, RecordedHeadRestore, RecordedRestore, Restored,
    Roll, SeatGrant,
};
use crate::publication::StagedPart;

/// Typed immediate control and query operations executed on the writer actor task.
pub(super) enum WriterControl {
    JobRoot(Reply<Option<JobRoot>>),
    UploadDeadline(Reply<u64>),
    RenewUploads { root: JobRoot, planned: rtdb_fold_core::erasure::LedgerMark, reply: Reply<u64> },
    UploadsHeld { expires: u64, reply: Reply<bool> },
    PublicationBasis(Reply<PublicationBasis>),
        RetirementOwners(Reply<Vec<rtdb_maintenance::jobs::RetirementOwner>>),
    ConfirmRead { cut: rtdb_log::FreshCut, reply: Reply<Lsn> },
    CertifyReadIndex { cut: rtdb_log::FreshCut, scope: Option<rtdb_typed::read::ReadIndexScope>, reply: Reply<super::super::ReadIndex> },
    PlannedHead { cut: rtdb_log::FreshCut, reply: Reply<(HeadState, rtdb_fold_core::erasure::LedgerMark)> },
    Leased(LeasedRead),
    TxStatus { key: rtdb_value::retry_identity::RetryIdentity, reply: Reply<Receipt> },
    TxStatusAt {
        key: rtdb_value::retry_identity::RetryIdentity, namespace: Option<[u8; 32]>, anchor: rtdb_value::id::Place, wanted: rtdb_tx::transact::ReceiptMatch, reply: Reply<Receipt>,
    },
        TxStatusScoped { key: rtdb_value::retry_identity::RetryIdentity, labels: LabelScope, receipt_namespace: [u8; 32], reply: Reply<Receipt> },
    AppliedHead(Reply<HeadState>),
    AuthenticatedHeadMeta(Reply<Arc<rtdb_fold_persisted::history::DbHead>>),
    PinRead { at: Version, reply: Reply<(super::super::read_pins::ReadPin, HeadState)> },
    AnswerCustody {
        capture: Box<dyn FnOnce(&super::super::WriterCore) -> Result<Box<dyn std::any::Any + Send>> + Send>,
        reply: Reply<Box<dyn std::any::Any + Send>>,
    },
    ReplayedHead(Reply<(Version, HeadState)>),
    AssignFollower { owner: Arc<()>, reply: Reply<super::super::FollowerSeed> },
    EraseInflight {
        held: rtdb_value::coord::Cut, restore: Option<Version>,
        reply: Reply<(Arc<DbHead>, Option<Timestamp>, Option<rtdb_log::KeeperTime>)>,
    },
    KeeperTime(Reply<rtdb_log::KeeperTime>),
    AdapterWriter(Reply<AdapterWriter>),
    AdapterTipSeal(Reply<Option<CommittedTip>>),
    ReopenAdapterFrame { receipt: Receipt, requirement: CommitRequirement, reply: Reply<Option<rtdb_log::sealed_frame::SealedFrame>> },
    ExactSeal { position: u64, reply: Reply<Option<WriterSeal>> },
    AdapterCutEvidence { position: u64, reply: Reply<Option<rtdb_log::sealed_frame::SealedFrame>> },
    ReadCutOpening { position: u64, parked: Option<Box<DatabaseLog>>, reply: Reply<Option<crate::cut_evidence::CutOpening>> },
    PositionHolder { position: u64, reply: Reply<crate::cut_evidence::PositionHolder> },
    BirthsFrom { issuer: rtdb_value::coord::DatabaseId, reply: Reply<Option<Vec<rtdb_log::sealed_frame::SealedBirth>>> },
    RequireScopeInPool { writer_epoch: u64, pool: Option<String>, reply: Reply<()> },
    HoldFeed { name: String, after: u64, until: Timestamp, class: PinClass, terms: rtdb_history::history_pin::PinTerms, reply: Reply<Cut> },
    UpdateCursorPin { name: String, command: CursorPinCommand, reply: Reply<CursorPinGrant> },
    OpenReactionLane {
        address: ReactionAddress, principal: rtdb_value::hash::Digest, guard: LaneGuard,
        reply: Reply<(KeySelector, Lane<WriterChangeCursor>)>,
    },
    LookupReactionLayout { id: uuid::Uuid, principal: [u8; 32], reply: Reply<rtdb_tx::transact::LayoutRead> },
    ReactionLaneForFiring {
        firing: ReactionFiring,
        principal: rtdb_value::hash::Digest,
        reply: Reply<ReactionLaneLookup<WriterChangeCursor>>,
    },
    MemberStart { wake: MemberWake, principal: rtdb_value::hash::Digest, reply: Reply<MemberStart> },
    RequireDeclaredKeyHistory { table: rtdb_value::id::TableRef, key: KeySelector, predecessor: Version, reply: Reply<()> },
    EraseSite(Reply<crate::EraseSite>),
    ReadMasks(Reply<std::sync::Arc<rtdb_fold_core::erasure::LineageErasures>>),
    ObserveHead(Reply<()>),
    Roll(Reply<Roll>),
    SealParked { parked: ColdParked, standing: Option<crate::ParkControl>, reply: Reply<Versioned<Head>> },
    RestoreCapTime { version: Version, reply: Reply<Option<Timestamp>> },
    SetHistoryWindow { window: Duration, reply: Reply<()> },
    RaiseFloor { requested: u64, reply: Reply<rtdb_tx::floor::FloorRaise> },
    EditCensusRegister { declaration: rtdb_format::census::CensusRegister, reply: Reply<()> },
    ApplyLineageMasks(Reply<bool>),
    FinishErases(Reply<bool>),
    SettleHoldLease(Reply<bool>),
    SettleLeftHold(Reply<()>),
    RestorePoints(Reply<(Timestamp, Duration, RestorableRange, Version)>),
    HistoryFloor(Reply<Timestamp>),
    DueReport { disposition: Disposition, reply: Reply<(ReportPosition, DueSet)> },
    ReclaimKeys(Reply<()>),
    ReplaceDamagedRoot { damaged: Option<rtdb_reclaim_ledger::collection::RegisteredRoot>, reply: Reply<()> },
    SettledHead(Reply<Option<SealedFrame>>),
    PinTime { name: String, time: Timestamp, expires: Timestamp, reply: Reply<HistoryPinState> },
    ReleasePin { name: String, reply: Reply<()> },
    RefusePinRequest { transaction_key: Vec<u8>, reply: Reply<bool> },
    Look { log: Box<DatabaseLog>, head: Box<Versioned<Head>>, reply: Reply<crate::recovery::Way> },
    OpenWriter { won: Box<Won>, reply: Reply<Version> },
    OpenWriterWithGrant { won: Box<Won>, grant: SeatGrant, reply: Reply<Version> },
    SeatGrant(Reply<SeatGrant>),
    Tenure { epoch: WriterEpoch, reply: Reply<(TenureSigner, TenureEvidence)> },
    Restrict { narrowing: Narrowing, reply: Reply<Drained> },
    /// Answers once no equivocation is being recorded, since the writer records one before it goes on.
    SettleEquivocation(Reply<()>),
    ReadFresh { probe: FreshProbe, reply: Reply<()> },
    Refresh(Reply<()>),
    LoadBirthRoot(Reply<()>),
    LoadNewestRoot(Reply<()>),
    DropParkedHistory { log: DatabaseLog, segment: SegmentRef, coverage: Checkpoint, reply: Reply<()> },
    PendingLineageMasks(Reply<bool>),
    ColdForkPoint { child: Uuid, from: ForkFrom, reply: Reply<ChildBasis> },
    FilteredBirth { child: Uuid, origin: Box<ChildBasis>, window: Duration, filter: ForkFilter, cut: Cut, staging: Option<WritingForkStaging>, terms: rtdb_history::lineage::BirthTerms, reply: Reply<ColdImage> },
    SharedBirth { child: Uuid, origin: Box<ChildBasis>, window: Duration, staging: Option<WritingForkStaging>, terms: rtdb_history::lineage::BirthTerms, reply: Reply<ColdImage> },
    ForkLost { log: DatabaseLog, durable: Checkpoint, child: Uuid, birth_time: Timestamp, custody_edep: Option<u64>, terms: rtdb_history::lineage::BirthTerms, reply: Reply<(ColdImage, RootBasis)> },
    ResolveRestoreTime { log: DatabaseLog, observed: HeadObservation, time: Timestamp, reply: Reply<TerminalCut> },
    RecordedHeadRestore { log: DatabaseLog, retry: [u8; 32], reply: Reply<Option<RecordedHeadRestore>> },
    RecordedRestore { log: DatabaseLog, retry: [u8; 32], reply: Reply<Option<RecordedRestore>> },
    RestoreColdCut {
        custody_edep: Option<u64>,
        standing: Option<crate::JudgedStanding>,
        log: DatabaseLog,
        to: TerminalCut,
        expected: HeadVersion,
        scope: RestoreScopeChange,
        reply: Reply<(Versioned<Head>, Option<RecordedRestore>)>,
    },
    SettleStandingRestore { log: DatabaseLog, standing: Option<crate::JudgedStanding>, reply: Reply<Option<RecordedRestore>> },
    GiveUpLostRestore { log: DatabaseLog, evidence: logkeeper_contract::LossEvidence, reply: Reply<bool> },
    GiveUpRefusedRestore { log: DatabaseLog, retry: [u8; 32], reply: Reply<bool> },
    RestoreCold { log: DatabaseLog, time: Timestamp, expected: HeadVersion, reply: Reply<(Versioned<Head>, Restored)> },
    RecordedCensusAt { time: Option<Timestamp>, reply: Reply<(Aggregate, Timestamp)> },
    ConfirmRecordedMasks { recorded: u64, reply: Reply<bool> },
    RetentionFloor { witnessed: Option<rtdb_value::lapse::WitnessedLower>, reply: Reply<RestorableFloor> },
}

/// Typed control operations that wait for any in-flight flush cut upload to finish before running.
pub(super) enum AfterCutControl {
    ExpireIndexStage { permit: MaintenancePermit, reply: Reply<Receipt> },
    RedeemConflict {
        epoch: u64,
        conflict: rtdb_typed::reservation::AfterConflict,

        deadline: Timestamp,
        reply: Reply<rtdb_typed::reservation::Grant>,
    },
    StagePart {
        admission: PublicationAdmission,
        id: PublicationId,
        key: PartKey,
        expected: Option<[u8; 32]>,
        body: StoredPartBody,
        /// The labels that the caller may write.
        visibility: DecisionVisibility,
        reply: Reply<StagedPart>,
    },
    PublishParts {
        admission: PublicationAdmission,
        requirement: CommitRequirement,
        id: PublicationId,
        manifest: [u8; 32],
        tail: Option<Part>,
        within: Option<HistoryWindow>,
        visibility: DecisionVisibility,
        /// The reservation turn the assembled decision is ordered by (SHARD-v2 R40).
        turn: rtdb_typed::reservation::Turn,
        require_turn_support: bool,
        custody_edep: Option<u64>,
        write_admission: Option<rtdb_domain::admission::WriteAdmission>,
        generation_lease: Option<rtdb_typed::generation_floor::GenerationLease>,
        adoption: rtdb_typed::erase::binding::AdoptionEvidence,
        /// The closed units that the publication looked up in its earlier rounds.
        looked_up: Arc<OwnAnswers>,
        reply: super::asked::Deciding<Reply<(Receipt, Option<rtdb_log::sealed_frame::SealedFrame>)>>,
    },
    AbandonParts {
        admission: PublicationAdmission,
        id: PublicationId,
        manifest: [u8; 32],
        reply: Reply<u64>,
    },
    AdapterHandoff { from_epoch: Option<u64>, reply: Reply<AdapterHandoff> },
    Withdraw(Reply<Option<Withdrawn>>),
    ParkCold { certify: Option<Arc<dyn crate::CertifyPark>>, reply: Reply<ColdParked> },
    ForkImage {
        child: Uuid,
        from: ForkFrom,
        window: Option<Duration>,
        selection: Option<(ForkFilter, Cut)>,
        staging: Option<WritingForkStaging>,
        terms: rtdb_history::lineage::BirthTerms,
        reply: Reply<ColdImage>,
    },
    ForkRoot { child: Uuid, from: ForkFrom, reply: Reply<ChildBasis> },
    PinForkRoot { time: Timestamp, reply: Reply<PinnedRoot> },
    RetainedRoot { at: Option<u64>, reply: Reply<(u64, [u8; 32])> },
    RestoreTo { time: Timestamp, reply: Reply<Restored> },
    ForkScan(Reply<Option<ForkScan>>),
    MaterializeFork(Box<MaterializedFork>, Reply<()>),
    JobCheckpoint(Reply<Option<JobCheckpoint>>),
    InstallJobRoot(Box<JobRootImage>, Reply<Option<(AppendAuthority, SegmentScan)>>),
    DropJobSegments(AppendAuthority, Box<SegmentEvidence>, Reply<()>),
}

/// A linearizable read confirmed under the serving writer's head lease instead of a fresh Logkeeper round.
/// Each reply is `None` when the lease no longer holds as the actor reaches the read, and the caller then confirms the
/// same read through a fresh round.
pub(super) enum LeasedRead {
    Confirm(Reply<Option<Lsn>>),
    CertifyReadIndex { scope: Option<rtdb_typed::read::ReadIndexScope>, reply: Reply<Option<super::super::ReadIndex>> },
    PlannedHead(Reply<Option<(HeadState, rtdb_fold_core::erasure::LedgerMark)>>),
}

impl LeasedRead {
    async fn execute(self, db: &mut WriterCore, status: &Observations) {
        match self {
            Self::Confirm(reply) => {
                let result = db.seat_lifecycle().confirm_leased().await.map(|read| read.map(|read| Lsn(read.through())));
                finish(db, status, reply, result);
            }
            Self::CertifyReadIndex { scope, reply } => {
                let result = db.seat_lifecycle().certify_leased_read_index(scope).await;
                finish(db, status, reply, result);
            }
            Self::PlannedHead(reply) => {
                let result = async {
                    let mut seat = db.seat_lifecycle();
                    let Some(read) = seat.confirm_leased().await? else { return Ok(None) };
                    seat.confirmed_head(read).map(Some)
                }
                .await;
                finish(db, status, reply, result);
            }
        }
    }
}

fn finish<T>(db: &WriterCore, status: &Observations, reply: Reply<T>, result: Result<T>) {
    status.publish(db);
    let _ = reply.send(result);
}

fn send_reply<T>(reply: Reply<T>, result: Result<T>) {
    let _ = reply.send(result);
}

impl WriterControl {
    pub(super) async fn execute(self, db: &mut WriterCore, status: &Observations) {
        let Some(ctrl) = self.execute_group_1(db, status).await else { return };
        let Some(ctrl) = ctrl.execute_group_2(db, status).await else { return };
        let Some(ctrl) = ctrl.execute_group_3(db, status).await else { return };
        ctrl.execute_group_4(db, status).await;
    }

    async fn execute_group_1(self, db: &mut WriterCore, status: &Observations) -> Option<Self> {
        let ctrl = self.exec_job_and_reads(db, status).await?;
        let ctrl = ctrl.exec_planned_and_status(db, status).await?;
        let ctrl = ctrl.exec_head_and_custody(db, status).await?;
        ctrl.exec_follower_and_erase(db, status).await
    }

    async fn execute_group_2(self, db: &mut WriterCore, status: &Observations) -> Option<Self> {
        let ctrl = self.exec_adapter_seals(db, status).await?;
        let ctrl = ctrl.exec_cut_openings_and_pins(db, status).await?;
        let ctrl = ctrl.exec_reactions(db, status).await?;
        ctrl.exec_erasure_and_seat_ops(db, status).await
    }

    async fn execute_group_3(self, db: &mut WriterCore, status: &Observations) -> Option<Self> {
        let ctrl = self.exec_window_and_masks(db, status).await?;
        let ctrl = ctrl.exec_restore_points_and_due(db, status).await?;
        let ctrl = ctrl.exec_pins_and_open(db, status).await?;
        ctrl.exec_seat_controls(db, status).await
    }

    async fn execute_group_4(self, db: &mut WriterCore, status: &Observations) {
        let Some(ctrl) = self.exec_refresh_and_roots(db, status).await else { return };
        let Some(ctrl) = ctrl.exec_fork_births(db, status).await else { return };
        let Some(ctrl) = ctrl.exec_restore_queries(db, status).await else { return };
        let Some(ctrl) = ctrl.exec_restore_mutations(db, status).await else { return };
        ctrl.exec_census_and_retention(db, status).await;
    }

    async fn exec_job_and_reads(self, db: &mut WriterCore, status: &Observations) -> Option<Self> {
        match self {
            Self::PublicationBasis(reply) => send_reply(reply, db.flush_read().publication_basis()),
            Self::JobRoot(reply) => {
                let result = db.flush_read().job_root_leased().await;
                finish(db, status, reply, result);
            }
            Self::UploadDeadline(reply) => {
                let result = db.flush_read().upload_lease_expires().await;
                finish(db, status, reply, result);
            }
            Self::RenewUploads { root, planned, reply } => {
                let result = db.flush_read().renew_job_uploads(&root, &planned).await;
                finish(db, status, reply, result);
            }
            Self::UploadsHeld { expires, reply } => {
                let result = db.flush_read().has_upload_lease_margin(expires).await;
                finish(db, status, reply, result);
            }
            Self::RetirementOwners(reply) => {
                let result = db.flush_read().retirement_owners_leased().await;
                finish(db, status, reply, result);
            }
            other => return Some(other),
        }
        None
    }

    async fn exec_planned_and_status(self, db: &mut WriterCore, status: &Observations) -> Option<Self> {
        match self {
            Self::ConfirmRead { cut, reply } => {
                let result = db.seat_lifecycle().confirm_cut(cut).await.map(|read| Lsn(read.through()));
                finish(db, status, reply, result);
            }
            Self::Leased(read) => read.execute(db, status).await,
            Self::CertifyReadIndex { cut, scope, reply } => {
                let result = db.seat_lifecycle().certify_read_index(cut, scope).await;
                finish(db, status, reply, result);
            }
            Self::PlannedHead { cut, reply } => {
                let database = db;
                let result = async {
                    if !matches!(database.role(), Role::Writer(_)) {
                        return Err(no_writer());
                    }
                    let mut seat = database.seat_lifecycle();
                    let read = seat.confirm_cut(cut).await?;
                    seat.confirmed_head(read)
                }.await;
                finish(database, status, reply, result);
            }
            other => return Some(other),
        }
        None
    }

    async fn exec_replayed_head(db: &mut WriterCore) -> Result<(Version, HeadState)> {
        db.refresh().await?;
        // This seat has no older cut to answer at, and only a writer can publish the erase.
        if let Some(erase) = db.unread_erase() {
            return Err(Anomaly::from_code(crate::errors::ERASE_UNFINISHED, format!(
                "The committed erase at {erase} is not published yet, so this head would show the rows it took. Repeat the read")));
        }
        let state = db.require_prefix()?;
        let version = state.stream.version(state.head)?;
        Ok((version, state.capture_basis(db.applied_head()?)?))
    }

    async fn exec_head_and_custody(self, db: &mut WriterCore, status: &Observations) -> Option<Self> {
        match self {
            Self::TxStatusAt { key, namespace, anchor, wanted, reply } => {
                let result = db.writes().anchored_receipt(&key, namespace, anchor, wanted).await;
                finish(db, status, reply, result);
            }
            Self::TxStatusScoped { key, labels, receipt_namespace, reply } => {
                let result = db.writes().tx_status_scoped(&key, WriteAuthority { labels: Some(&labels), receipt_namespace }).await;
                finish(db, status, reply, result);
            }
            Self::PinRead { at, reply } => finish(db, status, reply, db.pin_read(at)),
            Self::AnswerCustody { capture, reply } => finish(db, status, reply, capture(db)),
            Self::AppliedHead(reply) => {
                let result = async {
                    db.read_erases_once().await?;
                    db.require_prefix()?.capture_basis(db.applied_head()?)
                }.await;
                finish(db, status, reply, result);
            }
            Self::AuthenticatedHeadMeta(reply) => {
                let result = db.durable_transactions().map(|state| Arc::clone(&state.head().meta));
                finish(db, status, reply, result);
            }
            other => return Some(other),
        }
        None
    }

    async fn exec_erase_inflight(
        db: &mut WriterCore, held: rtdb_value::coord::Cut, restore: Option<Version>,
    ) -> Result<(Arc<DbHead>, Option<Timestamp>, Option<rtdb_log::KeeperTime>)> {
        db.refresh_for_delivery().await?;
        let head = db.applied_head()?;
        let own = head.erases_since(held, restore)?;
        let erasure = db.erasure();
        let mut earliest: Option<Timestamp> = None;
        for (position, admitted) in own {
            let deadline = erasure.recorded_deadline(position, admitted).await?;
            earliest = Some(earliest.map_or(deadline, |held| held.min(deadline)));
        }
        Ok((Arc::clone(&head.meta), earliest, db.keeper_time_source()))
    }

    async fn exec_follower_and_erase(self, db: &mut WriterCore, status: &Observations) -> Option<Self> {
        match self {
            Self::ReplayedHead(reply) => {
                let result = Self::exec_replayed_head(db).await;
                finish(db, status, reply, result);
            }
            Self::AssignFollower { owner, reply } => {
                let result = db.open_replica_follower(&owner).await;
                finish(db, status, reply, result);
            }
            Self::EraseInflight { held, restore, reply } => {
                let result = Self::exec_erase_inflight(db, held, restore).await;
                finish(db, status, reply, result);
            }
            Self::KeeperTime(reply) => {
                let result = db.keeper_time_source().ok_or_else(rtdb_log::no_writer);
                finish(db, status, reply, result);
            }
            Self::AdapterWriter(reply) => {
                let result = db.writes().adapter_writer().await;
                finish(db, status, reply, result);
            }
            Self::AdapterTipSeal(reply) => {
                let result = db.write_view().committed_tip().await;
                finish(db, status, reply, result);
            }
            other => return Some(other),
        }
        None
    }

    async fn exec_read_cut_opening(
        db: &mut WriterCore, position: u64, parked: Option<Box<DatabaseLog>>,
    ) -> Result<Option<crate::cut_evidence::CutOpening>> {
        let view = db.write_view();
        match ports_step::cut_opening_source(parked.is_some()) {
            ports_step::CutOpeningSource::Parked => match &parked {
                Some(log) => view.read_parked_cut_opening(position, log).await,
                None => view.read_cut_opening(position).await,
            },
            ports_step::CutOpeningSource::Live => view.read_cut_opening(position).await,
        }
    }

    async fn exec_adapter_seals(self, db: &mut WriterCore, status: &Observations) -> Option<Self> {
        match self {
            Self::ReopenAdapterFrame { receipt, requirement, reply } => {
                let result = db.write_view().reopen_adapter_frame(&receipt, requirement).await.map_err(Anomaly::from);
                finish(db, status, reply, result);
            }
            Self::ExactSeal { position, reply } => {
                let result = db.write_view().exact_seal(position).await;
                finish(db, status, reply, result);
            }
            Self::AdapterCutEvidence { position, reply } => {
                let result = db.write_view().adapter_cut_evidence(position).await;
                finish(db, status, reply, result);
            }
            Self::ReadCutOpening { position, parked, reply } => {
                let result = Self::exec_read_cut_opening(db, position, parked).await;
                finish(db, status, reply, result);
            }
            Self::PositionHolder { position, reply } => {
                let result = db.write_view().position_holder(position).await;
                finish(db, status, reply, result);
            }
            other => return Some(other),
        }
        None
    }

    async fn exec_cut_openings_and_pins(self, db: &mut WriterCore, status: &Observations) -> Option<Self> {
        match self {
            Self::BirthsFrom { issuer, reply } => {
                let result = db.write_view().births_from(issuer).await;
                finish(db, status, reply, result);
            }
            Self::RequireScopeInPool { writer_epoch, pool, reply } => {
                let result = db.require_scope_in_pool(writer_epoch, pool.as_deref()).await;
                finish(db, status, reply, result);
            }
            Self::HoldFeed { name, after, until, class, terms, reply } => {
                let result = db.forks().pin_feed(&name, after, until, class, terms).await;
                finish(db, status, reply, result);
            }
            Self::UpdateCursorPin { name, command, reply } => {
                let result = db.forks().update_cursor_pin(name, command).await;
                finish(db, status, reply, result);
            }
            Self::EraseSite(reply) => finish(db, status, reply, Ok(db.erasure().erase_site())),
            other => return Some(other),
        }
        None
    }

    async fn exec_reactions(self, db: &mut WriterCore, _status: &Observations) -> Option<Self> {
        match self {
            Self::OpenReactionLane { address, principal, guard, reply } => {
                send_reply(reply, db.open_reaction_lane(&address, principal, guard).await);
            }
            Self::LookupReactionLayout { id, principal, reply } => {
                send_reply(reply, db.lookup_reaction_layout(id, principal).await);
            }
            Self::ReactionLaneForFiring { firing, principal, reply } => {
                send_reply(reply, db.reaction_lane_for_firing(&firing, principal).await);
            }
            Self::MemberStart { wake, principal, reply } => {
                send_reply(reply, db.member_start(&wake, principal).await);
            }
            Self::RequireDeclaredKeyHistory { table, key, predecessor, reply } => {
                send_reply(reply, db.require_declared_key_history(&table, &key, predecessor).await);
            }
            other => return Some(other),
        }
        None
    }

    async fn exec_erasure_and_seat_ops(self, db: &mut WriterCore, status: &Observations) -> Option<Self> {
        match self {
            Self::ReadMasks(reply) => { let r = db.erasure().read_masks().await; finish(db, status, reply, r); }
            Self::ObserveHead(reply) => { let r = db.seat_status().observe_head().await; finish(db, status, reply, r); }
            Self::Roll(reply) => {
                let result = db.seat_lifecycle().roll().await;
                finish(db, status, reply, result);
            }
            Self::SealParked { parked, standing, reply } => {
                let r = db.seat_lifecycle().seal_parked_under(parked, standing).await;
                finish(db, status, reply, r);
            }
            Self::RestoreCapTime { version, reply } => {
                let result = db.fork_history().restore_cap_time(version).await;
                finish(db, status, reply, result);
            }
            Self::RaiseFloor { requested, reply } => { let r = db.raise_floor(requested).await; finish(db, status, reply, r); }
            other => return Some(other),
        }
        None
    }

    async fn exec_window_and_masks(self, db: &mut WriterCore, status: &Observations) -> Option<Self> {
        match self {
            Self::SetHistoryWindow { window, reply } => { let r = db.set_history_window(window).await; finish(db, status, reply, r); }
            Self::EditCensusRegister { declaration, reply } => { let r = db.edit_census_register(declaration).await; finish(db, status, reply, r); }
            Self::ApplyLineageMasks(reply) => { let r = db.apply_lineage_masks().await; finish(db, status, reply, r); }
            Self::FinishErases(reply) => { let r = db.erasure_work().finish_erases().await; finish(db, status, reply, r); }
            Self::SettleHoldLease(reply) => { let r = db.settle_hold_lease().await; finish(db, status, reply, r); }
            Self::SettleLeftHold(reply) => { let r = db.settle_left_family_hold().await; finish(db, status, reply, r); }
            other => return Some(other),
        }
        None
    }

    async fn exec_due_report(db: &mut WriterCore, disposition: Disposition) -> Result<(ReportPosition, DueSet)> {
        if disposition == Disposition::Serving && let Err(error) = db.read_erases_once().await {
            tracing::warn!(database = %db.options.database, code = %error.code,
                "The erase ledgers were not read for a due report, which therefore counts an unfinished erase");
        }
        db.erasure().due_report(false, disposition).await
    }

    async fn exec_restore_points_and_due(self, db: &mut WriterCore, status: &Observations) -> Option<Self> {
        match self {
            Self::RestorePoints(reply) => {
                let result = async {
                    let range = db.fork_history().restorable_range().await?;
                    let last_commit = db.require_prefix()?.transactions.head().cut().basis.version();
                    Ok((db.history_floor()?, db.history_window()?, range, last_commit))
                }.await;
                finish(db, status, reply, result);
            }
            Self::HistoryFloor(reply) => finish(db, status, reply, db.history_floor()),
            Self::DueReport { disposition, reply } => {
                let result = Self::exec_due_report(db, disposition).await;
                finish(db, status, reply, result);
            }
            Self::ReclaimKeys(reply) => { let r = db.erasure_work().reclaim_keys().await; finish(db, status, reply, r); }
            Self::ReplaceDamagedRoot { damaged, reply } => {
                let r = db.erasure_work().replace_damaged_root(damaged).await;
                finish(db, status, reply, r);
            }
            Self::SettledHead(reply) => { let r = db.write_view().settled_frame().await; finish(db, status, reply, r); }
            other => return Some(other),
        }
        None
    }

    async fn exec_release_pin(db: &mut WriterCore, status: &Observations, name: &str, reply: oneshot::Sender<Result<()>>) {
        // Once queued, the writer owns the close even if the RPC
        // disappears. Publish the observation before answering.
        let result = db.forks().release_pin(name).await;
        status.publish(db);
        if let Err(Err(error)) = reply.send(result) {
            tracing::warn!(code = %error.code, "Unobserved pin release failed");
        }
    }

    async fn exec_pins_and_open(self, db: &mut WriterCore, status: &Observations) -> Option<Self> {
        match self {
            Self::PinTime { name, time, expires, reply } => {
                let r = db.forks().pin_time(&name, time, expires).await;
                finish(db, status, reply, r);
            }
            Self::ReleasePin { name, reply } => Self::exec_release_pin(db, status, &name, reply).await,
            Self::RefusePinRequest { transaction_key, reply } => {
                let r = db.forks().refuse_pin_request(&transaction_key).await;
                finish(db, status, reply, r);
            }
            Self::Look { log, head, reply } => { let r = db.seat_lifecycle().look(*log, *head).await; finish(db, status, reply, r); }
            Self::OpenWriter { won, reply } => { let r = db.seat_lifecycle().open_writer(*won).await; finish(db, status, reply, r); }
            Self::OpenWriterWithGrant { won, grant, reply } => {
                let r = db.seat_lifecycle().open_writer_with_grant(*won, grant).await;
                finish(db, status, reply, r);
            }
            other => return Some(other),
        }
        None
    }

    async fn exec_seat_controls(self, db: &mut WriterCore, status: &Observations) -> Option<Self> {
        match self {
            Self::TxStatus { key, reply } => {
                let result = db.writes().tx_status(&key).await;
                finish(db, status, reply, result);
            }
            Self::SeatGrant(reply) => { let r = Ok(db.seat_lifecycle().seat_grant()); finish(db, status, reply, r); }
            Self::Tenure { epoch, reply } => { let r = db.seat_status().tenure(epoch).await; finish(db, status, reply, r); }
            Self::Restrict { narrowing, reply } => { let r = db.seat_lifecycle().restrict(narrowing); finish(db, status, reply, r); }
            Self::SettleEquivocation(reply) => finish(db, status, reply, Ok(())),
            Self::ReadFresh { probe, reply } => {
                db.seat_lifecycle().read_fresh(probe);
                finish(db, status, reply, Ok(()));
            }
            other => return Some(other),
        }
        None
    }

    async fn exec_refresh_and_roots(self, db: &mut WriterCore, status: &Observations) -> Option<Self> {
        match self {
            Self::Refresh(reply) => { let r = db.refresh().await; finish(db, status, reply, r); }
            Self::LoadBirthRoot(reply) => { let r = db.forks().load_birth_root().await; finish(db, status, reply, r); }
            Self::LoadNewestRoot(reply) => { let r = db.forks().load_newest_root().await; finish(db, status, reply, r); }
            Self::DropParkedHistory { log, segment, coverage, reply } => {
                let r = db.write_view().drop_parked_history(&log, &segment, &coverage).await;
                finish(db, status, reply, r);
            }
            Self::PendingLineageMasks(reply) => { let r = db.pending_lineage_masks().await; finish(db, status, reply, r); }
            other => return Some(other),
        }
        None
    }

    async fn exec_fork_births(self, db: &mut WriterCore, status: &Observations) -> Option<Self> {
        match self {
            Self::ColdForkPoint { child, from, reply } => {
                let r = db.forks().cold_fork_point(child, from).await;
                finish(db, status, reply, r);
            }
            Self::FilteredBirth { child, origin, window, filter, cut, staging, terms, reply } => {
                let result = db.forks().filtered_birth(child, &origin, window, &filter, cut, staging.as_ref(), terms).await;
                finish(db, status, reply, result);
            }
            Self::SharedBirth { child, origin, window, staging, terms, reply } => {
                let result = db.forks().shared_birth(child, &origin, window, staging.as_ref(), terms).await;
                finish(db, status, reply, result);
            }
            Self::ForkLost { log, durable, child, birth_time, custody_edep, terms, reply } => {
                let result = db.forks().fork_lost(&log, &durable, child, birth_time, custody_edep, terms).await;
                finish(db, status, reply, result);
            }
            other => return Some(other),
        }
        None
    }

    async fn exec_restore_queries(self, db: &mut WriterCore, status: &Observations) -> Option<Self> {
        match self {
            Self::ResolveRestoreTime { log, observed, time, reply } => {
                let r = db.fork_history().resolve_restore_time(&log, &observed, time).await;
                finish(db, status, reply, r);
            }
            Self::RecordedHeadRestore { log, retry, reply } => {
                let r = db.fork_history().visible_stamped_head(&log, retry).await;
                finish(db, status, reply, r);
            }
            Self::RecordedRestore { log, retry, reply } => {
                let r = db.fork_history().visible_restore(&log, retry).await;
                finish(db, status, reply, r);
            }
            Self::RestoreColdCut { log, to, expected, scope, custody_edep, standing, reply } => {
                let result = db.forks().restore_cold_cut(&log, to, expected, scope, custody_edep, standing).await;
                finish(db, status, reply, result);
            }
            other => return Some(other),
        }
        None
    }

    async fn exec_restore_mutations(self, db: &mut WriterCore, status: &Observations) -> Option<Self> {
        match self {
            Self::SettleStandingRestore { log, standing, reply } => {
                let r = db.forks().settle_standing_restore(&log, standing).await;
                finish(db, status, reply, r);
            }
            Self::GiveUpLostRestore { log, evidence, reply } => {
                let r = db.forks().give_up_lost_restore(&log, &evidence).await;
                finish(db, status, reply, r);
            }
            Self::GiveUpRefusedRestore { log, retry, reply } => {
                let r = db.forks().give_up_refused_restore(&log, retry).await;
                finish(db, status, reply, r);
            }
            Self::RestoreCold { log, time, expected, reply } => {
                let r = db.forks().restore_cold(&log, time, expected).await;
                finish(db, status, reply, r);
            }
            other => return Some(other),
        }
        None
    }

    async fn exec_census_and_retention(self, db: &mut WriterCore, status: &Observations) {
        match self {
            Self::RecordedCensusAt { time, reply } => { let r = db.recorded_census_at(time).await; finish(db, status, reply, r); }
            Self::ConfirmRecordedMasks { recorded, reply } => {
                let r = db.confirm_recorded_masks(recorded).await;
                finish(db, status, reply, r);
            }
            Self::RetentionFloor { witnessed, reply } => {
                let r = db.fork_history().retention_floor(witnessed).await;
                finish(db, status, reply, r);
            }
            _ => {}
        }
    }
}

impl AfterCutControl {
    pub(super) async fn execute(self, db: &mut WriterCore, status: &Observations) {
        let Some(ctrl) = self.exec_publications(db, status).await else { return };
        let Some(ctrl) = ctrl.exec_lifecycle(db, status).await else { return };
        let Some(ctrl) = ctrl.exec_forks_and_restore(db, status).await else { return };
        ctrl.exec_jobs(db, status).await;
    }

    async fn exec_publications(self, db: &mut WriterCore, status: &Observations) -> Option<Self> {
        match self {
            Self::ExpireIndexStage { permit, reply } => { let r = permit.execute(db).await; finish(db, status, reply, r); }
            Self::RedeemConflict { epoch, conflict, deadline, reply } => {
                let r = db.redeem_local_conflict(epoch, conflict, deadline).await;
                finish(db, status, reply, r);
            }
            Self::StagePart { admission, id, key, expected, body, visibility, reply } => {
                let staging_limit = db.options.staging_stock_bytes;
                let result = db.stage_stored_part(admission, &id, key, expected, body, staging_limit, &visibility).await;
                finish(db, status, reply, result);
            }
            Self::PublishParts { admission, requirement, id, manifest, tail, within, visibility, turn, require_turn_support, custody_edep, write_admission, generation_lease, adoption, looked_up, reply } => {
                let result = async {
                    let receipt = db.publish_publication_ordered(admission, &id, manifest, tail.as_ref(), within, visibility, turn, require_turn_support, custody_edep, write_admission, generation_lease, adoption, Some(looked_up)).await?;
                    // The publication seals its receipt as a typed submit's (SHARD-v2 R37).
                    db.write_view().submit_seal(receipt, requirement).await.map_err(Anomaly::from)
                }.await;
                finish(db, status, reply.into_reply(), result);
            }
            Self::AbandonParts { admission, id, manifest, reply } => {
                let r = db.abandon_publication(admission, &id, manifest).await;
                finish(db, status, reply, r);
            }
            other => return Some(other),
        }
        None
    }

    #[allow(clippy::too_many_arguments)]
    async fn exec_fork_image(
        db: &mut WriterCore,
        child: Uuid,
        from: ForkFrom,
        window: Option<Duration>,
        selection: Option<(ForkFilter, Cut)>,
        staging: Option<WritingForkStaging>,
        terms: rtdb_history::lineage::BirthTerms,
    ) -> Result<ColdImage> {
        let mut forks = db.forks();
        let origin = forks.fork_root(child, from).await?;
        let window = match window { Some(window) => window, None => origin.point.window };
        match ports_step::fork_birth_kind(selection.is_some()) {
            ports_step::ForkBirthKind::Filtered => match selection {
                Some((filter, cut)) => forks.filtered_birth(child, &origin, window, &filter, cut, staging.as_ref(), terms).await,
                None => forks.shared_birth(child, &origin, window, staging.as_ref(), terms).await,
            },
            ports_step::ForkBirthKind::Shared => forks.shared_birth(child, &origin, window, staging.as_ref(), terms).await,
        }
    }

    async fn exec_lifecycle(self, db: &mut WriterCore, status: &Observations) -> Option<Self> {
        match self {
            Self::AdapterHandoff { from_epoch, reply } => {
                let r = db.seat_lifecycle().adapter_handoff(from_epoch).await;
                finish(db, status, reply, r);
            }
            Self::Withdraw(reply) => { let r = Ok(db.seat_lifecycle().withdraw().await); finish(db, status, reply, r); }
            Self::ParkCold { certify, reply } => {
                let r = db.seat_lifecycle().park_cold_with(certify.as_deref()).await;
                finish(db, status, reply, r);
            }
            Self::ForkImage { child, from, window, selection, staging, terms, reply } => {
                let result = Self::exec_fork_image(db, child, from, window, selection, staging, terms).await;
                finish(db, status, reply, result);
            }
            other => return Some(other),
        }
        None
    }

    async fn exec_forks_and_restore(self, db: &mut WriterCore, status: &Observations) -> Option<Self> {
        match self {
            Self::ForkRoot { child, from, reply } => { let r = db.forks().fork_root(child, from).await; finish(db, status, reply, r); }
            Self::PinForkRoot { time, reply } => { let r = db.forks().fork_point(time).await; finish(db, status, reply, r); }
            Self::RetainedRoot { at, reply } => { let r = db.forks().retained_root(at).await; finish(db, status, reply, r); }
            Self::RestoreTo { time, reply } => { let r = db.forks().restore_to(time).await; finish(db, status, reply, r); }
            other => return Some(other),
        }
        None
    }

    async fn exec_jobs(self, db: &mut WriterCore, status: &Observations) {
        match self {
            Self::ForkScan(reply) => send_reply(reply, db.flush_writer().fork_scan()),
            Self::MaterializeFork(prepared, reply) => { let r = db.flush_writer().materialize_fork(*prepared).await; finish(db, status, reply, r); }
            Self::JobCheckpoint(reply) => { let r = db.flush_writer().job_checkpoint().await; finish(db, status, reply, r); }
            Self::DropJobSegments(epoch, evidence, reply) => {
                let r = db.flush_writer().drop_prepared_segments(epoch, *evidence).await;
                finish(db, status, reply, r);
            }
            Self::InstallJobRoot(image, reply) => { let r = db.flush_writer().install_job_root(*image).await; finish(db, status, reply, r); }
            _ => {}
        }
    }
}

impl WriterHandle {
    /// Stage an admitted part between append groups under the adapter's writer binding. The part is encoded and read back
    /// here, on the caller's task, so its size does not hold the writer.
    pub async fn stage_publication_part(
        &self, admission: PublicationAdmission, id: PublicationId, key: PartKey, expected: Option<[u8; 32]>,
        part: Part, visibility: DecisionVisibility,
    ) -> Result<StagedPart> {
        let looked_up = Arc::new(OwnAnswers::new(&self.memory));
        let body = crate::publication::stored_body(part)?.with_looked_up(Arc::clone(&looked_up));
        let mut reordering = super::Reordering::new(super::binding_caller_end(None, admission.grant));
        loop {
            let mut applied = self.watch_applied();
            let result = self.call_keyed(|reply| AfterCutControl::StagePart {
                admission, id: id.clone(), key: key.clone(), expected, body: body.clone(),
                visibility: visibility.clone(), reply,
            }).await;
            match result {
                Err(error) if error.code == rtdb_tx::errors::BINDING_REPLAN => {
                    self.reorder(&mut reordering, &mut applied, error).await?;
                }
                Err(error) if super::Reordering::looks_up(&error) => self.look_up(&mut reordering, &looked_up, error).await?,
                result => return result,
            }
        }
    }

    /// Decide a manifest as one ordered submission and return its receipt with the frame that proves it.
    pub async fn publish_publication(
        &self, admission: PublicationAdmission, id: PublicationId, manifest: [u8; 32], tail: Option<Part>,
        within: Option<HistoryWindow>, visibility: DecisionVisibility,
    ) -> Result<(Receipt, Option<rtdb_log::sealed_frame::SealedFrame>)> {
        self.publish_publication_ordered(admission, id, manifest, tail, within, visibility, Default::default()).await
    }

    /// [`Self::publish_publication`] under the caller's reservation `turn` (SHARD-v2 R40, K1): the decision that assembles the
    /// staged parts is ordered by the database's one reservation book like any turn-bearing decision, and settles the turn with
    /// its receipt. A publication that yields to an earlier live turn whose footprint it would change holds no effect and is
    /// ordered again once that turn ends or lapses, as a submission is. The default turn orders as [`Self::publish_publication`].
    pub async fn publish_publication_ordered(
        &self, admission: PublicationAdmission, id: PublicationId, manifest: [u8; 32], tail: Option<Part>,
        within: Option<HistoryWindow>, visibility: DecisionVisibility, turn: rtdb_typed::reservation::Turn,
    ) -> Result<(Receipt, Option<rtdb_log::sealed_frame::SealedFrame>)> {
        self.publish_publication_with_edep(admission, CommitRequirement::Standard, id, manifest, tail, within, visibility, turn, false, None, None, None, None).await
    }

    /// Orders Publish with the client stamp committed into the manifest's decision.
    /// Hosted requests for a dedicated turn require its configured support on fresh ordering.
    pub async fn publish_publication_with_edep(
        &self, admission: PublicationAdmission, requirement: CommitRequirement, id: PublicationId, manifest: [u8; 32], tail: Option<Part>,
        within: Option<HistoryWindow>, visibility: DecisionVisibility, turn: rtdb_typed::reservation::Turn,
        require_turn_support: bool, custody_edep: Option<u64>,
        write_admission: Option<rtdb_domain::admission::WriteAdmission>,
        generation_lease: Option<rtdb_typed::generation_floor::GenerationLease>,
        descendant_reader: Option<Arc<dyn rtdb_typed::erase::binding::DescendantBindingReader>>,
    ) -> Result<(Receipt, Option<rtdb_log::sealed_frame::SealedFrame>)> {
        use crate::erasure::{ProbeProgress, ProbeRound};

        let mut reordering = super::Reordering::new(super::binding_caller_end(within, admission.grant));
        let mut probes = ProbeRound::new(descendant_reader);
        let looked_up = Arc::new(OwnAnswers::new(&self.memory));
        loop {
            let mut applied = self.watch_applied();
            let result = self.call_publication(|reply| AfterCutControl::PublishParts {
                admission, requirement, id: id.clone(), manifest, tail: tail.clone(), within, visibility: visibility.clone(),
                turn: turn.clone(), require_turn_support, custody_edep, write_admission: write_admission.clone(),
                generation_lease: generation_lease.clone(), adoption: probes.evidence(),
                looked_up: Arc::clone(&looked_up), reply,
            }).await;
            match result {
                Err(error) if super::Reordering::looks_up(&error) => self.look_up(&mut reordering, &looked_up, error).await?,
                Err(error) => self.reorder(&mut reordering, &mut applied, error).await?,
                Ok((receipt, exact)) => match probes.after_refusal(&receipt).await? {
                    ProbeProgress::Return => return Ok((receipt, exact)),
                    ProbeProgress::Retry => reordering.probe_round()?,
                },
            }
        }
    }

    /// Release a manifest under the same queue and writer binding used for Stage.
    pub async fn abandon_publication(
        &self, admission: PublicationAdmission, id: PublicationId, manifest: [u8; 32],
    ) -> Result<u64> {
        self.call_keyed(|reply| AfterCutControl::AbandonParts { admission, id, manifest, reply }).await
    }

    /// Redeem a deciding conflict under the same writer binding that returned it.
    pub async fn redeem_reservation_conflict(
        &self, epoch: u64, conflict: rtdb_typed::reservation::AfterConflict,
        deadline: Timestamp,
    ) -> Result<rtdb_typed::reservation::Grant> {
        self.call_after_cut(|reply| AfterCutControl::RedeemConflict {
            epoch, conflict, deadline, reply,
        }).await
    }

    async fn call_control<T>(&self, control: impl FnOnce(Reply<T>) -> WriterControl) -> Result<T> {
        let (reply, result) = oneshot::channel();
        self.answered(asked::boxed(reply, control, Submission::Control), result).await
    }

    pub(super) async fn call_after_cut<T>(&self, control: impl FnOnce(Reply<T>) -> AfterCutControl) -> Result<T> {
        let (reply, result) = oneshot::channel();
        self.refused_with_reason(self.answered(asked::boxed(reply, control, Submission::AfterCut), result).await)
    }

    /// [`Self::call_after_cut`] for a control with a key: where nobody compared the key, an earlier send may stand.
    async fn call_keyed<T>(&self, control: impl FnOnce(Reply<T>) -> AfterCutControl) -> Result<T> {
        let (reply, result) = oneshot::channel();
        self.refused_with_reason(self.answered(asked::keyed(reply, control, Submission::AfterCut), result).await)
    }

    /// [`Self::call_after_cut`] for the control that decides a publication: a lost answer leaves its outcome unknown.
    /// No other call can make the reply that such a control carries.
    async fn call_publication<T>(&self, control: impl FnOnce(asked::Deciding<Reply<T>>) -> AfterCutControl) -> Result<T> {
        let (reply, result) = oneshot::channel();
        self.refused_with_reason(self.answered(asked::decided(reply, control, Submission::AfterCut), result).await)
    }

    /// What is recorded under `key`. [`crate::errors::TRANSACTION_PENDING`] says that it is not settled, and asking again
    /// may never settle it: a caller that must know repeats the write under the same key.
    pub async fn tx_status(&self, key: &rtdb_value::retry_identity::RetryIdentity) -> Result<Receipt> {
        let key = key.clone();
        self.call_control(|reply| WriterControl::TxStatus { key, reply }).await
    }

    pub async fn anchored_receipt(
        &self, key: &rtdb_value::retry_identity::RetryIdentity, namespace: Option<[u8; 32]>, anchor: rtdb_value::id::Place, wanted: rtdb_tx::transact::ReceiptMatch,
    ) -> Result<Receipt> {
        let key = key.clone();
        self.call_control(|reply| WriterControl::TxStatusAt { key, namespace, anchor, wanted, reply }).await
    }

    pub async fn tx_status_scoped(&self, key: &rtdb_value::retry_identity::RetryIdentity, labels: &LabelScope, receipt_namespace: [u8; 32]) -> Result<Receipt> {
        let (key, labels) = (key.clone(), labels.clone());
        self.call_control(|reply| WriterControl::TxStatusScoped { key, labels, receipt_namespace, reply }).await
    }

    /// Pins the retention of a database of one shard at `at` and returns the state it reads there
    /// ([`WriterCore::pin_read`](super::super::WriterCore::pin_read)).
    pub async fn pin_read(&self, at: Version) -> Result<(super::super::read_pins::ReadPin, HeadState)> {
        self.call_control(|reply| WriterControl::PinRead { at, reply }).await
    }

    /// Captures the read side's answer custody from the seated runtime between its requests.
    /// The returned value owns its ports and does its I/O on the caller's task.
    pub async fn capture_answer_custody<T: Send + 'static>(
        &self, capture: fn(&super::super::WriterCore) -> Result<T>,
    ) -> Result<T> {
        let capture = Box::new(move |core: &super::super::WriterCore| {
            capture(core).map(|custody| Box::new(custody) as Box<dyn std::any::Any + Send>)
        });
        let custody = self.call_control(|reply| WriterControl::AnswerCustody { capture, reply }).await?;
        #[allow(clippy::expect_used, reason = "The capture above is the only one this request carries, and it boxes a `T`.")]
        let custody = custody.downcast::<T>().expect("the custody capture and its reply use the same type");
        Ok(*custody)
    }

    /// The whole applied head, for tests. A served row is read from a head a fresh admission masks.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn applied_head(&self) -> Result<HeadState> {
        self.call_control(WriterControl::AppliedHead).await
    }

    /// The parts in which the applied state differs from a replay of its own log. The replay runs on the caller's task.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn replay_differences(&self) -> Result<Vec<String>> {
        let (served, log, catalogs, retention) = self.capture_answer_custody(|core| {
            Ok((core.require_prefix()?.served(), core.db_log.clone(), core.catalogs().clone(), core.options.adapter_receipt_retention))
        }).await?;
        served.differences(&log, &catalogs, retention).await
    }

    pub async fn applied_frontier(&self) -> Result<rtdb_fold_persisted::AppliedFrontier> {
        Ok(self.call_control(WriterControl::AppliedHead).await?.frontier())
    }

    /// The leases of every staged index that the applied head defines ([`crate::due::standing_index_stages`]).
    pub async fn applied_index_stages(
        &self, buffers: &Arc<rtdb_unit_store::cache::BufferPool>, memory: &Arc<rtdb_budget::memory::MemoryBudget>,
    ) -> Result<Vec<rtdb_typed::model::IndexStageExpiry>> {
        let head = self.call_control(WriterControl::AppliedHead).await?;
        crate::due::standing_index_stages(&head, buffers, memory, head.cut()).await
    }

    /// Whether the applied head can hold a row that expires. It reads no row.
    pub async fn may_hold_expiring_rows(&self) -> Result<bool> {
        let head = self.call_control(WriterControl::AppliedHead).await?;
        let may_hold = super::super::expiry::expiry_indexes(&head).next().is_some();
        Ok(may_hold)
    }

    /// The census definitions of the applied head. They hold no row.
    pub async fn applied_census_register(&self) -> Result<rtdb_format::census::CensusRegister> {
        Ok(self.call_control(WriterControl::AppliedHead).await?.meta.census_register().clone())
    }

    /// The cut predecessor time and census floor of the applied head. They hold no row.
    pub async fn applied_census_floor(&self) -> Result<(Option<Timestamp>, Timestamp)> {
        let head = self.call_control(WriterControl::AppliedHead).await?;
        Ok((head.cut().predecessor_time(), head.meta.census_floor()))
    }

    /// The instant-series blocks of `table` the applied head holds, and the rows in them.
    pub async fn instant_block_counts(&self, table: &rtdb_value::id::TableRef) -> Result<(Version, usize, usize)> {
        let head = self.call_control(WriterControl::AppliedHead).await?;
        let blocks = || head.instant_series().series.iter()
            .filter(|(key, _)| key.table == *table).flat_map(|(_, store)| store.blocks());
        Ok((head.applied_version(), blocks().count(), blocks().map(|block| block.row_count).sum()))
    }

    pub(crate) async fn authenticated_head_meta(&self) -> Result<Arc<rtdb_fold_persisted::history::DbHead>> {
        self.call_control(WriterControl::AuthenticatedHeadMeta).await
    }

    pub async fn replayed_head(&self) -> Result<(Version, HeadState)> {
        self.call_control(WriterControl::ReplayedHead).await
    }

    pub async fn assign_follower(&self, owner: &Arc<()>) -> Result<super::super::FollowerSeed> {
        let owner = Arc::clone(owner);
        self.call_control(|reply| WriterControl::AssignFollower { owner, reply }).await
    }

    pub async fn erase_inflight(
        &self, held: rtdb_value::coord::Cut, restore: Option<Version>,
    ) -> Result<(Arc<DbHead>, Option<Timestamp>, Option<rtdb_log::KeeperTime>)> {
        self.call_control(|reply| WriterControl::EraseInflight { held, restore, reply }).await
    }

    /// Captures the log's verified clock; the keeper round runs on the caller's task.
    pub async fn keeper_time(&self) -> Result<rtdb_log::KeeperTime> {
        self.call_control(WriterControl::KeeperTime).await
    }

    pub async fn adapter_writer(&self) -> Result<AdapterWriter> {
        self.call_control(WriterControl::AdapterWriter).await
    }

    pub async fn adapter_handoff(&self, from_epoch: Option<u64>) -> Result<AdapterHandoff> {
        self.call_after_cut(|reply| AfterCutControl::AdapterHandoff { from_epoch, reply }).await
    }

    pub async fn adapter_tip_seal(&self) -> Result<Option<CommittedTip>> {
        self.call_control(WriterControl::AdapterTipSeal).await
    }

    /// Opens a retained Home decision after comparing the nominated receipt with the durable row.
    pub async fn reopen_adapter_frame(&self, receipt: Receipt, requirement: CommitRequirement) -> Result<Option<rtdb_log::sealed_frame::SealedFrame>> {
        self.call_control(|reply| WriterControl::ReopenAdapterFrame { receipt, requirement, reply }).await
    }

    pub async fn exact_seal(&self, position: u64) -> Result<Option<WriterSeal>> {
        self.call_control(|reply| WriterControl::ExactSeal { position, reply }).await
    }

    pub async fn adapter_exact_seal(&self, position: u64) -> Result<Option<WriterSeal>> {
        Ok(self.adapter_cut_evidence(position).await?.map(|frame| frame.witness))
    }

    pub async fn adapter_cut_evidence(&self, position: u64) -> Result<Option<rtdb_log::sealed_frame::SealedFrame>> {
        self.call_control(|reply| WriterControl::AdapterCutEvidence { position, reply }).await
    }

    pub async fn read_cut_opening(&self, position: u64) -> Result<Option<crate::cut_evidence::CutOpening>> {
        self.call_control(|reply| WriterControl::ReadCutOpening { position, parked: None, reply }).await
    }

    pub async fn read_parked_cut_opening(
        &self, position: u64, log: &DatabaseLog,
    ) -> Result<Option<crate::cut_evidence::CutOpening>> {
        let parked = Some(Box::new(log.clone()));
        self.call_control(|reply| WriterControl::ReadCutOpening { position, parked, reply }).await
    }

    /// Whose line held `position` of this database's history ([`crate::cut_evidence::PositionHolder`]).
    pub async fn position_holder(&self, position: u64) -> Result<crate::cut_evidence::PositionHolder> {
        self.call_control(|reply| WriterControl::PositionHolder { position, reply }).await
    }

    /// The signed births that lead from this database to its ancestor `issuer`, the nearest first. `None` where one is gone.
    pub async fn births_from(&self, issuer: rtdb_value::coord::DatabaseId) -> Result<Option<Vec<rtdb_log::sealed_frame::SealedBirth>>> {
        self.call_control(|reply| WriterControl::BirthsFrom { issuer, reply }).await
    }

    pub async fn require_scope_in_pool(&self, writer_epoch: u64, pool: Option<&str>) -> Result<()> {
        let pool = pool.map(str::to_owned);
        self.call_control(|reply| WriterControl::RequireScopeInPool { writer_epoch, pool, reply }).await
    }

    pub async fn pin_feed(&self, name: &str, after: u64, until: Timestamp, class: PinClass, terms: rtdb_history::history_pin::PinTerms) -> Result<Cut> {
        let name = name.to_owned();
        self.call_control(|reply| WriterControl::HoldFeed { name, after, until, class, terms, reply }).await
    }

    pub async fn update_cursor_pin(&self, name: String, command: CursorPinCommand) -> Result<CursorPinGrant> {
        self.call_control(|reply| WriterControl::UpdateCursorPin { name, command, reply }).await
    }

    /// Opens a durable keyed lane under the writer's applied predecessor and keeper deadline head.
    pub async fn open_reaction_lane(
        &self, address: ReactionAddress, principal: rtdb_value::hash::Digest, guard: LaneGuard,
    ) -> Result<(KeySelector, Lane<WriterChangeCursor>)> {
        self.call_control(|reply| WriterControl::OpenReactionLane { address, principal, guard, reply }).await
    }

    pub async fn lookup_reaction_layout(&self, id: uuid::Uuid, principal: [u8; 32]) -> Result<rtdb_tx::transact::LayoutRead> {
        self.call_control(|reply| WriterControl::LookupReactionLayout { id, principal, reply }).await
    }

    /// Reads the current lane from an exact, pending firing of this database.
    pub async fn reaction_lane_for_firing(
        &self, firing: ReactionFiring, principal: rtdb_value::hash::Digest,
    ) -> Result<ReactionLaneLookup<WriterChangeCursor>> {
        self.call_control(|reply| WriterControl::ReactionLaneForFiring { firing, principal, reply }).await
    }

    /// Where the host of a pending unkeyed wake of this database can start to read.
    pub async fn member_start(&self, wake: MemberWake, principal: rtdb_value::hash::Digest) -> Result<MemberStart> {
        self.call_control(|reply| WriterControl::MemberStart { wake, principal, reply }).await
    }

    /// Certifies the registered column's coverage from a standalone Changes interest's lower cut.
    pub async fn require_declared_key_history(
        &self, table: rtdb_value::id::TableRef, key: KeySelector, predecessor: Version,
    ) -> Result<()> {
        self.call_control(|reply| WriterControl::RequireDeclaredKeyHistory { table, key, predecessor, reply }).await
    }

    pub async fn erase_site(&self) -> Result<crate::EraseSite> {
        self.call_control(WriterControl::EraseSite).await
    }

    /// What the loss of the region would cost this database now. `None` while no writer serves here, and in a cell that
    /// ships no recovery image, where a loss costs everything.
    pub fn region_exposure(&self) -> Option<RegionExposure> {
        let snapshot = self.snapshot.borrow().clone()?;
        let coverage = snapshot.seat.log.region_coverage()?;
        let (covered, census_us) = coverage.recoverable();
        let covered = covered.unwrap_or_else(|| super::decisions::inherited(snapshot.decision.acknowledged_meta()));
        Some(RegionExposure {
            versions: ports_step::region_exposure_versions(snapshot.decision.acknowledged_cut().basis.version().0, covered),
            census_us,
        })
    }

    /// Refuses every answer of a cell that another region replaced or may have replaced ([`rtdb_log::DatabaseLog::require_region`]).
    /// A database opened at no head register is in no cell.
    pub fn require_region(&self) -> Result<RegionServed> {
        let register = self.register.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        rtdb_log::DatabaseLog::require_region(register.as_ref())
    }

    /// Reads the masking marks in force for a captured read or its release, including this database's own ledger.
    /// While the writer serves a live snapshot, refreshes on the caller's task without queueing a write barrier.
    /// A cell that was replaced has no masks in force: the replacement orders erases that no ledger here shows.
    /// So the masks come with the evidence that the region still answers, which clears one answer checked against them.
    pub async fn read_masks(&self) -> Result<(std::sync::Arc<rtdb_fold_core::erasure::LineageErasures>, RegionServed)> {
        let masks = self.committed_masks().await?;
        let region = self.require_region()?;
        Ok((masks, region))
    }

    async fn committed_masks(&self) -> Result<std::sync::Arc<rtdb_fold_core::erasure::LineageErasures>> {
        let closed = self.input.is_closed();
        let snapshot = if closed { None } else { self.snapshot.borrow().clone() };
        let is_live = snapshot.as_ref().is_some_and(|s| s.decision.is_live());
        if ports_step::masks_use_live_snapshot(closed, snapshot.is_some(), is_live) && let Some(snapshot) = snapshot {
            let descent = snapshot.decision.head().meta.descent();
            let chain = rtdb_maintenance::jobs::lineage_chain(
                snapshot.domain_objects.as_ref(), uuid::Uuid::from_bytes(self.database_id), descent,
            );
            return snapshot.erasures.refresh(chain, rtdb_erase_ledger::erase_ledger::AncestorMarks::Fresh).await;
        }
        self.call_control(WriterControl::ReadMasks).await
    }

    /// Reads the floor in force now from the head register this database was opened or seated at (`CutView` CV1).
    /// Every seat opened at a head has one, whether it writes, follows or only reads; a database opened at none refuses
    /// `rtdb/floor-unread` rather than admitting every cut.
    pub async fn read_floor_in_force(&self) -> Result<u64> {
        let register = self.register.lock().unwrap_or_else(std::sync::PoisonError::into_inner).clone();
        let register = register.ok_or_else(|| Anomaly::from_code(
            crate::errors::FLOOR_UNREAD, "A database opened at no head register has no floor in force to admit a cut under",
        ))?;
        super::super::flush::history_floor_in_force(&register).await
    }

    /// The writer's latest locally published durable head, without a Logkeeper quorum round.
    /// Returns `None` unless the writer is seated and healthy, has no owed erasure notice,
    /// has not observed a fence or unknown append outcome, and its exact mirror covers
    /// both the local restorable floor and the published acknowledged cut.
    pub fn local_committed_head(&self) -> Option<HeadState> {
        let (is_writer, has_failure) = {
            let status = self.status.borrow();
            (matches!(status.role, Role::Writer(_)), status.failure.is_some())
        };
        if !ports_step::local_head_status_ok(self.input.is_closed(), is_writer, has_failure) {
            return None;
        }
        let snapshot = self.snapshot.borrow().clone()?;
        let stand = snapshot.seat.stand();
        if !ports_step::local_head_stand_ok(snapshot.committed.is_some(), stand.fence_seen(), stand.unknown_seen()) {
            return None;
        }
        let head = self.exact_mirror().probe(Basis::new(self.database_id, 0))?.head;
        let position = head.cut().basis.position();
        ports_step::local_head_covers_floors(
            position,
            *self.restorable_floor.borrow(),
            snapshot.decision.acknowledged_cut().basis.position(),
        ).then_some(head)
    }

    /// The schemas that the database had admitted at the newest local head, or `None` before this writer has one. It says
    /// nothing about the seat.
    pub fn admitted_schemas(&self) -> Option<rtdb_history::admission::AdmittedSchemas> {
        Some(self.exact_mirror().probe(Basis::new(self.database_id, 0))?.head.meta.admitted_schemas().clone())
    }

    pub async fn observe_head(&self) -> Result<()> {
        self.call_control(WriterControl::ObserveHead).await
    }

    pub async fn roll(&self) -> Result<Roll> {
        self.call_control(WriterControl::Roll).await
    }

    pub async fn withdraw(&self) -> Result<Option<Withdrawn>> {
        self.call_after_cut(AfterCutControl::Withdraw).await
    }

    pub async fn park_cold(&self) -> Result<ColdParked> {
        self.park_cold_with(None).await
    }

    pub async fn park_cold_with(&self, certify: Option<Arc<dyn crate::CertifyPark>>) -> Result<ColdParked> {
        self.call_after_cut(|reply| AfterCutControl::ParkCold { certify, reply }).await
    }

    pub async fn seal_parked(&self, parked: ColdParked) -> Result<Versioned<Head>> {
        self.seal_parked_under(parked, None).await
    }

    pub async fn seal_parked_under(&self, parked: ColdParked, standing: Option<crate::ParkControl>) -> Result<Versioned<Head>> {
        self.call_control(|reply| WriterControl::SealParked { parked, standing, reply }).await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn fork_image(
        &self, child: Uuid, from: ForkFrom, window: Option<Duration>,
        selection: Option<(ForkFilter, Cut)>, staging: Option<WritingForkStaging>,
        terms: rtdb_history::lineage::BirthTerms,
    ) -> Result<ColdImage> {
        self.call_after_cut(|reply| AfterCutControl::ForkImage {
            child, from, window, selection, staging, terms, reply,
        }).await
    }


    pub async fn restore_cap_time(&self, version: Version) -> Result<Option<Timestamp>> {
        self.call_control(|reply| WriterControl::RestoreCapTime { version, reply }).await
    }

    pub async fn set_history_window(&self, window: Duration) -> Result<()> {
        self.call_control(|reply| WriterControl::SetHistoryWindow { window, reply }).await
    }

    /// Raises the database's history floor to the batch at `requested`, clamped below what still reads
    /// ([`crate::pipeline::WriterCore::raise_floor`]).
    pub async fn raise_floor(&self, requested: u64) -> Result<rtdb_tx::floor::FloorRaise> {
        self.call_control(|reply| WriterControl::RaiseFloor { requested, reply }).await
    }

    pub async fn edit_census_register(&self, declaration: rtdb_format::census::CensusRegister) -> Result<()> {
        self.call_control(|reply| WriterControl::EditCensusRegister { declaration, reply }).await
    }

    pub async fn apply_lineage_masks(&self) -> Result<bool> {
        self.call_control(WriterControl::ApplyLineageMasks).await
    }

    /// Finishes every erase that this database still owes, for the due that stands before each of them. False while a record
    /// that this writer sent can still land.
    pub async fn finish_erases(&self) -> Result<bool> {
        self.call_control(WriterControl::FinishErases).await
    }

    /// Brings the family hold lease up to date for an eraser that waits for it. False while something sent has not settled.
    pub async fn settle_hold_lease(&self) -> Result<bool> {
        self.call_control(WriterControl::SettleHoldLease).await
    }

    /// Ends what an earlier erase or restore of this writer left in the family's hold slot.
    pub async fn settle_left_family_hold(&self) -> Result<()> {
        self.call_control(WriterControl::SettleLeftHold).await
    }

    /// The history floor, the history window, the times a restore can land on, and the last commit.
    pub async fn restore_points(&self) -> Result<(Timestamp, Duration, RestorableRange, Version)> {
        self.call_control(WriterControl::RestorePoints).await
    }

    pub async fn history_floor(&self) -> Result<Timestamp> {
        self.call_control(WriterControl::HistoryFloor).await
    }

    pub async fn due_report(&self, disposition: Disposition) -> Result<(ReportPosition, DueSet)> {
        self.call_control(|reply| WriterControl::DueReport { disposition, reply }).await
    }

    pub async fn reclaim_keys(&self) -> Result<()> {
        self.call_control(WriterControl::ReclaimKeys).await
    }

    /// Asks for a new root in the place of `damaged`, whose object does not open.
    pub async fn replace_damaged_root(&self, damaged: Option<rtdb_reclaim_ledger::collection::RegisteredRoot>) -> Result<()> {
        self.call_control(|reply| WriterControl::ReplaceDamagedRoot { damaged, reply }).await
    }

    /// The frame at the head this writer settled, under the exact seal of its batch.
    pub async fn settled_head(&self) -> Result<Option<SealedFrame>> {
        self.call_control(WriterControl::SettledHead).await
    }

    /// Abandon the actual writer reply. A second FIFO request reads coverage
    /// without flushing or publishing. It can observe an older root, even if
    /// the first request ran, so the caller still needs its own lower bound.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn unanswered_checkpoint(&self) -> Result<(u64, [u8; 32])> {
        let (reply, confirmation) = oneshot::channel();
        drop(confirmation);
        let control = AfterCutControl::RetainedRoot { at: None, reply };
        self.input.send(Submission::AfterCut(Box::new(control))).await.map_err(|_| pipeline_closed())?;
        self.retained_root(Some(u64::MAX)).await
    }

    pub async fn retained_root(&self, at: Option<u64>) -> Result<(u64, [u8; 32])> {
        self.call_after_cut(|reply| AfterCutControl::RetainedRoot { at, reply }).await
    }

    pub async fn pin_time(&self, name: &str, time: Timestamp, expires: Timestamp) -> Result<HistoryPinState> {
        let name = name.to_owned();
        self.call_control(|reply| WriterControl::PinTime { name, time, expires, reply }).await
    }

    pub async fn release_pin(&self, name: &str) -> Result<()> {
        let name = name.to_owned();
        self.call_control(|reply| WriterControl::ReleasePin { name, reply }).await
    }

    /// Settles the pins armed on the transaction keyed `transaction_key` as its definite refusal does, and fences the key
    /// ([`crate::pipeline::Forks::refuse_pin_request`]). `false` when a receipt of the key recorded them first.
    pub async fn refuse_pin_request(&self, transaction_key: &[u8]) -> Result<bool> {
        let transaction_key = transaction_key.to_vec();
        self.call_control(|reply| WriterControl::RefusePinRequest { transaction_key, reply }).await
    }

    pub async fn restore_to(&self, time: Timestamp) -> Result<Restored> {
        self.call_after_cut(|reply| AfterCutControl::RestoreTo { time, reply }).await
    }

    pub async fn accept_job(&self, request: JobRequest, reply_job: JobReply) -> Result<Option<Decision>> {
        let root = request.root;
        let Some(request) = super::super::flush::prepare_job(&request, reply_job)? else { return Ok(None) };
        let res = self.publish_maintenance(request, &root).await;
        let overtaken = res.as_ref().is_err_and(|e| e.is(&Kind::Conflict(ConflictKind::LedgerOvertaken)));
        match ports_step::accept_job_disposition(res.is_ok(), overtaken) {
            ports_step::AcceptJobDisposition::Decided => res.map(Some),
            ports_step::AcceptJobDisposition::Overtaken => Ok(None),
            ports_step::AcceptJobDisposition::Err => res.map(Some),
        }
    }

    async fn publish_maintenance(&self, request: PublicationRequest, root: &JobRoot) -> Result<Decision> {
        let decision = self.offer_publication(request, Some((root, super::CheckpointOwner::Submitter))).await?;
        if decision == Decision::Applied {
            if let Err(error) = self.settle_job_fork().await {
                tracing::warn!(code = %error.code.name, "Reclamation will retry fork materialization");
            }
            if let Err(error) = self.checkpoint_job().await {
                tracing::warn!(code = %error.code.name, "Reclamation will retry the catalog checkpoint");
            }
        }
        Ok(decision)
    }

    async fn settle_job_fork(&self) -> Result<()> {
        if let Some(scan) = self.call_after_cut(AfterCutControl::ForkScan).await?
            && let Some(prepared) = scan.prepare().await?
        {
            self.call_after_cut(|reply| AfterCutControl::MaterializeFork(Box::new(prepared), reply)).await?;
        }
        Ok(())
    }

    async fn checkpoint_job(&self) -> Result<()> {
        if let Some(checkpoint) = self.call_after_cut(AfterCutControl::JobCheckpoint).await? {
            let image = checkpoint.prepare().await?;
            let installed = self.call_after_cut(|reply| AfterCutControl::InstallJobRoot(Box::new(image), reply)).await?;
            if let Some((epoch, scan)) = installed {
                let evidence = scan.prepare().await?;
                self.call_after_cut(|reply| AfterCutControl::DropJobSegments(epoch, Box::new(evidence), reply)).await?;
            }
        }
        Ok(())
    }

    /// Reads what a writer over `head` would open from, before a seal replaces `head`. The same handle then opens that
    /// writer from what it read.
    pub async fn look(&self, log: DatabaseLog, head: Versioned<Head>) -> Result<crate::recovery::Way> {
        self.call_control(|reply| WriterControl::Look { log: Box::new(log), head: Box::new(head), reply }).await
    }

    pub async fn open_writer(&self, won: Won) -> Result<Version> {
        self.call_control(|reply| WriterControl::OpenWriter { won: Box::new(won), reply }).await
    }

    pub async fn open_writer_with_grant(&self, won: Won, grant: SeatGrant) -> Result<Version> {
        self.call_control(|reply| WriterControl::OpenWriterWithGrant { won: Box::new(won), grant, reply }).await
    }

    pub async fn seat_grant(&self) -> Result<SeatGrant> {
        self.call_control(WriterControl::SeatGrant).await
    }

    /// Lends the segment key and evidence only while this actor holds the requested writer epoch.
    pub async fn tenure(&self, epoch: WriterEpoch) -> Result<(TenureSigner, TenureEvidence)> {
        self.call_control(|reply| WriterControl::Tenure { epoch, reply }).await
    }

    pub async fn restrict(&self, narrowing: Narrowing) -> Result<Drained> {
        self.call_control(|reply| WriterControl::Restrict { narrowing, reply }).await
    }

    /// Takes the equivocation this writer withdrew over, once it is recorded or refused by the recorder. A caller that is
    /// dropped while it waits takes nothing. A writer that has ended still gives the report it left.
    pub async fn take_equivocation(&self) -> Result<Option<EquivocationReport>> {
        let settled = self.call_control(WriterControl::SettleEquivocation).await;
        let report = self.equivocation.take();
        match ports_step::equivocation_disposition(report.is_some(), settled.is_ok()) {
            ports_step::EquivocationDisposition::ReturnReport => Ok(report),
            ports_step::EquivocationDisposition::ReturnNone => Ok(None),
            ports_step::EquivocationDisposition::ReturnErr => settled.map(|()| None),
        }
    }

    /// Takes that report without waiting, for a caller that gives the writer up and can wait for nothing. It may say that
    /// the incident is not recorded while the recorder still works on it: recording it again writes the same evidence.
    pub fn take_equivocation_now(&self) -> Option<EquivocationReport> { self.equivocation.take() }

    pub async fn read_fresh(&self, probe: FreshProbe) -> Result<()> {
        self.call_control(|reply| WriterControl::ReadFresh { probe, reply }).await
    }

    pub async fn refresh(&self) -> Result<()> {
        self.call_control(WriterControl::Refresh).await
    }

    pub async fn load_birth_root(&self) -> Result<()> {
        self.call_control(WriterControl::LoadBirthRoot).await
    }

    pub async fn load_newest_root(&self) -> Result<()> {
        self.call_control(WriterControl::LoadNewestRoot).await
    }

    pub async fn drop_parked_history(
        &self, log: &DatabaseLog, segment: &SegmentRef, coverage: &Checkpoint,
    ) -> Result<()> {
        let (log, segment, coverage) = (log.clone(), segment.clone(), coverage.clone());
        self.call_control(|reply| WriterControl::DropParkedHistory { log, segment, coverage, reply }).await
    }

    pub async fn pending_lineage_masks(&self) -> Result<bool> {
        self.call_control(WriterControl::PendingLineageMasks).await
    }

    pub async fn cold_fork_point(&self, child: Uuid, from: ForkFrom) -> Result<ChildBasis> {
        self.call_control(|reply| WriterControl::ColdForkPoint { child, from, reply }).await
    }

    pub async fn fork_root(&self, child: Uuid, from: ForkFrom) -> Result<ChildBasis> {
        self.call_after_cut(|reply| AfterCutControl::ForkRoot { child, from, reply }).await
    }

    pub async fn fork_point(&self, time: Timestamp) -> Result<PinnedRoot> {
        self.call_after_cut(|reply| AfterCutControl::PinForkRoot { time, reply }).await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn filtered_birth(
        &self, child: Uuid, origin: &ChildBasis, window: Duration, filter: &ForkFilter, cut: Cut,
        staging: Option<WritingForkStaging>, terms: rtdb_history::lineage::BirthTerms,
    ) -> Result<ColdImage> {
        let (origin, filter) = (Box::new(origin.clone()), filter.clone());
        self.call_control(|reply| WriterControl::FilteredBirth { child, origin, window, filter, cut, staging, terms, reply }).await
    }

    pub async fn shared_birth(
        &self, child: Uuid, origin: &ChildBasis, window: Duration,
        staging: Option<WritingForkStaging>, terms: rtdb_history::lineage::BirthTerms,
    ) -> Result<ColdImage> {
        let origin = Box::new(origin.clone());
        self.call_control(|reply| WriterControl::SharedBirth { child, origin, window, staging, terms, reply }).await
    }

    /// The declared-loss successor born on the newest authenticated checkpoint.
    pub async fn fork_lost(
        &self, log: &DatabaseLog, durable: &Checkpoint, child: Uuid, birth_time: Timestamp, custody_edep: Option<u64>,
        terms: rtdb_history::lineage::BirthTerms,
    ) -> Result<(ColdImage, RootBasis)> {
        let (log, durable) = (log.clone(), durable.clone());
        self.call_control(|reply| WriterControl::ForkLost { log, durable, child, birth_time, custody_edep, terms, reply }).await
    }

    pub async fn resolve_restore_time(&self, log: &DatabaseLog, observed: HeadObservation, time: Timestamp) -> Result<TerminalCut> {
        let log = log.clone();
        self.call_control(|reply| WriterControl::ResolveRestoreTime { log, observed, time, reply }).await
    }

    pub async fn recorded_stamped_head(&self, log: DatabaseLog, retry: [u8; 32]) -> Result<Option<RecordedHeadRestore>> {
        self.call_control(|reply| WriterControl::RecordedHeadRestore { log, retry, reply }).await
    }

    /// The restore that `retry` recorded, if the head of `log`'s database shows it.
    pub async fn recorded_restore(&self, log: DatabaseLog, retry: [u8; 32]) -> Result<Option<RecordedRestore>> {
        self.call_control(|reply| WriterControl::RecordedRestore { log, retry, reply }).await
    }

    pub async fn restore_cold_cut(
        &self, log: &DatabaseLog, to: TerminalCut, expected: HeadVersion, scope: RestoreScopeChange, custody_edep: Option<u64>,
        standing: Option<crate::JudgedStanding>,
    ) -> Result<(Versioned<Head>, Option<RecordedRestore>)> {
        let log = log.clone();
        self.call_control(|reply| WriterControl::RestoreColdCut { log, to, expected, scope, custody_edep, standing, reply }).await
    }

    /// Ends the restore that another caller left pending on the parked head of `log`'s database, and answers the rewind it
    /// finished. `None` leaves the head without a pending restore too.
    pub async fn settle_standing_restore(&self, log: &DatabaseLog, standing: Option<crate::JudgedStanding>) -> Result<Option<RecordedRestore>> {
        let log = log.clone();
        self.call_control(|reply| WriterControl::SettleStandingRestore { log, standing, reply }).await
    }

    /// Gives up the pending restore whose own segment lost its keepers under `evidence` ([`Forks::give_up_lost_restore`]).
    pub async fn give_up_lost_restore(&self, log: &DatabaseLog, evidence: logkeeper_contract::LossEvidence) -> Result<bool> {
        let log = log.clone();
        self.call_control(|reply| WriterControl::GiveUpLostRestore { log, evidence, reply }).await
    }

    /// Gives up the restore `retry`, which was refused for good ([`Forks::give_up_refused_restore`]).
    pub async fn give_up_refused_restore(&self, log: &DatabaseLog, retry: [u8; 32]) -> Result<bool> {
        let log = log.clone();
        self.call_control(|reply| WriterControl::GiveUpRefusedRestore { log, retry, reply }).await
    }

    pub async fn restore_cold(
        &self, log: &DatabaseLog, time: Timestamp, expected: HeadVersion,
    ) -> Result<(Versioned<Head>, Restored)> {
        let log = log.clone();
        self.call_control(|reply| WriterControl::RestoreCold { log, time, expected, reply }).await
    }

    pub async fn recorded_census_at(&self, time: Option<Timestamp>) -> Result<(Aggregate, Timestamp)> {
        self.call_control(|reply| WriterControl::RecordedCensusAt { time, reply }).await
    }

    /// The evidence that clears an answer read at the recorded head, or `None` where an erase is ahead of its masks.
    pub async fn confirm_recorded_masks(&self, recorded: u64) -> Result<Option<RegionServed>> {
        let confirmed = self.call_control(|reply| WriterControl::ConfirmRecordedMasks { recorded, reply }).await?;
        let region = self.require_region()?;
        Ok(confirmed.then_some(region))
    }

    pub async fn retention_floor(&self, witnessed: Option<rtdb_value::lapse::WitnessedLower>) -> Result<RestorableFloor> {
        self.call_control(|reply| WriterControl::RetentionFloor { witnessed, reply }).await
    }
}

/// A pass borrows the writer through completion of its checkpoint and fork scan.
/// Keep the publication in the priority queue shared with other derived work.
#[async_trait::async_trait]
impl rtdb_maintenance::jobs::JobWriter for &WriterHandle {
    async fn job_root(&self) -> Result<Option<JobRoot>> {
        WriterHandle::job_root(self).await
    }

    async fn upload_deadline(&self) -> Result<u64> {
        rtdb_maintenance::jobs::JobWriter::upload_deadline(*self).await
    }

    async fn renew_uploads(&self, root: &JobRoot, planned: &rtdb_fold_core::erasure::LedgerMark) -> Result<u64> {
        rtdb_maintenance::jobs::JobWriter::renew_uploads(*self, root, planned).await
    }

    async fn uploads_held(&self, expires: u64) -> Result<bool> {
        rtdb_maintenance::jobs::JobWriter::uploads_held(*self, expires).await
    }

    async fn retirement_owners(&self) -> Result<Vec<rtdb_maintenance::jobs::RetirementOwner>> {
        rtdb_maintenance::jobs::JobWriter::retirement_owners(*self).await
    }

    async fn publish_job(
        &self, root: &JobRoot, record: PublishRecord, planned: rtdb_fold_core::erasure::LedgerMark,
    ) -> Result<Decision> {
        self.publish_maintenance(PublicationRequest::prepare(record, planned)?, root).await
    }

    async fn publish_cold_offload(
        &self,
        root: &JobRoot,
        offload: rtdb_maintenance::jobs::ColdOffloadRecord,
        planned: rtdb_fold_core::erasure::LedgerMark,
    ) -> Result<Decision> {
        offload.check_root(root)?;
        self.publish_maintenance(PublicationRequest::prepare(offload.publication, planned)?, root).await
    }

    async fn maintain_routers(&self, cancellation: &CancellationToken) -> Result<bool> {
        rtdb_maintenance::jobs::JobWriter::maintain_routers(*self, cancellation).await
    }
}

#[cfg(test)]
mod local_head_tests {
    use super::*;
    use crate::{pipeline::tests::put, test_support::{Cell, DATABASE}};

    #[tokio::test]
    async fn local_committed_head_tracks_commits_without_quorum_round_and_clears_after_fence_or_shutdown() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let first = WriterHandle::new(cell.writer(DATABASE, 1).await);

        let initial = first.local_committed_head().expect("seated live writer exposes its local committed head");
        assert_eq!(initial.cut().basis.position(), 0);

        let r1 = first.transact(put(1, 1, "one")).await.unwrap();
        let after_r1 = first.local_committed_head().expect("committed write updates local head immediately");
        assert_eq!(after_r1.cut().basis, r1.basis);

        // Silently fence the first writer by opening a successor at epoch 2.
        let second = WriterHandle::new(cell.writer(DATABASE, 2).await);
        let r2 = second.transact(put(2, 2, "two")).await.unwrap();
        assert_eq!(second.local_committed_head().unwrap().cut().basis, r2.basis);

        // A fenced writer's confirm_read fails, and a write append sees the fence and clears local_committed_head.
        assert!(first.confirm_read().await.is_err());
        assert!(first.transact(put(3, 3, "late")).await.is_err());
        assert!(first.local_committed_head().is_none(), "fenced writer must not expose a local committed head");

        second.shutdown().await.unwrap();
        assert!(second.local_committed_head().is_none(), "shut down writer must not expose a local committed head");
    }

    async fn visible_docs(writer: &WriterHandle, head: &HeadState) -> u64 {
        use rtdb_catalog::{Limits, UnpublishedBudget};
        use rtdb_fold_persisted::persisted::{CountRange, ReadKey, prefetch};

        let key = ReadKey::Count {
            table: crate::pipeline::tests::table(),
            range: CountRange::Present { columns: vec!["text".into()], valid_at: None },
        };
        let limits = Limits { unpublished_bytes: 16 << 20, l0_files_per_table: u32::MAX };
        let mut admission = UnpublishedBudget::new(limits).unwrap().admit(0, 0).unwrap();
        let reads = prefetch(head, &writer.buffers(), &std::collections::BTreeSet::from([key.clone()]), head.cut(), &mut admission).await.unwrap();
        reads.count(&key).expect("the count was prefetched")
    }

    /// A restore below an erase leaves the erase ledger as it is, and a writer that starts afterwards reads it before it
    /// shows its local head. `admit_local_write_cut` opens that head as it stands, since this database has no family.
    #[tokio::test]
    async fn the_local_head_of_a_writer_started_after_a_restore_below_an_erase_hides_the_erased_row() {
        use crate::pipeline::tests::erase;

        for parked in [false, true] {
            let cell = Cell::new();
            cell.create(DATABASE).await;
            let mut first = cell.writer(DATABASE, 1).await;
            first.apply_transaction(&put(1, 1, "the person")).await.unwrap();
            first.apply_transaction(&put(2, 2, "somebody else")).await.unwrap();
            first.flush_writer().flush().await.unwrap();
            let below = first.applied_head().unwrap().cut().system_time;
            let erased = cell.erase(&mut first, &erase(3, 1)).await.unwrap();
            let restored = first.forks().restore_to(below).await.unwrap();
            assert!(restored.cap < erased.system_time, "the restore goes below the erase");
            if parked {
                let cold = first.seat_lifecycle().park_cold().await.unwrap();
                first.seat_lifecycle().seal_parked(cold).await.unwrap();
            }
            drop(first);

            let second = WriterHandle::new(cell.writer(DATABASE, 2).await);
            let head = second.local_committed_head().expect("the started writer shows its local head");
            assert!(head.meta.ancestors().is_empty() && head.meta.succeeds_loss().is_none(), "the head opens alone");
            assert_eq!(visible_docs(&second, &head).await, 1, "parked: {parked}: only the row of the other person is read");
            second.shutdown().await.unwrap();
        }
    }
}
