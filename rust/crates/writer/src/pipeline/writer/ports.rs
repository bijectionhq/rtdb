use rtdb_value::error::public;
use rtdb_erase_ledger::looked_up::OwnAnswers;
use std::{sync::Arc, time::Duration};

use rtdb_fold_persisted::history::DbHead;
use rtdb_fold_contract::restorable_floor::RestorableFloor;
use rtdb_fold_persisted::{census::TableTotals, persisted::{history::{ForkFrom, RestorableRange}}, durable_roots::ColdImage};
use rtdb_catalog::Decision;
use rtdb_history::lineage::restore::RestoreScopeChange;
use rtdb_domain::region_answer::RegionServed;
use rtdb_log::{CommittedPacket, DurableRoot, Generation, RtdbLog, StorageRefusal, Writer};
use rtdb_maintenance::jobs::{JobReply, JobRequest, JobRoot};
use rtdb_history::history_pin::{CursorPinCommand, CursorPinGrant, HistoryPinState, PinClass};
use rtdb_frame_evidence::commit_proof::CommitRequirement;
use rtdb_tx::publication::{Part, PartKey, PublicationId, StoredPartBody};
use rtdb_submit::submit::HistoryWindow;
use rtdb_storage_encoding::coord::TerminalCut;
use rtdb_fold_contract::obligations::Disposition;
use rtdb_history::attachment::due::{DueSet, ReportPosition};
use {
    {crate::pipeline::adapter_submit::AdapterHandoff, rtdb_submit::submit::AdapterWriter},
    rtdb_storage_encoding::coord::{TimedCut as Cut, Version, WriterEpoch},
    rtdb_value::timestamp::Timestamp,
};

use super::*;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod ports_step;
use super::super::flush::{ForkScan, JobCheckpoint, JobRootImage, MaterializedFork, PreparedTrim, TrimPlan};
use crate::{
    ColdParked, Drained, ChildBasis, PinnedRoot, Narrowing, RecordedRestore, Restored,
    Opened, SeatGrant,
};
use rtdb_writer_index::publication::directory::StagedPart;

type DeliveryAnswer = (
    Arc<DbHead>,
    Option<Timestamp>,
    Arc<dyn RtdbLog>,
    Arc<rtdb_fold_core::erasure::LineageErasures>,
    Option<Option<u64>>,
    Vec<(uuid::Uuid, Option<Option<u64>>)>,
);

pub(super) struct DeliveryCheck {
    pub(super) held: rtdb_storage_encoding::coord::Cut,
    pub(super) restore: Option<Version>,
    pub(super) reply: Reply<DeliveryAnswer>,
}

/// Typed immediate control and query operations executed on the writer actor task.
pub(super) enum WriterControl {
    JobRoot(Reply<Option<JobRoot>>),
    MaintenanceCut { horizon: Option<Timestamp>, reply: Reply<Option<watch::Receiver<()>>> },
    UploadDeadline(Reply<u64>),
    RenewUploads { root: JobRoot, planned: rtdb_fold_core::erasure::LedgerMark, reply: Reply<u64> },
    UploadsHeld { expires: u64, reply: Reply<bool> },
    PublicationBasis(Reply<PublicationBasis>),
        RetirementOwners(Reply<Vec<rtdb_maintenance::jobs::RetirementOwner>>),
    ConfirmRead { end: Lsn, reply: Reply<Lsn> },
    CertifyReadIndex { end: Lsn, scope: Option<rtdb_query::sections::read::ReadIndexScope>, reply: Reply<super::super::ReadIndex> },
    PlannedHead { end: Lsn, reply: Reply<(HeadState, rtdb_fold_core::erasure::LedgerMark)> },
    Leased(LeasedRead),
    TxStatus { key: rtdb_domain::retry_identity::RetryIdentity, reply: Reply<Receipt> },
    TxStatusAt {
        key: rtdb_domain::retry_identity::RetryIdentity, namespace: Option<[u8; 32]>, anchor: rtdb_storage_encoding::id::Place, wanted: rtdb_tx_contract::receipt::ReceiptMatch, reply: Reply<Receipt>,
    },
    AppliedHead(Reply<HeadState>),
    AuthenticatedHeadMeta(Reply<Arc<rtdb_fold_persisted::history::DbHead>>),
    PinRead { at: Version, reply: Reply<(super::super::read_pins::ReadPin, HeadState)> },
    AnswerCustody {
        capture: Box<dyn FnOnce(&super::super::WriterCore) -> Result<Box<dyn std::any::Any + Send>> + Send>,
        reply: Reply<Box<dyn std::any::Any + Send>>,
    },
    ReplayedHead(Reply<(Version, HeadState)>),
    AssignFollower { owner: Arc<()>, reply: Reply<super::super::FollowerSeed> },
    EraseInflight(DeliveryCheck),
    TimeSource(Reply<Arc<dyn RtdbLog>>),
    AdapterWriter(Reply<AdapterWriter>),
    AdapterTipSeal(Reply<Option<CommittedPacket>>),
    ReopenAdapterFrame { receipt: Receipt, requirement: CommitRequirement, reply: Reply<Option<CommittedPacket>> },
    AdapterCutEvidence { position: u64, reply: Reply<Option<CommittedPacket>> },
    ReadCutOpening { position: u64, reply: Reply<Option<crate::cut_evidence::CutOpening>> },
    PositionHolder { position: u64, reply: Reply<crate::cut_evidence::PositionHolder> },
    BirthsFrom { issuer: rtdb_storage_encoding::coord::DatabaseId, reply: Reply<Option<Vec<CommittedPacket>>> },
    RequireScopeInPool { writer_epoch: u64, pool: Option<String>, reply: Reply<()> },
    HoldFeed { name: String, after: u64, until: Timestamp, class: PinClass, terms: rtdb_history::history_pin::PinTerms, reply: Reply<Cut> },
    UpdateCursorPin { name: String, command: CursorPinCommand, reply: Reply<CursorPinGrant> },
    EraseSite(Reply<crate::EraseSite>),
    ReadMasks(Reply<std::sync::Arc<rtdb_fold_core::erasure::LineageErasures>>),
    RestoreCapTime { version: Version, reply: Reply<Option<Timestamp>> },
    SetHistoryWindow { window: Duration, reply: Reply<()> },
    RaiseFloor { requested: u64, reply: Reply<rtdb_tx::floor::FloorRaise> },
    ApplyLineageMasks(Reply<bool>),
    FinishErases(Reply<bool>),
    SettleHoldLease(Reply<bool>),
    SettleLeftHold(Reply<()>),
    RestorePoints(Reply<(Timestamp, Duration, RestorableRange, Version)>),
    HistoryFloor(Reply<Timestamp>),
    DueReport { disposition: Disposition, reply: Reply<(ReportPosition, DueSet)> },
    ReclaimKeys(Reply<()>),
    ReplaceDamagedRoot { damaged: Option<rtdb_reclaim_ledger::collection::RegisteredRoot>, reply: Reply<()> },
    SettledHead(Reply<Option<CommittedPacket>>),
    PinTime { name: String, time: Timestamp, expires: Timestamp, reply: Reply<HistoryPinState> },
    ReleasePin { name: String, reply: Reply<()> },
    RefusePinRequest { transaction_key: Vec<u8>, reply: Reply<bool> },
    Look(Reply<()>),
    OpenWriter { writer: Writer, reply: Reply<Opened> },
    OpenWriterWithGrant { writer: Writer, grant: SeatGrant, reply: Reply<Opened> },
    SeatGrant(Reply<SeatGrant>),
    CommittedTenure { epoch: WriterEpoch, through: Lsn, reply: Reply<(Generation, CommittedPacket)> },
    Restrict { narrowing: Narrowing, reply: Reply<Drained> },
    Refresh(Reply<()>),
    LoadBirthRoot(Reply<()>),
    LoadNewestRoot(Reply<()>),
    DropParkedHistory { log: Arc<dyn RtdbLog>, seal: DurableRoot, reply: Reply<()> },
    PendingLineageMasks(Reply<bool>),
    ColdForkPoint { child: Uuid, from: ForkFrom, reply: Reply<ChildBasis> },
    SharedBirth { child: Uuid, origin: Box<ChildBasis>, window: Duration, terms: rtdb_history::lineage::BirthTerms, reply: Reply<ColdImage> },
    ForkLost { log: Arc<dyn RtdbLog>, durable: DurableRoot, child: Uuid, birth_time: Timestamp, terms: rtdb_history::lineage::BirthTerms, reply: Reply<ColdImage> },
    ResolveRestoreTime { time: Timestamp, reply: Reply<TerminalCut> },
    RecordedRestore { retry: [u8; 32], reply: Reply<Option<RecordedRestore>> },
    TableTotalsAt { time: Option<Timestamp>, reply: Reply<(TableTotals, Timestamp)> },
    ConfirmRecordedMasks { recorded: u64, reply: Reply<bool> },
    RetentionFloor { witnessed: Option<rtdb_domain::lapse::WitnessedLower>, reply: Reply<RestorableFloor> },
}

/// Typed control operations that wait for any in-flight flush cut upload to finish before running.
pub(super) enum AfterCutControl {
    ActivateIndexStage { permit: MaintenancePermit, reply: Reply<Receipt> },
    RedeemConflict {
        epoch: u64,
        conflict: rtdb_tx_contract::reservation::ticket::AfterConflict,

        deadline: Timestamp,
        reply: Reply<rtdb_tx_contract::reservation::ticket::Grant>,
    },
    StagePart {
        admission: PublicationAdmission,
        id: PublicationId,
        key: PartKey,
        expected: Option<[u8; 32]>,
        body: StoredPartBody,
        /// The rights required to stage this part.
        visibility: DecisionScope,
        reply: Reply<StagedPart>,
    },
    PublishParts {
        admission: PublicationAdmission,
        requirement: CommitRequirement,
        id: PublicationId,
        manifest: [u8; 32],
        tail: Option<Part>,
        within: Option<HistoryWindow>,
        visibility: DecisionScope,
        /// The reservation turn the assembled decision is ordered by (SHARD-v2 R40).
        turn: rtdb_tx_contract::reservation::Turn,
        require_turn_support: bool,
        /// The closed units that the publication looked up in its earlier rounds.
        looked_up: Arc<OwnAnswers>,
        reply: super::asked::Deciding<Reply<(Receipt, Option<CommittedPacket>)>>,
    },
    AbandonParts {
        admission: PublicationAdmission,
        id: PublicationId,
        manifest: [u8; 32],
        reply: Reply<u64>,
    },
    AdapterHandoff { from_epoch: Option<u64>, reply: Reply<AdapterHandoff> },
    Withdraw(Reply<()>),
    ParkCold(Reply<ColdParked>),
    ForkImage {
        child: Uuid,
        from: ForkFrom,
        window: Option<Duration>,
        terms: rtdb_history::lineage::BirthTerms,
        reply: Reply<ColdImage>,
    },
    ForkRoot { child: Uuid, from: ForkFrom, reply: Reply<ChildBasis> },
    PinForkRoot { time: Timestamp, reply: Reply<PinnedRoot> },
    RetainedRoot { at: Option<u64>, reply: Reply<(u64, [u8; 32])> },
    RestoreTo { time: Timestamp, reply: Reply<Restored> },
    RestoreCut { to: TerminalCut, scope: RestoreScopeChange, reply: Reply<RecordedRestore> },
    ForkScan(Reply<Option<ForkScan>>),
    MaterializeFork(Box<MaterializedFork>, Reply<()>),
    JobCheckpoint(Reply<Option<JobCheckpoint>>),
    InstallJobRoot(Box<JobRootImage>, Reply<Option<(AppendAuthority, TrimPlan)>>),
    TrimJobLog(AppendAuthority, Box<PreparedTrim>, Reply<()>),
}

/// A linearizable read confirmed under the serving writer's head lease instead of a fresh Logkeeper round.
/// Each reply is `None` when the lease no longer holds as the actor reaches the read, and the caller then confirms the
/// same read through a fresh round.
pub(super) enum LeasedRead {
    Confirm(Reply<Option<Lsn>>),
    CertifyReadIndex { scope: Option<rtdb_query::sections::read::ReadIndexScope>, reply: Reply<Option<super::super::ReadIndex>> },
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

pub(super) fn finish<T>(db: &WriterCore, status: &Observations, reply: Reply<T>, result: Result<T>) {
    status.publish(db);
    let _ = reply.send(result);
}

fn send_reply<T>(reply: Reply<T>, result: Result<T>) {
    let _ = reply.send(result);
}

impl WriterControl {
    pub(super) async fn execute_remaining(self, db: &mut WriterCore, status: &Observations) {
        let Some(ctrl) = self.execute_group_1(db, status).await else { return };
        let Some(ctrl) = ctrl.execute_group_2(db, status).await else { return };
        let Some(ctrl) = ctrl.execute_group_3(db, status).await else { return };
        let Some(ctrl) = ctrl.execute_group_4(db, status).await else { return };
        ctrl.exec_census_and_retention(db, status).await;
    }

    async fn execute_group_1(self, db: &mut WriterCore, status: &Observations) -> Option<Self> {
        let ctrl = self.exec_job_root(db, status).await?;
        let ctrl = ctrl.exec_job_uploads(db, status).await?;
        let ctrl = ctrl.exec_custody(db, status).await?;
        let ctrl = ctrl.exec_head_and_receipt(db, status).await?;
        ctrl.exec_follower(db, status).await
    }

    async fn execute_group_2(self, db: &mut WriterCore, status: &Observations) -> Option<Self> {
        let ctrl = self.exec_adapter_seals(db, status).await?;
        let ctrl = ctrl.exec_cut_openings(db, status).await?;
        let ctrl = ctrl.exec_feed_pins(db, status).await?;
        ctrl.exec_erasure_and_seat_ops(db, status).await
    }

    async fn execute_group_3(self, db: &mut WriterCore, status: &Observations) -> Option<Self> {
        let ctrl = self.exec_window_and_masks(db, status).await?;
        let ctrl = ctrl.exec_hold_leases(db, status).await?;
        let ctrl = ctrl.exec_restore_points_and_due(db, status).await?;
        let ctrl = ctrl.exec_key_upkeep(db, status).await?;
        let ctrl = ctrl.exec_pins(db, status).await?;
        let ctrl = ctrl.exec_openings(db, status).await?;
        ctrl.exec_seat_controls(db, status).await
    }

    async fn execute_group_4(self, db: &mut WriterCore, status: &Observations) -> Option<Self> {
        let ctrl = self.exec_refresh(db, status).await?;
        let ctrl = ctrl.exec_roots(db, status).await?;
        let ctrl = ctrl.exec_fork_births(db, status).await?;
        ctrl.exec_restore_queries(db, status).await
    }

    async fn confirm_read(db: &mut WriterCore, end: Lsn) -> Result<Lsn> {
        db.seat_lifecycle().confirm_end(end).await.map(|read| Lsn(read.through()))
    }

    async fn planned_head(db: &mut WriterCore, end: Lsn) -> Result<(HeadState, rtdb_fold_core::erasure::LedgerMark)> {
        if !matches!(db.role(), Role::Writer(_)) { return Err(no_writer()); }
        let mut seat = db.seat_lifecycle();
        let read = seat.confirm_end(end).await?;
        seat.confirmed_head(read)
    }

    async fn applied_basis(db: &mut WriterCore) -> Result<HeadState> {
        db.read_erases_once().await?;
        db.require_prefix()?.capture_basis(db.applied_head()?)
    }

    async fn read_restore_points(db: &mut WriterCore) -> Result<(Timestamp, Duration, RestorableRange, Version)> {
        let range = db.fork_history().restorable_range().await?;
        let last_commit = db.require_prefix()?.transactions.head().cut().basis.version();
        Ok((db.history_floor()?, db.history_window()?, range, last_commit))
    }

    async fn exec_job_root(self, db: &mut WriterCore, status: &Observations) -> Option<Self> {
        match self {
            Self::PublicationBasis(reply) => send_reply(reply, db.flush_read().publication_basis()),
            Self::JobRoot(reply) => {
                let result = db.flush_read().job_root_leased().await;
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

    async fn exec_job_uploads(self, db: &mut WriterCore, status: &Observations) -> Option<Self> {
        match self {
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

    async fn exec_custody(self, db: &mut WriterCore, status: &Observations) -> Option<Self> {
        match self {
            Self::TxStatusAt { key, namespace, anchor, wanted, reply } => {
                let result = db.writes().anchored_receipt(&key, namespace, anchor, wanted).await;
                finish(db, status, reply, result);
            }
            Self::PinRead { at, reply } => finish(db, status, reply, db.pin_read(at)),
            Self::AnswerCustody { capture, reply } => finish(db, status, reply, capture(db)),
            other => return Some(other),
        }
        None
    }

    async fn exec_head_and_receipt(self, db: &mut WriterCore, status: &Observations) -> Option<Self> {
        match self {
            Self::AppliedHead(reply) => { let r = Self::applied_basis(db).await; finish(db, status, reply, r); }
            Self::AuthenticatedHeadMeta(reply) => {
                let result = db.durable_transactions().map(|state| Arc::clone(&state.head().meta));
                finish(db, status, reply, result);
            }
            Self::TxStatus { key, reply } => {
                let result = db.writes().tx_status(&key).await;
                finish(db, status, reply, result);
            }
            other => return Some(other),
        }
        None
    }

    // Delivery only consults the folded erase history and ancestors. Use the same
    // durable prefix and ledger admission as applied_head without projecting rows.
    async fn erase_ends(erasure: &super::super::erasure::ErasureView<'_>, position: u64, admitted: Timestamp) -> Result<Timestamp> {
        erasure.recorded_deadline(position, admitted).await
    }

    async fn exec_erase_inflight(
        db: &mut WriterCore, held: rtdb_storage_encoding::coord::Cut, restore: Option<Version>,
    ) -> Result<DeliveryAnswer> {
        let head = db.durable_transactions()?.head();
        db.erasure_reader.require_reading()?;
        let own = head.erases_since(held, restore)?;
        let erasure = db.erasure();
        let mut ends = Vec::with_capacity(own.len());
        for (position, admitted) in own { ends.push(Self::erase_ends(&erasure, position, admitted).await?); }
        let earliest = ends.into_iter().min();
        let masks = Arc::clone(db.erasure_reader.require_reading()?.erasures());
        let own_retired = db.erasure_reader.retired_through(db.options.database);
        let ancestor_retired = head.meta.ancestors().iter().map(|ancestor| {
            let id = uuid::Uuid::from_bytes(ancestor.database_id);
            (id, db.erasure_reader.retired_through(id))
        }).collect();
        Ok((Arc::clone(&head.meta), earliest, Arc::clone(db.log()), masks, own_retired, ancestor_retired))
    }

    async fn exec_follower(self, db: &mut WriterCore, status: &Observations) -> Option<Self> {
        match self {
            Self::ReplayedHead(reply) => {
                let result = Self::exec_replayed_head(db).await;
                finish(db, status, reply, result);
            }
            Self::AssignFollower { owner, reply } => {
                let result = Box::pin(db.open_replica_follower(&owner)).await;
                finish(db, status, reply, result);
            }
            Self::TimeSource(reply) => {
                let result = Ok(Arc::clone(db.log()));
                finish(db, status, reply, result);
            }
            other => return Some(other),
        }
        None
    }

    /// Take only the checks already queued before the refresh. Stop at
    /// the first other command and leave it at normal input priority.
    fn delivery_peers(&self, desk: &mut WriterDesk) -> Vec<DeliveryCheck> {
        const MAX_CHECKS: usize = 64;
        let mut peers = Vec::new();
        if !matches!(self, Self::EraseInflight(_)) { return peers; }
        let available = desk.input.len().min(MAX_CHECKS - 1);
        for _ in 0..available {
            if desk.front.is_some() || desk.barrier.is_some() || desk.pending.is_some() || !desk.controls.is_empty()
                || duty_step::is_due(desk.database.row_expiry_delay().map(|delay| delay.as_nanos()))
            {
                break;
            }
            let Ok(item) = desk.input.try_recv() else { break };
            if let Submission::Control(control) = item {
                if let Self::EraseInflight(check) = *control {
                    peers.push(check);
                    continue;
                }
                desk.front = Some(Submission::Control(control));
            } else {
                desk.front = Some(item);
            }
            break;
        }
        peers
    }

    /// Dispatch the read and delivery checks directly. Only the remaining
    /// controls need the larger frame for the other groups.
    pub(super) async fn execute(self: Box<Self>, desk: &mut WriterDesk) {
        let peers = self.delivery_peers(desk);
        let WriterDesk { database: db, status, .. } = desk;
        match *self {
            Self::ConfirmRead { end, reply } => { let r = Self::confirm_read(db, end).await; finish(db, status, reply, r); }
            Self::MaintenanceCut { horizon, reply } => {
                if !reply.is_closed() { send_reply(reply, Box::pin(desk.maintenance_cut(horizon)).await); }
            }
            Self::Leased(read) => read.execute(db, status).await,
            Self::CertifyReadIndex { end, scope, reply } => { let r = db.seat_lifecycle().certify_read_index(end, scope).await; finish(db, status, reply, r); }
            Self::PlannedHead { end, reply } => { let r = Self::planned_head(db, end).await; finish(db, status, reply, r); }
            Self::EraseInflight(first) => {
                let fresh = db.refresh_for_delivery().await;
                let mut checks = std::iter::once(first).chain(peers).peekable();
                while let Some(mut check) = checks.next() {
                    let result = match &fresh {
                        Ok(()) => Self::exec_erase_inflight(db, check.held, check.restore).await,
                        Err(error) => Err(error.clone()),
                    };
                    status.publish(db);
                    while let Some(next) = checks.next_if(|n| n.held == check.held && n.restore == check.restore) {
                        send_reply(check.reply, result.clone());
                        check = next;
                    }
                    send_reply(check.reply, result);
                }
            }
            Self::AdapterWriter(reply) => {
                let result = db.writes().adapter_writer().await;
                finish(db, status, reply, result);
            }
            Self::AdapterTipSeal(reply) => {
                let result = db.write_view().committed_tip().await;
                finish(db, status, reply, result);
            }
            other => Box::pin(other.execute_remaining(db, status)).await,
        }
    }

    async fn exec_adapter_seals(self, db: &mut WriterCore, status: &Observations) -> Option<Self> {
        match self {
            Self::ReopenAdapterFrame { receipt, requirement, reply } => {
                let result = db.write_view().reopen_adapter_frame(&receipt, requirement).await.map_err(Anomaly::from);
                finish(db, status, reply, result);
            }
            Self::AdapterCutEvidence { position, reply } => {
                let result = db.write_view().adapter_cut_evidence(position).await;
                finish(db, status, reply, result);
            }
            Self::ReadCutOpening { position, reply } => {
                let result = db.write_view().read_cut_opening(position).await;
                finish(db, status, reply, result);
            }
            other => return Some(other),
        }
        None
    }

    async fn exec_cut_openings(self, db: &mut WriterCore, status: &Observations) -> Option<Self> {
        match self {
            Self::PositionHolder { position, reply } => {
                let result = db.write_view().position_holder(position).await;
                finish(db, status, reply, result);
            }
            Self::BirthsFrom { issuer, reply } => {
                let result = db.write_view().births_from(issuer).await;
                finish(db, status, reply, result);
            }
            Self::RequireScopeInPool { writer_epoch, pool, reply } => {
                let result = db.require_scope_in_pool(writer_epoch, pool.as_deref()).await;
                finish(db, status, reply, result);
            }
            other => return Some(other),
        }
        None
    }

    async fn exec_feed_pins(self, db: &mut WriterCore, status: &Observations) -> Option<Self> {
        match self {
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

    async fn exec_erasure_and_seat_ops(self, db: &mut WriterCore, status: &Observations) -> Option<Self> {
        match self {
            Self::ReadMasks(reply) => { let r = db.erasure().read_masks().await; finish(db, status, reply, r); }
            Self::RestoreCapTime { version, reply } => {
                let result = db.fork_history().restore_cap_time(version).await;
                finish(db, status, reply, result);
            }
            Self::RaiseFloor { requested, reply } => { let r = Box::pin(db.raise_floor(requested)).await; finish(db, status, reply, r); }
            other => return Some(other),
        }
        None
    }

    async fn exec_window_and_masks(self, db: &mut WriterCore, status: &Observations) -> Option<Self> {
        match self {
            Self::SetHistoryWindow { window, reply } => { let r = db.set_history_window(window).await; finish(db, status, reply, r); }
            Self::ApplyLineageMasks(reply) => { let r = Box::pin(db.apply_lineage_masks()).await; finish(db, status, reply, r); }
            Self::FinishErases(reply) => { let r = db.erasure_work().finish_erases().await; finish(db, status, reply, r); }
            other => return Some(other),
        }
        None
    }

    async fn exec_hold_leases(self, db: &mut WriterCore, status: &Observations) -> Option<Self> {
        match self {
            Self::SettleHoldLease(reply) => { let r = db.settle_hold_lease().await; finish(db, status, reply, r); }
            Self::SettleLeftHold(reply) => { let r = db.settle_left_family_hold().await; finish(db, status, reply, r); }
            other => return Some(other),
        }
        None
    }

    async fn exec_due_report(db: &mut WriterCore, disposition: Disposition) -> Result<(ReportPosition, DueSet)> {
        if disposition == Disposition::Serving && let Err(error) = db.read_erases_once().await {
            tracing::warn!(database = %db.options.database, code = error.code.name,
                "The erase ledgers were not read for a due report, which therefore counts an unfinished erase");
        }
        db.erasure().due_report(false, disposition).await
    }

    async fn exec_restore_points_and_due(self, db: &mut WriterCore, status: &Observations) -> Option<Self> {
        match self {
            Self::RestorePoints(reply) => { let r = Self::read_restore_points(db).await; finish(db, status, reply, r); }
            Self::HistoryFloor(reply) => finish(db, status, reply, db.history_floor()),
            Self::DueReport { disposition, reply } => {
                let result = Self::exec_due_report(db, disposition).await;
                finish(db, status, reply, result);
            }
            other => return Some(other),
        }
        None
    }

    async fn exec_key_upkeep(self, db: &mut WriterCore, status: &Observations) -> Option<Self> {
        match self {
            Self::ReclaimKeys(reply) => { let r = db.erasure_work().reclaim_keys().await; finish(db, status, reply, r); }
            Self::ReplaceDamagedRoot { damaged, reply } => {
                let r = db.erasure_work().replace_damaged_root(damaged).await;
                finish(db, status, reply, r);
            }
            Self::SettledHead(reply) => { let r = db.write_view().settled_packet().await; finish(db, status, reply, r); }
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
            tracing::warn!(code = error.code.name, "Unobserved pin release failed");
        }
    }

    async fn exec_pins(self, db: &mut WriterCore, status: &Observations) -> Option<Self> {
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
            other => return Some(other),
        }
        None
    }

    async fn exec_openings(self, db: &mut WriterCore, status: &Observations) -> Option<Self> {
        match self {
            Self::Look(reply) => { let r = db.seat_lifecycle().look().await; finish(db, status, reply, r); }
            Self::OpenWriter { writer, reply } => { let r = Box::pin(db.seat_lifecycle().open_writer(writer)).await; finish(db, status, reply, r); }
            Self::OpenWriterWithGrant { writer, grant, reply } => {
                let r = Box::pin(db.seat_lifecycle().open_writer_with_grant(writer, grant)).await;
                finish(db, status, reply, r);
            }
            other => return Some(other),
        }
        None
    }

    async fn exec_seat_controls(self, db: &mut WriterCore, status: &Observations) -> Option<Self> {
        match self {
            Self::SeatGrant(reply) => { let r = Ok(db.seat_lifecycle().seat_grant()); finish(db, status, reply, r); }
            Self::CommittedTenure { epoch, through, reply } => {
                let r = db.seat_status().committed_tenure(epoch, through).await;
                finish(db, status, reply, r);
            }
            Self::Restrict { narrowing, reply } => { let r = db.seat_lifecycle().restrict(narrowing); finish(db, status, reply, r); }
            other => return Some(other),
        }
        None
    }

    async fn exec_refresh(self, db: &mut WriterCore, status: &Observations) -> Option<Self> {
        match self {
            Self::Refresh(reply) => { let r = db.refresh().await; finish(db, status, reply, r); }
            Self::PendingLineageMasks(reply) => { let r = db.pending_lineage_masks().await; finish(db, status, reply, r); }
            Self::DropParkedHistory { log, seal, reply } => {
                let r = db.write_view().drop_parked_history(log.as_ref(), &seal).await;
                finish(db, status, reply, r);
            }
            other => return Some(other),
        }
        None
    }

    async fn exec_roots(self, db: &mut WriterCore, status: &Observations) -> Option<Self> {
        match self {
            Self::LoadBirthRoot(reply) => { let r = db.forks().load_birth_root().await; finish(db, status, reply, r); }
            Self::LoadNewestRoot(reply) => { let r = db.forks().load_newest_root().await; finish(db, status, reply, r); }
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
            Self::SharedBirth { child, origin, window, terms, reply } => {
                let result = db.forks().shared_birth(child, &origin, window, terms).await;
                finish(db, status, reply, result);
            }
            Self::ForkLost { log, durable, child, birth_time, terms, reply } => {
                let result = db.forks().fork_lost(log.as_ref(), &durable, child, birth_time, terms).await;
                finish(db, status, reply, result);
            }
            other => return Some(other),
        }
        None
    }

    async fn exec_restore_queries(self, db: &mut WriterCore, status: &Observations) -> Option<Self> {
        match self {
            Self::ResolveRestoreTime { time, reply } => {
                let r = db.fork_history().resolve_restore_time(time).await;
                finish(db, status, reply, r);
            }
            Self::RecordedRestore { retry, reply } => {
                let r = db.fork_history().recorded_restore(retry).await;
                finish(db, status, reply, r);
            }
            other => return Some(other),
        }
        None
    }

    async fn exec_census_and_retention(self, db: &mut WriterCore, status: &Observations) {
        match self {
            Self::TableTotalsAt { time, reply } => { let r = db.table_totals_at(time).await; finish(db, status, reply, r); }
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
        let Some(ctrl) = self.execute_cuts(db, status).await else { return };
        ctrl.exec_jobs(db, status).await;
    }

    async fn execute_cuts(self, db: &mut WriterCore, status: &Observations) -> Option<Self> {
        let ctrl = self.exec_parts(db, status).await?;
        let ctrl = ctrl.exec_commit_ends(db, status).await?;
        let ctrl = ctrl.exec_lifecycle(db, status).await?;
        let ctrl = ctrl.exec_fork_points(db, status).await?;
        let ctrl = ctrl.exec_restores(db, status).await?;
        ctrl.exec_fork_jobs(db, status).await
    }

    async fn exec_parts(self, db: &mut WriterCore, status: &Observations) -> Option<Self> {
        match self {
            Self::StagePart { admission, id, key, expected, body, visibility, reply } => {
                let staging_limit = db.options.staging_stock_bytes;
                let result = db.stage_stored_part(admission, &id, key, expected, body, staging_limit, &visibility).await;
                finish(db, status, reply, result);
            }
            Self::PublishParts { admission, requirement, id, manifest, tail, within, visibility, turn, require_turn_support, looked_up, reply } => {
                let result = async {
                    let receipt = db.publish_publication_ordered(admission, &id, manifest, tail.as_ref(), within, visibility, turn, require_turn_support, Some(looked_up)).await?;
                    // The publication seals its receipt as a typed submit's (SHARD-v2 R37).
                    db.write_view().submit_packet(receipt, requirement).await.map_err(Anomaly::from)
                }.await;
                finish(db, status, reply.into_reply(), result);
            }
            other => return Some(other),
        }
        None
    }

    async fn exec_commit_ends(self, db: &mut WriterCore, status: &Observations) -> Option<Self> {
        match self {
            Self::ActivateIndexStage { permit, reply } => { let r = permit.execute(db).await; finish(db, status, reply, r); }
            Self::RedeemConflict { epoch, conflict, deadline, reply } => {
                let r = db.redeem_local_conflict(epoch, conflict, deadline).await;
                finish(db, status, reply, r);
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
        terms: rtdb_history::lineage::BirthTerms,
    ) -> Result<ColdImage> {
        let mut forks = db.forks();
        let origin = forks.fork_root(child, from).await?;
        let window = match window { Some(window) => window, None => origin.point.window };
        forks.shared_birth(child, &origin, window, terms).await
    }

    async fn exec_lifecycle(self, db: &mut WriterCore, status: &Observations) -> Option<Self> {
        match self {
            Self::AdapterHandoff { from_epoch, reply } => {
                let r = db.seat_lifecycle().adapter_handoff(from_epoch).await;
                finish(db, status, reply, r);
            }
            Self::Withdraw(reply) => { db.seat_lifecycle().withdraw().await; finish(db, status, reply, Ok(())); }
            Self::ParkCold(reply) => {
                let r = db.seat_lifecycle().park_cold().await;
                finish(db, status, reply, r);
            }
            other => return Some(other),
        }
        None
    }

    async fn exec_fork_points(self, db: &mut WriterCore, status: &Observations) -> Option<Self> {
        match self {
            Self::ForkRoot { child, from, reply } => { let r = db.forks().fork_root(child, from).await; finish(db, status, reply, r); }
            Self::PinForkRoot { time, reply } => { let r = db.forks().fork_point(time).await; finish(db, status, reply, r); }
            Self::RetainedRoot { at, reply } => { let r = db.forks().retained_root(at).await; finish(db, status, reply, r); }
            other => return Some(other),
        }
        None
    }

    async fn exec_restores(self, db: &mut WriterCore, status: &Observations) -> Option<Self> {
        match self {
            Self::RestoreTo { time, reply } => { let r = db.forks().restore_to(time).await; finish(db, status, reply, r); }
            Self::RestoreCut { to, scope, reply } => { let r = db.forks().restore_cut(to, scope).await; finish(db, status, reply, r); }
            Self::ForkImage { child, from, window, terms, reply } => {
                let result = Self::exec_fork_image(db, child, from, window, terms).await;
                finish(db, status, reply, result);
            }
            other => return Some(other),
        }
        None
    }

    async fn exec_fork_jobs(self, db: &mut WriterCore, status: &Observations) -> Option<Self> {
        match self {
            Self::ForkScan(reply) => send_reply(reply, db.flush_writer().fork_scan()),
            Self::MaterializeFork(prepared, reply) => { let r = db.flush_writer().materialize_fork(*prepared).await; finish(db, status, reply, r); }
            other => return Some(other),
        }
        None
    }

    async fn exec_jobs(self, db: &mut WriterCore, status: &Observations) {
        match self {
            Self::JobCheckpoint(reply) => { let r = db.flush_writer().job_checkpoint().await; finish(db, status, reply, r); }
            Self::TrimJobLog(epoch, prepared, reply) => {
                let r = db.flush_writer().trim_prepared(epoch, *prepared).await;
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
        part: Part, visibility: DecisionScope,
    ) -> Result<StagedPart> {
        let looked_up = Arc::new(OwnAnswers::new(&self.memory));
        let body = rtdb_writer_index::publication::directory::stored_body(part)?.with_looked_up(Arc::clone(&looked_up));
        let mut reordering = super::Reordering::new(super::reorder_caller_end(None, admission.grant));
        loop {
            let result = self.call_keyed(|reply| AfterCutControl::StagePart {
                admission, id: id.clone(), key: key.clone(), expected, body: body.clone(),
                visibility: visibility.clone(), reply,
            }).await;
            match result {
                Err(error) if super::Reordering::looks_up(&error) => self.look_up(&mut reordering, &looked_up, error).await?,
                result => return result,
            }
        }
    }

    /// Decide a manifest as one ordered submission and return its receipt with the frame that proves it.
    pub async fn publish_publication(
        &self, admission: PublicationAdmission, id: PublicationId, manifest: [u8; 32], tail: Option<Part>,
        within: Option<HistoryWindow>, visibility: DecisionScope,
    ) -> Result<(Receipt, Option<CommittedPacket>)> {
        self.publish_publication_ordered(admission, id, manifest, tail, within, visibility, Default::default()).await
    }

    /// [`Self::publish_publication`] under the caller's reservation `turn` (SHARD-v2 R40, K1): the decision that assembles the
    /// staged parts is ordered by the database's one reservation book like any turn-bearing decision, and settles the turn with
    /// its receipt. A publication that yields to an earlier live turn whose footprint it would change holds no effect and is
    /// ordered again once that turn ends or lapses, as a submission is. The default turn orders as [`Self::publish_publication`].
    pub async fn publish_publication_ordered(
        &self, admission: PublicationAdmission, id: PublicationId, manifest: [u8; 32], tail: Option<Part>,
        within: Option<HistoryWindow>, visibility: DecisionScope, turn: rtdb_tx_contract::reservation::Turn,
    ) -> Result<(Receipt, Option<CommittedPacket>)> {
        self.publish_publication_with_requirement(admission, CommitRequirement::Standard, id, manifest, tail, within, visibility, turn, false).await
    }

    /// Orders Publish with the client stamp committed into the manifest's decision.
    /// Hosted requests for a dedicated turn require its configured support on fresh ordering.
    pub async fn publish_publication_with_requirement(
        &self, admission: PublicationAdmission, requirement: CommitRequirement, id: PublicationId, manifest: [u8; 32], tail: Option<Part>,
        within: Option<HistoryWindow>, visibility: DecisionScope, turn: rtdb_tx_contract::reservation::Turn,
        require_turn_support: bool,
    ) -> Result<(Receipt, Option<CommittedPacket>)> {
        let caller_end = super::reorder_caller_end(within, admission.grant);
        let (looked_up, mut reordering) = (Arc::new(OwnAnswers::new(&self.memory)), super::Reordering::new(caller_end));
        loop {
            let mut applied = self.watch_applied();
            let result = self.call_publication(|reply| AfterCutControl::PublishParts {
                admission, requirement, id: id.clone(), manifest, tail: tail.clone(), within, visibility: visibility.clone(), turn: turn.clone(),
                require_turn_support, looked_up: Arc::clone(&looked_up), reply }).await;
            if let super::Attempt::Answered(result) = self.finish_attempt(result, &mut reordering, &mut applied, &looked_up).await? { return result; }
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
        &self, epoch: u64, conflict: rtdb_tx_contract::reservation::ticket::AfterConflict,
        deadline: Timestamp,
    ) -> Result<rtdb_tx_contract::reservation::ticket::Grant> {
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
    pub async fn tx_status(&self, key: &rtdb_domain::retry_identity::RetryIdentity) -> Result<Receipt> {
        let key = key.clone();
        self.call_control(|reply| WriterControl::TxStatus { key, reply }).await
    }

    pub async fn anchored_receipt(
        &self, key: &rtdb_domain::retry_identity::RetryIdentity, namespace: Option<[u8; 32]>, anchor: rtdb_storage_encoding::id::Place, wanted: rtdb_tx_contract::receipt::ReceiptMatch,
    ) -> Result<Receipt> {
        let key = key.clone();
        self.call_control(|reply| WriterControl::TxStatusAt { key, namespace, anchor, wanted, reply }).await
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
        served.differences(log.log().as_ref(), log.codec(), &catalogs, retention).await
    }

    pub async fn applied_frontier(&self) -> Result<rtdb_fold_contract::head::AppliedFrontier> {
        Ok(self.call_control(WriterControl::AppliedHead).await?.frontier())
    }

    /// The activations pending at the applied head ([`rtdb_writer_index::index_stages::standing_index_stages`]).
    pub async fn applied_index_stages(
        &self, buffers: &Arc<rtdb_unit_store::cache::BufferPool>, memory: &Arc<rtdb_budget::memory::MemoryBudget>,
    ) -> Result<Vec<rtdb_domain::typed_tables::IndexActivation>> {
        let head = self.call_control(WriterControl::AppliedHead).await?;
        rtdb_writer_index::index_stages::standing_index_stages(&head, buffers, memory, head.cut()).await
    }

    /// Whether the applied head can hold a row that expires. It reads no row.
    pub async fn may_hold_expiring_rows(&self) -> Result<bool> {
        let head = self.call_control(WriterControl::AppliedHead).await?;
        let may_hold = super::super::expiry::expiry_indexes(&head).next().is_some();
        Ok(may_hold)
    }

    /// The cut predecessor time and census floor of the applied head. They hold no row.
    pub async fn applied_census_floor(&self) -> Result<(Option<Timestamp>, Timestamp)> {
        let head = self.call_control(WriterControl::AppliedHead).await?;
        Ok((head.cut().predecessor_time(), head.meta.census_floor()))
    }

    /// The instant-series blocks of `table` the applied head holds, and the rows in them.
    pub async fn instant_block_counts(&self, table: &rtdb_storage_encoding::id::TableRef) -> Result<(Version, usize, usize)> {
        let head = self.call_control(WriterControl::AppliedHead).await?;
        let blocks = || head.instant_series().series().iter()
            .filter(|(key, _)| key.table == *table).flat_map(|(_, store)| store.blocks().iter());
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
        &self, held: rtdb_storage_encoding::coord::Cut, restore: Option<Version>,
    ) -> Result<DeliveryAnswer> {
        self.call_control(|reply| WriterControl::EraseInflight(DeliveryCheck { held, restore, reply })).await
    }

    /// Captures the log's verified clock; the keeper round runs on the caller's task.
    pub async fn keeper_time(&self) -> Result<Arc<dyn RtdbLog>> {
        self.call_control(WriterControl::TimeSource).await
    }

    pub async fn adapter_writer(&self) -> Result<AdapterWriter> {
        self.call_control(WriterControl::AdapterWriter).await
    }

    pub async fn adapter_handoff(&self, from_epoch: Option<u64>) -> Result<AdapterHandoff> {
        self.call_after_cut(|reply| AfterCutControl::AdapterHandoff { from_epoch, reply }).await
    }

    pub async fn adapter_tip_seal(&self) -> Result<Option<CommittedPacket>> {
        self.call_control(WriterControl::AdapterTipSeal).await
    }

    /// Opens a retained Home decision after comparing the nominated receipt with the durable row.
    pub async fn reopen_adapter_frame(&self, receipt: Receipt, requirement: CommitRequirement) -> Result<Option<CommittedPacket>> {
        self.call_control(|reply| WriterControl::ReopenAdapterFrame { receipt, requirement, reply }).await
    }

    pub async fn adapter_cut_evidence(&self, position: u64) -> Result<Option<CommittedPacket>> {
        self.call_control(|reply| WriterControl::AdapterCutEvidence { position, reply }).await
    }

    pub async fn read_cut_opening(&self, position: u64) -> Result<Option<crate::cut_evidence::CutOpening>> {
        self.call_control(|reply| WriterControl::ReadCutOpening { position, reply }).await
    }

    /// Whose line held `position` of this database's history ([`crate::cut_evidence::PositionHolder`]).
    pub async fn position_holder(&self, position: u64) -> Result<crate::cut_evidence::PositionHolder> {
        self.call_control(|reply| WriterControl::PositionHolder { position, reply }).await
    }

    /// The signed births that lead from this database to its ancestor `issuer`, the nearest first. `None` where one is gone.
    pub async fn births_from(&self, issuer: rtdb_storage_encoding::coord::DatabaseId) -> Result<Option<Vec<CommittedPacket>>> {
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

    pub async fn erase_site(&self) -> Result<crate::EraseSite> {
        self.call_control(WriterControl::EraseSite).await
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

    /// Refuses every answer of a cell that another region replaced or may have replaced. A caller asks after it computed the
    /// answer. A database outside every cell always passes.
    pub fn require_region(&self) -> Result<RegionServed> { self.log.fence().require_region() }

    /// What the loss of the region would cost this database now. `None` while no writer serves here, and in a cell that
    /// ships no recovery image, where a loss costs everything.
    pub fn region_exposure(&self) -> Option<RegionExposure> {
        let snapshot = self.snapshot.borrow().clone()?;
        let coverage = self.log.fence().coverage(uuid::Uuid::from_bytes(self.database_id))?;
        let (covered, census_us) = coverage.recoverable();
        let covered = covered.unwrap_or_else(|| super::decisions::inherited(snapshot.decision.acknowledged_meta()));
        Some(RegionExposure {
            versions: ports_step::region_exposure_versions(snapshot.decision.acknowledged_cut().basis.version().0, covered),
            census_us,
        })
    }

    async fn committed_masks(&self) -> Result<std::sync::Arc<rtdb_fold_core::erasure::LineageErasures>> {
        let closed = self.input.is_closed();
        let snapshot = if closed { None } else { self.snapshot.borrow().clone() };
        let is_live = snapshot.as_ref().is_some_and(|s| s.decision.is_live());
        if let Some(snapshot) = ports_step::mask_snapshot(closed, snapshot, is_live) {
            let descent = snapshot.decision.head().meta.descent();
            let chain = rtdb_maintenance::jobs::lineage_chain(
                snapshot.domain_objects.as_ref(), uuid::Uuid::from_bytes(self.database_id), descent,
            );
            return snapshot.erasures.refresh(chain, rtdb_erase_ledger::erase_ledger::AncestorMarks::Fresh).await;
        }
        self.call_control(WriterControl::ReadMasks).await
    }

    /// Reads the floor in force now from what the cell records of this database (`CutView` CV1), on the caller's task.
    pub async fn read_floor_in_force(&self) -> Result<u64> {
        let database = uuid::Uuid::from_bytes(self.database_id);
        let standing = self.standings.read(database).await.map_err(StorageRefusal::anomaly)?.ok_or_else(|| Anomaly::from_code(
            crate::errors::FLOOR_UNREAD, "The cell has no record of the database, so no floor in force admits a cut",
        ))?;
        Ok(super::super::floor_of(&standing).position)
    }

    /// The published snapshot while this writer serves, its input is open and the snapshot holds a committed head.
    fn standing_snapshot(&self) -> Option<Arc<super::PublishedSnapshot>> {
        let (is_writer, has_failure) = {
            let status = self.status.borrow();
            (matches!(status.role, Role::Writer(_)), status.failure.is_some())
        };
        if !ports_step::local_head_status_ok(self.input.is_closed(), is_writer, has_failure) { return None; }
        let snapshot = self.snapshot.borrow().clone()?;
        ports_step::local_head_stand_ok(snapshot.committed.is_some(), snapshot.seat.closed(), snapshot.seat.unsettled()).then_some(snapshot)
    }

    /// The writer's latest locally published durable head, without a Logkeeper quorum round.
    /// Returns `None` unless the writer is seated and healthy, has no owed erasure notice,
    /// has not observed a fence or unknown append outcome, and its exact mirror covers
    /// both the local restorable floor and the published acknowledged cut.
    pub fn local_committed_head(&self) -> Option<HeadState> {
        let snapshot = self.standing_snapshot()?;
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

    /// Withdraws the writer, and answers once every append in flight has.
    pub async fn withdraw(&self) -> Result<()> { self.call_after_cut(AfterCutControl::Withdraw).await }

    pub async fn park_cold(&self) -> Result<ColdParked> { self.call_after_cut(AfterCutControl::ParkCold).await }

    #[allow(clippy::too_many_arguments)]
    pub async fn fork_image(
        &self, child: Uuid, from: ForkFrom, window: Option<Duration>,
        terms: rtdb_history::lineage::BirthTerms,
    ) -> Result<ColdImage> {
        self.call_after_cut(|reply| AfterCutControl::ForkImage {
            child, from, window, terms, reply,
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

    /// Wait for one background cut before scheduling maintenance. Returns whether a cut was
    /// observed. A receipt request only joins a cut for an already committed, unpublished bound.
    /// Completion, withdrawal and failure all wake the caller, which must still issue its barrier.
    pub async fn wait_for_maintenance_cut(&self, horizon: Option<Timestamp>) -> Result<bool> {
        let current = self.call_control(|reply| WriterControl::MaintenanceCut { horizon, reply }).await?;
        let Some(mut observed) = current else { return Ok(false); };
        let _ = observed.changed().await;
        Ok(true)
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

    /// The committed packet that ends at the head this writer settled.
    pub async fn settled_head(&self) -> Result<Option<CommittedPacket>> {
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

    /// Restores to the exact cut `to`, for a caller that names the restore with the retry key of `scope`.
    pub async fn restore_cut(&self, to: TerminalCut, scope: RestoreScopeChange) -> Result<RecordedRestore> {
        self.call_after_cut(|reply| AfterCutControl::RestoreCut { to, scope, reply }).await
    }

    pub async fn accept_job(&self, request: JobRequest, reply_job: JobReply) -> Result<Option<Decision>> {
        let root = request.root;
        let Some(request) = super::super::flush::prepare_job(&request, reply_job)? else { return Ok(None) };
        let res = self.publish_maintenance(request, &root).await;
        let overtaken = res.as_ref().is_err_and(|e| e.has_detail(public::LEDGER_OVERTAKEN));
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
                tracing::warn!(code = error.code.name, "Reclamation will retry fork materialization");
            }
            if let Err(error) = self.checkpoint_job().await {
                tracing::warn!(code = error.code.name, "Reclamation will retry the catalog checkpoint");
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
            if let Some((epoch, plan)) = installed {
                let prepared = plan.prepare().await?;
                self.call_after_cut(|reply| AfterCutControl::TrimJobLog(epoch, Box::new(prepared), reply)).await?;
            }
        }
        Ok(())
    }

    /// Reads what a writer would open from before its takeover. The same handle then opens that writer from what it read.
    pub async fn look(&self) -> Result<()> { self.call_control(WriterControl::Look).await }

    pub async fn open_writer(&self, writer: Writer) -> Result<Opened> {
        self.call_control(|reply| WriterControl::OpenWriter { writer, reply }).await
    }

    pub async fn open_writer_with_grant(&self, writer: Writer, grant: SeatGrant) -> Result<Opened> {
        self.call_control(|reply| WriterControl::OpenWriterWithGrant { writer, grant, reply }).await
    }

    pub async fn seat_grant(&self) -> Result<SeatGrant> {
        self.call_control(WriterControl::SeatGrant).await
    }

    /// The present generation of the writer's hold and the packet that ends at `through`, only while this actor holds the
    /// tenure `epoch` and committed that packet in it.
    pub async fn committed_tenure(&self, epoch: WriterEpoch, through: Lsn) -> Result<(Generation, CommittedPacket)> {
        self.call_control(|reply| WriterControl::CommittedTenure { epoch, through, reply }).await
    }

    pub async fn restrict(&self, narrowing: Narrowing) -> Result<Drained> {
        self.call_control(|reply| WriterControl::Restrict { narrowing, reply }).await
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

    pub async fn drop_parked_history(&self, log: Arc<dyn RtdbLog>, seal: DurableRoot) -> Result<()> {
        self.call_control(|reply| WriterControl::DropParkedHistory { log, seal, reply }).await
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

    pub async fn shared_birth(
        &self, child: Uuid, origin: &ChildBasis, window: Duration,
        terms: rtdb_history::lineage::BirthTerms,
    ) -> Result<ColdImage> {
        let origin = Box::new(origin.clone());
        self.call_control(|reply| WriterControl::SharedBirth { child, origin, window, terms, reply }).await
    }

    /// The successor of a declared loss, born on the root that the lost log had installed.
    pub async fn fork_lost(
        &self, log: Arc<dyn RtdbLog>, durable: &DurableRoot, child: Uuid, birth_time: Timestamp,
        terms: rtdb_history::lineage::BirthTerms,
    ) -> Result<ColdImage> {
        let durable = durable.clone();
        self.call_control(|reply| WriterControl::ForkLost { log, durable, child, birth_time, terms, reply }).await
    }

    pub async fn resolve_restore_time(&self, time: Timestamp) -> Result<TerminalCut> {
        self.call_control(|reply| WriterControl::ResolveRestoreTime { time, reply }).await
    }

    /// The restore that `retry` recorded, if this database's history holds it.
    pub async fn recorded_restore(&self, retry: [u8; 32]) -> Result<Option<RecordedRestore>> {
        self.call_control(|reply| WriterControl::RecordedRestore { retry, reply }).await
    }

    pub async fn table_totals_at(&self, time: Option<Timestamp>) -> Result<(TableTotals, Timestamp)> {
        self.call_control(|reply| WriterControl::TableTotalsAt { time, reply }).await
    }

    /// The evidence that clears an answer read at the recorded head, or `None` where an erase is ahead of its masks.
    pub async fn confirm_recorded_masks(&self, recorded: u64) -> Result<Option<RegionServed>> {
        let confirmed = self.call_control(|reply| WriterControl::ConfirmRecordedMasks { recorded, reply }).await?;
        let region = self.require_region()?;
        Ok(confirmed.then_some(region))
    }

    pub async fn retention_floor(&self, witnessed: Option<rtdb_domain::lapse::WitnessedLower>) -> Result<RestorableFloor> {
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
        let mut first_core = cell.writer(DATABASE, 1).await;
        first_core.options.flush_max_age = std::time::Duration::from_secs(60);
        first_core.flush_cut.policy.max_age = std::time::Duration::from_secs(60);
        let first = WriterHandle::new(first_core);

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
                first.seat_lifecycle().park_cold().await.unwrap();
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
