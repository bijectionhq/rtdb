use std::{collections::BTreeMap, sync::Arc, time::Duration};

use logkeeper_contract::{Checkpoint, Head, HeadVersion, Lsn, RootBasis, SegmentRef, Versioned};
use rtdb_fold_core::erasure::EraseInflight;
use rtdb_fold_persisted::{
    census::Aggregate,
    persisted::history::{ForkFrom, RestorableRange},
    durable_roots::{ColdImage, recovery::{Withdrawn, Won}},
    catalog::Decision,
};
use rtdb_history::lineage::restore::RestoreScopeChange;
use rtdb_log::{DatabaseLog, FreshProbe, restorable_floor::RestorableFloor, writer_seal::WriterSeal};
use rtdb_maintenance::jobs::{JobReply, JobRequest, JobRoot};
use rtdb_history::history_pin::{CursorPinCommand, CursorPinGrant, HistoryPinState};
use rtdb_tx::publication::{Part, PartKey, PublicationId};
use rtdb_typed::{
    changes::{KeySelector, WriterChangeCursor, lanes::{Lane, LaneGuard}},
    submit::{HistoryWindow, SubmitSeal, reaction::{ReactionAddress, ReactionFiring, ReactionLaneLookup}},
};
use rtdb_value::coord::TerminalCut;
use rtdb_store::{fork_upload::staging::WritingForkStaging};
use crate::due::{Disposition, DueSet, ReportPosition};
use {
    rtdb_history::fork_filter::ForkFilter,
    rtdb_typed::submit::{AdapterHandoff, AdapterWriter},
    rtdb_value::{coord::{TimedCut as Cut, DatabaseId, Version}, timestamp::Timestamp},
};

use super::*;
use crate::{
    ColdParked, Drained, EquivocationReport, ChildBasis, PinnedRoot, Narrowing, ReadTo, RecordedHeadRestore, RecordedRestore, Restored,
    Roll, SeatGrant, SegmentReading,
};
use crate::publication::StagedPart;

pub(super) enum ForkImageCut {
    Ordinary(ForkFrom),
    Certified { proof: rtdb_history::evidence::CarriedVersionCut, time: Timestamp },
}

/// Typed immediate control and query operations executed on the writer actor task.
pub(super) enum WriterControl {
    JobRoot(Reply<Option<JobRoot>>),
    /// The newest root of each shard other than home that runs here, in its own catalog (SHARD-v2 §2, §5.1 K11).
    OwnerJobRoots(Reply<Vec<JobRoot>>),
    RetirementOwners(Reply<Vec<rtdb_maintenance::jobs::RetirementOwner>>),
    /// A job's output published into the own catalog of the shard `owner` by its writer (SHARD-v2 §2, §5.1 K11).
    OwnerPublication {
        owner: rtdb_format::log_record::shard::ShardId,
        request: Box<rtdb_fold_persisted::catalog::PublicationRequest>,
        reply: Reply<Decision>,
    },
    Plane { request: super::super::plane::PlaneRequest, reply: Reply<super::super::plane::PlaneAnswer> },
    RequireDedicatedTurn { epoch: u64, reply: Reply<()> },
    Turns(Reply<Arc<dyn super::super::turns::TurnAuthority>>),
    BaseTurns(Reply<Arc<dyn super::super::turns::TurnAuthority>>),
    StartShards { shards: std::num::NonZeroU32, reply: Reply<()> },
    ConfirmRead { cut: rtdb_log::FreshCut, reply: Reply<()> },
    CertifyReadIndex { cut: rtdb_log::FreshCut, scope: Option<rtdb_typed::read::ReadIndexScope>, reply: Reply<super::super::ReadIndex> },
    PlannedHead { cut: rtdb_log::FreshCut, reply: Reply<(HeadState, rtdb_fold_core::erasure::LedgerMark)> },
    TxStatus { key: Vec<u8>, reply: Reply<Receipt> },
    TxStatusAt {
        key: Vec<u8>, namespace: Option<[u8; 32]>, anchor: rtdb_value::id::Place, wanted: rtdb_tx::transact::ReceiptMatch, reply: Reply<Receipt>,
    },
    BaseReceiptAt {
        key: Vec<u8>, namespace: Option<[u8; 32]>, anchor: rtdb_value::id::Place, wanted: rtdb_tx::transact::ReceiptMatch, reply: Reply<Receipt>,
    },
    SettleShardErase { receipt: Receipt, reply: Reply<Receipt> },
    TxStatusScoped { key: Vec<u8>, labels: LabelScope, receipt_namespace: [u8; 32], reply: Reply<Receipt> },
    AppliedHead(Reply<HeadState>),
    AuthenticatedRuntimeOpening(Reply<(crate::runtime::AuthenticatedOpening, Result<()>)>),
    PinRead { at: Version, reply: Reply<(super::super::read_pins::ReadPin, HeadState)> },
    AnswerCustody {
        capture: Box<dyn FnOnce(&super::super::WriterCore) -> Result<Box<dyn std::any::Any + Send>> + Send>,
        reply: Reply<Box<dyn std::any::Any + Send>>,
    },
    ReplayedHead(Reply<(Version, HeadState)>),
    AssignFollower { owner: Arc<()>, reply: Reply<super::super::FollowerSeed> },
    EraseInflight {
        positions: Vec<u64>,
        reply: Reply<(EraseInflight, BTreeMap<u64, EraseInflight>, Option<rtdb_log::KeeperTime>)>,
    },
    KeeperTime(Reply<rtdb_log::KeeperTime>),
    AdapterWriter(Reply<AdapterWriter>),
    AdapterTipSeal(Reply<Option<WriterSeal>>),
    ReopenAdapterFrame { receipt: Receipt, reply: Reply<Option<rtdb_log::sealed_frame::SealedFrame>> },
    ExactSeal { position: u64, reply: Reply<Option<WriterSeal>> },
    AdapterExactSeal { position: u64, reply: Reply<Option<WriterSeal>> },
    AdapterFrameDigest { position: u64, reply: Reply<[u8; 32]> },
    AdapterCutEvidence { position: u64, reply: Reply<Option<rtdb_log::sealed_frame::SealedFrame>> },
    RequireScopeInPool { writer_epoch: u64, pool: Option<String>, reply: Reply<()> },
    HoldFeed { name: String, after: u64, until: Timestamp, reply: Reply<Cut> },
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
    RequireDeclaredKeyHistory { table: rtdb_value::id::TableRef, key: KeySelector, predecessor: Version, reply: Reply<()> },
    EraseSite(Reply<crate::EraseSite>),
    ReadMasks(Reply<std::sync::Arc<rtdb_fold_core::erasure::LineageErasures>>),
    ObserveHead(Reply<()>),
    Roll(Reply<Roll>),
    SealParked { parked: ColdParked, reply: Reply<Versioned<Head>> },
    RestoreCapTime { version: Version, reply: Reply<Option<Timestamp>> },
    SetHistoryWindow { window: Duration, reply: Reply<()> },
    RaiseFloor { requested: u64, reply: Reply<rtdb_tx::floor::FloorRaise> },
    EditCensusRegister { declaration: rtdb_format::census::CensusRegister, reply: Reply<()> },
    ApplyLineageMasks(Reply<bool>),
    RestorePoints(Reply<(Timestamp, Duration, RestorableRange)>),
    HistoryFloor(Reply<Timestamp>),
    DueReport { disposition: Disposition, reply: Reply<(ReportPosition, DueSet)> },
    ReclaimKeys(Reply<()>),
    ReadSuspended { to: ReadTo, retry_from: Option<u64>, reply: Reply<Option<SegmentReading>> },
    ReleaseSegments { through: u64, reply: Reply<()> },
    SettledHead(Reply<Option<(u64, [u8; 32], Option<WriterSeal>)>>),
    PinTime { name: String, time: Timestamp, expires: Timestamp, reply: Reply<HistoryPinState> },
    ReleasePin { name: String, reply: Reply<()> },
    OpenWriter { won: Box<Won>, reply: Reply<Version> },
    OpenWriterWithGrant { won: Box<Won>, grant: SeatGrant, reply: Reply<Version> },
    SeatGrant(Reply<SeatGrant>),
    Restrict { narrowing: Narrowing, reply: Reply<Drained> },
    TakeEquivocation(Reply<Option<EquivocationReport>>),
    ReadFresh { probe: FreshProbe, reply: Reply<()> },
    Refresh(Reply<()>),
    LoadBirthRoot(Reply<()>),
    LoadNewestRoot(Reply<()>),
    DropParkedHistory { log: DatabaseLog, segment: SegmentRef, coverage: Checkpoint, reply: Reply<()> },
    PendingLineageMasks(Reply<bool>),
    ColdForkPoint { child: Uuid, from: ForkFrom, reply: Reply<ChildBasis> },
    FilteredBirth { child: Uuid, origin: Box<ChildBasis>, window: Duration, filter: ForkFilter, cut: Cut, staging: Option<WritingForkStaging>, reply: Reply<ColdImage> },
    SharedBirth { child: Uuid, origin: Box<ChildBasis>, window: Duration, staging: Option<WritingForkStaging>, reply: Reply<ColdImage> },
    RequireUnplacedSince { log: DatabaseLog, after: Lsn, reply: Reply<()> },
    ForkLost { log: DatabaseLog, durable: Checkpoint, child: Uuid, birth_time: Timestamp, custody_edep: Option<u64>, reply: Reply<(ColdImage, RootBasis, Option<crate::runtime::SuccessorSources>)> },
    ResolveRestoreTime { log: DatabaseLog, time: Timestamp, reply: Reply<TerminalCut> },
    RecordedHeadRestore { log: DatabaseLog, retry: [u8; 32], reply: Reply<Option<RecordedHeadRestore>> },
    RecordedRestore { retry: [u8; 32], reply: Reply<Option<RecordedRestore>> },
    CheckRestoreAtHead { log: DatabaseLog, to: TerminalCut, reply: Reply<bool> },
    RestoreColdCut {
        custody_edep: Option<u64>,
        log: DatabaseLog,
        to: TerminalCut,
        expected: HeadVersion,
        scope: RestoreScopeChange,
        reply: Reply<(Versioned<Head>, Option<RecordedRestore>)>,
    },
    RestoreCold { log: DatabaseLog, time: Timestamp, expected: HeadVersion, reply: Reply<(Versioned<Head>, Restored)> },
    RecordedCensusAt { time: Option<Timestamp>, reply: Reply<(Aggregate, Timestamp)> },
    ConfirmRecordedMasks { recorded: u64, reply: Reply<bool> },
    RetentionFloor { witnessed: Option<Timestamp>, reply: Reply<RestorableFloor> },
    ErasuresOnlySince { after: u64, reply: Reply<Option<u64>> },
}

/// Typed control operations that wait for any in-flight flush cut upload to finish before running.
pub(super) enum ConflictAuthority {
    Local(rtdb_typed::reservation::Grant),
    Home(Arc<dyn super::super::turns::TurnAuthority>),
}

pub(super) enum AfterCutControl {
    RedeemConflict {
        epoch: u64,
        conflict: rtdb_typed::reservation::AfterConflict,

        deadline: Timestamp,
        reply: Reply<ConflictAuthority>,
    },
    StagePart {
        admission: PublicationAdmission,
        id: PublicationId,
        key: PartKey,
        expected: Option<[u8; 32]>,
        part: Part,
        reply: Reply<StagedPart>,
    },
    PublishParts {
        admission: PublicationAdmission,
        id: PublicationId,
        manifest: [u8; 32],
        tail: Option<Part>,
        within: Option<HistoryWindow>,
        visibility: DecisionVisibility,
        seal: SubmitSeal,
        /// The reservation turn the assembled decision is ordered by (SHARD-v2 R40).
        turn: rtdb_typed::reservation::Turn,
        require_turn_support: bool,
        custody_edep: Option<u64>,
        adoption: rtdb_typed::erase::binding::AdoptionEvidence,
        reply: Reply<(Receipt, Option<rtdb_log::sealed_frame::SealedFrame>)>,
    },
    AbandonParts {
        admission: PublicationAdmission,
        id: PublicationId,
        manifest: [u8; 32],
        reply: Reply<u64>,
    },
    AdapterHandoff { from_epoch: Option<u64>, reply: Reply<AdapterHandoff> },
    Withdraw(Reply<Option<Withdrawn>>),
    ParkCold(Reply<ColdParked>),
    ForkImage {
        child: Uuid,
        from: ForkImageCut,
        window: Option<Duration>,
        window_cap: Duration,
        selection: Option<(ForkFilter, Cut)>,
        staging: Option<WritingForkStaging>,
        reply: Reply<ColdImage>,
    },
    ForkRoot { child: Uuid, from: ForkFrom, reply: Reply<ChildBasis> },
    PinForkRoot { time: Timestamp, reply: Reply<PinnedRoot> },
    RetainedRoot { at: Option<u64>, reply: Reply<(u64, [u8; 32])> },
    ForkAt { child: DatabaseId, at: u64, reply: Reply<(u64, [u8; 32])> },
    RestoreTo { time: Timestamp, keep_undone: Option<String>, reply: Reply<Restored> },
    AcceptJob { request: JobRequest, reply_job: JobReply, reply: Reply<Option<Decision>> },
}

fn finish<T>(db: &WriterCore, status: &Observations, reply: Reply<T>, result: Result<T>) {
    status.publish(db);
    let _ = reply.send(result);
}

impl WriterControl {
    pub(super) async fn execute(self, db: &mut WriterCore, status: &Observations) {
        match self {
            Self::JobRoot(reply) => {
                let result = Ok(db.flush_read().job_root());
                finish(db, status, reply, result);
            }
            Self::OwnerJobRoots(reply) => {
                let result = Ok(db.flush_read().owner_job_roots());
                finish(db, status, reply, result);
            }
            Self::RetirementOwners(reply) => {
                let result = db.plane().retirement_owners(db);
                finish(db, status, reply, result);
            }
            Self::OwnerPublication { owner, request, reply } => {
                let result = db.flush_writer().publish_owner_job(owner, *request).await;
                finish(db, status, reply, result);
            }
            Self::Plane { request, reply } => {
                let plane = db.plane();
                let result = plane.call(db, request).await;
                finish(db, status, reply, result);
            }
            Self::Turns(reply) => {
                let plane = db.plane();
                let result = plane.turns(db).await;
                finish(db, status, reply, result);
            }
            Self::BaseTurns(reply) => finish(db, status, reply, Ok(db.local_turns())),
            Self::RequireDedicatedTurn { epoch, reply } => {
                let result = db.write_view().require_adapter_epoch(epoch).and_then(|()| db.require_dedicated_turn());
                finish(db, status, reply, result);
            }
            Self::StartShards { shards, reply } => {
                let result = db.start_shards_with(shards).await;
                finish(db, status, reply, result);
            }
            Self::ConfirmRead { cut, reply } => {
                let result = db.seat_lifecycle().confirm_cut(cut).await.map(drop);
                finish(db, status, reply, result);
            }
            Self::CertifyReadIndex { cut, scope, reply } => {
                let result = db.seat_lifecycle().certify_read_index(cut, scope).await;
                finish(db, status, reply, result);
            }
            Self::PlannedHead { cut, reply } => {
                let database = db;
                let result = async {
                    if let Some(home) = database.is_sharded().then(|| database.plane().home_head(database)).flatten() {
                        return Ok((home, database.erasure_reader.mark()));
                    }
                    if !matches!(database.role(), Role::Writer(_)) {
                        return Err(no_writer());
                    }
                    database.seat_lifecycle().confirm_cut(cut).await?;
                    Ok((database.head(), database.erasure_reader.mark()))
                }
                .await;
                finish(database, status, reply, result);
            }
            Self::TxStatus { key, reply } => {
                let result = db.writes().tx_status(&key).await;
                finish(db, status, reply, result);
            }
            Self::TxStatusAt { key, namespace, anchor, wanted, reply } => {
                let result = db.writes().anchored_receipt(&key, namespace, anchor, wanted).await;
                finish(db, status, reply, result);
            }
            Self::BaseReceiptAt { key, namespace, anchor, wanted, reply } => {
                let query = crate::runtime::AnchoredReceipt { key: &key, namespace, anchor, wanted };
                let result = db.writes().base_anchored_receipt(query).await;
                finish(db, status, reply, result);
            }
            Self::SettleShardErase { receipt, reply } => {
                let result = db.plane().ledger_erase(db, receipt).await;
                finish(db, status, reply, result);
            }
            Self::TxStatusScoped { key, labels, receipt_namespace, reply } => {
                let result = db
                    .writes()
                    .tx_status_scoped(&key, WriteAuthority { labels: Some(&labels), receipt_namespace })
                    .await;
                finish(db, status, reply, result);
            }
            Self::PinRead { at, reply } => {
                let result = db.pin_read(at);
                finish(db, status, reply, result);
            }
            Self::AnswerCustody { capture, reply } => {
                let result = capture(db);
                finish(db, status, reply, result);
            }
            Self::AppliedHead(reply) => {
                let result = Ok(db.head());
                finish(db, status, reply, result);
            }
            Self::AuthenticatedRuntimeOpening(reply) => {
                let seated_open = db.require_locally_clear().and_then(|()| {
                    db.seat.health.ready().map(|_| ()).ok_or_else(|| Anomaly::from_code(
                        crate::errors::CUT_NOT_APPLIED,
                        "The runtime can only open over an authenticated database prefix",
                    ))
                });
                let opening = crate::runtime::AuthenticatedOpening::from_head(db.database_id(), &db.head().meta);
                let result = Ok((opening, seated_open));
                finish(db, status, reply, result);
            }
            Self::ReplayedHead(reply) => {
                let result = async {
                    let applied = db.head().cut();
                    db.head_at(applied).await?;
                    let state = db.state();
                    Ok((state.stream.version(state.head)?, db.head()))
                }
                .await;
                finish(db, status, reply, result);
            }
            Self::AssignFollower { owner, reply } => {
                let result = db.open_replica_follower(&owner).await;
                finish(db, status, reply, result);
            }
            Self::EraseInflight { positions, reply } => {
                let result = async {
                    let erasure = db.erasure();
                    let (current, witnesses) = erasure.erase_inflight();
                    let mut bounds = BTreeMap::new();
                    for position in positions {
                        bounds.insert(position, erasure.recorded_inflight(position).await?);
                    }
                    Ok((current, bounds, witnesses))
                }
                .await;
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
                let result = db.write_view().tip_seal().await;
                finish(db, status, reply, result);
            }
            Self::ReopenAdapterFrame { receipt, reply } => {
                let result = if db.is_sharded() {
                    db.plane().seal(db, receipt).await.map(|(_, frame)| frame)
                } else {
                    db.write_view().adapter_exact_seal(&receipt).await
                };
                finish(db, status, reply, result);
            }
            Self::ExactSeal { position, reply } => {
                let result = db.write_view().exact_seal(position).await;
                finish(db, status, reply, result);
            }
            Self::AdapterExactSeal { position, reply } => {
                let result = async {
                    let view = db.write_view();
                    if let Some(seal) = view.exact_seal(position).await? {
                        return Ok(Some(seal));
                    }
                    Ok(view.adapter_cut_evidence(position).await?.map(|cut| cut.witness))
                }
                .await;
                finish(db, status, reply, result);
            }
            Self::AdapterFrameDigest { position, reply } => {
                let result = db.write_view().adapter_frame_digest(position).await;
                finish(db, status, reply, result);
            }
            Self::AdapterCutEvidence { position, reply } => {
                let result = db.write_view().adapter_cut_evidence(position).await;
                finish(db, status, reply, result);
            }
            Self::RequireScopeInPool { writer_epoch, pool, reply } => {
                let result = db.require_scope_in_pool(writer_epoch, pool.as_deref()).await;
                finish(db, status, reply, result);
            }
            Self::HoldFeed { name, after, until, reply } => {
                let result = db.forks().pin_feed(&name, after, until).await;
                finish(db, status, reply, result);
            }
            Self::UpdateCursorPin { name, command, reply } => {
                let result = db.forks().update_cursor_pin(name, command).await;
                finish(db, status, reply, result);
            }
            Self::OpenReactionLane { address, principal, guard, reply } => {
                let result = db.open_reaction_lane(&address, principal, guard).await;
                let _ = reply.send(result);
            }
            Self::LookupReactionLayout { id, principal, reply } => {
                let _ = reply.send(db.lookup_reaction_layout(id, principal).await);
            }
            Self::ReactionLaneForFiring { firing, principal, reply } => {
                let result = db.reaction_lane_for_firing(&firing, principal).await;
                let _ = reply.send(result);
            }
            Self::RequireDeclaredKeyHistory { table, key, predecessor, reply } => {
                let result = db.require_declared_key_history(&table, &key, predecessor).await;
                let _ = reply.send(result);
            }
            Self::EraseSite(reply) => {
                let result = Ok(db.erasure().erase_site());
                finish(db, status, reply, result);
            }
            Self::ReadMasks(reply) => {
                let result = db.erasure().read_masks().await;
                finish(db, status, reply, result);
            }
            Self::ObserveHead(reply) => {
                let result = db.seat_status().observe_head().await;
                finish(db, status, reply, result);
            }
            Self::Roll(reply) => {
                let result = db.seat_lifecycle().roll().await;
                finish(db, status, reply, result);
            }
            Self::SealParked { parked, reply } => {
                let result = db.seat_lifecycle().seal_parked(parked).await;
                finish(db, status, reply, result);
            }
            Self::RestoreCapTime { version, reply } => {
                let result = db.fork_history().restore_cap_time(version).await;
                finish(db, status, reply, result);
            }
            Self::RaiseFloor { requested, reply } => {
                let result = db.raise_floor(requested).await;
                finish(db, status, reply, result);
            }
            Self::SetHistoryWindow { window, reply } => {
                let result = async {
                    if db.history_window() == window {
                        return Ok(());
                    }
                    db.set_history_window(window).await
                }
                .await;
                finish(db, status, reply, result);
            }
            Self::EditCensusRegister { declaration, reply } => {
                let result = db.edit_census_register(declaration).await;
                finish(db, status, reply, result);
            }
            Self::ApplyLineageMasks(reply) => {
                let result = db.apply_lineage_masks().await;
                finish(db, status, reply, result);
            }
            Self::RestorePoints(reply) => {
                let result = async {
                    let range = db.fork_history().restorable_range().await?;
                    Ok((db.history_floor(), db.history_window(), range))
                }
                .await;
                finish(db, status, reply, result);
            }
            Self::HistoryFloor(reply) => {
                let result = Ok(db.history_floor());
                finish(db, status, reply, result);
            }
            Self::DueReport { disposition, reply } => {
                let result = db.erasure().due_report(false, disposition).await;
                finish(db, status, reply, result);
            }
            Self::ReclaimKeys(reply) => {
                let result = db.erasure_work().reclaim_keys().await;
                finish(db, status, reply, result);
            }
            Self::ReadSuspended { to, retry_from, reply } => {
                let result = db.write_view().read_suspended(to, retry_from).await;
                finish(db, status, reply, result);
            }
            Self::ReleaseSegments { through, reply } => {
                db.seat_lifecycle().release_segments(through);
                finish(db, status, reply, Ok(()));
            }
            Self::SettledHead(reply) => {
                let result = async {
                    let view = db.write_view();
                    let Some((position, frame)) = view.settled_frame().await? else {
                        return Ok(None);
                    };
                    Ok(Some((position, frame, view.exact_seal(position).await?)))
                }
                .await;
                finish(db, status, reply, result);
            }
            Self::PinTime { name, time, expires, reply } => {
                let result = db.forks().pin_time(&name, time, expires).await;
                finish(db, status, reply, result);
            }
            Self::ReleasePin { name, reply } => {
                let result = db.forks().release_pin(&name).await;
                finish(db, status, reply, result);
            }
            Self::OpenWriter { won, reply } => {
                let result = db.seat_lifecycle().open_writer(*won).await;
                finish(db, status, reply, result);
            }
            Self::OpenWriterWithGrant { won, grant, reply } => {
                let result = db.seat_lifecycle().open_writer_with_grant(*won, grant).await;
                finish(db, status, reply, result);
            }
            Self::SeatGrant(reply) => {
                let result = Ok(db.seat_lifecycle().seat_grant());
                finish(db, status, reply, result);
            }
            Self::Restrict { narrowing, reply } => {
                let result = db.seat_lifecycle().restrict(narrowing);
                finish(db, status, reply, result);
            }
            Self::TakeEquivocation(reply) => {
                let result = Ok(db.seat_lifecycle().take_equivocation());
                finish(db, status, reply, result);
            }
            Self::ReadFresh { probe, reply } => {
                db.seat_lifecycle().read_fresh(probe);
                finish(db, status, reply, Ok(()));
            }
            Self::Refresh(reply) => {
                let result = db.refresh().await;
                finish(db, status, reply, result);
            }
            Self::LoadBirthRoot(reply) => {
                let result = db.forks().load_birth_root().await;
                finish(db, status, reply, result);
            }
            Self::LoadNewestRoot(reply) => {
                let result = db.forks().load_newest_root().await;
                finish(db, status, reply, result);
            }
            Self::DropParkedHistory { log, segment, coverage, reply } => {
                let result = db.write_view().drop_parked_history(&log, &segment, &coverage).await;
                finish(db, status, reply, result);
            }
            Self::PendingLineageMasks(reply) => {
                let result = db.pending_lineage_masks().await;
                finish(db, status, reply, result);
            }
            Self::ColdForkPoint { child, from, reply } => {
                let result = db.forks().cold_fork_point(child, from).await;
                finish(db, status, reply, result);
            }
            Self::FilteredBirth { child, origin, window, filter, cut, staging, reply } => {
                let result = db.forks().filtered_birth(child, &origin, window, &filter, cut, staging.as_ref()).await;
                finish(db, status, reply, result);
            }
            Self::SharedBirth { child, origin, window, staging, reply } => {
                let result = db.forks().shared_birth(child, &origin, window, staging.as_ref()).await;
                finish(db, status, reply, result);
            }
            Self::RequireUnplacedSince { log, after, reply } => {
                let result = db.forks().require_unplaced_since(&log, after).await;
                finish(db, status, reply, result);
            }
            Self::ForkLost { log, durable, child, birth_time, custody_edep, reply } => {
                let result = db.forks().fork_lost(&log, &durable, child, birth_time, custody_edep).await;
                finish(db, status, reply, result);
            }
            Self::ResolveRestoreTime { log, time, reply } => {
                let result = db.fork_history().resolve_restore_time(&log, time).await;
                finish(db, status, reply, result);
            }
            Self::RecordedHeadRestore { log, retry, reply } => {
                let result = db.fork_history().visible_stamped_head(&log, retry).await;
                finish(db, status, reply, result);
            }
            Self::RecordedRestore { retry, reply } => {
                let result = db.fork_history().recorded_restore(retry).await;
                finish(db, status, reply, result);
            }
            Self::CheckRestoreAtHead { log, to, reply } => {
                let result = async {
                    let history = db.fork_history();
                    history.exact_restore_cut(&log, to).await?;
                    Ok(history.at_restore_head(Version(to.position)))
                }
                .await;
                finish(db, status, reply, result);
            }
            Self::RestoreColdCut { log, to, expected, scope, custody_edep, reply } => {
                let result = db.forks().restore_cold_cut(&log, to, expected, scope, custody_edep).await;
                finish(db, status, reply, result);
            }
            Self::RestoreCold { log, time, expected, reply } => {
                let result = db.forks().restore_cold(&log, time, expected).await;
                finish(db, status, reply, result);
            }
            Self::RecordedCensusAt { time, reply } => {
                let result = db.recorded_census_at(time).await;
                finish(db, status, reply, result);
            }
            Self::ConfirmRecordedMasks { recorded, reply } => {
                let result = db.confirm_recorded_masks(recorded).await;
                finish(db, status, reply, result);
            }
            Self::RetentionFloor { witnessed, reply } => {
                let result = db.fork_history().retention_floor(witnessed).await;
                finish(db, status, reply, result);
            }
            Self::ErasuresOnlySince { after, reply } => {
                let result = db.write_view().erasures_only_since(after).await;
                finish(db, status, reply, result);
            }
        }
    }
}

impl AfterCutControl {
    pub(super) async fn execute(self, db: &mut WriterCore, status: &Observations) {
        match self {
            Self::RedeemConflict { epoch, conflict, deadline, reply } => {
                let result = if db.is_sharded() {
                    match db.write_view().require_adapter_epoch(epoch).and_then(|()| db.require_dedicated_turn()) {
                        Ok(()) => db.plane().turns(db).await.map(ConflictAuthority::Home),
                        Err(error) => Err(error),
                    }
                } else {
                    db.redeem_local_conflict(epoch, conflict, deadline).await.map(ConflictAuthority::Local)
                };
                finish(db, status, reply, result);
            }
            Self::StagePart { admission, id, key, expected, part, reply } => {
                let staging_limit = db.options.staging_stock_bytes;
                let result = db.stage_publication_part(admission, &id, key, expected, part, staging_limit).await;
                finish(db, status, reply, result);
            }
            Self::PublishParts { admission, id, manifest, tail, within, visibility, seal, turn, require_turn_support, custody_edep, adoption, reply } => {
                let result = async {
                    let receipt = db.publish_publication_ordered(admission, &id, manifest, tail.as_ref(), within, visibility, turn, require_turn_support, custody_edep, adoption).await?;
                    // A database of shards seals its receipt as every sharded typed submit's (SHARD-v2 R37).
                    if db.is_sharded() {
                        return match seal {
                            rtdb_typed::submit::SubmitSeal::ReceiptOnly => Ok((receipt, None)),
                            rtdb_typed::submit::SubmitSeal::Exact => db.plane().seal(db, receipt).await.map_err(Anomaly::with_prior_use_unknown),
                        };
                    }
                    db.write_view().submit_seal(receipt, seal).await.map_err(Anomaly::with_prior_use_unknown)
                }.await;
                finish(db, status, reply, result);
            }
            Self::AbandonParts { admission, id, manifest, reply } => {
                let result = db.abandon_publication(admission, &id, manifest).await;
                finish(db, status, reply, result);
            }
            Self::AdapterHandoff { from_epoch, reply } => {
                let result = db.seat_lifecycle().adapter_handoff(from_epoch).await;
                finish(db, status, reply, result);
            }
            Self::Withdraw(reply) => {
                let result = Ok(db.seat_lifecycle().withdraw().await);
                finish(db, status, reply, result);
            }
            Self::ParkCold(reply) => {
                let result = db.seat_lifecycle().park_cold().await;
                finish(db, status, reply, result);
            }
            Self::ForkImage { child, from, window, window_cap, selection, staging, reply } => {
                let result = async {
                    let plane = db.plane();
                    let composed = match from {
                        ForkImageCut::Certified { proof, time } => {
                            let composed = plane.compose_certified_fork(db, child, &proof).await?;
                            if composed.cut.basis != proof.basis() || composed.cut.system_time != time {
                                return Err(Anomaly::from_code(rtdb_fold_persisted::errors::FORK_POSITION, "The composed fork does not match the certified cut and its requested time"));
                            }
                            composed
                        }
                        ForkImageCut::Ordinary(from) if db.is_sharded() => plane.compose_fork(db, child, from).await?,
                        ForkImageCut::Ordinary(from) => {
                            let mut forks = db.forks();
                            let origin = forks.fork_root(child, from).await?;
                            let window = window.unwrap_or(origin.point.window).min(window_cap);
                            return match selection {
                                Some((filter, cut)) => forks.filtered_birth(child, &origin, window, &filter, cut, staging.as_ref()).await,
                                None => forks.shared_birth(child, &origin, window, staging.as_ref()).await,
                            };
                        }
                    };
                    match selection {
                        Some((filter, cut)) => {
                            let birth_time = db.keeper_time().await?.upper();
                            db.forks().filtered_composed(child, composed, window, window_cap, birth_time, &filter, cut, staging.as_ref()).await
                        }
                        None => db.forks().composed_birth(child, composed, window, window_cap, staging.as_ref()).await,
                    }
                }.await;
                finish(db, status, reply, result);
            }
            Self::ForkRoot { child, from, reply } => {
                let result = db.forks().fork_root(child, from).await;
                finish(db, status, reply, result);
            }
            Self::PinForkRoot { time, reply } => {
                let result = db.forks().fork_point(time).await;
                finish(db, status, reply, result);
            }
            Self::RetainedRoot { at, reply } => {
                let result = db.forks().retained_root(at).await;
                finish(db, status, reply, result);
            }
            Self::ForkAt { child, at, reply } => {
                let result = db.forks().fork(child, at).await;
                finish(db, status, reply, result);
            }
            Self::RestoreTo { time, keep_undone, reply } => {
                let result = db.forks().restore_to(time, keep_undone).await;
                finish(db, status, reply, result);
            }
            Self::AcceptJob { request, reply_job, reply } => {
                let result = db.flush_writer().accept_job(&request, reply_job).await;
                finish(db, status, reply, result);
            }
        }
    }
}

impl WriterHandle {
    /// Stage an admitted part between append groups under the adapter's writer binding.
    pub async fn stage_publication_part(
        &self, admission: PublicationAdmission, id: PublicationId, key: PartKey, expected: Option<[u8; 32]>,
        part: Part,
    ) -> Result<StagedPart> {
        let binding_end = super::binding_caller_end(None, admission.grant);
        let mut binding_deadline = None;
        loop {
            let mut applied = self.watch_applied();
            let result = self.call_after_cut(|reply| AfterCutControl::StagePart {
                admission, id: id.clone(), key: key.clone(), expected, part: part.clone(), reply,
            }).await;
            match result {
                Err(error) if error.code == rtdb_tx::errors::BINDING_REPLAN => {
                    self.wait_to_rejudge_binding(&mut applied, &mut binding_deadline, binding_end).await?;
                }
                result => return result,
            }
        }
    }

    /// Decide a manifest as one ordered submission and return its requested evidence.
    pub async fn publish_publication(
        &self, admission: PublicationAdmission, id: PublicationId, manifest: [u8; 32], tail: Option<Part>,
        within: Option<HistoryWindow>, visibility: DecisionVisibility, seal: SubmitSeal,
    ) -> Result<(Receipt, Option<rtdb_log::sealed_frame::SealedFrame>)> {
        self.publish_publication_ordered(admission, id, manifest, tail, within, visibility, seal, Default::default()).await
    }

    /// [`Self::publish_publication`] under the caller's reservation `turn` (SHARD-v2 R40, K1): the decision that assembles the
    /// staged parts is ordered by the database's one reservation book like any turn-bearing decision, and settles the turn with
    /// its receipt. A publication that yields to an earlier live turn whose footprint it would change holds no effect and is
    /// ordered again once that turn ends or lapses, as a submission is. The default turn orders as [`Self::publish_publication`].
    pub async fn publish_publication_ordered(
        &self, admission: PublicationAdmission, id: PublicationId, manifest: [u8; 32], tail: Option<Part>,
        within: Option<HistoryWindow>, visibility: DecisionVisibility, seal: SubmitSeal, turn: rtdb_typed::reservation::Turn,
    ) -> Result<(Receipt, Option<rtdb_log::sealed_frame::SealedFrame>)> {
        self.publish_publication_with_edep(admission, id, manifest, tail, within, visibility, seal, turn, false, None, None).await
    }

    /// Orders Publish with the client stamp committed into the manifest's decision.
    /// Hosted requests for a dedicated turn require its configured support on fresh ordering.
    pub async fn publish_publication_with_edep(
        &self, admission: PublicationAdmission, id: PublicationId, manifest: [u8; 32], tail: Option<Part>,
        within: Option<HistoryWindow>, visibility: DecisionVisibility, seal: SubmitSeal, turn: rtdb_typed::reservation::Turn,
        require_turn_support: bool, custody_edep: Option<u64>,
        descendant_reader: Option<Arc<dyn rtdb_typed::erase::binding::DescendantBindingReader>>,
    ) -> Result<(Receipt, Option<rtdb_log::sealed_frame::SealedFrame>)> {
        use crate::erasure::{ProbeProgress, ProbeRound};

        let binding_end = super::binding_caller_end(within, admission.grant);
        let mut binding_deadline = None;
        let mut probes = ProbeRound::new(descendant_reader);
        loop {
            let mut applied = self.watch_applied();
            let result = self.call_after_cut(|reply| AfterCutControl::PublishParts {
                admission, id: id.clone(), manifest, tail: tail.clone(), within, visibility: visibility.clone(), seal,
                turn: turn.clone(), require_turn_support, custody_edep: custody_edep, adoption: probes.evidence(), reply,
            }).await;
            match result {
                Err(error) if error.code == rtdb_tx::errors::BINDING_REPLAN => {
                    self.wait_to_rejudge_binding(&mut applied, &mut binding_deadline, binding_end).await?;
                }
                Err(error) if error.code == rtdb_tx::errors::RESERVATION_DEFERRED => {
                    let Some(until) = error.context.get("until-micros").and_then(|until| until.as_i64()) else {
                        return Err(error);
                    };
                    let micros = until.saturating_sub(self.wall.now().as_micros()).max(1_000) as u64;
                    tokio::select! {
                        result = applied.local_changed() => result?,
                        () = self.monotonic.sleep(std::time::Duration::from_micros(micros)) => {}
                    }
                }
                Ok((receipt, exact)) => match probes.after_refusal(&receipt).await? {
                    ProbeProgress::Return => return Ok((receipt, exact)),
                    ProbeProgress::Retry => {}
                },
                Err(error) => return Err(error),
            }
        }
    }

    /// Release a manifest under the same queue and writer binding used for Stage.
    pub async fn abandon_publication(
        &self, admission: PublicationAdmission, id: PublicationId, manifest: [u8; 32],
    ) -> Result<u64> {
        self.call_after_cut(|reply| AfterCutControl::AbandonParts { admission, id, manifest, reply }).await
    }

    /// Redeem a deciding conflict under the same writer binding that returned it.
    pub async fn redeem_reservation_conflict(
        &self, epoch: u64, conflict: rtdb_typed::reservation::AfterConflict,
        deadline: Timestamp,
    ) -> Result<rtdb_typed::reservation::Grant> {
        match self.call_after_cut(|reply| AfterCutControl::RedeemConflict {
            epoch, conflict: conflict.clone(), deadline, reply,
        }).await? {
            ConflictAuthority::Local(grant) => Ok(grant),
            ConflictAuthority::Home(home) => home.redeem_conflict(conflict, deadline).await,
        }
    }

    /// Fetches the plane's reservation authority between two writer requests.
    pub async fn turns(&self) -> Result<Arc<dyn super::super::turns::TurnAuthority>> {
        self.call_control(WriterControl::Turns).await
    }

    pub(crate) async fn base_turns(&self) -> Result<Arc<dyn super::super::turns::TurnAuthority>> {
        self.call_control(WriterControl::BaseTurns).await
    }

    pub async fn require_dedicated_turn(&self, epoch: u64) -> Result<()> {
        self.call_control(|reply| WriterControl::RequireDedicatedTurn { epoch, reply }).await
    }

    /// Starts shard ownership under the same ordering as cursor-pin admission.
    pub async fn start_shards_with(&self, shards: std::num::NonZeroU32) -> Result<()> {
        self.call_control(|reply| WriterControl::StartShards { shards, reply }).await?;
        Ok(())
    }

    async fn call_control<T>(&self, control: impl FnOnce(Reply<T>) -> WriterControl) -> Result<T> {
        self.request(|reply| Submission::Control(Box::new(control(reply)))).await
    }

    async fn call_after_cut<T>(&self, control: impl FnOnce(Reply<T>) -> AfterCutControl) -> Result<T> {
        self.request(|reply| Submission::AfterCut(Box::new(control(reply)))).await
    }

    pub async fn tx_status(&self, key: &[u8]) -> Result<Receipt> {
        let key = key.to_vec();
        self.call_control(|reply| WriterControl::TxStatus { key, reply }).await
    }

    /// `TxStatus` for a receipt anchored at `anchor`, read at the shard owning that place (`Writes::tx_status_at`).
    pub async fn tx_status_at(&self, key: &[u8], anchor: rtdb_value::id::Place) -> Result<Receipt> {
        self.anchored_receipt(key, None, anchor, rtdb_tx::transact::ReceiptMatch::Key).await
    }

    pub async fn anchored_receipt(
        &self, key: &[u8], namespace: Option<[u8; 32]>, anchor: rtdb_value::id::Place, wanted: rtdb_tx::transact::ReceiptMatch,
    ) -> Result<Receipt> {
        let key = key.to_vec();
        self.call_control(|reply| WriterControl::TxStatusAt { key, namespace, anchor, wanted, reply }).await
    }

    pub(crate) async fn base_anchored_receipt(&self, query: crate::runtime::AnchoredReceipt<'_>) -> Result<Receipt> {
        let crate::runtime::AnchoredReceipt { key, namespace, anchor, wanted } = query;
        let key = key.to_vec();
        self.call_control(|reply| WriterControl::BaseReceiptAt { key, namespace, anchor, wanted, reply }).await
    }

    /// Completes home's erase settlement before returning a seated shard's receipt.
    pub async fn settle_shard_erase(&self, receipt: Receipt) -> Result<Receipt> {
        self.call_control(|reply| WriterControl::SettleShardErase { receipt, reply }).await
    }

    pub async fn tx_status_scoped(&self, key: &[u8], labels: &LabelScope, receipt_namespace: [u8; 32]) -> Result<Receipt> {
        let (key, labels) = (key.to_vec(), labels.clone());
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
        Ok(*custody.downcast::<T>().expect("the custody capture and its reply use the same type"))
    }

    pub async fn applied_head(&self) -> Result<HeadState> {
        self.call_control(WriterControl::AppliedHead).await
    }

    pub(crate) async fn authenticated_runtime_opening(&self) -> Result<(crate::runtime::AuthenticatedOpening, Result<()>)> {
        self.call_control(WriterControl::AuthenticatedRuntimeOpening).await
    }

    pub async fn replayed_head(&self) -> Result<(Version, HeadState)> {
        self.call_control(WriterControl::ReplayedHead).await
    }

    pub async fn assign_follower(&self, owner: &Arc<()>) -> Result<super::super::FollowerSeed> {
        let owner = Arc::clone(owner);
        self.call_control(|reply| WriterControl::AssignFollower { owner, reply }).await
    }

    pub async fn erase_inflight(
        &self, positions: Vec<u64>,
    ) -> Result<(EraseInflight, BTreeMap<u64, EraseInflight>, Option<rtdb_log::KeeperTime>)> {
        self.call_control(|reply| WriterControl::EraseInflight { positions, reply }).await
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

    pub async fn adapter_tip_seal(&self) -> Result<Option<WriterSeal>> {
        self.call_control(WriterControl::AdapterTipSeal).await
    }

    /// Opens the original frame for a retained adapter receipt, using the receipt's Xact opening when placed.
    pub async fn reopen_adapter_frame(&self, receipt: Receipt) -> Result<Option<rtdb_log::sealed_frame::SealedFrame>> {
        self.call_control(|reply| WriterControl::ReopenAdapterFrame { receipt, reply }).await
    }

    pub async fn exact_seal(&self, position: u64) -> Result<Option<WriterSeal>> {
        self.call_control(|reply| WriterControl::ExactSeal { position, reply }).await
    }

    pub async fn adapter_exact_seal(&self, position: u64) -> Result<Option<WriterSeal>> {
        self.call_control(|reply| WriterControl::AdapterExactSeal { position, reply }).await
    }

    pub async fn adapter_frame_digest(&self, position: u64) -> Result<[u8; 32]> {
        self.call_control(|reply| WriterControl::AdapterFrameDigest { position, reply }).await
    }

    pub async fn adapter_cut_evidence(&self, position: u64) -> Result<Option<rtdb_log::sealed_frame::SealedFrame>> {
        self.call_control(|reply| WriterControl::AdapterCutEvidence { position, reply }).await
    }

    pub async fn require_scope_in_pool(&self, writer_epoch: u64, pool: Option<&str>) -> Result<()> {
        let pool = pool.map(str::to_owned);
        self.call_control(|reply| WriterControl::RequireScopeInPool { writer_epoch, pool, reply }).await
    }

    pub async fn pin_feed(&self, name: &str, after: u64, until: Timestamp) -> Result<Cut> {
        let name = name.to_owned();
        self.call_control(|reply| WriterControl::HoldFeed { name, after, until, reply }).await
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

    /// Certifies the registered column's coverage from a standalone Changes interest's lower cut.
    pub async fn require_declared_key_history(
        &self, table: rtdb_value::id::TableRef, key: KeySelector, predecessor: Version,
    ) -> Result<()> {
        self.call_control(|reply| WriterControl::RequireDeclaredKeyHistory { table, key, predecessor, reply }).await
    }

    pub async fn erase_site(&self) -> Result<crate::EraseSite> {
        self.call_control(WriterControl::EraseSite).await
    }

    /// Reads the masking marks in force for a captured read, including this database's own ledger.
    pub async fn read_masks(&self) -> Result<std::sync::Arc<rtdb_fold_core::erasure::LineageErasures>> {
        self.call_control(WriterControl::ReadMasks).await
    }

    /// Reads the current head register's floor and applies any checked boundary established on the reader open.
    pub async fn read_floor_in_force(&self) -> Result<Option<u64>> {
        let probe = self.fresh.lock().unwrap_or_else(std::sync::PoisonError::into_inner).clone();
        let durable = match probe {
            Some(probe) => Some(super::super::flush::history_floor_in_force(probe.log()).await?),
            None => None,
        };
        Ok(durable.max(self.checked_read_floor))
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
        self.call_after_cut(AfterCutControl::ParkCold).await
    }

    pub async fn seal_parked(&self, parked: ColdParked) -> Result<Versioned<Head>> {
        self.call_control(|reply| WriterControl::SealParked { parked, reply }).await
    }

    pub async fn fork_image(
        &self, child: Uuid, from: ForkFrom, window: Option<Duration>, window_cap: Duration,
        selection: Option<(ForkFilter, Cut)>, staging: Option<WritingForkStaging>,
    ) -> Result<ColdImage> {
        self.call_after_cut(|reply| AfterCutControl::ForkImage {
            child, from: ForkImageCut::Ordinary(from), window, window_cap, selection, staging, reply,
        }).await
    }

    /// Orders a certified fork through the same image and staging pipeline as other forks.
    pub async fn certified_fork_image(
        &self, child: Uuid, proof: rtdb_history::evidence::CarriedVersionCut, time: Timestamp,
        window: Duration, filter: Option<ForkFilter>, staging: WritingForkStaging,
    ) -> Result<ColdImage> {
        let selection = filter.map(|filter| (filter, Cut { basis: proof.basis(), system_time: time }));
        self.call_after_cut(|reply| AfterCutControl::ForkImage {
            child, from: ForkImageCut::Certified { proof, time }, window: Some(window), window_cap: window,
            selection, staging: Some(staging), reply,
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

    pub async fn restore_points(&self) -> Result<(Timestamp, Duration, RestorableRange)> {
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

    pub async fn read_suspended(&self, to: ReadTo, retry_from: Option<u64>) -> Result<Option<SegmentReading>> {
        self.call_control(|reply| WriterControl::ReadSuspended { to, retry_from, reply }).await
    }

    pub async fn release_segments(&self, through: u64) -> Result<()> {
        self.call_control(|reply| WriterControl::ReleaseSegments { through, reply }).await
    }

    pub async fn settled_head(&self) -> Result<Option<(u64, [u8; 32], Option<WriterSeal>)>> {
        self.call_control(WriterControl::SettledHead).await
    }

    pub async fn retained_root(&self, at: Option<u64>) -> Result<(u64, [u8; 32])> {
        self.call_after_cut(|reply| AfterCutControl::RetainedRoot { at, reply }).await
    }

    pub async fn fork_at(&self, child: DatabaseId, at: u64) -> Result<(u64, [u8; 32])> {
        self.call_after_cut(|reply| AfterCutControl::ForkAt { child, at, reply }).await
    }

    pub async fn pin_time(&self, name: &str, time: Timestamp, expires: Timestamp) -> Result<HistoryPinState> {
        let name = name.to_owned();
        self.call_control(|reply| WriterControl::PinTime { name, time, expires, reply }).await
    }

    pub async fn release_pin(&self, name: &str) -> Result<()> {
        let name = name.to_owned();
        self.call_control(|reply| WriterControl::ReleasePin { name, reply }).await
    }

    pub async fn restore_to(&self, time: Timestamp, keep_undone: Option<String>) -> Result<Restored> {
        self.call_after_cut(|reply| AfterCutControl::RestoreTo { time, keep_undone, reply }).await
    }

    pub async fn accept_job(&self, request: JobRequest, reply_job: JobReply) -> Result<Option<Decision>> {
        self.call_after_cut(|reply| AfterCutControl::AcceptJob { request, reply_job, reply }).await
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

    pub async fn restrict(&self, narrowing: Narrowing) -> Result<Drained> {
        self.call_control(|reply| WriterControl::Restrict { narrowing, reply }).await
    }

    pub async fn take_equivocation(&self) -> Result<Option<EquivocationReport>> {
        self.call_control(WriterControl::TakeEquivocation).await
    }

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

    pub async fn filtered_birth(
        &self, child: Uuid, origin: &ChildBasis, window: Duration, filter: &ForkFilter, cut: Cut,
        staging: Option<WritingForkStaging>,
    ) -> Result<ColdImage> {
        let (origin, filter) = (Box::new(origin.clone()), filter.clone());
        self.call_control(|reply| WriterControl::FilteredBirth { child, origin, window, filter, cut, staging, reply }).await
    }

    pub async fn shared_birth(
        &self, child: Uuid, origin: &ChildBasis, window: Duration,
        staging: Option<WritingForkStaging>,
    ) -> Result<ColdImage> {
        let origin = Box::new(origin.clone());
        self.call_control(|reply| WriterControl::SharedBirth { child, origin, window, staging, reply }).await
    }

    /// The proof a never-flushed declared loss of `log`'s database is of a database of one shard (SHARD-v2 R60 H3): its log past
    /// `after`, its birth position, holds no record a database of shards appends. One that split after its birth is refused,
    /// retryably, until the checkpointed root of roots its split published is its durable point ([`crate::Forks::require_unplaced_since`]).
    pub async fn require_unplaced_since(&self, log: &DatabaseLog, after: Lsn) -> Result<()> {
        let log = log.clone();
        self.call_control(|reply| WriterControl::RequireUnplacedSince { log, after, reply }).await
    }

    /// The declared-loss successor `child` of `log`'s database, born on `durable`, its newest checkpoint ([`crate::Forks::fork_lost`]):
    /// at N = 1 the checkpoint's root inherited whole, and for a lost home of a database of shards `D′`, composed at its cut.
    pub async fn fork_lost(&self, log: &DatabaseLog, durable: &Checkpoint, child: Uuid, birth_time: Timestamp, custody_edep: Option<u64>) -> Result<(ColdImage, RootBasis, Option<crate::runtime::SuccessorSources>)> {
        let (log, durable) = (log.clone(), durable.clone());
        self.call_control(|reply| WriterControl::ForkLost { log, durable, child, birth_time, custody_edep, reply }).await
    }

    pub async fn resolve_restore_time(&self, log: &DatabaseLog, time: Timestamp) -> Result<TerminalCut> {
        let log = log.clone();
        self.call_control(|reply| WriterControl::ResolveRestoreTime { log, time, reply }).await
    }

    pub async fn recorded_stamped_head(&self, log: DatabaseLog, retry: [u8; 32]) -> Result<Option<RecordedHeadRestore>> {
        self.call_control(|reply| WriterControl::RecordedHeadRestore { log, retry, reply }).await
    }

    pub async fn recorded_restore(&self, retry: [u8; 32]) -> Result<Option<RecordedRestore>> {
        self.call_control(|reply| WriterControl::RecordedRestore { retry, reply }).await
    }

    pub async fn check_restore_at_head(&self, log: &DatabaseLog, to: TerminalCut) -> Result<bool> {
        let log = log.clone();
        self.call_control(|reply| WriterControl::CheckRestoreAtHead { log, to, reply }).await
    }

    pub async fn restore_cold_cut(
        &self, log: &DatabaseLog, to: TerminalCut, expected: HeadVersion, scope: RestoreScopeChange, custody_edep: Option<u64>,
    ) -> Result<(Versioned<Head>, Option<RecordedRestore>)> {
        let log = log.clone();
        self.call_control(|reply| WriterControl::RestoreColdCut { log, to, expected, scope, custody_edep, reply }).await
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

    pub async fn confirm_recorded_masks(&self, recorded: u64) -> Result<bool> {
        self.call_control(|reply| WriterControl::ConfirmRecordedMasks { recorded, reply }).await
    }

    pub async fn retention_floor(&self, witnessed: Option<Timestamp>) -> Result<RestorableFloor> {
        self.call_control(|reply| WriterControl::RetentionFloor { witnessed, reply }).await
    }

    pub async fn erasures_only_since(&self, after: u64) -> Result<Option<u64>> {
        self.call_control(|reply| WriterControl::ErasuresOnlySince { after, reply }).await
    }
}
