use std::{collections::BTreeMap, sync::Arc, time::Duration};

use logkeeper_contract::{Checkpoint, Head, HeadVersion, Lsn, RootBasis, SegmentRef, Versioned};
use rtdb_fold_core::erasure::EraseInflight;
use rtdb_fold_persisted::{
    census::Aggregate,
    meta::HeldPin,
    persisted::history::{ForkFrom, RestorableRange},
    placed_roots::{ColdImage, recovery::{Withdrawn, Won}},
    table_catalog::Decision,
};
use rtdb_format::log_record::restore::RestoreScopeChange;
use rtdb_log::{DatabaseLog, FreshProbe, restorable_floor::RestorableFloor, writer_seal::WriterSeal};
use rtdb_maintenance::jobs::{JobReply, JobRequest, JobRoot};
use rtdb_store::directory::{
    obligations::{ObligationSet, Owing},
    registers::{fork_staging::WritingForkStaging, suspension::WriterAdmission, terminal::TerminalCut},
};
use rtdb_tx::transact::workload::ManagedAppointment;
use {
    rtdb_history::lineage::ForkFilter,
    rtdb_tx::adapter_request::{AdapterHandoff, AdapterWriter},
    rtdb_value::{
        coord::TimedCut as Cut,
        coord::DatabaseId,
        timestamp::Timestamp,
    },
};

use super::*;
use crate::{
    ColdParked, Drained, EquivocationReport, ForkOrigin, ForkPoint, Narrowing, ReadTo, RecordedRestore, Restored,
    Roll, SeatGrant, SegmentReading,
};

/// Typed immediate control and query operations executed on the writer actor task.
pub(super) enum WriterControl {
    JobRoot(Reply<Option<JobRoot>>),
    ShardReads(Reply<Option<super::super::shard::ShardReads>>),
    ConfirmRead { cut: rtdb_log::FreshCut, reply: Reply<()> },
    PlannedHead { cut: rtdb_log::FreshCut, reply: Reply<(HeadState, rtdb_fold_core::erasure::LedgerMark)> },
    TxStatus { key: Vec<u8>, reply: Reply<Receipt> },
    TxStatusAt { key: Vec<u8>, anchor: rtdb_value::id::Place, reply: Reply<Receipt> },
    TxStatusScoped { key: Vec<u8>, labels: LabelScope, receipt_namespace: [u8; 32], reply: Reply<Receipt> },
    OriginalWriterReceipt { key: Vec<u8>, basis: Basis, reply: Reply<Receipt> },
    ManagedAppointmentReady { appointment: ManagedAppointment, reply: Reply<bool> },
    ManagedAppointmentStatus { appointment: ManagedAppointment, key: Vec<u8>, reply: Reply<Receipt> },
    AppliedHead(Reply<HeadState>),
    ReplayedHead(Reply<HeadState>),
    AssignFollower { owner: Arc<()>, reply: Reply<HeadState> },
    FollowerHead { owner: Arc<()>, reply: Reply<HeadState> },
    FollowerShardHeads {
        owner: Arc<()>,
        reply: Reply<Vec<(rtdb_format::log_record::shard::ShardId, HeadState, Version)>>,
    },
    FollowerProgress { owner: Arc<()>, reply: Reply<(Basis, u64)> },
    EraseInflight {
        positions: Vec<u64>,
        reply: Reply<(EraseInflight, BTreeMap<u64, EraseInflight>, Arc<dyn rtdb_log::WitnessSource>)>,
    },
    AdapterWriter(Reply<AdapterWriter>),
    AdapterTipSeal(Reply<Option<WriterSeal>>),
    ExactSeal { position: u64, reply: Reply<Option<WriterSeal>> },
    AdapterExactSeal { position: u64, reply: Reply<Option<WriterSeal>> },
    AdapterFrameDigest { position: u64, reply: Reply<[u8; 32]> },
    AdapterCutEvidence { position: u64, reply: Reply<Option<([u8; 32], WriterSeal)>> },
    RequireScopeInPool { writer_epoch: u64, pool: Option<String>, reply: Reply<()> },
    HoldFeed { name: String, after: u64, until: Timestamp, reply: Reply<Cut> },
    EraseSite(Reply<crate::EraseSite>),
    ErasePublication(Reply<crate::Publication>),
    CheckExpectedHead { expected: Option<rtdb_tx::adapter_erase::ExpectedHead>, reply: Reply<()> },
    CommittedSince { key: Vec<u8>, from: u64, reply: Reply<Option<bool>> },
    SealPredicate { key: Vec<u8>, predicate: rtdb_fold_core::erasure::ErasePredicate, reply: Reply<()> },
    ObserveHead(Reply<()>),
    Roll(Reply<Roll>),
    SealParked { parked: ColdParked, reply: Reply<Versioned<Head>> },
    RestoreCapTime { position: u64, reply: Reply<Option<Timestamp>> },
    SetHistoryWindow { window: Duration, reply: Reply<()> },
    EditCensusRegister { declaration: rtdb_format::census::CensusRegister, reply: Reply<()> },
    ApplyLineageMasks(Reply<bool>),
    RestorePoints(Reply<(Timestamp, Duration, RestorableRange)>),
    HistoryFloor(Reply<Timestamp>),
    Owing(Reply<Owing>),
    Obligations(Reply<ObligationSet>),
    ReclaimKeys(Reply<()>),
    WitnessBeacon(Reply<()>),
    ReadSuspended { to: ReadTo, retry_from: Option<u64>, reply: Reply<Option<SegmentReading>> },
    ReleaseSegments { through: u64, reply: Reply<()> },
    AdmitWrites { admission: WriterAdmission, reply: Reply<()> },
    SettledHead(Reply<Option<(u64, [u8; 32], Option<WriterSeal>)>>),
    SourceStart(Reply<Option<(SourceBinding, SourceStart)>>),
    WriterSourceStart(Reply<Option<(SourceBinding, SourceStart)>>),
    SourceAtNewestRoot(Reply<Option<(SourceBinding, SourceStart)>>),
    PinTime { name: String, time: Timestamp, expires: Timestamp, reply: Reply<HeldPin> },
    ReleasePin { name: String, reply: Reply<()> },
    OpenWriter { won: Box<Won>, reply: Reply<Version> },
    OpenWriterWithGrant { won: Box<Won>, grant: SeatGrant, reply: Reply<Version> },
    SeatGrant(Reply<SeatGrant>),
    Restrict { narrowing: Narrowing, reply: Reply<Drained> },
    TakeEquivocation(Reply<Option<EquivocationReport>>),
    ReadFresh { probe: FreshProbe, reply: Reply<()> },
    LostParent(Reply<Option<Uuid>>),
    Refresh(Reply<()>),
    LoadBirthRoot(Reply<()>),
    LoadNewestRoot(Reply<()>),
    PunctureParkedRecords { log: DatabaseLog, segment: SegmentRef, coverage: Checkpoint, reply: Reply<()> },
    PendingLineageMasks(Reply<bool>),
    ColdForkPoint { child: Uuid, from: ForkFrom, reply: Reply<ForkOrigin> },
    FilteredBirth { child: Uuid, origin: Box<ForkOrigin>, window: Duration, filter: ForkFilter, cut: Cut, reply: Reply<ColdImage> },
    SharedBirth { child: Uuid, origin: Box<ForkOrigin>, window: Duration, reply: Reply<ColdImage> },
    ForkLost { durable: Checkpoint, child: Uuid, birth_time: Timestamp, reply: Reply<(ColdImage, RootBasis)> },
    ResolveRestoreTime { log: DatabaseLog, time: Timestamp, reply: Reply<TerminalCut> },
    RecordedRestore { retry: [u8; 32], reply: Reply<Option<RecordedRestore>> },
    CheckRestoreAtHead { log: DatabaseLog, to: TerminalCut, reply: Reply<bool> },
    RestoreColdCut {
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
    StartShardsWith { shards: std::num::NonZeroU32, reply: Reply<()> },
    SplitShard {
        giver: rtdb_format::log_record::shard::ShardId,
        receiver: rtdb_format::log_record::shard::ShardId,
        places: Vec<rtdb_format::log_record::shard::PlaceRange>,
        reply: Reply<super::super::shard::Handoff>,
    },
}

/// Typed control operations that wait for any in-flight flush cut upload to finish before running.
pub(super) enum AfterCutControl {
    AdapterHandoff { from_epoch: Option<u64>, reply: Reply<AdapterHandoff> },
    Withdraw(Reply<Option<Withdrawn>>),
    ParkCold(Reply<ColdParked>),
    ForkImage {
        child: Uuid,
        from: ForkFrom,
        window: Option<Duration>,
        window_cap: Duration,
        selection: Option<(ForkFilter, Cut)>,
        staging: Option<WritingForkStaging>,
        reply: Reply<ColdImage>,
    },
    ForkRoot { child: Uuid, from: ForkFrom, reply: Reply<ForkOrigin> },
    ForkPoint { time: Timestamp, reply: Reply<ForkPoint> },
    RetainedRoot { at: Option<u64>, reply: Reply<(u64, [u8; 32])> },
    ForkAt { child: DatabaseId, at: u64, reply: Reply<(u64, [u8; 32])> },
    RestoreTo { time: Timestamp, keep_undone: Option<String>, reply: Reply<Restored> },
    AcceptJob { request: JobRequest, reply_job: JobReply, reply: Reply<Option<Decision>> },
}

fn finish<T>(db: &MultiDatabase, status: &Observations, reply: Reply<T>, result: Result<T>) {
    status.publish(db);
    let _ = reply.send(result);
}

impl WriterControl {
    pub(super) async fn execute(self, db: &mut MultiDatabase, status: &Observations) {
        match self {
            Self::JobRoot(reply) => {
                let result = Ok(db.flush_read().job_root());
                finish(db, status, reply, result);
            }
            Self::ShardReads(reply) => {
                let result = Ok(db.shard_reads());
                finish(db, status, reply, result);
            }
            Self::ConfirmRead { cut, reply } => {
                let result = db.seat_lifecycle().confirm_cut(cut).await.map(drop);
                finish(db, status, reply, result);
            }
            Self::PlannedHead { cut, reply } => {
                let database = db;
                let result = async {
                    if let Some(home) = database.sharded().and_then(|sharded| sharded.home_head()) {
                        return Ok((home, database.ledger_reads.mark()));
                    }
                    if !matches!(database.role(), Role::Writer(_)) {
                        return Err(no_writer());
                    }
                    database.seat_lifecycle().confirm_cut(cut).await?;
                    Ok((database.head(), database.ledger_reads.mark()))
                }
                .await;
                finish(database, status, reply, result);
            }
            Self::TxStatus { key, reply } => {
                let result = db.writes().tx_status(&key).await;
                finish(db, status, reply, result);
            }
            Self::TxStatusAt { key, anchor, reply } => {
                let result = db.writes().tx_status_at(&key, anchor).await;
                finish(db, status, reply, result);
            }
            Self::TxStatusScoped { key, labels, receipt_namespace, reply } => {
                let result = db
                    .writes()
                    .tx_status_scoped(&key, ScopedTransact { labels: &labels, receipt_namespace })
                    .await;
                finish(db, status, reply, result);
            }
            Self::OriginalWriterReceipt { key, basis, reply } => {
                let result = db.writes().original_writer_receipt(&key, basis).await;
                finish(db, status, reply, result);
            }
            Self::ManagedAppointmentReady { appointment, reply } => {
                let result = db.writes().managed_appointment_ready(&appointment).await;
                finish(db, status, reply, result);
            }
            Self::ManagedAppointmentStatus { appointment, key, reply } => {
                let result = db.writes().managed_appointment_status(&appointment, &key).await;
                finish(db, status, reply, result);
            }
            Self::AppliedHead(reply) => {
                let result = Ok(db.head());
                finish(db, status, reply, result);
            }
            Self::ReplayedHead(reply) => {
                let result = async {
                    let applied = db.head().cut();
                    db.head_at(applied).await?;
                    Ok(db.head())
                }
                .await;
                finish(db, status, reply, result);
            }
            Self::AssignFollower { owner, reply } => {
                let result = async {
                    db.assign_follower(&owner).await?;
                    db.follower_head(&owner)
                }
                .await;
                finish(db, status, reply, result);
            }
            Self::FollowerHead { owner, reply } => {
                let result = db.follower_head(&owner);
                finish(db, status, reply, result);
            }
            Self::FollowerShardHeads { owner, reply } => {
                let result = db.follower_shard_heads(&owner).await;
                finish(db, status, reply, result);
            }
            Self::FollowerProgress { owner, reply } => {
                let result = db.follower_writer_head(&owner).await;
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
            Self::AdapterWriter(reply) => {
                let result = db.writes().adapter_writer().await;
                finish(db, status, reply, result);
            }
            Self::AdapterTipSeal(reply) => {
                let result = db.write_view().tip_seal().await;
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
                    Ok(view.adapter_cut_evidence(position).await?.map(|(_, seal)| seal))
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
                let result = db.forks().hold_feed(&name, after, until).await;
                finish(db, status, reply, result);
            }
            Self::EraseSite(reply) => {
                let result = Ok(db.erasure().erase_site());
                finish(db, status, reply, result);
            }
            Self::ErasePublication(reply) => {
                let result = Ok(db.erasure().erase_publication());
                finish(db, status, reply, result);
            }
            Self::CheckExpectedHead { expected, reply } => {
                let result = db.erasure().check_expected_head(expected).await;
                finish(db, status, reply, result);
            }
            Self::CommittedSince { key, from, reply } => {
                let result = db.erasure().committed_since(&key, from).await;
                finish(db, status, reply, result);
            }
            Self::SealPredicate { key, predicate, reply } => {
                let result = db.erasure().seal_predicate(&key, &predicate).await;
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
            Self::RestoreCapTime { position, reply } => {
                let result = db.fork_history().restore_cap_time(position).await;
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
            Self::Owing(reply) => {
                let result = db.erasure().owing(false).await;
                finish(db, status, reply, result);
            }
            Self::Obligations(reply) => {
                let result = db.erasure().obligations().await;
                finish(db, status, reply, result);
            }
            Self::ReclaimKeys(reply) => {
                let result = db.erasure_work().reclaim_keys().await;
                finish(db, status, reply, result);
            }
            Self::WitnessBeacon(reply) => {
                let result = db.writes().witness_beacon().await;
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
            Self::AdmitWrites { admission, reply } => {
                db.seat_lifecycle().admit_writes(admission);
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
            Self::SourceStart(reply) => {
                let result = Ok(SourceStart::running(&db.head().meta));
                finish(db, status, reply, result);
            }
            Self::WriterSourceStart(reply) => {
                let result = db.authority().map(|_| SourceStart::running(&db.head().meta));
                finish(db, status, reply, result);
            }
            Self::SourceAtNewestRoot(reply) => {
                let result = async {
                    db.forks().load_newest_root().await?;
                    Ok(SourceStart::running(&db.head().meta))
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
            Self::LostParent(reply) => {
                let result = Ok(db.lost_parent());
                finish(db, status, reply, result);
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
            Self::PunctureParkedRecords { log, segment, coverage, reply } => {
                let result = db.write_view().puncture_parked_records(&log, &segment, &coverage).await;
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
            Self::FilteredBirth { child, origin, window, filter, cut, reply } => {
                let result = db.forks().filtered_birth(child, &origin, window, &filter, cut).await;
                finish(db, status, reply, result);
            }
            Self::SharedBirth { child, origin, window, reply } => {
                let result = db.forks().shared_birth(child, &origin, window).await;
                finish(db, status, reply, result);
            }
            Self::ForkLost { durable, child, birth_time, reply } => {
                let result = db.forks().fork_lost(&durable, child, birth_time).await;
                finish(db, status, reply, result);
            }
            Self::ResolveRestoreTime { log, time, reply } => {
                let result = db.fork_history().resolve_restore_time(&log, time).await;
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
                    Ok(history.at_restore_head(to.position))
                }
                .await;
                finish(db, status, reply, result);
            }
            Self::RestoreColdCut { log, to, expected, scope, reply } => {
                let result = db.forks().restore_cold_cut(&log, to, expected, scope).await;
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
            Self::StartShardsWith { shards, reply } => {
                db.options.shards = shards;
                let result = db.start_shards().await;
                finish(db, status, reply, result);
            }
            Self::SplitShard { giver, receiver, places, reply } => {
                let result = db.split_shard(giver, receiver, places).await;
                finish(db, status, reply, result);
            }
        }
    }
}

impl AfterCutControl {
    pub(super) async fn execute(self, db: &mut MultiDatabase, status: &Observations) {
        match self {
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
                let image = async {
                    let mut forks = db.forks();
                    let origin = forks.fork_root(child, from).await?;
                    let window = window.unwrap_or(origin.point.window).min(window_cap);
                    match selection {
                        Some((filter, cut)) => forks.filtered_birth(child, &origin, window, &filter, cut).await,
                        None => forks.shared_birth(child, &origin, window).await,
                    }
                };
                let result = match staging {
                    Some(staging) => staging.run(image).await,
                    None => image.await,
                };
                finish(db, status, reply, result);
            }
            Self::ForkRoot { child, from, reply } => {
                let result = db.forks().fork_root(child, from).await;
                finish(db, status, reply, result);
            }
            Self::ForkPoint { time, reply } => {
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
        let key = key.to_vec();
        self.call_control(|reply| WriterControl::TxStatusAt { key, anchor, reply }).await
    }

    pub async fn tx_status_scoped(&self, key: &[u8], labels: &LabelScope, receipt_namespace: [u8; 32]) -> Result<Receipt> {
        let (key, labels) = (key.to_vec(), labels.clone());
        self.call_control(|reply| WriterControl::TxStatusScoped { key, labels, receipt_namespace, reply }).await
    }

    pub async fn original_writer_receipt(&self, key: &[u8], basis: Basis) -> Result<Receipt> {
        let key = key.to_vec();
        self.call_control(|reply| WriterControl::OriginalWriterReceipt { key, basis, reply }).await
    }

    pub async fn managed_appointment_ready(&self, appointment: &ManagedAppointment) -> Result<bool> {
        let appointment = appointment.clone();
        self.call_control(|reply| WriterControl::ManagedAppointmentReady { appointment, reply }).await
    }

    pub async fn managed_appointment_status(&self, appointment: &ManagedAppointment, key: &[u8]) -> Result<Receipt> {
        let (appointment, key) = (appointment.clone(), key.to_vec());
        self.call_control(|reply| WriterControl::ManagedAppointmentStatus { appointment, key, reply }).await
    }

    pub async fn applied_head(&self) -> Result<HeadState> {
        self.call_control(WriterControl::AppliedHead).await
    }

    pub async fn replayed_head(&self) -> Result<HeadState> {
        self.call_control(WriterControl::ReplayedHead).await
    }

    pub async fn assign_follower(&self, owner: &Arc<()>) -> Result<HeadState> {
        let owner = Arc::clone(owner);
        self.call_control(|reply| WriterControl::AssignFollower { owner, reply }).await
    }

    pub async fn follower_head(&self, owner: &Arc<()>) -> Result<HeadState> {
        let owner = Arc::clone(owner);
        self.call_control(|reply| WriterControl::FollowerHead { owner, reply }).await
    }

    /// [`MultiDatabase::follower_shard_heads`](crate::MultiDatabase::follower_shard_heads).
    pub async fn follower_shard_heads(&self, owner: &Arc<()>) -> Result<Vec<(rtdb_format::log_record::shard::ShardId, HeadState, Version)>> {
        let owner = Arc::clone(owner);
        self.call_control(|reply| WriterControl::FollowerShardHeads { owner, reply }).await
    }

    pub async fn follower_progress(&self, owner: &Arc<()>) -> Result<(Basis, u64)> {
        let owner = Arc::clone(owner);
        self.call_control(|reply| WriterControl::FollowerProgress { owner, reply }).await
    }

    pub async fn erase_inflight(
        &self, positions: Vec<u64>,
    ) -> Result<(EraseInflight, BTreeMap<u64, EraseInflight>, Arc<dyn rtdb_log::WitnessSource>)> {
        self.call_control(|reply| WriterControl::EraseInflight { positions, reply }).await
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

    pub async fn exact_seal(&self, position: u64) -> Result<Option<WriterSeal>> {
        self.call_control(|reply| WriterControl::ExactSeal { position, reply }).await
    }

    pub async fn adapter_exact_seal(&self, position: u64) -> Result<Option<WriterSeal>> {
        self.call_control(|reply| WriterControl::AdapterExactSeal { position, reply }).await
    }

    pub async fn adapter_frame_digest(&self, position: u64) -> Result<[u8; 32]> {
        self.call_control(|reply| WriterControl::AdapterFrameDigest { position, reply }).await
    }

    pub async fn adapter_cut_evidence(&self, position: u64) -> Result<Option<([u8; 32], WriterSeal)>> {
        self.call_control(|reply| WriterControl::AdapterCutEvidence { position, reply }).await
    }

    pub async fn require_scope_in_pool(&self, writer_epoch: u64, pool: Option<&str>) -> Result<()> {
        let pool = pool.map(str::to_owned);
        self.call_control(|reply| WriterControl::RequireScopeInPool { writer_epoch, pool, reply }).await
    }

    pub async fn hold_feed(&self, name: &str, after: u64, until: Timestamp) -> Result<Cut> {
        let name = name.to_owned();
        self.call_control(|reply| WriterControl::HoldFeed { name, after, until, reply }).await
    }

    pub async fn submit_erasure(&self, request: rtdb_tx::request::ErasureRequest) -> Result<Receipt> {
        self.request(|reply| Submission::Erasure(Box::new(request), reply)).await
    }

    pub async fn erase_site(&self) -> Result<crate::EraseSite> {
        self.call_control(WriterControl::EraseSite).await
    }

    pub async fn erase_publication(&self) -> Result<crate::Publication> {
        self.call_control(WriterControl::ErasePublication).await
    }

    pub async fn check_expected_head(&self, expected: Option<rtdb_tx::adapter_erase::ExpectedHead>) -> Result<()> {
        self.call_control(|reply| WriterControl::CheckExpectedHead { expected, reply }).await
    }

    pub async fn committed_since(&self, key: &[u8], from: u64) -> Result<Option<bool>> {
        let key = key.to_vec();
        self.call_control(|reply| WriterControl::CommittedSince { key, from, reply }).await
    }

    pub async fn seal_predicate(
        &self,
        key: &[u8],
        predicate: &rtdb_fold_core::erasure::ErasePredicate,
    ) -> Result<()> {
        let (key, predicate) = (key.to_vec(), predicate.clone());
        self.call_control(|reply| WriterControl::SealPredicate { key, predicate, reply }).await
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
        selection: Option<(ForkFilter, Cut)>,
    ) -> Result<ColdImage> {
        let staging = WritingForkStaging::current();
        self.call_after_cut(|reply| AfterCutControl::ForkImage {
            child, from, window, window_cap, selection, staging, reply,
        }).await
    }

    pub async fn restore_cap_time(&self, position: u64) -> Result<Option<Timestamp>> {
        self.call_control(|reply| WriterControl::RestoreCapTime { position, reply }).await
    }

    pub async fn set_history_window(&self, window: Duration) -> Result<()> {
        self.call_control(|reply| WriterControl::SetHistoryWindow { window, reply }).await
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

    pub async fn owing(&self) -> Result<Owing> {
        self.call_control(WriterControl::Owing).await
    }

    pub async fn obligations(&self) -> Result<ObligationSet> {
        self.call_control(WriterControl::Obligations).await
    }

    pub async fn reclaim_keys(&self) -> Result<()> {
        self.call_control(WriterControl::ReclaimKeys).await
    }

    pub async fn witness_beacon(&self) -> Result<()> {
        self.call_control(WriterControl::WitnessBeacon).await
    }

    pub async fn read_suspended(&self, to: ReadTo, retry_from: Option<u64>) -> Result<Option<SegmentReading>> {
        self.call_control(|reply| WriterControl::ReadSuspended { to, retry_from, reply }).await
    }

    pub async fn release_segments(&self, through: u64) -> Result<()> {
        self.call_control(|reply| WriterControl::ReleaseSegments { through, reply }).await
    }

    pub async fn admit_writes(&self, admission: WriterAdmission) -> Result<()> {
        self.call_control(|reply| WriterControl::AdmitWrites { admission, reply }).await
    }

    pub async fn settled_head(&self) -> Result<Option<(u64, [u8; 32], Option<WriterSeal>)>> {
        self.call_control(WriterControl::SettledHead).await
    }

    pub async fn source_start(&self) -> Result<Option<(SourceBinding, SourceStart)>> {
        self.call_control(WriterControl::SourceStart).await
    }

    pub async fn writer_source_start(&self) -> Result<Option<(SourceBinding, SourceStart)>> {
        self.call_control(WriterControl::WriterSourceStart).await
    }

    pub async fn source_at_newest_root(&self) -> Result<Option<(SourceBinding, SourceStart)>> {
        self.call_control(WriterControl::SourceAtNewestRoot).await
    }

    pub async fn retained_root(&self, at: Option<u64>) -> Result<(u64, [u8; 32])> {
        self.call_after_cut(|reply| AfterCutControl::RetainedRoot { at, reply }).await
    }

    pub async fn fork_at(&self, child: DatabaseId, at: u64) -> Result<(u64, [u8; 32])> {
        self.call_after_cut(|reply| AfterCutControl::ForkAt { child, at, reply }).await
    }

    pub async fn pin_time(&self, name: &str, time: Timestamp, expires: Timestamp) -> Result<HeldPin> {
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

    pub async fn lost_parent(&self) -> Result<Option<Uuid>> {
        self.call_control(WriterControl::LostParent).await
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

    pub async fn puncture_parked_records(
        &self, log: &DatabaseLog, segment: &SegmentRef, coverage: &Checkpoint,
    ) -> Result<()> {
        let (log, segment, coverage) = (log.clone(), segment.clone(), coverage.clone());
        self.call_control(|reply| WriterControl::PunctureParkedRecords { log, segment, coverage, reply }).await
    }

    pub async fn pending_lineage_masks(&self) -> Result<bool> {
        self.call_control(WriterControl::PendingLineageMasks).await
    }

    pub async fn cold_fork_point(&self, child: Uuid, from: ForkFrom) -> Result<ForkOrigin> {
        self.call_control(|reply| WriterControl::ColdForkPoint { child, from, reply }).await
    }

    pub async fn fork_root(&self, child: Uuid, from: ForkFrom) -> Result<ForkOrigin> {
        self.call_after_cut(|reply| AfterCutControl::ForkRoot { child, from, reply }).await
    }

    pub async fn fork_point(&self, time: Timestamp) -> Result<ForkPoint> {
        self.call_after_cut(|reply| AfterCutControl::ForkPoint { time, reply }).await
    }

    pub async fn filtered_birth(
        &self, child: Uuid, origin: &ForkOrigin, window: Duration, filter: &ForkFilter, cut: Cut,
    ) -> Result<ColdImage> {
        let (origin, filter) = (Box::new(origin.clone()), filter.clone());
        self.call_control(|reply| WriterControl::FilteredBirth { child, origin, window, filter, cut, reply }).await
    }

    pub async fn shared_birth(&self, child: Uuid, origin: &ForkOrigin, window: Duration) -> Result<ColdImage> {
        let origin = Box::new(origin.clone());
        self.call_control(|reply| WriterControl::SharedBirth { child, origin, window, reply }).await
    }

    pub async fn fork_lost(&self, durable: &Checkpoint, child: Uuid, birth_time: Timestamp) -> Result<(ColdImage, RootBasis)> {
        let durable = durable.clone();
        self.call_control(|reply| WriterControl::ForkLost { durable, child, birth_time, reply }).await
    }

    pub async fn resolve_restore_time(&self, log: &DatabaseLog, time: Timestamp) -> Result<TerminalCut> {
        let log = log.clone();
        self.call_control(|reply| WriterControl::ResolveRestoreTime { log, time, reply }).await
    }

    pub async fn recorded_restore(&self, retry: [u8; 32]) -> Result<Option<RecordedRestore>> {
        self.call_control(|reply| WriterControl::RecordedRestore { retry, reply }).await
    }

    pub async fn check_restore_at_head(&self, log: &DatabaseLog, to: TerminalCut) -> Result<bool> {
        let log = log.clone();
        self.call_control(|reply| WriterControl::CheckRestoreAtHead { log, to, reply }).await
    }

    pub async fn restore_cold_cut(
        &self, log: &DatabaseLog, to: TerminalCut, expected: HeadVersion, scope: RestoreScopeChange,
    ) -> Result<(Versioned<Head>, Option<RecordedRestore>)> {
        let log = log.clone();
        self.call_control(|reply| WriterControl::RestoreColdCut { log, to, expected, scope, reply }).await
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

    pub async fn start_shards_with(&self, shards: std::num::NonZeroU32) -> Result<()> {
        self.call_control(|reply| WriterControl::StartShardsWith { shards, reply }).await?;
        self.sharded.store(shards.get() > 1, std::sync::atomic::Ordering::Release);
        Ok(())
    }

    pub async fn split_shard(
        &self,
        giver: rtdb_format::log_record::shard::ShardId,
        receiver: rtdb_format::log_record::shard::ShardId,
        places: Vec<rtdb_format::log_record::shard::PlaceRange>,
    ) -> Result<super::super::shard::Handoff> {
        self.call_control(|reply| WriterControl::SplitShard { giver, receiver, places, reply }).await
    }
}
