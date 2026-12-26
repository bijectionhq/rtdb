//! The node's [`HeadAuthority`]: the head-register half [`PoolHeads`] composed with the writer-bound half
//! [`Seats`] (Pass C §3.2, §4 `seam` row: "one injected storage port stays").
//!
//! Each [`SealOp`] goes to the half that owns it. A seal that ends or restores a head this node holds `Hot`
//! parks it first through [`Seats`], then seals from the parked version. A Drop fences the head directly instead when it is
//! quarantined, or when it cannot park, no writer can ever park it and any writer on another node is proved gone. A restore
//! seals a `Cold` head; a `Standing` the seal carries is then committed by the annex CAS on the head it left.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use logkeeper_contract::effects::{Monotonic, WallClock};
use rtdb_store::register::{Db, Pool};
use rtdb_value::counter::next_u64;
use rtdb_value::error::{Anomaly, Result};

use rtdb_format::census::CensusRegister;

use super::acts::{BirthPlan, Born, Handed, HeadAuthority, PreparedFork, RestoreFrontier, SealOp, SealOutcome, Unsealed, VerifiedDiscardBirth, WriterSeat};
use super::desk::{HeadView, LostErases};
use rtdb_cell_records::restore_points::RestorePoints;
use rtdb_value::coord::{Lsn, TerminalCut, Version};
use super::drop_park_step::{AfterFailedPark, after_failed_park};
use super::ledger_loss::LedgerReads;
use super::pool_heads::{PoolHeads, ResumeWrite, RetireOutcome};
use super::seats::{KeptLook, Reopening, Rolled, Seats, can_pass, counters_pending, counters_unread};
use super::tenure::Permit;
use crate::PoolLogs;
use crate::decide::Place;
use rtdb_cell_due::due::{Disposition, DueSet, EndDisposition, ReportPosition};
use rtdb_cell_records::records::{
    ForkDiscard, ForkDiscardTarget, MoveGuard, QuarantineEvidenceRecord, Rebuildable, RestoreReceipt, TerminalSealEvidenceRecord,
    WriterAdmission,
};
use rtdb_cell_records::standing::Standing;
use rtdb_reclaim_ledger::collection::{CollectionRecords, LossHoldDecision, LossHolds, LossHoldsAnswer, LossNamed};

#[path = "node_heads_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod node_heads_step;
use node_heads_step as step;

/// How long one birth attempt may write. Its fork edge and its unbound timer end later ([`super::seats::BIRTH_BOUND`]),
/// which leaves a request it sent last the time to land.
const BIRTH_ATTEMPT: Duration = super::seats::BIRTH_BOUND.saturating_sub(super::seats::BIRTH_IN_FLIGHT);

/// The evidence that `db` may be created again must be about `db`.
fn require_source(source: Rebuildable, db: Db) -> Result<()> {
    if !step::is_about(source.db().0.as_u128(), db.0.as_u128()) {
        return Err(Anomaly::from_code(rtdb_cell_records::errors::ACT_OUTCOME, format!("The rebuild of {db} was admitted for {}", source.db())));
    }
    Ok(())
}

/// The node's one injected head port: [`PoolHeads`] and [`Seats`].
pub struct NodeHeads {
    heads: PoolHeads,
    seats: Arc<Seats>,
    pools: Arc<dyn PoolLogs>,
    monotonic: Arc<dyn Monotonic>,
    wall: Arc<dyn WallClock>,
}

impl NodeHeads {
    pub fn new(
        heads: PoolHeads, seats: Arc<Seats>, pools: Arc<dyn PoolLogs>, monotonic: Arc<dyn Monotonic>, wall: Arc<dyn WallClock>,
    ) -> Self {
        Self { heads, seats, pools, monotonic, wall }
    }

    pub fn seats(&self) -> &Arc<Seats> { &self.seats }

    fn losses(&self) -> CollectionRecords<'_> { CollectionRecords::new(self.seats.opener().store().as_ref()) }

    /// The version of `db`'s head once any `Hot{me}` head this node holds is parked: a seal that ends or
    /// restores always seals a `Cold` head. A head another node writes is not this node's to seal.
    async fn parked_version(&self, db: Db, expected_version: u64) -> Result<u64> {
        match self.seats.locate(db).await? {
            Some((version, Place::Here)) if version == expected_version => Ok(self.seats.park(db).await?.head.version.0),
            Some((_, Place::Writer(_))) => Err(written_elsewhere(db)),
            _ => Ok(expected_version),
        }
    }

    /// How many owner counters `db` owes at `version`. `None` where nobody can tell or deliver them any more: no writer opens the
    /// head, or its history is lost or damaged. After any other error the count is still not known, and a Drop has to say that it
    /// gives the counters up.
    async fn owed_counters(&self, db: Db, version: u64, ledgers: LedgerReads<'_>) -> Result<Option<u64>> {
        let told = async {
            if self.heads.never_opens(db, version, ledgers).await? { return Ok(None); }
            self.seats.owed_counters(db, version).await.map(Some)
        };
        match told.await {
            Err(error) if !can_pass(&error) => {
                tracing::warn!(database = %db, code = %error.code.name, "A dropped database can not be read, so an owner counter that it may owe is lost");
                Ok(None)
            }
            told => told,
        }
    }
}

/// Whether an ordered Drop waits until the database owes no owner counter. The owner of the database can say that they are given
/// up. Nobody is asked about a discarded fork or a database that no caller was told of, since none had one to write to.
pub(super) fn waits_for_counters(evidence: &super::acts::DropEvidence) -> bool {
    match evidence {
        super::acts::DropEvidence::Named { record, .. } => !record.counters.abandoned,
        super::acts::DropEvidence::Unbound { .. } | super::acts::DropEvidence::ForkDiscard { .. } => false,
    }
}

fn written_elsewhere(db: Db) -> Anomaly {
    Anomaly::from_code(rtdb_database::errors::DATABASE_NOT_HELD, format!("{db}: another node writes it; its writer acts on it"))
}

#[async_trait]
impl HeadAuthority for NodeHeads {
    async fn read_standing(&self, db: Db) -> Result<(u64, u64, Standing)> {
        self.heads.read_standing(db).await
    }

    async fn settle_standing_restore(&self, db: Db) -> Result<()> {
        self.seats.settle_standing_restore(db).await
    }

    async fn give_up_lost_restore(&self, db: Db, evidence: &crate::decide::LossEvidence) -> Result<bool> {
        self.seats.give_up_lost_restore(db, evidence).await
    }

    async fn give_up_refused_restore(&self, db: Db, retry_digest: [u8; 32]) -> Result<bool> {
        self.seats.give_up_refused_restore(db, retry_digest).await
    }

    async fn base_under_lost_restore(&self, db: Db, lost: Option<&crate::decide::LossEvidence>, gives_up_counters: bool, damaged: Option<&str>) -> Result<Option<(u64, u64, Standing)>> {
        let ledgers = LedgerReads::of(self.seats.opener());
        Ok(self.heads.under_lost_restore(db, ledgers, lost, gives_up_counters, damaged).await?
            .map(|(_, base, _)| (base.version(), base.head.value.recorded().0, base.standing)))
    }

    async fn restore_frontier(&self, db: Db, expected: logkeeper_contract::HeadVersion) -> Result<RestoreFrontier> {
        self.seats.restore_frontier(db, expected).await
    }

    async fn locate(&self, db: Db) -> Result<Option<(u64, Place)>> {
        self.seats.locate(db).await
    }

    fn woken(&self, db: Db, refused: Option<&Anomaly>) {
        match refused {
            Some(refused) => self.seats.report_refused_open(db, refused),
            None => self.seats.opened(db),
        }
    }

    async fn apply_seal_again(&self, db: Db, op: SealOp, kept: &mut KeptLook) -> Result<SealOutcome> {
        let SealOp::Seat { expected_version, permit, writer_epoch, next_standing } = op else {
            return Ok(self.apply_seal(db, op).await?);
        };
        let seated = self.seats.seat(db, expected_version, permit, writer_epoch, &next_standing, kept).await;
        seated.inspect_err(|refused| self.woken(db, Some(refused)))
    }

    async fn apply_seal(&self, db: Db, op: SealOp) -> std::result::Result<SealOutcome, Unsealed> {
        match op {
            SealOp::RecordQuarantine { mark } => Ok(self.heads.record_quarantine(db, mark).await?),
            SealOp::BeginResume { expected_version, next_standing } => {
                self.heads.resume_control(db, expected_version, &next_standing, ResumeWrite::Select).await
            }
            SealOp::FinishResume { expected_version, next_standing } => {
                self.heads.resume_control(db, expected_version, &next_standing, ResumeWrite::Complete).await
            }
            SealOp::WithdrawResume { expected_version, next_standing } => {
                self.heads.resume_control(db, expected_version, &next_standing, ResumeWrite::Withdraw).await
            }
            SealOp::CommitStanding { expected_version, next_standing } => {
                Ok(self.heads.commit_standing(db, expected_version, &next_standing).await?)
            }
            seat @ SealOp::Seat { .. } => Ok(self.apply_seal_again(db, seat, &mut KeptLook::default()).await?),
            SealOp::Park { expected_version, standing } => {
                let parked = self.seats.park_selected(db, logkeeper_contract::HeadVersion(expected_version), &standing).await?;
                Ok(parked.sealed())
            }
            SealOp::Suspend { expected_version, identity } => {
                let parked = self.seats.park_suspended(db, expected_version, identity).await?;
                Ok(parked.sealed())
            }
            SealOp::Drop { expected_version, standing, mut evidence } => {
                let ledgers = LedgerReads::of(self.seats.opener());
                let (expected_version, standing) = if standing.is_quarantined() {
                    (expected_version, standing)
                } else {
                    // Asked before the mark, since after it no caller can resume the database and deliver them. An order whose
                    // suspension carries the mark already goes on.
                    if waits_for_counters(&evidence) && !standing.is_relied_on()
                        && self.owed_counters(db, expected_version, ledgers).await.map_err(|error| counters_unread(db, error))?.is_some_and(|owed| owed != 0)
                    {
                        return Err(counters_pending(db).into());
                    }
                    self.heads.rely_for_drop(db, expected_version, &evidence, ledgers).await?
                };
                // A quarantined database has no writer that could drain its instances. Its disposal removes them, once the
                // End is checked and the masking mark is closed.
                if !standing.is_quarantined() {
                    // The due that this Drop reported can be an old one that ended before the mark. The mark needs one.
                    self.seats.arm_disposal(db).await?;
                    self.seats.require_hold_drained(db).await?;
                }
                let place = self.seats.locate(db).await?.map(|(_, place)| place);
                let version = if standing.is_quarantined() {
                    // Park would replay the disputed history and replace the selected revision.
                    expected_version
                } else {
                    let parked = if matches!(place, Some(Place::Here)) {
                        self.seats.park_selected(db, logkeeper_contract::HeadVersion(expected_version), &standing).await
                            .map(|parked| parked.head.version.0)
                    } else {
                        self.parked_version(db, expected_version).await
                    };
                    match parked {
                        Ok(version) => {
                            // Without a suspension a writer can have added one until the park. A suspended database was asked
                            // before its mark, and is not refused after it. Then the count is only reported.
                            let refuses = waits_for_counters(&evidence)
                                && matches!(standing.writer_admission(), WriterAdmission::Serving { .. });
                            if let super::acts::DropEvidence::Named { record, .. } = &mut evidence {
                                record.counters.lost = match self.owed_counters(db, version, ledgers).await {
                                    Ok(Some(owed)) if refuses && owed != 0 => return Err(counters_pending(db).into()),
                                    Ok(owed) => owed,
                                    Err(error) if refuses => return Err(counters_unread(db, error).into()),
                                    Err(error) => {
                                        tracing::warn!(database = %db, code = %error.code.name, "A database is dropped without a count of the owner counters that it owed");
                                        None
                                    }
                                };
                            }
                            version
                        }
                        Err(error) => {
                            // A writer still held can park on a retry, unless it needs a roll and none fits, or its park reads a
                            // ledger that lost an entry or lists a damaged one. That has the code of whatever damaged it, so the
                            // ledger is asked. A ledger that cannot be asked keeps the writer.
                            let held = self.seats.held(db).is_some();
                            let lasting = [rtdb_log::errors::LOG_EXHAUSTED, rtdb_erase_ledger::errors::ERASE_LEDGER].contains(&error.code)
                                || self.heads.never_parks(db, expected_version, ledgers, &evidence).await.unwrap_or(false);
                            let ends_from_hot = self.heads.ends_from_hot(db, expected_version, &evidence, ledgers).await.unwrap_or(false);
                            let writer = match place { Some(Place::Writer(writer)) => Some(writer), _ => None };
                            let permit = match (after_failed_park(held, lasting, ends_from_hot, writer.is_some()), writer) {
                                // Another node's writer can park until its own advertisement proves it gone: the Drop goes to
                                // that node.
                                (AfterFailedPark::ProveWriterGone, Some(writer)) => {
                                    self.seats.writer_gone(db, expected_version, writer, self.wall.as_ref()).await?
                                        .ok_or_else(|| written_elsewhere(db))?
                                }
                                (AfterFailedPark::EndFromHot, _) => Permit::Own,
                                (AfterFailedPark::Refuse | AfterFailedPark::ProveWriterGone, _) => return Err(error.into()),
                            };
                            // No roll, wake or takeover can give this head a segment to park from.
                            self.seats.release(db).await;
                            // The next order is issued over an epoch that committed nothing. A crash after this seal loses only
                            // the answer: a retry finds the epoch empty, seals nothing and is told the same epoch.
                            if self.heads.needs_empty_epoch(db, expected_version, &evidence, ledgers).await? {
                                let epoch = self.seats.seal_unopened(db, expected_version, permit, &standing).await?;
                                return Err(self.heads.order_precedes_commits(db, epoch).into());
                            }
                            expected_version
                        }
                    }
                };
                let due = self.seats.derive(db, Disposition::Ended(EndDisposition::Dropped)).await?;
                let successor = next_u64(version, || rtdb_log::log_error(logkeeper_contract::Refusal::Exhausted))?;
                self.seats.report_due(db, ReportPosition::cover(successor), &due).await?;
                Ok(self.heads.drop_selected(db, version, evidence, ledgers).await?)
            }
            SealOp::DropUnderRestore { expected_version, evidence, lost, damaged } => {
                self.seats.require_hold_drained(db).await?;
                Ok(self.heads.drop_under_restore(
                    db, expected_version, evidence, LedgerReads::of(self.seats.opener()), lost.as_ref(), damaged.as_deref(),
                ).await?)
            }
            SealOp::End { expected_version, decision } => {
                self.seats.require_hold_drained(db).await?;
                self.seats.require_parked_home_history(db, expected_version).await?;
                Ok(self.heads.end_parked(db, expected_version, &decision).await?)
            }
            SealOp::Restore { expected_version, target_position, target_time, admitted, retry_digest, kept, custody_edep, source } => {
                require_source(source, db)?;
                let version = if matches!(self.seats.locate(db).await?, Some((_, Place::Here))) {
                    let (found, _, standing) = self.heads.read_standing(db).await?;
                    if found != expected_version {
                        return Err(Anomaly::from_code(rtdb_log::errors::HEAD_MOVED, format!("{db}'s head moved before its restore parked it")).into());
                    }
                    self.seats.park_selected(db, logkeeper_contract::HeadVersion(expected_version), &standing).await?.head.version.0
                } else {
                    self.parked_version(db, expected_version).await?
                };
                let target = rtdb_value::coord::TerminalCut { position: target_position.0, time_micros: target_time };
                Ok(self.seats.restore(db, version, target, admitted, retry_digest, kept, custody_edep).await?)
            }
            SealOp::PrepareMove { to_pool, authority } => {
                Ok(self.seats.prepare_pool_move(db, &to_pool, authority, Arc::clone(&self.pools)).await?)
            }
            SealOp::RefuseMove { to_pool, authority } => Ok(self.heads.refuse_move(db, &to_pool, &authority).await?),
            SealOp::Adopt { expected_version, from_pool, authority } => {
                Ok(self.seats.adopt(db, expected_version, &from_pool, &authority, Arc::clone(&self.pools)).await?)
            }
            SealOp::DeclareLost { expected_version, order, .. } => {
                Ok(self.seats.declare_lost(db, expected_version, order).await
                    .inspect_err(|refused| self.seats.report_refused_loss(db, refused))?)
            }
        }
    }

    async fn selected_drop(&self, db: Db, version: u64) -> Result<super::acts::DropEvidence> {
        self.heads.selected_drop(db, version).await.inspect_err(|unread| self.seats.report_refused_loss(db, unread))
    }

    async fn resume_cut(&self, db: Db, expected_version: u64, fence: rtdb_cell_records::standing::SuspensionCut, fence_sealed: Option<&rtdb_cell_records::standing::KeptSeal>) -> Result<super::acts::ResumeCut> {
        // Only its seat finishes a Resume that has begun, so it does not begin over a ledger that no writer opens on.
        if let Some(committed) = self.heads.read(db).await?
            && let Ok(Some(lost)) = LedgerReads::of(self.seats.opener()).refusal(db, &committed.head.value).await
        {
            return Err(lost);
        }
        self.seats.resume_cut(db, expected_version, fence, fence_sealed).await
    }

    async fn selected_loss(&self, db: Db, version: u64) -> Result<super::acts::LossOrder> {
        self.heads.selected_loss(db, version).await.inspect_err(|unread| self.seats.report_refused_loss(db, unread))
    }

    async fn admit_loss(&self, db: Db, version: u64, successor: Db, evidence: &crate::decide::LossEvidence) -> Result<()> {
        self.seats.admit_loss(db, version, successor, evidence).await.map(drop)
    }

    async fn roll(&self, db: Db, reopening: Reopening) -> Result<Rolled> {
        self.seats.roll(db, reopening).await
    }

    async fn birth(
        &self, db: Db, plan: BirthPlan, terms: rtdb_history::lineage::BirthTerms, admission: super::acts::BirthAdmission,
    ) -> Result<Born> {
        let born = self.seats.birth(db, &plan, terms, admission).await;
        if let (BirthPlan::LossSuccessor { lost, .. }, Err(refused)) = (&plan, &born) {
            self.seats.report_refused_loss(lost.db(), refused);
        }
        born
    }

    async fn prepare_fork(
        &self, child: Db, parent: Rebuildable, fork: PreparedFork, record: futures::future::BoxFuture<'_, Result<()>>,
    ) -> Result<Born> {
        require_source(parent, fork.parent)?;
        tokio::select! {
            biased;
            outlived = self.birth_outlived() => Err(outlived),
            born = self.seats.prepare_fork(child, &fork, record) => born,
        }
    }

    async fn fork_id_spent(&self, child: Db) -> Result<bool> {
        Ok(self.seats.lineage_spent(child).await? || self.heads.birth_slot(child).await?.is_over())
    }

    async fn is_fenced_unborn(&self, db: Db) -> Result<bool> {
        Ok(matches!(self.heads.birth_slot(db).await?, super::pool_heads::BirthSlot::Fenced))
    }

    async fn signed_source(&self, child: Db) -> Result<Option<Option<Db>>> {
        use super::pool_heads::BirthSlot;

        // Nothing was signed under a free or fenced slot, and a finished disposal took the birth with the log.
        let slot = self.heads.birth_slot(child).await?;
        if step::never_signed(matches!(slot, BirthSlot::Free), matches!(slot, BirthSlot::Fenced)) || self.seats.lineage_spent(child).await? {
            return Ok(None);
        }
        self.seats.signed_source(child).await
    }

    async fn signed_predecessor(&self, successor: Db) -> Result<Option<Db>> { self.seats.signed_predecessor(successor).await }

    async fn database_end(&self, db: Db) -> Result<Option<rtdb_cell_records::records::DatabaseEnd>> {
        self.heads.database_end(db).await
    }

    async fn forks_no_more(&self, parent: Db, child: Db) -> Result<bool> {
        self.seats.forks_no_more(parent, child).await
    }

    async fn names_fork(&self, parent: Db, child: Db) -> Result<bool> { self.seats.names_fork(parent, child).await }

    async fn require_unused_media(&self, db: Db) -> Result<()> {
        self.seats.require_unused_media(db).await
    }

    async fn derive(&self, db: Db, disposition: Disposition) -> Result<DueSet> {
        self.seats.derive(db, disposition).await
    }

    async fn append_history_window(&self, db: Db, window: Duration) -> Result<u64> {
        self.seats.append_history_window(db, window).await
    }

    async fn edit_census_register(&self, db: Db, declaration: CensusRegister) -> Result<()> {
        self.seats.edit_census_register(db, declaration).await
    }


    async fn restore_points(&self, db: Db) -> Result<RestorePoints> {
        self.seats.restore_points(db).await
    }

    async fn lost_erases(&self, db: Db) -> Result<LostErases> {
        use rtdb_lineage::lineage::{owed_erase::OwedErase, unread::DisposedUnread};

        let store = self.seats.opener().store();
        Ok(LostErases {
            owed: OwedErase::flagged(store.as_ref(), db.0).await?, unread: DisposedUnread::flagged(store.as_ref(), db.0).await?,
        })
    }

    async fn recorded_forks(&self, db: Db) -> Result<rtdb_lineage::lineage::RecordedForks> {
        self.seats.recorded_forks(db).await
    }

    async fn loss_holds(&self, db: Db) -> Result<Option<LossHolds>> { self.losses().custody_question(db.0).await }

    async fn decide_loss_holds(&self, named: LossNamed, decision: LossHoldDecision) -> Result<LossHoldsAnswer> {
        crate::lifecycle::may_stand();
        Ok(match self.losses().decide_loss_holds(named, decision, self.wall.now().as_micros()).await? {
            None => LossHoldsAnswer::NotOpen,
            Some(Ok(holds)) => LossHoldsAnswer::Holds(holds),
            Some(Err(refusal)) => LossHoldsAnswer::Refused(refusal),
        })
    }

    async fn head_view(&self, db: Db) -> Result<Option<HeadView>> {
        let read = self.heads.read(db).await.inspect_err(|unread| self.seats.report_refused_loss(db, unread));
        Ok(read?.map(|committed| HeadView {
            version: committed.version(),
            position: Lsn(committed.position()),
            time_micros: committed.time_micros,
            writer_epoch: committed.writer_epoch,
            standing: committed.standing,
        }))
    }

    async fn basis_view(&self, db: Db) -> Result<Option<HeadView>> {
        let read = self.head_view(db).await;
        if step::reads_basis(read.as_ref().err().map(|error| error.code == rtdb_log::errors::REFUSED_BUSY)) {
            return self.seats.restore_basis(db).await.map(Some);
        }
        read
    }

    async fn head_for_attach(&self, db: Db) -> Result<Option<HeadView>> {
        Ok(self.heads.read_for_attach(db).await?.map(|committed| HeadView {
            version: committed.version(),
            position: Lsn(committed.position()),
            time_micros: committed.time_micros,
            writer_epoch: committed.writer_epoch,
            standing: committed.standing,
        }))
    }

    async fn verify_fork_log_cut(&self, parent: Db, cut: rtdb_value::coord::TerminalCut, seal: &[u8]) -> Result<()> {
        self.seats.verify_fork_log_cut(parent, cut, seal).await
    }

    async fn fork_birth(&self, child: Db) -> Result<Option<Vec<u8>>> {
        self.seats.fork_birth(child).await
    }

    async fn is_unopened(&self, db: Db) -> Result<bool> {
        self.seats.is_unopened(db).await
    }

    async fn birth_evidence(&self, db: Db) -> Result<Option<Vec<u8>>> {
        self.seats.birth_evidence(db).await
    }

    async fn fork_time(&self, minimum: rtdb_cell_records::timing::ValidatedClockBounds) -> Result<rtdb_cell_records::timing::ForkTimeWitness> {
        self.seats.fork_time(minimum).await
    }

    async fn resolve_restore_time(&self, db: Db, as_of_micros: i64) -> Result<(u64, TerminalCut)> {
        self.seats.resolve_restore_time(db, as_of_micros).await
    }

    async fn verify_quarantine_bound(&self, db: Db, evidence: &QuarantineEvidenceRecord, seal: &[u8]) -> Result<u64> {
        self.seats.verify_quarantine_bound(db, evidence, seal).await
    }

    async fn install_quarantine_successor(
        &self,
        db: Db,
        evidence: &QuarantineEvidenceRecord,
        seal: &[u8],
        expected_version: u64,
    ) -> Result<u64> {
        self.seats.install_quarantine_successor(db, evidence, seal, expected_version).await
    }

    async fn prepare_terminal_seal(&self, db: Db, expected_version: u64, evidence: &TerminalSealEvidenceRecord) -> Result<u64> {
        self.seats.require_hold_drained(db).await?;
        // RTDB keeps writing to an awake parent, so what a split compares is settled only once the parent is parked.
        if !evidence.is_split() {
            self.seats.verify_terminal_children(db, expected_version, evidence, self.pools.as_ref()).await?;
        }
        let version = self.parked_version(db, expected_version).await?;
        if evidence.is_split() || version != expected_version {
            self.seats.verify_terminal_children(db, version, evidence, self.pools.as_ref()).await?;
        }
        Ok(version)
    }

    async fn terminal_cut_seal(&self, db: Db, evidence: &TerminalSealEvidenceRecord) -> Result<Option<rtdb_cell_records::standing::KeptSeal>> {
        self.seats.terminal_cut_seal(db, evidence).await
    }

    async fn recorded_restore(&self, db: Db, retry_digest: [u8; 32]) -> Result<Option<(Option<Db>, RestoreReceipt)>> {
        self.seats.recorded_restore(db, retry_digest).await
    }

    async fn verify_discard_birth(&self, child: Db, target: &ForkDiscardTarget) -> Result<VerifiedDiscardBirth> {
        self.seats.verify_discard_birth(child, target).await
    }

    async fn retire_unborn(&self, child: Db, order: ForkDiscard, expected_feed_key: &[u8]) -> Result<RetireOutcome> {
        self.heads.retire_unborn(child, order, expected_feed_key).await
            .inspect_err(|refused| self.seats.report_refused_loss(child, refused))
    }

    async fn retire_abandoned_unborn(&self, db: Db) -> Result<super::acts::AbandonedUnborn> {
        self.heads.retire_abandoned_unborn(db).await.inspect_err(|refused| self.seats.report_refused_loss(db, refused))
    }

    async fn arm_unbound_birth(&self, db: Db) -> Result<Option<rtdb_cell_due::due_queue::ArmedTimer>> {
        self.seats.arm_unbound_birth(db).await.map(Some)
    }

    /// An attempt is given up at [`BIRTH_ATTEMPT`], before the timer it armed fires. The timer takes back what the attempt
    /// wrote for an id that was disposed meanwhile, so an attempt that wrote later would leave a birth record nobody removes.
    /// Giving up is a crash of the attempt, and a retry finishes or refuses the birth.
    async fn birth_outlived(&self) -> Anomaly {
        self.monotonic.sleep(BIRTH_ATTEMPT).await;
        Anomaly::from_code(rtdb_cell_records::errors::ACT_OUTCOME, "The birth attempt outlived its bound; retry")
    }

    async fn clear_unbound_birth(&self, armed: &rtdb_cell_due::due_queue::ArmedTimer) -> Result<()> {
        self.seats.clear_unbound_birth(armed).await
    }

    async fn birth_began(&self, db: Db) -> Result<bool> {
        self.seats.birth_began(db).await
    }

    async fn arm_unborn_disposal(&self, db: Db) -> Result<()> {
        self.seats.arm_unborn_disposal(db).await
    }

    async fn arm_lost_collection(&self, db: Db) -> Result<()> {
        self.seats.arm_lost_collection(db).await
    }

    async fn surviving_cut(&self, successor: Db) -> Result<Option<rtdb_cell_records::records::SurvivingCut>> {
        self.seats.surviving_cut(successor).await
    }

    async fn loss_predecessor(&self, db: Db) -> Result<Option<Db>> {
        self.seats.loss_predecessor(db).await
    }

    async fn loss_successor_status(
        &self, lost: Db, successor: Db, seals_at: Option<u64>,
    ) -> Result<super::acts::LossSuccessorStatus> {
        self.heads.loss_successor_status(lost, successor, seals_at).await
    }

    /// A declared loss can seal without a fence quorum: one quiet window from the keepers' required limits,
    /// inflated by this host's clock rate, outlasts any segment lease started before the operator's evidence of termination.
    async fn await_quiet(&self, _db: Db) -> Result<()> {
        let quiet = self.heads.quiet_window()?;
        self.monotonic.sleep(quiet.duration()).await;
        Ok(())
    }

    async fn prepared_move_version(&self, db: Db, from_pool: &Pool, authority: &rtdb_cell_records::records::MoveAuthority) -> Result<u64> {
        self.heads.prepared_move_version(db, from_pool, authority).await
    }

    async fn retire_moved_dues(&self, guard: &MoveGuard<'_>) -> Result<()> {
        self.seats.retire_moved_dues(guard, &self.pools.of(guard.destination()).await?).await
    }

    async fn run_hygiene(&self, db: Db) -> Result<()> {
        self.seats.hygiene(db).await
    }

    async fn release(&self, db: Db) {
        self.seats.release(db).await;
    }

    async fn fence_for_move(&self, db: Db, target: crate::lifecycle::acts::MoveFenceTarget) -> Result<Option<Handed>> {
        self.seats.fence_for_move(db, target).await
    }
}
