//! What the control plane of a pool decides about its databases: how one ends, moves, resumes and is quarantined.
//!
//! Each act reads a database once ([`Observed`]), judges it, and writes the standing by one compare with the record that it
//! read. The log has no say in that compare. A writer that opened in between changed the record, or is refused its seat before
//! it acknowledges anything.

#[path = "pool_heads_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod pool_heads_step;

use crate::cell_bridge::standing_admission::StandingAdmission;
use rtdb_cell_registers::{
    pool_logs::ScopedLog,
    records::{ControlRecords, DatabaseEnd, DropOrder, EndingOrder, MoveAuthority, MoveGuard, MovePhase, PendingMove, QuarantineEvidenceRecord, SuspensionOrder, TerminalSealEvidenceRecord},
    standing::{Quarantine, Service, Standing, StandingEvent, StandingRefusal, TerminalDecision, errors::STANDING_STATE, quarantined},
};
use rtdb_domain::placement::DbRef;
use rtdb_erase_ledger::failed_read::FailedRead;
use rtdb_log::{MutationError, StorageRefusal};
use rtdb_reclaim::kernel_step::drop_writer_step;
use rtdb_storage_encoding::{coord::{DatabaseId, Lsn}, counter::next_u64};
use rtdb_store::register::{CasOutcome, Cell, Db, Pool};
use rtdb_value::error::{Anomaly, Result, public};
use rtdb_writer::WriterAdmission;

use super::{
    acts::{AbandonedUnborn, DropEvidence, LossOrder, LossSuccessorStatus, SealOutcome, Unsealed},
    desk::DropScope,
    drop_judge_step::{LedgerWord, Ledgers, Unparkable, drop_epoch_for, is_of_ledger, ledger_word, may_precede_commits, takes_no_suspension},
    ledger_loss::LedgerReads,
    own_write,
    succession::{EndRoute, MoveRefusal, end_route, loss_can_land, move_refusal, refusal_selection_step},
};
use crate::observed::{LogPlace, Observed, end_position};

pub use super::acts::RetireOutcome;

/// How often an incident is judged again after the standing moved under it.
const INCIDENT_ATTEMPTS: usize = 8;

fn head_moved(db: Db, detail: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(rtdb_log::errors::HEAD_MOVED, format!("{db}'s head moved: {detail}"))
}

fn not_parked(db: Db) -> Anomaly {
    Anomaly::from_code(rtdb_history::attachment::errors::DATABASE_NOT_HELD, format!("{db} is not parked; its writer parks it before it ends"))
}

fn unborn(db: Db) -> Anomaly { Anomaly::from_code(rtdb_cell_registers::errors::UNKNOWN_DATABASE, format!("{db} was never born here")) }

fn exhausted() -> Anomaly { Anomaly::from_code(rtdb_log::errors::LOG_EXHAUSTED, "The standing revision is exhausted") }

fn terminal_unsettled() -> Anomaly {
    Anomaly::from_code(rtdb_cell_registers::errors::TERMINAL_EVIDENCE_UNSETTLED, "The terminal decision's evidence is not readable yet; retry")
}

/// A write whose outcome no read settled: it may or may not have landed, and the caller retries (API-v1 §5.3).
pub(in crate::lifecycle) fn seal_unsettled(db: Db) -> Anomaly {
    Anomaly::from_code(rtdb_log::errors::LOG_UNKNOWN, format!("{db}: no read settled the outcome of a write; retry"))
}

/// Sends a compare that carries out the order of the act. A record that moved took nothing, and nothing says what became of a
/// write without an answer.
async fn settle(db: Db, write: impl Future<Output = Result<CasOutcome>>) -> std::result::Result<(), Unsealed> {
    match own_write(write, |answer| matches!(answer, Ok(CasOutcome::Conflict))).await {
        Ok(CasOutcome::Applied(_)) => Ok(()),
        Ok(CasOutcome::Conflict) => Err(Unsealed::NotWritten(head_moved(db, "another write won"))),
        Err(error) => Err(Unsealed::Unknown(error)),
    }
}

/// The writes of the standing that a Resume makes beside its seat.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ResumeWrite {
    Select,
    /// Take the selection back. Only the parked database that it stands on allows that: no writer was seated under it.
    Withdraw,
}

pub use pool_heads_step::BirthSlot;

/// Read the cell-wide standing once. A failed read or decode cannot establish vacancy.
pub(crate) async fn read_birth_slot(records: &ControlRecords, cell: &Cell, db: Db) -> Result<BirthSlot> {
    use pool_heads_step::StandingKind;
    let standing = records.read_standing(cell, db).await?.map(|row| row.value.standing()).transpose()?;
    Ok(pool_heads_step::slot(standing.map(|value| match value {
        Standing::Live { .. } => StandingKind::Live,
        Standing::Ended(TerminalDecision::Unborn) => StandingKind::Unborn,
        Standing::Ended(TerminalDecision::Dropped { .. }) => StandingKind::Dropped,
        Standing::Ended(TerminalDecision::Sealed { .. }) => StandingKind::Sealed,
        Standing::Ended(TerminalDecision::Lost { .. }) => StandingKind::Lost,
    })))
}

/// Whether an ordered Drop waits until the database owes no owner counter. The owner of the database can say that they are given
/// up. Nobody is asked about a discarded fork or a database that no caller was told of, since none had one to write to.
pub(super) fn waits_for_counters(evidence: &DropEvidence) -> bool {
    match evidence {
        DropEvidence::Named { record, .. } => !record.counters.abandoned,
        DropEvidence::Unbound { .. } => false,
    }
}

/// What a reading of [`LedgerReads::unread_entry`] says of the ledgers, once no entry is known to be lost.
fn unread_ledgers(refused: Option<&Anomaly>) -> Ledgers {
    refused.map_or(Ledgers::Whole, |refused| Ledgers::Unread { for_good: FailedRead::of(refused).is_final() })
}

/// Whether the log takes records, also where another pool took it over late and has to give it back.
fn is_open(observed: &Observed) -> bool { matches!(observed.log, LogPlace::Writing(_) | LogPlace::Returning) }

/// Why no writer can park the open log, or `None` where one can or the log needs none.
async fn unparkable(observed: &Observed, ledgers: LedgerReads<'_>, evidence: &DropEvidence) -> Result<Option<Unparkable>> {
    let open = is_open(observed);
    if !pool_heads_step::resume_open(open, observed.standing.is_quarantined()) { return Ok(None); }
    if ledgers.lost_entry(observed.db, observed.life()).await?.is_some() { return Ok(Some(Unparkable::LostEntry)); }
    let unread = ledgers.unread_entry(observed.db, observed.life()).await?;
    match (ledger_word(unread_ledgers(unread.as_ref()), !waits_for_counters(evidence)), unread) {
        (LedgerWord::Opens, _) => Ok(None),
        (LedgerWord::Never(why), _) => Ok(Some(why)),
        (LedgerWord::NotNow, Some(refused)) => Err(super::seats::counters_unread(observed.db, refused)),
        (LedgerWord::NotNow, None) => Err(terminal_unsettled()),
    }
}

/// Whether the order in `evidence` can have been issued before a commit of the writer epoch it names. Without a suspension
/// nothing else orders the statement that it carries after the last commit. A writer that never took its seat committed nothing.
fn order_may_precede_commits(observed: &Observed, unparkable: Option<Unparkable>, evidence: &DropEvidence, tip: Lsn) -> bool {
    let DropEvidence::Named { record, .. } = evidence else { return false };
    let suspended = matches!(observed.standing.writer_admission(), WriterAdmission::Suspended { .. });
    let opened_at = observed.writer().map_or(tip, |writer| writer.opened_at());
    may_precede_commits(unparkable, suspended, record.origin.scope_epoch.is_some(), opened_at.0, tip.0)
}

/// The order of a Drop as the standing keeps it. `last_masking` is the last masking record of the log, or its end.
fn recorded(evidence: DropEvidence, last_masking: u64) -> EndingOrder {
    EndingOrder::Drop(match evidence {
        DropEvidence::Named { name, record, scope } => DropOrder {
            name: Some(name.to_string()), record, last_masking,
            quarantine: match scope {
                DropScope::Quarantined { evidence_digest, .. } => Some(evidence_digest),
                DropScope::Ordinary => None,
            },
        },
        DropEvidence::Unbound { record } => DropOrder { name: None, record, quarantine: None, last_masking },
    })
}

/// The order that ended a database at the revision `ended`. The order was judged over the revision before it.
fn ordered(ended: u64, order: &DropOrder) -> Result<DropEvidence> {
    let record = order.record.clone();
    let Some(name) = &order.name else { return Ok(DropEvidence::Unbound { record }) };
    let scope = order.quarantine.map_or(DropScope::Ordinary, |evidence_digest| {
        DropScope::Quarantined { version: pool_heads_step::drop_predecessor(ended), evidence_digest }
    });
    Ok(DropEvidence::Named { name: rtdb_cell_registers::name::DatabaseName::parse(name)?, record, scope })
}

/// Passive authority of one pool node over the standing of its databases.
pub struct PoolHeads {
    cell: Cell,
    pool: Pool,
    own: ScopedLog,
    records: ControlRecords,
}

impl PoolHeads {
    pub fn new(cell: Cell, pool: Pool, own: ScopedLog, records: ControlRecords) -> Self {
        Self { cell, pool, own, records }
    }

    fn address(&self, db: Db) -> DbRef { self.own.scope.db(db.0) }

    async fn observe(&self, db: Db) -> Result<Option<Observed>> {
        Observed::read(&self.records, &self.cell, &self.own, db).await
    }

    /// `db` as this pool has it, or `None` before its birth. Refuses a database that is moving or left.
    pub async fn read(&self, db: Db) -> Result<Option<Observed>> {
        let Some(observed) = self.observe(db).await? else { return Ok(None) };
        observed.record.value.require_not_moving()?;
        if observed.left() {
            return Err(self.records.departure(&self.cell, &self.pool, db, observed.life()).await?.refusal());
        }
        Ok(Some(observed))
    }

    pub async fn position(&self, observed: &Observed) -> Result<Lsn> { observed.position(&self.own).await }

    /// `(version, position, standing)` of `db`. An unborn database answers the default standing at version 0.
    pub async fn read_standing(&self, db: Db) -> Result<(u64, u64, Standing)> {
        Ok(match self.read(db).await? {
            Some(observed) => (observed.version(), self.position(&observed).await?.0, observed.standing),
            None => (0, 0, Standing::default()),
        })
    }

    /// `(version, standing)` of `db` without querying a live writer's log tip. An unborn database answers the default standing at version 0.
    pub async fn read_standing_version(&self, db: Db) -> Result<(u64, Standing)> {
        let head = self.read(db).await?.map(|observed| (observed.version(), observed.standing));
        Ok(pool_heads_step::standing_or_unborn(head, Standing::default()))
    }

    async fn expect(&self, db: Db, expected_version: u64) -> Result<Observed> {
        let observed = self.read(db).await?.ok_or_else(|| unborn(db))?;
        if observed.version() != expected_version {
            return Err(head_moved(db, format!("expected version {expected_version}, found {}", observed.version())));
        }
        Ok(observed)
    }

    async fn sealed(&self, observed: &Observed) -> Result<SealOutcome> {
        Ok(SealOutcome::Sealed {
            version: observed.version(), lsn: self.position(observed).await?.0, writer_epoch: observed.writer_epoch(),
        })
    }

    fn after(observed: &Observed, lsn: Lsn) -> Result<SealOutcome> {
        let version = next_u64(observed.version(), exhausted)?;
        Ok(SealOutcome::Sealed { version, lsn: lsn.0, writer_epoch: observed.writer_epoch() })
    }

    pub(super) async fn selected_loss(&self, db: Db, version: u64) -> Result<LossOrder> {
        let row = self.records.read_standing(&self.cell, db).await?.ok_or_else(terminal_unsettled)?.value;
        let intent = row.loss().ok_or_else(terminal_unsettled)?;
        let order: LossOrder = serde_json::from_slice(&intent.order).map_err(|_| terminal_unsettled())?;
        let expected = Standing::Ended(TerminalDecision::Lost { successor: intent.successor.0, end_position: intent.through });
        if row.revision() != version
            || !pool_heads_step::loss_order_matches(row.standing()? == expected, order.successor == intent.successor, order.evidence.is_complete())
        {
            return Err(terminal_unsettled());
        }
        Ok(order)
    }

    pub(crate) async fn selected_drop(&self, db: Db, version: u64) -> Result<DropEvidence> {
        let ended = self.expect(db, version).await?;
        let Some(EndingOrder::Drop(order)) = ended.record.value.end_order() else { return Err(terminal_unsettled()) };
        ordered(version, order)
    }

    /// Whether a Drop of `db` at `version` must end it from its open log, because no writer can park it.
    pub(super) async fn ends_from_hot(&self, db: Db, version: u64, evidence: &DropEvidence, ledgers: LedgerReads<'_>) -> Result<bool> {
        let Some(observed) = self.read(db).await?.filter(|observed| observed.version() == version) else { return Ok(false) };
        Ok(unparkable(&observed, ledgers, evidence).await?.is_some())
    }

    /// Whether no writer can open `db` at `version`, parked or not, so that nobody can deliver an owner counter that it owes. A
    /// standing that moved says nothing, and whoever reads it next finds that.
    pub(super) async fn never_opens(&self, db: Db, version: u64, ledgers: LedgerReads<'_>) -> Result<bool> {
        let Some(observed) = self.read(db).await?.filter(|observed| observed.version() == version) else { return Ok(false) };
        Ok(ledgers.lost_entry(db, observed.life()).await?.is_some())
    }

    /// Whether a Drop waits for no park of `db` at `version`, also not of a writer that is open: no writer opens it, or a
    /// ledger that a park reads lists an entry that is damaged for good. An entry that can only not be read now says nothing of
    /// the next park, unless the order in `evidence` gives up what only a writer could tell, as in [`unparkable`].
    pub(super) async fn never_parks(
        &self, db: Db, version: u64, ledgers: LedgerReads<'_>, evidence: &DropEvidence,
    ) -> Result<bool> {
        if self.never_opens(db, version, ledgers).await? { return Ok(true); }
        let Some(observed) = self.read(db).await?.filter(|observed| observed.version() == version) else { return Ok(false) };
        let unread = ledgers.unread_entry(db, observed.life()).await?;
        Ok(matches!(ledger_word(unread_ledgers(unread.as_ref()), !waits_for_counters(evidence)), LedgerWord::Never(_)))
    }

    /// Judges a Drop of `db` at `version`, and marks the suspension it was judged over as relied on. From then on no hosted
    /// caller resumes the database or restores it, so nobody can keep an ordered Drop from its end. It answers the version and
    /// the standing that the Drop goes on from.
    ///
    /// A refused order leaves no mark. A quarantined database takes no Resume, and so no mark.
    pub(super) async fn rely_for_drop(&self, db: Db, version: u64, evidence: &DropEvidence, ledgers: LedgerReads<'_>) -> Result<(u64, Standing)> {
        let observed = self.expect(db, version).await?;
        let unparkable = unparkable(&observed, ledgers, evidence).await?;
        self.judge_drop(&observed, unparkable, evidence)?;
        if observed.standing.is_quarantined() { return Ok((version, observed.standing)); }
        let next_version = next_u64(version, exhausted)?;
        let Some(next) = observed.standing.relied_on_by(SuspensionOrder::Drop, next_version)? else {
            return Ok((version, observed.standing));
        };
        match self.commit_standing(db, version, &next).await? {
            SealOutcome::Sealed { version, .. } => Ok((version, next)),
            SealOutcome::Equivocated(_) => Err(quarantined(db)),
        }
    }

    /// Scoped orders also bind a writer epoch. The compare of the standing protects every ordered deletion.
    fn judge_drop(&self, observed: &Observed, unparkable: Option<Unparkable>, evidence: &DropEvidence) -> Result<()> {
        let db = observed.db;
        let DropEvidence::Named { record, scope, .. } = evidence else {
            // Only a database that nobody was told of ends without an order. Its publication is a write of the standing, and the
            // End compares the version that is judged here, so one of the two wins.
            return if observed.standing.is_unbound() { Ok(()) } else { Err(head_moved(db, "its birth was published")) };
        };
        if *scope != DropScope::observed(observed.version(), &observed.standing) { return Err(quarantined(db)); }
        let Some(named) = record.origin.scope_epoch else { return Ok(()) };
        let suspended = match observed.standing.writer_admission() {
            WriterAdmission::Suspended { scope, .. } => Some(scope.writer_epoch),
            WriterAdmission::Serving { .. } => None,
        };
        let barred = takes_no_suspension(observed.standing.is_quarantined(), unparkable, suspended.is_some());
        if !drop_writer_step(named, observed.writer_epoch(), suspended, barred) {
            return Err(rtdb_writer::errors::writer_epoch_stale(
                &self.address(db), drop_epoch_for(suspended, observed.writer_epoch()),
                format!("The drop of {db} names a writer epoch that is not frozen or has moved"),
            ));
        }
        Ok(())
    }

    /// The refusal of an order that [`order_may_precede_commits`]. Nothing was committed under `epoch`, unless an order that
    /// names it is refused again.
    pub(super) fn order_precedes_commits(&self, db: Db, epoch: u64) -> Anomaly {
        rtdb_writer::errors::writer_epoch_stale(&self.address(db), epoch, format!(
            "{db} may have committed after the scoped drop was ordered. Read the current writer epoch and head revision"
        ))
    }

    /// Takes the log of `db` from its writer and answers its last record. The backend fences that writer first, so nothing is
    /// appended below the takeover any more. The caller has proved the writer gone, or the database takes no writer.
    async fn take_over(&self, observed: &Observed) -> Result<Lsn> {
        let id = DatabaseId::from(observed.db.0);
        super::seats::take_log(&self.own, observed).await.map_err(MutationError::anomaly)?;
        self.own.log.tip(id).await.map_err(StorageRefusal::anomaly)
    }

    /// Whether [`Self::drop_selected`] would refuse the order in `evidence` because its writer epoch may hold later commits.
    /// It takes the log over, so its caller has proved the writer gone.
    pub(super) async fn needs_empty_epoch(&self, db: Db, version: u64, evidence: &DropEvidence, ledgers: LedgerReads<'_>) -> Result<bool> {
        let observed = self.expect(db, version).await?;
        if !is_open(&observed) { return Ok(false); }
        let unparkable = unparkable(&observed, ledgers, evidence).await?;
        if !is_of_ledger(unparkable) { return Ok(false); }
        let tip = self.take_over(&observed).await?;
        Ok(order_may_precede_commits(&observed, unparkable, evidence, tip))
    }

    /// Ends `db` by a Drop: where its log is parked, or at the last record of the log once it was taken over. A quarantined
    /// database and one that no writer can park end the second way. So a quarantined database can be dropped as soon as the
    /// backend can still take its log over, also when no operator can name it.
    ///
    /// `ledgers` are judged here, over the record that the End compares.
    pub(super) async fn drop_selected(
        &self, db: Db, version: u64, evidence: DropEvidence, ledgers: LedgerReads<'_>,
    ) -> Result<SealOutcome> {
        let observed = self.expect(db, version).await?;
        let unparkable = unparkable(&observed, ledgers, &evidence).await?;
        self.judge_drop(&observed, unparkable, &evidence)?;
        let through = match (end_route(observed.stage(), observed.standing.is_quarantined(), unparkable.is_some()), &observed.log) {
            (EndRoute::Parked, LogPlace::Parked { through, .. }) => *through,
            (EndRoute::Disputed | EndRoute::LastHot, LogPlace::Writing(_) | LogPlace::Returning) => {
                let tip = self.take_over(&observed).await?;
                if order_may_precede_commits(&observed, unparkable, &evidence, tip) {
                    return Err(self.order_precedes_commits(db, observed.writer_epoch()));
                }
                tip
            }
            _ => return Err(not_parked(db)),
        };
        // Over a log that was taken over nobody read the records up to the end, so the last one may be a masking record.
        let last_masking = observed.parked_end().map_or(through.0, |end| end.last_masking);
        self.end_at(&observed, through, recorded(evidence, last_masking)).await
    }

    async fn end_at(&self, observed: &Observed, through: Lsn, order: EndingOrder) -> Result<SealOutcome> {
        settle(observed.db, self.records.end_at(&self.cell, &observed.record, through.0, order)).await?;
        Self::after(observed, through)
    }

    async fn settle_commit_standing_err(
        &self, db: Db, expected_version: u64, next: &Standing, unsealed: Unsealed,
    ) -> Result<SealOutcome> {
        let error = match unsealed {
            Unsealed::NotWritten(error) => return Err(error),
            Unsealed::Unknown(error) => error,
        };
        // A write without an answer is settled by a second read. A standing that cannot be read settles nothing, so the answer of
        // the write stands: its read failure is never the refusal of an unknown write.
        match self.read(db).await {
            Ok(Some(reread)) if pool_heads_step::standing_reread_confirms_commit(
                reread.standing == *next, reread.version(), expected_version,
            ) => self.sealed(&reread).await,
            _ => Err(error),
        }
    }

    /// Commits `next` as the standing of `db`, which was at `expected_version`. A standing that is `next` already answers
    /// unchanged.
    pub async fn commit_standing(&self, db: Db, expected_version: u64, next: &Standing) -> Result<SealOutcome> {
        let observed = self.expect(db, expected_version).await?;
        if observed.standing.is_ended() {
            return Err(Anomaly::from_code(STANDING_STATE, format!("{db} has ended")));
        }
        if observed.standing == *next { return self.sealed(&observed).await; }
        observed.standing.require_annex_preserves_suspension(next)?;
        let position = self.position(&observed).await?;
        match settle(db, self.records.replace_standing(&self.cell, &observed.record, next)).await {
            Ok(()) => Self::after(&observed, position),
            Err(unsealed) => self.settle_commit_standing_err(db, expected_version, next, unsealed).await,
        }
    }

    /// Ends the parked `db` in favour of the successor that `decision` names. A retry that finds the End of this decision
    /// answers it.
    pub async fn end_parked(&self, db: Db, expected_version: u64, decision: &TerminalDecision) -> Result<SealOutcome> {
        let observed = self.read(db).await?.ok_or_else(|| unborn(db))?;
        if let Standing::Ended(ended) = &observed.standing {
            if ended != decision { return Err(Anomaly::from_code(STANDING_STATE, format!("{db} has ended otherwise"))); }
            return self.sealed(&observed).await;
        }
        if observed.version() != expected_version {
            return Err(head_moved(db, format!("expected version {expected_version}, found {}", observed.version())));
        }
        // A terminal decision names a position its writer parked at. Only a Drop may end an open log.
        let LogPlace::Parked { through, .. } = observed.log else { return Err(not_parked(db)) };
        if end_position(decision) != through.0 {
            return Err(head_moved(db, format!("its log is parked at {}, not at the decided end", through.0)));
        }
        let evidence = self.terminal_evidence(db, expected_version, decision).await?;
        self.end_at(&observed, through, EndingOrder::Successor(evidence)).await
    }

    /// The recorded evidence of `decision`, which was judged at `predecessor`.
    async fn terminal_evidence(&self, db: Db, predecessor: u64, decision: &TerminalDecision) -> Result<TerminalSealEvidenceRecord> {
        let TerminalDecision::Sealed { evidence_digest, .. } = decision else {
            return Err(Anomaly::from_code(STANDING_STATE, "Only a decision for a successor ends a database without an order of its own"));
        };
        let key = self.records.terminal_evidence_key(&self.cell, db, predecessor)?;
        let evidence = self.records.terminal_evidence().read(&key).await?.map(|record| record.value)
            .filter(|record| pool_heads_step::terminal_binding(record.database == db, record.digest() == *evidence_digest))
            .ok_or_else(terminal_unsettled)?;
        if !pool_heads_step::terminal_retention_consistent(evidence.retain_for, evidence.retain_until_micros.is_some()) {
            return Err(Anomaly::from_code(rtdb_cell_registers::errors::TERMINAL_RETENTION,
                "The sealed terminal decision and its retention deadline disagree"));
        }
        Ok(evidence)
    }

    pub(super) async fn resume_control(
        &self, db: Db, expected_version: u64, next: &Standing, write: ResumeWrite,
    ) -> std::result::Result<SealOutcome, Unsealed> {
        let (observed, position) = self.resume_predecessor(db, expected_version, write).await.map_err(Unsealed::NotWritten)?;
        settle(db, self.records.replace_standing(&self.cell, &observed.record, next)).await?;
        Self::after(&observed, position).map_err(Unsealed::Unknown)
    }

    /// The standing at `expected_version` that `write` replaces, and the position of the log. It only reads.
    async fn resume_predecessor(&self, db: Db, expected_version: u64, write: ResumeWrite) -> Result<(Observed, Lsn)> {
        let observed = self.expect(db, expected_version).await?;
        observed.standing.require_unquarantined(db)?;
        match write {
            ResumeWrite::Select => {}
            ResumeWrite::Withdraw => {
                if !pool_heads_step::resume_withdraw_predecessor_valid(observed.standing.is_resuming(), observed.is_parked()) {
                    return Err(head_moved(db, "no Resume without a writer is selected"));
                }
            }
        }
        let position = self.position(&observed).await?;
        Ok((observed, position))
    }

    /// Quarantines `db` over the incident `mark` names, unless a later writer has taken the seat since. That one read the log
    /// back and found no fault, so the database goes on: the create-only evidence and an incident log line are what an operator
    /// sees.
    ///
    /// The standing judged is the standing marked: a record that moved is judged again.
    pub(super) async fn record_quarantine(&self, db: Db, mark: Quarantine) -> Result<SealOutcome> {
        let incident = self.records.read_quarantine_evidence(&self.cell, db, &mark.evidence_digest).await?;
        let mut attempt = 1;
        loop {
            match self.judge_incident(db, mark, &incident).await {
                Err(error) if pool_heads_step::quarantine_retry_continues(
                    attempt, INCIDENT_ATTEMPTS, error.has_detail(public::HEAD_MOVED),
                ) => attempt += 1,
                judged => return judged,
            }
        }
    }

    /// Records `incident` and the quarantine it causes. The create-only evidence lands first, and repeating it is harmless.
    pub(super) async fn record_incident(&self, incident: &QuarantineEvidenceRecord) -> Result<()> {
        let (db, evidence_digest) = (incident.database, incident.digest());
        let key = self.records.quarantine_evidence_key(&self.cell, db, &evidence_digest)?;
        self.records.quarantine_evidence().create(&key, incident).await?;
        self.record_quarantine(db, Quarantine { evidence_digest, verified_through: None }).await?;
        Ok(())
    }

    /// One judgment of `incident` against one revision, with the mark it decides written at that revision. A database that is
    /// moving takes the mark too, and its move is then refused ([`Self::refuse_move`]).
    async fn judge_incident(&self, db: Db, mark: Quarantine, incident: &QuarantineEvidenceRecord) -> Result<SealOutcome> {
        let observed = self.observe(db).await?.ok_or_else(|| unborn(db))?;
        let last = observed.record.value.last_epoch();
        if !pool_heads_step::incident_stands(observed.standing.is_ended(), incident.writer_epoch, last) {
            tracing::error!(target: "rtdb::incident", %db, version = observed.version(), epoch = incident.writer_epoch, fault = %incident.fault,
                "A replaced writer met a fault in the log; the database ended or a later writer read the log back, so it is not quarantined");
            return Ok(SealOutcome::Sealed { version: observed.version(), lsn: 0, writer_epoch: observed.writer_epoch() });
        }
        let resuming = matches!(&observed.standing, Standing::Live { service: Service::Resuming { .. }, .. });
        let event = if pool_heads_step::incident_quarantine_unseated_resume(resuming, observed.is_parked()) {
            StandingEvent::QuarantineUnseatedResume {
                mark, next_head_version: next_u64(observed.version(), exhausted)?,
            }
        } else {
            StandingEvent::RecordQuarantine(mark)
        };
        let next = observed.standing.step(event).map_err(StandingRefusal::into_anomaly)?;
        // A faulty log may not tell its end, and the mark must not wait for that.
        let lsn = Lsn(pool_heads_step::mark_position_step(self.position(&observed).await.map(|at| at.0)));
        if next == observed.standing {
            return Ok(SealOutcome::Sealed { version: observed.version(), lsn: lsn.0, writer_epoch: observed.writer_epoch() });
        }
        settle(db, self.records.replace_standing(&self.cell, &observed.record, &next)).await?;
        Self::after(&observed, lsn)
    }

    /// Refuses the move of `db` to `to` for good ([`move_refusal`]), or fails while the move can still be made or was made. A
    /// quarantine alone is no reason, since an operator can clear it: the standing then names the move as retired.
    ///
    /// The mark and the end of the recorded move are one write. A destination that took the log over meanwhile is refused its
    /// seat by it, and this pool takes the log back.
    pub(super) async fn refuse_move(&self, db: Db, to: &Pool, authority: &MoveAuthority) -> Result<SealOutcome> {
        let observed = self.observe(db).await?.ok_or_else(|| unborn(db))?;
        let asked = PendingMove { source: self.pool.clone(), destination: to.clone(), authority: authority.clone(), through: 0 };
        let id = asked.id();
        let held = observed.record.value.moving().map(|held| held.is_order_of(&asked));
        let selected = refusal_selection_step(held, observed.left())
            .map_err(|_| head_moved(db, "another move holds the database"))?;
        MoveGuard::new(&self.records, &self.cell, db, &self.pool, to, authority, MovePhase::Adopt).check().await?;
        let standing = &observed.standing;
        match move_refusal(standing.is_ended(), standing.retired_move(id), standing.is_quarantined(), selected) {
            MoveRefusal::Refused => self.sealed(&observed).await,
            MoveRefusal::Retire => {
                let lsn = Lsn(pool_heads_step::mark_position_step(self.position(&observed).await.map(|at| at.0)));
                settle(db, self.records.refuse_move(&self.cell, &observed.record, id)).await?;
                Self::after(&observed, lsn)
            }
            MoveRefusal::Stands => Err(Anomaly::from_code(
                rtdb_cell_registers::errors::MOVE_CONFLICT, format!("The move of {db} can still be made, or its destination made it"),
            )),
        }
    }

    /// The version at which `db` waits for this pool to adopt it under `authority`.
    pub(super) async fn prepared_move_version(&self, db: Db, from: &Pool, authority: &MoveAuthority) -> Result<u64> {
        let asked = PendingMove { source: from.clone(), destination: self.pool.clone(), authority: authority.clone(), through: 0 };
        let row = self.records.read_standing(&self.cell, db).await?.ok_or_else(|| unborn(db))?.value;
        match row.moving() {
            Some(held) if held.is_order_of(&asked) => Ok(row.revision()),
            _ => Err(head_moved(db, "its standing does not record the admitted Move")),
        }
    }

    /// What the id `db` says of a birth.
    pub async fn birth_slot(&self, db: Db) -> Result<BirthSlot> {
        read_birth_slot(&self.records, &self.cell, db).await
    }

    /// How `db` ended. `None` while it lives, and for an id that nothing was born under.
    pub async fn database_end(&self, db: Db) -> Result<Option<DatabaseEnd>> {
        crate::head_evidence::database_end(&self.records, &self.cell, db).await
    }

    /// Retires an id whose birth was given up, by the create-only write of [`ControlRecords::retire_unborn`]. If a birth won,
    /// it answers [`AbandonedUnborn::Occupied`]; if the id was retired before, [`AbandonedUnborn::Retired`]. Unknown or
    /// transient failures propagate, so no reference is ever released without durable proof.
    ///
    /// A birth writes its log first and its record second. One that lost here has a log that nothing leads to, and the disposal
    /// of the unborn id removes it.
    pub async fn retire_abandoned_unborn(&self, db: Db) -> Result<AbandonedUnborn> {
        if let CasOutcome::Applied(_) = self.records.retire_unborn(&self.cell, db).await? { return Ok(AbandonedUnborn::Retired); }
        match self.birth_slot(db).await? {
            BirthSlot::Fenced => Ok(AbandonedUnborn::Retired),
            BirthSlot::Held | BirthSlot::Dropped => Ok(AbandonedUnborn::Occupied),
            BirthSlot::Free => Err(seal_unsettled(db)),
        }
    }

    /// What the standing of `lost` says to a candidate `successor` of a declared loss, whose End replaces the version `seals_at`.
    pub async fn loss_successor_status(&self, lost: Db, successor: Db, seals_at: Option<u64>) -> Result<LossSuccessorStatus> {
        let Some(observed) = self.observe(lost).await? else { return Ok(LossSuccessorStatus::Superseded) };
        if let Standing::Ended(TerminalDecision::Lost { successor: named, .. }) = &observed.standing && *named == successor.0 {
            return Ok(LossSuccessorStatus::Accepted);
        }
        // A reserved loss fixed its successor, and only its own order ends the database then.
        let other = observed.record.value.loss().is_some_and(|intent| intent.successor != successor);
        if !other && loss_can_land(observed.stage(), observed.version(), seals_at) {
            return Ok(LossSuccessorStatus::SealPending);
        }
        Ok(LossSuccessorStatus::Superseded)
    }
}
