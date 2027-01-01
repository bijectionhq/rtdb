//! Hosted Submit redeems a deciding guard conflict at the writer.
//! The durable grant supplies the ticket that travels with the next ordered Submit.
//! The ordering authority ends a turn only on the confirmed lower bound.
//! The caller's deadline can only shorten the attempt lease.

use rtdb_fold_persisted::{head::HeadState, history::{DbHead, RestoreCoverage}};
use rtdb_format_keys::log_record::reservation::{ReservationEvent, ReservationRecord};
use rtdb_history::lineage::RestoreMark;
use rtdb_tx::reservation::book::Check;
use rtdb_tx_contract::reservation::ticket::{AfterConflict, ConflictId, Grant, Refusal, Succession};
use rtdb_tx_contract::reservation::Turn;
use rtdb_value::{error::Result, timestamp::Timestamp};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod lapses;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod turns_step;
use turns_step::{
    ConflictOrigin, TicketCheck, TicketHistory, TicketStatus, asks_keepers, below_floor, conflict_origin, disables_turns,
    ended_by_restore, stores_turn, submitted_turn, ticket_check, ticket_status,
};

/// The deployment's live reservation policy for one database (SHARD-v2 R40): the attempt lease,
/// fixed by the opener or read from the cell's Control record before each fresh grant. An already issued grant keeps its
/// original charge, so a policy change never reprices a live turn.
#[derive(Clone)]
pub struct ReservationLimitsSource {
    policy: crate::ReservationPolicy,
    /// The cell whose Control record holds a controlled policy; `None` on an unseated writer, which reads no controlled policy.
    cell: Option<rtdb_store::register::Cell>,
    db: rtdb_store::register::Db,
}

impl ReservationLimitsSource {
    /// A policy fixed for the life of the authority (`None`: reservations are disabled).
    pub fn fixed(limits: Option<rtdb_tx_contract::reservation::Limits>) -> Self {
        Self { policy: crate::ReservationPolicy::Fixed(limits), cell: None, db: rtdb_store::register::Db(uuid::Uuid::nil()) }
    }

    /// The database's mounted ordering policy.
    pub async fn read(&self) -> Result<Option<rtdb_tx_contract::reservation::Limits>> {
        match &self.policy {
            crate::ReservationPolicy::Fixed(limits) => Ok(*limits),
            crate::ReservationPolicy::Controlled(reader) => {
                let cell = self.cell.as_ref().ok_or_else(rtdb_log::errors::no_writer)?;
                reader.read(cell, self.db).await
            }
        }
    }
}

impl super::WriterCore {
    pub(super) fn require_dedicated_turn(&self) -> Result<()> {
        if matches!(self.options.reservation_policy, crate::ReservationPolicy::Fixed(Some(_))) {
            return Ok(());
        }
        Err(rtdb_tx_contract::reservation::reservation_refused(Refusal::Disabled))
    }

    fn turns_disabled(&self) -> bool {
        match &self.options.reservation_policy {
            crate::ReservationPolicy::Fixed(limits) => disables_turns(true, limits.is_some()),
            crate::ReservationPolicy::Controlled(_) => disables_turns(false, false),
        }
    }

    /// Judges one hosted conflict at the current, durable single-log authority.
    pub(super) async fn redeem_local_conflict(
        &mut self, epoch: u64, conflict: AfterConflict, deadline: Timestamp,
    ) -> Result<Grant> {
        use rtdb_format_keys::log_record::ContinuingRecord as Record;

        self.refresh().await?;
        self.write_view().require_adapter_epoch(epoch)?;
        self.require_admitted(rtdb_tx::request::RequestKind::Write)?;
        self.require_dedicated_turn()?;
        let deciding = conflict.deciding().ok_or_else(|| rtdb_tx_contract::reservation::reservation_refused(Refusal::InvalidTicket))?;
        let head = self.applied_head()?;
        let basis = head.cut().basis;
        let incarnation = head.incarnation();
        Self::require_conflict_origin(&head, &conflict, deciding)?;
        if let Some(grant) = replayed_grant(&head, &conflict, deciding)? { return Ok(grant); }

        let limits = self.reservation_limits().await?.ok_or_else(|| rtdb_tx_contract::reservation::reservation_refused(Refusal::Disabled))?;
        let started = self.refresh_turn_time().await?;
        let now = self.reservation_now();
        let turns = head.meta.reservation_register().lapsed_turns(now, head.incarnation()).collect();
        let unrecorded = self.record_conflict_lapses(turns).await?;
        let head = self.applied_head()?;
        let mut records: Vec<_> = unrecorded.into_iter().map(lapsed).collect();
        // A record that the fold refuses stops every replay, so a book too full for a root refuses the grant here.
        let judged = Self::fold_conflict_lapses(&head.meta, &records)?;
        let (grant, redeemed) = Redemption { deciding, basis, incarnation, started, now, deadline, limits }.reserve(&head, &judged, conflict)?;
        judged.fold_reservation(&redeemed)?;
        records.push(Record::Reservation(redeemed));
        let writer = self.authority()?;
        self.writes().append_group(writer, records).await?;
        Ok(grant)
    }

    fn fold_conflict_lapses(
        meta: &DbHead, records: &[rtdb_format_keys::log_record::ContinuingRecord],
    ) -> Result<DbHead> {
        use rtdb_format_keys::log_record::ContinuingRecord as Record;

        let mut judged = meta.clone();
        for record in records {
            if let Record::Reservation(record) = record { judged = judged.fold_reservation(record)?; }
        }
        Ok(judged)
    }

    fn require_conflict_origin(
        head: &rtdb_fold_persisted::head::HeadState, conflict: &AfterConflict, deciding: rtdb_tx_contract::reservation::ticket::ConflictId,
    ) -> Result<()> {
        let basis = head.cut().basis;
        let same_database = conflict.database() == basis.database_id();
        let succeeded = if same_database { None } else { succession(&head.meta, conflict.database()) };
        match conflict_origin(same_database, succeeded, deciding.predecessor, head.ordering_position()) {
            ConflictOrigin::Succeeded(succession) => return Err(rtdb_tx_contract::reservation::reservation_succeeded(succession)),
            ConflictOrigin::Unknown => return Err(rtdb_tx_contract::reservation::reservation_refused(Refusal::InvalidTicket)),
            ConflictOrigin::Here => {}
        }
        Self::require_conflict_history(head, conflict, deciding)
    }

    fn require_conflict_history(
        head: &rtdb_fold_persisted::head::HeadState, conflict: &AfterConflict, deciding: rtdb_tx_contract::reservation::ticket::ConflictId,
    ) -> Result<()> {
        let incarnation = head.incarnation();
        // SHARD-v2 R60 §3: a conflict of an incarnation a restore ended is refused naming the restore's marker, before any
        // receipt is replayed; one of no incarnation this head knows is refused as before.
        if !turns_step::current_conflict(conflict.incarnation(), head.meta.incarnation_at(deciding.predecessor), incarnation) {
            return Err(past_incarnation(head, conflict, deciding));
        }
        if below_floor(deciding.predecessor, head.meta.floor_version().0) {
            return Err(rtdb_tx_contract::reservation::reservation_refused(Refusal::InvalidTicket));
        }
        Ok(())
    }

    async fn record_conflict_lapses(&mut self, mut turns: Vec<u64>) -> Result<Vec<u64>> {
        use rtdb_value::error::Anomaly;

        // The end of every lapsed turn is recorded before the grant, so that a later writer whose clock reads less counts none
        // of them beside it. Whole groups go first, and a group that fails or stays unanswered ends the redemption.
        let ends = lapses::ends(turns.len(), self.write_view().burst_capacity());
        let unrecorded = turns.split_off(ends.ahead);
        for turns in turns.chunks(ends.group) {
            let writer = self.authority()?;
            self.writes().append_group(writer, turns.iter().copied().map(lapsed).collect()).await?;
        }
        if !ends.grant {
            return Err(Anomaly::from_code(rtdb_tx::errors::RESERVATION_LAPSES, "More turns ended than one redemption records. The next one goes on"));
        }
        Ok(unrecorded)
    }

    /// Whether the applied head still stores a turn that ended.
    pub(super) fn holds_lapsed_turn(&self) -> Result<bool> {
        let head = self.applied_head()?;
        Ok(stores_turn(head.meta.reservation_register().lapsed_turns(self.reservation_now(), head.incarnation()).next()))
    }

    /// Whether the newest root still stores a turn that ended, also where its lapse was recorded and no root followed.
    pub(super) fn root_holds_lapsed_turn(&self) -> Result<bool> {
        let codec = self.options.head_extension;
        let Some(root) = self.require_prefix()?.delta_base() else { return Ok(false) };
        let Some(image) = root.head_image_with(codec, &codec.inventory()?)? else { return Ok(false) };
        let incarnation = self.applied_head()?.incarnation();
        Ok(stores_turn(image.reservation_register().lapsed_turns(self.reservation_now(), incarnation).next()))
    }

    /// Records the end of every stored turn that lapsed, so that the root cut next holds no footprint of one. A footprint names
    /// keys, and an erase does not edit it: the turn has to leave (spec/erasure.allium `PurgeWaitsForTurns`). A writer that
    /// [leaves lapses](super::WriterCore::leaves_lapses) reports them instead.
    pub(super) async fn record_lapsed_turns(&mut self, writer: super::AppendAuthority) -> Result<()> {
        self.ask_for_turn_time().await;
        let head = self.applied_head()?;
        let turns: Vec<_> = head.meta.reservation_register().lapsed_turns(self.reservation_now(), head.incarnation()).collect();
        if turns_step::report_lapses(turns.len(), self.leaves_lapses()) {
            self.report_lapse_left();
            return Ok(());
        }
        let group = turns_step::lapse_group(self.write_view().burst_capacity());
        for turns in turns.chunks(group) {
            self.writes().append_group(writer, turns.iter().copied().map(lapsed).collect()).await?;
        }
        Ok(())
    }

    async fn reservation_limits(&self) -> Result<Option<rtdb_tx_contract::reservation::Limits>> {
        self.reservation_limits_source().read().await
    }

    /// The policy the writer reads before issuing each fresh grant.
    pub fn reservation_limits_source(&self) -> ReservationLimitsSource {
        ReservationLimitsSource {
            policy: self.options.reservation_policy.clone(),
            cell: self.db_log.seat().map(|_| rtdb_store::register::Cell::new(self.options.place.cell.as_str())),
            db: rtdb_store::register::Db(self.options.database),
        }
    }

    pub(super) fn check_local_turn(&self, request: &rtdb_tx::transact::GuardedWrite, now: Timestamp) -> Result<Option<Check>> {
        let Some((turn, (principal, _))) = submitted_turn(request.turn(), request.adapter_submit()) else { return Ok(None); };
        if self.turns_disabled() {
            self.require_current_turn(turn)?;
            return Ok(None);
        }
        let head = self.applied_head()?;
        let basis = head.cut().basis;
        let incarnation = head.incarnation();
        let mut book = rtdb_tx::reservation::reopen_local_book(head.meta.reservation_register(), now, incarnation)?;
        if let Some(succession) = turn.attempt.as_ref().and_then(|ticket| succession(&head.meta, ticket.database())) {
            book.succeed(succession);
        }
        let own = book.admit(basis.database_id(), *principal, turn.attempt.as_ref(), now)
            .map_err(|refusal| rtdb_tx_contract::reservation::reservation_order_refusal(rtdb_tx_contract::reservation::reservation_refused(refusal)))?;
        Ok(Some(book.check(own)))
    }

    /// Checks a fresh keyed order after receipt comparison. Restore and succession leave the key's prior use unknown.
    pub(super) fn require_keyed_turn(&self, turn: &Turn) -> Result<()> {
        self.require_current_turn(turn).map_err(rtdb_tx_contract::reservation::reservation_order_refusal)
    }

    /// Refuses a ticket of `turn` that belongs to no turn of this database's incarnation before it can enter the book
    /// (SHARD-v2 R60 §3, "Reservation book"), at every number of shards:
    /// - Single-log issuance reserves a sequence above the current head, so a restore's marker separates every earlier ticket from
    ///   every ticket issued in the restored incarnation, settled tickets included.
    /// - A ticket of the database this one succeeded (a fork child or a home-loss successor) names the succession.
    ///
    /// Each is refused [`rtdb_tx_contract::errors::RESERVATION_RESTORED`] naming the restore's marker, or
    /// [`rtdb_tx_contract::errors::RESERVATION_SUCCEEDED`] naming this database and the cut.
    pub(crate) fn require_current_turn(&self, turn: &Turn) -> Result<()> {
        let ticket = match ticket_check(turn.attempt.as_ref(), self.turns_disabled()) {
            TicketCheck::Absent => return Ok(()),
            TicketCheck::Disabled => return Err(rtdb_tx_contract::reservation::reservation_refused(Refusal::Disabled)),
            TicketCheck::Judge(ticket) => ticket,
        };
        let head = self.applied_head()?;
        unfenced(ticket_status(ticket_history(&head, ticket.database()), ticket.sequence()), head.cut().basis.database_id())
    }

    /// Arm new turns from the ceiling. Only a confirmed floor may end existing turns.
    async fn refresh_turn_time(&self) -> Result<Timestamp> {
        let sample = self.keeper_time().await?;
        self.reservation_floor.fetch_max(sample.lower().bound_us(), std::sync::atomic::Ordering::Relaxed);
        Ok(sample.upper())
    }

    pub(super) async fn ask_for_turn_time(&self) {
        let stored = self.applied_head().is_ok_and(|head| stores_turn(head.meta.reservation_register().reservations().next()));
        if asks_keepers(stored, self.db_log.seat().is_some()) && let Err(error) = self.refresh_turn_time().await {
            tracing::debug!(database = %self.options.database, code = error.code.name, "No keeper time to end turns by");
        }
    }

    pub(super) fn reservation_now(&self) -> Timestamp {
        Timestamp(self.reservation_floor.load(std::sync::atomic::Ordering::Relaxed))
    }
}

/// What a fresh redemption is granted under. The deciding conflict, the cut that it is redeemed at, the clock and the policy.
struct Redemption {
    deciding: ConflictId,
    basis: rtdb_storage_encoding::coord::Cut,
    incarnation: u64,
    started: Timestamp,
    now: Timestamp,
    deadline: Timestamp,
    limits: rtdb_tx_contract::reservation::Limits,
}

impl Redemption {
    /// Reserves the turn of `conflict` above `head`, and gives the record that redeems it. `judged` holds every recorded lapse.
    fn reserve(&self, head: &HeadState, judged: &DbHead, conflict: AfterConflict) -> Result<(Grant, ReservationRecord)> {
        let Self { deciding, basis, incarnation, started, now, deadline, limits } = *self;
        // From here on no clock ends a turn: every one without a recorded end is charged.
        let mut book = rtdb_tx::reservation::reopen_local_book(judged.reservation_register(), now, incarnation)?;
        book.resume_above(head.ordering_position());
        // An erase ordered after the decision can cover a key this footprint names, and an acknowledged erase waits only for
        // the turns from before it. So this turn holds whole tables and names no key (spec/erasure.allium
        // `PurgeWaitsForTurns`). Its holder loses nothing; the other writers of those tables wait until it ends or lapses.
        let conflict = if head.reflects_erase_above(deciding.predecessor) { rtdb_tx::reservation::widen(conflict) } else { conflict };
        let footprint = rtdb_tx_contract::reservation::Footprint::encode_all(conflict.footprint().map_err(rtdb_tx_contract::reservation::reservation_refused)?)
            .map_err(rtdb_tx_contract::reservation::reservation_refused)?;
        let principal = conflict.principal();
        let grant = book.reserve(basis.database_id(), incarnation, conflict, started.max(now), deadline, limits)
            .map_err(rtdb_tx_contract::reservation::reservation_refused)?;
        let event = ReservationEvent::Redeemed {
            principal, lapse: grant.lapse.0, footprint, predecessor: deciding.predecessor,
            attempt: deciding.attempt, lease_micros: grant.lease_micros,
        };
        let sequence = grant.ticket.sequence();
        Ok((grant, ReservationRecord { sequence, event }))
    }
}

/// The grant that the deciding conflict was redeemed for already. Refuses one that was redeemed for another caller.
fn replayed_grant(head: &HeadState, conflict: &AfterConflict, deciding: ConflictId) -> Result<Option<Grant>> {
    use rtdb_fold_persisted::history::RedemptionState;

    match head.meta.reservation_register().redemption_state(deciding, conflict.principal()) {
        RedemptionState::Replay(receipt) => Ok(Some(receipt.grant(head.cut().basis.database_id()))),
        RedemptionState::Refused => Err(rtdb_value::error::Anomaly::from_code(
            rtdb_tx::errors::RESERVATION_REDEEMED, "The deciding conflict was redeemed already for another caller")),
        RedemptionState::Fresh => Ok(None),
    }
}

/// The refusal of a conflict that another incarnation decided. It names the restore that ended that incarnation, where one did.
fn past_incarnation(head: &HeadState, conflict: &AfterConflict, deciding: ConflictId) -> rtdb_value::error::Anomaly {
    match head.meta.restore_coverage(head.ordering_position()) {
        RestoreCoverage::Last(mark) if ended_by_restore(conflict.incarnation(), head.meta.incarnation_at(deciding.predecessor), head.incarnation()) =>
            rtdb_tx_contract::reservation::reservation_restored(head.cut().basis.database_id(), mark.at, mark.position, Some(mark.cap.0)),
        _ => rtdb_tx_contract::reservation::reservation_refused(Refusal::InvalidTicket),
    }
}

/// What the history of this database says of a ticket that `database` issued.
fn ticket_history(head: &HeadState, database: [u8; 16]) -> TicketHistory<Succession, RestoreMark> {
    if database != head.cut().basis.database_id() { return TicketHistory::Foreign(succession(&head.meta, database)); }
    TicketHistory::Local(match head.meta.restore_coverage(head.ordering_position()) {
        RestoreCoverage::Last(mark) => Some((mark.at, mark)),
        RestoreCoverage::None => None,
    })
}

/// Refuses a ticket that a restore or a succession fenced.
fn unfenced(status: TicketStatus<Succession, RestoreMark>, database: [u8; 16]) -> Result<()> {
    match status {
        TicketStatus::Unfenced => Ok(()),
        TicketStatus::Succeeded(succession) => Err(rtdb_tx_contract::reservation::reservation_succeeded(succession)),
        TicketStatus::Restored(mark) =>
            Err(rtdb_tx_contract::reservation::reservation_restored(database, mark.at, mark.position, Some(mark.cap.0))),
    }
}

/// What a ticket or deciding conflict of `other` is refused with: this database goes on with the history of `other`, a fork parent
/// or a lost database, up to the cut named.
fn succession(meta: &DbHead, other: [u8; 16]) -> Option<Succession> {
    let cut = meta.shared_ancestor_through(other)?;
    Some(Succession { predecessor: other, successor: meta.head().basis.database_id(), cut, cut_time: None })
}

fn lapsed(sequence: u64) -> rtdb_format_keys::log_record::ContinuingRecord {
    use rtdb_format_keys::log_record::{ContinuingRecord as Record, reservation::{ReservationEvent, ReservationRecord}};

    Record::Reservation(ReservationRecord { sequence, event: ReservationEvent::Lapsed })
}

#[cfg(test)]
mod tests {
    use super::{TicketHistory, TicketStatus, ticket_status};

    #[test]
    fn a_local_fence_includes_its_marker_and_returns_its_evidence() {
        let history = || TicketHistory::<u64, _>::Local(Some((7, (19, 23))));
        assert!(matches!(ticket_status(history(), 7), TicketStatus::Restored((19, 23))));
        assert!(matches!(ticket_status(history(), 8), TicketStatus::Unfenced));
    }

    #[test]
    fn succession_is_independent_of_the_ticket_sequence() {
        let history = || TicketHistory::<_, u64>::Foreign(Some(7));
        assert!(matches!(ticket_status(history(), 1), TicketStatus::Succeeded(7)));
        assert!(matches!(ticket_status(history(), u64::MAX), TicketStatus::Succeeded(7)));
    }
}
