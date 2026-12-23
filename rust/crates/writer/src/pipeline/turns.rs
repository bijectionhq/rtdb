
//!
//! Hosted Submit redeems a deciding guard conflict at the writer.
//! The durable grant supplies the ticket that travels with the next ordered Submit.
//! The ordering authority judges on its own clock, floored at its keeper witness.
//! The caller's deadline can only shorten the attempt lease.
//! The in-process authority supplies a book for local callers.

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use rtdb_fold_persisted::history::RestoreCoverage;
use rtdb_typed::reservation::{AfterConflict, Book, Check, Grant, Limits, Refusal, Succession, Ticket, Turn};
use rtdb_value::{error::Result, hash::Digest, timestamp::Timestamp};

/// The instant a turn is judged at: the effects port's time, floored at the keepers' witnessed lower bound.
pub type TurnClock = Arc<dyn Fn() -> Timestamp + Send + Sync>;

/// Tenure-bound access to the writer's reservation book.
#[async_trait]
pub trait TurnAuthority: Send + Sync {
    /// Reserves the next attempt of the caller whose last attempt conflicted (`conflict`):
    /// its footprint holds a turn in the database's one sequence, lapsing at the earlier of `deadline` and the attempt lease.
    /// `deadline` only shortens the turn; the instant the book judges is the authority's own.
    async fn reserve(&self, conflict: AfterConflict, deadline: Timestamp) -> Result<Grant>;

    /// What the book answers one decision of `principal` that carries `turn` (`CheckTurn`): the attempt it holds, admitted (a
    /// lapsed one is refused `Expired`, a ticket the book holds no live turn for `InvalidTicket`), and every earlier live turn
    /// with their footprints.
    fn check_turn(&self, principal: Digest, turn: &Turn) -> Result<Check>;

    /// Ends the turn `ticket` names once its attempt settled (`EndTurn`). A turn the book does not hold changes nothing.
    fn end_turn(&self, ticket: &Ticket);

    /// Sets how many turns may be live and how long an attempt's lease is. Until set, a reservation is refused `Disabled`.
    fn set_limits(&self, limits: Limits);
}

/// The deployment's live reservation policy for one database (SHARD-v2 R40): the holder and tier stocks and the attempt lease,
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
    pub fn fixed(limits: Option<rtdb_typed::reservation::ChargingLimits>) -> Self {
        Self { policy: crate::ReservationPolicy::Fixed(limits), cell: None, db: rtdb_store::register::Db(uuid::Uuid::nil()) }
    }

    pub fn is_shared(&self) -> bool {
        matches!(self.policy, crate::ReservationPolicy::Fixed(None))
    }

    /// The database's mounted ordering policy.
    pub async fn read(&self) -> Result<Option<rtdb_typed::reservation::ChargingLimits>> {
        match &self.policy {
            crate::ReservationPolicy::Fixed(limits) => Ok(*limits),
            crate::ReservationPolicy::Controlled(reader) => {
                let cell = self.cell.as_ref().ok_or_else(rtdb_log::no_writer)?;
                reader.read(cell, self.db).await
            }
        }
    }
}

/// The in-process authority and configured limits of the single-log writer.
#[derive(Default)]
pub(crate) struct LocalTurns {
    state: Mutex<LocalBook>,
}

#[derive(Default)]
struct LocalBook {
    book: Book,
    limits: Option<Limits>,
}

impl LocalTurns {
    pub(super) fn with_limits(limits: Option<Limits>) -> Self {
        Self { state: Mutex::new(LocalBook { limits, ..LocalBook::default() }) }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, LocalBook> { self.state.lock().unwrap_or_else(|error| error.into_inner()) }

    /// Marks this writer's database as the successor of `succession` (SHARD-v2 R60 §3): from now on a ticket or deciding conflict
    /// of the predecessor is refused `rtdb/reservation-succeeded`, naming this database and the cut. The opener of a fork child or
    /// a home-loss successor sets it.
    pub(crate) fn succeed(&self, succession: Succession) { self.lock().book.succeed(succession); }

    /// The succession this writer's database holds, if any.
    fn succession(&self) -> Option<Succession> { self.lock().book.succession() }

    /// The authority over this book for the database `database` at `incarnation`, judging on `clock`.
    pub(crate) fn authority(self: &Arc<Self>, database: [u8; 16], incarnation: u64, clock: TurnClock) -> Arc<dyn TurnAuthority> {
        Arc::new(LocalAuthority { turns: Arc::clone(self), database, incarnation, clock })
    }
}

/// The book of one writer as a [`TurnAuthority`] (N = 1).
struct LocalAuthority {
    turns: Arc<LocalTurns>,
    database: [u8; 16],
    incarnation: u64,
    clock: TurnClock,
}

#[async_trait]
impl TurnAuthority for LocalAuthority {
    async fn reserve(&self, conflict: AfterConflict, deadline: Timestamp) -> Result<Grant> {
        let now = (self.clock)();
        let mut state = self.turns.lock();
        let Some(limits) = state.limits else { return Err(rtdb_tx::transact::reservation_refused(Refusal::Disabled)) };
        state.book.lapse(now);
        state.book.reserve(self.database, self.incarnation, conflict, now, deadline, limits)
            .map_err(rtdb_tx::transact::reservation_refused)
    }

    fn check_turn(&self, principal: Digest, turn: &Turn) -> Result<Check> {
        let now = (self.clock)();
        let mut state = self.turns.lock();
        state.book.lapse(now);
        let own = state.book.admit(self.database, principal, turn.attempt.as_ref(), now).map_err(rtdb_tx::transact::reservation_refused)?;
        Ok(state.book.check(own))
    }

    fn end_turn(&self, ticket: &Ticket) {
        if ticket.database() == self.database {
            self.turns.lock().book.finish(Some(ticket.sequence()));
        }
    }

    fn set_limits(&self, limits: Limits) { self.turns.lock().limits = Some(limits); }
}

impl super::WriterCore {
    pub(super) fn require_dedicated_turn(&self) -> Result<()> {
        if matches!(self.options.reservation_policy, crate::ReservationPolicy::Fixed(Some(_))) {
            return Ok(());
        }
        Err(rtdb_tx::transact::reservation_refused(Refusal::Disabled))
    }

    /// Judges one hosted conflict at the current, durable single-log authority.
    pub(super) async fn redeem_local_conflict(
        &mut self, epoch: u64, conflict: AfterConflict, deadline: Timestamp,
    ) -> Result<Grant> {
        use rtdb_format::log_record::{ContinuingRecord as Record, reservation::{ReservationEvent, ReservationRecord}};
        use rtdb_typed::reservation::{Footprint, LiveCharge};
        use rtdb_fold_persisted::history::RedemptionState;
        use rtdb_value::error::Anomaly;

        self.refresh_for_write().await?;
        self.write_view().require_adapter_epoch(epoch)?;
        self.require_admitted(rtdb_tx::request::RequestKind::Write)?;
        self.require_dedicated_turn()?;
        let deciding = conflict.deciding().ok_or_else(|| rtdb_tx::transact::reservation_refused(Refusal::InvalidTicket))?;
        let head = self.applied_head()?;
        let basis = head.cut().basis;
        let incarnation = head.incarnation();
        if conflict.database() != basis.database_id()
            && let Some(succession) = self.turns.succession().filter(|succession| succession.predecessor == conflict.database())
        {
            return Err(rtdb_tx::transact::reservation_succeeded(succession));
        }
        if conflict.database() != basis.database_id() || deciding.predecessor > head.ordering_position() {
            return Err(rtdb_tx::transact::reservation_refused(Refusal::InvalidTicket));
        }
        // SHARD-v2 R60 §3: a conflict of an incarnation a restore ended is refused naming the restore's marker, before any
        // receipt is replayed; one of no incarnation this head knows is refused as before.
        if conflict.incarnation() != incarnation || head.meta.incarnation_at(deciding.predecessor) != incarnation {
            return Err(match head.meta.restore_coverage(head.ordering_position()) {
                RestoreCoverage::Last(mark) if conflict.incarnation() < incarnation || head.meta.incarnation_at(deciding.predecessor) < incarnation =>
                    rtdb_tx::transact::reservation_restored(basis.database_id(), mark.at, mark.position, Some(mark.cap.0)),
                _ => rtdb_tx::transact::reservation_refused(Refusal::InvalidTicket),
            });
        }
        if deciding.predecessor < head.meta.floor_version().0 {
            return Err(rtdb_tx::transact::reservation_refused(Refusal::InvalidTicket));
        }
        let reservations = head.meta.reservation_register();
        match reservations.redemption_state(deciding, conflict.principal()) {
            RedemptionState::Replay(receipt) => return Ok(receipt.grant(basis.database_id())),
            RedemptionState::Refused => return Err(Anomaly::from_code(rtdb_tx::errors::RESERVATION_REDEEMED, "The deciding conflict was redeemed already for another caller")),
            RedemptionState::Fresh => {}
        }

        let limits = self.reservation_limits().await?.ok_or_else(|| rtdb_tx::transact::reservation_refused(Refusal::Disabled))?;
        let now = self.reservation_now();
        let mut book = reservations.reopen_local_book(now, incarnation)?;
        book.resume_above(head.ordering_position());
        // An erase ordered after the decision can cover a key this footprint names, and an acknowledged erase waits only for
        // the turns from before it. So this turn holds whole tables and names no key (spec/erasure.allium
        // `PurgeWaitsForTurns`). Its holder loses nothing; the other writers of those tables wait until it ends or lapses.
        let conflict = if head.reflects_erase_above(deciding.predecessor) { conflict.widened() } else { conflict };
        let footprint = Footprint::encode_all(conflict.footprint().map_err(rtdb_tx::transact::reservation_refused)?)
            .map_err(rtdb_tx::transact::reservation_refused)?;
        let principal = conflict.principal();
        let grant = book.reserve(basis.database_id(), incarnation, conflict, now, deadline, limits.turn_limits())
            .map_err(rtdb_tx::transact::reservation_refused)?;
        limits.require_stock(LiveCharge { lease_micros: grant.lease_micros }, reservations.reservation_charges(now, incarnation))
            .map_err(rtdb_tx::transact::reservation_refused)?;

        // The grant and the lapses share one group. A lapse it has no room for is recorded before the next root.
        let room = self.write_view().burst_capacity().saturating_sub(1);
        let mut records: Vec<_> = reservations.lapsed_turns(now, incarnation).take(room).map(lapsed).collect();
        records.push(Record::Reservation(ReservationRecord {
            sequence: grant.ticket.sequence(),
            event: ReservationEvent::Redeemed {
                principal, lapse: grant.lapse.0, footprint, predecessor: deciding.predecessor,
                attempt: deciding.attempt, lease_micros: grant.lease_micros,
            },
        }));
        // A record that the fold refuses stops every replay, so a book too full for a root refuses the grant here.
        let mut judged = head.meta.as_ref().clone();
        for record in &records {
            if let Record::Reservation(record) = record { judged = judged.fold_reservation(record)?; }
        }
        let writer = self.authority()?;
        self.writes().append_group(writer, records).await?;
        Ok(grant)
    }

    /// Whether the applied head still stores a turn that ended.
    pub(super) fn holds_lapsed_turn(&self) -> Result<bool> {
        let head = self.applied_head()?;
        Ok(head.meta.reservation_register().lapsed_turns(self.reservation_now(), head.incarnation()).next().is_some())
    }

    /// Whether the newest root still stores a turn that ended, also where its lapse was recorded and no root followed.
    pub(super) fn root_holds_lapsed_turn(&self) -> Result<bool> {
        let codec = self.options.head_extension;
        let Some(root) = self.require_prefix()?.delta_base() else { return Ok(false) };
        let Some(image) = root.head_image_with(codec, &codec.inventory()?)? else { return Ok(false) };
        let incarnation = self.applied_head()?.incarnation();
        Ok(image.reservation_register().lapsed_turns(self.reservation_now(), incarnation).next().is_some())
    }

    /// Records the end of every stored turn that lapsed, so that the root cut next holds no footprint of one. A footprint names
    /// keys, and an erase does not edit it: the turn has to leave (spec/erasure.allium `PurgeWaitsForTurns`). A writer that
    /// [leaves lapses](super::WriterCore::leaves_lapses) reports them instead.
    pub(super) async fn record_lapsed_turns(&mut self, writer: super::AppendAuthority) -> Result<()> {
        let head = self.applied_head()?;
        let turns: Vec<_> = head.meta.reservation_register().lapsed_turns(self.reservation_now(), head.incarnation()).collect();
        if !turns.is_empty() && self.leaves_lapses() {
            self.report_lapse_left();
            return Ok(());
        }
        let group = self.write_view().burst_capacity().max(1);
        for turns in turns.chunks(group) {
            self.writes().append_group(writer, turns.iter().copied().map(lapsed).collect()).await?;
        }
        Ok(())
    }

    async fn reservation_limits(&self) -> Result<Option<rtdb_typed::reservation::ChargingLimits>> {
        self.reservation_limits_source().read().await
    }

    /// The policy the writer reads before issuing each fresh grant.
    pub fn reservation_limits_source(&self) -> ReservationLimitsSource {
        ReservationLimitsSource {
            policy: self.options.reservation_policy.clone(),
            cell: self.db_log.seat().map(|seat| rtdb_store::register::Cell::new(seat.log.db.cell.as_str())),
            db: rtdb_store::register::Db(self.options.database),
        }
    }

    pub(super) fn check_local_turn(&self, request: &rtdb_tx::transact::GuardedWrite, now: Timestamp) -> Result<Option<Check>> {
        let (Some(turn), Some((principal, _))) = (request.turn(), request.adapter_submit()) else { return Ok(None); };
        if matches!(self.options.reservation_policy, crate::ReservationPolicy::Fixed(None)) {
            self.require_current_turn(turn)?;
            return Ok(None);
        }
        let head = self.applied_head()?;
        let basis = head.cut().basis;
        let incarnation = head.incarnation();
        let mut book = head.meta.reservation_register().reopen_local_book(now, incarnation)?;
        if let Some(succession) = self.turns.succession() {
            book.succeed(succession);
        }
        let own = book.admit(basis.database_id(), *principal, turn.attempt.as_ref(), now)
            .map_err(|refusal| rtdb_tx::transact::reservation_order_refusal(rtdb_tx::transact::reservation_refused(refusal)))?;
        Ok(Some(book.check(own)))
    }

    /// Checks a fresh keyed order after receipt comparison. Restore and succession leave the key's prior use unknown.
    pub(super) fn require_keyed_turn(&self, turn: &Turn) -> Result<()> {
        self.require_current_turn(turn).map_err(rtdb_tx::transact::reservation_order_refusal)
    }

    /// Refuses a ticket of `turn` that belongs to no turn of this database's incarnation before it can enter the book
    /// (SHARD-v2 R60 §3, "Reservation book"), at every number of shards:
    /// - Single-log issuance reserves a sequence above the current head, so a restore's marker separates every earlier ticket from
    ///   every ticket issued in the restored incarnation, settled tickets included.
    /// - A ticket of the database this one succeeded (a fork child or a home-loss successor) names the succession.
    ///
    /// Each is refused [`rtdb_tx::errors::RESERVATION_RESTORED`] naming the restore's marker, or
    /// [`rtdb_tx::errors::RESERVATION_SUCCEEDED`] naming this database and the cut.
    pub(crate) fn require_current_turn(&self, turn: &Turn) -> Result<()> {
        let Some(ticket) = turn.attempt.as_ref() else { return Ok(()); };
        if matches!(self.options.reservation_policy, crate::ReservationPolicy::Fixed(None)) {
            return Err(rtdb_tx::transact::reservation_refused(Refusal::Disabled));
        }
        let head = self.applied_head()?;
        let basis = head.cut().basis;
        if ticket.database() != basis.database_id() {
            return match self.turns.succession() {
                Some(succession) if succession.predecessor == ticket.database() => Err(rtdb_tx::transact::reservation_succeeded(succession)),
                _ => Ok(()),
            };
        }
        if let RestoreCoverage::Last(mark) = head.meta.restore_coverage(head.ordering_position()) && ticket.sequence() <= mark.at {
            return Err(rtdb_tx::transact::reservation_restored(basis.database_id(), mark.at, mark.position, Some(mark.cap.0)));
        }
        Ok(())
    }

    /// Marks this writer's database as the successor of `succession`, a fork child or a home-loss successor (SHARD-v2 R60 §3):
    /// from now on its book and [`Self::require_current_turn`] refuse a ticket or deciding conflict of the predecessor
    /// `rtdb/reservation-succeeded`, naming this database and the cut. Not persisted: the opener of the successor sets it each time
    /// it opens the writer.
    pub fn succeed_reservations(&self, succession: Succession) { self.turns.succeed(succession); }

    pub(super) fn reservation_now(&self) -> Timestamp {
        let lower = self.db_log.seat()
            .and_then(|seat| seat.witnessed.latest_safe_lower())
            .map_or(Timestamp::MIN, |witness| Timestamp(witness.as_micros()));
        Timestamp(self.options.wall.now().as_micros()).max(lower)
    }

    /// The writer's book judges on its wall clock after applying the latest witnessed keeper lower bound.
    pub fn local_turns(&self) -> Result<Arc<dyn TurnAuthority>> {
        let head = self.applied_head()?;
        let cut = head.cut();
        let incarnation = head.incarnation();
        let wall = Arc::clone(&self.options.wall);
        let witnessed = self.db_log.seat().map(|seat| Arc::clone(&seat.witnessed));
        let clock: TurnClock = Arc::new(move || {
            let lower = witnessed.as_ref()
                .and_then(|witnessed| witnessed.latest_safe_lower())
                .map_or(Timestamp::MIN, |witness| Timestamp(witness.as_micros()));
            Timestamp(wall.now().as_micros()).max(lower)
        });
        Ok(self.turns.authority(cut.basis.database_id(), incarnation, clock))
    }
}

fn lapsed(sequence: u64) -> rtdb_format::log_record::ContinuingRecord {
    use rtdb_format::log_record::{ContinuingRecord as Record, reservation::{ReservationEvent, ReservationRecord}};

    Record::Reservation(ReservationRecord { sequence, event: ReservationEvent::Lapsed })
}

#[cfg(test)]
mod tests {
    use std::num::{NonZeroU32, NonZeroU64};

    use rtdb_typed::{
        filter::{Predicate, ValidSelect},
        model::TableName,
        reservation::Footprint,
    };

    use super::*;


    const DATABASE: [u8; 16] = [1; 16];

    fn authority(now: i64) -> (Arc<LocalTurns>, Arc<std::sync::atomic::AtomicI64>, Arc<dyn TurnAuthority>) {
        let turns = Arc::new(LocalTurns::default());
        let clock = Arc::new(std::sync::atomic::AtomicI64::new(now));
        let read = Arc::clone(&clock);
        let authority = turns.authority(DATABASE, 0, Arc::new(move || Timestamp(read.load(std::sync::atomic::Ordering::SeqCst))));
        (turns, clock, authority)
    }

    fn conflict(principal: u8) -> AfterConflict {
        let predicate = Predicate {
            table: TableName::new("app", "items").unwrap(), places: [b"a".to_vec()].into(), families: Default::default(),
            valid: ValidSelect::All, filter: None,
        };
        AfterConflict::new(DATABASE, [principal; 32], 0, Ok(vec![Footprint::Predicate(predicate)]))
    }

    fn limits() -> Limits { Limits { outstanding: NonZeroU32::new(4).unwrap(), attempt_lease_micros: NonZeroU64::new(1_000).unwrap() } }

    /// SHARD-v2 R40 at N = 1: the same authority answers reserve, check and end as home's book does. A reservation is refused
    /// until limits are set, a requester's deadline only shortens its turn, the book judges its own clock (a lapsed attempt
    /// ends `Expired`), and an ended turn is refused as unknown. Unrun.
    #[tokio::test]
    async fn a_database_of_one_shard_reserves_checks_and_ends_a_turn_through_the_same_authority() {
        let (_, clock, authority) = authority(10);
        let refused = authority.reserve(conflict(1), Timestamp(500)).await.unwrap_err();
        assert_eq!(refused.code, rtdb_tx::errors::RESERVATION_DISABLED, "no limits, no reservation");
        authority.set_limits(limits());

        let first = authority.reserve(conflict(1), Timestamp(5_000)).await.unwrap();
        assert_eq!(first.lapse, Timestamp(1_010), "the attempt lease bounds a turn a far deadline asks for");
        let second = authority.reserve(conflict(2), Timestamp(100)).await.unwrap();
        assert_eq!(second.lapse, Timestamp(100), "the requester's deadline shortens its own turn");
        assert!(first.ticket.sequence() < second.ticket.sequence());

        let turn = Turn { attempt: Some(second.ticket.clone()) };
        let check = authority.check_turn([2; 32], &turn).unwrap();
        assert_eq!(check.turn, Some(second.ticket.sequence()));
        assert_eq!(check.rivals.iter().map(|rival| rival.sequence).collect::<Vec<_>>(), vec![first.ticket.sequence()],
            "the later attempt yields to the earlier live turn of the class it names");
        assert!(authority.check_turn([1; 32], &turn).is_err(), "another principal's ticket is refused");

        authority.end_turn(&first.ticket);
        assert!(authority.check_turn([2; 32], &turn).unwrap().rivals.is_empty(), "an ended turn yields to no one");
        assert!(authority.check_turn([1; 32], &Turn { attempt: Some(first.ticket.clone()) }).is_err(),
            "an ended turn is unknown");

        clock.store(200, std::sync::atomic::Ordering::SeqCst);
        let lapsed = authority.check_turn([2; 32], &turn).unwrap_err();
        assert_eq!(lapsed.code, rtdb_tx::errors::RESERVATION_EXPIRED, "the authority's own clock lapses the turn, not a request's");
    }
}
