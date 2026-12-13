//! Home's reservation book (SHARD-v2 R40, Bijection K1 points 3 to 7): the one FIFO order of a placed database's
//! reservations, under home's authority, across every owner.
//!
//! **One sequence.** A reservation is a turn in the database's one sequence, whichever owner decides the attempt that holds it
//! or the submissions that yield to it: the owners of a reservation's footprint are bound to the order home issued, never to
//! an order of their own. Home holds the [`Book`]; an owner asks it once per decision that carries a turn
//! ([`Home::order_turn`]): the attempt's ticket is admitted (a lapsed one ends `Expired`, with no effect) and the decision's
//! candidate changes are judged against every earlier live turn the submission yields to. One that would change such a
//! turn's footprint is deferred before it holds any effect: its decision is withdrawn and its versions released.
//!
//! **Durable book.** The book is home's record, not its memory (K1 point 3: a dominating writer waits at most the queued
//! reservations times the attempt lease, and a failover must not requeue a holder). A turn is a [`ReservationRecord`]
//! of home's own stream: `Reserved` before its ticket is answered, `Ended` when its attempt settles and `Lapsed` when it lapses.
//! Home appends each only on conflict, in its own batch as it appends a Mark, so the cost is proportional to contention, and every
//! replay of home's log folds them into the reservation register ([`ReservationRegister::reservations`]), which a root checkpoint carries.
//! A home that takes over rebuilds the book from the reservation register ([`Reservations::resumed`]): the same turns in the same order, so a
//! ticket the old home issued is honoured and no holder requeues behind a turn issued after its own. Each turn is still bounded by
//! its lease: the turns an `Ended` or a `Lapsed` could not reach, because home stopped first, lapse on replay at their own instant.
//!
//! **Time.** A turn lapses at the instant its record names, judged on the time the effects port gives: the caller's own clock, never
//! below the newest keeper-witnessed lower bound of home's log ([`Home::judged`]). No wall clock is read here, so a replay judges a
//! lapse as the home that wrote it did.
//!
//! **Durable sequence (V9′).** No sequence above the lease's reservation bound is issued, and the bound is durable in a Mark
//! before any sequence above it ([`Home::reserve`] waits for the renewal as a grant waits on its version lease). A home that
//! takes over resumes the sequence above the newest durable bound its log holds and above every turn it restores, so no ticket
//! ever names two reservations.
//!
//! **Redemption (single use).** A hosted caller's guard conflict is redeemed for its turn once ([`Home::redeem_conflict`]): the
//! turn and the consumption of the conflict's identity are one [`ReservationEvent::Redeemed`] of home's log, so across concurrent
//! requests exactly one wins (the identity is claimed under home's lock before anything is recorded) and across a failover the
//! placement map replays the consumption: the same attempt of the same caller gets the original grant again (a lost reply, even once
//! the turn settled or lapsed), and any other caller is refused against ([`rtdb_tx::errors::RESERVATION_REDEEMED`]).
//! Locally, over the remote `Reserve` verb (which carries the identity) and through the writer's turn authority it is one path.
//!
//! **Stock (SHARD-v2 R40).** Home charges every grant it records against both absolute stocks of the deployment's live policy, as
//! the single-log writer does: the holder-label stock of the authenticated principal and its opaque class, and the database's tier
//! stock, each in live turns and in the sum of their admitted lease durations. The policy is read before home's lock
//! ([`ReservationLimitsSource`]); the replay lookup, the turn limits and both stock checks run under the lock against the book
//! home holds live, records in flight included, so two concurrent grants never spend the same stock. A turn keeps the lease it was
//! charged at its grant until it settles or lapses, across a failover too (the `Redeemed` record carries it). A replay is answered
//! before the policy is consulted and spends nothing.
//!
//! **Settlement and lapse.** An attempt's turn ends when its decision settles ([`Home::finish_turn`]) or when it lapses; either
//! bumps [`Home::turns_changed`], which a deferred submission's waiter watches. A turn lives at home, not at an owner, so a
//! handoff of the places of its footprint, or a reseat of the deciding owner, neither duplicates nor drops it. A retry of a
//! settled attempt replays its receipt without asking the book: only a decision that appends is ordered.
//!
//! At N = 1 no home runs, and the embedded owner's own book orders its submissions (`MemoryDatabase::submit_ordered`).

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use rtdb_fold_persisted::history::{LiveReservation, RedemptionState, ReservationRegister};
use rtdb_format::log_record::reservation::{ReservationEvent, ReservationRecord};
use rtdb_shard_proof::record::PlacedRecord as Record;
use rtdb_index::section::IndexDelta;
use rtdb_typed::{
    model::TableName,
    reservation::{
        AfterConflict, Book, Check, ConflictId, Footprint, Grant, LiveCharge, Refusal, Reservation, RestoreFence, Succession,
        Ticket, Turn,
    },
    submit::TableChanges,
};
use rtdb_value::{coord::Version, error::{Anomaly, Result}, hash::Digest, timestamp::Timestamp};
use rtdb_writer::turns::ReservationLimitsSource;
use tokio::sync::watch;

use super::{Bound, Home, HomeState};

/// The answer to one owner's ask of the book ([`Home::order_turn`]).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TurnOrder {
    /// The sequence of the attempt's own turn, admitted; `None` for a submission that holds no attempt.
    pub turn: Option<u64>,
    /// Where the decision yields to an earlier live turn whose footprint it would change: the instant that turn lapses (or the
    /// attempt's own lapse, if earlier). The decision holds no effect and is ordered again then, or once the turn settles.
    pub defer: Option<Timestamp>,
}

/// Home's book and the bound below which it issues sequences, under home's lock.
pub(super) struct Reservations {
    book: Book,
    /// Where the deployment's live stock policy is read before each grant; `None` takes no reservation (`Disabled`).
    policy: Option<ReservationLimitsSource>,
    /// The lease each live turn was charged at its grant, by sequence: what it holds of both stocks until it settles or lapses. A
    /// turn restored from a record that carries no charge (`Reserved`) holds what remains of its lease.
    leases: BTreeMap<u64, u64>,
    /// The deciding conflicts whose redemption is being recorded, or whose record may have landed unanswered: consumed in
    /// memory before home's log holds them, so a concurrent redemption of the same conflict is refused and cannot race the
    /// record into a second turn ([`Home::redeem_conflict`]). Once a redemption is durable the reservation register holds it.
    redeeming: BTreeSet<ConflictId>,
    /// Bumped whenever a turn ends: settled, or lapsed.
    changed: watch::Sender<u64>,
}

impl Default for Reservations {
    fn default() -> Self {
        Self { book: Book::default(), policy: None, leases: BTreeMap::new(), redeeming: BTreeSet::new(), changed: watch::channel(0).0 }
    }
}

impl Reservations {
    /// The book of a home resumed over a log whose reservation journal is `register`: it holds every turn the register holds live,
    /// in sequence order, and issues no sequence at or below the newest durable lease bound or any turn it restored (V9′). A turn
    /// whose footprint does not decode is dropped, and its ticket is refused `InvalidTicket` as any unknown one is.
    pub(super) fn resumed(register: &ReservationRegister, issued_floor: u64) -> Self {
        let mut reservations = Self { book: register.reservation_book(issued_floor), ..Self::default() };
        for (sequence, turn) in register.reservations() {
            match restored(turn) {
                Ok(restored) => {
                    reservations.book.restore(sequence, restored);
                    if let Some(lease) = turn.lease_micros() {
                        reservations.leases.insert(sequence, lease);
                    }
                }
                Err(refusal) => tracing::error!(sequence, ?refusal, "Home's log holds a reservation whose footprint does not decode"),
            }
        }
        reservations
    }

    /// The newest sequence issued.
    pub(super) fn sequence(&self) -> u64 { self.book.sequence() }

    fn ended(&self) { self.changed.send_modify(|count| *count = count.wrapping_add(1)); }

    /// The in-place restore `fence` names, folded into the book at home's `Restored` (SHARD-v2 R60 §3, "Reservation book"): no
    /// fold, the incarnation rule holds. Every live turn lapses with the `Restored` itself (`Lapsed{reason: Restored}`), its
    /// waiters woken; no record is appended for them, because the reservation register lapses them at the same record on every replay
    /// ([`ReservationRegister::reservation_fence`]). Every ticket at or below the fence is refused `rtdb/reservation-restored` from now
    /// on, and the sequence resumes above it.
    pub(super) fn restored(&mut self, fence: RestoreFence) {
        if !self.book.fence(fence).is_empty() {
            self.release();
            self.ended();
        }
    }

    /// Ends the turns that lapsed by `now`, waking their waiters, and answers their sequences: home records each lapse.
    fn lapse(&mut self, now: Timestamp) -> Vec<u64> {
        let lapsed = self.book.lapse(now);
        if !lapsed.is_empty() {
            self.release();
            self.ended();
        }
        lapsed
    }

    /// Releases the charge of every turn the book no longer holds: settled, lapsed or never answered. Exactly once, since a
    /// charge is held only while its turn is.
    fn release(&mut self) {
        let book = &self.book;
        self.leases.retain(|sequence, _| book.get(*sequence).is_some());
    }

    /// What every live turn of the book holds of the stocks at `now`: its charged lease, or what remains of a restored one's.
    fn charges(&self, now: Timestamp) -> Vec<LiveCharge> {
        self.book.live().filter(|(_, turn)| turn.lapse > now).map(|(sequence, turn)| LiveCharge {
            lease_micros: self.leases.get(&sequence).copied().unwrap_or(turn.lapse.0.abs_diff(now.0)),
        }).collect()
    }
}

/// The turn the reservation register holds, as the book holds it.
fn restored(turn: &LiveReservation) -> std::result::Result<Reservation, Refusal> {
    Ok(Reservation {
        principal: turn.principal,
        footprint: Footprint::decode_all(&turn.footprint)?,
        lapse: Timestamp(turn.lapse),
    })
}

/// The incarnation home's book judges a conflict by (SHARD-v2 R60 §3): the newest restore marker home's metadata or its book's
/// restore fence knows. Home folds a `Restored` into its book, not into its metadata's lineage, so the fence is the newer.
fn incarnation(state: &HomeState) -> Version {
    let at = Version(state.meta.incarnation_at(state.meta.head().basis.position()));
    state.reservations.book.restore_fence().map_or(at, |fence| at.max(Version(fence.marker)))
}

/// Whether a deciding conflict of incarnation `conflict` decided at `predecessor` belongs to an incarnation a restore ended
/// (SHARD-v2 R60 §3), and the refusal it gets: `rtdb/reservation-restored` naming the fence's marker where home's book was fenced,
/// otherwise today's `InvalidTicket`. `None` for a conflict of the current incarnation.
fn stale_conflict(state: &HomeState, database: [u8; 16], conflict: Version, predecessor: Version) -> Option<Refusal> {
    let current = incarnation(state);
    let fence = state.reservations.book.restore_fence();
    let ended = conflict < current || fence.is_some_and(|fence| predecessor < Version(fence.marker))
        || state.meta.incarnation_at(predecessor.0) < state.meta.incarnation_at(state.meta.head().basis.position());
    if ended {
        return Some(fence.map_or(Refusal::InvalidTicket, |fence| Refusal::Restored { database, fence }));
    }
    (conflict != current).then_some(Refusal::InvalidTicket)
}

fn lease_stopped() -> Anomaly {
    Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "Home stopped while a reservation waited for its lease")
}

/// What the durable book answers a redemption of `id` by `caller`: the original grant to replay, `None` for a fresh one, or a
/// refusal (another incarnation's conflict, or another caller of a consumed identity).
fn redemption_state(state: &HomeState, id: ConflictId, conflict: Version, caller: Digest) -> Result<Option<Grant>> {
    let cut = state.meta.head();
    // SHARD-v2 R60 §3: the incarnation check stays ahead of `Replay`, so no grant of an ended incarnation is answered.
    if let Some(refusal) = stale_conflict(state, cut.basis.database_id(), conflict, Version(id.predecessor)) {
        return Err(rtdb_tx::transact::reservation_refused(refusal));
    }
    match state.meta.reservation_register().redemption_state(id, caller) {
        RedemptionState::Replay(receipt) => Ok(Some(receipt.grant(cut.basis.database_id()))),
        RedemptionState::Refused => Err(already_redeemed()),
        RedemptionState::Fresh => Ok(None),
    }
}

/// A deciding conflict is single use (SHARD-v2 R40): its second redemption issues no turn.
fn already_redeemed() -> Anomaly {
    Anomaly::from_code(rtdb_tx::errors::RESERVATION_REDEEMED, "The deciding conflict was redeemed already; a ticket is single use")
}

fn unissued() -> Anomaly {
    Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "A reservation home issued names the principal and the footprint it holds")
}

impl Home {
    /// Sets where the database's book reads the deployment's live policy (SHARD-v2 R40): the attempt lease and the holder and tier
    /// stocks every grant is charged against. Until set, a reservation is refused `Disabled`.
    pub fn set_reservation_policy(&self, policy: ReservationLimitsSource) { self.lock().reservations.policy = Some(policy); }

    /// The original grant of a redemption the durable book holds already, read under a short hold of home's lock.
    fn redemption_replay(&self, id: ConflictId, conflict: Version, caller: Digest) -> Result<Option<Grant>> {
        redemption_state(&self.lock(), id, conflict, caller)
    }

    /// The instant a lapse is judged at when the caller's effects port says `now`: never below the newest keeper-witnessed lower
    /// bound of home's log, so a caller whose clock stands still cannot keep a turn alive. Home reads no wall clock.
    fn judged(&self, now: Timestamp) -> Timestamp { now.max(self.log.witnessed_lower()) }

    /// Reserves the next attempt of the caller whose last attempt conflicted (`conflict`)
    /// (K1 point 3): its footprint holds a turn in the database's one sequence, lapsing at the earlier of `deadline` and the
    /// attempt lease. The sequence is issued only under a durable lease bound: past it, the reservation waits for the Mark that
    /// renews it. The turn is durable in home's log before the ticket is answered ([`ReservationRecord`]), so a home that
    /// takes over honours it. The internal entry point of the adapter's reserve verb.
    ///
    /// **Redemption (SHARD-v2 R40).** A conflict that carries its deciding identity ([`AfterConflict::deciding`]) is a hosted
    /// redemption: its turn is recorded as one [`ReservationEvent::Redeemed`], which consumes the identity and grants the turn
    /// in the same record of home's log, so the identity is single use across concurrent requests (the first to take home's lock
    /// wins, every other is refused [`rtdb_tx::errors::RESERVATION_REDEEMED`] while its record is in flight) and across a failover
    /// (the placement map replays the consumption, V9′). Once the record is durable the same attempt of the same caller, whose
    /// reply was lost, gets the original grant again, whether its turn is live, settled or lapsed (a fresh grant is never issued:
    /// the ticket is judged on its own, a settled attempt replays its receipt and a lapsed one ends `Expired`); any other caller is
    /// refused. The single-log writer judges it by the same [`ShardPlacement::redemption_state`]. Home revalidates the retained
    /// conflict (its database, incarnation, one guard footprint) and, after the replay lookup, charges the turn against the live
    /// policy's turn limits and both its stocks before it records anything. A refused or failed redemption that left no record
    /// consumes nothing.
    pub async fn reserve(
        self: &Arc<Self>, conflict: AfterConflict, now: Timestamp, deadline: Timestamp,
    ) -> Result<Grant> {
        let policy = self.lock().reservations.policy.clone()
            .filter(|policy| !policy.is_shared())
            .ok_or_else(|| rtdb_tx::transact::reservation_refused(Refusal::Disabled))?;
        let now = self.judged(now);
        let footprint = match conflict.footprint() {
            // A redemption's record holds the one guard the deciding attempt conflicted on: the placement map refuses any other.
            Ok(held) if conflict.deciding().is_some() && held.len() != 1 =>
                return Err(rtdb_tx::transact::reservation_refused(Refusal::InvalidFootprint)),
            Ok(held) => Some(Footprint::encode_all(held).map_err(rtdb_tx::transact::reservation_refused)?),
            Err(_) => None,
        };
        let redeeming = conflict.deciding();
        let caller = conflict.principal();
        let conflict_incarnation = Version(conflict.incarnation());
        // A replay is answered before the policy is read, under any policy, and spends nothing; the lookup is judged again under
        // the lock that grants, since a record may land meanwhile.
        if let Some(id) = redeeming && let Some(replayed) = self.redemption_replay(id, conflict_incarnation, caller)? {
            return Ok(replayed);
        }
        let limits = policy.read().await?;
        let mut committed = self.globals_committed.subscribe();
        let mut conflict = Some(conflict);
        let (lapsed, granted, principal): (Vec<u64>, std::result::Result<Grant, Refusal>, Option<Digest>) = loop {
            {
                let mut guard = self.lock();
                let state = &mut *guard;
                if let Some(id) = redeeming {
                    // Under home's lock, before any limit or lease: a redemption is judged against the durable book once, in the
                    // order the lock is taken in. The same attempt of the same caller replays its original grant, live, settled or
                    // lapsed (a lost reply); any other caller is refused. Both are the single-log writer's rule.
                    if let Some(replayed) = redemption_state(state, id, conflict_incarnation, caller)? {
                        return Ok(replayed);
                    }
                }
                let Some(limits) = limits else {
                    return Err(rtdb_tx::transact::reservation_refused(Refusal::Disabled));
                };
                let leased = state.own.lease.map_or(0, |lease| lease.reservation);
                if state.reservations.sequence() < leased {
                    let database = state.meta.head().basis.database_id();
                    let incarnation = incarnation(state);
                    if let Some(id) = redeeming {
                        // A record in flight (or landed unanswered) consumed the identity in memory: its replay waits for the record.
                        if !state.reservations.redeeming.insert(id) {
                            return Err(already_redeemed());
                        }
                    }
                    let lapsed = state.reservations.lapse(now);
                    let conflict = conflict.take().expect("taken once, under the lock that issues the sequence");
                    // Both stocks are judged against every turn the book holds, records in flight included, under the lock
                    // that issues the sequence: two concurrent grants never spend the same stock.
                    let live = state.reservations.charges(now);
                    let granted = state.reservations.book
                        .reserve(database, incarnation.0, conflict, now, deadline, limits.turn_limits())
                        .and_then(|grant| {
                            let proposed = LiveCharge { lease_micros: grant.lease_micros };
                            match limits.require_stock(proposed, live) {
                                Ok(()) => Ok(grant),
                                Err(refusal) => {
                                    state.reservations.book.finish(Some(grant.ticket.sequence()));
                                    Err(refusal)
                                }
                            }
                        });
                    if let Ok(grant) = &granted {
                        state.reservations.leases.insert(grant.ticket.sequence(), grant.lease_micros);
                    }
                    let principal = granted.as_ref().ok()
                        .and_then(|grant| state.reservations.book.get(grant.ticket.sequence())).map(|turn| turn.principal);
                    break (lapsed, granted, principal);
                }
                // V9′: the bound is durable in a Mark before any sequence above it is issued.
                self.start_renewal(state);
            }
            if committed.changed().await.is_err() {
                return Err(lease_stopped());
            }
        };
        self.turns_lapsed(lapsed);
        // A redemption refused before its turn was granted recorded nothing: its conflict stays unconsumed.
        let unconsume = |home: &Self| if let Some(id) = redeeming { home.lock().reservations.redeeming.remove(&id); };
        let grant = match granted {
            Ok(grant) => grant,
            Err(refusal) => {
                unconsume(&**self);
                return Err(rtdb_tx::transact::reservation_refused(refusal));
            }
        };
        let (Some(principal), Some(footprint)) = (principal, footprint) else {
            unconsume(&**self);
            self.end_turn(grant.ticket.sequence());
            return Err(unissued());
        };
        let sequence = grant.ticket.sequence();
        let event = match redeeming {
            Some(id) => ReservationEvent::Redeemed {
                principal, lapse: grant.lapse.0, footprint, predecessor: id.predecessor, attempt: id.attempt,
                lease_micros: grant.lease_micros,
            },
            None => ReservationEvent::Reserved { principal, lapse: grant.lapse.0, footprint },
        };
        match self.record_turn(sequence, event).await {
            Ok(_) => unconsume(&**self),
            Err(error) => {
                // Its holder never learned the ticket: the turn leaves the book, and a record that landed unanswered lapses on replay.
                // A redemption's conflict stays consumed in memory: its record may have landed, and a second record would
                // fund a second turn from the same conflict, which the placement map refuses.
                self.end_turn(sequence);
                return Err(error);
            }
        }
        Ok(grant)
    }

    /// Redeems the deciding conflict of `conflict` ([`AfterConflict::deciding`]) once, durably, at home (SHARD-v2 R40): the
    /// grant is [`Home::reserve`]'s, and a conflict that carries no deciding identity is refused `InvalidTicket`. A second
    /// redemption of the same conflict, concurrent or after a failover, is refused [`rtdb_tx::errors::RESERVATION_REDEEMED`].
    pub async fn redeem_conflict(
        self: &Arc<Self>, conflict: AfterConflict, now: Timestamp, deadline: Timestamp,
    ) -> Result<Grant> {
        if conflict.deciding().is_none() {
            return Err(rtdb_tx::transact::reservation_refused(Refusal::InvalidTicket));
        }
        self.reserve(conflict, now, deadline).await
    }

    /// Appends one event of the book as a record of home's own stream, a control record that gates no grant, in home's own batch
    /// as a Mark is. Answers where it landed.
    async fn record_turn(self: &Arc<Self>, sequence: u64, event: ReservationEvent) -> Result<Bound> {
        let record = Record::Reservation(ReservationRecord { sequence, event });
        self.begin_record(record, rtdb_history::Entry::default(), false, false)?.commit().await
    }

    /// Records `ended` in the background, each after the turn's `Reserved` was durable and none before it: a failure leaves the
    /// turn to lapse on replay at its own instant, and no caller waits on it.
    fn turns_ended(&self, ended: Vec<(u64, ReservationEvent)>) {
        if ended.is_empty() {
            return;
        }
        let (Some(home), Ok(runtime)) = (self.this.upgrade(), tokio::runtime::Handle::try_current()) else { return };
        drop(runtime.spawn(async move {
            for (sequence, event) in ended {
                if let Err(error) = home.record_turn(sequence, event).await {
                    tracing::warn!(%error, sequence, "Home could not record the end of a reservation yet");
                }
            }
        }));
    }

    /// Records the lapse of each of `lapsed`.
    fn turns_lapsed(&self, lapsed: Vec<u64>) {
        self.turns_ended(lapsed.into_iter().map(|sequence| (sequence, ReservationEvent::Lapsed)).collect());
    }

    /// Takes the turn `sequence` out of the book, waking its waiters.
    fn end_turn(&self, sequence: u64) {
        let mut state = self.lock();
        let live = state.reservations.book.len();
        state.reservations.book.finish(Some(sequence));
        if state.reservations.book.len() != live {
            state.reservations.release();
            state.reservations.ended();
        }
    }

    /// What home's book answers one decision that carries `turn` (SHARD-v2 R40): admits the attempt it holds, by `principal`, on
    /// `database`, at `now` (a lapsed attempt is refused `Expired`, a ticket home holds no live turn for `InvalidTicket`), and
    /// answers every earlier live turn with their footprints. Lapsed turns end first, wake their waiters and
    /// are recorded. Everything a decision's owner needs of the book to order it, whether it is in this process or across a network.
    pub fn check_turn(&self, database: [u8; 16], principal: Digest, turn: &Turn, now: Timestamp) -> Result<Check> {
        let now = self.judged(now);
        let mut state = self.lock();
        if state.reservations.policy.as_ref().is_none_or(ReservationLimitsSource::is_shared) {
            if turn.attempt.is_some() {
                return Err(rtdb_tx::transact::reservation_refused(Refusal::Disabled));
            }
            return Ok(Check { turn: None, lapse: None, rivals: Vec::new() });
        }
        let lapsed = state.reservations.lapse(now);
        let admitted = state.reservations.book.admit(database, principal, turn.attempt.as_ref(), now);
        let check = admitted.map_err(rtdb_tx::transact::reservation_refused)
            .map(|own| state.reservations.book.check(own));
        drop(state);
        self.turns_lapsed(lapsed);
        check
    }

    /// Orders one decision that carries `turn` (SHARD-v2 R40): [`Home::check_turn`], judged against the decision's candidate
    /// `changes` and index `delta`. One that would change an earlier live turn's footprint is deferred to the instant that turn
    /// lapses.
    pub fn order_turn(
        &self, database: [u8; 16], principal: Digest, turn: &Turn, now: Timestamp,
        changes: &BTreeMap<TableName, TableChanges>, delta: &IndexDelta,
    ) -> Result<TurnOrder> {
        let check = self.check_turn(database, principal, turn, now)?;
        Ok(TurnOrder { turn: check.turn, defer: check.defer(changes, delta) })
    }

    /// Ends the turn `ticket` names once its attempt settled, wakes the submissions deferred behind it and records it. A turn home
    /// does not hold (it lapsed, or was ended already) changes nothing.
    pub fn finish_turn(&self, ticket: &Ticket) {
        let mut state = self.lock();
        if state.reservations.policy.as_ref().is_none_or(ReservationLimitsSource::is_shared)
            || state.meta.head().basis.database_id() != ticket.database()
        {
            return;
        }
        let live = state.reservations.book.len();
        state.reservations.book.finish(Some(ticket.sequence()));
        let ended = state.reservations.book.len() != live;
        if ended {
            state.reservations.release();
            state.reservations.ended();
        }
        drop(state);
        if ended {
            self.turns_ended(vec![(ticket.sequence(), ReservationEvent::Ended)]);
        }
    }

    /// Refuses a ticket `turn` holds that belongs to no turn of this database's incarnation (SHARD-v2 R60 §3), without admitting
    /// it or asking for its lapse: one at or below home's restore fence is refused `rtdb/reservation-restored` naming the restore's
    /// marker, one of the database this one succeeded `rtdb/reservation-succeeded` naming this database and the cut, any other
    /// database's `InvalidTicket`. What a settlement or a receipt dedup of a turn-bearing request calls before it answers.
    pub fn require_current_turn(&self, turn: &Turn) -> Result<()> {
        let Some(ticket) = turn.attempt.as_ref() else { return Ok(()) };
        let state = self.lock();
        if state.reservations.policy.as_ref().is_none_or(ReservationLimitsSource::is_shared) {
            return Err(rtdb_tx::transact::reservation_refused(Refusal::Disabled));
        }
        state.reservations.book.require_current(state.meta.head().basis.database_id(), ticket)
            .map_err(rtdb_tx::transact::reservation_refused)
    }

    /// Marks this home's database as the successor of `succession`, a fork child or a home-loss successor (SHARD-v2 R60 §3): a
    /// ticket or deciding conflict of the predecessor is refused `rtdb/reservation-succeeded` from now on. The opener of the
    /// successor sets it; it is not persisted, and is set again whenever home opens.
    pub fn succeed_reservations(&self, succession: Succession) { self.lock().reservations.book.succeed(succession); }

    /// The newest in-place restore that fenced home's book, if any (SHARD-v2 R60 §3).
    pub fn reservation_fence(&self) -> Option<RestoreFence> { self.lock().reservations.book.restore_fence() }

    /// Changes whenever a turn ends, settled or lapsed: what a deferred submission's waiter watches.
    pub fn turns_changed(&self) -> watch::Receiver<u64> { self.lock().reservations.changed.subscribe() }

    /// The database this home orders reservations of.
    pub fn database_id(&self) -> [u8; 16] { self.lock().meta.head().basis.database_id() }

    /// The newest reservation sequence home issued.
    pub fn reservation_sequence(&self) -> u64 { self.lock().reservations.sequence() }

    /// The sequences of the turns home's book holds live, in order.
    pub fn live_turns(&self) -> Vec<u64> { self.lock().reservations.book.live().map(|(sequence, _)| sequence).collect() }
}
