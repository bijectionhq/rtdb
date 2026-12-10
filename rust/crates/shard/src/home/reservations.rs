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
//! **Durable sequence (V9′).** No sequence above the lease's reservation bound is issued, and the bound is durable in a Mark
//! before any sequence above it ([`Home::reserve`] waits for the renewal as a grant waits on its version lease). A home that
//! takes over resumes the sequence above the newest durable bound its log holds ([`Reservations::resumed`]), so no ticket
//! ever names two reservations. The live turns are leases, not durable state: they are not replayed, and a ticket the new home
//! does not hold is refused `InvalidTicket` (definite), so its holder reserves again; every turn issued after the takeover is
//! ordered after every one issued before it.
//!
//! **Settlement and lapse.** An attempt's turn ends when its decision settles ([`Home::finish_turn`]) or when it lapses; either
//! bumps [`Home::turns_changed`], which a deferred submission's waiter watches. A turn lives at home, not at an owner, so a
//! handoff of the places of its footprint, or a reseat of the deciding owner, neither duplicates nor drops it. A retry of a
//! settled attempt replays its receipt without asking the book: only a decision that appends is ordered.
//!
//! At N = 1 no home runs, and the embedded owner's own book orders its submissions (`MemoryDatabase::submit_ordered`).

use std::{collections::BTreeMap, sync::Arc};

use rtdb_index::section::IndexDelta;
use rtdb_typed::{
    model::TableName,
    reservation::{AfterConflict, Book, ClassToken, Grant, Limits, Refusal, Ticket, Turn},
    submit::TableChanges,
};
use rtdb_value::{error::{Anomaly, Result}, hash::Digest, timestamp::Timestamp};
use tokio::sync::watch;

use super::Home;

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
    /// The ordering limits; `None` takes no reservation (`Disabled`).
    limits: Option<Limits>,
    /// Bumped whenever a turn ends: settled, or lapsed.
    changed: watch::Sender<u64>,
}

impl Default for Reservations {
    fn default() -> Self { Self { book: Book::default(), limits: None, changed: watch::channel(0).0 } }
}

impl Reservations {
    /// The book of a home resumed over a log whose newest lease bounds the reservation sequence at `bound`: it issues no
    /// sequence at or below it.
    pub(super) fn resumed(bound: u64) -> Self {
        let mut reservations = Self::default();
        reservations.book.resume_above(bound);
        reservations
    }

    /// The newest sequence issued.
    pub(super) fn sequence(&self) -> u64 { self.book.sequence() }

    fn ended(&self) { self.changed.send_modify(|count| *count = count.wrapping_add(1)); }

    /// Ends the turns that lapsed by `now`, waking their waiters.
    fn lapse(&mut self, now: Timestamp) {
        if self.book.lapse(now) {
            self.ended();
        }
    }
}

fn lease_stopped() -> Anomaly {
    Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "Home stopped while a reservation waited for its lease")
}

impl Home {
    /// Sets the ordering limits of the database's book: how many turns may be live and how long an attempt's lease is.
    /// Until set, a reservation is refused `Disabled`.
    pub fn set_reservation_limits(&self, limits: Limits) { self.lock().reservations.limits = Some(limits); }

    /// Reserves the next attempt of the caller whose last attempt conflicted (`conflict`), for the commit-label class `class`
    /// (K1 point 3): its footprint holds a turn in the database's one sequence, lapsing at the earlier of `deadline` and the
    /// attempt lease. The sequence is issued only under a durable lease bound: past it, the reservation waits for the Mark that
    /// renews it. The internal entry point of the adapter's reserve verb.
    pub async fn reserve(
        self: &Arc<Self>, conflict: AfterConflict, class: ClassToken, now: Timestamp, deadline: Timestamp,
    ) -> Result<Grant> {
        let mut committed = self.globals_committed.subscribe();
        let mut conflict = Some(conflict);
        loop {
            {
                let mut guard = self.lock();
                let state = &mut *guard;
                let Some(limits) = state.reservations.limits else {
                    return Err(rtdb_tx::transact::reservation_refused(Refusal::Disabled));
                };
                let leased = state.own.lease.map_or(0, |lease| lease.reservation);
                if state.reservations.sequence() < leased {
                    let cut = state.meta.cut();
                    let database = cut.basis.database_id();
                    let incarnation = state.meta.incarnation_at(cut.basis.position());
                    state.reservations.lapse(now);
                    let conflict = conflict.take().expect("taken once, under the lock that issues the sequence");
                    return state.reservations.book.reserve(database, incarnation, conflict, class, now, deadline, limits)
                        .map_err(rtdb_tx::transact::reservation_refused);
                }
                // V9′: the bound is durable in a Mark before any sequence above it is issued.
                self.start_renewal(state);
            }
            if committed.changed().await.is_err() {
                return Err(lease_stopped());
            }
        }
    }

    /// Orders one decision that carries `turn` (SHARD-v2 R40): admits the attempt it holds, by `principal`, on `database`, at
    /// `now` (a lapsed attempt is refused `Expired`, a ticket home holds no live turn for `InvalidTicket`), and judges the
    /// decision's candidate `changes` and index `delta` against every earlier live turn whose class it yields to. Lapsed turns
    /// end first, and wake their waiters.
    pub fn order_turn(
        &self, database: [u8; 16], principal: Digest, turn: &Turn, now: Timestamp,
        changes: &BTreeMap<TableName, TableChanges>, delta: &IndexDelta,
    ) -> Result<TurnOrder> {
        let mut state = self.lock();
        state.reservations.lapse(now);
        let own = state.reservations.book.admit(database, principal, turn.attempt.as_ref(), now)
            .map_err(rtdb_tx::transact::reservation_refused)?;
        let defer = state.reservations.book.next_turn(own, &turn.yields_to, changes, delta);
        Ok(TurnOrder { turn: own, defer })
    }

    /// Ends the turn `ticket` names once its attempt settled, and wakes the submissions deferred behind it. A turn home does
    /// not hold (it lapsed, or was ended already) changes nothing.
    pub fn finish_turn(&self, ticket: &Ticket) {
        let mut state = self.lock();
        if state.meta.cut().basis.database_id() != ticket.database() {
            return;
        }
        let live = state.reservations.book.len();
        state.reservations.book.finish(Some(ticket.sequence()));
        if state.reservations.book.len() != live {
            state.reservations.ended();
        }
    }

    /// Changes whenever a turn ends, settled or lapsed: what a deferred submission's waiter watches.
    pub fn turns_changed(&self) -> watch::Receiver<u64> { self.lock().reservations.changed.subscribe() }

    /// The newest reservation sequence home issued.
    pub fn reservation_sequence(&self) -> u64 { self.lock().reservations.sequence() }
}
