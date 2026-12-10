//! The reservation authority a database's writer reaches through its [`Plane`](super::plane::Plane) (SHARD-v2 R40, Bijection K1).
//!
//! A reservation is a turn in the database's one FIFO sequence, held by one authority: at N > 1 home's durable book
//! (`Home::reserve`, `Home::check_turn`, `Home::finish_turn` of the shard runtime), at N = 1 the book of the one writer, held
//! here ([`LocalTurns`]). The public reserve verb, the check of a decision's turn and the end of a settled attempt's turn are one
//! trait ([`TurnAuthority`]) whichever answers, so the adapter reaches the book the same way at every N
//! ([`WriterHandle::turns`](super::writer::WriterHandle::turns)); the ticket it issues travels back with the submit through
//! [`WriterHandle::adapter_submit_ordered`](super::writer::WriterHandle::adapter_submit_ordered).
//!
//! **Time is the writer's, never the requester's.** No method takes the instant it is judged at: the authority reads its own
//! effects-port time, floored at the newest keeper-witnessed lower bound of the log it appends to, so a requester whose clock
//! stands still cannot keep a turn alive. The only instant a requester names is its own `deadline`, which can only shorten the
//! turn it asks for (a turn lapses at the earlier of that deadline and the attempt lease).
//!
//! At N = 1 the book is not durable (no home runs, no record is written): a restarted writer holds no turn, and a ticket it
//! issued before is refused `InvalidTicket`. N = 1 submissions are not ordered by it: the single-log writer decides in arrival
//! order, as it always did.

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use rtdb_typed::reservation::{AfterConflict, Book, Check, ClassToken, Grant, Limits, Refusal, Ticket, Turn};
use rtdb_value::{error::Result, hash::Digest, timestamp::Timestamp};

/// The instant a turn is judged at: the effects port's time, floored at the keepers' witnessed lower bound.
pub type TurnClock = Arc<dyn Fn() -> Timestamp + Send + Sync>;

/// What a database's one reservation book answers (SHARD-v2 R40): the public reserve verb, the check of a decision's turn and the
/// end of a settled attempt's turn. Tenure-bound: it names the writer that handed it out, and answers a stopped one with an error.
#[async_trait]
pub trait TurnAuthority: Send + Sync {
    /// Reserves the next attempt of the caller whose last attempt conflicted (`conflict`), for the commit-label class `class`:
    /// its footprint holds a turn in the database's one sequence, lapsing at the earlier of `deadline` and the attempt lease.
    /// `deadline` only shortens the turn; the instant the book judges is the authority's own.
    async fn reserve(&self, conflict: AfterConflict, class: ClassToken, deadline: Timestamp) -> Result<Grant>;

    /// What the book answers one decision of `principal` that carries `turn` (`CheckTurn`): the attempt it holds, admitted (a
    /// lapsed one is refused `Expired`, a ticket the book holds no live turn for `InvalidTicket`), and every earlier live turn
    /// whose class it yields to, with its footprint.
    fn check_turn(&self, principal: Digest, turn: &Turn) -> Result<Check>;

    /// Ends the turn `ticket` names once its attempt settled (`EndTurn`). A turn the book does not hold changes nothing.
    fn end_turn(&self, ticket: &Ticket);

    /// Sets how many turns may be live and how long an attempt's lease is. Until set, a reservation is refused `Disabled`.
    fn set_limits(&self, limits: Limits);
}

/// The book of a database of one shard, shared by every authority the writer hands out.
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
    fn lock(&self) -> std::sync::MutexGuard<'_, LocalBook> { self.state.lock().unwrap_or_else(|error| error.into_inner()) }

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
    async fn reserve(&self, conflict: AfterConflict, class: ClassToken, deadline: Timestamp) -> Result<Grant> {
        let now = (self.clock)();
        let mut state = self.turns.lock();
        let Some(limits) = state.limits else { return Err(rtdb_tx::transact::reservation_refused(Refusal::Disabled)) };
        state.book.lapse(now);
        state.book.reserve(self.database, self.incarnation, conflict, class, now, deadline, limits)
            .map_err(rtdb_tx::transact::reservation_refused)
    }

    fn check_turn(&self, principal: Digest, turn: &Turn) -> Result<Check> {
        let now = (self.clock)();
        let mut state = self.turns.lock();
        state.book.lapse(now);
        let own = state.book.admit(self.database, principal, turn.attempt.as_ref(), now).map_err(rtdb_tx::transact::reservation_refused)?;
        Ok(state.book.check(own, &turn.yields_to))
    }

    fn end_turn(&self, ticket: &Ticket) {
        if ticket.database() == self.database {
            self.turns.lock().book.finish(Some(ticket.sequence()));
        }
    }

    fn set_limits(&self, limits: Limits) { self.turns.lock().limits = Some(limits); }
}

impl super::WriterCore {
    /// The reservation authority of a database of one shard: this writer's own book, judged on its effects port's wall clock
    /// floored at the newest instant the keepers witnessed at its appends (SHARD-v2 R40; N = 1). The runtime of a database of
    /// shards answers [`Plane::turns`](super::plane::Plane::turns) with home's book instead.
    pub fn local_turns(&self) -> Arc<dyn TurnAuthority> {
        let head = self.head();
        let cut = head.cut();
        let incarnation = head.meta.incarnation_at(cut.basis.position());
        let wall = Arc::clone(&self.options.wall);
        let witnessed = self.db_log.seat().map(|seat| Arc::clone(&seat.witnessed));
        let clock: TurnClock = Arc::new(move || {
            let lower = witnessed.as_ref().and_then(|witnessed| witnessed.latest()).map_or(Timestamp::MIN, |witness| Timestamp(witness.lo));
            Timestamp(wall.now().as_micros()).max(lower)
        });
        self.turns.authority(cut.basis.database_id(), incarnation, clock)
    }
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
        let early = ClassToken([1; 32]);
        let refused = authority.reserve(conflict(1), early, Timestamp(500)).await.unwrap_err();
        assert_eq!(refused.code, rtdb_tx::errors::RESERVATION_DISABLED, "no limits, no reservation");
        authority.set_limits(limits());

        let first = authority.reserve(conflict(1), early, Timestamp(5_000)).await.unwrap();
        assert_eq!(first.lapse, Timestamp(1_010), "the attempt lease bounds a turn a far deadline asks for");
        let second = authority.reserve(conflict(2), ClassToken([2; 32]), Timestamp(100)).await.unwrap();
        assert_eq!(second.lapse, Timestamp(100), "the requester's deadline shortens its own turn");
        assert!(first.ticket.sequence() < second.ticket.sequence());

        let turn = Turn { attempt: Some(second.ticket.clone()), yields_to: [early].into() };
        let check = authority.check_turn([2; 32], &turn).unwrap();
        assert_eq!(check.turn, Some(second.ticket.sequence()));
        assert_eq!(check.rivals.iter().map(|rival| rival.sequence).collect::<Vec<_>>(), vec![first.ticket.sequence()],
            "the later attempt yields to the earlier live turn of the class it names");
        assert!(authority.check_turn([1; 32], &turn).is_err(), "another principal's ticket is refused");

        authority.end_turn(&first.ticket);
        assert!(authority.check_turn([2; 32], &turn).unwrap().rivals.is_empty(), "an ended turn yields to no one");
        assert!(authority.check_turn([1; 32], &Turn { attempt: Some(first.ticket.clone()), yields_to: Default::default() }).is_err(),
            "an ended turn is unknown");

        clock.store(200, std::sync::atomic::Ordering::SeqCst);
        let lapsed = authority.check_turn([2; 32], &turn).unwrap_err();
        assert_eq!(lapsed.code, rtdb_tx::errors::RESERVATION_EXPIRED, "the authority's own clock lapses the turn, not a request's");
    }
}
