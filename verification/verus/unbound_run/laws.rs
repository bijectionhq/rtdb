//! What a timer may end, over every sequence of answers that it can hear, and what it leaves alone.
//!
//! The timer ends a database without a caller, so its law is about what it has heard. The race with a publication is in
//! `bind_run`, the one with an attach in `expire_run`.

use crate::{contract::Next, unbound_run::*};
use vstd::prelude::*;

verus! {

pub type Request = Act<(), (), (), ()>;
pub type Answer = Told<(), (), (), (), ()>;
pub type Run = UnboundRun<(), ()>;

/// What a run has heard since it last read the birth record.
pub ghost struct Heard {
    /// Something of the birth is on record.
    pub written: bool,
    /// No name, attach or discard has the id.
    pub unclaimed: bool,
    /// No loss of another database can still give way to this one.
    pub loss_free: bool,
    /// This pool reserved the birth, or nobody did.
    pub here: bool,
    /// Up to when the caller may come again.
    pub until: Option<i64>,
    /// The pool takes no birth any more.
    pub closed: bool,
    /// The lower bound of the keepers' time.
    pub now: Option<i64>,
    pub barred: bool,
    pub unpublished: bool,
    pub unnameable: bool,
}

pub open spec fn nothing() -> Heard {
    Heard {
        written: false, unclaimed: false, loss_free: false, here: false, until: None, closed: false, now: None, barred: false,
        unpublished: false, unnameable: false,
    }
}

pub open spec fn hears(heard: Heard, told: Answer) -> Heard {
    match told {
        Told::Recorded(Owner::Nobody(record)) =>
            Heard { unclaimed: true, written: record is Some, here: record is None, ..nothing() },
        Told::Recorded(_) => nothing(),
        // The answer gives the record back. Without one no other pool reserved the birth.
        Told::Loss(record, loss) => Heard { loss_free: loss is Free, written: record is Some, here: record is None, ..heard },
        Told::Caller(Caller::Nobody) => Heard { here: true, until: None, ..heard },
        Told::Caller(Caller::Waits { until, .. }) => Heard { here: true, until: Some(until), ..heard },
        Told::Head(Found::Gone(_)) => Heard { barred: true, ..heard },
        Told::Head(Found::Unpublished(_)) => Heard { unpublished: true, ..heard },
        Told::Time(now) => Heard { closed: now is None, now, ..heard },
        Told::Began(began) => Heard { written: began, ..heard },
        Told::Unnamed(_) => Heard { unnameable: true, ..heard },
        _ => heard,
    }
}

/// The caller of a kept id had its time: a verified lower bound of now has reached the end of it, or the pool takes no birth.
pub open spec fn let_go(heard: Heard) -> bool {
    heard.until matches Some(until) ==> heard.closed || (heard.now matches Some(now) && until <= now)
}

/// Nothing stands on the id that `act` ends.
pub open spec fn may_end(act: Request, heard: Heard) -> bool {
    match act {
        Act::Fence => heard.unclaimed && heard.here && (heard.barred || (heard.loss_free && heard.written && let_go(heard))),
        Act::End(_) => heard.unclaimed && heard.here && heard.loss_free && heard.unpublished
            && (heard.until is None || heard.unnameable),
        _ => true,
    }
}

/// The stage says what was heard.
pub open spec fn sound(run: Run, act: Request, heard: Heard) -> bool {
    match (run.stage, act) {
        (Stage::Losing, Act::Loss(_)) => heard.unclaimed && heard.until is None,
        (Stage::Calling { pending }, Act::Caller(_)) => heard.unclaimed && heard.written && (!pending ==> heard.loss_free),
        (Stage::Heading { pending, recorded, waits }, Act::Head) => {
            &&& heard.unclaimed && heard.here
            &&& !pending ==> heard.loss_free
            &&& recorded ==> heard.written
            &&& match waits { Some((_, until)) => recorded && heard.until == Some(until), None => heard.until is None }
        },
        (Stage::Timing { pending, until, .. }, Act::Time) =>
            heard.unclaimed && heard.here && heard.written && heard.until == Some(until) && (!pending ==> heard.loss_free),
        (Stage::Beginning, Act::Began) => heard.unclaimed && heard.here && heard.loss_free && heard.until is None,
        (Stage::Naming, Act::Name(..)) => heard.unclaimed && heard.here && heard.loss_free && heard.unpublished,
        (Stage::Losing, _) | (Stage::Calling { .. }, _) | (Stage::Heading { .. }, _) | (Stage::Timing { .. }, _) => false,
        (Stage::Beginning, _) | (Stage::Naming, _) => false,
        _ => true,
    }
}

/// **A timer ends only what nothing stands on.** Whatever it hears and in whatever order, it asks for a fence or an End only
/// after it heard that no name, attach, discard, other pool or loss has the id, and that its caller had its time by the
/// keepers' clocks. An answer from before a birth won against the fence counts for nothing. The function returns after any
/// number of answers, so this holds at every moment of a run.
pub fn a_timer_ends_only_what_nothing_stands_on(answers: Vec<Answer>) -> (out: (Option<Request>, Ghost<Heard>))
    ensures out.0 matches Some(act) ==> may_end(act, out.1@),
{
    let mut left = answers;
    let ghost mut heard = nothing();
    let mut turn: Turn<(), (), (), (), ()> = begin();
    loop
        invariant turn matches Next::Ask(act, run) ==> sound(run, act, heard) && may_end(act, heard),
        decreases left@.len(),
    {
        match turn {
            Next::Ask(act, run) => match left.pop() {
                None => return (Some(act), Ghost(heard)),
                Some(told) => {
                    proof { heard = hears(heard, told); }
                    turn = run.on(told);
                }
            },
            Next::Done(_) => return (None, Ghost(heard)),
        }
    }
}

/// **An id is kept for its caller until a verified time.** While the pool takes births and the lower bound of the keepers'
/// time has not reached the end of the wait, nothing is asked for and the caller keeps the id. After it the id is fenced.
fn an_id_is_kept_until_a_verified_time<R, D, N, V, F>(again: u8, name: N, until: i64, lo: i64) -> (out: Turn<R, D, N, V, F>)
    ensures
        lo < until ==> out == ends::<R, D, N, V, F>(Ok(End::Kept(name))),
        until <= lo ==> out == next::<R, D, N, V, F>(Act::Fence, again, Stage::Fencing { gone: None }),
{
    let run: UnboundRun<N, F> = UnboundRun { again, stage: Stage::Timing { pending: false, name, until } };
    run.on(Told::Time(Some(lo)))
}

/// **A loss that can still be sealed ends nothing.** The successor stays, born or unborn, and its timer comes again.
fn a_pending_loss_ends_nothing<R, D, N, V, F>(again: u8, recorded: bool, born: Option<V>) -> (out: Turn<R, D, N, V, F>)
    ensures out == ends::<R, D, N, V, F>(Err(Unfinished::LossPending)),
{
    let run: UnboundRun<N, F> = UnboundRun { again, stage: Stage::Heading { pending: true, recorded, waits: None } };
    run.on(Told::Head(match born { Some(head) => Found::Unpublished(head), None => Found::Unborn }))
}

/// **An id under which nothing was written stays free.** The attempt stopped before its first record, so a later one may take it.
fn an_id_without_a_record_stays_free<R, D, N, V, F>(again: u8) -> (out: Turn<R, D, N, V, F>)
    ensures out == ends::<R, D, N, V, F>(Ok(End::Settled)),
{
    let run: UnboundRun<N, F> =
        UnboundRun { again, stage: Stage::Heading { pending: false, recorded: false, waits: None } };
    let asked: Turn<R, D, N, V, F> = run.on(Told::Head(Found::Unborn));
    match asked {
        Next::Ask(_, run) => run.on(Told::Began(false)),
        other => other,
    }
}

/// **A birth that wins against the fence is judged from the start.** It keeps its slot. The second one ends the run, and the
/// timer comes again.
fn a_birth_that_wins_is_judged_again<R, D, N, V, F>(again: u8) -> (out: Turn<R, D, N, V, F>)
    ensures
        again > 0 ==> out == next::<R, D, N, V, F>(Act::Record, (again - 1) as u8, Stage::Recording),
        again == 0 ==> out == ends::<R, D, N, V, F>(Err(Unfinished::Moving)),
{
    let run: UnboundRun<N, F> = UnboundRun { again, stage: Stage::Fencing { gone: None } };
    run.on(Told::Occupied)
}

/// **An unknown answer is never taken as an end.** The caller hears the failure as it came.
fn a_failure_is_told_as_it_came<R, D, N, V, F>(run: UnboundRun<N, F>, why: F) -> (out: Turn<R, D, N, V, F>)
    ensures out == ends::<R, D, N, V, F>(Err(Unfinished::Failed(why))),
{
    run.on(Told::Failed(why))
}

}
