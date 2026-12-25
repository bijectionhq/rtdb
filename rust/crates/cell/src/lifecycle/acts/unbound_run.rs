//! The end of a database that nobody was told of, without its I/O.
//!
//! The timer of a birth ends what a stopped attempt left: it fences the unborn id, or drops the database whose birth was never
//! published. No caller asks for that, so it goes on only over what it has read: no name, attach, other pool or loss of another
//! database has the id, and its caller does not wait for it any more by a verified time. A birth that lands between the read of
//! the head and the fence keeps its slot, and everything is read again. The drop compares the version that was read, so a
//! publication that comes first wins (`bind_run`). `verification/verus/unbound_run` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use {rtdb_effects::plan::contract::{Law, fewer, leads}, vstd::prelude::*};

/// How often a birth that wins against the fence is judged again.
pub const JUDGES_AGAIN: u8 = 1;

/// One act of the timer. `R` is the birth record, `D` the discard that took the fork, `N` the caller that waits for the id with
/// the name it asked for, and `V` a head as it was read.
pub enum Act<R, D, N, V> {
    /// Read the birth record, whether its name leads to the database, and the disposition of a reserved fork.
    Record,
    /// Publish the birth whose name leads to the database already.
    Publish(R),
    /// Finish the discard that took the fork.
    Discard(D),
    /// Arm the disposal of the fenced id.
    Arm,
    /// Read whether the loss of another database gives way to this one.
    Loss(Option<R>),
    /// Read who may come again for the id, and in which pool.
    Caller(R),
    Head,
    /// Read whether the pool still takes births, and the keepers' time.
    Time,
    /// Read whether anything of a birth or a fork was written, although no birth record stands.
    Began,
    /// Fence the id, unless something was born under it.
    Fence,
    /// Complete the records of the end that stands.
    Finish(V),
    /// Give the born database the name that its caller asked for.
    Name(N, V),
    /// Drop the database over the head that was read.
    End(V),
}

/// Who has the id, by its birth record.
pub enum Owner<R, D> {
    /// The name leads to the database.
    Named(R),
    /// An attach has the fork, or the timer of its reservation still judges it.
    Fork,
    /// Another pool reserved the fork.
    Elsewhere,
    /// A discard finished. `unborn` says that it fenced the id.
    Discarded { unborn: bool },
    Discarding(D),
    /// Nobody, or a reservation that expired. The record is absent where none stands.
    Nobody(Option<R>),
}

pub enum Loss {
    /// No loss names this database, or its seal can't land any more.
    Free,
    Pending,
    /// The lost database ended for this one.
    Accepted,
}

pub enum Caller<N> {
    Nobody,
    /// Another pool reserved the birth, and its timer judges it.
    Elsewhere,
    /// The unborn id is kept for its caller up to `until`.
    Waits { name: N, until: i64 },
}

pub enum Found<V, F> {
    Unborn,
    /// The head slot takes no birth any more, as `F` says.
    Gone(F),
    Ended(V),
    /// Somebody was told of the database.
    Published,
    Unpublished(V),
}

/// What came of an act.
pub enum Told<R, D, N, V, F> {
    Recorded(Owner<R, D>),
    Published,
    Discarded,
    Armed,
    Loss(Option<R>, Loss),
    Caller(Caller<N>),
    Head(Found<V, F>),
    /// The lower bound of the keepers' time, or nothing if the pool takes no birth any more.
    Time(Option<i64>),
    Began(bool),
    Fenced,
    /// Something was born under the id.
    Occupied,
    Finished,
    Named,
    /// Another database holds the name, or the pool closed. A retry of the caller can't finish then either.
    Unnamed(V),
    Ended,
    /// The act failed, and nothing says that it did not land.
    Failed(F),
}

pub enum End<N> {
    /// This run ended the database or fenced its id.
    Ended,
    /// Nothing is left to end here.
    Settled,
    /// The unborn id is still kept for its caller.
    Kept(N),
}

pub enum Unfinished<F> {
    /// The loss of the first database can still be sealed to this one.
    LossPending,
    /// The slot takes no birth, and the fence says that something stands in it.
    Gone(F),
    /// Births won against the fence each time.
    Moving,
    /// The answer belongs to another act.
    Unsettled,
    Failed(F),
}

/// `pending`: the loss of another database can still be sealed to this one.
pub enum Stage<N, F> {
    Recording,
    Publishing,
    Discarding,
    Arming { ended: bool },
    Losing,
    Calling { pending: bool },
    Heading { pending: bool, recorded: bool, waits: Option<(N, i64)> },
    Timing { pending: bool, name: N, until: i64 },
    Beginning,
    /// `gone` is what the head said, where the slot took no birth any more before the fence.
    Fencing { gone: Option<F> },
    Finishing,
    Naming,
    Ending,
}

pub struct UnboundRun<N, F> {
    /// How often it may still judge everything again.
    pub again: u8,
    pub stage: Stage<N, F>,
}

pub type Turn<R, D, N, V, F> = Next<Act<R, D, N, V>, UnboundRun<N, F>, Result<End<N>, Unfinished<F>>>;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

// The facts about the id. They have no definition, so whatever is proved holds for every history.

/// No name of the pool leads to the database, and no attach or discard has it or can take it any more.
pub uninterp spec fn unclaimed() -> bool;
/// No other pool reserved the birth.
pub uninterp spec fn reserved_here() -> bool;
/// No seal of a loss names the database, and none can land.
pub uninterp spec fn loss_free() -> bool;
/// Nobody comes again for the id.
pub uninterp spec fn nobody_waits() -> bool;
/// The id is kept for its caller up to `until`.
pub uninterp spec fn kept_until(until: i64) -> bool;
/// `lo` is a lower bound of the time now, by the clocks of the keepers.
pub uninterp spec fn verified(lo: i64) -> bool;
/// The pool takes no birth any more.
pub uninterp spec fn closed() -> bool;
/// Something of the birth or the fork is on record.
pub uninterp spec fn written() -> bool;
/// The head slot takes no birth any more.
pub uninterp spec fn barred() -> bool;
/// `head` was read, and nobody was told of its database then.
pub uninterp spec fn unpublished<V>(head: V) -> bool;
/// The name that the caller asked for can't lead to the database of `head`.
pub uninterp spec fn unnameable<V>(head: V) -> bool;
/// The database of `head` has ended.
pub uninterp spec fn over<V>(head: V) -> bool;
/// The database ended, or its id is fenced.
pub uninterp spec fn ended() -> bool;

/// The caller had its time: a verified lower bound of now has reached the end of it, or the pool takes no birth.
pub open spec fn wait_over() -> bool {
    ||| nobody_waits()
    ||| closed()
    ||| exists|until: i64, lo: i64| #[trigger] kept_until(until) && #[trigger] verified(lo) && until <= lo
}

pub open spec fn answered<R, D, N, V, F>(act: Act<R, D, N, V>, told: Told<R, D, N, V, F>) -> bool {
    match (act, told) {
        (_, Told::Failed(_)) => true,
        (Act::Record, Told::Recorded(owner)) => match owner {
            Owner::Nobody(Some(_)) => unclaimed() && written(),
            Owner::Nobody(None) => unclaimed() && reserved_here() && nobody_waits(),
            _ => true,
        },
        (Act::Publish(_), Told::Published) => true,
        (Act::Discard(_), Told::Discarded) => ended(),
        (Act::Arm, Told::Armed) => true,
        (Act::Loss(record), Told::Loss(back, loss)) => back == record && (loss is Free ==> loss_free()),
        (Act::Caller(_), Told::Caller(caller)) => match caller {
            Caller::Nobody => reserved_here() && nobody_waits(),
            Caller::Elsewhere => true,
            Caller::Waits { until, .. } => reserved_here() && kept_until(until),
        },
        (Act::Head, Told::Head(found)) => match found {
            Found::Gone(_) => barred(),
            Found::Ended(head) => over(head),
            Found::Unpublished(head) => unpublished(head),
            _ => true,
        },
        (Act::Time, Told::Time(Some(lo))) => verified(lo),
        (Act::Time, Told::Time(None)) => closed(),
        (Act::Began, Told::Began(began)) => began ==> written(),
        (Act::Fence, Told::Fenced) => ended(),
        (Act::Fence, Told::Occupied) => true,
        (Act::Finish(_), Told::Finished) => true,
        (Act::Name(..), Told::Named) => true,
        (Act::Name(_, head), Told::Unnamed(back)) => back == head && unnameable(head),
        (Act::End(_), Told::Ended) => ended(),
        _ => false,
    }
}

pub open spec fn next<R, D, N, V, F>(act: Act<R, D, N, V>, again: u8, stage: Stage<N, F>) -> Turn<R, D, N, V, F> {
    Next::Ask(act, UnboundRun { again, stage })
}

pub open spec fn ends<R, D, N, V, F>(end: Result<End<N>, Unfinished<F>>) -> Turn<R, D, N, V, F> { Next::Done(end) }

/// What follows the record.
pub open spec fn owned<R, D, N, V, F>(again: u8, owner: Owner<R, D>) -> Turn<R, D, N, V, F> {
    match owner {
        Owner::Named(record) => next(Act::Publish(record), again, Stage::Publishing),
        Owner::Fork | Owner::Elsewhere => ends(Ok(End::Settled)),
        Owner::Discarded { unborn } => if unborn {
            next(Act::Arm, again, Stage::Arming { ended: false })
        } else {
            ends(Ok(End::Settled))
        },
        Owner::Discarding(discard) => next(Act::Discard(discard), again, Stage::Discarding),
        Owner::Nobody(record) => next(Act::Loss(record), again, Stage::Losing),
    }
}

/// What follows the head.
pub open spec fn headed<R, D, N, V, F>(
    again: u8, pending: bool, recorded: bool, waits: Option<(N, i64)>, found: Found<V, F>,
) -> Turn<R, D, N, V, F> {
    match found {
        Found::Unborn => match waits {
            Some((name, until)) => next(Act::Time, again, Stage::Timing { pending, name, until }),
            None => if pending {
                ends(Err(Unfinished::LossPending))
            } else if recorded {
                next(Act::Fence, again, Stage::Fencing { gone: None })
            } else {
                next(Act::Began, again, Stage::Beginning)
            },
        },
        Found::Gone(why) => next(Act::Fence, again, Stage::Fencing { gone: Some(why) }),
        Found::Ended(head) => next(Act::Finish(head), again, Stage::Finishing),
        Found::Published => ends(Ok(End::Settled)),
        Found::Unpublished(head) => if pending {
            ends(Err(Unfinished::LossPending))
        } else {
            match waits {
                Some((name, _)) => next(Act::Name(name, head), again, Stage::Naming),
                None => next(Act::End(head), again, Stage::Ending),
            }
        },
    }
}

/// The caller keeps the id until a verified time, while its pool takes births.
pub open spec fn timed<R, D, N, V, F>(again: u8, pending: bool, name: N, until: i64, lo: Option<i64>) -> Turn<R, D, N, V, F> {
    if lo matches Some(lo) && lo < until {
        ends(Ok(End::Kept(name)))
    } else if pending {
        ends(Err(Unfinished::LossPending))
    } else {
        next(Act::Fence, again, Stage::Fencing { gone: None })
    }
}

pub open spec fn follows<R, D, N, V, F>(again: u8, stage: Stage<N, F>, told: Told<R, D, N, V, F>) -> Turn<R, D, N, V, F> {
    match (stage, told) {
        (_, Told::Failed(why)) => ends(Err(Unfinished::Failed(why))),
        (Stage::Recording, Told::Recorded(owner)) => owned(again, owner),
        (Stage::Publishing, Told::Published) => ends(Ok(End::Settled)),
        (Stage::Discarding, Told::Discarded) => ends(Ok(End::Ended)),
        (Stage::Arming { ended }, Told::Armed) => ends(Ok(if ended { End::Ended } else { End::Settled })),
        (Stage::Losing, Told::Loss(record, loss)) => match loss {
            Loss::Accepted => ends(Ok(End::Settled)),
            _ => match record {
                Some(record) => next(Act::Caller(record), again, Stage::Calling { pending: loss is Pending }),
                None => next(Act::Head, again, Stage::Heading { pending: loss is Pending, recorded: false, waits: None }),
            },
        },
        (Stage::Calling { pending }, Told::Caller(caller)) => match caller {
            Caller::Elsewhere => ends(Ok(End::Settled)),
            Caller::Nobody => next(Act::Head, again, Stage::Heading { pending, recorded: true, waits: None }),
            Caller::Waits { name, until } =>
                next(Act::Head, again, Stage::Heading { pending, recorded: true, waits: Some((name, until)) }),
        },
        (Stage::Heading { pending, recorded, waits }, Told::Head(found)) => headed(again, pending, recorded, waits, found),
        (Stage::Timing { pending, name, until }, Told::Time(lo)) => timed(again, pending, name, until, lo),
        (Stage::Beginning, Told::Began(began)) =>
            if began { next(Act::Fence, again, Stage::Fencing { gone: None }) } else { ends(Ok(End::Settled)) },
        (Stage::Fencing { .. }, Told::Fenced) => next(Act::Arm, again, Stage::Arming { ended: true }),
        (Stage::Fencing { gone }, Told::Occupied) => match gone {
            Some(why) => ends(Err(Unfinished::Gone(why))),
            None => if again == 0 {
                ends(Err(Unfinished::Moving))
            } else {
                next(Act::Record, (again - 1) as u8, Stage::Recording)
            },
        },
        (Stage::Finishing, Told::Finished) => ends(Ok(End::Settled)),
        (Stage::Naming, Told::Named) => ends(Ok(End::Settled)),
        (Stage::Naming, Told::Unnamed(head)) => next(Act::End(head), again, Stage::Ending),
        (Stage::Ending, Told::Ended) => ends(Ok(End::Ended)),
        _ => ends(Err(Unfinished::Unsettled)),
    }
}

impl<N, F> UnboundRun<N, F> {
    /// The run waits for the answer to `act`, and what `act` stands on is known.
    pub open spec fn asks<R, D, V>(self, act: Act<R, D, N, V>) -> bool {
        match (self.stage, act) {
            (Stage::Recording, Act::Record) => true,
            (Stage::Publishing, Act::Publish(_)) => true,
            (Stage::Discarding, Act::Discard(_)) => true,
            (Stage::Arming { ended: by_it }, Act::Arm) => by_it ==> ended(),
            (Stage::Losing, Act::Loss(record)) =>
                unclaimed() && if record is Some { written() } else { reserved_here() && nobody_waits() },
            (Stage::Calling { pending }, Act::Caller(_)) => unclaimed() && written() && (!pending ==> loss_free()),
            (Stage::Heading { pending, recorded, waits }, Act::Head) => {
                &&& unclaimed() && reserved_here()
                &&& !pending ==> loss_free()
                &&& recorded ==> written()
                &&& match waits { Some((_, until)) => recorded && kept_until(until), None => nobody_waits() }
            },
            (Stage::Timing { pending, until, .. }, Act::Time) =>
                unclaimed() && reserved_here() && written() && kept_until(until) && (!pending ==> loss_free()),
            (Stage::Beginning, Act::Began) => unclaimed() && reserved_here() && loss_free() && nobody_waits(),
            // A slot that takes no birth any more has nothing to lose by the fence.
            (Stage::Fencing { gone }, Act::Fence) =>
                unclaimed() && reserved_here() && if gone is Some { barred() } else { loss_free() && written() && wait_over() },
            (Stage::Finishing, Act::Finish(head)) => over(head),
            (Stage::Naming, Act::Name(_, head)) => unclaimed() && reserved_here() && loss_free() && unpublished(head),
            (Stage::Ending, Act::End(head)) => {
                &&& unclaimed() && reserved_here() && loss_free()
                &&& unpublished(head)
                &&& nobody_waits() || unnameable(head)
            },
            _ => false,
        }
    }

    pub open spec fn rest(self) -> (nat, nat) {
        (self.again as nat, match self.stage {
            Stage::Recording => 8,
            Stage::Losing => 7,
            Stage::Calling { .. } => 6,
            Stage::Heading { .. } => 5,
            Stage::Timing { .. } | Stage::Beginning => 4,
            Stage::Fencing { .. } => 3,
            Stage::Naming => 2,
            Stage::Ending => 1,
            _ => 0,
        })
    }
}

impl<R, D, N, V, F> Law<Act<R, D, N, V>, Told<R, D, N, V, F>, Result<End<N>, Unfinished<F>>> for UnboundRun<N, F> {
    type Goal = ();

    open spec fn goal(&self) -> () { () }

    open spec fn awaits(&self, request: Act<R, D, N, V>) -> bool { self.asks(request) }

    open spec fn answers(request: Act<R, D, N, V>, answer: Told<R, D, N, V, F>) -> bool { answered(request, answer) }

    open spec fn meets(goal: (), end: Result<End<N>, Unfinished<F>>) -> bool { end matches Ok(End::Ended) ==> ended() }

    open spec fn left(&self) -> (nat, nat) { self.rest() }
}

}

/// Judges the id whose timer has come, and ends what is left under it.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        leads::<Act<R, D, N, V>, Told<R, D, N, V, F>, Result<End<N>, Unfinished<F>>, UnboundRun<N, F>>(out, ()),
        out == next::<R, D, N, V, F>(Act::Record, JUDGES_AGAIN, Stage::Recording),
))]
pub fn begin<R, D, N, V, F>() -> Turn<R, D, N, V, F> {
    Next::Ask(Act::Record, UnboundRun { again: JUDGES_AGAIN, stage: Stage::Recording })
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<N, F> UnboundRun<N, F> {
    /// The next act after `told`, or the end.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        ensures
            forall|act: Act<R, D, N, V>| #[trigger] self.asks(act) && #[trigger] answered(act, told)
                ==> leads::<Act<R, D, N, V>, Told<R, D, N, V, F>, Result<End<N>, Unfinished<F>>, UnboundRun<N, F>>(out, ()),
            out matches Next::Ask(_, run) ==> fewer(run.rest(), self.rest()),
            out == follows(self.again, self.stage, told),
    ))]
    pub fn on<R, D, V>(self, told: Told<R, D, N, V, F>) -> Turn<R, D, N, V, F> {
        let UnboundRun { again, stage } = self;
        match (stage, told) {
            (_, Told::Failed(why)) => Next::Done(Err(Unfinished::Failed(why))),
            (Stage::Recording, Told::Recorded(owner)) => match owner {
                Owner::Named(record) => Next::Ask(Act::Publish(record), UnboundRun { again, stage: Stage::Publishing }),
                Owner::Fork | Owner::Elsewhere => Next::Done(Ok(End::Settled)),
                Owner::Discarded { unborn } => if unborn {
                    Next::Ask(Act::Arm, UnboundRun { again, stage: Stage::Arming { ended: false } })
                } else {
                    Next::Done(Ok(End::Settled))
                },
                // A drop of its own would strand the retry of the discard.
                Owner::Discarding(discard) => Next::Ask(Act::Discard(discard), UnboundRun { again, stage: Stage::Discarding }),
                Owner::Nobody(record) => Next::Ask(Act::Loss(record), UnboundRun { again, stage: Stage::Losing }),
            },
            (Stage::Publishing, Told::Published) => Next::Done(Ok(End::Settled)),
            (Stage::Discarding, Told::Discarded) => Next::Done(Ok(End::Ended)),
            (Stage::Arming { ended }, Told::Armed) => Next::Done(Ok(if ended { End::Ended } else { End::Settled })),
            (Stage::Losing, Told::Loss(record, loss)) => {
                let pending = match loss {
                    Loss::Accepted => return Next::Done(Ok(End::Settled)),
                    Loss::Pending => true,
                    Loss::Free => false,
                };
                match record {
                    Some(record) => Next::Ask(Act::Caller(record), UnboundRun { again, stage: Stage::Calling { pending } }),
                    None => Next::Ask(
                        Act::Head, UnboundRun { again, stage: Stage::Heading { pending, recorded: false, waits: None } },
                    ),
                }
            }
            (Stage::Calling { pending }, Told::Caller(caller)) => match caller {
                Caller::Elsewhere => Next::Done(Ok(End::Settled)),
                Caller::Nobody =>
                    Next::Ask(Act::Head, UnboundRun { again, stage: Stage::Heading { pending, recorded: true, waits: None } }),
                Caller::Waits { name, until } => Next::Ask(
                    Act::Head, UnboundRun { again, stage: Stage::Heading { pending, recorded: true, waits: Some((name, until)) } },
                ),
            },
            (Stage::Heading { pending, recorded, waits }, Told::Head(found)) => match found {
                Found::Unborn => match waits {
                    Some((name, until)) =>
                        Next::Ask(Act::Time, UnboundRun { again, stage: Stage::Timing { pending, name, until } }),
                    None => if pending {
                        // A retry under the same key still births this id.
                        Next::Done(Err(Unfinished::LossPending))
                    } else if recorded {
                        Next::Ask(Act::Fence, UnboundRun { again, stage: Stage::Fencing { gone: None } })
                    } else {
                        Next::Ask(Act::Began, UnboundRun { again, stage: Stage::Beginning })
                    },
                },
                Found::Gone(why) => Next::Ask(Act::Fence, UnboundRun { again, stage: Stage::Fencing { gone: Some(why) } }),
                Found::Ended(head) => Next::Ask(Act::Finish(head), UnboundRun { again, stage: Stage::Finishing }),
                Found::Published => Next::Done(Ok(End::Settled)),
                Found::Unpublished(head) => {
                    // A delayed End of the lost database could still name this one, from this node or another. The timer stays
                    // armed until that head accepts it or moves past the version that the seal replaces.
                    if pending { return Next::Done(Err(Unfinished::LossPending)); }
                    match waits {
                        Some((name, _)) => Next::Ask(Act::Name(name, head), UnboundRun { again, stage: Stage::Naming }),
                        None => Next::Ask(Act::End(head), UnboundRun { again, stage: Stage::Ending }),
                    }
                }
            },
            (Stage::Timing { pending, name, until }, Told::Time(lo)) => {
                if let Some(lo) = lo {
                    if lo < until { return Next::Done(Ok(End::Kept(name))); }
                }
                if pending { return Next::Done(Err(Unfinished::LossPending)); }
                Next::Ask(Act::Fence, UnboundRun { again, stage: Stage::Fencing { gone: None } })
            }
            // The attempt stopped between its timer and its first record. Nothing was reserved, so the id stays free.
            (Stage::Beginning, Told::Began(began)) => if began {
                Next::Ask(Act::Fence, UnboundRun { again, stage: Stage::Fencing { gone: None } })
            } else {
                Next::Done(Ok(End::Settled))
            },
            (Stage::Fencing { .. }, Told::Fenced) =>
                Next::Ask(Act::Arm, UnboundRun { again, stage: Stage::Arming { ended: true } }),
            (Stage::Fencing { gone }, Told::Occupied) => match gone {
                Some(why) => Next::Done(Err(Unfinished::Gone(why))),
                None => {
                    if again == 0 { return Next::Done(Err(Unfinished::Moving)); }
                    Next::Ask(Act::Record, UnboundRun { again: again - 1, stage: Stage::Recording })
                }
            },
            (Stage::Finishing, Told::Finished) => Next::Done(Ok(End::Settled)),
            (Stage::Naming, Told::Named) => Next::Done(Ok(End::Settled)),
            (Stage::Naming, Told::Unnamed(head)) => Next::Ask(Act::End(head), UnboundRun { again, stage: Stage::Ending }),
            (Stage::Ending, Told::Ended) => Next::Done(Ok(End::Ended)),
            _ => Next::Done(Err(Unfinished::Unsettled)),
        }
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<R, D, N, V, F> Plan<Act<R, D, N, V>, Told<R, D, N, V, F>, Result<End<N>, Unfinished<F>>> for UnboundRun<N, F> {
    fn step(self, answer: Told<R, D, N, V, F>) -> Turn<R, D, N, V, F> {
        self.on(answer)
    }
}
