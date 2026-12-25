//! The point that survives a declared loss, without its I/O.
//!
//! The point is the newest one that the store holds. If it ends below the hot segment, somebody stopped before the end of the
//! segment before that one was published. So that end is recovered or registered first, and the store is read again. A loss
//! gives up records of the hot segment alone. The segment before it is given up too only after its keepers gave the recovery
//! nothing, and only if the point covers all that is older. `verification/verus/point_run` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use {rtdb_effects::plan::contract::{Law, fewer, leads}, vstd::prelude::*};

/// What the hot segment continues. `E` is the recorded end of a segment.
pub enum Below<E> {
    /// A segment that a quorum sealed, with its end if the hot segment records one.
    Sealed(Option<E>),
    /// A parked root.
    Parked,
    /// Its birth, or there is no hot segment.
    Nothing,
}

/// The newest point that the store holds.
pub struct Point<P> {
    pub durable: P,
    /// It covers everything below the hot segment.
    pub reaches: bool,
    /// It covers everything below the segment before the hot one.
    pub reaches_older: bool,
}

/// One act of the search.
pub enum Act {
    /// Read the newest point.
    Read,
    /// Derive and publish the end of the sealed segment from its keepers.
    Recover,
    /// Register the parked root that the hot segment names.
    Register,
}

/// What came of an act. `F` says why one failed.
pub enum Told<P, F> {
    /// `None`: the store holds no point.
    Point(Option<Point<P>>),
    Recovered,
    /// The keepers of the sealed segment gave the recovery nothing.
    GaveNothing(F),
    Registered,
    Failed(F),
}

/// What the loss continues.
pub enum Found<P, E> {
    /// Only records of the hot segment are given up.
    Whole(P),
    /// Records of the segment that ended at `end` are given up too, once every member of it was asked.
    GivenUp { durable: P, end: E },
}

pub enum Unfinished<P, E, F> {
    /// The answer belongs to another act.
    Unsettled,
    Failed(F),
    /// The point ends below the hot segment, or below the segment that ended at `older`. Nothing may be declared.
    Short { durable: P, older: Option<E> },
}

pub enum Stage<P> {
    Reading,
    Recovering { durable: P, reaches_older: bool },
    Registering,
    ReadingAgain,
}

/// The search below one hot segment, that waits for the answer to one act.
pub struct PointRun<P, E> {
    pub below: Below<E>,
    pub stage: Stage<P>,
}

pub type End<P, E, F> = Result<Option<Found<P, E>>, Unfinished<P, E, F>>;

pub type Turn<P, E, F> = Next<Act, PointRun<P, E>, End<P, E, F>>;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

// The facts about the lost database. They have no definition, so whatever is proved holds for every history.

/// `durable` covers everything below the hot segment.
pub uninterp spec fn reaches<P>(durable: P) -> bool;
/// `durable` covers everything below the segment before the hot one.
pub uninterp spec fn reaches_older<P>(durable: P) -> bool;
/// The keepers of the sealed segment gave a recovery nothing.
pub uninterp spec fn gave_nothing() -> bool;

pub open spec fn answered<P, F>(act: Act, told: Told<P, F>) -> bool {
    match (act, told) {
        (Act::Read, Told::Point(Some(point))) =>
            point.reaches == reaches(point.durable) && point.reaches_older == reaches_older(point.durable),
        (Act::Read, Told::Point(None)) => true,
        (Act::Recover, Told::Recovered) => true,
        (Act::Recover, Told::GaveNothing(_)) => gave_nothing(),
        (Act::Register, Told::Registered) => true,
        (_, Told::Failed(_)) => true,
        _ => false,
    }
}

pub open spec fn next<P, E, F>(act: Act, below: Below<E>, stage: Stage<P>) -> Turn<P, E, F> {
    Next::Ask(act, PointRun { below, stage })
}

pub open spec fn ends<P, E, F>(end: End<P, E, F>) -> Turn<P, E, F> { Next::Done(end) }

impl<P, E> PointRun<P, E> {
    /// The run waits for the answer to `act`.
    pub open spec fn asks(self, act: Act) -> bool {
        match (self.stage, act) {
            (Stage::Reading | Stage::ReadingAgain, Act::Read) => true,
            (Stage::Recovering { durable, reaches_older: older }, Act::Recover) =>
                self.below is Sealed && older == reaches_older(durable),
            (Stage::Registering, Act::Register) => self.below is Parked,
            _ => false,
        }
    }

    pub open spec fn rest(self) -> (nat, nat) {
        (0, match self.stage {
            Stage::Reading => 2,
            Stage::Recovering { .. } | Stage::Registering => 1,
            Stage::ReadingAgain => 0,
        })
    }
}

impl<P, E, F> Law<Act, Told<P, F>, End<P, E, F>> for PointRun<P, E> {
    type Goal = Below<E>;

    open spec fn goal(&self) -> Below<E> { self.below }

    open spec fn awaits(&self, request: Act) -> bool { self.asks(request) }

    open spec fn answers(request: Act, answer: Told<P, F>) -> bool { answered(request, answer) }

    /// Whatever the loss continues reaches the hot segment. Or it reaches the segment before that one, whose keepers gave
    /// nothing and whose end the hot segment records.
    open spec fn meets(goal: Below<E>, end: End<P, E, F>) -> bool {
        match end {
            Ok(Some(Found::Whole(durable))) => reaches(durable),
            Ok(Some(Found::GivenUp { durable, end })) => goal == Below::Sealed(Some(end)) && gave_nothing() && reaches_older(durable),
            _ => true,
        }
    }

    open spec fn left(&self) -> (nat, nat) { self.rest() }
}

}

/// Looks for the point that survives below the hot segment, which continues `below`.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        leads::<Act, Told<P, F>, End<P, E, F>, PointRun<P, E>>(out, below),
        out == next::<P, E, F>(Act::Read, below, Stage::Reading),
))]
pub fn begin<P, E, F>(below: Below<E>) -> Turn<P, E, F> {
    Next::Ask(Act::Read, PointRun { below, stage: Stage::Reading })
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<P, E> PointRun<P, E> {
    /// The next act after `told`, or the end.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        ensures
            forall|act: Act| #[trigger] self.asks(act) && #[trigger] answered(act, told)
                ==> leads::<Act, Told<P, F>, End<P, E, F>, PointRun<P, E>>(out, self.below),
            out matches Next::Ask(_, run) ==> fewer(run.rest(), self.rest()),
            match (self.stage, told) {
                (_, Told::Failed(why)) => out == ends::<P, E, F>(Err(Unfinished::Failed(why))),
                (Stage::Reading | Stage::ReadingAgain, Told::Point(None)) => out == ends::<P, E, F>(Ok(None)),
                (Stage::Reading, Told::Point(Some(point))) => out == if point.reaches {
                    ends::<P, E, F>(Ok(Some(Found::Whole(point.durable))))
                } else {
                    match self.below {
                        Below::Sealed(_) => next::<P, E, F>(Act::Recover, self.below,
                            Stage::Recovering { durable: point.durable, reaches_older: point.reaches_older }),
                        Below::Parked => next::<P, E, F>(Act::Register, self.below, Stage::Registering),
                        Below::Nothing => next::<P, E, F>(Act::Read, self.below, Stage::ReadingAgain),
                    }
                },
                (Stage::Recovering { .. }, Told::Recovered) | (Stage::Registering, Told::Registered) =>
                    out == next::<P, E, F>(Act::Read, self.below, Stage::ReadingAgain),
                // Only the members of that one segment are asked. An older one that no root covers can still be stored whole.
                (Stage::Recovering { durable, reaches_older }, Told::GaveNothing(why)) => out == match self.below {
                    Below::Sealed(Some(end)) => if reaches_older {
                        ends::<P, E, F>(Ok(Some(Found::GivenUp { durable, end })))
                    } else {
                        ends::<P, E, F>(Err(Unfinished::Short { durable, older: Some(end) }))
                    },
                    _ => ends::<P, E, F>(Err(Unfinished::Failed(why))),
                },
                (Stage::ReadingAgain, Told::Point(Some(point))) => out == if point.reaches {
                    ends::<P, E, F>(Ok(Some(Found::Whole(point.durable))))
                } else {
                    ends::<P, E, F>(Err(Unfinished::Short { durable: point.durable, older: None }))
                },
                _ => out == ends::<P, E, F>(Err(Unfinished::Unsettled)),
            },
    ))]
    pub fn on<F>(self, told: Told<P, F>) -> Turn<P, E, F> {
        let PointRun { below, stage } = self;
        match (stage, told) {
            (_, Told::Failed(why)) => Next::Done(Err(Unfinished::Failed(why))),
            (Stage::Reading | Stage::ReadingAgain, Told::Point(None)) => Next::Done(Ok(None)),
            (Stage::Reading, Told::Point(Some(point))) => {
                let Point { durable, reaches, reaches_older } = point;
                if reaches { return Next::Done(Ok(Some(Found::Whole(durable)))); }
                match below {
                    Below::Sealed(end) => Next::Ask(
                        Act::Recover, PointRun { below: Below::Sealed(end), stage: Stage::Recovering { durable, reaches_older } }),
                    Below::Parked => Next::Ask(Act::Register, PointRun { below: Below::Parked, stage: Stage::Registering }),
                    Below::Nothing => Next::Ask(Act::Read, PointRun { below: Below::Nothing, stage: Stage::ReadingAgain }),
                }
            }
            (Stage::Recovering { .. }, Told::Recovered) | (Stage::Registering, Told::Registered) =>
                Next::Ask(Act::Read, PointRun { below, stage: Stage::ReadingAgain }),
            (Stage::Recovering { durable, reaches_older }, Told::GaveNothing(why)) => match below {
                Below::Sealed(Some(end)) => if reaches_older {
                    Next::Done(Ok(Some(Found::GivenUp { durable, end })))
                } else {
                    Next::Done(Err(Unfinished::Short { durable, older: Some(end) }))
                },
                _ => Next::Done(Err(Unfinished::Failed(why))),
            },
            (Stage::ReadingAgain, Told::Point(Some(point))) => {
                let Point { durable, reaches, .. } = point;
                if reaches {
                    Next::Done(Ok(Some(Found::Whole(durable))))
                } else {
                    Next::Done(Err(Unfinished::Short { durable, older: None }))
                }
            }
            _ => Next::Done(Err(Unfinished::Unsettled)),
        }
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<P, E, F> Plan<Act, Told<P, F>, End<P, E, F>> for PointRun<P, E> {
    fn step(self, answer: Told<P, F>) -> Turn<P, E, F> {
        self.on(answer)
    }
}
