//! The acts of a due roll, without their I/O.
//!
//! A segment that is not fenced rolls in place under its writer. A fenced one takes its writer down first: the writer is
//! withdrawn, this node gives its seat up, the segment is sealed onto fresh members, and a fresh writer opens above it. That
//! writer is seated only after the head was read again. One that is not seated is closed.
//! `verification/verus/roll_run` mounts this file. `wake_step` says which writer is due, `tenure` which one goes on.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use {rtdb_effects::plan::contract::{Law, fewer, leads}, vstd::prelude::*};

/// One act of a roll. `W` is a withdrawn writer, `K` one whose seal was refused before any fence, `O` a segment that a fresh
/// writer opens on, `S` that writer and `N` its seat.
pub enum Act<W, K, O, S, N> {
    /// Read whether the head is under quarantine.
    Mark,
    /// Ask the writer to roll its segment.
    Roll,
    /// Take the writer down once every append in flight returned.
    Withdraw,
    /// Give this node's seat up.
    Release,
    /// Seal the segment onto fresh members with the capability of its writer.
    Reseal(W),
    /// Go on with the segment that the refused seal left.
    Reopen(K),
    Open(O),
    /// Read the head again, and whether it finds the fresh writer.
    Confirm(S),
    Install(N),
    Close(S),
}

/// What came of an act. `F` says why one failed.
pub enum Told<W, K, O, S, N, F> {
    Marked(bool),
    InPlace,
    /// The segment is not due.
    Idle,
    /// Another writer took the head.
    Lost,
    /// The segment is fenced, and its writer appends no more.
    Fenced,
    /// The roll failed after it withdrew the writer.
    Vacated(F),
    /// `None`: this node has no capability to seal the segment with.
    Withdrawn(Option<W>),
    Released,
    Won(O),
    /// The seal was refused before any fence.
    Unfenced(K),
    Opened(S),
    /// The replay withdrew the fresh writer, or it opened in another tenure.
    Strayed(S),
    Confirmed(N),
    /// The head does not find the fresh writer, or could not be read.
    Refused(S, F),
    Installed,
    Closed,
    Failed(F),
}

#[derive(Clone, Copy)]
pub enum End {
    Kept,
    InPlace,
    /// A fresh writer of the same tenure is seated.
    Reseated,
    /// This node holds no writer.
    Released,
}

pub enum Unfinished<F> {
    /// The answer belongs to another act.
    Unsettled,
    Failed(F),
}

/// What follows once the seat is given up.
pub enum Then<W, F> {
    Reseal(W),
    Tell,
    Fail(F),
}

pub enum Stage<W, F> {
    Marking,
    Rolling,
    Withdrawing,
    Releasing(Then<W, F>),
    Resealing,
    Reopening,
    Opening,
    Confirming,
    Installing,
    /// Closes a writer that is not seated. `Some`: the caller hears why.
    Closing(Option<F>),
}

pub struct RollRun<W, F> {
    pub stage: Stage<W, F>,
}

pub type Turn<W, K, O, S, N, F> = Next<Act<W, K, O, S, N>, RollRun<W, F>, Result<End, Unfinished<F>>>;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

// The facts about the database at hand. They have no definition, so whatever is proved holds for every history.

/// The writer rolled its segment in place.
pub uninterp spec fn rolled() -> bool;
/// This node gave its seat up.
pub uninterp spec fn vacant() -> bool;
/// `won` is a segment that this node may open a writer on.
pub uninterp spec fn won<O>(won: O) -> bool;
/// `writer` is open and not seated.
pub uninterp spec fn open<S>(writer: S) -> bool;
/// The head finds the writer of `seat`, in the tenure that rolled.
pub uninterp spec fn found<N>(seat: N) -> bool;
/// The fresh writer is seated.
pub uninterp spec fn seated() -> bool;

pub open spec fn answered<W, K, O, S, N, F>(act: Act<W, K, O, S, N>, told: Told<W, K, O, S, N, F>) -> bool {
    match (act, told) {
        (_, Told::Failed(_)) => true,
        (Act::Mark, Told::Marked(_)) => true,
        (Act::Roll, Told::InPlace) => rolled(),
        (Act::Roll, Told::Idle | Told::Lost | Told::Fenced | Told::Vacated(_)) => true,
        (Act::Withdraw, Told::Withdrawn(_)) => true,
        (Act::Release, Told::Released) => vacant(),
        (Act::Reseal(_), Told::Won(segment)) => won(segment),
        (Act::Reseal(_), Told::Unfenced(_)) => true,
        (Act::Reopen(_), Told::Won(segment)) => won(segment),
        (Act::Open(_), Told::Opened(writer) | Told::Strayed(writer)) => open(writer),
        (Act::Confirm(_), Told::Confirmed(seat)) => found(seat),
        (Act::Confirm(_), Told::Refused(writer, _)) => open(writer),
        (Act::Install(_), Told::Installed) => seated(),
        (Act::Close(_), Told::Closed) => true,
        _ => false,
    }
}

pub open spec fn ends<W, K, O, S, N, F>(end: Result<End, Unfinished<F>>) -> Turn<W, K, O, S, N, F> { Next::Done(end) }

pub open spec fn goes<W, K, O, S, N, F>(act: Act<W, K, O, S, N>, stage: Stage<W, F>) -> Turn<W, K, O, S, N, F> {
    Next::Ask(act, RollRun { stage })
}

impl<W, F> RollRun<W, F> {
    pub open spec fn follows<K, O, S, N>(self, told: Told<W, K, O, S, N, F>) -> Turn<W, K, O, S, N, F> {
        match (self.stage, told) {
            (Stage::Withdrawing, Told::Failed(why)) => goes(Act::Release, Stage::Releasing(Then::Fail(why))),
            (_, Told::Failed(why)) => ends(Err(Unfinished::Failed(why))),
            (Stage::Marking, Told::Marked(marked)) =>
                if marked { goes(Act::Release, Stage::Releasing(Then::Tell)) } else { goes(Act::Roll, Stage::Rolling) },
            (Stage::Rolling, Told::InPlace) => ends(Ok(End::InPlace)),
            (Stage::Rolling, Told::Idle) => ends(Ok(End::Kept)),
            (Stage::Rolling, Told::Lost) => goes(Act::Release, Stage::Releasing(Then::Tell)),
            (Stage::Rolling, Told::Vacated(why)) => goes(Act::Release, Stage::Releasing(Then::Fail(why))),
            (Stage::Rolling, Told::Fenced) => goes(Act::Withdraw, Stage::Withdrawing),
            (Stage::Withdrawing, Told::Withdrawn(Some(writer))) => goes(Act::Release, Stage::Releasing(Then::Reseal(writer))),
            (Stage::Withdrawing, Told::Withdrawn(None)) => goes(Act::Release, Stage::Releasing(Then::Tell)),
            (Stage::Releasing(then), Told::Released) => match then {
                Then::Reseal(writer) => goes(Act::Reseal(writer), Stage::Resealing),
                Then::Tell => ends(Ok(End::Released)),
                Then::Fail(why) => ends(Err(Unfinished::Failed(why))),
            },
            (Stage::Resealing, Told::Won(segment)) => goes(Act::Open(segment), Stage::Opening),
            (Stage::Resealing, Told::Unfenced(kept)) => goes(Act::Reopen(kept), Stage::Reopening),
            (Stage::Reopening, Told::Won(segment)) => goes(Act::Open(segment), Stage::Opening),
            (Stage::Opening, Told::Opened(writer)) => goes(Act::Confirm(writer), Stage::Confirming),
            (Stage::Opening, Told::Strayed(writer)) => goes(Act::Close(writer), Stage::Closing(None)),
            (Stage::Confirming, Told::Confirmed(seat)) => goes(Act::Install(seat), Stage::Installing),
            (Stage::Confirming, Told::Refused(writer, why)) => goes(Act::Close(writer), Stage::Closing(Some(why))),
            (Stage::Installing, Told::Installed) => ends(Ok(End::Reseated)),
            (Stage::Closing(None), Told::Closed) => ends(Ok(End::Released)),
            (Stage::Closing(Some(why)), Told::Closed) => ends(Err(Unfinished::Failed(why))),
            _ => ends(Err(Unfinished::Unsettled)),
        }
    }

    /// The run waits for the answer to `act`, and what `act` stands on is known.
    pub open spec fn asks<K, O, S, N>(self, act: Act<W, K, O, S, N>) -> bool {
        match (self.stage, act) {
            (Stage::Marking, Act::Mark) | (Stage::Rolling, Act::Roll) | (Stage::Withdrawing, Act::Withdraw) => true,
            (Stage::Releasing(_), Act::Release) => true,
            (Stage::Resealing, Act::Reseal(_)) | (Stage::Reopening, Act::Reopen(_)) => vacant(),
            (Stage::Opening, Act::Open(segment)) => vacant() && won(segment),
            (Stage::Confirming, Act::Confirm(writer)) => vacant() && open(writer),
            (Stage::Installing, Act::Install(seat)) => vacant() && found(seat),
            (Stage::Closing(_), Act::Close(writer)) => vacant() && open(writer),
            _ => false,
        }
    }

    pub open spec fn rest(self) -> (nat, nat) {
        (0, match self.stage {
            Stage::Marking => 9,
            Stage::Rolling => 8,
            Stage::Withdrawing => 7,
            Stage::Releasing(Then::Reseal(_)) => 6,
            Stage::Resealing => 5,
            Stage::Reopening => 4,
            Stage::Opening => 3,
            Stage::Confirming => 2,
            _ => 1,
        })
    }
}

impl<W, K, O, S, N, F> Law<Act<W, K, O, S, N>, Told<W, K, O, S, N, F>, Result<End, Unfinished<F>>> for RollRun<W, F> {
    type Goal = ();

    open spec fn goal(&self) -> () { () }

    open spec fn awaits(&self, request: Act<W, K, O, S, N>) -> bool { self.asks(request) }

    open spec fn answers(request: Act<W, K, O, S, N>, answer: Told<W, K, O, S, N, F>) -> bool { answered(request, answer) }

    open spec fn meets(goal: (), end: Result<End, Unfinished<F>>) -> bool {
        match end {
            Ok(End::InPlace) => rolled(),
            Ok(End::Reseated) => seated(),
            Ok(End::Released) => vacant(),
            Ok(End::Kept) | Err(_) => true,
        }
    }

    open spec fn left(&self) -> (nat, nat) { self.rest() }
}

}

/// Begins the roll of a segment that is due.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        leads::<Act<W, K, O, S, N>, Told<W, K, O, S, N, F>, Result<End, Unfinished<F>>, RollRun<W, F>>(out, ()),
        out == goes::<W, K, O, S, N, F>(Act::Mark, Stage::Marking),
))]
pub fn begin<W, K, O, S, N, F>() -> Turn<W, K, O, S, N, F> {
    Next::Ask(Act::Mark, RollRun { stage: Stage::Marking })
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == goes::<W, K, O, S, N, F>(act, stage)))]
fn go<W, K, O, S, N, F>(act: Act<W, K, O, S, N>, stage: Stage<W, F>) -> Turn<W, K, O, S, N, F> {
    Next::Ask(act, RollRun { stage })
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<W, F> RollRun<W, F> {
    /// The next act after `told`, or the end.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        ensures
            forall|act: Act<W, K, O, S, N>| #[trigger] self.asks(act) && #[trigger] answered(act, told)
                ==> leads::<Act<W, K, O, S, N>, Told<W, K, O, S, N, F>, Result<End, Unfinished<F>>, RollRun<W, F>>(out, ()),
            out matches Next::Ask(_, run) ==> fewer(run.rest(), self.rest()),
            out == self.follows(told),
    ))]
    pub fn on<K, O, S, N>(self, told: Told<W, K, O, S, N, F>) -> Turn<W, K, O, S, N, F> {
        match (self.stage, told) {
            (Stage::Withdrawing, Told::Failed(why)) => go(Act::Release, Stage::Releasing(Then::Fail(why))),
            (_, Told::Failed(why)) => Next::Done(Err(Unfinished::Failed(why))),
            // The grant was judged before another node's mark. A marked head waits as it is for its resolution, which its own
            // roll would only move further away.
            (Stage::Marking, Told::Marked(marked)) =>
                if marked { go(Act::Release, Stage::Releasing(Then::Tell)) } else { go(Act::Roll, Stage::Rolling) },
            (Stage::Rolling, Told::InPlace) => Next::Done(Ok(End::InPlace)),
            (Stage::Rolling, Told::Idle) => Next::Done(Ok(End::Kept)),
            // A lost roll is never tried again in place.
            (Stage::Rolling, Told::Lost) => go(Act::Release, Stage::Releasing(Then::Tell)),
            (Stage::Rolling, Told::Vacated(why)) => go(Act::Release, Stage::Releasing(Then::Fail(why))),
            (Stage::Rolling, Told::Fenced) => go(Act::Withdraw, Stage::Withdrawing),
            (Stage::Withdrawing, Told::Withdrawn(Some(writer))) => go(Act::Release, Stage::Releasing(Then::Reseal(writer))),
            // The head stays with no writer here, which the next wake seals onward.
            (Stage::Withdrawing, Told::Withdrawn(None)) => go(Act::Release, Stage::Releasing(Then::Tell)),
            (Stage::Releasing(then), Told::Released) => match then {
                Then::Reseal(writer) => go(Act::Reseal(writer), Stage::Resealing),
                Then::Tell => Next::Done(Ok(End::Released)),
                Then::Fail(why) => Next::Done(Err(Unfinished::Failed(why))),
            },
            (Stage::Resealing, Told::Won(segment)) => go(Act::Open(segment), Stage::Opening),
            (Stage::Resealing, Told::Unfenced(kept)) => go(Act::Reopen(kept), Stage::Reopening),
            (Stage::Reopening, Told::Won(segment)) => go(Act::Open(segment), Stage::Opening),
            (Stage::Opening, Told::Opened(writer)) => go(Act::Confirm(writer), Stage::Confirming),
            (Stage::Opening, Told::Strayed(writer)) => go(Act::Close(writer), Stage::Closing(None)),
            (Stage::Confirming, Told::Confirmed(seat)) => go(Act::Install(seat), Stage::Installing),
            (Stage::Confirming, Told::Refused(writer, why)) => go(Act::Close(writer), Stage::Closing(Some(why))),
            (Stage::Installing, Told::Installed) => Next::Done(Ok(End::Reseated)),
            (Stage::Closing(None), Told::Closed) => Next::Done(Ok(End::Released)),
            (Stage::Closing(Some(why)), Told::Closed) => Next::Done(Err(Unfinished::Failed(why))),
            _ => Next::Done(Err(Unfinished::Unsettled)),
        }
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<W, K, O, S, N, F> Plan<Act<W, K, O, S, N>, Told<W, K, O, S, N, F>, Result<End, Unfinished<F>>> for RollRun<W, F> {
    fn step(self, answer: Told<W, K, O, S, N, F>) -> Turn<W, K, O, S, N, F> {
        self.on(answer)
    }
}
