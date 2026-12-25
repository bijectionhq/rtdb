//! The settlement of an End seal, without its I/O.
//!
//! One envelope is sent over one head version. An answer that settles the seal ends the run. After any other one the head is
//! read, because a send without an answer can still have landed, or land later: a head that did not move takes the same
//! envelope again, a bounded number of times. An End right after that version is this act's only if it selects this envelope.
//! Where no read settles the seal the caller hears that, and never a refusal. `verification/verus/end_run` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_effects::plan::{Next, Plan};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use {rtdb_effects::plan::contract::{Law, fewer, leads}, vstd::prelude::*};

/// One act of the settlement. `H` is a head as it was read.
pub enum Act<H> {
    /// Send the envelope. Each send is the same one.
    Send,
    /// Read the head.
    Look,
    /// Read which envelope the End `H` selects.
    Select(H),
}

/// What Logkeeper's settlement says of the head that was read (`Next::settle_unknown`), name by name.
#[derive(Clone, Copy)]
pub enum Settlement {
    Landed,
    Moved,
    Resend,
    Reprepare,
    Stale,
    Superseded,
}

/// What came of an act. `R` is a refusal of the log, `W` what a send met that settles nothing, and `F` why the run can't go on.
pub enum Told<H, R, W, F> {
    /// The seal stands, and the head was checked against the envelope.
    Sealed(H),
    /// The log refused while no send was in doubt.
    Refused(R),
    /// The send was not answered, or was refused for a head that has moved, which an earlier send may have done.
    Unsettled(W),
    /// `ended_next`: the head is an End right after the version that the envelope replaces.
    Seen { says: Settlement, ended_next: bool, head: H },
    /// The head did not answer.
    Silent,
    Selected { same: bool, head: H },
    Failed(F),
}

pub enum Unfinished<H, R, W, F> {
    /// Nothing was sealed.
    Refused(R),
    /// This act did not land, and never will: `H` is the head that passed it.
    Passed(H),
    /// Nothing says whether it landed, and this is what the last send met.
    Unsettled(W),
    /// The head went on past what a read can tell.
    Unclear,
    /// The answer belongs to another act.
    Mixed,
    Failed(F),
}

pub enum Stage<W> {
    Sending,
    Looking { sent: W },
    Selecting,
}

/// An End seal that waits for the answer to one act, and can be sent `more` times.
pub struct EndRun<W> {
    pub more: u64,
    pub stage: Stage<W>,
}

pub type Turn<H, R, W, F> = Next<Act<H>, EndRun<W>, Result<H, Unfinished<H, R, W, F>>>;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

// The facts about the head at hand. They have no definition, so whatever is proved holds for every history.

/// `head` is an End right after the version that the envelope replaces.
pub uninterp spec fn follows_next<H>(head: H) -> bool;
/// `head` is that End, and it selects this envelope.
pub uninterp spec fn ours<H>(head: H) -> bool;
/// `head` replaced that version, and this envelope is not what did it, so no send of it can land any more.
pub uninterp spec fn passed<H>(head: H) -> bool;
/// The log refused, and no send of this call is in doubt.
pub uninterp spec fn untouched() -> bool;

pub open spec fn answered<H, R, W, F>(act: Act<H>, told: Told<H, R, W, F>) -> bool {
    match (act, told) {
        (_, Told::Failed(_)) => true,
        (Act::Send, Told::Sealed(head)) => ours(head),
        (Act::Send, Told::Refused(_)) => untouched(),
        (Act::Send, Told::Unsettled(_)) => true,
        (Act::Look, Told::Seen { says, ended_next, head }) => {
            &&& ended_next ==> follows_next(head)
            &&& says is Reprepare ==> passed(head)
            &&& says is Moved && !ended_next ==> passed(head)
        },
        (Act::Look, Told::Silent) => true,
        // Another envelope in the End right after the version is another act's.
        (Act::Select(asked), Told::Selected { same, head }) =>
            head == asked && (same ==> ours(head)) && (!same && follows_next(head) ==> passed(head)),
        _ => false,
    }
}

pub open spec fn next<H, R, W, F>(act: Act<H>, more: u64, stage: Stage<W>) -> Turn<H, R, W, F> {
    Next::Ask(act, EndRun { more, stage })
}

pub open spec fn fails<H, R, W, F>(why: Unfinished<H, R, W, F>) -> Turn<H, R, W, F> { Next::Done(Err(why)) }

/// What follows a read of the head after a send that met `sent`.
pub open spec fn judged<H, R, W, F>(more: u64, sent: W, says: Settlement, ended_next: bool, head: H) -> Turn<H, R, W, F> {
    match says {
        Settlement::Resend | Settlement::Stale =>
            if more > 0 { next(Act::Send, (more - 1) as u64, Stage::Sending) } else { fails(Unfinished::Unsettled(sent)) },
        Settlement::Landed => if ended_next { next(Act::Select(head), more, Stage::Selecting) } else { fails(Unfinished::Unclear) },
        Settlement::Moved => if ended_next { next(Act::Select(head), more, Stage::Selecting) } else { fails(Unfinished::Passed(head)) },
        Settlement::Reprepare => fails(Unfinished::Passed(head)),
        Settlement::Superseded => fails(Unfinished::Unclear),
    }
}

impl<W> EndRun<W> {
    /// The run waits for the answer to `act`, and what `act` stands on is known.
    pub open spec fn asks<H>(self, act: Act<H>) -> bool {
        match (self.stage, act) {
            (Stage::Sending, Act::Send) => true,
            (Stage::Looking { .. }, Act::Look) => true,
            (Stage::Selecting, Act::Select(head)) => follows_next(head),
            _ => false,
        }
    }

    pub open spec fn rest(self) -> (nat, nat) {
        (self.more as nat, match self.stage {
            Stage::Sending => 2,
            Stage::Looking { .. } => 1,
            Stage::Selecting => 0,
        })
    }
}

impl<H, R, W, F> Law<Act<H>, Told<H, R, W, F>, Result<H, Unfinished<H, R, W, F>>> for EndRun<W> {
    type Goal = ();

    open spec fn goal(&self) -> () { () }

    open spec fn awaits(&self, request: Act<H>) -> bool { self.asks(request) }

    open spec fn answers(request: Act<H>, answer: Told<H, R, W, F>) -> bool { answered(request, answer) }

    /// "Sealed" names this act's own End, and a refusal means that this act ends nothing, now or later.
    open spec fn meets(goal: (), end: Result<H, Unfinished<H, R, W, F>>) -> bool {
        match end {
            Ok(head) => ours(head),
            Err(why) => match why {
                Unfinished::Refused(_) => untouched(),
                Unfinished::Passed(head) => passed(head),
                _ => true,
            },
        }
    }

    open spec fn left(&self) -> (nat, nat) { self.rest() }
}

}

/// Sends the envelope, and again at most `more` times.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        leads::<Act<H>, Told<H, R, W, F>, Result<H, Unfinished<H, R, W, F>>, EndRun<W>>(out, ()),
        out == next::<H, R, W, F>(Act::Send, more, Stage::Sending),
))]
pub fn begin<H, R, W, F>(more: u64) -> Turn<H, R, W, F> {
    Next::Ask(Act::Send, EndRun { more, stage: Stage::Sending })
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<W> EndRun<W> {
    /// The next act after `told`, or the end.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        ensures
            forall|act: Act<H>| #[trigger] self.asks(act) && #[trigger] answered(act, told)
                ==> leads::<Act<H>, Told<H, R, W, F>, Result<H, Unfinished<H, R, W, F>>, EndRun<W>>(out, ()),
            out matches Next::Ask(_, run) ==> fewer(run.rest(), self.rest()),
            match (self.stage, told) {
                (_, Told::Failed(why)) => out == fails::<H, R, W, F>(Unfinished::Failed(why)),
                (Stage::Sending, Told::Sealed(head)) =>
                    out == Next::<Act<H>, EndRun<W>, Result<H, Unfinished<H, R, W, F>>>::Done(Ok(head)),
                (Stage::Sending, Told::Refused(refusal)) => out == fails::<H, R, W, F>(Unfinished::Refused(refusal)),
                (Stage::Sending, Told::Unsettled(sent)) =>
                    out == next::<H, R, W, F>(Act::Look, self.more, Stage::Looking { sent }),
                (Stage::Looking { sent }, Told::Seen { says, ended_next, head }) =>
                    out == judged::<H, R, W, F>(self.more, sent, says, ended_next, head),
                (Stage::Looking { sent }, Told::Silent) => out == fails::<H, R, W, F>(Unfinished::Unsettled(sent)),
                (Stage::Selecting, Told::Selected { same, head }) => out == if same {
                    Next::<Act<H>, EndRun<W>, Result<H, Unfinished<H, R, W, F>>>::Done(Ok(head))
                } else {
                    fails::<H, R, W, F>(Unfinished::Passed(head))
                },
                _ => out == fails::<H, R, W, F>(Unfinished::Mixed),
            },
    ))]
    pub fn on<H, R, F>(self, told: Told<H, R, W, F>) -> Turn<H, R, W, F> {
        let EndRun { more, stage } = self;
        match (stage, told) {
            (_, Told::Failed(why)) => Next::Done(Err(Unfinished::Failed(why))),
            (Stage::Sending, Told::Sealed(head)) => Next::Done(Ok(head)),
            (Stage::Sending, Told::Refused(refusal)) => Next::Done(Err(Unfinished::Refused(refusal))),
            (Stage::Sending, Told::Unsettled(sent)) => Next::Ask(Act::Look, EndRun { more, stage: Stage::Looking { sent } }),
            (Stage::Looking { sent }, Told::Seen { says, ended_next, head }) => match says {
                Settlement::Resend | Settlement::Stale => if more > 0 {
                    Next::Ask(Act::Send, EndRun { more: more - 1, stage: Stage::Sending })
                } else {
                    Next::Done(Err(Unfinished::Unsettled(sent)))
                },
                Settlement::Landed => if ended_next {
                    Next::Ask(Act::Select(head), EndRun { more, stage: Stage::Selecting })
                } else {
                    Next::Done(Err(Unfinished::Unclear))
                },
                Settlement::Moved => if ended_next {
                    Next::Ask(Act::Select(head), EndRun { more, stage: Stage::Selecting })
                } else {
                    Next::Done(Err(Unfinished::Passed(head)))
                },
                Settlement::Reprepare => Next::Done(Err(Unfinished::Passed(head))),
                Settlement::Superseded => Next::Done(Err(Unfinished::Unclear)),
            },
            (Stage::Looking { sent }, Told::Silent) => Next::Done(Err(Unfinished::Unsettled(sent))),
            (Stage::Selecting, Told::Selected { same, head }) => if same {
                Next::Done(Ok(head))
            } else {
                Next::Done(Err(Unfinished::Passed(head)))
            },
            _ => Next::Done(Err(Unfinished::Mixed)),
        }
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<H, R, W, F> Plan<Act<H>, Told<H, R, W, F>, Result<H, Unfinished<H, R, W, F>>> for EndRun<W> {
    fn step(self, answer: Told<H, R, W, F>) -> Turn<H, R, W, F> {
        self.on(answer)
    }
}
