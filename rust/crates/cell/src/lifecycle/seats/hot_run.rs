//! The Open seal of a takeover, without its I/O.
//!
//! A send without an answer can have landed, or land later. So the head is read. An Open that landed unheard gives this node no
//! writer, and nothing in the head says whose it is: like every other seal in between it is told as a head that moved, and the
//! next wake fences it. Only a head that no seal moved takes another send, a bounded number of times. A handoff is pinned to
//! the version that was handed over, so there an edit beside the seal ends it too. `verification/verus/hot_run` mounts this
//! file.

#![allow(unexpected_cfgs)]

use crate::lifecycle::end_run::Settlement;
use rtdb_effects::plan::{Next, Plan};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use {rtdb_effects::plan::contract::{Law, fewer, leads}, vstd::prelude::*};

/// One act of the takeover.
pub enum Act {
    /// Send the seal over the version that was judged.
    Send,
    /// Read the head.
    Look,
}

/// What came of an act. `S` is the installed head with its writer, `H` a head as it was read, `R` a refusal of the log, and `F`
/// why the run can't go on.
pub enum Told<S, H, R, F> {
    Won(S),
    Refused(R),
    /// The send was not answered.
    Unknown,
    /// Logkeeper's settlement of the unanswered send by this head.
    Seen { says: Settlement, head: H },
    Failed(F),
}

pub enum Unfinished<H, R, F> {
    Refused(R),
    /// Another version stands, perhaps by this very seal, and this node holds no writer of it.
    Moved(H),
    /// Nothing says whether a send landed or will.
    Unsettled,
    /// The answer belongs to another act.
    Mixed,
    Failed(F),
}

pub enum Stage {
    Sending,
    Looking,
}

/// A takeover that waits for the answer to one act, and can be sent `more` times.
pub struct HotRun {
    pub more: u32,
    pub pinned: bool,
    pub stage: Stage,
}

pub type End<S, H, R, F> = Result<S, Unfinished<H, R, F>>;

pub type Turn<S, H, R, F> = Next<Act, HotRun, End<S, H, R, F>>;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

// The facts about the head at hand. They have no definition, so whatever is proved holds for every history.

/// `seal` is this node's own, and it holds the writer.
pub uninterp spec fn won<S>(seal: S) -> bool;
/// `head` stands at another version than the one that was judged.
pub uninterp spec fn moved<H>(head: H) -> bool;

pub open spec fn answered<S, H, R, F>(act: Act, told: Told<S, H, R, F>) -> bool {
    match (act, told) {
        (_, Told::Failed(_)) => true,
        (Act::Send, Told::Won(seal)) => won(seal),
        (Act::Send, Told::Refused(_) | Told::Unknown) => true,
        (Act::Look, Told::Seen { says, head }) => !(says is Resend) && !(says is Stale) ==> moved(head),
        _ => false,
    }
}

pub open spec fn goes<S, H, R, F>(act: Act, more: u32, pinned: bool, stage: Stage) -> Turn<S, H, R, F> {
    Next::Ask(act, HotRun { more, pinned, stage })
}

pub open spec fn ends<S, H, R, F>(end: End<S, H, R, F>) -> Turn<S, H, R, F> { Next::Done(end) }

/// The seal is sent again, or given up after the last send.
pub open spec fn again<S, H, R, F>(more: u32, pinned: bool) -> Turn<S, H, R, F> {
    if more > 0 { goes(Act::Send, (more - 1) as u32, pinned, Stage::Sending) } else { ends(Err(Unfinished::Unsettled)) }
}

impl HotRun {
    /// The run waits for the answer to `act`.
    pub open spec fn asks(self, act: Act) -> bool {
        match (self.stage, act) {
            (Stage::Sending, Act::Send) | (Stage::Looking, Act::Look) => true,
            _ => false,
        }
    }

    pub open spec fn rest(self) -> (nat, nat) {
        (self.more as nat, match self.stage { Stage::Sending => 1, Stage::Looking => 0 })
    }
}

impl<S, H, R, F> Law<Act, Told<S, H, R, F>, End<S, H, R, F>> for HotRun {
    type Goal = ();

    open spec fn goal(&self) -> () { () }

    open spec fn awaits(&self, request: Act) -> bool { self.asks(request) }

    open spec fn answers(request: Act, answer: Told<S, H, R, F>) -> bool { answered(request, answer) }

    /// A writer comes only from an answered seal, and "moved" names a head at another version.
    open spec fn meets(goal: (), end: End<S, H, R, F>) -> bool {
        match end {
            Ok(seal) => won(seal),
            Err(Unfinished::Moved(head)) => moved(head),
            Err(_) => true,
        }
    }

    open spec fn left(&self) -> (nat, nat) { self.rest() }
}

}

/// Sends the seal, and again at most `more` times. `pinned`: over the exact version alone.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        leads::<Act, Told<S, H, R, F>, End<S, H, R, F>, HotRun>(out, ()),
        out == goes::<S, H, R, F>(Act::Send, more, pinned, Stage::Sending),
))]
pub fn begin<S, H, R, F>(more: u32, pinned: bool) -> Turn<S, H, R, F> {
    go(Act::Send, more, pinned, Stage::Sending)
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == goes::<S, H, R, F>(act, more, pinned, stage)))]
fn go<S, H, R, F>(act: Act, more: u32, pinned: bool, stage: Stage) -> Turn<S, H, R, F> {
    Next::Ask(act, HotRun { more, pinned, stage })
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == again::<S, H, R, F>(more, pinned)))]
fn repeat<S, H, R, F>(more: u32, pinned: bool) -> Turn<S, H, R, F> {
    if more > 0 { go(Act::Send, more - 1, pinned, Stage::Sending) } else { Next::Done(Err(Unfinished::Unsettled)) }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl HotRun {
    /// The next act after `told`, or the end.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        ensures
            forall|act: Act| #[trigger] self.asks(act) && #[trigger] answered(act, told)
                ==> leads::<Act, Told<S, H, R, F>, End<S, H, R, F>, HotRun>(out, ()),
            out matches Next::Ask(_, run) ==> fewer(run.rest(), self.rest()),
            out == match (self.stage, told) {
                (_, Told::Failed(why)) => ends::<S, H, R, F>(Err(Unfinished::Failed(why))),
                (Stage::Sending, Told::Won(seal)) => ends::<S, H, R, F>(Ok(seal)),
                (Stage::Sending, Told::Refused(refusal)) => ends::<S, H, R, F>(Err(Unfinished::Refused(refusal))),
                (Stage::Sending, Told::Unknown) => goes::<S, H, R, F>(Act::Look, self.more, self.pinned, Stage::Looking),
                (Stage::Looking, Told::Seen { says, head }) => match says {
                    Settlement::Resend | Settlement::Stale => again::<S, H, R, F>(self.more, self.pinned),
                    Settlement::Reprepare => if self.pinned {
                        ends::<S, H, R, F>(Err(Unfinished::Moved(head)))
                    } else {
                        again::<S, H, R, F>(self.more, self.pinned)
                    },
                    Settlement::Landed | Settlement::Moved | Settlement::Superseded =>
                        ends::<S, H, R, F>(Err(Unfinished::Moved(head))),
                },
                _ => ends::<S, H, R, F>(Err(Unfinished::Mixed)),
            },
    ))]
    pub fn on<S, H, R, F>(self, told: Told<S, H, R, F>) -> Turn<S, H, R, F> {
        let HotRun { more, pinned, stage } = self;
        match (stage, told) {
            (_, Told::Failed(why)) => Next::Done(Err(Unfinished::Failed(why))),
            (Stage::Sending, Told::Won(seal)) => Next::Done(Ok(seal)),
            (Stage::Sending, Told::Refused(refusal)) => Next::Done(Err(Unfinished::Refused(refusal))),
            (Stage::Sending, Told::Unknown) => go(Act::Look, more, pinned, Stage::Looking),
            (Stage::Looking, Told::Seen { says, head }) => match says {
                Settlement::Resend | Settlement::Stale => repeat(more, pinned),
                Settlement::Reprepare => if pinned { Next::Done(Err(Unfinished::Moved(head))) } else { repeat(more, pinned) },
                Settlement::Landed | Settlement::Moved | Settlement::Superseded => Next::Done(Err(Unfinished::Moved(head))),
            },
            _ => Next::Done(Err(Unfinished::Mixed)),
        }
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<S, H, R, F> Plan<Act, Told<S, H, R, F>, End<S, H, R, F>> for HotRun {
    fn step(self, answer: Told<S, H, R, F>) -> Turn<S, H, R, F> {
        self.on(answer)
    }
}
