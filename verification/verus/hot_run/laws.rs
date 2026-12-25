//! What a takeover may conclude from its Hot seal, over every sequence of answers that it can hear.
//!
//! That a lost seal is told as a moved head, and which head says so, is Logkeeper's `Next::settle_unknown`.

use crate::{contract::Next, end_run::Settlement, hot_run::*};
use vstd::prelude::*;

verus! {

pub type Answer = Told<(), (), (), ()>;

pub ghost struct Heard {
    pub sends: nat,
    /// The last send got no answer, and no head was read since that leaves room for another.
    pub doubt: bool,
    /// The log answered a send with the installed head and its writer.
    pub won: bool,
    /// A head was read that another version holds.
    pub moved: bool,
}

/// What a read head says of the version that a takeover seals over.
pub open spec fn free(says: Settlement, pinned: bool) -> bool {
    says is Resend || says is Stale || (says is Reprepare && !pinned)
}

pub open spec fn hears(heard: Heard, told: Answer, pinned: bool) -> Heard {
    match told {
        Told::Won(_) => Heard { won: true, ..heard },
        Told::Unknown => Heard { doubt: true, ..heard },
        Told::Seen { says, .. } => if free(says, pinned) {
            Heard { doubt: false, ..heard }
        } else {
            Heard { moved: true, ..heard }
        },
        _ => heard,
    }
}

pub open spec fn asked(heard: Heard, act: Act) -> Heard {
    if act is Send { Heard { sends: heard.sends + 1, ..heard } } else { heard }
}

/// The stage says what was heard, and which act it waits for. Each send that is left was not made yet.
pub open spec fn sound(run: HotRun, act: Act, heard: Heard, more: u32, pinned: bool) -> bool {
    &&& run.pinned == pinned
    &&& heard.sends + run.more == more + 1
    &&& !heard.moved
    &&& !heard.won
    &&& match (run.stage, act) {
        (Stage::Sending, Act::Send) => !heard.doubt,
        (Stage::Looking, Act::Look) => heard.doubt,
        _ => false,
    }
}

pub open spec fn may_end(end: End<(), (), (), ()>, heard: Heard) -> bool {
    match end {
        Ok(_) => heard.won,
        Err(Unfinished::Moved(_)) => heard.moved,
        Err(_) => true,
    }
}

/// **A takeover holds a writer only when the log answered its seal.** Whatever it hears and in whatever order, it sends the
/// seal at most `more + 1` times, and never while a send without an answer was not read for. Once a head says that the
/// version is gone, nothing is sent any more. Nothing here says that the version is still free: a `Stale` head decides nothing,
/// and a seal that landed after the read makes the log refuse the next send.
pub fn a_takeover_sends_until_a_head_says_that_the_version_is_gone(
    answers: Vec<Answer>, more: u32, pinned: bool,
) -> (heard: Ghost<Heard>)
    ensures heard@.sends <= more + 1,
{
    let mut answers = answers;
    let mut turn: Turn<(), (), (), ()> = begin(more, pinned);
    let ghost mut heard = asked(Heard { sends: 0, doubt: false, won: false, moved: false }, Act::Send);
    loop
        invariant
            heard.sends <= more + 1,
            match turn {
                Next::Ask(act, run) => sound(run, act, heard, more, pinned),
                Next::Done(end) => may_end(end, heard),
            },
        decreases answers@.len(),
    {
        match turn {
            Next::Ask(_, run) => match answers.pop() {
                None => return Ghost(heard),
                Some(told) => {
                    proof { heard = hears(heard, told, pinned); }
                    turn = run.on(told);
                    proof {
                        let t = turn;
                        if let Next::Ask(act, _) = t { heard = asked(heard, act); }
                    }
                }
            },
            Next::Done(_) => return Ghost(heard),
        }
    }
}

/// **A handoff seals the version that was handed over, and no other.** Any edit of the head beside the seal ends it.
fn a_handoff_ends_at_an_edit<S, H, R, F>(more: u32, head: H) -> (out: Turn<S, H, R, F>)
    ensures out == ends::<S, H, R, F>(Err(Unfinished::Moved(head))),
{
    let run = HotRun { more, pinned: true, stage: Stage::Looking };
    run.on(Told::Seen { says: Settlement::Reprepare, head })
}

/// **A wake goes on over an edit beside the seal.** Its next send prepares itself over the head as it then is.
fn a_wake_seals_over_an_edit<S, H, R, F>(more: u32, head: H) -> (out: Turn<S, H, R, F>)
    requires more > 0,
    ensures out == goes::<S, H, R, F>(Act::Send, (more - 1) as u32, false, Stage::Sending),
{
    let run = HotRun { more, pinned: false, stage: Stage::Looking };
    run.on(Told::Seen { says: Settlement::Reprepare, head })
}

/// **A seal that landed unheard gives this node nothing.** Its head is told like any other that moved.
fn a_lost_seal_is_a_moved_head<S, H, R, F>(more: u32, pinned: bool, head: H) -> (out: Turn<S, H, R, F>)
    ensures out == ends::<S, H, R, F>(Err(Unfinished::Moved(head))),
{
    let run = HotRun { more, pinned, stage: Stage::Looking };
    run.on(Told::Seen { says: Settlement::Landed, head })
}

/// **An unknown answer is never told as a refusal.** After the last send the caller hears that nothing is settled.
fn a_seal_in_doubt_stays_in_doubt<S, H, R, F>(pinned: bool, head: H) -> (out: Turn<S, H, R, F>)
    ensures out == ends::<S, H, R, F>(Err(Unfinished::Unsettled)),
{
    let run = HotRun { more: 0, pinned, stage: Stage::Looking };
    run.on(Told::Seen { says: Settlement::Resend, head })
}

}
