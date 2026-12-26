//! When a head may give way: which route may write which head, what a park carries over, when an earlier wake counts as this
//! one, and how a restore that another caller left ends.
//!
//! `verification/verus/head_gives_way` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Why a head is replaced, as far as it bounds the head that comes after.
#[derive(Clone, Copy)]
pub(super) enum Act {
    Any,
    Wake,
    Move,
    Park,
    End,
}

#[derive(Clone, Copy)]
pub(super) enum After {
    Hot,
    Moved,
    Parked,
    Ended,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match act {
        Act::Any => true,
        Act::Wake => after is Hot,
        Act::Move => after is Moved,
        Act::Park => after is Parked,
        Act::End => after is Ended,
    },
))]
pub(super) fn admits(act: Act, after: After) -> bool {
    match (act, after) {
        (Act::Any, _) | (Act::Wake, After::Hot) | (Act::Move, After::Moved) | (Act::Park, After::Parked)
        | (Act::End, After::Ended) => true,
        (Act::Wake | Act::Move | Act::Park | Act::End, _) => false,
    }
}

/// Why RTDB replaces a head. Lean `SuccessorCut.Route` treats both fence sources as Park
/// and includes `Reseal` for the writer's own roll, which Logkeeper's writer seals itself.
#[derive(Clone, Debug)]
pub(super) enum Route<H, S, F> {
    /// `DatabaseLog::seal`.
    Seal,
    /// A takeover of the head whose control section the caller read.
    Decided,
    /// The hand-off wake at one Hot revision.
    HandOff,
    /// The successor of a quarantined writer. The seal ends at the batch that a keeper held.
    Recover(H),
    /// The writer's change of its own segment.
    Roll(S),
    /// The wake of a prepared Resume.
    Resume,
    /// The pool move of a parked head.
    Move,
    Park,
    /// The private segment was fenced before the restore receipt became durable.
    ParkFromFence(F),
    End,
    /// The End of a quarantined database. The seal ends at the batch that the incident recorded.
    EndHeld(H),
}

/// The one call to make with an admitted envelope, carrying its original evidence.
pub(super) enum Delivery<H, S, F> {
    Plain,
    Recover(H),
    Roll(S),
    ParkFromFence(F),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match route {
        Route::Seal => Some(Delivery::Plain),
        Route::Decided | Route::HandOff | Route::Resume => if after is Hot { Some(Delivery::Plain) } else { None },
        Route::Recover(held) => if after is Hot { Some(Delivery::Recover(held)) } else { None },
        Route::Roll(from) => if after is Hot { Some(Delivery::Roll(from)) } else { None },
        Route::Move => if after is Moved { Some(Delivery::Plain) } else { None },
        Route::Park => if after is Parked { Some(Delivery::Plain) } else { None },
        Route::ParkFromFence(fence) => if after is Parked { Some(Delivery::ParkFromFence(fence)) } else { None },
        Route::End => if after is Ended { Some(Delivery::Plain) } else { None },
        Route::EndHeld(held) => if after is Ended { Some(Delivery::Recover(held)) } else { None },
    },
))]
pub(super) fn dispatch<H, S, F>(route: Route<H, S, F>, after: After) -> Option<Delivery<H, S, F>> {
    let (act, delivery) = match route {
        Route::Seal => (Act::Any, Delivery::Plain),
        Route::Decided | Route::HandOff | Route::Resume => (Act::Wake, Delivery::Plain),
        Route::Recover(held) => (Act::Wake, Delivery::Recover(held)),
        Route::Roll(from) => (Act::Wake, Delivery::Roll(from)),
        Route::Move => (Act::Move, Delivery::Plain),
        Route::Park => (Act::Park, Delivery::Plain),
        Route::ParkFromFence(fence) => (Act::Park, Delivery::ParkFromFence(fence)),
        Route::End => (Act::End, Delivery::Plain),
        Route::EndHeld(held) => (Act::End, Delivery::Recover(held)),
    };
    if admits(act, after) { Some(delivery) } else { None }
}

/// How a park treats a head that moved.
pub(super) enum Park {
    Refused,
    /// The park carries a decision about the exact head that the caller read, so it never goes over another one.
    Exact,
    /// The park may be prepared again over a later annex.
    Follows,
}

/// `restoring` says that a restore parks its private head. Its versions were reserved before its record, so a refusal here
/// would leave a committed record hidden for ever.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Refused <==> restoring && (standing matches Some(standing) && !standing),
        out is Exact <==> !restoring && standing is Some,
))]
pub(super) fn parks(standing: Option<bool>, restoring: bool) -> Park {
    match (standing, restoring) {
        (Some(false), true) => Park::Refused,
        (Some(_), false) => Park::Exact,
        (Some(true), true) | (None, _) => Park::Follows,
    }
}

/// Whether the head that stands is the one that this Resume wanted to install, by an earlier send. `landed` is Logkeeper's
/// judgment of the seal. Another epoch or pool is another writer's head.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (epoch == installed && same_pool && landed)))]
// lean-link: seat_ownership = RTDB.Log.RecordedEpochs.replayWake
pub(super) fn is_this_wake(epoch: u64, installed: u64, same_pool: bool, landed: bool) -> bool {
    epoch == installed && same_pool && landed
}

/// The private head of a restore that another caller left.
#[derive(Clone, Copy)]
pub(super) enum Working {
    /// It has an open segment. `decided` says that a stored receipt or a word already settled this very restore.
    Open { decided: bool },
    Parked,
    Ended,
}

pub(super) enum Standing {
    /// No writer was ever named, so nobody can be asked and nothing can be lost.
    Withdraw,
    Corrupt,
    /// Only the fence of its segment tells whether its record is committed.
    AskFence,
    Committed,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Withdraw <==> unstarted,
        out is AskFence <==> !unstarted && working == (Working::Open { decided: false }),
        out is Corrupt <==> !unstarted && working is Ended,
))]
pub(super) fn standing(unstarted: bool, working: Working) -> Standing {
    if unstarted { return Standing::Withdraw; }
    match working {
        Working::Ended => Standing::Corrupt,
        Working::Open { decided: false } => Standing::AskFence,
        Working::Open { decided: true } | Working::Parked => Standing::Committed,
    }
}

/// Whether a head may only be written by the sender that puts its control into the same write. `scoped` says that heads carry
/// controls. A wake over a Hot head selects none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (scoped && !(after is Hot))))]
pub(super) fn needs_its_control(scoped: bool, after: After) -> bool {
    match after {
        After::Hot => false,
        After::Moved | After::Parked | After::Ended => scoped,
    }
}

/// A write that a head takes only in one state.
#[derive(Clone, Copy)]
pub(super) enum Write {
    /// The standing of a suspension, over a parked head.
    Suspend,
    /// The standing that ends a Resume.
    Resumed,
    /// The wake of a hand-off.
    HandOff,
    /// The mark of a lineage.
    Stamp,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match write {
        Write::Suspend => over is Parked,
        Write::Resumed | Write::HandOff | Write::Stamp => over is Hot,
    },
))]
pub(super) fn takes(write: Write, over: After) -> bool {
    match (write, over) {
        (Write::Suspend, After::Parked) | (Write::Resumed | Write::HandOff | Write::Stamp, After::Hot) => true,
        (Write::Suspend | Write::Resumed | Write::HandOff | Write::Stamp, _) => false,
    }
}

/// Where a head keeps the standing that is written.
pub(super) enum Form {
    /// The default one has no record, as on a head that never had another one.
    Default,
    Record,
    /// In the annex itself, where heads carry no records.
    Inline,
    /// The head names a record that nobody here can write.
    Refused,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Default <==> empty,
        out is Record <==> !empty && scoped,
        out is Inline <==> !empty && !scoped && !named,
))]
pub(super) fn form(empty: bool, scoped: bool, named: bool) -> Form {
    if empty {
        Form::Default
    } else if scoped {
        Form::Record
    } else if !named {
        Form::Inline
    } else {
        Form::Refused
    }
}

/// What the fence of its segment says of a checkpoint that only a writer sealed.
pub(super) enum Fenced {
    /// The fence stands at the end and chain of the checkpoint, so the fence can stand in for the seal.
    AsSealed,
    /// It stands elsewhere: the seal is not the end of the segment.
    Elsewhere,
    /// Nothing certifies an end yet.
    Unknown,
}

/// `fence` is the certified end and whether its chain is the one of the checkpoint.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is AsSealed <==> fence == Some((through, true)),
        out is Unknown <==> fence is None,
))]
pub(super) fn fenced(fence: Option<(u64, bool)>, through: u64) -> Fenced {
    match fence {
        None => Fenced::Unknown,
        Some((end, same_chain)) => if end == through && same_chain { Fenced::AsSealed } else { Fenced::Elsewhere },
    }
}

/// What a loss of the region leaves: the covered version and the time of its census. An open erase of whole rows keeps
/// every import from taking the image, so nothing is left.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        open_erase ==> out.0 is None && out.1 is None,
        !open_erase ==> out.0 == covered && out.1 == census,
))]
pub(super) fn left_by_a_loss(open_erase: bool, covered: Option<u64>, census: Option<i64>) -> (Option<u64>, Option<i64>) {
    if open_erase { (None, None) } else { (covered, census) }
}
