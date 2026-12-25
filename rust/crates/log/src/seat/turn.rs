//! What a seat does next: whether it may send, what an answer says of its authority, and how it settles an append whose
//! outcome is unknown.
//!
//! The seat reads its flags, asks here, and does what it is told. `verification/verus/seat_turn` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a seat knows of its authority over its segment.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Standing {
    /// Nothing seen speaks against it.
    Open,
    /// It lost the segment, or it gave its capability up.
    Fenced,
    /// An append of it has no known outcome. It sends nothing more until that is settled.
    Doubtful,
}

/// The answer to one call on the capability.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Answer {
    Done,
    /// The segment has another writer, or its head moved.
    Fenced,
    /// A batch under this writer's key that the seat did not send. The refusal of the call itself is definite.
    Equivocated,
    /// The same, and the outcome of the call is unknown.
    EquivocatedInDoubt,
    /// The keepers or the registers could not be asked, or had no room.
    Unavailable,
    /// The evidence contradicts itself.
    Corrupted,
    /// Any other definite refusal.
    Refused,
    /// The outcome is unknown.
    Unknown,
}

/// What an answer changes in the standing of a segment.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Mark {
    Nothing,
    Fenced,
    Doubtful,
}

/// The end of one append, as its caller hears it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Told {
    Stored,
    NotStored,
    Unknown,
}

/// How a recovery goes on after a reseal that did not end it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Onward {
    /// The same call once more, after a pause.
    Again,
    /// The call may have installed a segment, or its capability is gone: the head says which segment is next.
    ReadHead,
    /// The error is the answer.
    Stop,
    /// The error is the answer, and the seat writes no more.
    StopFenced,
}

/// What a live settlement that answered an error leaves to do.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Live {
    /// The seat gives its capability up.
    Withdraw,
    /// The next round.
    Wait,
    /// The segment is fenced and its end recovered.
    Fence,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Whether the append of an answer may be stored now or later.
pub(super) open spec fn in_doubt(answer: Answer) -> bool { answer is Unknown || answer is EquivocatedInDoubt }

pub(super) open spec fn higher(a: int, b: int) -> int { if a < b { b } else { a } }

}

/// The standing of a seat from its flags. A lost segment outweighs a doubt.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures 
        out is Open <==> !fenced && !withdrawn && !unknown,
        out is Fenced <==> fenced || withdrawn,
))]
pub(super) fn standing(fenced: bool, withdrawn: bool, unknown: bool) -> Standing {
    if fenced || withdrawn {
        Standing::Fenced
    } else if unknown {
        Standing::Doubtful
    } else {
        Standing::Open
    }
}

/// Whether a frame may be sent on `segment`: it was sealed for no segment, or for this one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (bound matches Some(sealed_for) ==> sealed_for == segment),
))]
pub(super) fn frame_fits(bound: Option<u128>, segment: u128) -> bool {
    match bound {
        Some(sealed_for) => sealed_for == segment,
        None => true,
    }
}

/// Whether a segment from `base` would hold more than `limit` records with `count` more from `at` on.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (limit matches Some(most) && higher(at - base, 0) + count > most),
))]
pub(super) fn outgrows(at: u64, base: u64, count: u64, limit: Option<u64>) -> bool {
    match limit {
        Some(most) => {
            let held = if base < at { at - base } else { 0 };
            held > most || count > most - held
        }
        None => false,
    }
}

/// Whether a seat may use `segment`: it asks for no registration, or this very segment was acknowledged.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !gated || (acknowledged matches Some(registered) && registered == segment),
))]
pub(super) fn registered(gated: bool, acknowledged: Option<u128>, segment: u128) -> bool {
    if !gated {
        return true;
    }
    match acknowledged {
        Some(registered) => registered == segment,
        None => false,
    }
}

/// What the seat marks on the segment that a call was sent on.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures 
        out is Fenced <==> answer is Fenced || answer is Equivocated || answer is EquivocatedInDoubt,
        out is Doubtful <==> answer is Unknown,
))]
pub(super) fn mark(answer: Answer) -> Mark {
    match answer {
        Answer::Fenced | Answer::Equivocated | Answer::EquivocatedInDoubt => Mark::Fenced,
        Answer::Unknown => Mark::Doubtful,
        Answer::Done | Answer::Unavailable | Answer::Corrupted | Answer::Refused => Mark::Nothing,
    }
}

/// Whether an append that ended with `answer` leaves nothing in the segment that the seat does not know of. After an
/// equivocation the segment holds a batch that the seat did not send.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !in_doubt(answer) && !(answer is Done) && !(answer is Equivocated),
))]
pub(super) fn leaves_nothing(answer: Answer) -> bool {
    match answer {
        Answer::Fenced | Answer::Unavailable | Answer::Corrupted | Answer::Refused => true,
        Answer::Done | Answer::Equivocated | Answer::EquivocatedInDoubt | Answer::Unknown => false,
    }
}

/// What the caller hears of an append. `verified` says that the reply of a quorum was checked for exactly this packet.
/// `cell_holds` says that the cell still had its write authority after the reply. Without it the row may be
/// stored under a writer that no longer decides, so nobody hears that it is.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures 
        out is Stored <==> answer is Done && verified && cell_holds,
        out is NotStored <==> !in_doubt(answer) && !(answer is Done),
))]
pub(super) fn told(answer: Answer, verified: bool, cell_holds: bool) -> Told {
    match answer {
        Answer::Done => if verified && cell_holds { Told::Stored } else { Told::Unknown },
        Answer::EquivocatedInDoubt | Answer::Unknown => Told::Unknown,
        Answer::Fenced | Answer::Equivocated | Answer::Unavailable | Answer::Corrupted | Answer::Refused => Told::NotStored,
    }
}

/// Whether an append extends the head lease. Only one that is told as stored does, on a segment that nothing speaks against.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> told is Stored && standing is Open,
))]
pub(super) fn extends_lease(told: Told, standing: Standing) -> bool {
    match (told, standing) {
        (Told::Stored, Standing::Open) => true,
        _ => false,
    }
}

/// Whether the seat answers at its applied head without asking a keeper.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> lease_holds && standing is Open && !writer_done,
))]
pub(super) fn leads(lease_holds: bool, standing: Standing, writer_done: bool) -> bool {
    match standing {
        Standing::Open => lease_holds && !writer_done,
        Standing::Fenced | Standing::Doubtful => false,
    }
}

/// Whether the segment must be left now, whatever is in flight on it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !(standing is Open) || writer_done,
))]
pub(super) fn must_leave(standing: Standing, writer_done: bool) -> bool {
    match standing {
        Standing::Open => writer_done,
        Standing::Fenced | Standing::Doubtful => true,
    }
}

/// Whether a caller that acts at `epoch` acts for this seat. `opened` is the epoch the seat was opened at and whether it was
/// opened on the caller's database. A seat that nobody bound yet accepts the first caller on its own database.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> own_database && (opened matches Some((at, same)) ==> at == epoch && same),
))]
pub(super) fn tenure_holds(own_database: bool, opened: Option<(u64, bool)>, epoch: u64) -> bool {
    own_database && match opened {
        Some((at, same)) => at == epoch && same,
        None => true,
    }
}

/// Whether the hot segment `id` of the head is the last segment `tip` that the seat knows of, or follows it directly.
/// `from` is the segment that is being recovered.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> is_tip || (id != from && id != tip && predecessor == Some(tip)),
))]
pub(super) fn follows_tip(is_tip: bool, id: u128, from: u128, tip: u128, predecessor: Option<u128>) -> bool {
    is_tip || id != from && id != tip && match predecessor {
        Some(before) => before == tip,
        None => false,
    }
}

/// After a reseal that failed. `held` says that the call gave the capability back.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures 
        out is Again ==> held && answer is Unavailable,
        answer is Unknown ==> out is ReadHead,
        out is ReadHead ==> answer is Unknown || (answer is Unavailable && !held),
        answer is EquivocatedInDoubt ==> out is Stop,
        out is Stop && !held ==> answer is EquivocatedInDoubt,
))]
pub(super) fn after_reseal(answer: Answer, held: bool) -> Onward {
    match answer {
        Answer::Unavailable => if held { Onward::Again } else { Onward::ReadHead },
        Answer::Unknown => Onward::ReadHead,
        Answer::EquivocatedInDoubt => Onward::Stop,
        Answer::Done | Answer::Fenced | Answer::Equivocated | Answer::Corrupted | Answer::Refused => {
            if held { Onward::Stop } else { Onward::StopFenced }
        }
    }
}

/// After a seal over the head that the recovery read. The seat holds no capability here. `judged` says that a judge refused
/// the roll. `unsettled_keepers` says that the keepers could not settle the first segment, so a later recovery or a declared
/// loss has to.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures 
        out is StopFenced <==> judged,
        out is Again <==> !judged && !unsettled_keepers && (answer is Unknown || answer is Unavailable),
        !(out is ReadHead),
))]
pub(super) fn after_seal(answer: Answer, judged: bool, unsettled_keepers: bool) -> Onward {
    if judged {
        return Onward::StopFenced;
    }
    match answer {
        Answer::Unknown | Answer::Unavailable => if unsettled_keepers { Onward::Stop } else { Onward::Again },
        _ => Onward::Stop,
    }
}

/// After a live settlement that answered an error. `waiting` says that an undecided round began the wait for the append.
/// A round without a quorum ends no wait.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures 
        out is Withdraw <==> answer is Corrupted,
        out is Wait <==> answer is Unavailable && waiting,
))]
pub(super) fn after_live_error(answer: Answer, waiting: bool) -> Live {
    match answer {
        Answer::Corrupted => Live::Withdraw,
        Answer::Unavailable => if waiting { Live::Wait } else { Live::Fence },
        _ => Live::Fence,
    }
}

/// Whether a seat may take a new segment after its own. `bound` says that Logkeeper checked the chain of segments between
/// them. A seat that no log is bound to takes only the direct successor. `same_writer` says that every step has the
/// database, the key and the node of this seat.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> same_writer && (bound || (between == 0 && direct && consistent)),
))]
pub(super) fn installs(bound: bool, between: usize, direct: bool, consistent: bool, same_writer: bool) -> bool {
    same_writer && (bound || between == 0 && direct && consistent)
}

/// How many segments at the old end of `tail` were dropped. A dropped one behind a kept one stays, because the reads below
/// it still go through the kept one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|entry: &T| #[trigger] dropped.requires((entry,)),
    ensures
        out <= tail@.len(),
        forall|i: int| 0 <= i < out ==> dropped.ensures((&#[trigger] tail@[i],), true),
        out < tail@.len() ==> dropped.ensures((&tail@[out as int],), false),
))]
pub(super) fn dropped_prefix<T, F: Fn(&T) -> bool>(tail: &[T], dropped: F) -> usize {
    let mut count = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            count <= tail@.len(),
            forall|entry: &T| #[trigger] dropped.requires((entry,)),
            forall|i: int| 0 <= i < count ==> dropped.ensures((&#[trigger] tail@[i],), true),
        decreases tail@.len() - count,
    ))]
    while count < tail.len() {
        if !dropped(&tail[count]) {
            return count;
        }
        count += 1;
    }
    count
}
