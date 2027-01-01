//! Where a follower of a shared stream stands, what it is told next, and what the hub keeps for it.
//!
//! `verification/verus/w39_c02_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where a follower stands to the stream, before any page of it is read.
pub(super) enum Stance<E> {
    /// Its cursor goes no further.
    Ended(E),
    /// Everything up to the version that it waits for was told.
    Reached,
    /// The stream cannot tell what follows its cursor, so the database is asked.
    Apart,
    /// The pages of the stream tell what follows.
    Follows,
}

#[cfg(verus_keep_ghost)]
verus! {

/// An expired cursor comes first. A wait that is over needs no stream. The end of a run is told only to a cursor of an earlier one.
pub(super) open spec fn standing<E>(expired: Option<E>, reached: bool, current: bool, ended: Option<E>, apart: bool) -> Stance<E> {
    match expired {
        Some(end) => Stance::Ended(end),
        None => if reached { Stance::Reached }
            else if current { if apart { Stance::Apart } else { Stance::Follows } }
            else { match ended { Some(end) => Stance::Ended(end), None => Stance::Apart } },
    }
}

/// The kept commits are all that is selected after `from`. None where the stream carries nothing yet, or never will.
pub(crate) open spec fn carried(from: Option<u64>, cursor: u64) -> bool {
    from matches Some(from) && from <= cursor
}

pub(crate) open spec fn later_of(one: u64, other: u64) -> u64 {
    if one < other { other } else { one }
}

pub(crate) open spec fn beyond(amount: usize, taken: usize) -> int {
    if amount > taken { amount - taken } else { 0 }
}

}

/// Whether the kept commits tell everything after the cursor.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> carried(from, cursor),
))]
pub(super) fn is_carried(from: Option<u64>, cursor: u64) -> bool {
    match from {
        Some(from) => from <= cursor,
        None => false,
    }
}

/// Whether the database is asked, because no page of the stream will tell what follows the cursor. A registration that has no answer yet is waited for.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> alone || (from is Some && !carried(from, cursor)),
))]
pub(super) fn asks_apart(alone: bool, from: Option<u64>, cursor: u64) -> bool {
    match from {
        Some(from) => alone || cursor < from,
        None => alone,
    }
}

/// What a follower is told next. Only a cursor of this run that the stream carries reads its pages.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == standing(expired, reached, current, ended, apart),
        out is Follows ==> current && !apart && !reached && expired is None,
))]
pub(super) fn stance<E>(expired: Option<E>, reached: bool, current: bool, ended: Option<E>, apart: bool) -> Stance<E> {
    if let Some(end) = expired {
        return Stance::Ended(end);
    }
    if reached {
        return Stance::Reached;
    }
    if !current {
        return match ended {
            Some(end) => Stance::Ended(end),
            None => Stance::Apart,
        };
    }
    if apart { Stance::Apart } else { Stance::Follows }
}

/// Whether a commit is still unread at the cursor.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> at > cursor,
))]
pub(super) fn is_unread(at: u64, cursor: u64) -> bool {
    at > cursor
}

/// Where a cursor stands once everything up to `position` is told. It never goes back.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == later_of(cursor, position),
        out >= cursor,
        out >= position,
))]
pub(super) fn advanced(cursor: u64, position: u64) -> u64 {
    if cursor < position { position } else { cursor }
}

/// Whether the oldest commit goes: nobody still has to read it, or there are too many.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (kept > limit || !unread),
))]
pub(super) fn may_forget(kept: usize, limit: usize, unread: bool) -> bool {
    kept > limit || !unread
}

/// Whether a seat stands where the stream does. Its cursor has to be of this run, and nothing may be left to tell it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (seat_era == era && !expired && quiet),
))]
pub(super) fn stands(seat_era: u64, era: u64, expired: bool, quiet: bool) -> bool {
    seat_era == era && !expired && quiet
}

/// The version up to which a follower knows of every change.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if stands && position is Some { later_of(cursor, position->Some_0) } else { cursor }),
        out >= cursor,
))]
pub(super) fn covered(cursor: u64, position: Option<u64>, stands: bool) -> u64 {
    match position {
        Some(position) if stands => advanced(cursor, position),
        _ => cursor,
    }
}

/// Whether a wait for the version `until` is over.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> until <= covered,
))]
pub(super) fn is_reached(until: u64, covered: u64) -> bool {
    until <= covered
}

/// Whether the reason for which the last run ended is that of this cursor: it stood in that run, and where the run did.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (seat_era + 1 == era && ended_at == cursor),
))]
pub(super) fn hears_end(seat_era: u64, era: u64, ended_at: u64, cursor: u64) -> bool {
    seat_era < era && era - seat_era == 1 && ended_at == cursor
}

/// Whether the end of an interest is ordered. What the stream never carried, or was never asked for, has nothing to end.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!alone && queued == left),
))]
pub(super) fn owes_end(alone: bool, queued: usize, left: usize) -> bool {
    !alone && queued == left
}

/// What is left of an amount, and nothing where more was taken than there was.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == beyond(amount, taken),
        out <= amount,
))]
pub(super) fn less(amount: usize, taken: usize) -> usize {
    if amount > taken { amount - taken } else { 0 }
}

/// How many of the waiting orders the stream has credit for.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <= waiting,
        out <= beyond(limit, in_flight),
        out == waiting || out == beyond(limit, in_flight),
))]
pub(super) fn credit(waiting: usize, limit: usize, in_flight: usize) -> usize {
    let room = less(limit, in_flight);
    if waiting < room { waiting } else { room }
}
