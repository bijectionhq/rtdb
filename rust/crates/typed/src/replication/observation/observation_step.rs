//! What an observation of place-governed tables may answer, over the counts, cuts and comparisons that `observation` reads.
//!
//! `verification/verus/w34_c03_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn rest(remaining: usize, amount: usize) -> Option<usize> {
    if amount <= remaining { Some((remaining - amount) as usize) } else { None }
}

pub(super) open spec fn asked(same_place: bool, named: Option<bool>) -> bool {
    same_place && named != Some(false)
}

/// A later tip stands at or after the earlier one. At one position it is the same cut.
pub(super) open spec fn followed(
    position: u64, time: u64, next: u64, next_time: u64, minimum: u64, same_ancestry: bool,
) -> bool {
    minimum <= next && position <= next && time <= next_time
        && (next == position ==> same_ancestry && next_time == time)
}

pub(super) open spec fn stands_at(position: u64, time: u64, head: u64, head_time: u64) -> bool {
    position == head && time == head_time
}

pub(super) open spec fn resumable(position: u64, target: u64, head: u64, time: u64, head_time: u64) -> bool {
    position <= target <= head && time <= head_time
}

pub(super) open spec fn collected(floor: u64, position: u64, head: u64) -> bool {
    position < floor <= head
}

pub(super) open spec fn short_of(through: u64, position: u64, target: u64) -> bool {
    position <= through < target
}

pub(super) open spec fn turn_after(last: u64, last_time: u64, position: u64, time: u64) -> bool {
    position == last + 1 && last_time <= time
}

/// A tip at the target lies within the head, and at the head it has the head's own time.
pub(super) open spec fn reached(position: u64, time: u64, target: u64, head: u64, head_time: u64) -> bool {
    position == target && time <= head_time && (target == head ==> time == head_time)
}

pub(super) open spec fn retained(owned: bool, position: u64, floor: u64) -> bool {
    owned && floor <= position
}

}

/// What is left of a budget after `amount`, or None where it does not cover that.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == rest(remaining, amount)))]
pub(super) fn left(remaining: usize, amount: usize) -> Option<usize> {
    if amount <= remaining { Some(remaining - amount) } else { None }
}

/// Whether a count stays within its limit.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> count <= limit))]
pub(super) fn within(count: usize, limit: usize) -> bool {
    count <= limit
}

/// Whether a relation names the rows of one place of an application's table.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (place == 0 || !application)))]
pub(super) fn names_rows(place: usize, application: bool) -> bool {
    place > 0 && application
}

/// Whether each change of a table is an edit. An instant series has a change algebra of its own, and a row that expires by the
/// clock leaves without an edit.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (instant || expires)))]
pub(super) fn streams_edits(instant: bool, expires: bool) -> bool {
    !instant && !expires
}

/// Whether a page that says there are more rows got any further: it holds a row and moves the cursor.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (more && (empty || unmoved))))]
pub(super) fn page_advances(more: bool, empty: bool, unmoved: bool) -> bool {
    !more || (!empty && !unmoved)
}

/// Whether a row was asked for. `named` tells whether its id is, where the question names ids.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> asked(same_place, named)))]
pub(super) fn is_asked(same_place: bool, named: Option<bool>) -> bool {
    match named {
        Some(named) => same_place && named,
        None => same_place,
    }
}

/// Whether a tip of the same source may take the place of the one before it, for a consumer that needs `minimum`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> followed(position, time, next, next_time, minimum, same_ancestry),
))]
pub(super) fn follows(position: u64, time: u64, next: u64, next_time: u64, minimum: u64, same_ancestry: bool) -> bool {
    if next < minimum || next < position || next_time < time {
        return false;
    }
    next != position || (same_ancestry && next_time == time)
}

/// Whether a tip is the head itself, by its position and time.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> stands_at(position, time, head, head_time)))]
pub(super) fn is_at(position: u64, time: u64, head: u64, head_time: u64) -> bool {
    time == head_time && position == head
}

/// Whether the predecessor, the target and the head of a resumed observation lie in this order.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> same_database && resumable(position, target, head, time, head_time),
))]
pub(super) fn may_resume(same_database: bool, position: u64, target: u64, head: u64, time: u64, head_time: u64) -> bool {
    same_database && position <= target && target <= head && time <= head_time
}

/// Whether a floor says that the rows at `position` were collected.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> collected(floor, position, head)))]
pub(super) fn is_collected(floor: u64, position: u64, head: u64) -> bool {
    floor > position && floor <= head
}

/// Whether a suggested target is a smaller one that the predecessor still reaches.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> short_of(through, position, target)))]
pub(super) fn is_short_of(through: u64, position: u64, target: u64) -> bool {
    through >= position && through < target
}

/// Whether a turn comes right after the last one. A turn without an edit has its place too.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> turn_after(last, last_time, position, time)))]
pub(super) fn is_next_turn(last: u64, last_time: u64, position: u64, time: u64) -> bool {
    last < u64::MAX && position == last + 1 && last_time <= time
}

/// Whether the tip of an answer is the target that was asked for, seen from the head that it was read under.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> reached(position, time, target, head, head_time)))]
pub(super) fn reaches(position: u64, time: u64, target: u64, head: u64, head_time: u64) -> bool {
    position == target && if target == head { time == head_time } else { time <= head_time }
}

/// Whether the history of the frontier still has the ancestry of a predecessor.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> retained(owned, position, floor)))]
pub(super) fn is_retained(owned: bool, position: u64, floor: u64) -> bool {
    owned && position >= floor
}
