//! What one member of a decision group is decided on: its clock, its prepared reads, and how much of its work one record takes.
//!
//! `verification/verus/group_member` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a member's own time window asks before its append alone may witness its time.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum WindowCheck {
    /// The member names no window.
    Open,
    /// The time the member would be granted has to lie inside its window.
    Judge,
    /// The member names a lower bound, which only a witness round proves.
    Stamped,
}

/// Only a challenge issued after intake closed may supply the next member.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: group_witness
pub(super) enum Challenge<T> {
    Prepared(T),
    Ordered(T),
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: group_witness = RTDB.Writer.AppendWitness.deliver
pub(super) open spec fn distribute_spec<T>(challenge: Challenge<T>) -> (T, Option<T>) {
    match challenge {
        Challenge::Prepared(value) => (value, None),
        Challenge::Ordered(value) => (value, Some(value)),
    }
}

// lean-link: group_witness = RTDB.Writer.AppendWitness.appendFloor
pub(super) open spec fn append_floor_spec(proposed: i64, lower: i64, census: i64) -> i64 {
    let witnessed = if proposed < lower { lower } else { proposed };
    if witnessed < census { census } else { witnessed }
}

pub open spec fn ceiling(assigned: int, behind: int) -> int {
    if assigned - behind < i64::MIN { i64::MIN as int } else { assigned - behind }
}

} // verus!

/// The first answer is for this member. Only the second enters the group cache.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == distribute_spec(challenge)))]
pub(super) fn distribute<T: Copy>(challenge: Challenge<T>) -> (T, Option<T>) {
    match challenge {
        Challenge::Prepared(stamp) => (stamp, None),
        Challenge::Ordered(round) => (round, Some(round)),
    }
}

/// A prepared stamp must still belong to this generation and neither window may require a lower bound.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (same_generation && !request_lower && !effective_lower),
))]
// lean-link: group_witness = RTDB.Writer.AppendWitness.MayConsume
pub(super) fn may_consume(same_generation: bool, request_lower: bool, effective_lower: bool) -> bool {
    same_generation && !(request_lower || effective_lower)
}

/// A changed opening has no coverage reading. Do not lock the new seat's policy for an old witness.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (coverage == Some(true))))]
// lean-link: group_witness = RTDB.Writer.AppendWitness.Current
pub(super) fn current_witness(coverage: Option<bool>) -> bool {
    match coverage { Some(fits) => fits, None => false }
}

/// Whether the append itself may witness the member's time. A request that may erase is stamped at a round's ceiling, which
/// this path does not have, and while an erase waits for its stamp every member takes a round.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (append_witness && !erase_waits && !erases)))]
// lean-link: erase_path = RTDB.Erase.Hold.MayAppend
pub(super) fn append_may_witness(append_witness: bool, erase_waits: bool, erases: bool) -> bool {
    append_witness && !erase_waits && !erases
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Stamped <==> lower_bound,
        out is Judge <==> !lower_bound && upper_bound,
        out is Open <==> !lower_bound && !upper_bound,
))]
pub(super) fn window_check(lower_bound: bool, upper_bound: bool) -> WindowCheck {
    if lower_bound {
        WindowCheck::Stamped
    } else if upper_bound {
        WindowCheck::Judge
    } else {
        WindowCheck::Open
    }
}

/// An append proposal cannot precede either the keeper lower bound or the writer's census fence.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == append_floor_spec(proposed, lower, census),
        proposed <= out && lower <= out && census <= out,
        out == proposed || out == lower || out == census,
))]
pub(super) fn append_floor(proposed: i64, lower: i64, census: i64) -> i64 {
    let floor = if lower > census { lower } else { census };
    if proposed > floor { proposed } else { floor }
}

/// Whether a retry key that lapses at `horizon` still holds at the `assigned` time. `lower` is the keepers' proven lower
/// bound, which is the least time while no keeper answered.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (lower > i64::MIN && assigned < horizon)))]
pub(super) fn holds_to_horizon(lower: i64, assigned: i64, horizon: i64) -> bool {
    lower > i64::MIN && assigned < horizon
}

/// The latest raw clock reading at which a keeper may accept a frame that has to be ordered before `end`. An honest keeper's
/// clock is at most `behind` behind, so the time of an accepted frame is before `end`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => requires 0 <= behind, ensures out == ceiling(end - 1, behind as int)))]
pub(super) fn ceiling_before(end: i64, behind: i64) -> i64 {
    if end <= i64::MIN + behind { i64::MIN } else { end - behind - 1 }
}

/// The latest raw clock reading at which a keeper may accept the append of a member granted `assigned`. An honest keeper's
/// clock is at most `behind` behind.
#[cfg_attr(verus_keep_ghost, verus_spec(out => requires 0 <= behind, ensures out == ceiling(assigned as int, behind as int)))]
pub(super) fn append_ceiling(assigned: i64, behind: i64) -> i64 {
    if assigned < i64::MIN + behind { i64::MIN } else { assigned - behind }
}

/// Whether reads prepared at a snapshot can be brought forward to the head. `read_at` is their position, `mark` the
/// snapshot's, `same_cut` says that they were read at the head's cut, and `written` that a decision was staged since.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (read_at == mark && (written || same_cut))))]
pub(super) fn brings_forward(read_at: u64, mark: u64, same_cut: bool, written: bool) -> bool {
    read_at == mark && (written || same_cut)
}

/// What the prepared reads take from the member's budget. While they are used at the cut of their snapshot, that is all that
/// the snapshot was charged, which counts the reads themselves once.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= bytes,
        !same_cut ==> out == bytes,
        same_cut ==> out >= reserved,
        out == bytes || out == reserved,
))]
pub(super) fn evidence_charge(bytes: u64, reserved: u64, same_cut: bool) -> u64 {
    if same_cut && reserved > bytes { reserved } else { bytes }
}

/// The budget of the next try after a record of `budget` was too large, or `None` once a smaller one cannot help.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Some(next) => next < budget && least / 2 <= next,
        None => budget <= least,
    },
))]
pub(super) fn smaller_part(budget: u64, least: u64) -> Option<u64> {
    if budget > least { Some(budget / 2) } else { None }
}

/// How many of `rows` the next try keeps after a record of all of them was too large. A single row cannot be split.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Some(kept) => 0 < kept < rows,
        None => rows <= 1,
    },
))]
pub(crate) fn fewer_rows(rows: usize) -> Option<usize> {
    if rows > 1 { Some(rows / 2) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> cached is None || cached == Some(current),
))]
pub(super) fn reusable_epoch(cached: Option<u64>, current: u64) -> bool {
    match cached { None => true, Some(epoch) => epoch == current }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> assigned && inside,
))]
pub(super) fn provisional_fits(assigned: bool, inside: bool) -> bool {
    assigned && inside
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> lapse is Some && at >= lapse->0,
))]
pub(super) fn reservation_expired(at: i64, lapse: Option<i64>) -> bool {
    match lapse { Some(end) => at >= end, None => false }
}
