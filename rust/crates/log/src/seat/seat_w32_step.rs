//! What an append is bounded and charged by, which claims a stand retains, and when a roll has ended.
//!
//! `verification/verus/w32_c06_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// `sum` where a signed time can hold it, and else the nearest one that can be held.
pub(super) open spec fn clamped(sum: int) -> int {
    if sum > i64::MAX { i64::MAX as int } else if sum < i64::MIN { i64::MIN as int } else { sum }
}

}

/// The sum of two times. It stops at the ends of the range, and never wraps to the other side.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == clamped(time + shift)))]
pub(super) fn clamped_sum(time: i64, shift: i64) -> i64 {
    if shift >= 0 {
        if time > i64::MAX - shift { i64::MAX } else { time + shift }
    } else if time < i64::MIN - shift {
        i64::MIN
    } else {
        time + shift
    }
}

/// The bound that an append proposes on the time of its witnesses: the local clock, moved by its known offset, and a margin.
/// None is proposed while the offset is `unknown`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> offset == unknown,
    out matches Some(ceiling) ==> ceiling == clamped(clamped(local + offset) + margin),
))]
pub(super) fn witness_ceiling(local: i64, offset: i64, margin: i64, unknown: i64) -> Option<i64> {
    if offset == unknown { None } else { Some(clamped_sum(clamped_sum(local, offset), margin)) }
}

/// Whether a stand retains a claim whose outcome is unknown. A claim of another segment, or of no record, is none of its own.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same_segment && !empty))]
pub(super) fn retains_claim(same_segment: bool, empty: bool) -> bool {
    same_segment && !empty
}

/// How many submissions an append acknowledges to the capacity. Any other append acknowledges none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> submits && records > 0,
    out matches Some(count) ==> count == records,
))]
pub(super) fn counted_submits(submits: bool, records: usize) -> Option<usize> {
    if submits && records != 0 { Some(records) } else { None }
}

/// The bytes that an append claims. An append of empty records takes a place in the round as well.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out >= 1,
    total >= 1 ==> out == total,
    total == 0 ==> out == 1,
))]
pub(super) fn claimed_bytes(total: u64) -> u64 {
    if total == 0 { 1 } else { total }
}

/// Whether a stand retains claims that nothing could settle after a roll, because the seat is bound to no log.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !bound && claims > 0))]
pub(super) fn leaves_claims_unsettled(bound: bool, claims: usize) -> bool {
    !bound && claims != 0
}

/// Whether a roll came to an end that the seat knows: it holds a writer again, or it is known to have lost the segment.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !held && !fenced))]
pub(super) fn roll_concluded(held: bool, fenced: bool) -> bool {
    held || fenced
}

/// Whether a segment is one that the writer of this seat opened: the same database, writer and node.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same_database && same_writer && same_node))]
pub(super) fn same_opener(same_database: bool, same_writer: bool, same_node: bool) -> bool {
    same_database && same_writer && same_node
}

/// Whether a failed seal leaves open what became of the segment: only the first roll waits for its keepers.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> first_roll && keepers_unknown))]
pub(super) fn seal_unsettled(first_roll: bool, keepers_unknown: bool) -> bool {
    first_roll && keepers_unknown
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (unrecorded || denied || equivocated),
))]
pub(super) fn terminal_settlement(unrecorded: bool, denied: bool, equivocated: bool) -> bool {
    unrecorded || denied || equivocated
}
