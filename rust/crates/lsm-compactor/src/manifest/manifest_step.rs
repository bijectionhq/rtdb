//! What a version edit may change, and which bytes of a MANIFEST are a whole record.
//!
//! `verification/verus/w30_c03_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// `part` begins `whole`.
pub open spec fn begins(whole: Seq<u8>, part: Seq<u8>) -> bool {
    part.len() <= whole.len() && forall|i: int| 0 <= i < part.len() ==> #[trigger] part[i] == whole[i]
}

/// The first number that no file has once `number` is taken.
pub open spec fn past(minimum: u64, number: u64) -> int {
    if minimum > number { minimum as int } else { number + 1 }
}

}

/// How a batch stands to the version that it would change.
#[derive(Clone, Copy)]
pub(super) enum Standing {
    /// It was made for another revision.
    Stale,
    /// It changes nothing, or no revision can follow.
    Unusable,
    Current,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Stale <==> base != revision,
        out is Current <==> base == revision && edits > 0 && revision < u64::MAX,
))]
pub(super) fn standing(base: u64, revision: u64, edits: usize) -> Standing {
    if base != revision {
        Standing::Stale
    } else if edits == 0 || revision == u64::MAX {
        Standing::Unusable
    } else {
        Standing::Current
    }
}

/// Whether an added file has a number that no file had before it. `first` says that the batch adds the number once.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> number < next || !first))]
pub(super) fn is_new_number(number: u64, next: u64, first: bool) -> bool {
    number >= next && first
}

/// Whether a file holds something and its bounds are in `ordered` succession.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> size == 0 || !ordered))]
pub(super) fn is_sound_file(size: u64, ordered: bool) -> bool {
    size > 0 && ordered
}

/// The first free number after a file takes `number`. `None` where no number is left.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> number == u64::MAX,
        out matches Some(free) ==> free == past(minimum, number) && free > number && free >= minimum,
))]
pub(super) fn free_after(minimum: u64, number: u64) -> Option<u64> {
    if number == u64::MAX {
        None
    } else if minimum > number {
        Some(minimum)
    } else {
        Some(number + 1)
    }
}

/// Whether a removal names a live file at its level, once. `at_level` is `None` where no file has the number.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> at_level == Some(true) && first))]
pub(super) fn is_live_input(at_level: Option<bool>, first: bool) -> bool {
    match at_level {
        Some(same) => same && first,
        None => false,
    }
}

/// Whether a level takes a compaction pointer. Nothing is compacted out of the last level.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> last_level || !first))]
pub(super) fn takes_pointer(last_level: bool, first: bool) -> bool {
    !last_level && first
}

/// The next file number of the version. `None` where the stated one would give a number out again.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> stated is Some && stated->0 < minimum,
        out matches Some(next) ==> next >= minimum && next == (if stated is Some { stated->0 } else { minimum }),
))]
pub(super) fn next_number(stated: Option<u64>, minimum: u64) -> Option<u64> {
    match stated {
        Some(next) if next < minimum => None,
        Some(next) => Some(next),
        None => Some(minimum),
    }
}

/// Whether a stated payload length is one that a writer gives.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> 1 <= length <= most))]
pub(super) fn is_payload_length(length: usize, most: usize) -> bool {
    0 < length && length <= most
}

/// How many bytes of a field are there, where `remaining` are left of the storage.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <= field, out <= remaining, out == field || out == remaining,
))]
pub(super) fn present(remaining: u64, field: usize) -> usize {
    if remaining < field as u64 { remaining as usize } else { field }
}

/// What is left of the storage behind a field. `None` where the field is torn.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> remaining < field,
        out matches Some(left) ==> left + field == remaining,
))]
pub(super) fn left_behind(remaining: u64, field: usize) -> Option<u64> {
    if remaining < field as u64 { None } else { Some(remaining - field as u64) }
}

/// Whether the bytes that are there begin the expected field. Other bytes are damage and no torn append.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> begins(expected@, bytes@)))]
pub(super) fn begins_with(expected: &[u8], bytes: &[u8]) -> bool {
    if bytes.len() > expected.len() {
        return false;
    }
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= bytes@.len(), bytes@.len() <= expected@.len(),
            forall|i: int| 0 <= i < at ==> #[trigger] bytes@[i] == expected@[i],
        decreases bytes@.len() - at,
    ))]
    while at < bytes.len() {
        if bytes[at] != expected[at] {
            #[cfg(verus_keep_ghost)]
            proof! { assert(bytes@[at as int] != expected@[at as int]); }
            return false;
        }
        at += 1;
    }
    true
}
