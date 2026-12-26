//! What the cached regions and the births and feeds of an embedded database promise beyond their single steps.

use crate::disk_cache_w29_step::{earlier, holds_header, later, record_bytes, recovered_span};
use crate::memory_w29_step::{between_lines, finishes_cap, inherited_position, starts_empty};
use vstd::prelude::*;

verus! {

/// A recovery finds a record to end exactly as many bytes on as the append counted for it.
pub(crate) fn a_recovered_record_ends_where_its_append_ended(
    at: u64, key_len: u64, held: u64, size: u64, maximum: u64,
) -> (out: Option<(u64, u64)>)
    requires key_len <= u64::MAX - 32,
    ensures out matches Some((total, end)) ==> end == at + total && end <= size && total <= maximum,
{
    let Some(total) = record_bytes(32 + key_len, Some(held), maximum) else { return None };
    let Some((_, end)) = recovered_span(at, key_len, Some(held), size) else { return None };
    Some((total, end))
}

/// Where no header fits, no record is recovered.
pub(crate) fn no_record_is_recovered_without_a_header(at: u64, key_len: u64, held: u64, size: u64) -> (out: bool)
    ensures out,
{
    holds_header(at, size) || recovered_span(at, key_len, Some(held), size).is_none()
}

/// The position that a child inherits is never one that its birth leaves out.
pub(crate) fn an_inherited_position_is_on_the_line(cut: u64, root: u64, floor: u64, head: u64) -> (out: bool)
    ensures out,
{
    match inherited_position(cut, floor, head) {
        Some(at) => !between_lines(cut, root, at),
        None => true,
    }
}

/// A reader that holds nothing has no commit to finish at a cap.
pub(crate) fn an_empty_reader_finishes_no_cap(cap: u64, after: u64, mid_commit: bool) -> (out: bool)
    ensures !out,
{
    starts_empty(after, mid_commit) && finishes_cap(cap, after, mid_commit)
}

/// Whichever region file is found first, the next region gets the same id, and it is past both.
proof fn the_next_region_is_past_every_found_one(next: int, one: int, other: int)
    ensures
        later(later(next, one + 1), other + 1) == later(later(next, other + 1), one + 1),
        later(later(next, one + 1), other + 1) > one,
        later(later(next, one + 1), other + 1) > other,
{
}

/// A read that goes on into the next block starts there where its part of this one ended.
proof fn the_parts_of_a_read_meet(from: int, to: int, length: int, at: int, block: int)
    requires block > 0, from < at + block, at + block < to, to <= length,
    ensures earlier(to, earlier(length, at + block)) == later(from, at + block),
{
}

}
