//! Cached regions, spatial tests, fresh reads and outstanding erases.

use crate::disk_cache_w29_step::{earlier, holds_header, later, record_bytes, recovered_span};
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
