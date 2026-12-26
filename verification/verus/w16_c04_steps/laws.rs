//! Composition laws for the decisions used by the six production callers.

use crate::{birth_step, keyed_step, keyed_step::Edge, session_service_step, timing_step, wkb_step};
use vstd::prelude::*;

verus! {

/// A reader finds the kind that a writer named, and only when both declare the same heights.
proof fn a_type_word_reads_back_under_its_own_heights(code: int, written: bool, read: bool)
    requires 1 <= code <= 7,
    ensures
        written == read ==> code + wkb_step::height_mark(written) - wkb_step::height_mark(read) == code,
        written != read ==> !(1 <= code + wkb_step::height_mark(written) - wkb_step::height_mark(read) <= 7),
{
}

/// A run takes the bytes of its positions one by one.
proof fn a_run_is_made_of_its_positions(count: int, z: bool)
    ensures wkb_step::run(count + 1, z) == wkb_step::run(count, z) + wkb_step::stride(z),
{
}

/// Of two attempts under one bound the earlier one is not ended later.
proof fn a_later_attempt_ends_no_earlier(one: i64, other: i64, bound: i64)
    requires one <= other, 0 <= bound,
    ensures birth_step::moved_on(one, bound) <= birth_step::moved_on(other, bound),
{
}

/// A search that ends at a key and one that goes on from it find each other key once. Every key lies below it, at it or above it.
proof fn searches_that_meet_share_no_key<K>(key: K, below: bool, at: bool, above: bool)
    requires below || at || above, !(below && at), !(at && above), !(below && above),
    ensures keyed_step::ends_after(Edge::Upto(key), below, at) <==> !keyed_step::starts_before(Edge::Past(key), above, at),
{
}

/// A widened witness holds the clock that it was widened by, and each time that it held before.
proof fn a_widened_witness_stays_true(lo: i64, hi: i64, clock: i64, lower: i64, upper: i64, time: i64)
    requires
        lower <= lo && lower <= clock,
        upper >= hi && upper >= clock,
        timing_step::within(lo, hi, time),
    ensures timing_step::within(lower, upper, clock), timing_step::within(lower, upper, time),
{
}

/// A larger request is charged more, and each one more than its own bytes.
proof fn a_charge_grows_with_its_request(bytes: int, more: int)
    requires 0 <= bytes < more,
    ensures
        bytes < session_service_step::decoded_bytes(bytes),
        session_service_step::decoded_bytes(bytes) < session_service_step::decoded_bytes(more),
{
}

}
