//! Composition laws for claimed appends, the misses of a round of reads and the ranks of ordered indexes.

use crate::{adapter_resolve_w35_step, decision_log_w35_step, seek_w35_step};
use vstd::prelude::*;

verus! {

/// The positions that are counted up to a last one lead from the genesis to that one.
proof fn the_count_of_positions_leads_to_the_last(last: u64, base: u64)
    requires base <= last,
    ensures
        decision_log_w35_step::behind(last, base) matches Some(count)
            && decision_log_w35_step::advanced(base, count) == Some(last),
{
}

/// Two barriers reach the sequence that one barrier with all of their decisions reaches.
proof fn two_barriers_count_as_one(sequence: u64, one: u64, other: u64)
    requires one + other <= u64::MAX,
    ensures
        (match decision_log_w35_step::advanced(sequence, one) {
            Some(between) => decision_log_w35_step::advanced(between, other),
            None => None,
        }) == decision_log_w35_step::advanced(sequence, (one + other) as u64),
{
}

/// An unknown erase never hides a miss that the round has, and a read of the write itself always shows.
proof fn a_read_of_the_write_comes_first(erases_unknown: bool, held: bool)
    ensures
        !(adapter_resolve_w35_step::miss_of(false, erases_unknown, true) is Kept),
        adapter_resolve_w35_step::miss_of(true, erases_unknown, held) is Kept,
{
}

/// No round passes over an error without having one to refuse with.
proof fn a_passed_miss_leaves_another(needs_reads: bool, erases_unknown: bool, held: bool)
    ensures adapter_resolve_w35_step::miss_of(needs_reads, erases_unknown, held) is Passed ==> held,
{
}

/// Of two indexes that pin and bound the same fields, the one with the shorter key is asked first.
proof fn a_shorter_key_is_asked_first(pinned: usize, bounded: bool, short: usize, long: usize)
    requires short < long,
    ensures
        seek_w35_step::outranks(
            seek_w35_step::rank_of(pinned, bounded, short),
            seek_w35_step::rank_of(pinned, bounded, long),
        ),
{
}

/// One more pinned field outweighs a bound and any length of the key.
proof fn a_pinned_field_outweighs_the_rest(few: usize, many: usize, bounded: bool, other: bool, short: usize, long: usize)
    requires few < many,
    ensures
        seek_w35_step::outranks(
            seek_w35_step::rank_of(many, bounded, long),
            seek_w35_step::rank_of(few, other, short),
        ),
{
}

/// The order that an index is asked for names at least one of its fields.
proof fn an_order_names_a_field(pinned: usize, columns: usize)
    ensures seek_w35_step::leading_of(pinned, columns) matches Some(leading) ==> leading < columns && leading <= pinned,
{
}

}
