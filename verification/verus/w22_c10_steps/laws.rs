//! Composition laws for the decisions used by the five production callers.

use crate::{
    allocation, canonical_step as layout, copy_input_step as copy, coverage_step as cover,
    epoch_step, pages_step, placer_step as placer,
};
use vstd::prelude::*;

verus! {

fn a_hint_for_an_absent_table_requires_a_definition(parent: bool, defined: bool) {
    let read = || -> (out: bool) ensures out == defined { defined };
    let known = placer::table_known(false, parent, read);
    assert(known <==> (parent || defined));
}

/// A cut that is past the empty one is never taken for it, whatever it says of its time.
fn only_the_empty_cut_goes_without_a_time(position: u64, time: Option<i64>) {
    let decoded = epoch_step::cut_time(position, time);
    proof {
        match decoded {
            Ok(_) => {},
            Err(epoch_step::TimeProblem::DatedGenesis) => {},
            Err(epoch_step::TimeProblem::UndatedCommit) => {},
        }
    }
    match time {
        None => {
            assert(decoded == Ok(0) <==> position == 0);
            assert(decoded == Err(epoch_step::TimeProblem::UndatedCommit) <==> position > 0);
        },
        Some(value) => {
            assert(decoded == Ok(value) <==> position > 0);
            assert(decoded == Err(epoch_step::TimeProblem::DatedGenesis) <==> position == 0);
        },
    }
}

/// A matching entry cannot excuse an extra or missing observation.
fn epoch_observations_align(
    expected: usize, received: usize, wanted: &crate::domain::DomainName, seen: &crate::domain::DomainName,
    bucket: Option<crate::domain::DomainBucket>, wire: Option<u32>,
) {
    let count = epoch_step::same_count(expected, received);
    let key = epoch_step::write_bucket(bucket);
    match epoch_step::read_bucket(wire) {
        Ok(observed) => {
            let aligned = epoch_step::aligned(wanted, bucket, seen, observed);
            assert((count && aligned) <==> (expected == received && wanted.text() == seen.text() && key == wire));
        },
        Err(_) => assert(key != wire),
    }
}

/// A null that covers a struct covers each child below it, however deep.
proof fn a_cover_reaches_every_level(masked: bool, nullable: bool, below: bool)
    requires layout::null_covers(masked, nullable),
    ensures layout::null_covers(layout::null_covers(masked, nullable), below),
{
}

/// The values of two rows that follow each other share no byte and leave none between them.
proof fn packed_values_lie_side_by_side(row: int, offset: int, width: int)
    ensures layout::value_start(row + 1, offset, width) == layout::value_start(row, offset, width) + width,
{
    assert((row + 1 + offset) * width == (row + offset) * width + width) by (nonlinear_arith);
}

/// Bytes are clean exactly when both parts of them are.
proof fn clean_parts_make_a_clean_whole(left: Seq<u8>, right: Seq<u8>)
    ensures layout::all_zero(left) && layout::all_zero(right) ==> layout::all_zero(left + right),
{
    if layout::all_zero(left) && layout::all_zero(right) {
        assert forall|i: int| 0 <= i < (left + right).len() implies #[trigger] (left + right)[i] == 0u8 by {
            if i < left.len() {
                assert((left + right)[i] == left[i]);
            } else {
                assert((left + right)[i] == right[i - left.len()]);
            }
        }
    }
}

/// A body that ends by the footer leaves the entire closing tail untouched.
fn body_before_footer(length: u64, tail: u64, footer: u64, body: u64, bytes: u64) {
    if let Some(at) = pages_step::tail_start(length, tail) {
        if footer <= at {
            let next = allocation::copy_body_end(body, bytes, footer);
            assert(next is Some <==> body + bytes <= footer);
            assert(next matches Some(end) ==> end + tail <= length);
        }
    } else {
        assert(length < tail);
    }
}

fn message_fits_budget(metadata: usize, body: usize, budget: usize) {
    match copy::framed(metadata, body) {
        Ok(total) => assert(total <= budget <==> 64 * metadata + 4 * body <= budget),
        Err(_) => assert(64 * metadata + 4 * body > budget),
    }
}

/// A longer message never reserves less.
proof fn framing_grows_with_the_message(metadata: int, body: int, more: int)
    requires 0 <= more,
    ensures
        copy::framing(metadata, body) <= copy::framing(metadata + more, body),
        copy::framing(metadata, body) <= copy::framing(metadata, body + more),
{
}

/// Without enough in the entries, every question goes to the rows. With enough, none does.
proof fn rows_are_fetched_only_where_entries_fail(asked: cover::Asked, answers: bool)
    ensures cover::routed(asked, answers) == cover::Route::Fetch <==> !answers,
{
}

/// A name that is a partition is read there, whatever else has it.
proof fn a_partition_goes_before_the_rest(at: usize, key: Option<usize>, filter: Option<usize>)
    ensures
        cover::first(Some(at), key, filter) == Some(cover::Held::Partition(at)),
        cover::first(None, None, None) is None,
{
}

/// A table with no declared time reads both of its times from any entries.
proof fn an_untimed_table_needs_no_slices(sliced: bool)
    ensures
        !cover::has_time(false, false),
        cover::tells_time(false, sliced),
{
}

/// A part that fits stays within a larger bound, and an empty one never fits.
proof fn a_larger_bound_keeps_every_key(length: usize, most: usize, more: usize)
    requires most <= more,
    ensures
        placer::fits(length, most) ==> placer::fits(length, more),
        !placer::fits(0, more),
{
}

}
