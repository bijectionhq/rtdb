//! Composition laws for the decisions used by the six production callers.

use crate::{
    page_limit,
    page_metadata_step::{self, Times},
    receipt_reclamation_step, restore_step::{self, StagingEdit},
    roots_step::{self, Imported},
    search_step, top_k_step,
};
use vstd::prelude::*;

verus! {

/// Admission leaves a full sixteenth for sealing, even when the provider limit is not divisible by sixteen.
proof fn an_admitted_page_has_room_for_sealing(pages: Seq<usize>, whole: usize, i: int, overhead: nat)
    requires
        page_limit::readable(pages, (whole as int / 16) * 15),
        0 <= i < pages.len(),
        overhead <= whole as int / 16,
    ensures pages[i] + overhead <= whole,
{
    assert(pages[i] <= (whole as int / 16) * 15);
}

/// A row that is counted and then taken off leaves the count as it was.
proof fn a_row_that_comes_and_goes_leaves_the_count(count: u64, counts: bool)
    requires top_k_step::raised(count, counts) is Some,
    ensures top_k_step::lowered(top_k_step::raised(count, counts)->0, counts) == Some(count),
{
}

/// Bytes that can be counted can still be counted once there are fewer.
proof fn fewer_bytes_are_still_counted(less: int, more: int)
    requires 0 <= less <= more, top_k_step::held(more) is Some,
    ensures top_k_step::held(less) is Some,
{
}

/// The charge of a version is always a number of bytes that a list can count, and it covers the place of the version.
proof fn the_charge_of_a_version_is_counted(state: int)
    requires 0 <= state <= u64::MAX,
    ensures
        top_k_step::held(search_step::charge(state)) == Some(search_step::charge(state) as u64),
        search_step::charge(state) >= 96,
{
}

/// More state is never charged less.
proof fn more_state_is_not_charged_less(less: int, more: int)
    requires 0 <= less <= more,
    ensures search_step::charge(less) <= search_step::charge(more),
{
}

/// A marker that keeps the ledger, or that a transaction decided, gives nothing back.
proof fn a_marker_gives_back_only_under_a_new_ledger(edit: StagingEdit)
    requires restore_step::gives_back(edit),
    ensures
        !restore_step::gives_back(StagingEdit { same_ledger: true, ..edit }),
        !restore_step::gives_back(StagingEdit { decided: true, ..edit }),
{
}

/// A later attempt never waits less than an earlier one, and none waits more than 6.4 milliseconds.
proof fn a_later_claim_waits_no_less(earlier: int, later: int)
    requires 0 <= earlier <= later,
    ensures
        100 <= receipt_reclamation_step::pause_of(earlier),
        receipt_reclamation_step::pause_of(earlier) <= receipt_reclamation_step::pause_of(later) <= 6_400,
{
}

/// The separator of the parts of a name is no digit, so a time never reaches into the next part.
proof fn a_separator_is_no_digit()
    ensures !receipt_reclamation_step::digit(47u8),
{
}

/// A certificate for one image is none for a fork of it.
proof fn a_fork_has_no_certificate(image: Imported)
    requires roots_step::certified(image),
    ensures
        image.depth == 0,
        !roots_step::certified(Imported { forked: true, ..image }),
        !roots_step::certified(Imported { version: false, ..image }),
{
}

/// Bounds that hold wider bounds hold what those hold.
proof fn bounds_hold_through_wider_ones(outer: Times, middle: Times, inner: Times)
    requires page_metadata_step::spans(outer, middle), page_metadata_step::spans(middle, inner),
    ensures page_metadata_step::spans(outer, inner),
{
}

/// The order of two events does not change the bounds of their page.
proof fn events_widen_a_page_in_any_order(one: i64, other: i64, third: i64)
    ensures
        page_metadata_step::least(one, other) == page_metadata_step::least(other, one),
        page_metadata_step::greatest(one, other) == page_metadata_step::greatest(other, one),
        page_metadata_step::least(page_metadata_step::least(one, other), third)
            == page_metadata_step::least(one, page_metadata_step::least(other, third)),
        page_metadata_step::greatest(page_metadata_step::greatest(one, other), third)
            == page_metadata_step::greatest(one, page_metadata_step::greatest(other, third)),
{
}

/// A comparison has its tested column on one side at most.
proof fn no_comparison_tests_both_sides(left: bool, right: bool, left_constant: bool, right_constant: bool)
    ensures
        !(page_metadata_step::alone(left, right, right_constant) && page_metadata_step::alone(right, left, left_constant)),
{
}

}
