//! The pages of a file hold each of its rows once, and each page is one that a read can hold.
//!
//! How a row's bytes are weighed is a premise, and so is the budget that a read has for a page. The rows of one id are one
//! page however large they are.

use vstd::prelude::*;

use super::page_cut::{Cut, PageLimit, reached, stands};

verus! {

pub open spec fn has_row(cut: Cut, row: int) -> bool {
    cut matches Cut::Page(first, end) && first <= row < end
}

/// Each page is within the limit, a single row or of one id, and it ends where the pages after it can start.
pub proof fn a_page_is_within_the_limit_or_of_one_id(
    ids: Seq<[u8; 16]>, weights: Seq<usize>, limit: PageLimit, cuts: Seq<Cut>, at: int,
)
    requires
        reached(ids, weights, limit, cuts, 0) >= 0,
        0 <= at < cuts.len(),
    ensures
        cuts[at] matches Cut::Page(first, end) ==> (stands(ids, weights, limit, first as int, end as int)
            && end <= reached(ids, weights, limit, cuts, 0)),
    decreases cuts.len(),
{
    if at < cuts.len() - 1 {
        assert(cuts.drop_last()[at] == cuts[at]);
        a_page_is_within_the_limit_or_of_one_id(ids, weights, limit, cuts.drop_last(), at);
    }
}

pub proof fn no_row_is_on_two_pages(
    ids: Seq<[u8; 16]>, weights: Seq<usize>, limit: PageLimit, cuts: Seq<Cut>, left: int, right: int, row: int,
)
    requires
        reached(ids, weights, limit, cuts, 0) >= 0,
        0 <= left < right < cuts.len(),
        has_row(cuts[left], row),
    ensures
        !has_row(cuts[right], row),
    decreases cuts.len(),
{
    let before = cuts.drop_last();
    assert(before[left] == cuts[left]);
    if right == cuts.len() - 1 {
        if has_row(cuts[right], row) {
            a_page_is_within_the_limit_or_of_one_id(ids, weights, limit, before, left);
            assert(false);
        }
    } else {
        assert(before[right] == cuts[right]);
        no_row_is_on_two_pages(ids, weights, limit, before, left, right, row);
    }
}

pub proof fn every_row_is_on_a_page(ids: Seq<[u8; 16]>, weights: Seq<usize>, limit: PageLimit, cuts: Seq<Cut>, row: int)
    requires
        0 <= row < reached(ids, weights, limit, cuts, 0),
    ensures
        exists |at: int| 0 <= at < cuts.len() && has_row(#[trigger] cuts[at], row),
    decreases cuts.len(),
{
    if cuts.len() > 0 {
        let before = cuts.drop_last();
        if row < reached(ids, weights, limit, before, 0) {
            every_row_is_on_a_page(ids, weights, limit, before, row);
            let at = choose |at: int| 0 <= at < before.len() && has_row(#[trigger] before[at], row);
            assert(before[at] == cuts[at]);
        } else {
            assert(has_row(cuts[cuts.len() - 1], row));
        }
    }
}

} // verus!
