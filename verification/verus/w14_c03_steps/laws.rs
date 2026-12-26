//! Laws over the decisions of the production callers.

use crate::{fork_step, funded_step, layout_step, rows_only_step};
use rows_only_step::ViewStep;
use vstd::prelude::*;

verus! {

/// A dictionary followed by its batch shares the table and keeps four buffer owners.
fn dictionary_then_batch(held: usize, dh: usize, db: usize, bh: usize, bb: usize, owner: usize) -> (out: Option<usize>)
    ensures
        out is Some <==> held + dh + db + bh + bb + 4 * owner <= usize::MAX,
        out matches Some(n) ==> n == held + dh + db + bh + bb + 4 * owner,
{
    let Some(next) = funded_step::retained_frame(held, dh, db, owner) else { return None };
    funded_step::retained_frame(next, bh, bb, owner)
}

/// Stored pages accumulate each estimate once, including all descriptors in the first subtotal.
fn stored_page_estimates(field: usize, rows: usize, left: usize, right: usize) -> (out: Option<usize>)
    ensures
        out is Some <==> 8 * field + 64 * rows + 4096 + left + right <= usize::MAX,
        out matches Some(total) ==> total == 8 * field + 64 * rows + 4096 + left + right,
{
    let Some(base) = rows_only_step::base_charge(field, rows) else { return None };
    let Some(first) = rows_only_step::add_estimate(base, left) else { return None };
    rows_only_step::add_estimate(first, right)
}

/// Folding cell charges over a descriptor budget pays for both cells, or refuses exactly on overflow.
fn two_cells_are_funded(field: usize, rows: usize, left: usize, right: usize) -> (out: Option<usize>)
    ensures
        out is Some <==> 8 * field + 64 * rows + 4096 + 4 * (left + right) <= usize::MAX,
        out matches Some(total) ==> total == 8 * field + 64 * rows + 4096 + 4 * (left + right),
{
    let Some(base) = rows_only_step::base_charge(field, rows) else { return None };
    let Some(first) = rows_only_step::cell_charge(base, left) else { return None };
    rows_only_step::cell_charge(first, right)
}

/// Views that follow each other take the bytes that one view of their joint length would take.
proof fn views_without_a_gap_add_up(start: usize, left: usize, right: usize, middle: usize)
    requires rows_only_step::placed(start, left) == ViewStep::Next(middle), left + right <= usize::MAX,
    ensures rows_only_step::placed(middle, right) == rows_only_step::placed(start, (left + right) as usize),
{
}

/// A hidden row fits exactly one of two legs: the first one if it names it, and any other if it does not.
proof fn a_hidden_row_names_the_first_leg(named: bool, first: bool)
    ensures
        rows_only_step::hidden_well(false, named, first) <==> !rows_only_step::hidden_well(false, named, !first),
        rows_only_step::hidden_well(true, named, first),
{
}

/// Two spans that touch keep as many descriptors as the span over both.
proof fn touching_spans_add_up(held: usize, start: usize, middle: usize, end: usize, between: usize)
    requires start <= middle <= end, between as int == layout_step::grown(held, start, middle),
    ensures layout_step::grown(between, middle, end) == layout_step::grown(held, start, end),
{
}

/// A frame that got `more` of its bytes lacks that many fewer, and never too few.
proof fn held_bytes_shorten_a_frame(end: usize, held: usize, more: usize)
    requires more <= funded_step::missing(end, held), held + more <= usize::MAX,
    ensures funded_step::missing(end, (held + more) as usize) == funded_step::missing(end, held) - more,
{
}

/// The fixed charge of a copied column pays for the least headroom of the output that the copy is written to.
proof fn a_copy_pays_for_the_first_growth(field: usize, rows: usize)
    ensures rows_only_step::base_charge_spec(field as nat, rows as nat) >= funded_step::headroom(0),
{
}

/// Publications that name the root of a third one name the same root.
proof fn one_publication_names_one_root(at: u64, root: Seq<u8>, left: u64, left_root: Seq<u8>, right: u64, right_root: Seq<u8>)
    requires
        fork_step::names_same_root(left, left_root, at, root),
        fork_step::names_same_root(right, right_root, at, root),
    ensures fork_step::names_same_root(left, left_root, right, right_root),
{
}

}
