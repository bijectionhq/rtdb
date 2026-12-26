//! Composition laws for the page charges and the lease of a prepared index.

use crate::{lifecycle_step, page_limit_step};
use vstd::prelude::*;

verus! {

/// Rows in order reach items in order, so the weigher never refuses the items of a span that it took.
proof fn rows_in_order_reach_items_in_order(start: int, end: int, width: int)
    requires start <= end, 0 <= width,
    ensures page_limit_step::items(start, end, width).0 <= page_limit_step::items(start, end, width).1,
{
    assert(start * width <= end * width) by (nonlinear_arith) requires start <= end, 0 <= width;
}

/// The items of one row are as many as a row has.
proof fn one_row_has_its_width_of_items(row: int, width: int)
    ensures
        page_limit_step::items(row, row + 1, width).1 - page_limit_step::items(row, row + 1, width).0 == width,
{
    assert((row + 1) * width - row * width == width) by (nonlinear_arith);
}

/// Two neighbouring spans of rows are charged together what they are charged apart.
proof fn a_charge_splits_between_rows(one: int, other: int, width: int, held: int, more: int)
    ensures
        page_limit_step::charged(one + other, width, held + more)
            == page_limit_step::charged(one, width, held) + page_limit_step::charged(other, width, more),
{
    assert((one + other) * width == one * width + other * width) by (nonlinear_arith);
}

/// The entries of the items of a span are charged by the rows of the span.
proof fn items_are_charged_by_their_rows(start: int, end: int, width: int, bytes: int)
    ensures
        page_limit_step::charged(
            page_limit_step::items(start, end, width).1 - page_limit_step::items(start, end, width).0, bytes, 0,
        ) == page_limit_step::charged(end - start, width * bytes, 0),
{
    assert((end * width - start * width) * bytes == (end - start) * (width * bytes)) by (nonlinear_arith);
}

/// A lease holds under every label that is no longer than one it holds under.
proof fn a_shorter_label_keeps_the_lease(shorter: int, label: int, longest: int, live: bool)
    requires shorter <= label, lifecycle_step::leased(label, longest, live),
    ensures lifecycle_step::leased(shorter, longest, live),
{
}

/// No label keeps a lease whose stage ended.
proof fn no_label_outlives_the_stage(label: int, longest: int)
    ensures !lifecycle_step::leased(label, longest, false),
{
}

}
