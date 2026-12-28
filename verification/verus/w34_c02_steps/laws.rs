//! Branches of an ending parent and cells of a plain leaf column.

use crate::{selected_w34_step as selected, terminal_w34_step as terminal};
use vstd::prelude::*;

verus! {

/// Where a column ends after two cells.
spec fn after_two(total: int, first: Option<usize>, second: Option<usize>) -> Option<int> {
    match selected::grown(total, first) {
        Some(end) => selected::grown(end, second),
        None => None,
    }
}

/// Whether a payload fits does not depend on the order of its cells.
proof fn cells_fit_in_any_order(total: int, one: Option<usize>, other: Option<usize>)
    ensures after_two(total, one, other) == after_two(total, other, one),
{
}

/// A null takes no bytes, so it never ends a column that still fits.
proof fn a_null_always_fits(total: int)
    requires total <= i32::MAX,
    ensures selected::grown(total, None) == Some(total),
{
}

/// A signed birth states one parent. A second parent that asks for the same child finds no branch.
proof fn a_birth_has_one_parent<T>(point: T, stated: u128, parent: u128, other: u128, first: Option<T>, second: Option<T>)
    requires
        parent != other,
        terminal::kept(Some(point), stated == parent, first),
        terminal::kept(Some(point), stated == other, second),
        first is Some,
    ensures second is None,
{
}

}
