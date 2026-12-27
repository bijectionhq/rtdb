//! Composition laws for the exports of transitions, the branches of an ending parent and the cells of a plain leaf column.

use crate::{selected_w34_step as selected, terminal_w34_step as terminal, transitions_w34_step as transitions};
use transitions::{Fault, Planned};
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

/// A page read at another cut tells its reader as little as an owner that cannot answer.
proof fn a_page_of_another_cut_is_an_unanswered_read<T, E>(page: Option<T>, error: E)
    ensures transitions::page_at(false, page) == transitions::known(Err::<T, E>(error)),
{
}

/// Only changes give turns, and the turns are those of the plan.
proof fn a_suffix_is_never_made_up<T>(planned: Planned<T>, turns: T)
    ensures transitions::suffix(planned) == Ok::<T, Fault>(turns) <==> planned == Planned::Changes(turns),
{
}

/// The end of a plan that was collected differs from one that exceeds its budget, so a caller knows whether a retry can help.
proof fn a_collected_suffix_is_no_budget_fault<T>()
    ensures transitions::suffix(Planned::<T>::Collected) != transitions::suffix(Planned::<T>::OverBudget),
{
}

}
