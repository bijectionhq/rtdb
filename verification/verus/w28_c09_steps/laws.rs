//! Composition laws for the decisions used by the five production callers.

use crate::{
    allocation_step, assembly_page_step, contract_step, due_commit_step, due_commit_step::Owed, unread_cell_step,
};
use vstd::prelude::*;

verus! {

/// The price of a turn is the same however its charges are grouped.
proof fn charges_do_not_depend_on_their_grouping(one: int, two: int, three: int)
    requires 0 <= one, 0 <= two, 0 <= three,
    ensures assembly_page_step::capped(assembly_page_step::capped(one + two) + three) == assembly_page_step::capped(one + two + three),
{
}

/// A reader that holds no tail is given no commit that it has already covered.
proof fn a_reader_without_a_tail_gets_only_new_commits(covered: u64, empty: bool, at: u64, high: u64, last: Option<u64>, same: bool)
    requires assembly_page_step::takes_group(empty, at, assembly_page_step::stands_at(covered, None), high, false, last, same),
    ensures covered < at <= high,
{
}

/// A page that does not move the private cursor ends in a later commit, so no accepted page leaves the reader in place.
proof fn a_page_that_moves_no_cursor_moves_the_prefix(after: u64, opening: u64, high: u64)
    requires assembly_page_step::follows(after, opening, high, false),
    ensures after < high,
{
}

/// A reserved file has its three numbers, and the next allocation starts after them.
proof fn a_file_shares_no_number_with_the_next_allocation(start: u64, next: u64)
    requires allocation_step::left_after(start, 3) == Some(next),
    ensures allocation_step::has_file(start), start + 2 < next,
{
}

/// If a range is not there, no longer one is.
proof fn what_does_not_fit_does_not_fit_with_more(next: u64, count: u64, more: u64)
    requires allocation_step::left_after(next, count) is None, count <= more,
    ensures allocation_step::left_after(next, more) is None,
{
}

/// A timer is armed at or after the deadline of its purpose.
proof fn no_timer_fires_before_its_deadline(owed: Owed, at: i64)
    requires due_commit_step::deadline_of(owed) == Some(at),
    ensures due_commit_step::paced(due_commit_step::deadline_of(owed)) * 1000 >= at,
{
}

/// What arms no timer here states no deadline that would be lost.
proof fn a_purpose_without_a_timer_has_no_deadline(owed: Owed)
    requires due_commit_step::timer_kind(owed) is None,
    ensures due_commit_step::deadline_of(owed) is None,
{
}

/// A row that does not need its document is judged as one that was read whole.
proof fn a_mark_that_is_not_needed_refuses_nothing(mark: Option<int>)
    ensures unread_cell_step::read_with::<int, int>(unread_cell_step::kept_mark(mark, false)) is Whole,
{
}

/// After a version is replaced, a put that names it changes nothing.
proof fn a_replaced_version_never_lands_again(old: usize, new: usize, other: usize)
    requires old != new,
    ensures ({
        let held = contract_step::holds_after(Some(old), Some(old), new);
        contract_step::holds_after(held, Some(old), other) == held
    }),
{
}

/// A caller that knows the version which it just put is told of no change.
proof fn a_writer_finds_its_own_put(held: Option<usize>, written: usize)
    ensures contract_step::found_since(contract_step::holds_after(held, held, written), Some(written)) is Unchanged,
{
}

}
