use vstd::prelude::*;

use crate::terminal_step::{ends_past_cut, expected_time_holds, forks_at};

verus! {

/// Two forks that pass for one order are forks at one position.
pub fn a_passing_fork_is_at_the_ordered_position(
    a: u64, a_as_of: Option<i64>, b: u64, b_as_of: Option<i64>, expected: u64, time: Option<i64>,
) {
    if forks_at(a, a_as_of, expected, time) && forks_at(b, b_as_of, expected, time) {
        assert(a == b);
    }
}

/// A parent that decided anything after the cut is never ended at it, however far its head went.
pub fn a_later_decision_keeps_the_parent(decided: u64, cut: u64, head: u64)
    requires
        decided > cut,
{
    let ends = ends_past_cut(Some(decided), cut, head);
    assert(!ends);
}

/// Records that decide nothing move the head alone, so a parent that may end still may after any number of them.
pub fn a_sweep_after_the_cut_never_keeps_the_parent(decided: Option<u64>, cut: u64, head: u64, later: u64)
    requires
        head <= later,
{
    if ends_past_cut(decided, cut, head) {
        let ends = ends_past_cut(decided, cut, later);
        assert(ends);
    }
}

/// An order that names no time never ends a database at a cut that has one.
pub fn an_absent_time_meets_only_an_absent_time(recorded: i64) {
    let holds = expected_time_holds(None, Some(recorded));
    assert(!holds);
}

}
