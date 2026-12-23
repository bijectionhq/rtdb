use vstd::prelude::*;

use crate::terminal_step::{expected_time_holds, forks_at};

verus! {

/// Two forks that pass for one order are forks at one position.
pub fn a_passing_fork_is_at_the_ordered_position(
    a: u64, a_as_of: Option<i64>, b: u64, b_as_of: Option<i64>, expected: u64, time: Option<i64>,
) {
    if forks_at(a, a_as_of, expected, time) && forks_at(b, b_as_of, expected, time) {
        assert(a == b);
    }
}

/// An order that names no time never ends a database at a cut that has one.
pub fn an_absent_time_meets_only_an_absent_time(recorded: i64) {
    let holds = expected_time_holds(None, Some(recorded));
    assert(!holds);
}

}
