use vstd::prelude::*;

use crate::terminal_step::{ends_past_cut, expected_time_holds, forks_at};
use crate::terminal_w50_step::{fork_version, inherited_prefix, published_at};

verus! {

pub fn successor_birth_and_publication_bind_distinct_coordinates(
    root: Option<u64>, inherited: Option<u64>, forked: bool, position: u64, basis: u64,
    at: u64, as_of: Option<i64>, recorded: Option<i64>,
    published: u64, published_time: Option<i64>, cut: u64, time: Option<i64>,
) {
    let version = fork_version(root, inherited, forked, position, basis);
    let cap_ok = expected_time_holds(time, recorded);
    let birth_ok = forks_at(at, as_of, version, time);
    let branch_ok = published_at(published, published_time, cut, time);
    assert((cap_ok && birth_ok && branch_ok) <==> (
        recorded == time && published == cut && published_time == time
        && at == (match root {
            Some(frontier) => frontier,
            None => if forked && position == 0 && inherited is Some { inherited->0 } else { basis },
        })
        && !(as_of is Some && time is Some && as_of->0 < time->0)
    ));
}

pub fn a_fork_at_position_zero_cannot_supply_its_own_birth_packet(birth: u64, basis: u64)
    requires birth > 0,
{
    let version = fork_version(None, Some(birth), true, 0, basis);
    let through = inherited_prefix(version, Some(birth));
    assert(through == Some(birth));
}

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
