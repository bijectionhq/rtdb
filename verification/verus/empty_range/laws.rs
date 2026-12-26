// What an empty range says of the rows that it holds at each version.

use crate::occupied::{first_in_interval, first_row, Counted, Negative};
use vstd::prelude::*;

verus! {

/// Checking the initial snapshot and the strict suffix covers every requested version exactly once.
pub proof fn the_initial_count_separates_the_history(after: u64, cut: u64, first: u64, version: u64)
    requires first_in_interval(after, cut, Some(first)),
    ensures
        after < first <= cut,
        (after < version <= cut) <==> (version == first || first < version <= cut),
{
}

/// Only zero rows in the initial snapshot allow the read to continue into the later commits.
pub proof fn the_initial_snapshot_decides_unless_empty(initial: Counted, out: Result<Option<u64>, Negative>)
    requires first_row(seq![initial], out),
    ensures match out {
        Ok(None) => initial.rows == 0,
        Ok(Some(at)) => initial.rows > 0 && at == initial.at,
        Err(_) => initial.rows < 0,
    },
{
    assert(seq![initial].len() == 1);
    assert(seq![initial][0] == initial);
}

/// The commits are in the order of their positions, one entry for each commit.
pub open spec fn ordered(commits: Seq<Counted>) -> bool {
    forall|i: int, j: int| 0 <= i < j < commits.len() ==> (#[trigger] commits[i]).at < (#[trigger] commits[j]).at
}

/// The rows that a range holds at `version`, where it held none before `commits`.
pub open spec fn held_at(commits: Seq<Counted>, version: u64) -> int
    decreases commits.len(),
{
    if commits.len() == 0 { 0 } else {
        held_at(commits.drop_last(), version) + if commits.last().at <= version { commits.last().rows as int } else { 0 }
    }
}

proof fn commits_without_rows_hold_none(commits: Seq<Counted>, version: u64)
    requires forall|i: int| 0 <= i < commits.len() && (#[trigger] commits[i]).at <= version ==> commits[i].rows == 0,
    ensures held_at(commits, version) == 0,
    decreases commits.len(),
{
    if commits.len() > 0 {
        let before = commits.drop_last();
        assert forall|i: int| 0 <= i < before.len() && (#[trigger] before[i]).at <= version implies before[i].rows == 0 by {
            assert(before[i] == commits[i]);
        }
        commits_without_rows_hold_none(before, version);
        assert(commits.last() == commits[commits.len() - 1]);
    }
}

/// The commit at `i` is the only one up to its position that changes the count.
proof fn one_commit_gives_the_count(commits: Seq<Counted>, i: int)
    requires ordered(commits), 0 <= i < commits.len(), forall|j: int| 0 <= j < i ==> (#[trigger] commits[j]).rows == 0,
    ensures held_at(commits, commits[i].at) == commits[i].rows,
    decreases commits.len(),
{
    let version = commits[i].at;
    let before = commits.drop_last();
    assert(commits.last() == commits[commits.len() - 1]);
    if i == commits.len() - 1 {
        assert forall|j: int| 0 <= j < before.len() && (#[trigger] before[j]).at <= version implies before[j].rows == 0 by {
            assert(before[j] == commits[j]);
        }
        commits_without_rows_hold_none(before, version);
    } else {
        assert forall|j: int, k: int| 0 <= j < k < before.len() implies (#[trigger] before[j]).at < (#[trigger] before[k]).at by {
            assert(before[j] == commits[j] && before[k] == commits[k]);
        }
        assert forall|j: int| 0 <= j < i implies (#[trigger] before[j]).rows == 0 by {
            assert(before[j] == commits[j]);
        }
        assert(before[i] == commits[i]);
        one_commit_gives_the_count(before, i);
        assert(commits[i].at < commits[commits.len() - 1].at);
    }
}

/// A range that is told empty holds no row at any version of the interval.
pub proof fn an_empty_range_never_held_a_row(commits: Seq<Counted>, version: u64)
    requires first_row(commits, Ok(None)),
    ensures held_at(commits, version) == 0,
{
    commits_without_rows_hold_none(commits, version);
}

/// The version that is named holds a row, and no earlier version does.
pub proof fn the_named_version_is_the_first_with_a_row(commits: Seq<Counted>, first: u64, version: u64)
    requires ordered(commits), first_row(commits, Ok(Some(first))),
    ensures
        held_at(commits, first) > 0,
        version < first ==> held_at(commits, version) == 0,
{
    let i = choose|i: int| 0 <= i < commits.len() && (#[trigger] commits[i]).rows > 0 && commits[i].at == first
        && forall|j: int| 0 <= j < i ==> (#[trigger] commits[j]).rows == 0;
    one_commit_gives_the_count(commits, i);
    if version < first {
        assert forall|j: int| 0 <= j < commits.len() && (#[trigger] commits[j]).at <= version implies commits[j].rows == 0 by {
            if i < j { assert(commits[i].at < commits[j].at); }
        }
        commits_without_rows_hold_none(commits, version);
    }
}

/// The read refuses only evidence by which the range held fewer rows than none.
pub proof fn a_refused_count_went_below_zero(commits: Seq<Counted>)
    requires ordered(commits), first_row(commits, Err(Negative)),
    ensures exists|version: u64| #[trigger] held_at(commits, version) < 0,
{
    let i = choose|i: int| 0 <= i < commits.len() && (#[trigger] commits[i]).rows < 0
        && forall|j: int| 0 <= j < i ==> (#[trigger] commits[j]).rows == 0;
    one_commit_gives_the_count(commits, i);
    assert(held_at(commits, commits[i].at) < 0);
}

}
