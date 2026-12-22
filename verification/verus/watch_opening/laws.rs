// The opening of a database subscription (RTDB `Read.WatchOpening`).
// The caller, `Subscriber::next`, asks for the committed end in a round sent after it sampled the feed, and reports
// what `unreported` returns before any later feed entry.
use crate::opening::unreported;
use vstd::prelude::*;

verus! {

/// A commit after the starting cut that the round covers is reached by the opening report.
pub fn a_commit_before_the_round_is_reported(held: u64, committed: u64, commit: u64)
    requires held < commit <= committed,
{
    let opening = unreported(held, committed);
    assert(opening == Some(committed));
}

/// A subscriber that already holds the committed end hears nothing twice.
pub fn a_held_end_is_not_reported_again(held: u64, committed: u64)
    requires committed <= held,
{
    let opening = unreported(held, committed);
    assert(opening is None);
}

}
