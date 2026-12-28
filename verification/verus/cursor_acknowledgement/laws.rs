use vstd::prelude::*;
use crate::acknowledge_step::{covers, Reach};

verus! {

/// Coverage cannot go back across commits.
pub(crate) fn coverage_preserves_commit_order(through: u64, after: u64, reach: Reach) -> (out: bool)
    ensures out ==> through >= after, through > after ==> out,
{
    covers(through, after, reach)
}

/// Inside a commit, an event cursor cannot cover the end of the commit.
pub(crate) fn part_cannot_cover_whole(position: u64) -> (out: bool)
    ensures !out,
{
    covers(position, position, Reach::Part)
}

/// A later event or the end of a commit covers an earlier event at the same position.
pub(crate) fn events_at_one_commit(position: u64, reach: Reach) -> (out: bool)
    ensures out == (reach is Whole || reach is Reaches),
{
    covers(position, position, reach)
}

}
