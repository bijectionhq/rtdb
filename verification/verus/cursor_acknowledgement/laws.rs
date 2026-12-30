use vstd::prelude::*;
use crate::acknowledge_step::{covers, event_reach, Reach};

verus! {

/// Event ordinals decide coverage only when both cursors stop inside the same commit.
pub(crate) fn page_covers_reader(through: u64, page: Option<u64>, after: u64, reader: Option<u64>) -> (out: bool)
    ensures out == (through > after || (through == after && (
        page is None || (page is Some && reader is Some && page->0 >= reader->0)
    ))),
{
    let comparison = match page {
        None => None,
        Some(end) => match reader {
            None => Some(None),
            Some(start) => Some(Some(end < start)),
        },
    };
    covers(through, after, event_reach(comparison))
}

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
