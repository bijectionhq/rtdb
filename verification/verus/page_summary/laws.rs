use crate::production::{BoundsSummary, covers, join_summary};
use vstd::prelude::*;

verus! {

pub fn derived_summary_covers_each_input(
    left: BoundsSummary, right: BoundsSummary,
) -> (result: BoundsSummary)
    ensures covers(result, left), covers(result, right),
{
    join_summary(left, right)
}

pub fn unknown_position_stays_unknown(left: BoundsSummary, right: BoundsSummary)
    requires left.positions is None,
{
    let result = join_summary(left, right);
    assert(result.positions is None);
}

}
