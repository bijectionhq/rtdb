//! What a grouped constraint may take from the count that it reads.

use crate::{group_steps::{count_at, merge, total, Step}, timestamp::Timestamp};
use vstd::prelude::*;

verus! {

/// GROUP-STEPS-1: the count a merge returns answers at every instant from its floor on with the sum of the two that went in.
/// So a constraint judged at the head or later sees each row once, whichever commits were merged before.
fn a_merged_count_answers_for_both(left: &[Step], right: &[Step], floor: Timestamp, at: Timestamp)
    requires floor.0 <= at.0,
{
    if let Some(merged) = merge(left, right, floor) {
        let count = count_at(merged.as_slice(), at);
        assert(count == total(left@, at.0 as int) + total(right@, at.0 as int));
    }
}

}
