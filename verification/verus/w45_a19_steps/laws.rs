//! A refused geometry blocks publication of this row and scoring of the next one.

use crate::leaf_w45_step::{RowRoute, evaluation, publishable};
use vstd::prelude::*;

verus! {

proof fn refusal_stops_this_and_next_row(before: bool, after: bool, matched: bool)
    requires
        evaluation(true, before) == RowRoute::Score,
        after,
    ensures
        !before,
        !publishable(matched, after),
        evaluation(true, after) == RowRoute::Refused,
{
}

proof fn published_row_leaves_scoring_open(before: bool, after: bool, matched: bool)
    requires
        evaluation(true, before) == RowRoute::Score,
        publishable(matched, after),
    ensures
        matched,
        !before && !after,
        evaluation(true, after) == RowRoute::Score,
{
}

}
