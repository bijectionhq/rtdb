//! A restored deadline retains its original marker.
use crate::row_deadline_w33_step;
use vstd::prelude::*;

verus! {

/// The marker that one restore leaves on a slot outlives the next restore.
proof fn a_second_restore_keeps_the_marker(own: Option<u64>, first: u64, second: u64)
    ensures
        row_deadline_w33_step::marked(Some(row_deadline_w33_step::marked(own, first)), second)
            == row_deadline_w33_step::marked(own, first),
{
}

}
