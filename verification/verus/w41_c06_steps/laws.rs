//! Composition laws for the reads of a group, a parked fork, the time of an append, key homes and summary witnesses.

use crate::{segment_log_w41_step};
use vstd::prelude::*;

verus! {

proof fn a_stamp_is_not_before_its_ceiling(ceiling: i64, behind: u64)
    ensures segment_log_w41_step::later(ceiling as int, behind as int) >= ceiling,
{
}

/// A keeper that may be later never moves the latest stamp earlier.
proof fn a_later_keeper_stamps_no_earlier(ceiling: i64, one: u64, other: u64)
    requires one <= other,
    ensures segment_log_w41_step::later(ceiling as int, one as int) <= segment_log_w41_step::later(ceiling as int, other as int),
{
}

/// The latest stamp is a time.
proof fn a_latest_stamp_is_a_time(ceiling: i64, behind: u64)
    ensures i64::MIN <= segment_log_w41_step::later(ceiling as int, behind as int) <= i64::MAX,
{
}

}
