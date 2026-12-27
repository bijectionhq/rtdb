//! Composition laws for the reads of a group, a parked fork, the time of an append, key homes and summary witnesses.

use crate::{append_w41_step, segment_log_w41_step};
use vstd::prelude::*;

verus! {

/// Once a burst holds its interests, no later group of it reads them again.
proof fn a_burst_reads_its_interests_once(application: bool, rows: bool)
    ensures !append_w41_step::opens(application, rows, true),
{
}

/// A group that takes rows reads the interests whether or not it is the application's.
proof fn rows_open_the_interests_by_themselves(application: bool)
    ensures append_w41_step::opens(application, true, false),
{
}

/// The latest stamp is never before the ceiling that the writer proposed.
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
