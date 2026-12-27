//! Consequences of the pool signer and WAL turn contracts.

use crate::{
    pool_signer_w42_step::{Selection, selected},
    writer_w42_step::{Publication, fits, idle, offsets, outcome},
};
use vstd::prelude::*;

verus! {

proof fn only_one_named_root_can_supply_a_signer<T>(root: T, another: bool)
    ensures
        selected(Some(root), another) == Selection::Unique(root) <==> !another,
        selected(Some(root), true) == Selection::<T>::Duplicate,
        selected(None::<T>, false) == Selection::<T>::Missing,
{
}

/// A record that fails the size check never reaches the append.
/// Once it fits, an append failure must stop the writer even at the exact limit.
proof fn admission_separates_declines_from_failed_appends(sealed: usize, stamp: usize, limit: usize, append_failed: bool)
    ensures
        outcome(!fits(sealed, stamp, limit), !fits(sealed, stamp, limit) || append_failed)
            == if sealed as int + stamp as int > limit as int { Publication::Declined }
               else if append_failed { Publication::Failed }
               else { Publication::Installed },
{
}

proof fn a_stopped_log_cannot_be_idle(copying: bool, declined: bool, failed: bool)
    requires outcome(declined, failed) == Publication::Failed,
    ensures !idle(copying, !failed),
{
}

proof fn consecutive_turns_partition_the_group(start: u64, first: u64, middle: u64, last: u64)
    requires start <= first, first <= middle, middle <= last,
    ensures
        offsets(start, first, middle).1 == offsets(start, middle, last).0,
        offsets(start, first, middle).1 - offsets(start, first, middle).0
            + (offsets(start, middle, last).1 - offsets(start, middle, last).0)
            == offsets(start, first, last).1 - offsets(start, first, last).0,
        offsets(start, middle, middle).0 == offsets(start, middle, middle).1,
{
}

}
