//! The removal of closed units is called in time only if every file ends by its own deadline and every table was read.

use super::standing_step::{Owed, all_in_time, ends, judged};
use vstd::prelude::*;

verus! {

/// REMOVAL-STANDING-1: a removal that is called in time was read whole, and each of its files ends by its deadline.
fn in_time_is_said_of_a_whole_removal(order: &[Owed], now: i64, rate: u64, all_read: bool) -> (out: Option<bool>)
    ensures
        out == Some(true) ==> all_read && forall|i: int| 0 <= i < order@.len() ==> #[trigger] ends(order@, now, rate, i) <= order@[i].erase_by,
{
    judged(all_in_time(order, now, rate), all_read)
}

/// REMOVAL-STANDING-2: an unread table does not excuse a removal that is late by what was read, and with everything read
/// there is always a verdict.
fn a_verdict_is_missing_only_for_an_unread_table(in_time: bool, all_read: bool) -> (out: Option<bool>)
    ensures out is None ==> !all_read && in_time,
{
    judged(in_time, all_read)
}

/// REMOVAL-STANDING-3: a removal that owes nothing is in time.
fn nothing_owed_is_in_time(now: i64, rate: u64) -> (out: Option<bool>)
    ensures out == Some(true),
{
    let order: Vec<Owed> = Vec::new();
    judged(all_in_time(order.as_slice(), now, rate), true)
}

}
