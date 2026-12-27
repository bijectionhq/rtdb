//! Live and snapshot reads agree on a representable sum and distinguish overflow from an empty group only on the live path.

use crate::maintained_w45_step::{Live, live, occupied, snapshot};
use vstd::prelude::*;

verus! {

proof fn empty_groups_skip_narrowing(count: i64, narrowed: Option<i128>, null: i128)
    requires count >= 0, !occupied(count),
    ensures
        count == 0,
        live(if occupied(count) { Some(narrowed) } else { None }) == Live::Empty,
        snapshot(if occupied(count) { Some(narrowed) } else { None }, null) == null,
{
}

proof fn a_present_total_agrees(count: i64, value: i128, null: i128)
    requires count > 0,
    ensures
        live(if occupied(count) { Some(Some(value)) } else { None }) == Live::Decimal(value),
        snapshot(if occupied(count) { Some(Some(value)) } else { None }, null) == value,
{
}

proof fn only_live_reads_refuse_overflow(count: i64, null: i128)
    requires count > 0,
    ensures
        live(if occupied(count) { Some(None) } else { None }) == Live::Overflow,
        snapshot(if occupied(count) { Some(None) } else { None }, null) == null,
{
}

}
