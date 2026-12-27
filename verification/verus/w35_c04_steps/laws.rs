//! Composition laws for replayed positions and dated rewrites.

use crate::{key_tables_w35_step, ranked_w35_step};
use vstd::prelude::*;

verus! {

/// A version that names its own position keeps it, whatever transaction its event names.
proof fn a_version_keeps_its_own_position(position: u64, first: Option<i64>, second: Option<i64>)
    ensures ranked_w35_step::position_of(Some(position), first) == ranked_w35_step::position_of(Some(position), second),
{
}

/// A rewrite that parts its rows by date has no dated output that takes the entries of no other one.
fn a_partitioned_rewrite_has_no_dated_primary(recorded: Option<usize>, carries: bool) {
    let primary = key_tables_w35_step::primary_date(false, recorded);
    let target = key_tables_w35_step::carry_target(primary, carries);
    assert(target is None);
}

}
