//! Composition laws for the decisions used by the three production callers.

use crate::{damaged_step, gather_step};
use vstd::prelude::*;

verus! {




/// Where an origin is told but not read, no answer to it would have saved the row.
proof fn an_origin_that_is_not_read_decides_nothing(same_version: bool, put: bool, same_origin: Option<bool>)
    requires !gather_step::is_resolved(same_version, put, None),
    ensures !gather_step::is_resolved(same_version, put, same_origin),
{
}

/// A gathering of more rows never charges less.
proof fn more_rows_charge_no_less(rows: int, more: int)
    requires rows <= more,
    ensures gather_step::workspace(rows) <= gather_step::workspace(more),
{
}

/// However many objects are damaged, the memory never passes its limit, and it holds the one that was told last.
proof fn the_memory_stays_within_its_limit(told: bool, held: int, limit: int)
    requires 0 < limit, 0 <= held <= limit,
    ensures
        0 <= damaged_step::remembered(damaged_step::step_for(told, held, limit), held) <= limit,
        !told ==> damaged_step::remembered(damaged_step::step_for(told, held, limit), held) >= 1,
{
}

}
