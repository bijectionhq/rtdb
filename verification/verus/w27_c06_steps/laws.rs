//! Laws that join the production decisions of the six callers.

use crate::{batch_step, memory_step, otlp_step, probe_step, table_versions_step};
use vstd::prelude::*;

verus! {

/// A full request of points without names or tags stays far below two mebibytes, its encoding included.
proof fn a_full_request_is_small()
    ensures 2 * (otlp_step::based(0) + batch_step::points() * otlp_step::with_row(0, 0)) <= 2_097_152,
{
}

/// No position is probed twice.
proof fn positions_rise(order: Seq<usize>, one: int, other: int)
    requires probe_step::numbered(order), 0 <= one < other < order.len(),
    ensures order[one] < order[other],
{
}

/// A removal from a table of bindings always moves the erasure version.
proof fn a_removed_binding_moves_the_erasure_version(retention_hold: bool)
    ensures memory_step::epoch_gates_erasure_spec(retention_hold, table_versions_step::removed(true)),
{
}

/// A removal from any other table moves it exactly where the table holds legal holds.
proof fn another_removal_moves_it_only_for_retention_holds(retention_hold: bool)
    ensures memory_step::epoch_gates_erasure_spec(retention_hold, table_versions_step::removed(false)) == retention_hold,
{
}

}
