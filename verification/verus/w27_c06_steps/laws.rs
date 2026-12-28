//! OTLP requests, resolved clock readings, recorded page overlays, probe orders and due failure series.

use crate::{batch_step, otlp_step, probe_step};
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

}
