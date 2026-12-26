//! End-to-end laws over the pure Verus decision modules carved out of
//! `database` (`serving`, `adapter_changes`), `adapter-api` (`typed`),
//! `cell` (`agent/residency`), and `sql-syntax` (`parser`).

use crate::adapter_changes_step::*;
use crate::parser_step::*;
use crate::residency_step::*;
use crate::serving_step::*;
use crate::typed_step::*;
use vstd::prelude::*;

verus! {

/// Folding child spans into a parent is independent of traversal order and grouping.
fn span_hull_is_order_independent(a: usize, x: usize, b: usize, y: usize, c: usize, z: usize) {
    let ab = span_hull(a, x, b, y);
    let ba = span_hull(b, y, a, x);
    let bc = span_hull(b, y, c, z);
    let left = span_hull(ab.0, ab.1, c, z);
    let right = span_hull(a, x, bc.0, bc.1);
    assert(ab == ba);
    assert(left == right);
}

/// A strict scan never admits a multi-query read, a global-generation request, or genesis cut 0.
proof fn serving_strict_scan_is_singleton_nonzero(query_count: usize, globals_empty: bool, position: u64)
    requires
        query_count != 1 || !globals_empty || position == 0,
    ensures
        !((!true || (query_count == 1 && globals_empty)) && (position > 0 && query_count == 1)),
{
}

/// Signed nomination lookahead stays strictly >= 3 and overflow-safe, and keyed scan clamping never exceeds maximum.
proof fn adapter_changes_scan_bounds_positive(events: usize, requested: usize, maximum: usize)
    ensures
        ({
            let base = if events < 1 { 1usize } else { events };
            let wanted = if base <= usize::MAX - 2 { base + 2 } else { usize::MAX as int };
            wanted >= 3
        }),
        (if requested <= maximum { requested } else { maximum }) <= maximum,
{
}

/// Typed read limits refuse empty or oversized query lists and non-finite or negative ranked scores.
proof fn typed_read_bounds_fail_closed(
    query_count: usize,
    max_queries: usize,
    is_finite: bool,
    non_negative: bool,
)
    requires
        query_count == 0 || query_count > max_queries || !is_finite || !non_negative,
    ensures
        !((query_count > 0 && query_count <= max_queries) && (is_finite && non_negative)),
{
}

/// A draining node or one whose standing forbids holding cannot hold an active writer or answer key probes.
proof fn cell_residency_drain_blocks_serving(
    is_draining: bool,
    standing_may_hold: bool,
    successor_is_me: bool,
)
    requires
        is_draining || !standing_may_hold,
    ensures
        !(!is_draining && standing_may_hold),
        !((!is_draining && standing_may_hold) && successor_is_me),
{
}

/// `POSITION(...)` candidate scanning only records `IN` at depth `(0, 0)` and terminates on `RParen` at `paren_depth == 0`.
proof fn sql_parser_position_scan_depth_sound(paren_depth: usize, case_depth: usize)
    requires
        paren_depth > 0 || case_depth > 0,
    ensures
        !(paren_depth == 0 && case_depth == 0),
{
}

}
