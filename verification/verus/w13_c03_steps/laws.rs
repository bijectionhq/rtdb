//! Relationships between the decisions used by the catalog, blob I/O and history folds.

use crate::{io_region_step, object_step, pressure_step, publish_step, temporal_step, unit_filter_step};
use vstd::prelude::*;

verus! {

proof fn inherited_input_uses_file_frontier(
    level: u32, settled: u64, erased: u64, admission: u64, frontier: u64,
)
    requires publish_step::eligible(true, level, settled, erased),
    ensures
        level > 0,
        settled == erased,
        publish_step::cap(false, admission, frontier) == frontier,
        publish_step::cap(true, admission, frontier) == admission,
{}

proof fn posting_keys_and_attachments_require_puts(units: bool, put: bool, columns: usize)
    ensures
        !put ==> !unit_filter_step::ordinary(units, put) && !unit_filter_step::reads_attachment(put, columns),
        put ==> (unit_filter_step::ordinary(units, put) <==> units),
        put ==> (unit_filter_step::reads_attachment(put, columns) <==> columns == 1),
{}

proof fn admitted_total_is_exact(used: u64, extra: u64, limit: u64)
    requires !pressure_step::over_limit(used, extra, limit),
    ensures
        pressure_step::capped_sum(used, extra) == used as int + extra as int,
        pressure_step::capped_sum(used, extra) <= limit,
{}

fn provider_page_respects_both_limits(requested: usize, maximum: usize, index: usize)
    requires requested > 0, maximum > 0,
{
    let fits = object_step::requested_page_fits(requested, maximum);
    let limit = if fits { requested } else { maximum };
    let beyond = object_step::beyond_page(index, limit);
    assert(!beyond <==> (index < requested && index < maximum));
}

fn repeated_child_is_never_counted_again(named: bool) {
    let first = object_step::entry_kind(false, named);
    let repeated = object_step::entry_kind(true, named);
    assert((first is Child) <==> named);
    assert((first is Unreadable) <==> !named);
    assert(repeated is Duplicate);
}

proof fn next_guard_cannot_release_an_older_context(id: u64, next: u64, active: u64)
    requires io_region_step::successor(id) == Some(next), active <= id,
    ensures !io_region_step::owns(active, next),
{}

proof fn boundary_insertions_preserve_shape(
    bounds: usize, cells: usize, lower: bool, upper: bool,
)
    requires
        temporal_step::shape(bounds, cells),
        bounds > 0,
        bounds as int + temporal_step::added(lower, upper) <= usize::MAX as int,
    ensures
        0 <= temporal_step::added(lower, upper) <= 2,
        temporal_step::shape(
            (bounds as int + temporal_step::added(lower, upper)) as usize,
            (cells as int + temporal_step::added(lower, upper)) as usize,
        ),
{}

} // verus!
