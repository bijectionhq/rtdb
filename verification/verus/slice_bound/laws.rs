// The slice bounds rule: what the slicing readers (columnar `funded::check_slice` and its retained selections,
// `interleave`, query-scan projections, query::operators fixed-size list unnesting, format IPC blocks) rely on.
use crate::slice_bound::within;
use vstd::prelude::*;

verus! {

/// Every index of an admitted slice lies inside its source.
pub fn an_admitted_slice_indexes_inside_its_source(start: usize, length: usize, total: usize, i: usize)
    requires i < length,
{
    let fits = within(start, length, total);
    if fits {
        assert((start as int) + (i as int) < (total as int));
    }
}

/// A slice reaching past its source is refused, however large its start or length, so no sum wraps into range.
pub fn a_slice_past_its_source_is_refused(start: usize, length: usize, total: usize)
    requires start as int + length as int > total as int,
{
    let fits = within(start, length, total);
    assert(!fits);
}

/// An empty slice at the end of its source fits.
pub fn an_empty_slice_at_the_end_fits(total: usize) {
    let fits = within(total, 0, total);
    assert(fits);
}

}
