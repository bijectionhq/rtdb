#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const SCAN_PAGE_ENTRIES: usize = 32;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (count <= SCAN_PAGE_ENTRIES && (!resumes || (count == SCAN_PAGE_ENTRIES && same_cursor))),
))]
pub(super) fn admits_marker_scan_page(count: usize, resumes: bool, same_cursor: bool) -> bool {
    count <= SCAN_PAGE_ENTRIES && (!resumes || (count == SCAN_PAGE_ENTRIES && same_cursor))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (exact_effects && !has_capsule),
))]
pub(super) fn covers_native_contributor(exact_effects: bool, has_capsule: bool) -> bool {
    exact_effects && !has_capsule
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == ((!resuming || previous_complete) && observed_complete),
))]
pub(super) fn preserves_native_coverage(resuming: bool, previous_complete: bool, observed_complete: bool) -> bool {
    (!resuming || previous_complete) && observed_complete
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (exhausted && complete),
))]
pub(super) fn publishes_native_completion(exhausted: bool, complete: bool) -> bool {
    exhausted && complete
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (exhausted && !later_close),
))]
pub(super) fn retires_native_dispatch(exhausted: bool, later_close: bool) -> bool {
    exhausted && !later_close
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (exact_key && exact_publication && close > 0 && close < written && written <= head && exact_input),
))]
pub(super) fn admits_native_completion_observation(
    exact_key: bool, exact_publication: bool, close: u64, written: u64, head: u64, exact_input: bool,
) -> bool {
    exact_key && exact_publication && close > 0 && close < written && written <= head && exact_input
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (first > 0 && first < later && later <= held && first_micros <= later_micros),
))]
pub(crate) fn admits_fact_followup(first: u64, first_micros: i64, later: u64, later_micros: i64, held: u64) -> bool {
    first > 0 && first < later && later <= held && first_micros <= later_micros
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (nonempty && all_in_scope),
))]
pub(super) fn admits_partition_native_census(nonempty: bool, all_in_scope: bool) -> bool {
    nonempty && all_in_scope
}
