//! Eligibility for fast reads, answer recording and ordered page continuation.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> !enabled || !unrestricted,
))]
pub(super) fn observe_io(enabled: bool, unrestricted: bool) -> bool {
    enabled && unrestricted
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> !requested || redemption,
))]
pub(super) fn record_batch(requested: bool, redemption: bool) -> bool {
    requested && !redemption
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> !recording || !included,
))]
pub(super) fn record_system_from(recording: bool, included: bool) -> bool {
    recording && included
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <= wanted, out <= 1024, out == wanted || out == 1024,
))]
pub(super) fn initial_capacity(wanted: usize) -> usize {
    if wanted > 1024 { 1024 } else { wanted }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if lookahead { last } else { None },
))]
pub(super) fn resume_key<K>(lookahead: bool, last: Option<K>) -> Option<K> {
    if lookahead { last } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if capped { examined } else { None },
))]
pub(super) fn work_boundary<K>(capped: bool, examined: Option<K>) -> Option<K> {
    if capped { examined } else { None }
}

/// A history read without a liveness clock keeps even an expired put.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match clock {
        None => true,
        Some(at) => rtdb_domain::liveness::live(expires, at),
    },
))]
pub(super) fn live_put(expires: Option<i64>, clock: Option<i64>) -> bool {
    match clock {
        None => true,
        Some(at) => rtdb_domain::liveness::expiry_live_at(expires, at),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> !rows || !ordered,
))]
pub(super) fn materializes_rows(rows: bool, ordered: bool) -> bool {
    rows && ordered
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if redemption { 0 as int } else { queries as int },
))]
pub(super) fn plan_slots(queries: usize, redemption: bool) -> usize {
    if redemption { 0 } else { queries }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn materialization_requires_ordered_rows_and_redemption_records_no_plans() {
    assert!(materializes_rows(true, true));
    assert!(!materializes_rows(true, false));
    assert!(!materializes_rows(false, true));
    assert_eq!(plan_slots(3, false), 3);
    assert_eq!(plan_slots(3, true), 0);
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match redeemed { Some(bound) => bound, None => asked },
))]
pub(super) fn batch_queries<T>(asked: T, redeemed: Option<T>) -> T {
    match redeemed { None => asked, Some(bound) => bound }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> !preferred || !series,
))]
pub(super) fn series_columns(preferred: bool, series: bool) -> bool {
    preferred && series
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn the_redeemed_query_supplies_the_tables_and_the_recording() {
    assert_eq!(batch_queries(3, None), 3);
    assert_eq!(batch_queries(3, Some(4)), 4);
    assert!(series_columns(true, true));
    assert!(!series_columns(true, false));
    assert!(!series_columns(false, true));
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum SliceAction { Skip, Return, Lookahead }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Skip) <==> !selected,
        (out is Return) <==> selected && !full,
        (out is Lookahead) <==> selected && full,
))]
pub(super) fn slice_action(selected: bool, full: bool) -> SliceAction {
    if !selected { SliceAction::Skip }
    else if full { SliceAction::Lookahead }
    else { SliceAction::Return }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> !visible || !valid,
))]
pub(super) fn index_admitted(visible: bool, valid: bool) -> bool {
    visible && valid
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> decided || recording,
))]
pub(super) fn probe_terms(decided: bool, recording: bool) -> bool {
    !decided && !recording
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn only_a_selected_slice_beyond_the_limit_ends_the_page() {
    assert_eq!(slice_action(false, true), SliceAction::Skip);
    assert_eq!(slice_action(false, false), SliceAction::Skip);
    assert_eq!(slice_action(true, false), SliceAction::Return);
    assert_eq!(slice_action(true, true), SliceAction::Lookahead);
    for (first, second, admitted, probe) in [
        (false, false, false, true), (true, false, false, false),
        (false, true, false, false), (true, true, true, false),
    ] {
        assert_eq!(index_admitted(first, second), admitted);
        assert_eq!(probe_terms(first, second), probe);
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_clock_excludes_a_put_at_its_expiry() {
        assert!(live_put(Some(5), None));
        assert!(live_put(None, Some(5)));
        assert!(live_put(Some(5), Some(4)));
        assert!(!live_put(Some(5), Some(5)));
    }

    #[test]
    fn only_lookahead_resumes_at_the_last_returned_key() {
        assert_eq!(resume_key(false, Some(7)), None);
        assert_eq!(resume_key(true, Some(7)), Some(7));
        assert_eq!(work_boundary(true, Some(9)), Some(9));
        assert_eq!(work_boundary(false, Some(9)), None);
    }
}
