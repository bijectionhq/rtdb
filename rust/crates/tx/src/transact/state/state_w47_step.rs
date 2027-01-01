//! Index reads and epoch bootstrap use transaction evidence and the current head.
//! Applied writes and typed refusals take their receipt binding from the same request field.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn binding<T>(adapter: Option<Option<T>>) -> Option<T> {
    match adapter {
        Some(decision) => decision,
        None => None,
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == binding(adapter),
        (out is None) <==> (adapter is None || adapter == Some(None)),
))]
pub(super) fn receipt_binding<T>(adapter: Option<Option<T>>) -> Option<T> {
    match adapter {
        Some(Some(decision)) => Some(decision),
        Some(None) | None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (writes || statistics),
))]
pub(crate) fn registry_bypass(writes: bool, statistics: bool) -> bool {
    writes || statistics
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (sources && unbacked),
))]
pub(crate) fn checkpoint_sources(sources: bool, unbacked: bool) -> bool {
    sources && unbacked
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (placed && invalidates && search),
))]
pub(crate) fn erased_version_read(placed: bool, invalidates: bool, search: bool) -> bool {
    placed && invalidates && search
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (erase && !home && search),
))]
pub(crate) fn index_history(erase: bool, home: bool, search: bool) -> bool {
    erase && !home && search
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (begun || abandoned),
))]
pub(crate) fn epoch_forgotten(begun: bool, abandoned: bool) -> bool {
    begun || abandoned
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!same || covered),
))]
pub(crate) fn projection_told(same: bool, covered: bool) -> bool {
    !same || covered
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (sources && covered),
))]
pub(crate) fn retiring_place(sources: bool, covered: bool) -> bool {
    sources && covered
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (text && !covered),
))]
pub(crate) fn bootstrap_candidate(text: bool, covered: bool) -> bool {
    text && !covered
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!valid_time && present),
))]
pub(crate) fn epoch_available(valid_time: bool, present: bool) -> bool {
    !valid_time && present
}

#[cfg(test)]
mod index_tests {
    use super::*;

    #[test]
    fn registry_changes_and_statistics_independently_bypass_cache() {
        assert!(registry_bypass(true, false));
        assert!(registry_bypass(false, true));
        assert!(!registry_bypass(false, false));
    }

    #[test]
    fn only_placed_search_erases_need_history() {
        assert!(index_history(true, false, true));
        assert!(!index_history(true, true, true));
        assert!(!erased_version_read(true, checkpoint_sources(false, true), true));
        assert!(erased_version_read(true, checkpoint_sources(true, true), true));
    }

    #[test]
    fn uncovered_current_text_projection_needs_evidence() {
        assert!(bootstrap_candidate(true, false));
        assert!(!projection_told(true, false));
        assert!(projection_told(false, false));
        assert!(!retiring_place(true, false));
        assert!(epoch_forgotten(false, true));
        assert!(!epoch_available(true, true));
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!routed && !identical),
))]
pub(crate) fn sections_disagree(routed: bool, identical: bool) -> bool {
    !routed && !identical
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match generation {
        Some(g) if g > 0 => g,
        _ => match defined { Some(position) => position, None => 0 },
    }),
))]
pub(crate) fn kept_generation(generation: Option<u64>, defined: Option<u64>) -> u64 {
    match generation {
        Some(g) if g > 0 => g,
        Some(_) | None => match defined { Some(position) => position, None => 0 },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match supplied { Some(meta) => meta, None => prepared }),
))]
pub(crate) fn check_metadata<T>(supplied: Option<T>, prepared: T) -> T {
    match supplied { Some(meta) => meta, None => prepared }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if !included { None } else if index { Some(Some(commit)) } else { Some(None) }),
))]
pub(crate) fn counted_interval<T>(included: bool, index: bool, commit: T) -> Option<Option<T>> {
    if !included { return None; }
    if index { Some(Some(commit)) } else { Some(None) }
}

#[cfg(test)]
mod staging_tests {
    use super::*;

    #[test]
    fn generation_uses_definition_position_only_when_generation_is_missing_or_zero() {
        assert_eq!(kept_generation(Some(3), Some(9)), 3);
        assert_eq!(kept_generation(Some(0), Some(9)), 9);
        assert_eq!(kept_generation(None, Some(9)), 9);
        assert_eq!(kept_generation(None, None), 0);
    }

    #[test]
    fn counted_data_keeps_its_interval_but_indexes_begin_at_commit() {
        assert_eq!(counted_interval(false, true, 7), None);
        assert_eq!(counted_interval(true, false, 7), Some(None));
        assert_eq!(counted_interval(true, true, 7), Some(Some(7)));
    }

    #[test]
    fn routed_sections_may_differ_and_supplied_metadata_takes_precedence() {
        assert!(!sections_disagree(true, false));
        assert!(sections_disagree(false, false));
        assert_eq!(check_metadata(Some(4), 2), 4);
        assert_eq!(check_metadata(None, 2), 2);
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if by_id { None } else { column }),
))]
pub(super) fn locality_column<T>(column: Option<T>, by_id: bool) -> Option<T> {
    if by_id { None } else { column }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Some) <==> (coverage is None || coverage == Some(false) || changed),
        (out == Some(true)) <==> (coverage != Some(true)),
))]
pub(super) fn erased_epoch_read(coverage: Option<bool>, changed: bool) -> Option<bool> {
    match coverage {
        None | Some(false) => Some(true),
        Some(true) => if changed { Some(false) } else { None },
    }
}

#[cfg(test)]
#[test]
fn erase_coverage_suppresses_only_unchanged_epoch_reads() {
    assert_eq!(erased_epoch_read(None, false), Some(true));
    assert_eq!(erased_epoch_read(Some(false), true), Some(true));
    assert_eq!(erased_epoch_read(Some(true), false), None);
    assert_eq!(erased_epoch_read(Some(true), true), Some(false));
}
