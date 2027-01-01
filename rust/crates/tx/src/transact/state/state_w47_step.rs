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
