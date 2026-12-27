//! Admission of typed mutations at their assigned log position.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> granted >= next))]
pub(super) fn regresses_position(granted: u64, next: u64) -> bool {
    granted < next
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !exact || !by_place || staged_or_partial))]
pub(super) fn system_definition(exact: bool, by_place: bool, staged_or_partial: bool) -> bool {
    exact && by_place && !staged_or_partial
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> writes > 0 || adds > 0 || erasures > 0))]
pub(super) fn may_validate_without_append(writes: usize, adds: usize, erasures: usize) -> bool {
    writes == 0 && adds == 0 && erasures == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> series && !unnamed))]
pub(super) fn invalid_series_edit(series: bool, unnamed: bool) -> bool {
    !series || unnamed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !series && 0 < place <= maximum && 0 < id <= maximum))]
pub(super) fn invalid_delta_address(series: bool, place: usize, id: usize, maximum: usize) -> bool {
    series || place == 0 || place > maximum || id == 0 || id > maximum
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Publication {
    Validate,
    Append,
    AppendRefusal,
}

/// Only a successful batch with no effects and no mandatory record can omit the append.
/// A refusal carries any bound reclaims made while preparing the batch.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Validate) == (empty == Some(true) && !record),
    (out is AppendRefusal) == (empty is None),
    (out is Append) == (empty is Some && (empty == Some(false) || record)),
))]
pub(super) fn publication(empty: Option<bool>, record: bool) -> Publication {
    match empty {
        None => Publication::AppendRefusal,
        Some(true) if !record => Publication::Validate,
        Some(_) => Publication::Append,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !in_parts || erasures == 0))]
pub(super) fn splits_erase(in_parts: bool, erasures: usize) -> bool {
    in_parts && erasures != 0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validation_cannot_discard_an_erasure() {
        assert!(may_validate_without_append(0, 0, 0));
        assert!(!may_validate_without_append(0, 0, 1));
    }

    #[test]
    fn empty_effects_do_not_override_refusals_or_mandatory_records() {
        assert!(matches!(publication(None, false), Publication::AppendRefusal));
        assert!(matches!(publication(Some(true), true), Publication::Append));
        assert!(matches!(publication(Some(true), false), Publication::Validate));
        assert!(matches!(publication(Some(false), false), Publication::Append));
    }

    #[test]
    fn delta_accepts_both_key_limits_only_on_non_series_tables() {
        assert!(!invalid_delta_address(false, 8, 8, 8));
        assert!(invalid_delta_address(true, 8, 8, 8));
        assert!(invalid_delta_address(false, 0, 8, 8));
        assert!(invalid_delta_address(false, 8, 9, 8));
    }
}
