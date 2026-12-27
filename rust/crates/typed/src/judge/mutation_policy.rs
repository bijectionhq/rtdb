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

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> procedure || writes > 0 || adds > 0 || deadlines > 0 || cancelled > 0 || erasures > 0))]
pub(super) fn may_validate_without_append(procedure: bool, writes: usize, adds: usize, deadlines: usize, cancelled: usize, erasures: usize) -> bool {
    !procedure && writes == 0 && adds == 0 && deadlines == 0 && cancelled == 0 && erasures == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> series && !unnamed))]
pub(super) fn invalid_series_edit(series: bool, unnamed: bool) -> bool {
    !series || unnamed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !series && 0 < place <= maximum && 0 < id <= maximum))]
pub(super) fn invalid_delta_address(series: bool, place: usize, id: usize, maximum: usize) -> bool {
    series || place == 0 || place > maximum || id == 0 || id > maximum
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> references == 0 || deferred))]
pub(super) fn binds_counter(references: usize, deferred: bool) -> bool {
    references > 0 && !deferred
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> retention || system))]
pub(super) fn copyable_image(retention: bool, system: bool) -> bool {
    !retention && !system
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !in_parts || erasures == 0))]
pub(super) fn splits_erase(in_parts: bool, erasures: usize) -> bool {
    in_parts && erasures != 0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validation_cannot_discard_a_cancellation_or_a_procedure_receipt() {
        assert!(may_validate_without_append(false, 0, 0, 0, 0, 0));
        assert!(!may_validate_without_append(false, 0, 0, 0, 1, 0));
        assert!(!may_validate_without_append(true, 0, 0, 0, 0, 0));
    }

    #[test]
    fn delta_accepts_both_key_limits_only_on_non_series_tables() {
        assert!(!invalid_delta_address(false, 8, 8, 8));
        assert!(invalid_delta_address(true, 8, 8, 8));
        assert!(invalid_delta_address(false, 0, 8, 8));
        assert!(invalid_delta_address(false, 8, 9, 8));
    }
}
