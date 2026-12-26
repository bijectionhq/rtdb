//! Admission of staged edits before they can replace any committed row or sample.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: staged_admission = RTDB.Query.StagedAdmission.editBudget
pub open spec fn edits_fit_spec(added: nat, removed: nat, limit: nat) -> bool {
    added + removed <= limit
}

// lean-link: staged_admission = RTDB.Query.StagedAdmission.storage
pub open spec fn storage_fits_spec(instant: bool, rows: usize, series: usize, limit: usize) -> bool {
    (!instant || rows == 0) && (instant || series == 0) && series <= limit
}

// lean-link: staged_admission = RTDB.Query.StagedAdmission.lifetime
pub open spec fn sample_fits_spec(expires: bool, accepted: bool, absolute: bool, relative: bool) -> bool {
    !accepted && (expires || (!absolute && !relative))
}

}

/// Count before coalescing a retraction and an addition at the same key.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == edits_fit_spec(added as nat, removed as nat, limit as nat),
))]
pub(super) fn edits_fit(added: usize, removed: usize, limit: usize) -> bool {
    added <= limit && removed <= limit - added
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (1 <= place <= most && 1 <= id <= most),
))]
pub(super) fn valid_address(place: usize, id: usize, most: usize) -> bool {
    place > 0 && id > 0 && place <= most && id <= most
}

/// Row counts after coalescing do not tell how many edits the constructor received.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == storage_fits_spec(instant, rows, series, limit),
))]
pub(super) fn storage_fits(instant: bool, rows: usize, series: usize, limit: usize) -> bool {
    if instant { rows == 0 && series <= limit } else { series == 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == sample_fits_spec(expires, accepted, absolute, relative),
))]
pub(super) fn sample_fits(expires: bool, accepted: bool, absolute: bool, relative: bool) -> bool {
    !(accepted || !expires && (absolute || relative))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn both_sides_count_even_past_the_machine_word() {
        assert!(edits_fit(512, 512, 1024));
        assert!(!edits_fit(512, 513, 1024));
        assert!(!edits_fit(usize::MAX, 1, usize::MAX));
        assert!(!edits_fit(1025, 0, 1024));
    }

    #[test]
    fn neither_address_part_may_be_empty_or_overlong() {
        assert!(valid_address(1, 4, 4));
        for n in [0, 5] {
            assert!(!valid_address(n, 1, 4));
            assert!(!valid_address(1, n, 4));
        }
    }

    #[test]
    fn storage_and_lifetime_are_independent() {
        assert!(storage_fits(true, 0, 5, 5));
        assert!(!storage_fits(true, 0, 6, 5));
        assert!(!storage_fits(true, 1, 0, 5));
        assert!(!storage_fits(false, 0, 1, 5));
        assert!(storage_fits(false, 1, 0, 5));
        assert!(sample_fits(false, false, false, false));
        assert!(!sample_fits(true, true, false, false));
        for (absolute, relative) in [(true, false), (false, true)] {
            assert!(!sample_fits(false, false, absolute, relative));
            assert!(sample_fits(true, false, absolute, relative));
        }
    }
}
