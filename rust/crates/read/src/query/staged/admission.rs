//! Admission of staged edits before they can replace any committed row or sample.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
// lean-link: staged_admission
pub(super) enum EditIssue {
    Address,
    Payload,
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: staged_admission = RTDB.Query.StagedAdmission.mayFollow
pub open spec fn accepts_edit_spec(prior: Option<bool>, adding: bool) -> bool {
    prior == None || (prior == Some(false) && adding)
}

// lean-link: staged_admission = RTDB.Query.StagedAdmission.editBudget
pub open spec fn edits_fit_spec(added: nat, removed: nat, limit: nat) -> bool {
    added + removed <= limit
}

pub open spec fn byte_count(value: Option<usize>) -> Option<nat> {
    match value { Some(n) => Some(n as nat), None => None }
}

// lean-link: staged_admission = RTDB.Query.StagedAdmission.nextBytes
pub open spec fn charge_bytes_spec(prior: Option<nat>, more: nat, cap: nat) -> Option<nat> {
    match prior {
        None => None,
        Some(used) => if used + more <= cap { Some(used + more) } else { None },
    }
}

// lean-link: staged_admission = RTDB.Query.StagedAdmission.storage
pub open spec fn storage_fits_spec(instant: bool, rows: usize, series: usize, limit: usize) -> bool {
    (!instant || rows == 0) && (instant || series == 0) && series <= limit
}

// lean-link: staged_admission = RTDB.Query.StagedAdmission.lifetime
pub open spec fn sample_fits_spec(expires: bool, accepted: bool, absolute: bool, relative: bool) -> bool {
    !accepted && (expires || (!absolute && !relative))
}

// lean-link: staged_admission = RTDB.Query.StagedAdmission.editIssue
pub(super) open spec fn edit_issue_spec(address: bool, selected: bool, payload: Option<bool>) -> Option<EditIssue> {
    if !address || !selected { Some(EditIssue::Address) }
    else if payload == Some(false) { Some(EditIssue::Payload) }
    else { None }
}
}

/// Retractions have no payload. An invalid or foreign address takes
/// precedence over a malformed replacement or an invalid sample lifetime.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == edit_issue_spec(address, selected, payload),
))]
pub(super) fn edit_issue(address: bool, selected: bool, payload: Option<bool>) -> Option<EditIssue> {
    if !(address && selected) { return Some(EditIssue::Address); }
    match payload {
        Some(false) => Some(EditIssue::Payload),
        None | Some(true) => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (same_place && same_id && valid_span),
))]
pub(super) fn replacement_fits(same_place: bool, same_id: bool, valid_span: bool) -> bool {
    valid_span && same_id && same_place
}

/// A key may occur twice only as a retraction followed by its replacement.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == accepts_edit_spec(prior, adding),
))]
pub(super) fn accepts_edit(prior: Option<bool>, adding: bool) -> bool {
    match prior {
        None => true,
        Some(was_addition) => !was_addition && adding,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (rows + series == 0),
))]
pub(super) fn empty(rows: usize, series: usize) -> bool {
    rows == 0 && series == 0
}

/// Count before coalescing a retraction and an addition at the same key.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == edits_fit_spec(added as nat, removed as nat, limit as nat),
))]
pub(super) fn edits_fit(added: usize, removed: usize, limit: usize) -> bool {
    added <= limit && removed <= limit - added
}

/// Keep exhaustion through the rest of the edit, including zero-length fields.
/// The caller checks the edit's shape before reporting the byte refusal.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures byte_count(out) == charge_bytes_spec(byte_count(prior), more as nat, cap as nat),
))]
pub(super) fn charge_bytes(prior: Option<usize>, more: usize, cap: usize) -> Option<usize> {
    let Some(used) = prior else { return None };
    if used <= cap && more <= cap - used { Some(used + more) } else { None }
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
    fn a_bad_address_precedes_a_bad_payload_and_retractions_have_none() {
        for payload in [None, Some(false), Some(true)] {
            assert_eq!(edit_issue(false, true, payload), Some(EditIssue::Address));
            assert_eq!(edit_issue(true, false, payload), Some(EditIssue::Address));
        }
        assert_eq!(edit_issue(true, true, None), None);
        assert_eq!(edit_issue(true, true, Some(false)), Some(EditIssue::Payload));
        assert_eq!(edit_issue(true, true, Some(true)), None);
        assert!(replacement_fits(true, true, true));
        assert!(!replacement_fits(false, true, true));
        assert!(!replacement_fits(true, false, true));
        assert!(!replacement_fits(true, true, false));
    }

    #[test]
    fn a_retracted_key_admits_one_replacement_and_no_second_retraction() {
        for adding in [false, true] {
            assert!(accepts_edit(None, adding));
            assert!(!accepts_edit(Some(true), adding));
            assert_eq!(accepts_edit(Some(false), adding), adding);
        }
        assert!(empty(0, 0));
        assert!(!empty(0, 1));
        assert!(!empty(usize::MAX, 1));
    }

    #[test]
    fn both_sides_count_even_past_the_machine_word() {
        assert!(edits_fit(512, 512, 1024));
        assert!(!edits_fit(512, 513, 1024));
        assert!(!edits_fit(usize::MAX, 1, usize::MAX));
        assert!(!edits_fit(1025, 0, 1024));
    }

    #[test]
    fn charging_fields_keeps_exhaustion_and_accepts_an_exact_fit() {
        let charge = |prior, more| charge_bytes(prior, more, 12);
        assert_eq!([2, 4, 6, 0].into_iter().fold(Some(0), charge), Some(12));
        assert_eq!([2, 4, 7, 0].into_iter().fold(Some(0), charge), None);
        assert_eq!(charge_bytes(Some(usize::MAX), 1, usize::MAX), None);
        assert_eq!(charge_bytes(Some(usize::MAX), 0, usize::MAX), Some(usize::MAX));
        assert_eq!(charge_bytes(Some(13), 0, 12), None);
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

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (valid && same_table),
))]
pub(super) fn series_address(valid: bool, same_table: bool) -> bool {
    valid && same_table
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    byte_count(out) == charge_bytes_spec(
        charge_bytes_spec(byte_count(prior), place as nat, cap as nat), id as nat, cap as nat,
    ),
))]
pub(super) fn charge_key(prior: Option<usize>, place: usize, id: usize, cap: usize) -> Option<usize> {
    charge_bytes(charge_bytes(prior, place, cap), id, cap)
}
