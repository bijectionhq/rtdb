//! Family decisions made while one caller owns the directory turn.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (marker <= cut)))]
// lean-link: restore_order = RTDB.System.OrderedRestore.markedBy
pub(super) fn marked_by(marker: u64, cut: u64) -> bool {
    marker <= cut
}

/// A retained entry without a time differs from an absent entry.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (stored == Some(selected))))]
// lean-link: restore_order = RTDB.System.OrderedRestore.sameReading
pub(super) fn same_reading(stored: Option<Option<i64>>, selected: Option<i64>) -> bool {
    match (stored, selected) {
        (Some(Some(found)), Some(at)) => found == at,
        (Some(None), None) => true,
        (None, _) | (Some(None), Some(_)) | (Some(Some(_)), None) => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (found == Some(head))))]
// lean-link: family_member = RTDB.Read.FamilyIntake.holdsHead
pub(super) fn holds_head(found: Option<u64>, head: u64) -> bool {
    match found { Some(held) => held == head, None => false }
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Control { Reject, Observe, Trim }

/// A lost reply still publishes a changed head. A stationary control only trims the floor.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Reject <==> !same_member,
    out is Observe <==> same_member && before != after,
    out is Trim <==> same_member && before == after,
))]
pub(super) fn after_control(same_member: bool, before: u64, after: u64) -> Control {
    if !same_member { Control::Reject }
    else if before == after { Control::Trim }
    else { Control::Observe }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (rewind || keep)))]
// lean-link: family_member = RTDB.Read.FamilyIntake.takesTurn
pub(super) fn takes_turn(rewind: bool, keep: bool) -> bool { rewind || keep }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (if rewind { Some(cut) } else { None })))]
pub(super) fn restore_marker<T>(rewind: bool, cut: T) -> Option<T> {
    if rewind { Some(cut) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match named { Some(value) => value, None => fallback },
))]
pub(super) fn named_or<T>(named: Option<T>, fallback: T) -> T {
    match named { Some(value) => value, None => fallback }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (same_member && same_ledger)))]
pub(super) fn owes_here(same_member: bool, same_ledger: bool) -> bool {
    same_member && same_ledger
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_cut_includes_its_own_marker_and_needs_a_retained_reading() {
        assert!(marked_by(u64::MAX, u64::MAX));
        assert!(!marked_by(1, 0));
        assert!(!same_reading(None, None));
        assert!(same_reading(Some(None), None));
        assert!(!same_reading(Some(None), Some(i64::MIN)));
        assert!(!same_reading(Some(Some(i64::MIN)), None));
        assert!(same_reading(Some(Some(i64::MAX)), Some(i64::MAX)));
        assert!(!same_reading(Some(Some(2)), Some(1)));
    }

    #[test]
    fn a_copy_of_the_current_head_uses_a_turn_without_issuing_a_marker() {
        assert!(takes_turn(false, true));
        assert_eq!(restore_marker(false, 7), None);
        assert!(takes_turn(true, false));
        assert_eq!(restore_marker(true, 7), Some(7));
        assert!(!takes_turn(false, false));
        assert_eq!(after_control(false, 2, 3), Control::Reject);
        assert_eq!(after_control(true, 2, 3), Control::Observe);
        assert_eq!(after_control(true, 2, 2), Control::Trim);
        assert!(!owes_here(true, false));
        assert!(!holds_head(None, 0));
    }

}
