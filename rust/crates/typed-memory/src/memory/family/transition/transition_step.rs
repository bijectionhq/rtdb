//! Family decisions made while one caller owns the directory turn.
#![allow(unexpected_cfgs)]

use crate::memory::family_step::{SplitChild, split_child};
use rtdb_history::basis::RestoreLink;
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

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (link.cap.0 < position < link.marker.0),
))]
pub(super) fn undoes(link: RestoreLink, position: u64) -> bool {
    link.span().contains(position)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (found == Some(head))))]
// lean-link: family_member = RTDB.Read.FamilyIntake.holdsHead
pub(super) fn holds_head(found: Option<u64>, head: u64) -> bool {
    match found { Some(held) => held == head, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (id != 0)))]
// lean-link: family_member = RTDB.Read.FamilyIntake.namedReservation
pub(super) fn names_reservation(id: u128) -> bool { id > 0 }

/// The membership check in retire_member still owns absence and liveness.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (child == id && root != Some(id))))]
// lean-link: family_member = RTDB.Read.FamilyIntake.reservedChild
pub(super) fn reserved_child(id: u128, child: u128, root: Option<u128>) -> bool {
    child == id && match root { Some(found) => found != id, None => true }
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: family_member
pub(super) enum BornDiscard { WrongChild, NoReservation, End, KeepAttached }

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: family_member = RTDB.Read.FamilyIntake.bornDiscard
pub(super) open spec fn born_discard_spec(id: u128, child: u128, root: Option<u128>, attached: Option<bool>) -> BornDiscard {
    if child == id && root != Some(id) {
        match attached {
            None => BornDiscard::NoReservation,
            Some(won) => if won { BornDiscard::KeepAttached } else { BornDiscard::End },
        }
    } else {
        BornDiscard::WrongChild
    }
}
}

/// Only a fork has an Attach decision. Check its identity before consulting that decision.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == born_discard_spec(id, child, root, attached),
    out is End <==> child == id && root != Some(id) && attached == Some(false),
))]
pub(super) fn born_discard(id: u128, child: u128, root: Option<u128>, attached: Option<bool>) -> BornDiscard {
    if !reserved_child(id, child, root) { return BornDiscard::WrongChild; }
    match attached {
        Some(true) => BornDiscard::KeepAttached,
        Some(false) => BornDiscard::End,
        None => BornDiscard::NoReservation,
    }
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum UnbornSlot { Vacant, Spent, Occupied }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Vacant <==> fresh,
    out is Spent <==> !fresh && retired,
    out is Occupied <==> !fresh && !retired,
))]
pub(super) fn unborn_slot(fresh: bool, retired: bool) -> UnbornSlot {
    if fresh { UnbornSlot::Vacant }
    else if retired { UnbornSlot::Spent }
    else { UnbornSlot::Occupied }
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

#[allow(clippy::indexing_slicing, reason = "The loop guard bounds every byte of the database identifier.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> forall|i: int| 0 <= i < 16 ==> #[trigger] id@[i] == 0,
))]
fn names_nothing(id: &[u8; 16]) -> bool {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= 16,
            forall|i: int| 0 <= i < at ==> #[trigger] id@[i] == 0,
        decreases 16 - at,
    ))]
    while at < 16 {
        if id[at] != 0 { return false; }
        at += 1;
    }
    true
}

/// A successor has a name, differs from the closing member and occupies one interval only.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (first && !parent && !(forall|i: int| 0 <= i < 16 ==> #[trigger] id@[i] == 0)),
))]
pub(super) fn splits_into(id: &[u8; 16], parent: bool, first: bool) -> bool {
    !names_nothing(id) && !parent && first
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (direct && same_source)))]
fn born_at_source(direct: bool, same_source: bool) -> bool { direct && same_source }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is NotReserved <==> !reserved,
    out is WrongCut <==> reserved && (!direct || !same_source),
    out is WrongFilter <==> reserved && direct && same_source && !same_filter,
    out is Admit <==> reserved && direct && same_source && same_filter,
))]
pub(super) fn admits_child(reserved: bool, direct: bool, same_source: bool, same_filter: bool) -> SplitChild {
    split_child(reserved, born_at_source(direct, same_source), same_filter)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;
    use rtdb_value::coord::Version;

    #[test]
    fn discard_ends_only_the_reserved_child_and_cannot_undo_attach() {
        assert_eq!(born_discard(4, 5, Some(1), Some(true)), BornDiscard::WrongChild);
        assert_eq!(born_discard(4, 4, Some(4), Some(false)), BornDiscard::WrongChild);
        assert_eq!(born_discard(4, 4, Some(1), None), BornDiscard::NoReservation);
        assert_eq!(born_discard(4, 4, Some(1), Some(false)), BornDiscard::End);
        assert_eq!(born_discard(4, 4, Some(1), Some(true)), BornDiscard::KeepAttached);
    }

    #[test]
    fn discard_distinguishes_unused_spent_occupied_and_hidden_children() {
        assert!(!names_reservation(0));
        assert!(names_reservation(u128::MAX));
        assert_eq!(unborn_slot(true, false), UnbornSlot::Vacant);
        assert_eq!(unborn_slot(false, true), UnbornSlot::Spent);
        assert_eq!(unborn_slot(false, false), UnbornSlot::Occupied);
        assert!(!reserved_child(1, 2, Some(3)));
        assert!(!reserved_child(1, 1, Some(1)));
        assert!(reserved_child(1, 1, Some(3)));
        assert!(reserved_child(1, 1, None));
    }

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

    #[test]
    fn a_restore_preserves_both_endpoints() {
        let link = RestoreLink { cap: Version(2), marker: Version(4), cap_time: None, marker_commit: None };
        assert!(!undoes(link, 2));
        assert!(undoes(link, 3));
        assert!(!undoes(link, 4));
    }

    #[test]
    fn a_reserved_split_child_needs_one_name_and_an_exact_source() {
        let mut id = [0; 16];
        assert!(!splits_into(&id, false, true));
        id[15] = 1;
        assert!(splits_into(&id, false, true));
        assert!(!splits_into(&id, true, true));
        assert!(!splits_into(&id, false, false));
        assert!(matches!(admits_child(false, false, false, false), SplitChild::NotReserved));
        assert!(matches!(admits_child(true, false, true, false), SplitChild::WrongCut));
        assert!(matches!(admits_child(true, true, false, true), SplitChild::WrongCut));
        assert!(matches!(admits_child(true, true, true, false), SplitChild::WrongFilter));
        assert!(matches!(admits_child(true, true, true, true), SplitChild::Admit));
    }
}
