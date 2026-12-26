//! Admission of a family image, its live roster and direct birth leases.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: family_member = RTDB.Read.FamilyIntake.retainsCut
pub open spec fn covers(floor: u64, head: u64, cut: u64) -> bool { floor <= cut && cut <= head }

// lean-link: family_member = RTDB.Read.FamilyIntake.inheritedBirth
pub open spec fn linked(cut: u64, birth: u64, inherited: bool) -> bool { birth == cut && inherited }

pub open spec fn body_size(total: usize, tags: usize) -> Option<usize> {
    if tags <= total { Some((total - tags) as usize) } else { None }
}

// lean-link: family_member = RTDB.Read.FamilyIntake.birthPosition
pub open spec fn birth(parent: Option<u64>) -> u64 {
    match parent { Some(cap) => cap, None => 0 }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (active && live_parent),
))]
// lean-link: family_member = RTDB.Read.FamilyIntake.needsLease
pub(crate) fn needs_lease(active: bool, live_parent: bool) -> bool {
    active && live_parent
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> covers(floor, head, cut),
))]
pub(crate) fn cut_retained(floor: u64, head: u64, cut: u64) -> bool {
    floor <= cut && cut <= head
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> linked(cut, born, inherited),
))]
pub(crate) fn birth_matches(cut: u64, born: u64, inherited: bool) -> bool {
    cut == born && inherited
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (count > 0 && same_ids),
))]
// lean-link: family_member = RTDB.Read.FamilyIntake.fullRoster
pub(crate) fn full_roster(count: usize, same_ids: bool) -> bool {
    count != 0 && same_ids
}

/// The member map is keyed by identity. Equal key sets alone can hide a duplicate input.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (supplied == distinct && same_ids)))]
// lean-link: family_member = RTDB.Read.FamilyIntake.journalRoster
pub(crate) fn journal_roster(supplied: usize, distinct: usize, same_ids: bool) -> bool {
    same_ids && distinct == supplied
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (given == expected)))]
// lean-link: family_member = RTDB.Read.FamilyIntake.recordNamed
pub(crate) fn record_named(given: u128, expected: u128) -> bool {
    expected == given
}

/// Inline images have only a byte tail. A journal must also spend every detached record.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (bytes == 0 && records == 0)))]
// lean-link: family_member = RTDB.Read.FamilyIntake.imageConsumed
pub(crate) fn image_consumed(bytes: usize, records: usize) -> bool {
    records == 0 && bytes == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (shared_ledger && shared_key),
))]
pub(crate) fn same_lineage(shared_ledger: bool, shared_key: bool) -> bool {
    shared_ledger && shared_key
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == body_size(total, tags),
))]
pub(crate) fn body_length(total: usize, tags: usize) -> Option<usize> {
    if tags <= total { Some(total - tags) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (version == expected),
))]
pub(crate) fn format_matches(version: u16, expected: u16) -> bool {
    version == expected
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (has_parent != root),
))]
pub(crate) fn parent_shape(has_parent: bool, root: bool) -> bool {
    has_parent != root
}

/// Retired ancestors remain in the lineage but must be looked up in the retired directory.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == ((if active { live_root } else { retired_root }) && has_parent != root),
))]
pub(crate) fn image_origin(active: bool, live_root: bool, retired_root: bool, has_parent: bool, root: bool) -> bool {
    let registered = if active { live_root } else { retired_root };
    registered && parent_shape(has_parent, root)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == birth(parent),
))]
pub(crate) fn birth_position(parent: Option<u64>) -> u64 {
    match parent { None => 0, Some(cut) => cut }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (same_ancestors && attached && born == birth(parent)),
))]
pub(crate) fn member_history(parent: Option<u64>, born: u64, same_ancestors: bool, attached: bool) -> bool {
    attached && same_ancestors && birth_position(parent) == born
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (recorded == Some(head) && (oldest matches Some(pos) && pos >= floor)),
))]
pub(crate) fn head_matches(recorded: Option<u64>, head: u64, oldest: Option<u64>, floor: u64) -> bool {
    match (recorded, oldest) {
        (Some(current), Some(first)) => current == head && first >= floor,
        (None, _) | (Some(_), None) => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !(missing_live || missing_retired),
))]
pub(crate) fn roster_complete(missing_live: bool, missing_retired: bool) -> bool {
    !missing_live && !missing_retired
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn a_reopened_member_must_recover_its_own_lineage_and_birth() {
    assert!(full_roster(1, true));
    assert!(!full_roster(1, false));
    assert!(!full_roster(0, true));
    assert!(image_origin(true, true, false, false, true));
    assert!(image_origin(false, false, true, true, false));
    assert!(!image_origin(true, false, true, true, false));
    assert!(!image_origin(false, true, false, true, false));
    assert!(!image_origin(false, false, true, true, true));
    assert!(member_history(None, 0, true, true));
    assert!(!member_history(None, 1, true, true));
    assert!(member_history(Some(7), 7, true, true));
    assert!(!member_history(Some(7), 7, false, true));
    assert!(!member_history(Some(7), 7, true, false));
    assert!(!member_history(Some(7), 8, true, true));
    assert!(cut_retained(7, 7, 7));
    assert!(!cut_retained(7, 9, 6));
    assert!(!birth_matches(7, 7, false));
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn each_directory_input_is_named_once_and_consumed_completely() {
    assert!(journal_roster(2, 2, true));
    assert!(!journal_roster(3, 2, true));
    assert!(!journal_roster(2, 2, false));
    assert!(record_named(u128::MAX, u128::MAX));
    assert!(!record_named(1, 1 + (1 << 120)));
    assert!(image_consumed(0, 0));
    assert!(!image_consumed(0, 1));
    assert!(!image_consumed(1, 0));
}
