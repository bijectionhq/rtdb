//! Pure Verus-verified planning and eligibility decisions for `erasure/src/passes/erasure/plan.rs`:
//! erase-mark ordering, unseen-table selection, attachment search gating, unposted/hidden artefact
//! filtering, subtree membership, condemned-member eligibility, and receipt dependency prefixes.
//!
//! `verification/verus/w9_we_steps` mounts this file and `rust/crates/erasure` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a receipt or row at `recorded_version` was decided strictly before the erase boundary `below`.
#[cfg_attr(verus_keep_ghost, verus_spec(before =>
    ensures
        before == (recorded_version < below),
))]
pub fn precedes_erase(recorded_version: u64, below: u64) -> bool {
    recorded_version < below
}

/// The withheld entry also closes the erase's own answer, even at the last version of a line.
#[cfg_attr(verus_keep_ghost, verus_spec(held =>
    ensures held == (recorded_version < below || recorded_version == below),
))]
pub fn withheld_receipt(recorded_version: u64, below: u64) -> bool {
    recorded_version <= below
}

/// A shared prefix names a dependency as soon as it contains either source of its digest.
#[cfg_attr(verus_keep_ghost, verus_spec(first =>
    ensures
        first == prior || first == source,
        first <= prior,
        first <= source,
))]
pub fn first_dependency_source(prior: u64, source: u64) -> u64 {
    if source < prior { source } else { prior }
}

/// Whether a table may have unseen versions hidden behind fork caps or a dead-below floor.
#[cfg_attr(verus_keep_ghost, verus_spec(needed =>
    ensures
        needed == (has_fork_caps || dead_below > 0),
))]
pub fn table_may_have_unseen(has_fork_caps: bool, dead_below: u64) -> bool {
    has_fork_caps || dead_below > 0
}

/// Whether a table is eligible for unposted-table attachment scanning (not yet found and untyped-writable).
#[cfg_attr(verus_keep_ghost, verus_spec(eligible =>
    ensures
        eligible == (!already_found && untyped_writable),
))]
pub fn unposted_table_eligible(already_found: bool, untyped_writable: bool) -> bool {
    !already_found && untyped_writable
}

/// Whether a stored derived artefact is hidden (planned before this erase and not in the visible followed set).
#[cfg_attr(verus_keep_ghost, verus_spec(hidden =>
    ensures
        hidden == (planned_before && !is_visible),
))]
pub fn hidden_artefact_included(planned_before: bool, is_visible: bool) -> bool {
    planned_before && !is_visible
}

/// Whether a table's files are searched by attachment for closed units rather than ledger subjects alone.
#[cfg_attr(verus_keep_ghost, verus_spec(searched =>
    ensures
        searched == (is_receipts || untyped_writable),
))]
pub fn searched_by_attachment_kind(
    is_receipts: bool,
    untyped_writable: bool,
) -> bool {
    is_receipts || untyped_writable
}

/// Whether `SegmentPages::held_versions` must scan a file view (either unnamed search or attachment search).
#[cfg_attr(verus_keep_ghost, verus_spec(needed =>
    ensures
        needed == (has_unnamed || attached),
))]
pub fn held_versions_lookup_needed(has_unnamed: bool, attached: bool) -> bool {
    has_unnamed || attached
}

/// Whether `SegmentPages::view_versions` must inspect files (closed units exist and at least one file has sections).
#[cfg_attr(verus_keep_ghost, verus_spec(needed =>
    ensures
        needed == (closed_units_len > 0 && has_sections),
))]
pub fn view_versions_needed(closed_units_len: usize, has_sections: bool) -> bool {
    closed_units_len > 0 && has_sections
}

/// Whether a member is eligible to be checked for reading files condemned by `issuer`.
#[cfg_attr(verus_keep_ghost, verus_spec(eligible =>
    ensures
        eligible == (!same_as_issuer && in_chain && !disposed),
))]
pub fn condemned_member_eligible(
    same_as_issuer: bool,
    in_chain: bool,
    disposed: bool,
) -> bool {
    !same_as_issuer && in_chain && !disposed
}

/// Whether a file in a descendant's catalog can be an inherited file condemned by an ancestor erase.
#[cfg_attr(verus_keep_ghost, verus_spec(eligible =>
    ensures
        eligible == (inherited_root || admitted_version == 0),
))]
pub fn condemned_file_eligible(inherited_root: bool, admitted_version: u64) -> bool {
    inherited_root || admitted_version == 0
}

/// Whether a receipt dependency entry starting at `first_source` falls inside a line's `shared_through` prefix.
#[cfg_attr(verus_keep_ghost, verus_spec(included =>
    ensures
        included == (first_source <= shared_through),
))]
pub fn receipt_dependency_in_prefix(first_source: u64, shared_through: u64) -> bool {
    first_source <= shared_through
}

/// Whether `member` belongs to the erase's subtree (either directly in `family` or descending from one).
#[cfg_attr(verus_keep_ghost, verus_spec(member_in =>
    ensures
        member_in == (direct_member || ancestor_in_family),
))]
pub fn member_in_subtree(direct_member: bool, ancestor_in_family: bool) -> bool {
    direct_member || ancestor_in_family
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (recorded <= cut),
))]
pub fn reflection_in_path(recorded: u64, cut: u64) -> bool {
    recorded <= cut
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (restored || shown_from > 0),
))]
pub fn search_hidden_versions(restored: bool, shown_from: u64) -> bool {
    restored || shown_from != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (position < end),
))]
pub fn cap_hides_suffix(position: u64, end: u64) -> bool {
    position < end
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out >= known, out >= below, out == known || out == below,
))]
pub fn widest_search(known: u64, below: u64) -> u64 {
    if known > below { known } else { below }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if attached { None } else { unnamed }),
))]
pub fn unnamed_limit(unnamed: Option<u64>, attached: bool) -> Option<u64> {
    if attached { None } else { unnamed }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn restore_and_reflection_boundaries() {
    assert!(reflection_in_path(5, 5));
    assert!(!cap_hides_suffix(5, 5));
    assert!(search_hidden_versions(true, 0));
    assert!(!search_hidden_versions(false, 0));
    assert_eq!(widest_search(5, 3), 5);
    assert_eq!(unnamed_limit(Some(5), true), None);
    assert_eq!(unnamed_limit(Some(5), false), Some(5));
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (issuer && missing),
))]
pub fn check_disposal(issuer: bool, missing: bool) -> bool {
    issuer && missing
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (publication >= pin),
))]
pub fn publication_wins(pin: u64, publication: u64) -> bool {
    pin <= publication
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (children || !edges_empty),
))]
pub fn known_readers(children: bool, edges_empty: bool) -> bool {
    children || !edges_empty
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn protected_publication_and_disposal() {
    assert!(publication_wins(9, 9));
    assert!(!publication_wins(10, 9));
    assert!(!check_disposal(false, true));
    assert!(check_disposal(true, true));
    assert!(known_readers(false, false));
    assert!(!known_readers(false, true));
}
