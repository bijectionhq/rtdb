//! Pure Verus-verified authority, sealed-interest, target-def compatibility, and table-read
//! decisions for `adapter-services/src/protocol/interests.rs`.
//!
//! `verification/verus/w11_awmhc_steps` mounts this file and `rust/crates/adapter-server` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Target kind mirrored for table-definition compatibility checks in `InterestIndex::unanswerable`.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TargetDefKind {
    Keyed,
    LatestRows,
    Other,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn sat_add_usize(a: usize, b: usize) -> usize {
    if a as int + b as int > usize::MAX as int { usize::MAX } else { (a as int + b as int) as usize }
}

} // verus!

/// Whether the interest count in a sealed change read is positive and within `max`.
#[cfg_attr(verus_keep_ghost, verus_spec(valid =>
    ensures
        valid == (count > 0usize && count <= max),
))]
pub fn sealed_interest_count_valid(count: usize, max: usize) -> bool {
    count > 0 && count <= max
}

/// Whether a decoded `SealedInterests` carries any indexed selections.
#[cfg_attr(verus_keep_ghost, verus_spec(has =>
    ensures
        has == (indexed_len > 0usize),
))]
pub fn sealed_has_indexed(indexed_len: usize) -> bool {
    indexed_len > 0
}

/// Whether renewing an authority handle is admitted: the handle must exist and keep the same reader scope.
#[cfg_attr(verus_keep_ghost, verus_spec(admitted =>
    ensures
        admitted == (has_entry && scopes_equal),
))]
pub fn authority_renew_scope_valid(has_entry: bool, scopes_equal: bool) -> bool {
    has_entry && scopes_equal
}

/// Whether an authority handle may be unregistered without dropping live interests.
#[cfg_attr(verus_keep_ghost, verus_spec(allowed =>
    ensures
        allowed == (!has_entry || interest_count == 0usize),
))]
pub fn authority_can_unregister(has_entry: bool, interest_count: usize) -> bool {
    !has_entry || interest_count == 0
}

/// Whether a new interest id is distinct from currently live interests.
#[cfg_attr(verus_keep_ghost, verus_spec(admitted =>
    ensures
        admitted == !already_present,
))]
pub fn interest_registration_admitted(already_present: bool) -> bool {
    !already_present
}

/// Combined place + place-family count passed to `Shape::of`.
#[cfg_attr(verus_keep_ghost, verus_spec(total =>
    ensures
        total == sat_add_usize(places_len, families_len),
        total >= places_len && total >= families_len,
))]
pub fn selection_shape_places_total(places_len: usize, families_len: usize) -> usize {
    places_len.saturating_add(families_len)
}

/// Whether a selection has explicit places and therefore enters the `ranged` set.
#[cfg_attr(verus_keep_ghost, verus_spec(ranged =>
    ensures
        ranged == (places_len > 0usize),
))]
pub fn selection_is_ranged(places_len: usize) -> bool {
    places_len > 0
}

/// Whether a target kind is structurally incompatible with the table definition (before projection check).
#[cfg_attr(verus_keep_ghost, verus_spec(rejected =>
    ensures
        rejected == match target_kind {
            TargetDefKind::Keyed => is_instant_series,
            TargetDefKind::LatestRows => is_valid_time,
            TargetDefKind::Other => false,
        },
))]
pub fn unanswerable_target_rejects_def(
    target_kind: TargetDefKind,
    is_instant_series: bool,
    is_valid_time: bool,
) -> bool {
    match target_kind {
        TargetDefKind::Keyed => is_instant_series,
        TargetDefKind::LatestRows => is_valid_time,
        TargetDefKind::Other => false,
    }
}

/// Whether `table_read` restricts scans to explicit place ranges instead of reading the whole table.
#[cfg_attr(verus_keep_ghost, verus_spec(places_only =>
    ensures
        places_only == (has_table && only_places),
))]
pub fn table_read_uses_places(has_table: bool, only_places: bool) -> bool {
    has_table && only_places
}

/// Whether the per-place interest count stays within `max_filters` for row-id filter pushdown.
#[cfg_attr(verus_keep_ghost, verus_spec(within =>
    ensures
        within == (count <= max_filters),
))]
pub fn id_filters_within_limit(count: usize, max_filters: usize) -> bool {
    count <= max_filters
}

/// Whether dropping an interest emptied a table's reader-scope bucket so it should be removed.
#[cfg_attr(verus_keep_ghost, verus_spec(remove =>
    ensures
        remove == (remaining_len == 0usize),
))]
pub fn table_scope_remove_empty(remaining_len: usize) -> bool {
    remaining_len == 0
}

/// Whether an authority entry has lapsed (`micros_until == 0`).
#[cfg_attr(verus_keep_ghost, verus_spec(lapsed =>
    ensures
        lapsed == (micros_until == 0u64),
))]
pub fn authority_lapsed_at(micros_until: u64) -> bool {
    micros_until == 0
}

/// The exact family is already covered by concerned.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> bytes < place && prefix,
))]
pub(super) fn proper_family(bytes: usize, place: usize, prefix: bool) -> bool {
    prefix && bytes < place
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> count < bytes,
))]
pub(crate) fn scan_families(count: usize, bytes: usize) -> bool {
    count < bytes
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if equal { entry } else { None },
))]
pub(crate) fn renewed_entry<T>(entry: Option<T>, equal: bool) -> Option<T> {
    if authority_renew_scope_valid(entry.is_some(), equal) { entry } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match (selection, shape) { (Some(rows), Some(index)) => out == Some((rows, index)), _ => out is None },
))]
pub(crate) fn withdraw_posting<T, S>(selection: Option<T>, shape: Option<S>) -> Option<(T, S)> {
    match (selection, shape) { (Some(rows), Some(index)) => Some((rows, index)), _ => None }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn scope_changes_cannot_renew_and_partial_postings_cannot_withdraw() {
    assert_eq!(renewed_entry(Some(7), false), None);
    assert_eq!(renewed_entry(Some(7), true), Some(7));
    assert_eq!(withdraw_posting(Some(7), Some(8)), Some((7, 8)));
    assert_eq!(withdraw_posting(Some(7), None::<u8>), None);
    assert!(scan_families(3, 4));
    assert!(!scan_families(4, 4));
}
