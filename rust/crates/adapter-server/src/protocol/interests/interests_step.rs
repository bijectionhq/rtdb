//! Pure Verus-verified authority, sealed-interest, target-def compatibility, and table-read
//! decisions for `adapter-server/src/protocol/interests.rs`.
//!
//! `verification/verus/w11_awmhc_steps` mounts this file and `rust/crates/adapter-server` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Target kind mirrored for table-definition compatibility checks in `InterestIndex::unanswerable`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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

/// The shortest time that an authority has to last for the handoff of a page that other authorities share. A frame can wait
/// that long for the witness round of its database and for a reader that is slow to take it.
pub(super) const HANDOFF_MICROS: u64 = 5_000_000;

/// Whether an authority with `left` until it lapses lasts for the handoff of a page. One without an end does.
#[cfg_attr(verus_keep_ghost, verus_spec(lasts =>
    ensures
        lasts == (left matches Some(left) ==> left >= HANDOFF_MICROS),
))]
pub(super) fn lasts_a_handoff(left: Option<u64>) -> bool {
    match left {
        Some(left) => left >= HANDOFF_MICROS,
        None => true,
    }
}

/// Whether an authority ends before the page, so that its window does not end the feed of the others. `shared`: another
/// authority of the page lasts for the handoff.
#[cfg_attr(verus_keep_ghost, verus_spec(ends =>
    ensures
        ends == (shared && (left matches Some(left) && left < HANDOFF_MICROS)),
))]
pub(super) fn cuts_short(shared: bool, left: Option<u64>) -> bool {
    shared && !lasts_a_handoff(left)
}

/// Whether `authorities_released` returns `Ok(joint)` rather than `Err(lapsed)`.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (lapsed_len == 0usize),
))]
pub fn authority_release_succeeded(lapsed_len: usize) -> bool {
    lapsed_len == 0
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

/// Whether a keyed interest watches control events (only when carrying a binding).
#[cfg_attr(verus_keep_ghost, verus_spec(watches =>
    ensures
        watches == has_binding,
))]
pub fn keyed_interest_watches_control(has_binding: bool) -> bool {
    has_binding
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
