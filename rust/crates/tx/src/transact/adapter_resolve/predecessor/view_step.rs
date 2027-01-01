//! Pure Verus-verified guard-row, witness, cache, and series-label decisions
//! for `tx/src/transact/adapter_resolve/predecessor.rs`.
//!
//! `verification/verus/w10_wte_steps` mounts this file and `rust/crates/tx` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a row key still requires reading (absent from `rows` or missing cells in `lacks`).
#[cfg_attr(verus_keep_ghost, verus_spec(unread =>
    ensures
        unread == (!in_rows || in_lacks),
))]
pub fn row_needs_read(in_rows: bool, in_lacks: bool) -> bool {
    !in_rows || in_lacks
}

/// Computes the predecessor's effective `through` version (`max(head_through, override_through)`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        match override_through {
            Some(t) => out >= head_through && out >= t && (out == head_through || out == t),
            None => out == head_through,
        },
))]
pub fn predecessor_through_max(head_through: u64, override_through: Option<u64>) -> u64 {
    match override_through {
        Some(t) => if t > head_through { t } else { head_through },
        None => head_through,
    }
}

/// Whether `ViewPredecessor` sees an open ancestor (non-empty ancestors and not closed).
#[cfg_attr(verus_keep_ghost, verus_spec(open =>
    ensures
        open == (!ancestors_empty && !closed_ancestors),
))]
pub fn open_ancestor_flag(ancestors_empty: bool, closed_ancestors: bool) -> bool {
    !ancestors_empty && !closed_ancestors
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Debug, PartialEq, Eq)]
pub enum ChangeRead<T> {
    Reuse,
    Places,
    Predicate(Option<T>),
}

/// A staged prefix belongs only to its predicate.
/// Without one, reuse an exact place hit before deciding where to store a fresh read.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires call_requires(cached, ()), call_requires(share, ()),
    ensures
        prefix is Some ==> out == ChangeRead::<T>::Predicate(prefix),
        prefix is None ==> match out {
            ChangeRead::Reuse => call_ensures(cached, (), true),
            ChangeRead::Places => !expires && call_ensures(cached, (), false) && call_ensures(share, (), true),
            ChangeRead::Predicate(held) => held is None && call_ensures(cached, (), false)
                && (expires || call_ensures(share, (), false)),
        },
))]
pub fn change_read_step<T, C: FnOnce() -> bool, S: FnOnce() -> bool>(
    prefix: Option<T>, expires: bool, cached: C, share: S,
) -> ChangeRead<T> {
    if prefix.is_some() { return ChangeRead::Predicate(prefix); }
    if cached() { return ChangeRead::Reuse; }
    if !expires && share() { ChangeRead::Places } else { ChangeRead::Predicate(None) }
}

/// Both the explicit places and the prefixes of a cached change set must match.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires same_places ==> call_requires(same_prefixes, ()),
    ensures out ==> same_places, same_places ==> call_ensures(same_prefixes, (), out),
))]
pub fn place_match_step<F: FnOnce() -> bool>(same_places: bool, same_prefixes: F) -> bool {
    same_places && same_prefixes()
}

/// Only a successful report of no erased rows permits sharing.
/// A mask left in the ledger is unresolved evidence.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires call_requires(named, ()),
    ensures
        out ==> !masked,
        !masked ==> exists|rows: Result<Option<T>, E>| #[trigger] call_ensures(named, (), rows)
            && out == (rows == Ok::<Option<T>, E>(None)),
))]
pub fn share_changes_step<T, E, F: FnOnce() -> Result<Option<T>, E>>(masked: bool, named: F) -> bool {
    if masked { return false; }
    let rows = named();
    #[cfg(verus_keep_ghost)]
    proof! { assert(call_ensures(named, (), rows)); }
    matches!(rows, Ok(None))
}

/// Whether an `Unchanged` guard's `since` version lies at or below the predecessor head `through`.
#[cfg_attr(verus_keep_ghost, verus_spec(avail =>
    ensures
        avail == (since <= through),
))]
pub fn unchanged_guard_available(since: u64, through: u64) -> bool {
    since <= through
}

/// Whether a row version matches the expiry-fold condition (valid at commit time and no longer live).
#[cfg_attr(verus_keep_ghost, verus_spec(expired =>
    ensures
        expired == (valid_contains && !live_at_time),
))]
pub fn expiry_fold_row_matches(valid_contains: bool, live_at_time: bool) -> bool {
    valid_contains && !live_at_time
}

/// Whether `definitions_arc` may share the snapshot-memoized definitions map.
#[cfg_attr(verus_keep_ghost, verus_spec(eligible =>
    ensures
        eligible == (cut_matches_head && reads_match_head),
))]
pub fn definitions_cache_eligible(cut_matches_head: bool, reads_match_head: bool) -> bool {
    cut_matches_head && reads_match_head
}

/// Whether a memoized definitions entry hits for `current_gen`.
#[cfg_attr(verus_keep_ghost, verus_spec(hit =>
    ensures
        hit == (has_cached && cached_gen == current_gen),
))]
pub fn definitions_cache_hit(has_cached: bool, cached_gen: u64, current_gen: u64) -> bool {
    has_cached && cached_gen == current_gen
}

/// Whether an instant-series sample is visible at the cut and rejected by the caller's label predicate.
#[cfg_attr(verus_keep_ghost, verus_spec(blocked =>
    ensures
        blocked == (!hidden && !admitted),
))]
pub fn series_sample_visible_and_blocked(hidden: bool, admitted: bool) -> bool {
    !hidden && !admitted
}

/// Whether a staged unique-index condition requires loading coverage projections.
#[cfg_attr(verus_keep_ghost, verus_spec(eligible =>
    ensures
        eligible == (!already_defined && is_ordered),
))]
pub fn staged_unique_index_eligible(already_defined: bool, is_ordered: bool) -> bool {
    !already_defined && is_ordered
}

/// Whether a definition-table history event is visible at the requested cut.
#[cfg_attr(verus_keep_ghost, verus_spec(visible =>
    ensures
        visible == (same_cut || !is_after),
))]
pub fn definition_event_visible(same_cut: bool, is_after: bool) -> bool {
    same_cut || !is_after
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match staged { Some(through) => through, None => since },
))]
pub(crate) fn guard_suffix(since: u64, staged: Option<u64>) -> u64 {
    match staged { Some(through) => through, None => since }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> latest <= since,
))]
pub(crate) fn registry_covers(since: u64, latest: u64) -> bool {
    since >= latest
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_database && at >= latest && time >= newest),
))]
pub(crate) fn cache_at(same_database: bool, at: u64, latest: u64, time: i64, newest: i64) -> bool {
    same_database && at >= latest && time >= newest
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (assigned && !invalid),
))]
pub(crate) fn propagate_witness(assigned: bool, invalid: bool) -> bool {
    assigned && !invalid
}

#[cfg(test)]
mod coverage_tests {
    use super::*;

    #[test]
    fn registry_requires_the_same_database_and_both_bounds() {
        assert!(cache_at(true, 5, 5, -2, -2));
        assert!(!cache_at(true, 5, 5, -3, -2));
        assert!(!cache_at(true, 4, 5, -2, -2));
        assert!(!cache_at(false, 5, 5, -2, -2));
        assert!(registry_covers(5, 5));
        assert!(!registry_covers(4, 5));
    }

    #[test]
    fn staged_guards_and_unopened_witnesses_keep_their_read_boundaries() {
        assert_eq!(guard_suffix(3, None), 3);
        assert_eq!(guard_suffix(3, Some(7)), 7);
        assert!(propagate_witness(true, false));
        assert!(!propagate_witness(false, false));
        assert!(!propagate_witness(true, true));
    }
}
