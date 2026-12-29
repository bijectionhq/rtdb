//! A physical rewrite keeps a revision only for the same block with the same retractions.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn revision_agrees<F: FnOnce() -> bool>(same_block: bool, masks: F, reuse: bool) -> bool {
    if same_block { call_ensures(masks, (), reuse) } else { !reuse }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires same_block ==> call_requires(masks, ()),
    ensures revision_agrees(same_block, masks, out),
))]
pub(super) fn reusable<F: FnOnce() -> bool>(same_block: bool, masks: F) -> bool {
    same_block && masks()
}

/// Only the persisted sizes and slot images participate in extent equality.
/// The writer's projection provenance is absent from a cold image.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires left == right ==> call_requires(slots, ()),
    ensures if left == right { call_ensures(slots, (), out) } else { !out },
))]
pub(super) fn same_extent<F: FnOnce() -> bool>(left: (u64, u64, usize), right: (u64, u64, usize), slots: F) -> bool {
    left.0 == right.0 && left.1 == right.1 && left.2 == right.2 && slots()
}

/// The same bytes can mean raw values at one cut and references at another.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> previous == Some((true, through)),
))]
pub(super) fn same_projection(previous: Option<(bool, u64)>, through: u64) -> bool {
    match previous {
        Some((same_block, cut)) => same_block && cut == through,
        None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> hidden <= left,
        out matches Some(n) ==> n + hidden == left,
))]
pub(super) fn remaining_slots(left: u64, hidden: u64) -> Option<u64> {
    left.checked_sub(hidden)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires first <= last ==> call_requires(probe, ()),
    ensures if first <= last { call_ensures(probe, (), out) } else { !out },
))]
pub(super) fn span_matches<F: FnOnce() -> bool>(first: i64, last: i64, probe: F) -> bool {
    first <= last && probe()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out >= since, out >= change, out == since || out == change,
))]
pub(super) fn evidence_since(since: u64, change: u64) -> u64 {
    if change > since { change } else { since }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> extents == blocks,
))]
pub(super) fn complete_extents(extents: usize, blocks: usize) -> bool {
    extents == blocks
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> created > floor,
))]
pub(super) fn settled_prefix(created: u64, floor: u64) -> bool {
    created <= floor
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures prior < u64::MAX ==> out == prior + 1,
        prior == u64::MAX ==> out == prior,
))]
pub(super) fn first_after(prior: u64) -> u64 {
    prior.saturating_add(1)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires inspect ==> call_requires(outside, ()),
    ensures if inspect { call_ensures(outside, (), out) } else { !out },
))]
pub(super) fn inspect_origin<F: FnOnce() -> bool>(inspect: bool, outside: F) -> bool {
    inspect && outside()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires at <= head ==> call_requires(undone, ()),
    ensures if at <= head { call_ensures(undone, (), out) } else { out },
))]
pub(super) fn outside_history<F: FnOnce() -> bool>(at: u64, head: u64, undone: F) -> bool {
    at > head || undone()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires follows ==> call_requires(repeated, ()),
    ensures if follows { call_ensures(repeated, (), !out) } else { !out },
))]
pub(super) fn valid_displacements<F: FnOnce() -> bool>(follows: bool, repeated: F) -> bool {
    follows && !repeated()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> stamp == basis,
))]
pub(super) fn cut_agrees(stamp: u64, basis: u64) -> bool {
    stamp == basis
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> matches_digest == Some(true),
))]
pub(super) fn created_sample(matches_digest: Option<bool>) -> bool {
    match matches_digest { Some(equal) => equal, None => false }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::{same_extent, same_projection};

    #[test]
    fn history_checks_skip_irrelevant_lookups_and_include_the_head() {
        assert!(super::outside_history(8, 7, || unreachable!()));
        assert!(!super::outside_history(7, 7, || false));
        assert!(super::outside_history(6, 7, || true));
        assert!(!super::inspect_origin(false, || unreachable!()));
        assert!(super::inspect_origin(true, || true));
        assert_eq!(super::first_after(u64::MAX), u64::MAX);
        assert_eq!(super::first_after(4), 5);
        assert_eq!(super::evidence_since(9, 6), 9);
        assert_eq!(super::evidence_since(6, 9), 9);
    }

    #[test]
    fn floor_creations_need_matching_slots_and_a_single_displacement() {
        assert!(super::settled_prefix(4, 4));
        assert!(!super::settled_prefix(5, 4));
        assert!(super::cut_agrees(4, 4));
        assert!(!super::cut_agrees(3, 4));
        assert!(!super::complete_extents(1, 2));
        assert!(!super::created_sample(None));
        assert!(super::created_sample(Some(true)));
        assert_eq!(super::remaining_slots(3, 3), Some(0));
        assert_eq!(super::remaining_slots(3, 4), None);
        assert!(!super::valid_displacements(false, || unreachable!()));
        assert!(!super::valid_displacements(true, || true));
        assert!(super::valid_displacements(true, || false));
    }

    #[test]
    fn only_a_reversed_span_skips_the_zone_probe() {
        assert!(!super::span_matches(2, 1, || unreachable!()));
        assert!(super::span_matches(2, 2, || true));
        assert!(!super::span_matches(1, 2, || false));
    }

    #[test]
    fn projection_reuse_requires_both_the_block_and_the_value_cut() {
        assert!(!same_projection(None, 0));
        assert!(!same_projection(Some((false, 5)), 5));
        assert!(!same_projection(Some((true, 4)), 5));
        assert!(same_projection(Some((true, 5)), 5));
    }

    #[test]
    fn unequal_sizes_skip_slot_comparison() {
        let sizes = (12, 8, 24);
        assert!(!same_extent(sizes, (12, 8, 25), || unreachable!()));
        assert!(!same_extent(sizes, sizes, || false));
        assert!(same_extent(sizes, sizes, || true));
    }
}
