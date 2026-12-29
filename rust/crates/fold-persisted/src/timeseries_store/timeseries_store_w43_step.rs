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

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> flags <= u8::MAX,
        out matches Some(byte) ==> byte == flags,
))]
pub(super) fn zone_flags(flags: u32) -> Option<u8> {
    if flags <= u8::MAX as u32 { Some(flags as u8) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> rows <= u32::MAX,
        out matches Some(count) ==> count == rows,
))]
pub(super) fn wire_rows(rows: usize) -> Option<u32> {
    if rows <= u32::MAX as usize { Some(rows as u32) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if base + count * width > usize::MAX { usize::MAX as int } else { base + count * width },
))]
pub(super) fn erase_allocation(base: usize, count: usize, width: usize) -> usize {
    base.saturating_add(count.saturating_mul(width))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if edit + units > usize::MAX { usize::MAX as int } else { edit + units },
))]
pub(super) fn feed_allocation(edit: usize, units: usize) -> usize {
    edit.saturating_add(units)
}

#[allow(clippy::indexing_slicing, reason = "The nonempty branch selects the last slot.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is None <==> chain@.len() == 0,
        out matches Some(slot) ==> slot == chain@[chain@.len() - 1],
))]
pub(super) fn newest_slot(chain: &[(usize, u32)]) -> Option<(usize, u32)> {
    if chain.is_empty() { None } else { Some(chain[chain.len() - 1]) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> starts == 0,
))]
pub(super) fn needs_block(starts: usize) -> bool {
    starts > 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> origin == floor,
))]
pub(super) fn floor_creation(origin: u64, floor: u64) -> bool {
    origin == floor
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if same_table { Some(candidate) } else { None },
))]
pub(super) fn read_candidate<T>(same_table: bool, candidate: T) -> Option<T> {
    if same_table { Some(candidate) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if unbound { None } else { Some(keys) },
))]
pub(super) fn unit_certificate<T>(unbound: bool, keys: T) -> Option<T> {
    if unbound { None } else { Some(keys) }
}

pub(super) enum MissingBound { Start, End }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match (from, to) {
        (None, _) => Err(MissingBound::Start),
        (Some(_), None) => Err(MissingBound::End),
        (Some(start), Some(end)) => Ok((start, end)),
    },
))]
pub(super) fn removal_span(from: Option<i64>, to: Option<Option<i64>>) -> Result<(i64, Option<i64>), MissingBound> {
    match from {
        None => Err(MissingBound::Start),
        Some(start) => match to {
            None => Err(MissingBound::End),
            Some(end) => Ok((start, end)),
        },
    }
}

pub(super) enum EvidenceRow { Hidden, Inline, Referenced }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Hidden <==> hidden,
        out is Inline <==> !hidden && !referenced,
        out is Referenced <==> !hidden && referenced,
))]
pub(super) fn evidence_row(hidden: bool, referenced: bool) -> EvidenceRow {
    if hidden { return EvidenceRow::Hidden; }
    if referenced { EvidenceRow::Referenced } else { EvidenceRow::Inline }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures newly_hidden == 0 ==> out == since,
        newly_hidden > 0 ==> (out >= since && out >= at && (out == since || out == at)),
))]
pub(super) fn displaced_since(since: u64, at: u64, newly_hidden: usize) -> u64 {
    if newly_hidden == 0 { since } else { evidence_since(since, at) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match referenced {
        Some(length) => out == length,
        None => out == inline,
    },
))]
pub(super) fn value_length(inline: u64, referenced: Option<u64>) -> u64 {
    match referenced { Some(bytes) => bytes, None => inline }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> next <= prior,
))]
pub(super) fn increasing_instants(prior: i64, next: i64) -> bool {
    prior < next
}

/// A fold, checkpoint or head rewrite must succeed independently of the replica's local budget.
/// The input record and fixed sample columns already bound the resident decode.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out is Ok))]
pub(super) fn held_by_the_head<E>(_bytes: usize) -> Result<(), E> {
    Ok(())
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == index))]
pub(super) fn edit_position(index: usize) -> u64 {
    index as u64
}

pub(super) enum FeedCharge { Skip, Append, Recount }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires count > 0 ==> call_requires(insert, ()),
    ensures out is Skip <==> count == 0,
        count > 0 ==> call_ensures(insert, (), out is Recount),
))]
pub(super) fn feed_charge<F: FnOnce() -> bool>(count: usize, insert: F) -> FeedCharge {
    if count == 0 { return FeedCharge::Skip; }
    if insert() { FeedCharge::Recount } else { FeedCharge::Append }
}

pub(super) enum Rewind { Remove, Replace, Keep }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires !empty ==> call_requires(changed, ()),
    ensures out is Remove <==> empty,
        !empty ==> call_ensures(changed, (), out is Replace),
))]
pub(super) fn rewound_store<F: FnOnce() -> bool>(empty: bool, changed: F) -> Rewind {
    if empty { return Rewind::Remove; }
    if changed() { Rewind::Replace } else { Rewind::Keep }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::{same_extent, same_projection};

    #[test]
    fn resident_decoding_never_refuses_a_charge() {
        assert_eq!(super::held_by_the_head::<()>(0), Ok(()));
        assert_eq!(super::held_by_the_head::<()>(usize::MAX), Ok(()));
    }

    #[test]
    fn only_a_replaced_batch_requires_a_recount() {
        use super::{FeedCharge, edit_position, feed_charge};
        assert_eq!(edit_position(0), 0);
        assert_eq!(edit_position(usize::MAX), usize::MAX as u64);
        assert!(matches!(feed_charge(0, || unreachable!()), FeedCharge::Skip));
        assert!(matches!(feed_charge(1, || false), FeedCharge::Append));
        assert!(matches!(feed_charge(1, || true), FeedCharge::Recount));
    }

    #[test]
    fn missing_span_fields_are_distinct_from_an_unbounded_end() {
        use super::{MissingBound, removal_span};
        assert!(matches!(removal_span(None, None), Err(MissingBound::Start)));
        assert!(matches!(removal_span(Some(3), None), Err(MissingBound::End)));
        assert!(matches!(removal_span(Some(3), Some(None)), Ok((3, None))));
        assert!(matches!(removal_span(Some(3), Some(Some(5))), Ok((3, Some(5)))));
    }

    #[test]
    fn wire_limits_and_saturated_charges_keep_the_last_representable_value() {
        assert_eq!(super::zone_flags(255), Some(255));
        assert_eq!(super::zone_flags(256), None);
        assert_eq!(super::wire_rows(u32::MAX as usize), Some(u32::MAX));
        assert_eq!(super::erase_allocation(7, 2, 4), 15);
        assert_eq!(super::erase_allocation(1, usize::MAX, 2), usize::MAX);
        assert_eq!(super::feed_allocation(usize::MAX, 1), usize::MAX);
    }

    #[test]
    fn hidden_rows_never_enter_evidence_and_repeated_masks_keep_its_date() {
        use super::{EvidenceRow, displaced_since, evidence_row};
        assert!(matches!(evidence_row(true, true), EvidenceRow::Hidden));
        assert!(matches!(evidence_row(true, false), EvidenceRow::Hidden));
        assert!(matches!(evidence_row(false, true), EvidenceRow::Referenced));
        assert!(matches!(evidence_row(false, false), EvidenceRow::Inline));
        assert_eq!(displaced_since(4, 8, 0), 4);
        assert_eq!(displaced_since(4, 8, 1), 8);
        assert_eq!(displaced_since(8, 4, 1), 8);
    }

    #[test]
    fn packing_counts_the_payload_and_requires_distinct_increasing_instants() {
        assert_eq!(super::value_length(32, Some(0)), 0);
        assert_eq!(super::value_length(32, Some(100)), 100);
        assert_eq!(super::value_length(32, None), 32);
        assert!(super::increasing_instants(i64::MIN, i64::MAX));
        assert!(!super::increasing_instants(-1, -1));
        assert!(!super::increasing_instants(0, -1));
    }

    #[test]
    fn only_the_newest_slot_is_displaced_and_only_changed_stores_are_replaced() {
        use super::{Rewind, rewound_store};
        assert_eq!(super::newest_slot(&[]), None);
        assert_eq!(super::newest_slot(&[(1, 2), (3, 0)]), Some((3, 0)));
        assert!(matches!(rewound_store(true, || unreachable!()), Rewind::Remove));
        assert!(matches!(rewound_store(false, || true), Rewind::Replace));
        assert!(matches!(rewound_store(false, || false), Rewind::Keep));
        assert!(!super::needs_block(0));
        assert!(super::needs_block(1));
        assert!(!super::floor_creation(2, 3));
        assert!(super::floor_creation(3, 3));
        assert_eq!(super::read_candidate(false, 1), None);
        assert_eq!(super::unit_certificate(true, 1), None);
    }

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
