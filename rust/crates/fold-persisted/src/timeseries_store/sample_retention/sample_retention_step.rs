//! Retained occurrence accounting, valid-time clipping and settled block selection.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn capped(at: i64, limit: i64) -> bool {
    at <= limit
}

pub open spec fn settled(created: u64, floor: u64) -> bool {
    created <= floor
}

// lean-link: series_slot = RTDB.Erase.SeriesInstant.reusableMask
pub open spec fn same_block_spec(held: usize, asked: usize) -> bool {
    held == asked
}
}

/// Slot numbers are local to a block, for the mask and the decoded samples alike.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == same_block_spec(held, asked), out <==> held == asked,
))]
pub(crate) fn same_block(held: usize, asked: usize) -> bool {
    asked == held
}

/// The returned occurrence must be the one named by the instant index.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if actual == instant { Some((origin, sample)) } else { None }),
))]
pub(crate) fn checked_slot<V, S>(instant: i64, actual: i64, origin: V, sample: S) -> Option<(V, S)> {
    if instant != actual { None } else { Some((origin, sample)) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (cut >= since),
))]
pub(crate) fn index_available(cut: u64, since: u64) -> bool {
    cut >= since
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if need > extent { need } else { extent },
))]
pub(crate) fn decode_charge(extent: u64, need: u64) -> u64 {
    if extent < need { need } else { extent }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (origin >= held),
))]
pub(crate) fn newest(origin: u64, held: u64) -> bool {
    origin >= held
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (standing && !erased),
))]
pub(crate) fn preserve_edit(standing: bool, erased: bool) -> bool {
    standing && !erased
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == capped(at, limit),
))]
pub(crate) fn within_cap(at: i64, limit: i64) -> bool {
    at <= limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (first <= last),
))]
pub(crate) fn nonempty(first: i64, last: i64) -> bool {
    first <= last
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Retention {
    Remove,
    Reuse,
    Replace,
}

/// A filtered block or edit batch with no survivors must disappear even when it started empty.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Remove <==> empty,
    out is Reuse <==> !empty && same,
    out is Replace <==> !empty && !same,
))]
pub(super) fn retention_step(empty: bool, same: bool) -> Retention {
    if empty { return Retention::Remove; }
    if same { Retention::Reuse } else { Retention::Replace }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires kept <= original,
    ensures out == (kept == original),
))]
pub(crate) fn unchanged(kept: usize, original: usize) -> bool {
    kept == original
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((old_floor < created && settled(created, floor))
        || (delta is Some && delta->Some_0 <= floor)),
))]
pub(crate) fn reached(created: u64, old_floor: u64, floor: u64, delta: Option<u64>) -> bool {
    let masked = match delta { Some(at) => at <= floor, None => false };
    (created > old_floor && is_settled(created, floor)) || masked
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == settled(created, floor),
))]
pub(crate) fn is_settled(created: u64, floor: u64) -> bool {
    created <= floor
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        None => extent <= held && need <= held,
        Some((additional, peak)) => {
            &&& additional > 0
            &&& held as int + additional as int == peak as int
            &&& peak == if extent > need { extent } else { need }
        },
    },
))]
pub(crate) fn grow_scratch(held: u64, extent: u64, need: u64) -> Option<(u64, u64)> {
    let peak = decode_charge(extent, need);
    if peak > held { Some((peak - held, peak)) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!reverse && lo < hi),
))]
pub(crate) fn cache_mask(reverse: bool, lo: i64, hi: i64) -> bool {
    !reverse && lo < hi
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (first <= instant && instant <= last),
))]
pub(crate) fn in_extent(first: i64, last: i64, instant: i64) -> bool {
    first <= instant && instant <= last
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum ClosureAction {
    Keep,
    Forget,
    Report,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Keep <==> !erased,
        out is Forget <==> erased && sealed,
        out is Report <==> erased && !sealed,
))]
pub(super) fn closure_action(erased: bool, sealed: bool) -> ClosureAction {
    if !erased { return ClosureAction::Keep; }
    if sealed { ClosureAction::Forget } else { ClosureAction::Report }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        first <= last ==> call_requires(ended, ()),
        first <= last && call_ensures(ended, (), false) ==> call_requires(put, ()),
    ensures
        first > last ==> !out,
        first <= last ==> (call_ensures(ended, (), true) && out
            || call_ensures(ended, (), false) && call_ensures(put, (), out)),
))]
pub(super) fn kept_start<E: FnOnce() -> bool, P: FnOnce() -> bool>(first: i64, last: i64, ended: E, put: P) -> bool {
    nonempty(first, last) && (ended() || put())
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires kept ==> call_requires(same, ()),
    ensures
        out is Remove <==> !kept,
        kept ==> (out is Reuse && call_ensures(same, (), true)
            || out is Replace && call_ensures(same, (), false)),
))]
pub(super) fn capped_action<F: FnOnce() -> bool>(kept: bool, same: F) -> Retention {
    if !kept { return Retention::Remove; }
    retention_step(false, same())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn clipped_ranges_probe_only_the_needed_witnesses() {
        assert!(!kept_start(1, 0, || unreachable!(), || unreachable!()));
        assert!(kept_start(0, 0, || true, || unreachable!()));
        assert!(kept_start(0, 0, || false, || true));
        assert!(!kept_start(0, 0, || false, || false));
        assert_eq!(capped_action(false, || unreachable!()), Retention::Remove);
    }

    #[test]
    fn only_a_nonempty_unchanged_batch_is_reused() {
        assert_eq!(retention_step(true, true), Retention::Remove);
        assert_eq!(retention_step(true, false), Retention::Remove);
        assert_eq!(retention_step(false, true), Retention::Reuse);
        assert_eq!(retention_step(false, false), Retention::Replace);
    }

    #[test]
    fn a_repeated_slot_number_does_not_identify_a_block_or_an_instant() {
        assert!(same_block(usize::MAX, usize::MAX));
        assert!(!same_block(0, usize::MAX));
        assert!(!same_block(usize::MAX, 0));
        assert_eq!(checked_slot(i64::MAX, i64::MAX, 7, 9), Some((7, 9)));
        assert_eq!(checked_slot(i64::MIN, i64::MAX, 7, 9), None);
        assert_eq!(checked_slot(0, -1, 7, 9), None);
    }

    #[test]
    fn scratch_only_charges_growth_of_the_larger_decode_bound() {
        assert_eq!(grow_scratch(10, 7, 10), None);
        assert_eq!(grow_scratch(10, 12, 8), Some((2, 12)));
        assert_eq!(grow_scratch(10, 12, u64::MAX), Some((u64::MAX - 10, u64::MAX)));
    }

    #[test]
    fn singleton_displacement_needs_no_range_mask() {
        assert!(in_extent(i64::MAX, i64::MAX, i64::MAX));
        assert!(!cache_mask(false, i64::MAX, i64::MAX));
        assert!(cache_mask(false, i64::MIN, i64::MAX));
        assert!(!cache_mask(true, i64::MIN, i64::MAX));
    }
}
