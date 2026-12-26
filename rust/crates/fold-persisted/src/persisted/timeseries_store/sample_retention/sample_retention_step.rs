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
    ensures out == if total + bytes > usize::MAX { usize::MAX } else { total + bytes },
))]
pub(crate) fn unit_charge(total: usize, bytes: usize) -> usize {
    if bytes > usize::MAX - total { usize::MAX } else { total + bytes }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (ordinal == u64::MAX ==> out is None),
        (ordinal < u64::MAX ==> out is Some && out->Some_0 == ordinal + 1),
))]
pub(crate) fn event_ordinal(ordinal: u64) -> Option<u64> {
    if ordinal == u64::MAX { None } else { Some(ordinal + 1) }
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

#[cfg(test)]
mod tests {
    use super::*;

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
