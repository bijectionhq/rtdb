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
