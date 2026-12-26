//! Renewal cadence, active requests and builder acknowledgements.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn delay(confirmed: bool) -> int { if confirmed { 300 } else { 30 } }

pub open spec fn margin() -> int { 600 }

pub open spec fn acknowledged(end: u64, renewed: bool) -> Option<u64> {
    if !renewed { None } else { Some(end) }
}

pub open spec fn terminal(late: bool, overtaken: bool) -> bool { late || overtaken }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == delay(true),
))]
pub(crate) const fn renewal_seconds() -> u64 {
    5 * 60
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == delay(false),
))]
pub(crate) const fn retry_seconds() -> u64 {
    30
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == margin(),
))]
pub(crate) const fn publishable_seconds() -> u64 {
    10 * 60
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match (writer, held) { (Some(w), Some(h)) => Some((w, h)), _ => None },
))]
pub(crate) fn active<W, H>(writer: Option<W>, held: Option<H>) -> Option<(W, H)> {
    match (writer, held) {
        (Some(w), Some(h)) => Some((w, h)),
        _ => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (remaining_nanos > 0),
))]
pub(crate) fn in_time(remaining_nanos: u128) -> bool {
    remaining_nanos != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == terminal(late, overtaken),
))]
pub(crate) fn stops(late: bool, overtaken: bool) -> bool {
    overtaken || late
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == acknowledged(end, renewed),
))]
pub(crate) fn confirmable(end: u64, renewed: bool) -> Option<u64> {
    if renewed { Some(end) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match held { Some(current) => current, None => request },
))]
pub(crate) fn held_or<T>(held: Option<T>, request: T) -> T {
    match held {
        Some(current) => current,
        None => request,
    }
}
