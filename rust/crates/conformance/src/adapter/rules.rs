#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> frame && same_database && (published.is_none() || published == position),
))]
pub(super) fn receipt(frame: bool, same_database: bool, published: Option<u64>, position: Option<u64>) -> bool {
    if !frame || !same_database { return false; }
    match published {
        None => true,
        Some(at) => position == Some(at),
    }
}

/// A capacity refusal with no full bit may carry no other disclosure field.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> present || empty,
))]
pub(super) fn capacity_payload(present: bool, empty: bool) -> bool {
    if present { true } else { empty }
}
