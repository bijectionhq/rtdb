//! Merge schema and key positions in commit order, retaining the original event ordinals.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn precedes(schema: Option<(u64, u64)>, key: Option<(u64, u64)>) -> bool {
    match (schema, key) {
        (None, _) => false,
        (Some(_), None) => true,
        (Some((a, i)), Some((b, j))) => a < b || (a == b && i < j),
    }
}

pub(super) open spec fn opens(last: Option<u64>, at: u64) -> bool {
    last != Some(at)
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == precedes(schema, key)))]
pub(super) fn schema_first(schema: Option<(u64, u64)>, key: Option<(u64, u64)>) -> bool {
    match (schema, key) {
        (Some((a, i)), Some((b, j))) => if a == b { i < j } else { a < b },
        (Some(_), None) => true,
        (None, _) => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == opens(last, at)))]
pub(super) fn new_group(last: Option<u64>, at: u64) -> bool {
    match last {
        None => true,
        Some(previous) => previous != at,
    }
}
