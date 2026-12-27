//! A probe reports the first missing answer in keeper, head store and key home order.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) enum Missing {
    Keepers,
    Heads,
    Keys,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn reports(keepers: bool, heads: bool, keys: bool, missing: Option<Missing>) -> bool {
    match missing {
        Some(Missing::Keepers) => !keepers,
        Some(Missing::Heads) => keepers && !heads,
        Some(Missing::Keys) => keepers && heads && !keys,
        None => keepers && heads && keys,
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures reports(keepers, heads, keys, out),
))]
pub(super) fn first_missing(keepers: bool, heads: bool, keys: bool) -> Option<Missing> {
    if !keepers { return Some(Missing::Keepers); }
    if !heads { return Some(Missing::Heads); }
    if !keys { return Some(Missing::Keys); }
    None
}
