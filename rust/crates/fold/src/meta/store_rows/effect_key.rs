#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const STORE_SCHEMA: &'static str = "store";
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const STORE_RELATION: &'static str = "entries";

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if schema@ == STORE_SCHEMA@ && relation@ == STORE_RELATION@ { key } else { None },
))]
pub(super) fn select<'a>(schema: &str, relation: &str, key: Option<&'a [u8]>) -> Option<&'a [u8]> {
    if schema == STORE_SCHEMA && relation == STORE_RELATION {
        key
    } else {
        None
    }
}
