//! A keyed insert cannot supply its own derived identifier.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn supplied_id_allowed(has_previous: bool, supplied: bool) -> bool {
    supplied ==> has_previous
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !supplied_id_allowed(has_previous, supplied),
))]
pub(super) fn refuse_id(has_previous: bool, supplied: bool) -> bool {
    supplied && !has_previous
}
