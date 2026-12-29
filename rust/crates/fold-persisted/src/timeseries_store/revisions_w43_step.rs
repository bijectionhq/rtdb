//! Which paths a physical rewrite replaces, and where a floor stops retiring spans.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
pub(super) enum Rewrite {
    Reuse,
    Replace,
    Remove,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn action(present: bool, unchanged: bool) -> Rewrite {
    if !present { Rewrite::Remove }
    else if unchanged { Rewrite::Reuse }
    else { Rewrite::Replace }
}

pub(super) open spec fn expired(first: u64, floor: u64) -> bool {
    first < floor
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires unchanged ==> present,
    ensures out == action(present, unchanged),
))]
pub(super) fn rewrite(present: bool, unchanged: bool) -> Rewrite {
    if unchanged {
        Rewrite::Reuse
    } else if present {
        Rewrite::Replace
    } else {
        Rewrite::Remove
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> expired(first, floor),
))]
pub(super) fn retire(first: u64, floor: u64) -> bool {
    floor > first
}
