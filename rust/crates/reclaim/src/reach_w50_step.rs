//! Only an interned walk id can name a member, including on narrow targets.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn interned(id: u64, count: usize) -> bool {
    (id as int) < count as int
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_some() <==> interned(id, count),
        out matches Some(index) ==> index as int == id as int && index < count,
))]
pub(super) fn member_index(id: u64, count: usize) -> Option<usize> {
    if (id as u128) < (count as u128) { Some(id as usize) } else { None }
}
