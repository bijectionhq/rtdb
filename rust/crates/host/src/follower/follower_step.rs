//! When a follower serves, what it serves, and what of its cache it tells its pool.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn serving(names_address: bool, draining: bool) -> bool { names_address && !draining }

}

/// A follower serves once its member record names the address that its listener has, and while it does not drain.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> serving(names_address, draining)))]
pub(super) fn member_serves(names_address: bool, draining: bool) -> bool {
    names_address && !draining
}

/// The place of a disk cache, told only when the server opened one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == if opened { root } else { None }))]
pub(super) fn told_cache<T>(opened: bool, root: Option<T>) -> Option<T> {
    if opened { root } else { None }
}

/// The bytes that the views may hold, as far as this machine can address them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        bytes <= usize::MAX ==> out as int == bytes as int,
        bytes > usize::MAX ==> out == usize::MAX,
))]
pub(super) fn view_bytes(bytes: u64) -> usize {
    if bytes > usize::MAX as u64 { usize::MAX } else { bytes as usize }
}

/// Whether a name still stands for the database that a read was certified under.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> current == certified))]
pub(super) fn still_names(current: u128, certified: u128) -> bool {
    current == certified
}
