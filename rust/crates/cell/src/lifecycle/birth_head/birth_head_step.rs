//! When a head and a standing are still those of a birth.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a head is the one of the birth. `parked` holds the end of a parked head and whether it stands on the birth's own
/// root, and is `None` for a head that is not parked.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> parked == Some((0u64, true)),
))]
pub(super) fn stands_at_birth(parked: Option<(u64, bool)>) -> bool {
    match parked {
        Some((through, same_root)) => through == 0 && same_root,
        None => false,
    }
}

/// Whether a birth may go on over a standing that it finds: the one of a birth, with no loss reserved over it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (at_birth && !loss_reserved),
))]
pub(super) fn is_unspent(at_birth: bool, loss_reserved: bool) -> bool {
    at_birth && !loss_reserved
}
