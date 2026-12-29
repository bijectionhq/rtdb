//! Checkpoint allocation and physical erase work for an embedded database.
#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn capped(bytes: usize, maximum: usize) -> usize {
    if bytes <= maximum { bytes } else { maximum }
}

// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.eraseOutstanding
pub(crate) open spec fn erase_outstanding(position: u64, floor: u64) -> bool {
    floor < position
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == capped(bytes, maximum),
        out <= bytes && out <= maximum,
        (out > 0) <==> (bytes > 0 && maximum > 0),
))]
pub(super) fn image_limit(bytes: usize, maximum: usize) -> usize {
    if bytes > maximum { maximum } else { bytes }
}

/// A missing identity cannot establish either pending work or completion.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is None) <==> (position is None),
    (out == Some(false)) <==> (position matches Some(at) && at <= floor),
    position matches Some(at) ==> out == Some(erase_outstanding(at, floor)),
))]
pub(crate) fn erase_pending(position: Option<u64>, floor: u64) -> Option<bool> {
    match position {
        Some(at) => Some(at > floor),
        None => None,
    }
}
