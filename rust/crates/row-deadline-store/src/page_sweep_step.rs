//! Bounded sweep charges, reader grace and continuation after a delete.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn capped(bytes: int) -> usize {
    if bytes > usize::MAX { usize::MAX } else { bytes as usize }
}

pub open spec fn waiting(elapsed: u128, grace: u128) -> bool { elapsed < grace }

pub open spec fn kept(live: bool, checkpoint: bool) -> bool { live || checkpoint }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == capped(left as int + right as int),
))]
pub(crate) fn add_bytes(left: usize, right: usize) -> usize {
    if left > usize::MAX - right { usize::MAX } else { left + right }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == capped(count as int * width as int),
))]
pub(crate) fn entry_bytes(count: usize, width: usize) -> usize {
    match count.checked_mul(width) {
        Some(bytes) => bytes,
        None => usize::MAX,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == capped(capped(roots as int + pages as int) as int * 64),
))]
pub(crate) fn checkpoint_bytes(roots: usize, pages: usize) -> usize {
    entry_bytes(add_bytes(roots, pages), 64)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == capped(capped(listing as int + checkpoints as int) as int + 4096),
))]
pub(crate) fn state_bytes(listing: usize, checkpoints: usize) -> usize {
    add_bytes(add_bytes(listing, checkpoints), 4_096)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (waiting(elapsed_ns, grace_ns)),
))]
pub(crate) fn in_grace(elapsed_ns: u128, grace_ns: u128) -> bool {
    elapsed_ns < grace_ns
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (remaining == 0),
))]
pub(crate) fn resume_listing(remaining: usize) -> bool {
    remaining == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match deleting { Some(count) => count, None => 0 },
))]
pub(crate) fn held_count(deleting: Option<usize>) -> usize {
    match deleting {
        Some(count) => count,
        None => 0,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (kept(live, checkpoint)),
))]
pub(crate) fn protected(live: bool, checkpoint: bool) -> bool {
    live || checkpoint
}
