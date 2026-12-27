//! Pool position framing and the watermark imposed by a held seal.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn bound(commit: u64, last: u64) -> u64 {
    if commit <= last { commit } else { last }
}

pub open spec fn covered(recorded: u64, floor: Option<u64>) -> bool {
    match floor { None => true, Some(low) => recorded >= low }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (live == 0 && pending == 0),
))]
pub(crate) fn position_empty(live: usize, pending: usize) -> bool {
    live == 0 && pending == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> remaining == 0,
))]
pub(crate) fn body_complete(remaining: usize) -> bool {
    remaining == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == high * 256 + low,
))]
pub(crate) fn join_u16(high: u8, low: u8) -> u16 {
    (high as u16) * 256 + low as u16
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == high * 65536 + low,
))]
pub(crate) fn join_u32(high: u16, low: u16) -> u32 {
    (high as u32) * 65536 + low as u32
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == high * 4294967296 + low,
))]
pub(crate) fn join_u64(high: u32, low: u32) -> u64 {
    (high as u64) * 4294967296 + low as u64
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == bound(commit, last),
))]
pub(crate) fn seal_bound(commit: u64, last: u64) -> u64 {
    if commit < last { commit } else { last }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == covered(recorded, floor),
))]
pub(crate) fn covers_bound(recorded: u64, floor: Option<u64>) -> bool {
    match floor { Some(low) => recorded >= low, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (recorded is Some && recorded->Some_0 >= last),
))]
pub(crate) fn recorded_seal(recorded: Option<u64>, last: u64) -> bool {
    match recorded { None => false, Some(at) => at >= last }
}
