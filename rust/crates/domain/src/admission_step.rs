//! Identity of an authority sample, including the stream incarnation and both clock coordinates.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn clock_agrees(a: (u64, u64), b: (u64, u64)) -> bool {
    a.0 == b.0 && a.1 == b.1
}

pub open spec fn identical(clock: bool, stream: bool) -> bool { clock && stream }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == clock.0,
))]
pub(super) fn epoch(clock: (u64, u64)) -> u64 {
    clock.0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == clock.1,
))]
pub(super) fn version(clock: (u64, u64)) -> u64 {
    clock.1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == clock_agrees(a, b),
))]
pub(super) fn same_clock(a: (u64, u64), b: (u64, u64)) -> bool {
    epoch(a) == epoch(b) && version(a) == version(b)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> left == right,
))]
pub(super) fn same_source(left: [u8; 32], right: [u8; 32]) -> bool {
    let source_matches = left == right;
    #[cfg(verus_keep_ghost)]
    proof! { if source_matches { assert(left =~= right); } }
    source_matches
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> left == right,
))]
pub(super) fn same_incarnation(left: [u8; 16], right: [u8; 16]) -> bool {
    let incarnation_matches = left == right;
    #[cfg(verus_keep_ghost)]
    proof! { if incarnation_matches { assert(left =~= right); } }
    incarnation_matches
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (source && incarnation),
))]
pub(super) fn same_stream(source: bool, incarnation: bool) -> bool {
    source && incarnation
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == identical(clock_agrees(a, b), stream),
))]
pub(super) fn same_position(a: (u64, u64), b: (u64, u64), stream: bool) -> bool {
    stream && same_clock(a, b)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (epoch, version),
))]
pub(super) fn clock(epoch: u64, version: u64) -> (u64, u64) {
    (epoch, version)
}
