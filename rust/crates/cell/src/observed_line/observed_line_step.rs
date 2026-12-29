//! Which evidence tells the version line of a database.
//!
//! `verification/verus/w12_csde_steps` mounts this file and `rust/crates/cell` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Pure tag mirroring `Head` variants for `observed_line`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum HeadLineKind {
    Hot,
    Cold,
    EndWithRoot,
    EndWithoutRoot,
}

/// Source chosen by `observed_line` to compute `FrameCoordinates`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ObservedLineSource {
    SignedBirth,
    FirstFrame,
    DecodeRoot,
    None,
}

/// Decides which source `observed_line` uses to derive `FrameCoordinates`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        has_birth ==> (out is SignedBirth),
        (!has_birth && head_kind is Hot) ==> (out is FirstFrame),
        (!has_birth && (head_kind is Cold || head_kind is EndWithRoot)) ==> (out is DecodeRoot),
        (!has_birth && head_kind is EndWithoutRoot) ==> (out is None),
))]
pub fn observed_line_source(has_birth: bool, head_kind: HeadLineKind) -> ObservedLineSource {
    if has_birth {
        return ObservedLineSource::SignedBirth;
    }
    match head_kind {
        HeadLineKind::Hot => ObservedLineSource::FirstFrame,
        HeadLineKind::Cold | HeadLineKind::EndWithRoot => ObservedLineSource::DecodeRoot,
        HeadLineKind::EndWithoutRoot => ObservedLineSource::None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Hot <==> !ended && !parked,
    out is Cold <==> !ended && parked,
    out is EndWithRoot <==> ended && rooted,
    out is EndWithoutRoot <==> ended && !rooted,
))]
pub(super) fn line_kind(ended: bool, parked: bool, rooted: bool) -> HeadLineKind {
    match (ended, parked, rooted) {
        (true, _, false) => HeadLineKind::EndWithoutRoot,
        (true, _, true) => HeadLineKind::EndWithRoot,
        (false, true, _) => HeadLineKind::Cold,
        (false, false, _) => HeadLineKind::Hot,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> last == 0,
    last > 0 ==> out == Some(last),
))]
pub(super) fn frame_position(last: u64) -> Option<u64> {
    if last == 0 { None } else { Some(last) }
}
