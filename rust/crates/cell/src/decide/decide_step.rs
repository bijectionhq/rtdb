//! Pure verified decision steps and state machines for `rtdb-cell::decide`.
//!
//! Covers where a place leaves a wake, and whether the permit of a wake reaches the writer of that place.
//!
//! `verification/verus/w12_csde_steps` mounts this file and `rust/crates/cell` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Pure tag mirroring `Place`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum PlaceTag {
    EndedNoMove,
    EndedMoved,
    Writer,
    Here,
    Parked,
    Unseated,
}

/// Pure tag mirroring `HeadAt`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum HeadAtTag {
    Ended,
    OtherPool,
    OtherWriter,
    Here,
    Parked,
}

/// Projects a `Place` tag to its `HeadAt` tag for `wake_step` and `refused_step`. A log whose writer has no seat is taken over
/// like a parked one: there is nobody to ask, and nothing that anybody acknowledged.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (place is EndedNoMove) ==> (out is Ended),
        (place is EndedMoved) ==> (out is OtherPool),
        (place is Writer) ==> (out is OtherWriter),
        (place is Here) ==> (out is Here),
        (place is Parked || place is Unseated) ==> (out is Parked),
))]
pub fn place_head_at(place: PlaceTag) -> HeadAtTag {
    match place {
        PlaceTag::EndedNoMove => HeadAtTag::Ended,
        PlaceTag::EndedMoved => HeadAtTag::OtherPool,
        PlaceTag::Writer => HeadAtTag::OtherWriter,
        PlaceTag::Here => HeadAtTag::Here,
        PlaceTag::Parked | PlaceTag::Unseated => HeadAtTag::Parked,
    }
}

/// Whether a wake permit reaches the seated writer (only when `place` is `Writer`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (is_writer && permit_reaches),
))]
pub fn wake_permit_reaches(is_writer: bool, permit_reaches: bool) -> bool {
    is_writer && permit_reaches
}
