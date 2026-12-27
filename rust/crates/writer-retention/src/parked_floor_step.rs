//! Cold-head admission and move fencing.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Refusal {
    NoWriter,
    Ended,
    Gone,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Floor<W> {
    InForce,
    Project(W),
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn permitted<W>(moving: bool, witnessed: W) -> Floor<W> {
    if moving { Floor::InForce } else { Floor::Project(witnessed) }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match image { Some(value) => Ok(value), None => Err(Refusal::NoWriter) },
))]
pub(crate) fn cold_image<T>(image: Option<T>) -> Result<T, Refusal> {
    match image { None => Err(Refusal::NoWriter), Some(value) => Ok(value) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if split { Refusal::Ended } else { Refusal::Gone },
))]
pub(crate) fn end_refusal(split: bool) -> Refusal {
    if split { Refusal::Ended } else { Refusal::Gone }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == permitted(moving, witnessed),
))]
pub(crate) fn floor<W>(moving: bool, witnessed: W) -> Floor<W> {
    if !moving { Floor::Project(witnessed) } else { Floor::InForce }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Some(witnessed),
))]
pub(crate) fn projection_witness<W>(witnessed: W) -> Option<W> {
    Some(witnessed)
}
