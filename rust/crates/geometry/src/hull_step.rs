//! Which support a hull has, which positions stay on it, and which directions its plane holds.
//!
//! `verification/verus/ground_shapes` mounts this file and `rust/crates/geometry` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What spans a hull on the sphere.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Support {
    Nothing,
    Point,
    Segment,
    /// The hull is found on the plane that touches the centre of the smallest cap.
    Cap,
}

/// Two vertices of an area do not span it, since its edges can bow outward.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Nothing <==> distinct == 0,
    out is Point <==> distinct == 1,
    out is Segment <==> distinct == 2 && !area,
))]
pub(crate) fn support(distinct: usize, area: bool) -> Support {
    match distinct {
        0 => Support::Nothing,
        1 => Support::Point,
        2 if !area => Support::Segment,
        _ => Support::Cap,
    }
}

/// The hull keeps its middle position only where the way turns left there. A straight way does not need it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> turn > 0))]
pub(crate) fn keeps_middle(turn: i8) -> bool { turn > 0 }

/// Whether a direction lies in front of the plane, so that its projection stands for it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> finite && !behind))]
pub(crate) fn is_in_front(finite: bool, behind: bool) -> bool { finite && !behind }
