//! The first reason for which an operation refuses a coordinate space.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::operation_space_step::{affine_frame, height_dimension, requires_ground, spherical_frame, SpaceRule};

/// Which demand of an operation its space does not meet.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum SpaceRefusal {
    /// It computes on the ground, and the space has heights.
    Ground,
    /// It follows the WGS84 ellipsoid, and the frame is another.
    Sphere,
    /// It reads heights, and the space has none.
    Height,
    /// Its matrix needs a Cartesian frame.
    Affine,
}

/// Dimensions are judged before the frame that each class of operation needs.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match rule {
        SpaceRule::Preserve => None,
        SpaceRule::Xy => if ground { None } else { Some(SpaceRefusal::Ground) },
        SpaceRule::Wgs84Xy =>
            if !ground { Some(SpaceRefusal::Ground) } else if !wgs84 { Some(SpaceRefusal::Sphere) } else { None },
        SpaceRule::Xyz => if xyz { None } else { Some(SpaceRefusal::Height) },
        SpaceRule::CartesianXyz =>
            if !xyz { Some(SpaceRefusal::Height) } else if !cartesian { Some(SpaceRefusal::Affine) } else { None },
    }),
))]
pub(super) fn space_refusal(rule: SpaceRule, ground: bool, wgs84: bool, xyz: bool, cartesian: bool) -> Option<SpaceRefusal> {
    if requires_ground(rule) && !ground {
        Some(SpaceRefusal::Ground)
    } else if !spherical_frame(rule, wgs84) {
        Some(SpaceRefusal::Sphere)
    } else if !height_dimension(rule, xyz) {
        Some(SpaceRefusal::Height)
    } else if !affine_frame(rule, cartesian) {
        Some(SpaceRefusal::Affine)
    } else {
        None
    }
}
