//! Which support of a geometry has a centre of mass, how each piece of it is weighed, and what the work is charged as.
//!
//! `verification/verus/w27_c04_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The support of one dimension.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Support {
    Points,
    Lines,
    Areas,
}

/// What a piece of a boundary adds.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Weighing {
    /// A line on the sphere.
    Arc,
    /// The share of an area on the sphere.
    Sector,
    /// A line on the plane.
    Segment,
    /// The share of an area on the plane.
    Triangle,
}

/// The longitude by which a point is known.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Meridian {
    /// Its own.
    Own,
    /// Zero, as every longitude at a pole.
    Prime,
    /// The western name of the antimeridian.
    West,
}

#[cfg(verus_keep_ghost)]
verus! {

/// An empty geometry stands below every support.
pub(super) open spec fn rank(support: Option<Support>) -> int {
    match support {
        None => 0,
        Some(Support::Points) => 1,
        Some(Support::Lines) => 2,
        Some(Support::Areas) => 3,
    }
}

pub(super) open spec fn cap(count: int) -> int {
    if count > usize::MAX { usize::MAX as int } else { count }
}

pub(super) open spec fn on_sphere(weighing: Weighing) -> bool { weighing is Arc || weighing is Sector }

pub(super) open spec fn along_lines(weighing: Weighing) -> bool { weighing is Arc || weighing is Segment }

}

/// The support of higher dimension.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == one || out == other,
    rank(out) >= rank(one),
    rank(out) >= rank(other),
))]
pub(super) fn higher(one: Option<Support>, other: Option<Support>) -> Option<Support> {
    match (one, other) {
        (None, _) => other,
        (_, None) => one,
        (Some(Support::Points), _) => other,
        (_, Some(Support::Points)) => one,
        (Some(Support::Lines), _) => other,
        (Some(Support::Areas), _) => one,
    }
}

/// How the boundary of a support is weighed. Points have none, and are weighed one by one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> support is Points,
    out matches Some(weighing) ==> on_sphere(weighing) == spherical && along_lines(weighing) == (support is Lines),
))]
pub(super) fn weighing(spherical: bool, support: Support) -> Option<Weighing> {
    match support {
        Support::Points => None,
        Support::Lines => Some(if spherical { Weighing::Arc } else { Weighing::Segment }),
        Support::Areas => Some(if spherical { Weighing::Sector } else { Weighing::Triangle }),
    }
}

/// Whether the boundary is that of lines.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> along_lines(weighing)))]
pub(super) fn is_linear(weighing: Weighing) -> bool {
    matches!(weighing, Weighing::Arc | Weighing::Segment)
}

/// Whether the moment was taken about the first position and has to go back: on the plane, where there is a mass.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (!on_sphere(weighing) && !massless)))]
pub(super) fn returns_to_origin(weighing: Weighing, massless: bool) -> bool {
    match weighing {
        Weighing::Arc | Weighing::Sector => false,
        Weighing::Segment | Weighing::Triangle => !massless,
    }
}

/// The longitude that makes equal points on the sphere equal pairs. A pole at the antimeridian is a pole.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Prime <==> (spherical && pole),
    out is West <==> (spherical && !pole && antimeridian),
))]
pub(super) fn meridian(spherical: bool, pole: bool, antimeridian: bool) -> Meridian {
    if !spherical {
        Meridian::Own
    } else if pole {
        Meridian::Prime
    } else if antimeridian {
        Meridian::West
    } else {
        Meridian::Own
    }
}

/// Whether a moment on the sphere names no direction: it is not finite, or nothing beside the mass.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (finite && !negligible)))]
pub(super) fn cancels(finite: bool, negligible: bool) -> bool {
    !finite || negligible
}

/// The work of one walk over a geometry.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == cap(components + positions)))]
pub(super) fn visits(components: usize, positions: usize) -> usize {
    if components > usize::MAX - positions { usize::MAX } else { components + positions }
}

/// The bytes that so many positions take.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == cap(positions * each)))]
pub(super) fn held_bytes(positions: usize, each: usize) -> usize {
    match positions.checked_mul(each) {
        Some(bytes) => bytes,
        None => usize::MAX,
    }
}

/// The work to sort so many points, where `width` bits write their count.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == cap(points * width + points)))]
pub(super) fn sort_work(points: usize, width: u32) -> usize {
    match points.checked_mul(width as usize) {
        Some(compared) => if compared > usize::MAX - points { usize::MAX } else { compared + points },
        None => usize::MAX,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn work_too_large_to_count_is_charged_as_the_most_that_a_count_holds() {
    assert_eq!((visits(2, 3), visits(usize::MAX, 1)), (5, usize::MAX));
    assert_eq!((held_bytes(3, 16), held_bytes(usize::MAX, 2)), (48, usize::MAX));
    assert_eq!((sort_work(0, 0), sort_work(5, 3)), (0, 20));
    assert_eq!((sort_work(usize::MAX, 1), sort_work(usize::MAX, 64)), (usize::MAX, usize::MAX));
}
