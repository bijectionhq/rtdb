//! Pure decisions for spatial predicates: the shape of a query box, its bounding sides, and what a kind draws.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The value that a query box is written as.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum BoxShape {
    Point,
    Parallel,
    Meridian,
    Area,
}

/// A box around every longitude, by the poles it reaches.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Band {
    Between,
    ToTheNorthPole,
    ToTheSouthPole,
    Everything,
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: spatial_distance = RTDB.Query.Binary64.finiteNonnegative
pub open spec fn valid_measure_spec(bits: u64) -> bool {
    bits <= 9218868437227405311 || bits == 9223372036854775808
}

pub(crate) open spec fn no_width(equal: bool, from_east_end: bool, to_west_end: bool) -> bool {
    equal || (from_east_end && to_west_end)
}
pub(crate) open spec fn turns_round(from_west_end: bool, to_east_end: bool) -> bool { from_west_end && to_east_end }
pub(crate) open spec fn one_place(equal: bool, one_latitude: bool, polar: bool, whole_turn: bool) -> bool {
    equal || (one_latitude && (polar || whole_turn))
}
}

/// Whether the west and the east side of a box are one meridian. A box from 180 to -180 names it twice.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == no_width(equal, from_east_end, to_west_end),
))]
pub(crate) fn one_meridian(equal: bool, from_east_end: bool, to_west_end: bool) -> bool {
    equal || (from_east_end && to_west_end)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == turns_round(from_west_end, to_east_end),
))]
pub(crate) fn goes_round(from_west_end: bool, to_east_end: bool) -> bool {
    from_west_end && to_east_end
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Point <==> (flat && narrow),
        out is Parallel <==> (flat && !narrow),
        out is Meridian <==> (!flat && narrow),
        out is Area <==> (!flat && !narrow),
))]
pub(crate) fn box_shape(flat: bool, narrow: bool) -> BoxShape {
    if flat {
        if narrow { BoxShape::Point } else { BoxShape::Parallel }
    } else if narrow {
        BoxShape::Meridian
    } else {
        BoxShape::Area
    }
}

/// The longitude that a box without width or height is written with. Every longitude names a pole, which is written at 0.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if polar { 0.0f64 } else { west },
))]
pub(crate) fn point_longitude(polar: bool, west: f64) -> f64 {
    if polar { 0.0 } else { west }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Between <==> (southern_side && northern_side),
        out is ToTheNorthPole <==> (southern_side && !northern_side),
        out is ToTheSouthPole <==> (!southern_side && northern_side),
        out is Everything <==> (!southern_side && !northern_side),
))]
pub(crate) fn band(southern_side: bool, northern_side: bool) -> Band {
    match (southern_side, northern_side) {
        (true, true) => Band::Between,
        (true, false) => Band::ToTheNorthPole,
        (false, true) => Band::ToTheSouthPole,
        (false, false) => Band::Everything,
    }
}

/// How to draw a cover without losing positions on a curved parallel.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum CoverDrawing {
    Exact,
    Equator,
    PadParallel,
    World,
    Band,
    Area,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Exact <==> (shape is Point || shape is Meridian),
    out is Equator <==> (shape is Parallel && equator),
    out is PadParallel <==> (shape is Parallel && !equator),
    out is World <==> (shape is Area && round && span is Everything),
    out is Band <==> (shape is Area && round && !(span is Everything)),
    out is Area <==> (shape is Area && !round),
))]
pub(crate) fn cover_step(shape: BoxShape, equator: bool, round: bool, span: Band) -> CoverDrawing {
    match shape {
        BoxShape::Point | BoxShape::Meridian => CoverDrawing::Exact,
        BoxShape::Parallel if equator => CoverDrawing::Equator,
        BoxShape::Parallel => CoverDrawing::PadParallel,
        BoxShape::Area if !round => CoverDrawing::Area,
        BoxShape::Area => match span {
            Band::Everything => CoverDrawing::World,
            Band::Between | Band::ToTheNorthPole | Band::ToTheSouthPole => CoverDrawing::Band,
        },
    }
}

/// Touching a pole does not collapse a box with distinct latitudes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (flat && at_limit)))]
pub(crate) fn polar_point(flat: bool, at_limit: bool) -> bool {
    flat && at_limit
}

/// Decide the drawing directly from the sides, including degenerate full turns.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Exact <==> (meridian || pole),
    out is Equator <==> (flat && !meridian && !pole && equator),
    out is PadParallel <==> (flat && !meridian && !pole && !equator),
    out is Area <==> (!flat && !meridian && !pole && !(seam.0 && seam.1)),
    out is World <==> (!flat && !meridian && !pole && seam.0 && seam.1 && !sides.0 && !sides.1),
    out is Band <==> (!flat && !meridian && !pole && seam.0 && seam.1 && (sides.0 || sides.1)),
))]
pub(crate) fn box_cover(
    flat: bool, meridian: bool, pole: bool, equator: bool, seam: (bool, bool), sides: (bool, bool),
) -> CoverDrawing {
    let shape = box_shape(flat, meridian || pole);
    let round = goes_round(seam.0, seam.1);
    cover_step(shape, equator, round, band(sides.0, sides.1))
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn full_turn_cover_respects_height_and_poles() {
    let seam = (true, true);
    let sides = (false, true);
    assert!(matches!(box_cover(true, false, polar_point(true, true), false, seam, sides), CoverDrawing::Exact));
    assert!(matches!(box_cover(false, false, polar_point(false, true), false, seam, sides), CoverDrawing::Band));
    assert!(matches!(box_cover(false, false, false, false, seam, (false, false)), CoverDrawing::World));
    assert!(matches!(box_cover(true, false, false, true, seam, (true, true)), CoverDrawing::Equator));
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn a_full_turn_distinguishes_the_world_from_a_cap_and_a_parallel() {
    assert!(matches!(cover_step(BoxShape::Area, false, true, Band::Everything), CoverDrawing::World));
    assert!(matches!(cover_step(BoxShape::Area, false, true, Band::ToTheNorthPole), CoverDrawing::Band));
    assert!(matches!(cover_step(BoxShape::Parallel, true, true, Band::Between), CoverDrawing::Equator));
    assert!(matches!(cover_step(BoxShape::Parallel, false, true, Band::Between), CoverDrawing::PadParallel));
}

/// Whether a box has no side that bounds it, so it holds every position.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !(south || north || meridians),
))]
pub(crate) fn unbounded(south: bool, north: bool, meridians: bool) -> bool {
    !south && !north && !meridians
}

/// Whether two positions name one place: every longitude at a pole does, and longitudes a whole turn apart.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == one_place(equal, one_latitude, polar, whole_turn),
))]
pub(crate) fn same_place(equal: bool, one_latitude: bool, polar: bool, whole_turn: bool) -> bool {
    equal || (one_latitude && (polar || whole_turn))
}

/// Whether an edge along the antimeridian can be a cut and not a side.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (geographic && area),
))]
pub(crate) fn may_be_cut(geographic: bool, area: bool) -> bool {
    geographic && area
}

/// Radius and accuracy admit finite sign-clear words and the other encoding of zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == valid_measure_spec(bits)))]
pub(crate) fn valid_measure(bits: u64) -> bool {
    bits < 0x7ff0_0000_0000_0000 || bits == 0x8000_0000_0000_0000
}

/// Whether a longitude lies past the turns next to the first. Only a geographic frame has turns.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (geographic && !held),
))]
pub(crate) fn beyond_turns(geographic: bool, held: bool) -> bool {
    geographic && !held
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (positions <= limit),
))]
pub(crate) fn tier_holds(positions: usize, limit: usize) -> bool {
    positions <= limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (point || points),
))]
pub(crate) fn draws_points(point: bool, points: bool) -> bool {
    point || points
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (polygon || polygons),
))]
pub(crate) fn draws_area(polygon: bool, polygons: bool) -> bool {
    polygon || polygons
}
