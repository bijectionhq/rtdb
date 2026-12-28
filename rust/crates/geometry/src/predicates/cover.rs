//! Boxes drawn with few vertices, as polygons that hold every position of the box.
//!
//! A chord along a parallel bows toward the nearer pole. Where that is out of the box, the side stays on its parallel. Where
//! it is into the box, the side is moved toward the equator until even the summit of the bow is outside the box.
use crate::{Coords, Kind, Pos};

/// How far, in degrees, a latitude is moved for the rounding of the directions compared with it.
pub(super) const LATITUDE_PADDING: f64 = 1e-12;

/// The longest chord along a parallel, in degrees of longitude.
const CHORD: f64 = 5.0;
/// The equator is itself a great circle, so its chords only have to be shorter than half a turn.
const EQUATOR_CHORD: f64 = 90.0;

/// Which side of the box a parallel is.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Side {
    South,
    North,
}

/// The number of equal chords that a side of this many degrees is drawn with.
fn chords(span: f64, longest: f64) -> usize {
    libm::ceil(span / longest).max(1.0) as usize
}

/// The degrees from one longitude eastward to another.
pub(crate) fn eastward_span(west: f64, east: f64) -> f64 {
    if east < west { (180.0 - west) + (east + 180.0) } else { east - west }
}

/// The latitude at which a side is drawn. At the middle of a chord the tangent of the latitude is that of its ends divided
/// by the cosine of half the chord.
fn drawn_latitude(latitude: f64, span: f64, side: Side) -> f64 {
    let inward = match side {
        Side::South => latitude > 0.0,
        Side::North => latitude < 0.0,
    };
    if !inward || latitude.abs() == 90.0 {
        return latitude;
    }
    let half = span / chords(span, CHORD) as f64 / 2.0;
    let angle = latitude.to_radians();
    let moved = libm::atan2(libm::sin(angle) * libm::cos(half.to_radians()), libm::cos(angle));
    (moved.to_degrees().abs() - LATITUDE_PADDING).max(0.0).copysign(latitude)
}

/// The positions along a parallel, eastward from `west` to `east`. Both ends are the numbers given.
fn along(west: f64, east: f64, latitude: f64) -> Vec<Pos> {
    let span = eastward_span(west, east);
    let (steps, latitude) = if latitude == 0.0 { (chords(span, EQUATOR_CHORD), 0.0) } else { (chords(span, CHORD), latitude) };
    let step = span / steps as f64;
    let mut out = Vec::with_capacity(steps.saturating_add(1));
    out.push([west, latitude]);
    out.extend((1..steps).map(|k| {
        let longitude = west + k as f64 * step;
        [if longitude >= 180.0 { longitude - 360.0 } else { longitude }, latitude]
    }));
    out.push([east, latitude]);
    out
}

/// A box on the equator without height.
pub(super) fn equator(west: f64, east: f64) -> (Kind, Coords) {
    (Kind::LineString, Coords::Points(along(west, east, 0.0)))
}

/// A box between two meridians, with height.
pub(super) fn area([west, south, east, north]: [f64; 4]) -> (Kind, Coords) {
    let span = eastward_span(west, east);
    let side = |latitude: f64, side: Side| {
        if latitude.abs() == 90.0 { vec![[west, latitude]] } else { along(west, east, drawn_latitude(latitude, span, side)) }
    };
    // The meridians from pole to pole are half turns, and name which one by a position on the way.
    let both_poles = south == -90.0 && north == 90.0;
    let mut ring = side(south, Side::South);
    if both_poles {
        ring.push([east, 0.0]);
    }
    ring.extend(side(north, Side::North).into_iter().rev());
    if both_poles {
        ring.push([west, 0.0]);
    }
    ring.extend(ring.first().copied());
    (Kind::Polygon, Coords::Lines(vec![ring]))
}

/// The box around every longitude, unless it holds both poles.
pub(super) fn band(south: f64, north: f64) -> (Kind, Coords) {
    band_drawn_at(drawn_latitude(south, 360.0, Side::South), drawn_latitude(north, 360.0, Side::North))
}

/// The band whose parallels are drawn at these latitudes. A pole draws none.
pub(crate) fn band_drawn_at(south: f64, north: f64) -> (Kind, Coords) {
    let ring = |latitude: f64| {
        let mut ring = along(-180.0, 180.0, latitude);
        // A ring closes at the number that it starts from.
        if let Some(last) = ring.last_mut() {
            last[0] = -180.0;
        }
        ring
    };
    let mut rings = Vec::new();
    if south > -90.0 {
        rings.push(ring(south));
    }
    if north < 90.0 {
        rings.push(ring(north).into_iter().rev().collect());
    }
    (Kind::Polygon, Coords::Lines(rings))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{predicates::{covered_by, BoxRegion}, Geometry, GeometrySpace, GeometryWork, LARGE};

    fn positions(points: &[Pos]) -> Geometry {
        let points = points.iter().copied().map(Some).collect();
        Geometry::new(Kind::MultiPoint, Coords::MultiPoint(points), GeometrySpace::wgs84_xy())
    }

    #[test]
    fn a_cover_holds_the_sides_and_the_corners_of_its_box() -> Result<(), crate::GeometryRefusal> {
        for [west, south, east, north] in [
            [0.0, 45.0, 1.0, 46.0], [-60.0, 20.0, 71.0, 60.0], [-3.0, -46.0, 4.0, -45.0], [170.0, -5.0, -170.0, 5.0],
            [-10.0, 30.0, 25.0, 30.0], [-180.0, 45.0, 180.0, 46.0], [-180.0, -46.0, 180.0, -45.0],
            [-180.0, 80.0, 180.0, 90.0], [-10.0, -90.0, 10.0, 90.0],
        ] {
            let cover = BoxRegion { west, south, east, north }.cover();
            let mut work = GeometryWork::default();
            crate::wkb::decode_with_work(&cover.wkb(), &cover.space, &LARGE, &mut work)?;
            let span = eastward_span(west, east);
            let on_sides: Vec<Pos> = (0..=8)
                .flat_map(|k| {
                    let x = if k == 8 { east } else { west + span * k as f64 / 8.0 };
                    [south, north].map(|y| [if x > 180.0 { x - 360.0 } else { x }, y])
                })
                .collect();
            assert!(covered_by(&positions(&on_sides), &cover, &mut work)?, "{west} {south} {east} {north}");
        }
        Ok(())
    }

    #[test]
    fn a_cover_keeps_the_ends_of_its_box_and_is_short() {
        let cover = BoxRegion { west: 170.0, south: 30.0, east: -0.1, north: 40.0 }.cover();
        let (mut west, mut east) = (false, false);
        cover.for_each(|p| {
            west |= p[0] == 170.0;
            east |= p[0].to_bits() == (-0.1_f64).to_bits();
        });
        assert!(west && east);
        assert!(cover.position_count() < 100);
        let equator = BoxRegion { west: -180.0, south: 0.0, east: 180.0, north: 0.0 }.cover();
        let longitudes = [-180.0, -90.0, 0.0, 90.0, 180.0];
        assert_eq!(equator.coords, Coords::Points(longitudes.map(|x| [x, 0.0]).to_vec()));
    }
}
