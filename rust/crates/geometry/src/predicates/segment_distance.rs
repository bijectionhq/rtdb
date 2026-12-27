//! Distance between great elliptic arcs on the WGS84 ellipsoid. Arcs that
//! cross or touch are 0 apart. Otherwise the auxiliary sphere puts the
//! minimum at an end of one arc, so the distance is the least of four
//! point-to-arc distances. A point-to-arc distance starts from the point's
//! foot on the auxiliary sphere and is refined along the arc with Karney
//! geodesics. It is the ellipsoidal distance of two real points, so it never
//! understates, and the single minimum of the auxiliary-sphere distance along
//! the arc keeps the refinement in the right basin. A radian of
//! auxiliary-sphere angle spans at least b metres on the ellipsoid, which
//! bounds every distance below for pruning. Exhausting work refuses without
//! publishing an estimate.
#[path = "segment_distance_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod segment_distance_step;

use super::point_distance;
use segment_distance_step::{Place, Refinement};
use crate::{
    arcs,
    geodesy::{
        SEMI_MAJOR_AXIS_METRES,
        SEMI_MINOR_AXIS_METRES,
    },
    GeometryRefusal,
    GeometryWork,
    Pos,
};

/// Radius of the sphere on which coordinate rectangles are bounded, in
/// metres.
pub(crate) const R: f64 = SEMI_MAJOR_AXIS_METRES;
/// The ellipsoid's metric is at least its smallest radius of curvature times
/// the unit sphere's in geodetic coordinates.
pub(crate) const LOWER_SCALE: f64 = super::MIN_CURVATURE_RADIUS_METRES / R;
/// Work charged for one ellipsoidal point distance.
const GEODESIC_WORK: usize = 4;
/// Golden-section searches resolve an arc to this many metres.
const RESOLUTION_METRES: f64 = 1e-4;
const MAX_STEPS: usize = 96;
/// The part of an interval that a golden-section probe leaves on its far side.
const RATIO: f64 = 0.618_033_988_749_894_9;

/// A lower bound in metres for the `angle` that `arcs::nearest_on_arc` gives
/// for an arc of `arc` radians, with a margin for its rounding.
pub(crate) fn lower_bound(angle: f64, arc: f64) -> f64 {
    (SEMI_MINOR_AXIS_METRES * (angle - arcs::nearest_rounding(arc)) * (1.0 - 1e-12) - 1e-6).max(0.0)
}

/// The position `fraction` of the way along the geodesic from `a` to `b`.
pub(crate) fn geodesic_position(a: Pos, b: Pos, fraction: f64) -> Result<Pos, GeometryRefusal> {
    match segment_distance_step::geodesic_place(fraction, a == b) {
        None => Err(crate::invalid("Geodesic fraction must be in [0, 1]")),
        Some(Place::Start) => Ok(a),
        Some(Place::End) => Ok(b),
        Some(Place::Within) => inside_geodesic(a, b, fraction),
    }
}

/// The position `fraction` of the way along the geodesic between two ends that are not one point.
fn inside_geodesic(a: Pos, b: Pos, fraction: f64) -> Result<Pos, GeometryRefusal> {
    let line = crate::geodesy::inverse(a[1], a[0], b[1], b[0]);
    if segment_distance_step::is_antipodal(line.s12, super::MAX_POINT_DISTANCE_METRES - 1e-3) {
        return Err(crate::invalid(
            "Antipodal endpoints have no unique geodesic",
        ));
    }
    let point = crate::geodesy::direct(a[1], a[0], line.azi1, fraction * line.s12);
    Ok([point.lon2, point.lat2])
}

/// The position `fraction` of the way along the great elliptic arc from `a`
/// to `b`, by auxiliary-sphere angle; the ends are returned exactly.
pub(crate) fn arc_position(a: Pos, b: Pos, fraction: f64) -> Pos {
    match segment_distance_step::place_on(fraction) {
        Place::Start => a,
        Place::End => b,
        Place::Within => arcs::position(arcs::interpolate(
            arcs::direction(a),
            arcs::direction(b),
            fraction,
        )),
    }
}

/// The distance from `p` to the position `fraction` of the way along the arc a-b.
fn distance_at(
    p: Pos,
    (a, b): (Pos, Pos),
    fraction: f64,
    work: &mut GeometryWork,
) -> Result<f64, GeometryRefusal> {
    work.charge(GEODESIC_WORK)?;
    Ok(point_distance(p, arc_position(a, b, fraction)))
}

/// The distance from `p` to the great elliptic arc a-b, or `best` when the
/// arc cannot come nearer.
pub(crate) fn point_to_arc(
    p: Pos,
    a: Pos,
    b: Pos,
    best: f64,
    work: &mut GeometryWork,
) -> Result<f64, GeometryRefusal> {
    work.charge(1)?;
    let (pv, av, bv) = (arcs::direction(p), arcs::direction(a), arcs::direction(b));
    if av == bv {
        work.charge(GEODESIC_WORK)?;
        return Ok(best.min(point_distance(p, a)));
    }
    let (angle, along) = arcs::nearest_on_arc(pv, av, bv);
    let arc = arcs::angle(av, bv);
    if !crate::float::may_be_nearer(lower_bound(angle, arc), best) {
        return Ok(best);
    }
    // The distance along the arc has one minimum; golden-section search over
    // the whole arc finds it, and the auxiliary-sphere foot and the ends seed
    // the answer.
    let mut found = best.min(distance_at(p, (a, b), along, work)?);
    for end in [0.0, 1.0] {
        found = found.min(distance_at(p, (a, b), end, work)?);
    }
    golden_section(p, (a, b), SEMI_MAJOR_AXIS_METRES * arc, found, work)
}

/// The least of `found` and the distances from `p` that a golden-section search over the whole arc meets. The arc measures
/// `length` metres.
fn golden_section(
    p: Pos,
    ends: (Pos, Pos),
    length: f64,
    mut found: f64,
    work: &mut GeometryWork,
) -> Result<f64, GeometryRefusal> {
    let (mut lo, mut hi) = (0.0_f64, 1.0_f64);
    let mut c = segment_distance_step::lower_probe(lo, hi, RATIO);
    let mut d = segment_distance_step::upper_probe(lo, hi, RATIO);
    let (mut fc, mut fd) = (distance_at(p, ends, c, work)?, distance_at(p, ends, d, work)?);
    found = found.min(fc).min(fd);
    for _ in 0..MAX_STEPS {
        let left = segment_distance_step::left_to_search(lo, hi, length);
        match segment_distance_step::refine((lo, c, d, hi), (fc, fd), left, RESOLUTION_METRES) {
            Refinement::Resolved => break,
            Refinement::MeasureLower { interval, kept } => {
                (lo, hi) = interval;
                (d, fd) = kept;
                c = segment_distance_step::lower_probe(lo, hi, RATIO);
                fc = distance_at(p, ends, c, work)?;
                found = found.min(fc);
            }
            Refinement::MeasureUpper { interval, kept } => {
                (lo, hi) = interval;
                (c, fc) = kept;
                d = segment_distance_step::upper_probe(lo, hi, RATIO);
                fd = distance_at(p, ends, d, work)?;
                found = found.min(fd);
            }
        }
    }
    Ok(found)
}

/// Whether two great elliptic arcs share a point: a crossing, a shared
/// vertex, or a vertex of one on the other.
pub(crate) fn arcs_meet(
    a: (Pos, Pos),
    b: (Pos, Pos),
    work: &mut GeometryWork,
) -> Result<bool, GeometryRefusal> {
    let (a0, a1) = (arcs::direction(a.0), arcs::direction(a.1));
    let (b0, b1) = (arcs::direction(b.0), arcs::direction(b.1));
    if segment_distance_step::shares_vertex((a0 == b0, a0 == b1), (a1 == b0, a1 == b1)) {
        return Ok(true);
    }
    if segment_distance_step::crosses(arcs::crossing_sign(a0, a1, b0, b1, work)?) {
        return Ok(true);
    }
    for (p, (e, f)) in [
        (a0, (b0, b1)),
        (a1, (b0, b1)),
        (b0, (a0, a1)),
        (b1, (a0, a1)),
    ] {
        if e != f && arcs::on_arc(p, e, f, work)? {
            return Ok(true);
        }
    }
    Ok(false)
}

pub(super) fn segment_distance(
    a: (Pos, Pos),
    b: (Pos, Pos),
    mut best: f64,
    work: &mut GeometryWork,
) -> Result<f64, GeometryRefusal> {
    work.charge(1)?;
    if arcs_meet(a, b, work)? {
        return Ok(0.0);
    }
    // Disjoint arcs are nearest at an end of one of them.
    for (p, (e, f)) in [(a.0, b), (a.1, b), (b.0, a), (b.1, a)] {
        best = point_to_arc(p, e, f, best, work)?;
    }
    Ok(best)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn distance_bounds_bracket_refinement_even_near_a_half_turn() -> Result<(), GeometryRefusal> {
        let work = &mut GeometryWork::default();
        let space = crate::GeometrySpace::wgs84_xy();
        for [a, b] in [
            [[0.0, 0.0], [179.999_999_999_999_9, 0.0]],
            [[0.0, 10.0], [179.999_999_999_999_9, -10.0]],
            [[0.0, 45.0], [179.999_999, 45.0]],
            [[0.0, -45.0], [179.999_999, -45.0]],
            [[-32.5, 47.0], [147.499_999_999_999_9, -47.000_000_000_000_1]],
        ] {
            let quarter = arc_position(a, b, 0.25);
            let points = [quarter, [90.0, 0.0], [35.0, 15.0], [-60.0, -5.0], [0.0, 90.0], [0.0, -90.0]];
            let bounds = crate::predicates::point_arc_distance_bounds(&space, &points, [a, b], work)?;
            assert_eq!(bounds.len(), points.len());
            for (p, bound) in points.into_iter().zip(bounds) {
                let nearest = point_to_arc(p, a, b, f64::INFINITY, work)?;
                assert!(0.0 <= bound.lower && bound.lower <= nearest && nearest <= bound.upper, "{a:?} {b:?} {p:?}");
                assert!(bound.upper.is_finite());
                assert_eq!(point_to_arc(p, a, b, nearest + 0.01, work)?, nearest);
            }
            assert!(point_to_arc(quarter, a, b, 1.0, work)? < RESOLUTION_METRES);
        }
        Ok(())
    }

    #[test]
    fn refinement_stops_at_resolution_and_reuses_the_nearer_measurement() {
        let cuts = (0.0, 0.375, 0.625, 1.0);
        let step = |distances, left| segment_distance_step::refine(cuts, distances, left, RESOLUTION_METRES);
        assert!(matches!(step((7.0, 5.0), RESOLUTION_METRES), Refinement::Resolved));
        assert!(matches!(
            step((7.0, 5.0), 1.0),
            Refinement::MeasureUpper { interval: (0.375, 1.0), kept: (0.625, 5.0) },
        ));
        for distances in [(5.0, 7.0), (5.0, 5.0)] {
            assert!(matches!(
                step(distances, 1.0),
                Refinement::MeasureLower { interval: (0.0, 0.625), kept: (0.375, 5.0) },
            ));
        }
    }

    #[test]
    fn a_short_edge_that_is_nearer_than_the_best_is_measured() -> Result<(), GeometryRefusal> {
        let work = &mut GeometryWork::default();
        for (p, a, b) in [
            ([-36.633700366025, -23.699648016209], [-36.633710670459, -23.699655083412], [-36.633710374752, -23.699655431171]),
            ([-63.711266123941, 43.737377774854], [-63.711267014802, 43.737403550784], [-63.711267443499, 43.737403541186]),
            ([-67.834706475036, 24.161036387539], [-67.834714846913, 24.161024455564], [-67.834714488922, 24.16102425266]),
            ([-32.054475044839, -23.777557335769], [-32.054488119583, -23.777545882616], [-32.05448838821, -23.77754614507]),
        ] {
            let nearest = point_to_arc(p, a, b, f64::INFINITY, work)?;
            assert_eq!(point_to_arc(p, a, b, nearest + 0.01, work)?, nearest, "{p:?}");
        }
        Ok(())
    }
}
