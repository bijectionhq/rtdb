//! Linear referencing kernels (`ST_LineInterpolatePoint` and
//! `ST_LineLocatePoint`) for Cartesian and geographic (WGS84 ellipsoid and
//! sphere) ground `LineString` geometries.
use crate::{
    arcs,
    line_step::{self, End},
    measure,
    predicates,
    sphere,
    vector,
    CoordinateFrame,
    Coords,
    Geometry,
    GeometryRefusal,
    GeometrySpace,
    GeometryWork,
    Kind,
    Pos,
};

fn normalize_zero(v: f64) -> f64 {
    if v == 0.0 { 0.0 } else { v }
}

fn normalize_pos(p: Pos) -> Pos {
    [normalize_zero(p[0]), normalize_zero(p[1])]
}

fn interpolate_segment(space: &GeometrySpace, a: Pos, b: Pos, t: f64) -> Pos {
    if t <= 0.0 {
        return normalize_pos(a);
    }
    if t >= 1.0 {
        return normalize_pos(b);
    }
    let pos = match space.frame {
        CoordinateFrame::Cartesian { .. } => crate::point_along(a, b, t),
        CoordinateFrame::Wgs84 => {
            arcs::position(arcs::interpolate(arcs::direction(a), arcs::direction(b), t))
        },
        // The angle that a sphere's lengths follow is the one between its own
        // directions, not between the flattened auxiliary directions.
        CoordinateFrame::Wgs84Sphere { .. } => {
            sphere::position(arcs::interpolate(sphere::direction(a), sphere::direction(b), t))
        },
    };
    normalize_pos(pos)
}

/// Returns the `Point` at `fraction` (`0.0..=1.0`) of the total length of a
/// ground `LineString`, or `Point EMPTY` if the `LineString` is empty.
pub fn line_interpolate_point(
    line: &Geometry,
    fraction: f64,
    work: &mut GeometryWork,
) -> Result<Geometry, GeometryRefusal> {
    line.space.validate_kernel()?;
    if !line.space.is_ground() {
        return Err(crate::unsupported_space(
            "Line interpolation requires explicit ground projection",
        ));
    }
    if line.kind != Kind::LineString {
        return Err(crate::invalid("Line interpolation requires a LineString"));
    }
    if !line_step::is_fraction(fraction) {
        return Err(crate::invalid(
            "Line interpolation fraction must be between 0 and 1",
        ));
    }
    work.scoped(|work| {
        work.charge(1)?;
        match place_at(line, fraction, work)? {
            Some(place) => {
                work.allocate(std::mem::size_of::<Geometry>())?;
                Ok(Geometry::new(Kind::Point, Coords::Point(normalize_pos(place)), line.space.clone()))
            },
            None => Ok(Geometry::new(Kind::Point, Coords::Empty, line.space.clone())),
        }
    })
}

/// The place at a fraction of a line's length, unless the line is empty.
fn place_at(line: &Geometry, fraction: f64, work: &mut GeometryWork) -> Result<Option<Pos>, GeometryRefusal> {
    let Coords::Points(points) = &line.coords else { return Ok(None) };
    let (Some(&first), Some(&last)) = (points.first(), points.last()) else { return Ok(None) };
    match line_step::end_of(fraction) {
        End::First => Ok(Some(first)),
        End::Last => Ok(Some(last)),
        End::Between => place_between(line, points, (first, last), fraction, work).map(Some),
    }
}

/// The place at a fraction of a line's length. All places of a line without a length are its first one.
fn place_between(
    line: &Geometry,
    points: &[Pos],
    (first, last): (Pos, Pos),
    fraction: f64,
    work: &mut GeometryWork,
) -> Result<Pos, GeometryRefusal> {
    let segments = points.len().saturating_sub(1);
    work.allocate(segments.saturating_mul(std::mem::size_of::<f64>()))?;
    let mut lengths = Vec::with_capacity(segments);
    let mut total = 0.0_f64;
    for (a, b) in points.iter().zip(points.iter().skip(1)) {
        let length = measure::edge_length(*a, *b, line, work)?;
        lengths.push(length);
        total += length;
    }
    if !total.is_finite() {
        return Err(crate::invalid("Line length exceeds finite binary64"));
    }
    if total == 0.0 {
        return Ok(first);
    }
    Ok(place_along(&line.space, points, &lengths, fraction * total).unwrap_or(last))
}

/// The place at a length along a line, unless rounding puts it past the end.
fn place_along(space: &GeometrySpace, points: &[Pos], lengths: &[f64], target: f64) -> Option<Pos> {
    let mut accumulated = 0.0_f64;
    for ((a, b), &length) in points.iter().zip(points.iter().skip(1)).zip(lengths) {
        let next = accumulated + length;
        if line_step::lies_on(target, next, length) {
            let local_t = ((target - accumulated) / length).clamp(0.0, 1.0);
            return Some(interpolate_segment(space, *a, *b, local_t));
        }
        accumulated = next;
    }
    None
}

/// Returns the distance and local parameter `t ∈ [0.0, 1.0]` of the closest
/// point on segment `(a, b)` to `target`.
fn closest_on_segment(space: &GeometrySpace, target: Pos, a: Pos, b: Pos) -> (f64, f64) {
    match &space.frame {
        CoordinateFrame::Cartesian { .. } => closest_on_plane(target, a, b),
        CoordinateFrame::Wgs84 => closest_on_ellipsoid(target, a, b),
        CoordinateFrame::Wgs84Sphere { .. } => closest_on_sphere(target, a, b),
    }
}

fn closest_on_plane(target: Pos, a: Pos, b: Pos) -> (f64, f64) {
    let (dx, dy) = (b[0] - a[0], b[1] - a[1]);
    let seg_norm = libm::hypot(dx, dy);
    if seg_norm == 0.0 {
        return (libm::hypot(target[0] - a[0], target[1] - a[1]), 0.0);
    }
    let (ux, uy) = (dx / seg_norm, dy / seg_norm);
    let proj = ((target[0] - a[0]) * ux + (target[1] - a[1]) * uy).clamp(0.0, seg_norm);
    let local_t = (proj / seg_norm).clamp(0.0, 1.0);
    let foot = [a[0] + proj * ux, a[1] + proj * uy];
    (libm::hypot(target[0] - foot[0], target[1] - foot[1]), local_t)
}

fn closest_on_ellipsoid(target: Pos, a: Pos, b: Pos) -> (f64, f64) {
    let (a_dir, b_dir) = (arcs::direction(a), arcs::direction(b));
    let (_, local_t) = arcs::nearest_on_arc(arcs::direction(target), a_dir, b_dir);
    let foot = match line_step::end_of(local_t) {
        End::First => a,
        End::Last => b,
        End::Between => arcs::position(arcs::interpolate(a_dir, b_dir, local_t)),
    };
    let at_foot = (predicates::point_distance(target, foot), local_t.clamp(0.0, 1.0));
    let at_start = (predicates::point_distance(target, a), 0.0);
    let at_end = (predicates::point_distance(target, b), 1.0);
    line_step::nearer(line_step::nearer(at_foot, at_start), at_end)
}

fn closest_on_sphere(target: Pos, a: Pos, b: Pos) -> (f64, f64) {
    let (pv, da, db) = (sphere::unit(target), sphere::direction(a), sphere::direction(b));
    let ends = line_step::nearer(
        (sphere::angle_between(pv, da), 0.0),
        (sphere::angle_between(pv, db), 1.0),
    );
    match foot_on_arc(pv, da, db) {
        Some(foot) => line_step::nearer(ends, foot),
        None => ends,
    }
}

/// The angle from `p` to its foot on the great circle of an arc, and where on the arc the foot lies, if it does.
fn foot_on_arc(p: arcs::Vector, a: arcs::Vector, b: arcs::Vector) -> Option<(f64, f64)> {
    let n = arcs::arc_normal(a, b);
    let n_len = libm::hypot(libm::hypot(n[0], n[1]), n[2]);
    let omega = libm::atan2(n_len, vector::dot(a, b));
    if !(n_len > 0.0 && omega > 0.0) {
        return None;
    }
    let n = n.map(|v| v / n_len);
    let d_n = vector::dot(p, n);
    let foot = [p[0] - d_n * n[0], p[1] - d_n * n[1], p[2] - d_n * n[2]];
    let foot_len = libm::hypot(libm::hypot(foot[0], foot[1]), foot[2]);
    let past_start = vector::dot(arcs::arc_normal(a, foot), n) >= 0.0;
    let before_end = vector::dot(arcs::arc_normal(foot, b), n) >= 0.0;
    line_step::foot_counts(foot_len > 0.0, past_start, before_end).then(|| {
        let along = sphere::angle_between(a, foot.map(|v| v / foot_len));
        (libm::atan2(d_n.abs(), foot_len), (along / omega).clamp(0.0, 1.0))
    })
}

/// Returns the fraction in `[0.0, 1.0]` along `line` of the point closest to
/// `point`, or `None` if either operand is empty. Returns `Some(0.0)` for a
/// zero-length `LineString`.
pub fn line_locate_point(
    line: &Geometry,
    point: &Geometry,
    work: &mut GeometryWork,
) -> Result<Option<f64>, GeometryRefusal> {
    line.space.validate_kernel()?;
    if line.space != point.space || !line.space.is_ground() {
        return Err(crate::unsupported_space(
            "Line location requires matching ground coordinate spaces",
        ));
    }
    if line.kind != Kind::LineString {
        return Err(crate::invalid("Line location requires a LineString"));
    }
    if point.kind != Kind::Point {
        return Err(crate::invalid("Line location requires a Point"));
    }
    work.scoped(|work| {
        work.charge(1)?;
        match (&line.coords, &point.coords) {
            (Coords::Points(points), Coords::Point(target)) if !points.is_empty() => {
                locate(line, points, *target, work).map(Some)
            },
            _ => Ok(None),
        }
    })
}

/// A power of two under which the distance between any two of `positions` is finite. Distances are only compared, so one
/// scale for all of them suffices. A quarter is enough, and it keeps the length of a segment far shorter than the
/// distances, which a smaller scale rounds to zero. A geographic coordinate is never near the end of binary64.
fn distance_scale(positions: impl Iterator<Item = Pos>) -> f64 {
    let largest = positions.flatten().fold(0.0_f64, |most, value| most.max(value.abs()));
    if largest > 1e300 { 0.25 } else { 1.0 }
}

fn locate(
    line: &Geometry,
    points: &[Pos],
    target: Pos,
    work: &mut GeometryWork,
) -> Result<f64, GeometryRefusal> {
    work.charge(points.len())?;
    let scale = distance_scale(points.iter().copied().chain([target]));
    let scaled = |p: Pos| [p[0] * scale, p[1] * scale];
    let mut accumulated = 0.0_f64;
    let mut best = (f64::INFINITY, 0.0_f64);
    for (a, b) in points.iter().zip(points.iter().skip(1)) {
        work.charge(2)?;
        let length = measure::edge_length(*a, *b, line, work)?;
        let (distance, local_t) = closest_on_segment(&line.space, scaled(target), scaled(*a), scaled(*b));
        best = line_step::nearer(best, (distance, accumulated + local_t * length));
        accumulated += length;
    }
    if !accumulated.is_finite() {
        return Err(crate::invalid("Line length exceeds finite binary64"));
    }
    if accumulated == 0.0 {
        return Ok(0.0);
    }
    Ok(normalize_zero((best.1 / accumulated).clamp(0.0, 1.0)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{LinearUnit, SegmentModel};

    fn cartesian() -> GeometrySpace {
        GeometrySpace {
            frame: CoordinateFrame::Cartesian {
                name: "local".into(),
                unit: LinearUnit::metre(),
            },
            segments: SegmentModel::CoordinateLinear,
            ..GeometrySpace::wgs84_xy()
        }
    }

    #[test]
    fn linear_referencing_round_trips_on_cartesian_and_geographic_lines() -> Result<(), GeometryRefusal> {
        let mut work = GeometryWork::default();
        let cart = cartesian();

        let line = Geometry::new(
            Kind::LineString,
            Coords::Points(vec![[0.0, 0.0], [3.0, 0.0], [3.0, 4.0]]),
            cart.clone(),
        );
        // Total length is 7: fraction 3/7 lands at (3, 0), 5/7 at (3, 2).
        for (frac, expected) in [(0.0, [0.0, 0.0]), (3.0 / 7.0, [3.0, 0.0]), (5.0 / 7.0, [3.0, 2.0]), (1.0, [3.0, 4.0])] {
            let pt = line_interpolate_point(&line, frac, &mut work)?;
            let Coords::Point(p) = pt.coords else { panic!("expected point") };
            assert!((p[0] - expected[0]).abs() < 1e-12 && (p[1] - expected[1]).abs() < 1e-12, "{p:?}");
            let located = line_locate_point(&line, &pt, &mut work)?.expect("located");
            assert!((located - frac).abs() < 1e-12, "{located} vs {frac}");
        }

        // Off-line point projects onto closest segment.
        let off = Geometry::new(Kind::Point, Coords::Point([10.0, 2.0]), cart.clone());
        let loc = line_locate_point(&line, &off, &mut work)?.expect("off");
        assert!((loc - 5.0 / 7.0).abs() < 1e-12, "{loc}");

        // Empty handling and parameter refusals.
        let empty_line = Geometry::new(Kind::LineString, Coords::Empty, cart.clone());
        assert!(line_interpolate_point(&empty_line, 0.5, &mut work)?.is_empty());
        assert_eq!(line_locate_point(&empty_line, &off, &mut work)?, None);
        assert!(line_interpolate_point(&line, -0.1, &mut work).is_err());
        assert!(line_interpolate_point(&line, 1.1, &mut work).is_err());
        assert!(line_interpolate_point(&line, f64::NAN, &mut work).is_err());
        assert!(line_interpolate_point(&off, 0.5, &mut work).is_err());

        // Geographic WGS84 equator line: uniform longitude interpolation & location.
        let wgs84 = GeometrySpace::wgs84_xy();
        let eq = Geometry::new(
            Kind::LineString,
            Coords::Points(vec![[0.0, 0.0], [10.0, 0.0]]),
            wgs84.clone(),
        );
        let mid = line_interpolate_point(&eq, 0.25, &mut work)?;
        let Coords::Point(mp) = mid.coords else { panic!("expected point") };
        assert!((mp[0] - 2.5).abs() < 1e-9 && mp[1].abs() < 1e-9, "{mp:?}");
        let located = line_locate_point(&eq, &mid, &mut work)?.expect("wgs84 located");
        assert!((located - 0.25).abs() < 1e-9, "{located}");

        // Sphere space also works cleanly.
        let sphere = GeometrySpace::wgs84_sphere(6_371_000.0).expect("sphere");
        let s_eq = Geometry::new(
            Kind::LineString,
            Coords::Points(vec![[0.0, 0.0], [20.0, 0.0]]),
            sphere,
        );
        let s_mid = line_interpolate_point(&s_eq, 0.5, &mut work)?;
        let Coords::Point(sp) = s_mid.coords else { panic!("expected point") };
        assert!((sp[0] - 10.0).abs() < 1e-9 && sp[1].abs() < 1e-9, "{sp:?}");
        let s_loc = line_locate_point(&s_eq, &s_mid, &mut work)?.expect("sphere located");
        assert!((s_loc - 0.5).abs() < 1e-9, "{s_loc}");
        Ok(())
    }

    #[test]
    fn a_sphere_is_divided_by_its_own_angle() -> Result<(), GeometryRefusal> {
        let mut work = GeometryWork::default();
        let sphere = GeometrySpace::wgs84_sphere(6_371_000.0).expect("sphere");
        let line = |points: Vec<Pos>| Geometry::new(Kind::LineString, Coords::Points(points), sphere.clone());
        let meridian = line(vec![[0.0, 0.0], [0.0, 90.0]]);
        let middle = line_interpolate_point(&meridian, 0.5, &mut work)?;
        let Coords::Point(p) = middle.coords else { panic!("expected point") };
        assert!(p[0].abs() < 1e-12 && (p[1] - 45.0).abs() < 1e-12, "{p:?}");
        for path in [meridian, line(vec![[10.0, 20.0], [70.0, -35.0], [140.0, 60.0]])] {
            for fraction in [0.1, 0.25, 0.5, 0.9] {
                let point = line_interpolate_point(&path, fraction, &mut work)?;
                let located = line_locate_point(&path, &point, &mut work)?.expect("located");
                assert!((located - fraction).abs() < 1e-12, "{located} vs {fraction}");
            }
        }
        Ok(())
    }

    #[test]
    fn location_compares_distances_beyond_the_end_of_binary64() -> Result<(), GeometryRefusal> {
        let mut work = GeometryWork::default();
        let line = Geometry::new(
            Kind::LineString,
            Coords::Points(vec![[-1e308, 0.0], [-9e307, 0.0]]),
            cartesian(),
        );
        for (x, expected) in [(1e308, 1.0), (f64::MAX, 1.0), (-f64::MAX, 0.0)] {
            let point = Geometry::new(Kind::Point, Coords::Point([x, 0.0]), cartesian());
            assert_eq!(line_locate_point(&line, &point, &mut work)?, Some(expected), "{x}");
        }
        // The distant point must not scale the line away.
        let short = Geometry::new(Kind::LineString, Coords::Points(vec![[0.0, 0.0], [1e-305, 0.0]]), cartesian());
        for (x, expected) in [(1e308, 1.0), (-1e308, 0.0)] {
            let point = Geometry::new(Kind::Point, Coords::Point([x, 0.0]), cartesian());
            assert_eq!(line_locate_point(&short, &point, &mut work)?, Some(expected), "{x}");
        }
        Ok(())
    }

    #[test]
    fn nearly_antipodal_sphere_arcs_locate_poles_and_oblique_feet_accurately() -> Result<(), GeometryRefusal> {
        let mut work = GeometryWork::default();
        let sphere = GeometrySpace::wgs84_sphere(6_371_000.0).expect("sphere");
        let polar = Geometry::new(
            Kind::LineString,
            Coords::Points(vec![[0.0, 0.0], [180.0, 1e-165]]),
            sphere.clone(),
        );
        let pole = Geometry::new(Kind::Point, Coords::Point([0.0, 90.0]), sphere.clone());
        let located = line_locate_point(&polar, &pole, &mut work)?.expect("located");
        assert!((located - 0.5).abs() < 1e-9, "{located}");

        let oblique = Geometry::new(
            Kind::LineString,
            Coords::Points(vec![[45.0, 0.1], [-135.0, -0.09999999999999999]]),
            sphere,
        );
        let oblique_loc = line_locate_point(&oblique, &pole, &mut work)?.expect("oblique located");
        assert!((oblique_loc - 89.9 / 180.0).abs() < 1e-4, "{oblique_loc}");
        Ok(())
    }

    #[test]
    fn near_polar_sphere_points_locate_interior_foot_on_equatorial_arc() -> Result<(), GeometryRefusal> {
        let mut work = GeometryWork::default();
        let sphere = GeometrySpace::wgs84_sphere(6_371_000.0).expect("sphere");
        let equator = Geometry::new(
            Kind::LineString,
            Coords::Points(vec![[0.0, 0.0], [90.0, 0.0]]),
            sphere.clone(),
        );
        let mid = Geometry::new(Kind::Point, Coords::Point([45.0, 89.999_999_9]), sphere.clone());
        let mid_loc = line_locate_point(&equator, &mid, &mut work)?.expect("near-polar midpoint");
        assert!((mid_loc - 0.5).abs() < 1e-9, "{mid_loc}");

        let third = Geometry::new(Kind::Point, Coords::Point([30.0, 89.999_999]), sphere);
        let third_loc = line_locate_point(&equator, &third, &mut work)?.expect("near-polar third");
        assert!((third_loc - 1.0 / 3.0).abs() < 1e-6, "{third_loc}");
        Ok(())
    }
}
