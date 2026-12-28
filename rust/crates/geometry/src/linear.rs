//! Linear referencing kernels (`ST_LineInterpolatePoint` and
//! `ST_LineLocatePoint`) for Cartesian and geographic (WGS84 ellipsoid and
//! sphere) ground `LineString` geometries.
use crate::{
    arcs,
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
        CoordinateFrame::Wgs84 | CoordinateFrame::Wgs84Sphere { .. } => {
            arcs::position(arcs::interpolate(arcs::direction(a), arcs::direction(b), t))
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
    if !fraction.is_finite() || !(0.0..=1.0).contains(&fraction) {
        return Err(crate::invalid(
            "Line interpolation fraction must be between 0 and 1",
        ));
    }
    work.scoped(|work| {
        work.charge(1)?;
        if line.is_empty() {
            return Ok(Geometry::new(Kind::Point, Coords::Empty, line.space.clone()));
        }
        let Coords::Points(points) = &line.coords else {
            return Ok(Geometry::new(Kind::Point, Coords::Empty, line.space.clone()));
        };
        let (Some(&first), Some(&last)) = (points.first(), points.last()) else {
            return Ok(Geometry::new(Kind::Point, Coords::Empty, line.space.clone()));
        };
        if fraction == 0.0 {
            work.allocate(std::mem::size_of::<Geometry>())?;
            return Ok(Geometry::new(
                Kind::Point,
                Coords::Point(normalize_pos(first)),
                line.space.clone(),
            ));
        }
        if fraction == 1.0 {
            work.allocate(std::mem::size_of::<Geometry>())?;
            return Ok(Geometry::new(
                Kind::Point,
                Coords::Point(normalize_pos(last)),
                line.space.clone(),
            ));
        }
        let segments = points.len().saturating_sub(1);
        work.allocate(segments.saturating_mul(std::mem::size_of::<f64>()))?;
        let mut lengths = Vec::with_capacity(segments);
        let mut total = 0.0_f64;
        for pair in points.windows(2) {
            if let [a, b] = pair {
                let len = measure::edge_length(*a, *b, line, work)?;
                lengths.push(len);
                total += len;
            }
        }
        if !total.is_finite() {
            return Err(crate::invalid("Line length exceeds finite binary64"));
        }
        if total == 0.0 {
            work.allocate(std::mem::size_of::<Geometry>())?;
            return Ok(Geometry::new(
                Kind::Point,
                Coords::Point(normalize_pos(first)),
                line.space.clone(),
            ));
        }
        let target = fraction * total;
        let mut accumulated = 0.0_f64;
        for (pair, &seg_len) in points.windows(2).zip(&lengths) {
            let next = accumulated + seg_len;
            if target <= next && seg_len > 0.0
                && let [a, b] = pair
            {
                let local_t = ((target - accumulated) / seg_len).clamp(0.0, 1.0);
                let pos = interpolate_segment(&line.space, *a, *b, local_t);
                work.allocate(std::mem::size_of::<Geometry>())?;
                return Ok(Geometry::new(
                    Kind::Point,
                    Coords::Point(pos),
                    line.space.clone(),
                ));
            }
            accumulated = next;
        }
        work.allocate(std::mem::size_of::<Geometry>())?;
        Ok(Geometry::new(
            Kind::Point,
            Coords::Point(normalize_pos(last)),
            line.space.clone(),
        ))
    })
}

/// Returns the distance and local parameter `t ∈ [0.0, 1.0]` of the closest
/// point on segment `(a, b)` to `target`.
fn closest_on_segment(space: &GeometrySpace, target: Pos, a: Pos, b: Pos) -> (f64, f64) {
    match &space.frame {
        CoordinateFrame::Cartesian { .. } => {
            let dx = b[0] - a[0];
            let dy = b[1] - a[1];
            let seg_norm = libm::hypot(dx, dy);
            if seg_norm == 0.0 {
                return (libm::hypot(target[0] - a[0], target[1] - a[1]), 0.0);
            }
            let ux = dx / seg_norm;
            let uy = dy / seg_norm;
            let proj = ((target[0] - a[0]) * ux + (target[1] - a[1]) * uy).clamp(0.0, seg_norm);
            let local_t = (proj / seg_norm).clamp(0.0, 1.0);
            let foot = [a[0] + proj * ux, a[1] + proj * uy];
            (libm::hypot(target[0] - foot[0], target[1] - foot[1]), local_t)
        },
        CoordinateFrame::Wgs84 => {
            let (pt_dir, a_dir, b_dir) = (
                arcs::direction(target),
                arcs::direction(a),
                arcs::direction(b),
            );
            let (_, local_t) = arcs::nearest_on_arc(pt_dir, a_dir, b_dir);
            let foot = if local_t <= 0.0 {
                a
            } else if local_t >= 1.0 {
                b
            } else {
                arcs::position(arcs::interpolate(a_dir, b_dir, local_t))
            };
            let mut best_dist = predicates::point_distance(target, foot);
            let mut best_t = local_t.clamp(0.0, 1.0);
            let da = predicates::point_distance(target, a);
            if da < best_dist {
                best_dist = da;
                best_t = 0.0;
            }
            let db = predicates::point_distance(target, b);
            if db < best_dist {
                best_dist = db;
                best_t = 1.0;
            }
            (best_dist, best_t)
        },
        CoordinateFrame::Wgs84Sphere { .. } => {
            let (pv, av, bv) = (sphere::unit(target), sphere::unit(a), sphere::unit(b));
            let da = sphere::angle_between(pv, av);
            let db = sphere::angle_between(pv, bv);
            let (mut best_dist, mut best_t) = if da <= db { (da, 0.0) } else { (db, 1.0) };
            let n = vector::cross(av, bv);
            let n_len = libm::sqrt(vector::dot(n, n));
            let omega = sphere::angle_between(av, bv);
            if n_len > 0.0 && omega > 0.0 {
                let n = [n[0] / n_len, n[1] / n_len, n[2] / n_len];
                let d_n = vector::dot(pv, n);
                let foot = [pv[0] - d_n * n[0], pv[1] - d_n * n[1], pv[2] - d_n * n[2]];
                let foot_len = libm::sqrt(vector::dot(foot, foot));
                if foot_len > 0.0
                    && vector::dot(vector::cross(av, foot), n) >= 0.0
                    && vector::dot(vector::cross(foot, bv), n) >= 0.0
                {
                    let foot_unit = [foot[0] / foot_len, foot[1] / foot_len, foot[2] / foot_len];
                    let off = libm::asin(d_n.abs().min(1.0));
                    if off < best_dist {
                        best_dist = off;
                        best_t = (sphere::angle_between(av, foot_unit) / omega).clamp(0.0, 1.0);
                    }
                }
            }
            (best_dist, best_t)
        },
    }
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
        if line.is_empty() || point.is_empty() {
            return Ok(None);
        }
        let (Coords::Points(points), Coords::Point(target)) = (&line.coords, &point.coords) else {
            return Ok(None);
        };
        if points.len() < 2 {
            return Ok(Some(0.0));
        }
        let mut accumulated = 0.0_f64;
        let mut best_dist = f64::INFINITY;
        let mut best_along = 0.0_f64;
        for pair in points.windows(2) {
            if let [a, b] = pair {
                work.charge(2)?;
                let seg_len = measure::edge_length(*a, *b, line, work)?;
                let (dist, local_t) = closest_on_segment(&line.space, *target, *a, *b);
                if dist < best_dist {
                    best_dist = dist;
                    best_along = accumulated + local_t * seg_len;
                }
                accumulated += seg_len;
            }
        }
        if !accumulated.is_finite() {
            return Err(crate::invalid("Line length exceeds finite binary64"));
        }
        if accumulated == 0.0 {
            return Ok(Some(0.0));
        }
        Ok(Some(normalize_zero((best_along / accumulated).clamp(0.0, 1.0))))
    })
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
}
