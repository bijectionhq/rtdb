//! The metric of a `wgs84_sphere` frame: WGS84 longitude and latitude read
//! on a sphere of radius R, geodetic latitude as spherical latitude.
//!
//! Its edges (`great_circle`) are the sphere's minor great-circle arcs, which
//! are its geodesics. The unit vector (cos φ cos λ, cos φ sin λ, sin φ) is the
//! auxiliary-sphere direction (cos λ, sin λ, (1 − f) tan φ) scaled along z and
//! normalised, and a positive linear map keeps planes through the centre and
//! the minor arcs between directions: a great-circle edge is the same
//! longitude/latitude curve as WGS84's great elliptic one. Topology is
//! therefore decided on the auxiliary sphere for both frames (`arcs`), and
//! only the metric here differs: lengths are R times an angle and areas R²
//! times a spherical excess.
#[path = "sphere_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod sphere_step;

use crate::{vector::dot, Pos};

/// The unit vector of a position on the sphere.
pub(crate) fn unit(p: Pos) -> [f64; 3] {
    let (sin_lon, cos_lon) = crate::geodesy::sincosd(p[0]);
    let lat = sphere_step::bounded(p[1] < -90.0, p[1] > 90.0, -90.0, p[1], 90.0);
    let (sin_lat, cos_lat) = crate::geodesy::sincosd(lat);
    [cos_lat * cos_lon, cos_lat * sin_lon, sin_lat]
}

/// Homogeneous direction on the sphere, keeping nearly antipodal planes exact before normalizing.
pub(crate) fn direction(p: Pos) -> [f64; 3] {
    let lat = sphere_step::bounded(p[1] < -90.0, p[1] > 90.0, -90.0, p[1], 90.0);
    if lat == 90.0 {
        return [0.0, 0.0, 1.0];
    }
    if lat == -90.0 {
        return [0.0, 0.0, -1.0];
    }
    let (sin_lon, cos_lon) = crate::geodesy::sincosd(p[0]);
    let (sin_lat, cos_lat) = crate::geodesy::sincosd(lat);
    [cos_lon + 0.0, sin_lon + 0.0, (sin_lat / cos_lat) + 0.0]
}

/// The position of a direction on the sphere, whatever its length.
pub(crate) fn position(v: [f64; 3]) -> Pos {
    [
        libm::atan2(v[1], v[0]).to_degrees(),
        libm::atan2(v[2], libm::hypot(v[0], v[1])).to_degrees(),
    ]
}

fn norm(a: [f64; 3]) -> f64 {
    libm::hypot(libm::hypot(a[0], a[1]), a[2])
}

/// The central angle between two directions, in radians, stable at every
/// separation.
pub(crate) fn angle_between(a: [f64; 3], b: [f64; 3]) -> f64 {
    libm::atan2(norm(crate::arcs::arc_normal(a, b)), dot(a, b))
}

/// The central angle between two positions, in radians.
pub(crate) fn angle(p: Pos, q: Pos) -> f64 {
    angle_between(direction(p), direction(q))
}

/// The inverse problem: the central angle from p to q in radians and the
/// forward azimuths at p and at q, in degrees clockwise from north.
pub(crate) fn inverse(p: Pos, q: Pos) -> (f64, f64, f64) {
    let (s1, c1) = crate::geodesy::sincosd(p[1]);
    let (s2, c2) = crate::geodesy::sincosd(q[1]);
    let (sd, cd) = crate::geodesy::sincosd(q[0] - p[0]);
    let azi1 = libm::atan2(sd * c2, c1 * s2 - s1 * c2 * cd).to_degrees();
    let azi2 = libm::atan2(sd * c1, -s1 * c2 + c1 * s2 * cd).to_degrees();
    (angle(p, q), azi1, azi2)
}

/// The direct problem: the position `sigma` radians from p along the great
/// circle leaving at `azimuth` degrees, and the forward azimuth there.
pub(crate) fn direct(p: Pos, azimuth: f64, sigma: f64) -> (Pos, f64) {
    let (s1, c1) = crate::geodesy::sincosd(p[1]);
    let (st, ct) = crate::geodesy::sincosd(azimuth);
    let (ss, cs) = (libm::sin(sigma), libm::cos(sigma));
    let y = st * ss;
    let x = c1 * cs - s1 * ss * ct;
    let z = s1 * cs + c1 * ss * ct;
    let lat = libm::atan2(z, libm::hypot(x, y)).to_degrees();
    let lat = sphere_step::bounded(lat < -90.0, lat > 90.0, -90.0, lat, 90.0);
    let raw_lon = p[0] + libm::atan2(y, x).to_degrees();
    let azi2 = libm::atan2(st * c1, c1 * cs * ct - s1 * ss).to_degrees();
    let mut lon = (raw_lon + 180.0).rem_euclid(360.0) - 180.0;
    if sphere_step::east_dateline(lon == -180.0, raw_lon > 0.0) {
        lon = 180.0;
    }
    ([lon + 0.0, lat + 0.0], azi2)
}

/// The angle, in radians, from p to the nearest point of the minor arc ab.
pub(crate) fn point_arc_angle(p: Pos, a: Pos, b: Pos) -> f64 {
    let (pv, av, bv) = (unit(p), unit(a), unit(b));
    let ends = angle_between(pv, av).min(angle_between(pv, bv));
    let (da, db) = (direction(a), direction(b));
    let n = crate::arcs::arc_normal(da, db);
    let length = norm(n);
    if !sphere_step::can_project(length == 0.0) {
        return ends;
    }
    let n = n.map(|x| x / length);
    // The foot of p on the arc's circle lies inside the arc when it is on
    // the inner side of both end planes.
    let d_n = dot(pv, n);
    let foot = sphere_step::axes().map(|i| pv[i] - d_n * n[i]);
    let foot_len = norm(foot);
    if !sphere_step::can_project(foot_len == 0.0) {
        return ends;
    }
    if sphere_step::between_planes(
        dot(crate::arcs::arc_normal(da, foot), n) >= 0.0,
        dot(crate::arcs::arc_normal(foot, db), n) >= 0.0,
    ) {
        let off = libm::atan2(d_n.abs(), foot_len);
        return off.min(ends);
    }
    ends
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Coords, Geometry, GeometrySpace, GeometryWork, Kind};

    #[test]
    fn point_arc_distance_survives_subnormal_normals_and_nearly_antipodal_oblique_arcs()
    -> Result<(), crate::GeometryRefusal> {
        let radius = 6_371_000.0;
        let space = GeometrySpace::wgs84_sphere(radius).expect("sphere");
        let mut work = GeometryWork::default();

        // Prime-meridian arc over the north pole with |a x b| ~ 1.7e-167 (whose square underflows).
        let line = Geometry::new(
            Kind::LineString,
            Coords::Points(vec![[0.0, 0.0], [180.0, 1e-165]]),
            space.clone(),
        );
        let on_arc = Geometry::new(Kind::Point, Coords::Point([0.0, 89.0]), space.clone());
        let off_arc = Geometry::new(Kind::Point, Coords::Point([90.0, 89.0]), space.clone());
        assert_eq!(crate::predicates::distance(&line, &on_arc, &mut work)?, 0.0);
        let off_dist = crate::predicates::distance(&line, &off_arc, &mut work)?;
        assert!((off_dist - 111_194.927).abs() < 100.0, "{off_dist}");

        // Orthogonal meridian arc over the north pole is 1 degree (~111,195 m) from POINT (0 89).
        let ortho = Geometry::new(
            Kind::LineString,
            Coords::Points(vec![[90.0, 0.0], [-90.0, 1e-165]]),
            space.clone(),
        );
        let ortho_dist = crate::predicates::distance(&ortho, &on_arc, &mut work)?;
        assert!((ortho_dist - 111_194.927).abs() < 100.0, "{ortho_dist}");

        // Oblique nearly-antipodal arcs keep exact plane normals without 45-degree rotation.
        for ends in [
            ([45.0, 0.1], [-135.0, -0.09999999999999999]),
            ([45.0, 45.0], [-135.0, -44.99999999999999]),
        ] {
            let dist = radius * point_arc_angle([0.0, 89.0], ends.0, ends.1);
            assert!((dist - 78_624.691).abs() < 100.0, "{ends:?}: {dist}");
        }
        Ok(())
    }

    #[test]
    fn point_arc_angle_preserves_precision_near_right_angle() {
        let got = point_arc_angle([45.0, 89.999_999_9], [0.0, 0.0], [90.0, 0.0]);
        let endpoint = angle([45.0, 89.999_999_9], [0.0, 0.0]);
        let expected = std::f64::consts::FRAC_PI_2 - (90.0 - 89.999_999_9_f64).to_radians();
        assert!((got - expected).abs() < 1e-14, "{got} vs {expected}");
        assert!(got < endpoint, "{got} vs {endpoint}");
    }
}
