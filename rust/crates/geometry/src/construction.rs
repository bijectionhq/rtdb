//! Geodesic construction on the WGS84 ellipsoid. Coordinate output uses
//! binary64 directly; construction never introduces an implicit grid.
use crate::{
    geodesy,
    vector::{cross, dot},
    Coords,
    Geometry,
    GeometryRefusal,
    GeometrySpace,
    GeometryWork,
    Kind,
    Pos,
};

#[path = "construction_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod construction_step;
use construction_step as step;
#[path = "construction_w29_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod construction_w29_step;
use construction_w29_step::{self as form, Course};

pub fn destination(
    value: Geometry,
    bearing_degrees: f64,
    distance_m: f64,
    work: &mut GeometryWork,
) -> Result<Geometry, GeometryRefusal> {
    admit_destination(&value.space, bearing_degrees, distance_m)?;
    work.charge(1)?;
    match form::course_of(value.kind == Kind::Point, step::stays(value.is_empty(), distance_m)) {
        Course::Refused => return Err(crate::invalid("Destination requires a Point")),
        Course::Stays => return Ok(value),
        Course::Leaves => {}
    }
    let Coords::Point(origin) = value.coords else {
        return Err(crate::invalid("Destination requires a Point"));
    };
    let target = geodesy::direct(
        origin[1],
        origin[0],
        bearing_degrees.rem_euclid(360.0),
        distance_m,
    );
    work.allocate(form::answer_bytes(
        value.space.retained_bytes(),
        std::mem::size_of::<Geometry>(),
    ))?;
    Ok(Geometry::new(
        Kind::Point,
        Coords::Point([
            step::unsigned_zero(step::western_side(target.lon2)),
            step::unsigned_zero(target.lat2),
        ]),
        value.space,
    ))
}

fn admit_destination(space: &GeometrySpace, bearing_degrees: f64, distance_m: f64) -> Result<(), GeometryRefusal> {
    space.validate_kernel()?;
    if space.frame != crate::CoordinateFrame::Wgs84 || !space.is_ground() {
        return Err(crate::unsupported_space(
            "A spherical destination requires a WGS84 XY frame",
        ));
    }
    if !bearing_degrees.is_finite() {
        return Err(crate::invalid("Destination bearing must be finite degrees"));
    }
    if !distance_m.is_finite()
        || distance_m < 0.0
        || distance_m > crate::predicates::MAX_POINT_DISTANCE_METRES
    {
        return Err(crate::invalid(
            "Destination distance is zero to half a meridian",
        ));
    }
    Ok(())
}

/// Initial geodesic azimuth in degrees clockwise from true north, in
/// [0, 360); positions that name one place face north, also at a pole and
/// across the antimeridian. The inverse of `destination`.
pub fn initial_bearing(from: Pos, to: Pos) -> f64 {
    if crate::predicates::same_place(from, to) {
        return 0.0;
    }
    let degrees = geodesy::inverse(from[1], from[0], to[1], to[0]).azi1;
    step::within_turn((degrees + 360.0) % 360.0)
}

/// The local azimuthal equidistant frame centred on `centre`: metres east and
/// north along the WGS84 geodesics from it. Its inverse is `destination`
/// along the position's bearing; an antipodal position has no direction.
pub fn local_frame(
    space: &GeometrySpace,
    centre: Pos,
    positions: &[Pos],
    work: &mut GeometryWork,
) -> Result<Vec<Pos>, GeometryRefusal> {
    if !step::frames_locally(space.frame == crate::CoordinateFrame::Wgs84, space.is_ground()) {
        return Err(crate::invalid(
            "A local frame requires WGS84 ground coordinates",
        ));
    }
    crate::trajectory::validate_position(centre)?;
    work.allocate(form::frame_bytes(positions.len(), std::mem::size_of::<Pos>()))?;
    positions
        .iter()
        .map(|&position| framed(centre, position, work))
        .collect()
}

/// Metres east and north of `centre`.
fn framed(centre: Pos, position: Pos, work: &mut GeometryWork) -> Result<Pos, GeometryRefusal> {
    work.charge(4)?;
    crate::trajectory::validate_position(position)?;
    if form::is_same_place(position, centre) {
        return Ok([0.0, 0.0]);
    }
    let line = geodesy::inverse(centre[1], centre[0], position[1], position[0]);
    if step::lies_opposite(line.s12, crate::predicates::MAX_POINT_DISTANCE_METRES - 1e-3) {
        return Err(crate::invalid(
            "A position is antipodal to the frame centre",
        ));
    }
    let (sine, cosine) = (
        libm::sin(line.azi1.to_radians()),
        libm::cos(line.azi1.to_radians()),
    );
    Ok(form::east_and_north(line.s12, sine, cosine))
}

/// A cap holding a value and every arc between its positions. Its centre is
/// that of the smallest cap on the auxiliary sphere, which holds the arcs too
/// while it is smaller than a hemisphere; its radius is a times that cap's
/// angle, since a radian there spans at most a metres. An area with every
/// boundary in the cap lies in it, or has all that lies outside it; the
/// position opposite to the centre tells which. Typed outcomes
/// distinguish values no hemisphere holds and values with a single position.
#[derive(Clone, Debug, PartialEq, serde::Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum BoundingCap {
    Cap { centre: Pos, radius_m: f64 },
    Extent,
    Degenerate,
}

/// A cap of the unit sphere: its centre, and the cosine of its angle.
type UnitCap = ([f64; 3], f64);

pub fn bounding_cap(
    value: &Geometry,
    work: &mut GeometryWork,
) -> Result<BoundingCap, GeometryRefusal> {
    if !step::is_capped(value.space.frame.is_geographic(), value.space.is_ground()) {
        return Err(crate::invalid(
            "A bounding cap requires WGS84 or sphere ground coordinates",
        ));
    }
    // A sphere frame's cap lives on its own sphere, where caps smaller than
    // a hemisphere hold the great-circle arcs between their positions.
    let sphere = value.space.frame.sphere_radius_m();
    let points = shuffled_units(value, sphere.is_some(), work)?;
    if points.is_empty() {
        return Ok(BoundingCap::Degenerate);
    }
    let cap = smallest_cap(&points, work)?;
    if is_beyond(&cap, &points) {
        return Ok(BoundingCap::Extent);
    }
    let angle = widest_angle(&cap.0, &points);
    let centre = cap_position(cap.0, sphere.is_some());
    if step::is_too_wide(angle, std::f64::consts::FRAC_PI_2 * 0.99) || holds_outside(value, centre, work)? {
        return Ok(BoundingCap::Extent);
    }
    let scale = step::metres_per_radian(sphere, geodesy::SEMI_MAJOR_AXIS_METRES);
    Ok(cap_of(centre, scale * angle))
}

/// The positions of a value on the unit sphere.
/// A fixed multiplicative hash of position order makes Welzl deterministic.
fn shuffled_units(value: &Geometry, sphere: bool, work: &mut GeometryWork) -> Result<Vec<[f64; 3]>, GeometryRefusal> {
    work.allocate(step::projection_bytes(value.position_count()))?;
    let mut keyed = Vec::new();
    let mut index = 0u32;
    value.for_each(|p| {
        index = index.wrapping_add(1);
        keyed.push((index.wrapping_mul(0x9e37_79b1), unit_of(*p, sphere)));
    });
    work.charge(step::projection_steps(keyed.len()))?;
    keyed.sort_by_key(|(key, _)| *key);
    Ok(keyed.into_iter().map(|(_, v)| v).collect())
}

fn unit_of(position: Pos, sphere: bool) -> [f64; 3] {
    if sphere {
        crate::sphere::unit(position)
    } else {
        crate::arcs::unit(crate::arcs::direction(position))
    }
}

fn norm(v: [f64; 3]) -> [f64; 3] {
    form::in_units_of(v, dot(v, v).sqrt())
}

fn holds(cap: &UnitCap, p: &[f64; 3]) -> bool {
    step::holds(crate::vector::dot(*p, cap.0), cap.1)
}

fn cap_through_two(a: &[f64; 3], b: &[f64; 3]) -> UnitCap {
    let c = norm(form::between(*a, *b));
    (c, dot(*a, c))
}

fn cap_through_three(a: &[f64; 3], b: &[f64; 3], d: &[f64; 3]) -> UnitCap {
    let x = cross(form::leading(*a, *b), form::leading(*a, *d));
    if step::are_in_line(dot(x, x).sqrt()) {
        return [cap_through_two(a, d), cap_through_two(b, d)]
            .into_iter()
            .fold(cap_through_two(a, b), |m, k| if step::is_wider(m.1, k.1) { k } else { m });
    }
    let mut c = norm(x);
    if step::points_away(dot(c, *a)) {
        c = [-c[0], -c[1], -c[2]];
    }
    (c, dot(*a, c))
}

/// Welzl's smallest cap, whose three loops are this function and the two below.
#[allow(clippy::indexing_slicing, reason = "The points are not empty, and each index is below their number.")]
fn smallest_cap(points: &[[f64; 3]], work: &mut GeometryWork) -> Result<UnitCap, GeometryRefusal> {
    let mut cap = (points[0], 1.0);
    for i in 1..points.len() {
        work.charge(1)?;
        if !holds(&cap, &points[i]) {
            cap = cap_on_one(&points[..i], &points[i], work)?;
        }
    }
    Ok(cap)
}

/// The smallest cap of `points` that has `a` on its edge.
#[allow(clippy::indexing_slicing, reason = "Each index is below the number of the points.")]
fn cap_on_one(points: &[[f64; 3]], a: &[f64; 3], work: &mut GeometryWork) -> Result<UnitCap, GeometryRefusal> {
    let mut cap = (*a, 1.0);
    for j in 0..points.len() {
        work.charge(1)?;
        if !holds(&cap, &points[j]) {
            cap = cap_on_two(&points[..j], a, &points[j], work)?;
        }
    }
    Ok(cap)
}

/// The smallest cap of `points` that has `a` and `b` on its edge.
fn cap_on_two(points: &[[f64; 3]], a: &[f64; 3], b: &[f64; 3], work: &mut GeometryWork) -> Result<UnitCap, GeometryRefusal> {
    let mut cap = cap_through_two(a, b);
    for point in points {
        work.charge(1)?;
        if !holds(&cap, point) {
            cap = cap_through_three(a, b, point);
        }
    }
    Ok(cap)
}

/// Whether no cap smaller than a hemisphere holds the points.
fn is_beyond(cap: &UnitCap, points: &[[f64; 3]]) -> bool {
    step::is_unbounded(cap.1) || points.iter().any(|p| !holds(cap, p))
}

fn widest_angle(centre: &[f64; 3], points: &[[f64; 3]]) -> f64 {
    points
        .iter()
        .map(|p| {
            let c = crate::arcs::arc_normal(*p, *centre);
            libm::atan2(libm::hypot(libm::hypot(c[0], c[1]), c[2]), dot(*p, *centre))
        })
        .fold(0.0, f64::max)
}

fn cap_position(centre: [f64; 3], sphere: bool) -> Pos {
    if sphere {
        crate::sphere::position(centre)
    } else {
        crate::arcs::position(centre)
    }
}

/// Whether the value is an area that has all that lies outside the cap around `centre`.
fn holds_outside(value: &Geometry, centre: Pos, work: &mut GeometryWork) -> Result<bool, GeometryRefusal> {
    if !crate::predicates::is_area(value) {
        return Ok(false);
    }
    let opposite = Geometry::new(Kind::Point, Coords::Point([step::opposite_longitude(centre[0]), -centre[1]]), value.space.clone());
    crate::predicates::covered_by(&opposite, value, work)
}

fn cap_of(centre: Pos, radius_m: f64) -> BoundingCap {
    if step::has_radius(radius_m) {
        BoundingCap::Cap { centre, radius_m }
    } else {
        BoundingCap::Degenerate
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        operations::Finite,
        GeometryOperation,
        GeometrySpace,
    };

    #[test]
    fn cap_products_keep_axis_order_and_the_first_two_terms_round_together() {
        let a = [2.0, 3.0, 5.0];
        let b = [7.0, 11.0, 13.0];
        assert_eq!(cross(a, b), [-16.0, 9.0, 1.0]);
        assert_eq!(cross(b, a), [16.0, -9.0, -1.0]);
        assert_eq!(dot(a, b), 112.0);
        assert_eq!(dot([1e30, -1e30, 1.0], [1.0; 3]), 1.0);
        assert_eq!(step::metres_per_radian(Some(2.0), 3.0), 2.0);
        assert_eq!(step::metres_per_radian(None, 3.0), 3.0);
        assert_eq!(step::projection_steps(3), 12);
        assert_eq!(step::projection_bytes(3), 144);
        assert_eq!(step::projection_steps(usize::MAX / 4 + 1), usize::MAX);
        assert_eq!(step::projection_bytes(usize::MAX / 48 + 1), usize::MAX);
    }

    #[test]
    fn destination_obeys_ellipsoid_empty_and_zero_distance_contracts() -> anyhow::Result<()> {
        let space = GeometrySpace::wgs84_xy();
        let point = Geometry::new(Kind::Point, Coords::Point([0., 0.]), space.clone());
        // The equator is a geodesic of length a per radian of longitude.
        let op = GeometryOperation::Destination {
            bearing_degrees: Finite::try_from(90.).map_err(anyhow::Error::msg)?,
            distance_m: Finite::try_from(
                geodesy::SEMI_MAJOR_AXIS_METRES * std::f64::consts::FRAC_PI_2,
            )
            .map_err(anyhow::Error::msg)?,
        };
        let crate::operations::KernelResult::Geometry(result) =
            op.evaluate_pure(point, &mut GeometryWork::default())?
        else {
            unreachable!()
        };
        let Coords::Point(p) = result.coords else {
            unreachable!()
        };
        assert!((p[0] - 90.).abs() < 1e-12 && p[1].abs() < 1e-12);
        assert_eq!(result.space, space);
        let empty = Geometry::new(Kind::Point, Coords::Empty, space.clone());
        let crate::operations::KernelResult::Geometry(result) =
            op.evaluate_pure(empty.clone(), &mut GeometryWork::default())?
        else {
            unreachable!()
        };
        assert_eq!(result, empty);
        let exact = Geometry::new(
            Kind::Point,
            Coords::Point([0.1234567890123, 1.234567890123]),
            space,
        );
        assert_eq!(
            destination(exact.clone(), 0., 0., &mut GeometryWork::default())?,
            exact
        );
        assert!(destination(exact, 0., 1., &mut GeometryWork::with_limits(0, 1_000_000)).is_err());
        Ok(())
    }

    #[test]
    fn bearing_and_local_frame_invert_destination() -> anyhow::Result<()> {
        let space = GeometrySpace::wgs84_xy();
        for (from, to) in [
            ([1., 2.], [1., 2.]), ([-180., 0.], [180., 0.]), ([180., 7.], [-180., 7.]),
            ([0., 90.], [45., 90.]), ([10., -90.], [-120., -90.]),
        ] {
            assert_eq!(initial_bearing(from, to), 0., "{from:?} {to:?}");
        }
        assert!((initial_bearing([0., 0.], [1., 0.]) - 90.).abs() < 1e-12);
        assert!((initial_bearing([0., 0.], [0., -1.]) - 180.).abs() < 1e-12);
        let centre = [12.5, 41.9];
        let origin = Geometry::new(Kind::Point, Coords::Point(centre), space.clone());
        let target = destination(origin, 37., 25_000., &mut GeometryWork::default())?;
        let Coords::Point(target) = target.coords else {
            unreachable!()
        };
        assert!((initial_bearing(centre, target) - 37.).abs() < 1e-9);
        let [[x, y]] = local_frame(&space, centre, &[target], &mut GeometryWork::default())?[..]
        else {
            unreachable!()
        };
        assert!((libm::hypot(x, y) - 25_000.).abs() < 1e-6);
        assert!((libm::atan2(x, y).to_degrees() - 37.).abs() < 1e-9);
        assert_eq!(
            local_frame(&space, centre, &[centre], &mut GeometryWork::default())?,
            vec![[0., 0.]]
        );
        assert!(local_frame(
            &space,
            [0., 0.],
            &[[180., 0.]],
            &mut GeometryWork::default()
        )
        .is_err());
        Ok(())
    }

    #[test]
    fn bounding_cap_holds_every_segment_and_types_its_refusals() {
        let space = GeometrySpace::wgs84_xy();
        let line = Geometry::new(
            Kind::LineString,
            Coords::Points(vec![[0., 0.], [2., 0.], [1., 1.]]),
            space.clone(),
        );
        let BoundingCap::Cap { centre, radius_m } =
            bounding_cap(&line, &mut GeometryWork::default()).unwrap()
        else {
            panic!("expected a cap")
        };
        assert!(radius_m > geodesy::SEMI_MAJOR_AXIS_METRES * 1f64.to_radians() * 0.99);
        assert!(centre[0] > 0. && centre[0] < 2. && centre[1] >= 0. && centre[1] < 1.);
        let point = Geometry::new(Kind::Point, Coords::Point([3., 4.]), space.clone());
        assert_eq!(
            bounding_cap(&point, &mut GeometryWork::default()).unwrap(),
            BoundingCap::Degenerate
        );
        let spread = Geometry::new(
            Kind::MultiPoint,
            Coords::Points(vec![[0., 0.], [120., 0.], [-120., 0.]]),
            space,
        );
        assert_eq!(
            bounding_cap(&spread, &mut GeometryWork::default()).unwrap(),
            BoundingCap::Extent
        );
    }

    /// A ring that runs clockwise bounds the earth less what it goes round, and no hemisphere holds that.
    #[test]
    fn an_area_outside_its_ring_has_no_bounding_cap() {
        for (west, south) in [(0., 0.), (170., 40.), (-10., -80.)] {
            let mut ring = vec![[west, south], [west + 5., south], [west + 5., south + 5.], [west, south + 5.], [west, south]];
            for outside in [false, true] {
                let area = Geometry::new(Kind::Polygon, Coords::Lines(vec![ring.clone()]), GeometrySpace::wgs84_xy());
                let cap = bounding_cap(&area, &mut GeometryWork::default()).unwrap();
                assert_eq!(cap == BoundingCap::Extent, outside, "{west} {south}: {cap:?}");
                ring.reverse();
            }
        }
    }

    #[test]
    fn bounding_cap_keeps_sub_underflow_triangles_non_degenerate() {
        let triangle = Geometry::new(
            Kind::Polygon,
            Coords::Lines(vec![vec![[0.0, 0.0], [1e-161, 0.0], [0.0, 1e-161], [0.0, 0.0]]]),
            GeometrySpace::wgs84_xy(),
        );
        let cap = bounding_cap(&triangle, &mut GeometryWork::default()).unwrap();
        let BoundingCap::Cap { radius_m, .. } = cap else {
            panic!("expected non-degenerate cap, got {cap:?}")
        };
        assert!(radius_m > 0.0, "{radius_m}");
    }
}
