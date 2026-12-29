//! Canonical set measurements, in metres and square metres. Overlapping and
//! duplicate components contribute once. Area and perimeter measure polygonal
//! support; length measures linear support. XYZ requires ground projection.
#[path = "measure_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod measure_step;
use measure_step as step;
#[path = "measure_w29_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod measure_w29_step;
use measure_w29_step::{direct_sum, open_vertices, piece_area, DirectSum, PieceArea};

use serde::{
    Deserialize,
    Serialize,
};

use crate::{
    arcs,
    geodesy,
    CoordinateFrame,
    Coords,
    Geometry,
    GeometryRefusal,
    GeometryWork,
    Pos,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
#[cfg_attr(feature = "bindings", derive(ts_rs::TS))]
pub enum Measurement {
    Area,
    Length,
    Perimeter,
}

/// Gauss–Legendre integral of `f` over `[start, end]`, one interval per
/// `step` of the variable.
fn integral(
    start: f64,
    end: f64,
    step: f64,
    work: &mut GeometryWork,
    f: impl Fn(f64) -> f64,
) -> Result<f64, GeometryRefusal> {
    let count = ((end - start).abs() / step).ceil().max(1.0) as usize;
    work.charge(count.saturating_mul(geodesy::GAUSS.len() * 2))?;
    let mut sum = 0.0;
    for k in 0..count {
        for (x, weight) in geodesy::GAUSS {
            let fraction = (k as f64 + (1.0 + x) / 2.0) / count as f64;
            sum += weight / (2.0 * count as f64) * f(start + (end - start) * fraction);
        }
    }
    Ok((end - start) * sum)
}

/// The auxiliary-sphere frame of the great elliptic arc p-q: unit start
/// vector, unit tangent there, and the arc's angle in radians.
pub(crate) fn arc_frame(p: Pos, q: Pos) -> Result<([f64; 3], [f64; 3], f64), GeometryRefusal> {
    let (dp, dq) = (arcs::direction(p), arcs::direction(q));
    let a = arcs::unit(dp);
    let normal = arcs::arc_normal(dp, dq);
    let length = libm::hypot(libm::hypot(normal[0], normal[1]), normal[2]);
    let along = crate::vector::dot(dp, dq);
    if length == 0.0 {
        if along >= 0.0 {
            return Ok((a, [0.0; 3], 0.0));
        }
        return Err(crate::invalid(
            "An edge joins antipodal vertices, which fix no unique arc",
        ));
    }
    let omega = libm::atan2(length, along);
    if omega == 0.0 {
        return Ok((a, [0.0; 3], 0.0));
    }
    let n = [normal[0] / length, normal[1] / length, normal[2] / length];
    let tangent = arcs::unit(crate::vector::cross(n, a));
    Ok((a, tangent, omega))
}

/// Length in metres of the great elliptic arc p-q: the ellipsoid's line
/// element along the arc's auxiliary-sphere parameter.
fn arc_length(p: Pos, q: Pos, work: &mut GeometryWork) -> Result<f64, GeometryRefusal> {
    let (a, t, omega) = arc_frame(p, q)?;
    if omega == 0.0 {
        return Ok(0.0);
    }
    let (major, minor) = (
        geodesy::SEMI_MAJOR_AXIS_METRES,
        geodesy::SEMI_MINOR_AXIS_METRES,
    );
    integral(0.0, omega, 2.0_f64.to_radians(), work, |sigma| {
        let (s, c) = (libm::sin(sigma), libm::cos(sigma));
        let du = [
            t[0] * c - a[0] * s,
            t[1] * c - a[1] * s,
            t[2] * c - a[2] * s,
        ];
        libm::hypot(major * libm::hypot(du[0], du[1]), minor * du[2])
    })
}

/// The turn between named meridians in (−180, 180] degrees. Away from a
/// pole only its magnitude is used, since the arc fixes the sign.
fn turn(p: Pos, q: Pos) -> f64 {
    let d = (q[0] - p[0]) % 360.0;
    if d > 180.0 {
        d - 360.0
    } else if d <= -180.0 {
        d + 360.0
    } else {
        d
    }
}

/// The zone area between the equator and latitude `phi` (radians) per
/// radian of longitude, in square metres: authalic on WGS84, R² sin φ on a
/// sphere frame.
pub(crate) fn zone_per_radian(frame: &CoordinateFrame, phi: f64) -> f64 {
    match frame.sphere_radius_m() {
        Some(radius) => radius * radius * libm::sin(phi),
        None => geodesy::zone_area_per_radian(phi),
    }
}

/// The area of a geographic frame's whole surface, in square metres.
pub(crate) fn surface_area(frame: &CoordinateFrame) -> f64 {
    4.0 * std::f64::consts::PI * zone_per_radian(frame, std::f64::consts::FRAC_PI_2)
}

/// The integral of the zone area along the arc p-q against longitude, in
/// square metres, and its longitude turn in degrees. The great elliptic and
/// great-circle edges are one longitude/latitude curve, so only the zone
/// area differs between the frames. An arc from or to a pole runs along a
/// meridian; an arc over a pole is two meridians joined by a half turn there.
pub(crate) fn arc_zone(frame: &CoordinateFrame, p: Pos, q: Pos, work: &mut GeometryWork) -> Result<(f64, f64), GeometryRefusal> {
    use crate::topology::{arc_turn, ArcTurn};

    work.charge(1)?;
    if step::pole_turn(p[1].abs() == 90.0, p[1] == q[1]) {
        // Two longitudes of one pole: the boundary turns there.
        let d = turn(p, q);
        return Ok((zone_per_radian(frame, p[1].to_radians()) * d.to_radians(), d));
    }
    if step::meridian(p[1].abs() == 90.0, q[1].abs() == 90.0) {
        return Ok((0.0, 0.0));
    }
    let (a, b) = (arcs::direction(p), arcs::direction(q));
    let d = match arc_turn(a, b, work)? {
        ArcTurn::Meridian => return Ok((0.0, 0.0)),
        ArcTurn::Pole(pole) => {
            return Ok((zone_per_radian(frame, pole.to_radians()) * std::f64::consts::PI, 180.0));
        },
        ArcTurn::East => turn(p, q).abs(),
        ArcTurn::West => -turn(p, q).abs(),
    };
    swept_zone(frame, a, b, p[0].to_radians(), d, work)
}

fn swept_zone(
    frame: &CoordinateFrame, a: arcs::Vector, b: arcs::Vector, start: f64, d: f64, work: &mut GeometryWork,
) -> Result<(f64, f64), GeometryRefusal> {
    // On the auxiliary sphere the arc's plane, normal n, gives
    // tan β = −(n_x cos λ + n_y sin λ) / n_z along it; tan φ = tan β / (1 − f).
    // Keep the product residuals as in arcs::arc_normal. Rounding both
    // products first can erase the nonzero longitude determinant.
    let minor = |x: f64, y: f64, z: f64, w: f64| {
        let zw = z * w;
        libm::fma(x, y, -zw) + libm::fma(-z, w, zw)
    };
    let n = [
        minor(a[1], b[2], a[2], b[1]),
        minor(a[2], b[0], a[0], b[2]),
        minor(a[0], b[1], a[1], b[0]),
    ];
    let zone = integral(
        start,
        start + d.to_radians(),
        2.0_f64.to_radians(),
        work,
        |lambda| {
            let tan_beta = -(n[0] * libm::cos(lambda) + n[1] * libm::sin(lambda)) / n[2];
            zone_per_radian(frame, libm::atan(tan_beta / (1.0 - geodesy::FLATTENING)))
        },
    )?;
    Ok((zone, d))
}

pub(crate) fn edge_length(
    p: Pos,
    q: Pos,
    geometry: &Geometry,
    work: &mut GeometryWork,
) -> Result<f64, GeometryRefusal> {
    work.charge(1)?;
    Ok(match &geometry.space.frame {
        CoordinateFrame::Cartesian { unit, .. } => {
            let largest = [p[0], p[1], q[0], q[1]]
                .into_iter()
                .fold(0.0_f64, |most, value| most.max(value.abs()));
            let (scale, unscale) = if largest > 1e300 { (0.25, 4.0) } else { (1.0, 1.0) };
            libm::hypot(q[0] * scale - p[0] * scale, q[1] * scale - p[1] * scale)
                * unit.metres_per_unit.get()
                * unscale
        },
        CoordinateFrame::Wgs84 => arc_length(p, q, work)?,
        // A great-circle edge is the sphere's geodesic.
        CoordinateFrame::Wgs84Sphere { radius_m } => radius_m.get() * crate::sphere::angle(p, q),
    })
}

pub(crate) fn ring_area(
    ring: &[Pos],
    geometry: &Geometry,
    work: &mut GeometryWork,
) -> Result<f64, GeometryRefusal> {
    work.charge(ring.len())?;
    Ok(match &geometry.space.frame {
        CoordinateFrame::Cartesian { unit, .. } => {
            let Some(origin) = ring.first() else {
                return Ok(0.0);
            };
            let area: f64 = ring
                .windows(2)
                .map(|edge| {
                    (edge[0][0] - origin[0]) * (edge[1][1] - origin[1])
                        - (edge[1][0] - origin[0]) * (edge[0][1] - origin[1])
                })
                .sum();
            area / 2.0 * unit.metres_per_unit.get() * unit.metres_per_unit.get()
        },
        frame @ (CoordinateFrame::Wgs84 | CoordinateFrame::Wgs84Sphere { .. }) => {
            geographic_area(frame, ring, work)?
        },
    })
}

fn geographic_area(frame: &CoordinateFrame, ring: &[Pos], work: &mut GeometryWork) -> Result<f64, GeometryRefusal> {
    // Each arc sweeps the authalic zone between the equator and its
    // path. The result is the area left of the ring up to a multiple
    // of the ellipsoid's, which callers reduce: a ring around a pole
    // adds half the ellipsoid, and a pole vertex turns the ring between
    // the meridians it arrives and leaves on.
    let mut zone = 0.0;
    let mut turned = 0.0;
    for edge in ring.windows(2) {
        let (swept, turn_degrees) = arc_zone(frame, edge[0], edge[1], work)?;
        zone += swept;
        turned += turn_degrees;
    }
    if step::closed_ring(ring.len(), ring.first() == ring.last()) {
        let open = &ring[..open_vertices(ring.len())];
        let n = open.len();
        for (i, vertex) in open.iter().enumerate() {
            let (before, after) = (open[step::previous(i, n)], open[step::following(i, n)]);
            if step::isolated_pole(vertex[1].abs() == 90.0, before[1].abs() == 90.0, after[1].abs() == 90.0) {
                let d = turn(before, after);
                zone += zone_per_radian(frame, vertex[1].to_radians()) * d.to_radians();
                turned += d;
            }
        }
        if (turned / 360.0).round() != 0.0 {
            zone -= surface_area(frame) / 2.0;
        }
    }
    Ok(-zone)
}

pub fn measure(
    geometry: &Geometry,
    measurement: Measurement,
    work: &mut GeometryWork,
) -> Result<f64, GeometryRefusal> {
    geometry.space.validate_kernel()?;
    if !geometry.space.is_ground() {
        return Err(crate::invalid(
            "Measurement requires explicit ground projection",
        ));
    }
    work.scoped(|work| {
        let mut west = false;
        let mut east = false;
        if step::inspect_seam(geometry.space.frame.is_geographic(), measurement == Measurement::Perimeter) {
            work.charge(geometry.position_count())?;
            geometry.for_each(|point| {
                (west, east) = step::seam_state(west, east, point[0] == -180.0, point[0] == 180.0);
            });
        }
        if step::use_boundary(
            matches!(geometry.coords, Coords::Collection(_)), measurement == Measurement::Length, west, east,
        ) {
            boundary_measure(geometry, measurement, work)
        } else {
            direct_measure(geometry, measurement, work)
        }
    })
}

fn boundary_measure(geometry: &Geometry, measurement: Measurement, work: &mut GeometryWork) -> Result<f64, GeometryRefusal> {
    use crate::topology::{
        visit_boundary,
        BoundaryDomain,
    };
    let mut sum = 0.0;
    let domain = if measurement == Measurement::Length {
        BoundaryDomain::Lines
    } else {
        BoundaryDomain::Areas
    };
    let mut exact_area = num_rational::BigRational::from_integer(0.into());
    visit_boundary(geometry, &[geometry], domain, work, &mut |piece, work| {
        if measurement == Measurement::Area {
            add_boundary_piece(geometry, work, piece, &mut exact_area, &mut sum)?;
        } else {
            sum += edge_length(piece.start, piece.end, geometry, work)?;
        }
        Ok(false)
    })?;
    if measurement == Measurement::Area {
        sum = boundary_area(geometry, work, &exact_area, sum)?;
    }
    finite(sum)
}

fn add_boundary_piece(
    geometry: &Geometry, work: &mut GeometryWork, piece: crate::topology::BoundaryPiece<'_>,
    exact_area: &mut num_rational::BigRational, sum: &mut f64,
) -> Result<(), GeometryRefusal> {
    let frame = &geometry.space.frame;
    let cartesian = !frame.is_geographic();
    let (a, b) = (piece.edge.start, piece.edge.end);
    let degrees = if cartesian { 0.0 } else { swept_degrees(&piece, work)? };
    match piece_area(cartesian, degrees == 0.0) {
        PieceArea::Exact => {
            // Every edge is visited in a scope of its own, which takes back
            // what this piece reserves. So the sum is reserved while it is
            // read and replaced, and no reservation outlives its piece.
            work.scoped(|work| {
                let mut held = crate::exact::bytes(exact_area);
                work.allocate(held)?;
                crate::topology::add_area(
                    exact_area,
                    &piece.twice_area,
                    piece.interior_left,
                    &mut held,
                    work,
                )
            })?;
        },
        // Meridian arcs contribute only through the separate polar sectors.
        PieceArea::Nothing => {},
        PieceArea::Arc => {
            let (zone, _) = swept_zone(frame, a, b, piece.start[0].to_radians(), degrees, work)?;
            *sum += if piece.interior_left { -zone } else { zone };
        },
    }
    Ok(())
}

/// The longitude that a piece of an arc sweeps, positive eastward.
/// At a cut, snap keeps atan2(y, x) even when latitude rounds to a pole.
/// Only the longitude interval changes. The parent fixes its sign and plane.
fn swept_degrees(
    piece: &crate::topology::BoundaryPiece<'_>, work: &mut GeometryWork,
) -> Result<f64, GeometryRefusal> {
    use crate::topology::{arc_turn, ArcTurn};

    Ok(match arc_turn(piece.edge.start, piece.edge.end, work)? {
        ArcTurn::East => turn(piece.start, piece.end).abs(),
        ArcTurn::West => -turn(piece.start, piece.end).abs(),
        ArcTurn::Meridian | ArcTurn::Pole(_) => 0.0,
    })
}

fn boundary_area(
    geometry: &Geometry, work: &mut GeometryWork, exact_area: &num_rational::BigRational, mut sum: f64,
) -> Result<f64, GeometryRefusal> {
    match &geometry.space.frame {
        CoordinateFrame::Cartesian { unit, .. } => {
            sum = crate::topology::area(exact_area, work)?
                * unit.metres_per_unit.get()
                * unit.metres_per_unit.get();
        },
        frame @ (CoordinateFrame::Wgs84 | CoordinateFrame::Wgs84Sphere { .. }) => {
            let poles = crate::topology::degrees_at_the_poles(geometry, work)?;
            sum += zone_per_radian(frame, std::f64::consts::FRAC_PI_2) * poles.to_radians();
            // Rounding alone takes it past either end.
            sum = sum.clamp(0.0, surface_area(frame));
        },
    }
    Ok(sum)
}

fn direct_measure(geometry: &Geometry, measurement: Measurement, work: &mut GeometryWork) -> Result<f64, GeometryRefusal> {
    work.allocate(step::scratch_bytes(geometry.position_count(), geometry.component_count()))?;
    let mut sum = 0.0;
    let cartesian = matches!(geometry.space.frame, CoordinateFrame::Cartesian { .. });
    match direct_sum(measurement == Measurement::Area, cartesian) {
        DirectSum::ExactArea => {
            let exact = crate::topology::polygon_area(geometry, work)?;
            sum = boundary_area(geometry, work, &exact, sum)?;
        },
        DirectSum::RingAreas => {
            // Outer rings run counterclockwise and holes clockwise, so the
            // signed areas add up to the region's, modulo the ellipsoid.
            let geographic = geometry.space.frame.is_geographic();
            for polygon in geometry.polygons() {
                let mut area = 0.0;
                for ring in polygon {
                    area += ring_area(&crate::arcs::without_seam_cuts(geographic, ring), geometry, work)?;
                }
                sum += area.rem_euclid(surface_area(&geometry.space.frame));
            }
        },
        DirectSum::Lines => {
            sum = line_measure(geometry, measurement, work)?;
        },
    }
    finite(sum)
}

fn line_measure(geometry: &Geometry, measurement: Measurement, work: &mut GeometryWork) -> Result<f64, GeometryRefusal> {
    let mut sum = 0.0;
    // A ring's cut along the antimeridian is interior, no perimeter.
    let geographic = geometry.space.frame.is_geographic();
    let lines: Vec<std::borrow::Cow<'_, [Pos]>> = if measurement == Measurement::Length {
        geometry.lines().into_iter().map(|line| std::borrow::Cow::Borrowed(&line[..])).collect()
    } else {
        geometry
            .polygons()
            .into_iter()
            .flatten()
            .map(|ring| crate::arcs::without_seam_cuts(geographic, ring))
            .collect()
    };
    for line in lines {
        for edge in line.windows(2) {
            sum += edge_length(edge[0], edge[1], geometry, work)?;
        }
    }
    Ok(sum)
}

/// A power of two under which sums and differences of `positions` stay finite:
/// 1, unless a coordinate comes near the end of binary64. Scaling by it is
/// exact for all coordinates that count beside such a one.
pub(crate) fn headroom(positions: impl Iterator<Item = Pos>) -> f64 {
    let largest = positions.flatten().fold(0.0_f64, |most, value| most.max(value.abs()));
    if largest > 1e300 { 1.0 / 18_446_744_073_709_551_616.0 } else { 1.0 }
}

fn finite(value: f64) -> Result<f64, GeometryRefusal> {
    crate::measurement_step::canonical_finite(value.to_bits())
        .map(f64::from_bits)
        .ok_or_else(|| crate::invalid("Measurement exceeds finite binary64"))
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::{
        GeometrySpace,
        Gv,
        LinearUnit,
        STANDARD,
    };

    #[test]
    fn measurements_and_operation_constants_have_one_finite_encoding() {
        use crate::operations::Finite;

        for value in [f64::MIN, -f64::from_bits(1), -0.0, 0.0, f64::from_bits(1), f64::MAX] {
            let expected = if value == 0.0 { 0 } else { value.to_bits() };
            assert_eq!(finite(value).map(f64::to_bits).ok(), Some(expected));
            assert_eq!(Finite::try_from(value).map(|x| x.get().to_bits()).ok(), Some(expected));
        }
        for value in [f64::INFINITY, f64::NEG_INFINITY, f64::NAN, -f64::NAN, f64::from_bits(u64::MAX)] {
            assert!(finite(value).is_err());
            assert!(Finite::try_from(value).is_err());
        }
    }

    #[test]
    fn measurements_preserve_units_empties_holes_and_union_reduction() -> anyhow::Result<()> {
        let space = GeometrySpace {
            segments: crate::SegmentModel::CoordinateLinear,
            frame: CoordinateFrame::Cartesian {
                name: "local".into(),
                unit: LinearUnit {
                    metres_per_unit: crate::Positive::new(2.0).map_err(anyhow::Error::msg)?,
                },
            },
            ..GeometrySpace::wgs84_xy()
        };
        let polygon = json!({"type":"Polygon", "coordinates":[[[0,0],[4,0],[4,4],[0,4],[0,0]],[[1,1],[1,3],[3,3],[3,1],[1,1]]]});
        let shape = crate::admit_geometry(&Gv::from(&polygon), &space, &STANDARD)?;
        assert_eq!(
            measure(&shape, Measurement::Area, &mut GeometryWork::default())?,
            48.0
        );
        assert_eq!(
            measure(&shape, Measurement::Perimeter, &mut GeometryWork::default())?,
            48.0
        );
        assert_eq!(
            measure(&shape, Measurement::Length, &mut GeometryWork::default())?,
            0.0
        );
        let collection = crate::admit_geometry(
            &Gv::from(&json!({"type":"GeometryCollection", "geometries":[polygon, polygon]})),
            &space,
            &STANDARD,
        )?;
        assert_eq!(
            measure(&collection, Measurement::Area, &mut GeometryWork::default())?,
            48.0
        );
        for kind in crate::Kind::ALL {
            let value = crate::geojson(kind, Gv::Array(vec![]));
            let empty = crate::admit_geometry(&value, &space, &STANDARD)?;
            for operation in [
                Measurement::Area,
                Measurement::Length,
                Measurement::Perimeter,
            ] {
                assert_eq!(
                    measure(&empty, operation, &mut GeometryWork::default())?,
                    0.0
                );
            }
        }
        assert!(measure(
            &shape,
            Measurement::Area,
            &mut GeometryWork::with_limits(0, 1024)
        )
        .is_err());
        Ok(())
    }

    /// A WGS84 polygon taken as given: rings keep their orientation.
    fn polygon(ring: &[[f64; 2]]) -> anyhow::Result<Geometry> {
        Ok(Geometry::new(
            crate::Kind::Polygon,
            Coords::Polygons(vec![vec![ring.to_vec()]]),
            GeometrySpace::wgs84_xy(),
        ))
    }

    #[test]
    fn near_half_turns_sweep_the_arc_without_adding_a_polar_sector() -> anyhow::Result<()> {
        let mut work = GeometryWork::default();
        let frame = CoordinateFrame::Wgs84;
        let tolerance = 1e-12 * surface_area(&frame);
        // The split vertex lies on the limiting arc. The second ring keeps both poles on its left.
        for (p, q, r, split, polar_degrees) in [
            ([180.0, 0.0], [-1e-14, 0.0], [-90.0, 45.0], [-90.0, 0.0], 0.0),
            ([180.0, 10.0], [-1e-14, 10.0], [-90.0, 60.0], [0.0, 90.0], 720.0),
            ([0.0, 10.0], [179.999_999_999_999_5, -10.0], [90.0, 45.0], [90.0, 0.0], 0.0),
        ] {
            let (zone, forward) = arc_zone(&frame, p, q, &mut work)?;
            let (back_zone, backward) = arc_zone(&frame, q, p, &mut work)?;
            assert!(forward > 0.0 && backward == -forward, "{p:?} {q:?} {forward} {backward}");
            assert!((zone + back_zone).abs() < tolerance, "{p:?} {q:?} {zone} {back_zone}");

            let expected = measure(&polygon(&[p, split, q, r, p])?, Measurement::Area, &mut work)?;
            let triangle = polygon(&[p, q, r, p])?;
            let direct = measure(&triangle, Measurement::Area, &mut work)?;
            let collection = Geometry::new(
                crate::Kind::GeometryCollection,
                Coords::Collection(vec![triangle]),
                GeometrySpace::wgs84_xy(),
            );
            assert_eq!(crate::topology::degrees_at_the_poles(&collection, &mut work)?, polar_degrees);
            let boundary = measure(&collection, Measurement::Area, &mut work)?;
            assert!((direct - expected).abs() < tolerance, "{p:?} {q:?} {direct} {expected}");
            assert!((boundary - direct).abs() < tolerance, "{p:?} {q:?} {boundary} {direct}");
        }
        Ok(())
    }

    #[test]
    fn a_cut_that_rounds_to_a_pole_keeps_the_parent_longitude_sweep() -> anyhow::Result<()> {
        let a = [[180.0, 10.0], [-1e-20, 10.0], [-90.0, 60.0], [180.0, 10.0]];
        let b = [[90.0, 80.0], [-90.0, 80.0], [0.0, 80.0], [90.0, 80.0]];
        let reflect = |mut ring: [[f64; 2]; 4]| {
            ring.reverse();
            ring.map(|[lon, lat]| [lon, -lat])
        };
        let tolerance = 1e-12 * surface_area(&CoordinateFrame::Wgs84);
        for (outer, cap) in [(a, b), (reflect(a), reflect(b))] {
            let mut work = GeometryWork::default();
            let outer = polygon(&outer)?;
            let cap = polygon(&cap)?;
            // In the limit the prime meridian bisects the cap, with its eastern half inside A.
            let expected = measure(&outer, Measurement::Area, &mut work)?
                + measure(&cap, Measurement::Area, &mut work)? / 2.0;
            let union = Geometry::new(
                crate::Kind::GeometryCollection,
                Coords::Collection(vec![outer, cap]),
                GeometrySpace::wgs84_xy(),
            );
            let area = measure(&union, Measurement::Area, &mut work)?;
            assert!((area - expected).abs() < tolerance, "{area} {expected}");
        }
        Ok(())
    }

    #[test]
    fn opposite_meridians_turn_at_the_pole_toward_which_the_arc_leaves() -> anyhow::Result<()> {
        let frame = CoordinateFrame::Wgs84;
        let quarter = surface_area(&frame) / 4.0;
        let mut work = GeometryWork::default();
        for (latitude, expected) in [(80.0, quarter), (-80.0, -quarter)] {
            let p = [10.0, latitude];
            let q = [-170.0, 70.0];
            for (a, b) in [(p, q), (q, p)] {
                assert_eq!(arc_zone(&frame, a, b, &mut work)?, (expected, 180.0));
            }
        }
        Ok(())
    }

    /// The area of a collection is that of its parts less what they share, and
    /// a turn of the whole shape changes nothing, within a millionth of a
    /// millionth of the ellipsoid.
    #[test]
    fn a_collection_has_the_area_of_its_parts_at_a_pole_and_in_every_turn() -> anyhow::Result<()> {
        type Rings<'a> = &'a [&'a [[f64; 2]]];
        let mut work = GeometryWork::default();
        let whole = surface_area(&CoordinateFrame::Wgs84);
        let north: &[[f64; 2]] = &[[0.0, 0.0], [90.0, 0.0], [0.0, 90.0], [0.0, 0.0]];
        let beside: &[[f64; 2]] = &[[45.0, 0.0], [135.0, 0.0], [0.0, 90.0], [45.0, 0.0]];
        let south: &[[f64; 2]] = &[[0.0, 0.0], [0.0, -90.0], [90.0, 0.0], [0.0, 0.0]];
        let cap: &[[f64; 2]] = &[[0.0, 80.0], [120.0, 81.0], [-120.0, 82.0], [0.0, 80.0]];
        let low: &[[f64; 2]] = &[[0.0, -80.0], [-120.0, -82.0], [120.0, -81.0], [0.0, -80.0]];
        let within: &[[f64; 2]] = &[[0.0, 88.0], [90.0, 88.0], [0.0, 90.0], [0.0, 88.0]];
        // One edge of this half passes over the pole.
        let half: &[[f64; 2]] = &[[0.0, 80.0], [90.0, 80.0], [180.0, 80.0], [0.0, 80.0]];
        let wide: &[[f64; 2]] = &[[170.0, 80.0], [-170.0, 80.0], [0.0, 90.0], [170.0, 80.0]];
        let narrow: &[[f64; 2]] = &[[0.0, 80.0], [10.0, 80.0], [0.0, 90.0], [0.0, 80.0]];
        // The parts of a collection, those whose areas add up to its own, and
        // the share of the ellipsoid that is known besides.
        let cases: &[(Rings<'_>, Rings<'_>, f64)] = &[
            (&[north], &[], 1.0 / 8.0),
            (&[north], &[north], 0.0),
            (&[north, south], &[], 1.0 / 4.0),
            (&[north, beside], &[], 3.0 / 16.0),
            (&[north, north], &[north], 0.0),
            (&[cap], &[cap], 0.0),
            (&[low], &[low], 0.0),
            (&[cap, low], &[cap, low], 0.0),
            (&[cap, within], &[cap], 0.0),
            (&[half], &[half], 0.0),
            (&[wide, narrow], &[wide, narrow], 0.0),
            (&[narrow, wide], &[wide, narrow], 0.0),
        ];
        for turn in [0.0, 45.0, 100.0, 180.0, -90.0] {
            let turned = |ring: &[[f64; 2]]| {
                let ring: Vec<[f64; 2]> = ring
                    .iter()
                    .map(|p| [(p[0] + turn + 180.0_f64).rem_euclid(360.0) - 180.0, p[1]])
                    .collect();
                polygon(&ring)
            };
            for (index, (parts, sum, share)) in cases.iter().enumerate() {
                let members = parts.iter().map(|ring| turned(ring)).collect::<anyhow::Result<Vec<_>>>()?;
                let together = Geometry::new(
                    crate::Kind::GeometryCollection,
                    Coords::Collection(members),
                    GeometrySpace::wgs84_xy(),
                );
                let mut expected = share * whole;
                for ring in *sum {
                    expected += measure(&polygon(ring)?, Measurement::Area, &mut work)?;
                }
                let area = measure(&together, Measurement::Area, &mut work)?;
                assert!((area - expected).abs() < 1e-12 * whole, "case {index}, turn {turn}: {area} {expected}");
            }
        }
        Ok(())
    }

    #[test]
    fn ellipsoidal_measurements_follow_great_elliptic_arcs() -> anyhow::Result<()> {
        let mut work = GeometryWork::default();
        // The octant bounded by the equator and two meridians is an eighth of
        // the ellipsoid; its perimeter is a quarter equator and two quarter
        // meridians.
        let octant = polygon(&[[0.0, 0.0], [90.0, 0.0], [0.0, 90.0], [0.0, 0.0]])?;
        let area = measure(&octant, Measurement::Area, &mut work)?;
        assert!(
            (area / (surface_area(&CoordinateFrame::Wgs84) / 8.0) - 1.0).abs() < 1e-12,
            "{area}"
        );
        let perimeter = measure(&octant, Measurement::Perimeter, &mut work)?;
        let expected = geodesy::SEMI_MAJOR_AXIS_METRES * std::f64::consts::FRAC_PI_2
            + 2.0 * geodesy::inverse(0.0, 0.0, 90.0, 0.0).s12;
        assert!(
            (perimeter - expected).abs() < 1e-6,
            "{perimeter} {expected}"
        );
        // The antimeridian is not a boundary: a triangle across it has the
        // area of its mirror across the prime meridian.
        let near = measure(
            &polygon(&[[-10.0, 0.0], [10.0, 0.0], [0.0, 80.0], [-10.0, 0.0]])?,
            Measurement::Area,
            &mut work,
        )?;
        let seam = measure(
            &polygon(&[[170.0, 0.0], [-170.0, 0.0], [180.0, 80.0], [170.0, 0.0]])?,
            Measurement::Area,
            &mut work,
        )?;
        assert!((near / seam - 1.0).abs() < 1e-12, "{near} {seam}");
        // A ring around the pole is the sum of the three triangles it makes
        // with the pole.
        let ring = [[0.0, 80.0], [120.0, 81.0], [-120.0, 82.0], [0.0, 80.0]];
        let cap = measure(&polygon(&ring)?, Measurement::Area, &mut work)?;
        let mut sectors = 0.0;
        for pair in ring.windows(2) {
            sectors += measure(
                &polygon(&[pair[0], pair[1], [0.0, 90.0], pair[0]])?,
                Measurement::Area,
                &mut work,
            )?;
        }
        assert!((cap / sectors - 1.0).abs() < 1e-12, "{cap} {sectors}");
        // An arc bulges poleward of the parallel through its ends.
        let line = Geometry::new(
            crate::Kind::LineString,
            Coords::Points(vec![[0.0, 60.0], [60.0, 60.0]]),
            GeometrySpace::wgs84_xy(),
        );
        let length = measure(&line, Measurement::Length, &mut work)?;
        let parallel = geodesy::prime_vertical_radius(60.0_f64.to_radians())
            * libm::cos(60.0_f64.to_radians())
            * 60.0_f64.to_radians();
        assert!(length < parallel, "{length} {parallel}");
        assert!(
            length >= geodesy::inverse(60.0, 0.0, 60.0, 60.0).s12,
            "{length}"
        );
        Ok(())
    }
    #[test]
    fn exact_union_measurements_keep_redundant_vertices_and_pole_caps() -> anyhow::Result<()> {
        let value = serde_json::from_str::<serde_json::Value>(
            r#"{"type":"GeometryCollection","geometries":[{"type":"Polygon","coordinates":[[[-0.6404053884684828,-1.577935657249855],[2.016411399101036,-0.18462142230901335],[0.8553162033170012,2.029392567332252],[-1.8015005842525176,0.6360783323914105],[-0.6404053884684828,-1.577935657249855]]]},{"type":"Polygon","coordinates":[[[-0.6404053884684828,-1.577935657249855],[0.6880030053162766,-0.8812785397794343],[2.016411399101036,-0.18462142230901335],[0.8553162033170012,2.029392567332252],[-1.8015005842525176,0.6360783323914105],[-0.6404053884684828,-1.577935657249855]]]}]}"#,
        )?;
        let space = GeometrySpace {
            segments: crate::SegmentModel::CoordinateLinear,
            frame: CoordinateFrame::Cartesian {
                name: "local".into(),
                unit: LinearUnit::metre(),
            },
            ..GeometrySpace::wgs84_xy()
        };
        let geometry = crate::admit_geometry(&Gv::from(&value), &space, &STANDARD)?;
        for (measurement, expected) in [(Measurement::Area, 7.5), (Measurement::Perimeter, 11.0)] {
            assert!(
                (measure(&geometry, measurement, &mut GeometryWork::default())? - expected).abs()
                    < 1e-6
            );
        }
        Ok(())
    }
    #[test]
    fn large_linear_measurement_uses_spatial_candidates() {
        let coordinates: Vec<_> = (0..8192)
            .map(|i| vec![i as f64 * 0.0001, (i % 2) as f64 * 0.0001])
            .collect();
        let reply = crate::binding::invoke(
            serde_json::json!({"operation":"measure","measurement":"length","value":{"type":"LineString","coordinates":coordinates},"declaration":{"space":GeometrySpace::wgs84_xy(),"size":"large"}}),
        );
        assert!(
            reply["value"].as_f64().is_some_and(|value| value > 0.0),
            "{reply}"
        );
    }

    #[test]
    fn nearly_antipodal_oblique_arcs_are_admitted_with_accurate_frames() -> anyhow::Result<()> {
        let mut work = GeometryWork::default();
        let space = GeometrySpace::wgs84_xy();
        for text in [
            "LINESTRING (45 0.1, -135 -0.09999999999999999)",
            "LINESTRING (45 45, -135 -44.99999999999999)",
        ] {
            let line = crate::wkt::decode_with_work(text, &space, &STANDARD, &mut work)?;
            let length = measure(&line, Measurement::Length, &mut work)?;
            assert!(
                length > 19_900_000.0 && length < 20_100_000.0,
                "{text}: {length}",
            );
        }
        assert!(arc_frame([45.0, 45.0], [-135.0, -45.0]).is_err());
        Ok(())
    }
}
