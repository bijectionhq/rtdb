//! Convex hull kernel (`ST_ConvexHull`) for Cartesian and hemispherical
//! geographic (WGS84 ellipsoid and sphere) ground geometries.
//!
//! - Cartesian: exact Andrew's monotone chain using `arcs::exact_sign` on the
//!   homogeneous plane `[x, y, 1]`.
//! - Geographic: verifies open-hemisphere containment via `bounding_cap`,
//!   sorts by the exact gnomonic coordinates in a right-handed basis at the cap
//!   centre (`arcs::gnomonic_order`), and runs Andrew's monotone chain using
//!   exact 3D spherical determinants `arcs::exact_sign(v_o, v_a, v_b)`. For
//!   d ↦ (e1·d, e2·d) / c·d the 2D determinant of three projections is
//!   det(e1, e2, c) det(a, b, p) / ((c·a)(c·b)(c·p)), so on the open hemisphere
//!   of c the exact order and the exact turns agree.
use std::{cmp::Ordering, collections::BTreeSet};

use crate::{
    arcs::{self, Vector},
    construction::{bounding_cap, BoundingCap},
    hull_step::{self, Support},
    predicates,
    vector,
    Coords,
    Geometry,
    GeometryRefusal,
    GeometrySpace,
    GeometryWork,
    Kind,
    Pos,
    TierBound,
    LARGE,
};

fn normalize_pos(point: Pos) -> Pos {
    [
        if point[0] == 0.0 { 0.0 } else { point[0] },
        if point[1] == 0.0 { 0.0 } else { point[1] },
    ]
}

/// Computes the convex hull of an admitted ground geometry.
///
/// - Empty -> `GeometryCollection EMPTY`
/// - 1 unique point -> `Point`
/// - Collinear points -> `LineString`
/// - Non-collinear points -> CCW `Polygon`
/// - Geographic geometries not contained in an open hemisphere are refused.
pub fn convex_hull(
    value: &Geometry,
    work: &mut GeometryWork,
) -> Result<Geometry, GeometryRefusal> {
    value.space.validate_kernel()?;
    if !value.space.is_ground() {
        return Err(crate::unsupported_space(
            "ConvexHull requires explicit ground projection",
        ));
    }
    work.scoped(|work| {
        work.charge(value.component_count().saturating_add(value.position_count()))?;
        if value.is_empty() {
            return Ok(Geometry::new(
                Kind::GeometryCollection,
                Coords::Empty,
                value.space.clone(),
            ));
        }
        if value.space.frame.is_geographic() {
            spherical_hull(value, work)
        } else {
            cartesian_hull(value, work)
        }
    })
}

fn cartesian_hull(value: &Geometry, work: &mut GeometryWork) -> Result<Geometry, GeometryRefusal> {
    let count = value.position_count();
    work.allocate(count.saturating_mul(std::mem::size_of::<Pos>()))?;
    let mut points = Vec::with_capacity(count);
    value.for_each(|p| points.push(normalize_pos(*p)));
    work.charge(sort_work(points.len()))?;
    points.sort_unstable_by(|a, b| a[0].total_cmp(&b[0]).then_with(|| a[1].total_cmp(&b[1])));
    points.dedup();

    if points.len() <= 1 {
        return hull_geometry(&points, value.space.clone(), work);
    }
    let plane = |p: Pos| [p[0], p[1], 1.0];
    let ring = rounded_hull(&points, work, |a, b, c, work| arcs::exact_sign(plane(a), plane(b), plane(c), work))?;
    hull_geometry(&ring, value.space.clone(), work)
}

/// The work to sort so many points.
fn sort_work(count: usize) -> usize {
    let log = (usize::BITS - count.leading_zeros()) as usize;
    count.saturating_mul(log.max(1))
}

/// The hull of points that a sweep has sorted, counterclockwise and open: the chain below them, then the one above.
fn rounded_hull<T: Copy>(
    sorted: &[T],
    work: &mut GeometryWork,
    turn: impl Fn(T, T, T, &mut GeometryWork) -> Result<i8, GeometryRefusal>,
) -> Result<Vec<T>, GeometryRefusal> {
    let mut ring = half_hull(sorted.iter().copied(), work, &turn)?;
    let above = half_hull(sorted.iter().rev().copied(), work, &turn)?;
    work.allocate(above.len().saturating_mul(std::mem::size_of::<T>()))?;
    ring.extend(above);
    Ok(ring)
}

/// One chain of a hull, without its last point: the other chain starts there.
fn half_hull<T: Copy>(
    points: impl ExactSizeIterator<Item = T>,
    work: &mut GeometryWork,
    turn: impl Fn(T, T, T, &mut GeometryWork) -> Result<i8, GeometryRefusal>,
) -> Result<Vec<T>, GeometryRefusal> {
    work.allocate(points.len().saturating_mul(std::mem::size_of::<T>()))?;
    let mut chain = Vec::with_capacity(points.len());
    for point in points {
        while let [.., from, middle] = chain.as_slice()
            && !hull_step::keeps_middle(turn(*from, *middle, point, work)?)
        {
            chain.pop();
        }
        chain.push(point);
    }
    chain.pop();
    Ok(chain)
}

#[derive(Clone, Copy)]
struct SphericalVertex {
    pos: Pos,
    dir: Vector,
}

/// A right-handed basis: two axes of the tangent plane and its centre.
#[derive(Clone, Copy)]
struct GnomonicPlane {
    east: Vector,
    north: Vector,
    centre: Vector,
}

impl GnomonicPlane {
    /// The plane at `centre`, or None when rounding left no basis.
    fn at(centre: Vector, work: &mut GeometryWork) -> Result<Option<Self>, GeometryRefusal> {
        let reference = if centre[2].abs() < 0.9 { [0.0, 0.0, 1.0] } else { [1.0, 0.0, 0.0] };
        let east = arcs::unit(vector::cross(reference, centre));
        let north = vector::cross(centre, east);
        Ok(match arcs::exact_sign(east, north, centre, work)?.cmp(&0) {
            Ordering::Greater => Some(Self { east, north, centre }),
            Ordering::Less => Some(Self { east: north, north: east, centre }),
            Ordering::Equal => None,
        })
    }

    /// Whether a direction lies in front of the plane. The bound is far above the rounding of the height, so its exact
    /// value is positive too.
    fn faces(&self, dir: Vector) -> bool {
        let height = vector::dot(arcs::unit(dir), self.centre);
        hull_step::is_in_front(height.is_finite(), height <= 1e-6)
    }

    /// The exact order of two directions by their projections, east first.
    fn compare(&self, a: Vector, b: Vector, work: &mut GeometryWork) -> Result<Ordering, GeometryRefusal> {
        let order = arcs::gnomonic_order(self.east, self.centre, a, b, work)?;
        if order != Ordering::Equal {
            return Ok(order);
        }
        arcs::gnomonic_order(self.north, self.centre, a, b, work)
    }

    /// Merge sort, since the order charges work and can refuse, which no
    /// comparator of a standard sort may do.
    fn sort(
        &self, mut points: Vec<SphericalVertex>, work: &mut GeometryWork,
    ) -> Result<Vec<SphericalVertex>, GeometryRefusal> {
        work.allocate(points.len().saturating_mul(std::mem::size_of::<SphericalVertex>()))?;
        let mut merged = Vec::with_capacity(points.len());
        let mut width = 1usize;
        while width < points.len() {
            merged.clear();
            for run in points.chunks(width.saturating_mul(2)) {
                let (mut left, mut right) = run.split_at(width.min(run.len()));
                while let ([first, left_rest @ ..], [second, right_rest @ ..]) = (left, right) {
                    if self.compare(first.dir, second.dir, work)? == Ordering::Greater {
                        merged.push(*second);
                        right = right_rest;
                    } else {
                        merged.push(*first);
                        left = left_rest;
                    }
                }
                merged.extend_from_slice(left);
                merged.extend_from_slice(right);
            }
            std::mem::swap(&mut points, &mut merged);
            width = width.saturating_mul(2);
        }
        Ok(points)
    }
}

fn non_hemispherical() -> GeometryRefusal {
    crate::invalid("Spherical convex hull requires a geometry contained in an open hemisphere")
}

/// The distinct vertices of a geometry in the order that it holds them. Two names of one place are one vertex.
fn distinct_vertices(value: &Geometry, work: &mut GeometryWork) -> Result<Vec<(Pos, Vector)>, GeometryRefusal> {
    let count = value.position_count();
    work.allocate(count.saturating_mul(std::mem::size_of::<(Pos, Vector)>() + 32))?;
    let mut seen: BTreeSet<[u64; 3]> = BTreeSet::new();
    let mut unique = Vec::new();
    value.for_each(|p| {
        let pos = normalize_pos(*p);
        let dir = arcs::direction(pos);
        if seen.insert(arcs::vertex_key(dir)) {
            unique.push((pos, dir));
        }
    });
    Ok(unique)
}

fn spherical_hull(value: &Geometry, work: &mut GeometryWork) -> Result<Geometry, GeometryRefusal> {
    let unique = distinct_vertices(value, work)?;
    match (hull_step::support(unique.len(), predicates::is_area(value)), unique.as_slice()) {
        (Support::Segment, [first, second]) => segment_hull(value, *first, *second, work),
        (Support::Cap, _) => capped_hull(value, unique, work),
        (Support::Nothing | Support::Point | Support::Segment, _) => single_hull(value, &unique, work),
    }
}

/// The hull of vertices that are all one place.
fn single_hull(
    value: &Geometry,
    unique: &[(Pos, Vector)],
    work: &mut GeometryWork,
) -> Result<Geometry, GeometryRefusal> {
    match unique.first() {
        Some(&(pos, _)) => hull_geometry(&[pos], value.space.clone(), work),
        None => Ok(Geometry::new(Kind::GeometryCollection, Coords::Empty, value.space.clone())),
    }
}

fn segment_hull(
    value: &Geometry,
    first: (Pos, Vector),
    second: (Pos, Vector),
    work: &mut GeometryWork,
) -> Result<Geometry, GeometryRefusal> {
    if arcs::antipodal_vertices(first.1, second.1, work)? {
        return Err(non_hemispherical());
    }
    hull_geometry(&[first.0, second.0], value.space.clone(), work)
}

fn capped_hull(
    value: &Geometry,
    unique: Vec<(Pos, Vector)>,
    work: &mut GeometryWork,
) -> Result<Geometry, GeometryRefusal> {
    let centre = match bounding_cap(value, work)? {
        BoundingCap::Degenerate => match unique.first() {
            Some(&(pos, _)) if unique.len() >= 3 => pos,
            _ => return single_hull(value, &unique, work),
        },
        BoundingCap::Extent => return Err(non_hemispherical()),
        BoundingCap::Cap { centre, .. } => centre,
    };
    let Some(plane) = GnomonicPlane::at(arcs::unit(arcs::direction(centre)), work)? else {
        return Err(non_hemispherical());
    };
    work.allocate(unique.len().saturating_mul(std::mem::size_of::<SphericalVertex>()))?;
    let mut projected = Vec::with_capacity(unique.len());
    for (pos, dir) in unique {
        work.charge(1)?;
        if !plane.faces(dir) {
            return Err(non_hemispherical());
        }
        projected.push(SphericalVertex { pos, dir });
    }
    let projected = plane.sort(projected, work)?;
    let ring = rounded_hull(&projected, work, |a, b, c, work| arcs::exact_sign(a.dir, b.dir, c.dir, work))?;
    work.allocate(ring.len().saturating_mul(std::mem::size_of::<Pos>()))?;
    let ring: Vec<Pos> = ring.into_iter().map(|v| v.pos).collect();
    hull_geometry(&ring, value.space.clone(), work)
}

fn hull_geometry(
    vertices: &[Pos],
    space: GeometrySpace,
    work: &mut GeometryWork,
) -> Result<Geometry, GeometryRefusal> {
    let result = match vertices {
        [] => Geometry::new(Kind::GeometryCollection, Coords::Empty, space),
        [only] => Geometry::new(Kind::Point, Coords::Point(*only), space),
        [first, second] => Geometry::new(
            Kind::LineString,
            Coords::Points(vec![*first, *second]),
            space,
        ),
        ring => {
            // No tier admits a longer ring, so the hull could not be read back.
            if ring.len() >= LARGE.ring_coordinates {
                return Err(LARGE.over(
                    format!("a convex hull of {} vertices, at most {} positions in a ring", ring.len(), LARGE.ring_coordinates),
                    TierBound::Array,
                ));
            }
            let mut closed = Vec::with_capacity(ring.len() + 1);
            closed.extend_from_slice(ring);
            if let Some(&first) = ring.first() {
                closed.push(first);
            }
            Geometry::new(Kind::Polygon, Coords::Lines(vec![closed]), space)
        },
    };
    work.allocate(result.retained_bytes())?;
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        measure::{measure, Measurement},
        predicates::covered_by,
        CoordinateFrame, GeometryRefusalCode, Gv, LinearUnit, SegmentModel,
    };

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
    fn cartesian_convex_hull_handles_empty_point_collinear_and_concave_shapes() -> Result<(), GeometryRefusal> {
        let mut work = GeometryWork::default();
        let cart = cartesian();

        // Empty -> GeometryCollection EMPTY.
        let empty = Geometry::new(Kind::MultiPoint, Coords::Empty, cart.clone());
        let h_empty = convex_hull(&empty, &mut work)?;
        assert_eq!(h_empty.kind, Kind::GeometryCollection);
        assert!(h_empty.is_empty());

        // Single unique point (duplicated) -> Point.
        let single = crate::wkt::decode_with_work(
            "MULTIPOINT ((2 3), (2 3))",
            &cart,
            &crate::STANDARD,
            &mut work,
        )?;
        let h_single = convex_hull(&single, &mut work)?;
        assert_eq!(h_single.kind, Kind::Point);
        assert_eq!(h_single.coords, Coords::Point([2.0, 3.0]));

        // Collinear points -> 2-point LineString.
        let col = crate::wkt::decode_with_work(
            "MULTIPOINT ((0 0), (1 1), (2 2), (5 5))",
            &cart,
            &crate::STANDARD,
            &mut work,
        )?;
        let h_col = convex_hull(&col, &mut work)?;
        assert_eq!(h_col.kind, Kind::LineString);
        assert_eq!(h_col.coords, Coords::Points(vec![[0.0, 0.0], [5.0, 5.0]]));

        // Concave U-shape -> convex square of area 16, admitted cleanly.
        let u = crate::wkt::decode_with_work(
            "POLYGON ((0 0, 4 0, 4 4, 3 4, 3 1, 1 1, 1 4, 0 4, 0 0))",
            &cart,
            &crate::STANDARD,
            &mut work,
        )?;
        let h_u = convex_hull(&u, &mut work)?;
        assert_eq!(h_u.kind, Kind::Polygon);
        assert!((measure(&h_u, Measurement::Area, &mut work)? - 16.0).abs() < 1e-12);
        let val: serde_json::Value = serde_json::from_str(&h_u.js_json()).expect("json");
        crate::admit_geometry(&Gv::from(&val), &cart, &LARGE)?;
        Ok(())
    }

    #[test]
    fn spherical_convex_hull_keeps_the_ends_of_every_meridian() -> Result<(), GeometryRefusal> {
        let wgs84 = GeometrySpace::wgs84_xy();
        let hull_of = |points: &[Pos], work: &mut GeometryWork| {
            let input = Geometry::new(
                Kind::MultiPoint,
                Coords::MultiPoint(points.iter().copied().map(Some).collect()),
                wgs84.clone(),
            );
            let hull = convex_hull(&input, work)?;
            assert!(covered_by(&input, &hull, work)?, "{points:?} left {:?}", hull.coords);
            Ok::<_, GeometryRefusal>(hull)
        };
        for lon in [10.0, 17.0, 37.0, 123.0, -77.0, 180.0] {
            let mut work = GeometryWork::default();
            let (south, middle, north) = ([lon, -10.0], [lon, 0.0], [lon, 10.0]);
            for points in [[south, middle, north], [middle, north, south], [north, south, middle]] {
                let hull = hull_of(&points, &mut work)?;
                assert_eq!(hull.kind, Kind::LineString, "{lon}");
                let Coords::Points(ends) = &hull.coords else { panic!("expected a line") };
                assert!(ends.len() == 2 && ends.contains(&south) && ends.contains(&north), "{ends:?}");
            }
            let beside = [if lon == 180.0 { -179.0 } else { lon + 1.0 }, 0.0];
            let hull = hull_of(&[south, middle, north, beside], &mut work)?;
            let Coords::Lines(rings) = &hull.coords else { panic!("expected a polygon") };
            assert_eq!(rings[0].len(), 4, "{lon}: {rings:?}");
            assert!([south, north, beside].iter().all(|corner| rings[0].contains(corner)), "{rings:?}");
        }
        Ok(())
    }

    #[test]
    fn a_hull_longer_than_an_admissible_ring_is_refused() -> Result<(), GeometryRefusal> {
        let mut work = GeometryWork::default();
        let ring = |count: usize| (0..count).map(|i| [i as f64, (i * i) as f64]).collect::<Vec<Pos>>();
        let longest = hull_geometry(&ring(LARGE.ring_coordinates - 1), cartesian(), &mut work)?;
        assert_eq!(longest.position_count(), LARGE.ring_coordinates);
        let refused = hull_geometry(&ring(LARGE.ring_coordinates), cartesian(), &mut work)
            .expect_err("a longer ring");
        assert_eq!(refused.code, GeometryRefusalCode::SpatialWorkLimit);
        Ok(())
    }

    #[test]
    fn spherical_convex_hull_covers_antimeridian_and_refuses_non_hemispherical() -> Result<(), GeometryRefusal> {
        let mut work = GeometryWork::default();
        let wgs84 = GeometrySpace::wgs84_xy();

        // Points across the antimeridian + interior point -> CCW convex polygon covering all inputs.
        let seam = crate::wkt::decode_with_work(
            "MULTIPOINT ((178 -2), (-178 -2), (-178 2), (178 2), (180 0))",
            &wgs84,
            &crate::STANDARD,
            &mut work,
        )?;
        let hull = convex_hull(&seam, &mut work)?;
        assert_eq!(hull.kind, Kind::Polygon);
        assert_eq!(hull.position_count(), 5);
        assert!(covered_by(&seam, &hull, &mut work)?);
        let val: serde_json::Value = serde_json::from_str(&hull.js_json()).expect("json");
        crate::admit_geometry(&Gv::from(&val), &wgs84, &LARGE)?;

        // Collinear equatorial points -> LineString.
        let eq = crate::wkt::decode_with_work(
            "MULTIPOINT ((0 0), (10 0), (20 0))",
            &wgs84,
            &crate::STANDARD,
            &mut work,
        )?;
        let h_eq = convex_hull(&eq, &mut work)?;
        assert_eq!(h_eq.kind, Kind::LineString);
        assert!(covered_by(&eq, &h_eq, &mut work)?);

        // Non-hemispherical points (equatorial triple 120° apart) -> refused cleanly.
        let global = crate::wkt::decode_with_work(
            "MULTIPOINT ((0 0), (120 0), (-120 0))",
            &wgs84,
            &crate::STANDARD,
            &mut work,
        )?;
        assert!(convex_hull(&global, &mut work).is_err());

        // Antipodal pair -> refused cleanly.
        let antipodal = crate::wkt::decode_with_work(
            "MULTIPOINT ((0 0), (180 0))",
            &wgs84,
            &crate::STANDARD,
            &mut work,
        )?;
        assert!(convex_hull(&antipodal, &mut work).is_err());
        Ok(())
    }

    #[test]
    fn spherical_convex_hull_preserves_sub_underflow_triangles() -> Result<(), GeometryRefusal> {
        let mut work = GeometryWork::default();
        let wgs84 = GeometrySpace::wgs84_xy();
        for text in [
            "POLYGON ((0 0, 1e-161 0, 0 1e-161, 0 0))",
            "MULTIPOINT ((0 0), (1e-161 0), (0 1e-161))",
        ] {
            let input = crate::wkt::decode_with_work(text, &wgs84, &crate::STANDARD, &mut work)?;
            let hull = convex_hull(&input, &mut work)?;
            assert_eq!(hull.kind, Kind::Polygon, "{text}: {:?}", hull.coords);
            assert!(covered_by(&input, &hull, &mut work)?, "{text}: {:?}", hull.coords);
        }
        Ok(())
    }
}
