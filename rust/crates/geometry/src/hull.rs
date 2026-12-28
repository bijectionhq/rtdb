//! Convex hull kernel (`ST_ConvexHull`) for Cartesian and hemispherical
//! geographic (WGS84 ellipsoid and sphere) ground geometries.
//!
//! - Cartesian: exact Andrew's monotone chain using `arcs::exact_sign` on the
//!   homogeneous plane `[x, y, 1]`.
//! - Geographic: verifies open-hemisphere containment via `bounding_cap`,
//!   gnomonically projects onto a right-handed tangent plane at the cap centre
//!   for sorting, and runs Andrew's monotone chain using exact 3D spherical
//!   determinants `arcs::exact_sign(v_o, v_a, v_b)` (whose sign matches the 2D
//!   gnomonic determinant identically on any open hemisphere).
use std::collections::BTreeSet;

use crate::{
    arcs::{self, Vector},
    construction::{bounding_cap, BoundingCap},
    predicates,
    vector,
    Coords,
    Geometry,
    GeometryRefusal,
    GeometrySpace,
    GeometryWork,
    Kind,
    Pos,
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
    let log = (usize::BITS - points.len().leading_zeros()) as usize;
    work.charge(points.len().saturating_mul(log.max(1)))?;
    points.sort_unstable_by(|a, b| a[0].total_cmp(&b[0]).then_with(|| a[1].total_cmp(&b[1])));
    points.dedup();

    if points.len() <= 1 {
        return hull_geometry(&points, value.space.clone(), work);
    }

    let mut lower: Vec<Pos> = Vec::with_capacity(points.len());
    for &p in &points {
        while lower.len() >= 2 {
            let n = lower.len();
            if let (Some(&o), Some(&a)) = (lower.get(n - 2), lower.get(n - 1))
                && arcs::exact_sign([o[0], o[1], 1.0], [a[0], a[1], 1.0], [p[0], p[1], 1.0], work)?
                    <= 0
            {
                lower.pop();
                continue;
            }
            break;
        }
        lower.push(p);
    }

    let mut upper: Vec<Pos> = Vec::with_capacity(points.len());
    for &p in points.iter().rev() {
        while upper.len() >= 2 {
            let n = upper.len();
            if let (Some(&o), Some(&a)) = (upper.get(n - 2), upper.get(n - 1))
                && arcs::exact_sign([o[0], o[1], 1.0], [a[0], a[1], 1.0], [p[0], p[1], 1.0], work)?
                    <= 0
            {
                upper.pop();
                continue;
            }
            break;
        }
        upper.push(p);
    }

    lower.pop();
    upper.pop();
    lower.extend(upper);
    hull_geometry(&lower, value.space.clone(), work)
}

#[derive(Clone, Copy)]
struct SphericalVertex {
    pos: Pos,
    dir: Vector,
    gx: f64,
    gy: f64,
}

fn non_hemispherical() -> GeometryRefusal {
    crate::invalid("Spherical convex hull requires a geometry contained in an open hemisphere")
}

fn spherical_hull(value: &Geometry, work: &mut GeometryWork) -> Result<Geometry, GeometryRefusal> {
    let count = value.position_count();
    work.allocate(count.saturating_mul(std::mem::size_of::<(Pos, Vector)>() + 32))?;
    let mut seen: BTreeSet<[u64; 3]> = BTreeSet::new();
    let mut unique: Vec<(Pos, Vector)> = Vec::new();
    value.for_each(|p| {
        let pos = normalize_pos(*p);
        let dir = arcs::direction(pos);
        if seen.insert(arcs::vertex_key(dir)) {
            unique.push((pos, dir));
        }
    });

    if unique.is_empty() {
        return Ok(Geometry::new(
            Kind::GeometryCollection,
            Coords::Empty,
            value.space.clone(),
        ));
    }
    if unique.len() == 1
        && let Some(&(pos, _)) = unique.first()
    {
        return hull_geometry(&[pos], value.space.clone(), work);
    }
    if unique.len() == 2
        && !predicates::is_area(value)
        && let [first, second] = unique.as_slice()
    {
        if arcs::antipodal_vertices(first.1, second.1, work)? {
            return Err(non_hemispherical());
        }
        return hull_geometry(&[first.0, second.0], value.space.clone(), work);
    }

    let centre = match bounding_cap(value, work)? {
        BoundingCap::Degenerate => {
            if let Some(&(pos, _)) = unique.first() {
                return hull_geometry(&[pos], value.space.clone(), work);
            }
            return Ok(Geometry::new(
                Kind::GeometryCollection,
                Coords::Empty,
                value.space.clone(),
            ));
        },
        BoundingCap::Extent => return Err(non_hemispherical()),
        BoundingCap::Cap { centre, .. } => centre,
    };

    // Build a right-handed orthonormal basis (e1, e2, c) with e1 × e2 = c.
    let c = arcs::unit(arcs::direction(centre));
    let ref_axis = if c[2].abs() < 0.9 {
        [0.0, 0.0, 1.0]
    } else {
        [1.0, 0.0, 0.0]
    };
    let e1 = arcs::unit(vector::cross(ref_axis, c));
    let e2 = vector::cross(c, e1);

    let mut projected = Vec::with_capacity(unique.len());
    for (pos, dir) in unique {
        work.charge(1)?;
        let unit = arcs::unit(dir);
        let denom = vector::dot(unit, c);
        if !denom.is_finite() || denom <= 1e-6 {
            return Err(non_hemispherical());
        }
        let gx = vector::dot(unit, e1) / denom;
        let gy = vector::dot(unit, e2) / denom;
        if !gx.is_finite() || !gy.is_finite() {
            return Err(non_hemispherical());
        }
        projected.push(SphericalVertex { pos, dir, gx, gy });
    }

    let log = (usize::BITS - projected.len().leading_zeros()) as usize;
    work.charge(projected.len().saturating_mul(log.max(1)))?;
    projected.sort_unstable_by(|a, b| a.gx.total_cmp(&b.gx).then_with(|| a.gy.total_cmp(&b.gy)));

    let mut lower: Vec<SphericalVertex> = Vec::with_capacity(projected.len());
    for &p in &projected {
        while lower.len() >= 2 {
            let n = lower.len();
            if let (Some(&o), Some(&a)) = (lower.get(n - 2), lower.get(n - 1))
                && arcs::exact_sign(o.dir, a.dir, p.dir, work)? <= 0
            {
                lower.pop();
                continue;
            }
            break;
        }
        lower.push(p);
    }

    let mut upper: Vec<SphericalVertex> = Vec::with_capacity(projected.len());
    for &p in projected.iter().rev() {
        while upper.len() >= 2 {
            let n = upper.len();
            if let (Some(&o), Some(&a)) = (upper.get(n - 2), upper.get(n - 1))
                && arcs::exact_sign(o.dir, a.dir, p.dir, work)? <= 0
            {
                upper.pop();
                continue;
            }
            break;
        }
        upper.push(p);
    }

    lower.pop();
    upper.pop();
    lower.extend(upper);
    let ring: Vec<Pos> = lower.into_iter().map(|v| v.pos).collect();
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
        CoordinateFrame, Gv, LinearUnit, SegmentModel, LARGE,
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
}
