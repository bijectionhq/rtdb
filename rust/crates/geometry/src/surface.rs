//! Guaranteed point-on-surface kernel (`ST_PointOnSurface`) for Cartesian and
//! geographic (WGS84 ellipsoid and sphere) ground geometries.
//!
//! Empty geometries return `Point EMPTY` in the same space. Non-empty
//! geometries select a point from their highest-dimensional support:
//! - Points: first non-empty point
//! - Lines: an interior point (preferring a verified interior vertex or segment
//!   midpoint, falling back to a line vertex if binary64 rounding prevents an
//!   exact interior arc sample)
//! - Areas: a strictly interior point verified by exact topology, even for
//!   concave, U-shaped, holed, antimeridian-crossing, polar, or full-globe areas.
use crate::{
    arcs,
    boxes::on_earth,
    centroid,
    generator,
    topology::relation::PreparedTopology,
    Coords,
    Geometry,
    GeometryRefusal,
    GeometryWork,
    Kind,
    Pos,
    Rel,
};

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Dimension {
    Point,
    Line,
    Area,
}

fn highest_dimension(geometry: &Geometry) -> Option<Dimension> {
    if geometry.is_empty() {
        return None;
    }
    match &geometry.coords {
        Coords::Collection(members) => members.iter().filter_map(highest_dimension).max(),
        _ => Some(match geometry.kind {
            Kind::Point | Kind::MultiPoint => Dimension::Point,
            Kind::LineString | Kind::MultiLineString => Dimension::Line,
            Kind::Polygon | Kind::MultiPolygon => Dimension::Area,
            Kind::GeometryCollection => Dimension::Point,
        }),
    }
}

fn normalize_pos(point: Pos) -> Pos {
    [
        if point[0] == 0.0 { 0.0 } else { point[0] },
        if point[1] == 0.0 { 0.0 } else { point[1] },
    ]
}

fn placed(value: &Geometry, point: Pos, work: &mut GeometryWork) -> Result<Geometry, GeometryRefusal> {
    work.allocate(std::mem::size_of::<Geometry>())?;
    Ok(Geometry::new(
        Kind::Point,
        Coords::Point(normalize_pos(point)),
        value.space.clone(),
    ))
}

/// Returns a point guaranteed to lie on the surface (and strictly in the
/// interior whenever representable) of `value`'s highest-dimensional support.
pub fn point_on_surface(
    value: &Geometry,
    work: &mut GeometryWork,
) -> Result<Geometry, GeometryRefusal> {
    value.space.validate_kernel()?;
    if !value.space.is_ground() {
        return Err(crate::unsupported_space(
            "PointOnSurface requires explicit ground projection",
        ));
    }
    work.scoped(|work| {
        work.charge(value.component_count().saturating_add(value.position_count()))?;
        let Some(dim) = highest_dimension(value) else {
            return Ok(Geometry::new(Kind::Point, Coords::Empty, value.space.clone()));
        };
        match dim {
            Dimension::Point => {
                let Some(point) = first_point(value) else {
                    return Ok(Geometry::new(Kind::Point, Coords::Empty, value.space.clone()));
                };
                placed(value, point, work)
            },
            Dimension::Line => {
                let point = point_on_lines(value, work)?;
                placed(value, point, work)
            },
            Dimension::Area => {
                let point = point_in_areas(value, work)?;
                placed(value, point, work)
            },
        }
    })
}

fn first_point(geometry: &Geometry) -> Option<Pos> {
    let mut found = None;
    geometry.for_each(|p| {
        if found.is_none() {
            found = Some(*p);
        }
    });
    found
}

fn point_on_lines(value: &Geometry, work: &mut GeometryWork) -> Result<Pos, GeometryRefusal> {
    let topology = PreparedTopology::new(value, work)?;
    let lines = value.lines();
    let mut fallback: Option<Pos> = None;
    for line in &lines {
        if fallback.is_none()
            && let Some(&first) = line.first()
        {
            fallback = Some(first);
        }
        // Prefer an exact interior vertex on lines with >= 3 vertices.
        if line.len() >= 3
            && let Some(&mid_vertex) = line.get(line.len() / 2)
            && topology.relation(mid_vertex, work)? == Rel::Inside
        {
            return Ok(mid_vertex);
        }
        // Try the midpoint of each non-degenerate segment, verifying exact interiority.
        for pair in line.windows(2) {
            if let [a, b] = pair {
                work.charge(1)?;
                let mid = generator::along(&value.space, (*a, *b), 0.5);
                if topology.relation(mid, work)? == Rel::Inside {
                    return Ok(mid);
                }
            }
        }
        for &vertex in line.iter() {
            work.charge(1)?;
            if topology.relation(vertex, work)? == Rel::Inside {
                return Ok(vertex);
            }
        }
    }
    fallback.ok_or_else(|| crate::invalid("Line geometry has no vertices"))
}

fn is_strictly_inside(
    topology: &PreparedTopology,
    geographic: bool,
    point: Pos,
    work: &mut GeometryWork,
) -> Result<bool, GeometryRefusal> {
    if !point[0].is_finite() || !point[1].is_finite() {
        return Ok(false);
    }
    if geographic && !on_earth(point[0], point[1]) {
        return Ok(false);
    }
    Ok(topology.relation(point, work)? == Rel::Inside)
}

fn point_in_areas(value: &Geometry, work: &mut GeometryWork) -> Result<Pos, GeometryRefusal> {
    let geographic = value.space.frame.is_geographic();
    let topology = PreparedTopology::new(value, work)?;

    // Fast path: centroid works immediately for convex and most simple polygons.
    if let Ok(center) = centroid::centroid(value, work)
        && let Coords::Point(point) = center.coords
        && is_strictly_inside(&topology, geographic, point, work)?
    {
        return Ok(point);
    }

    if geographic {
        for probe in [[0.0, 90.0], [0.0, -90.0], [0.0, 0.0], [180.0, 0.0]] {
            if is_strictly_inside(&topology, true, probe, work)? {
                return Ok(probe);
            }
        }
        if let Some(point) = geographic_scanline_point(value, &topology, work)? {
            return Ok(point);
        }
    } else if let Some(point) = cartesian_scanline_point(value, &topology, work)? {
        return Ok(point);
    }

    if let Some(point) = corner_bisector_point(value, &topology, geographic, work)? {
        return Ok(point);
    }

    // Sub-ULP sliver fallback: return a vertex guaranteed on the surface.
    for polygon in value.polygons() {
        if let Some(ring) = polygon.first()
            && let Some(&vertex) = ring.first()
        {
            return Ok(vertex);
        }
    }
    Err(crate::invalid("Area geometry has no vertices"))
}

fn sorted_unique_ys(value: &Geometry, work: &mut GeometryWork) -> Result<Vec<f64>, GeometryRefusal> {
    let mut ys = Vec::new();
    for polygon in value.polygons() {
        for ring in polygon {
            work.charge(ring.len())?;
            work.allocate(ring.len().saturating_mul(std::mem::size_of::<f64>()))?;
            for p in ring {
                ys.push(p[1]);
            }
        }
    }
    ys.sort_unstable_by(f64::total_cmp);
    ys.dedup();
    Ok(ys)
}

/// Ordered candidate interval indices starting at the median and radiating outward.
fn median_outward_order(count: usize) -> Vec<usize> {
    let mut order = Vec::with_capacity(count);
    if count == 0 {
        return order;
    }
    let mid = count / 2;
    order.push(mid);
    let mut step = 1usize;
    while order.len() < count {
        if mid + step < count {
            order.push(mid + step);
        }
        if let Some(below) = mid.checked_sub(step) {
            order.push(below);
        }
        step += 1;
    }
    order
}

fn cartesian_scanline_point(
    value: &Geometry,
    topology: &PreparedTopology,
    work: &mut GeometryWork,
) -> Result<Option<Pos>, GeometryRefusal> {
    let ys = sorted_unique_ys(value, work)?;
    if ys.len() < 2 {
        return Ok(None);
    }
    let polygons = value.polygons();
    let intervals = ys.len() - 1;
    let mut crossings = Vec::new();
    for idx in median_outward_order(intervals) {
        let (Some(&y0), Some(&y1)) = (ys.get(idx), ys.get(idx + 1)) else {
            continue;
        };
        let y = y0 + (y1 - y0) * 0.5;
        crossings.clear();
        for polygon in &polygons {
            for ring in *polygon {
                for pair in ring.windows(2) {
                    work.charge(1)?;
                    let [a, b] = pair else { continue };
                    let straddles = (a[1] <= y && b[1] > y) || (b[1] <= y && a[1] > y);
                    if straddles {
                        let t = (y - a[1]) / (b[1] - a[1]);
                        crossings.push(a[0] + t * (b[0] - a[0]));
                    }
                }
            }
        }
        crossings.sort_unstable_by(f64::total_cmp);
        let mut best_span: Option<(f64, f64)> = None;
        for pair in crossings.chunks_exact(2) {
            if let [x0, x1] = pair {
                let width = *x1 - *x0;
                if width > 0.0 && best_span.is_none_or(|(best_w, _)| width > best_w) {
                    best_span = Some((width, *x0 + width * 0.5));
                }
            }
        }
        if let Some((_, x)) = best_span
            && is_strictly_inside(topology, false, [x, y], work)?
        {
            return Ok(Some([x, y]));
        }
        for pair in crossings.chunks_exact(2) {
            if let [x0, x1] = pair
                && *x1 > *x0
            {
                let x = *x0 + (*x1 - *x0) * 0.5;
                if is_strictly_inside(topology, false, [x, y], work)? {
                    return Ok(Some([x, y]));
                }
            }
        }
    }
    Ok(None)
}

/// Binary-search the parameter `t ∈ [0, 1]` where the geographic arc `(a, b)`
/// crosses parallel `lat`, returning its normalized longitude in `[-180, 180)`.
fn arc_parallel_crossing_lon(a: Pos, b: Pos, lat: f64) -> Option<f64> {
    let climbing = a[1] <= lat && b[1] > lat;
    let falling = b[1] <= lat && a[1] > lat;
    if !climbing && !falling {
        return None;
    }
    let (da, db) = (arcs::direction(a), arcs::direction(b));
    let (mut lo, mut hi) = (0.0_f64, 1.0_f64);
    for _ in 0..28 {
        let mid = 0.5 * (lo + hi);
        let p = arcs::position(arcs::interpolate(da, db, mid));
        if (p[1] < lat) == climbing {
            lo = mid;
        } else {
            hi = mid;
        }
    }
    let p = arcs::position(arcs::interpolate(da, db, 0.5 * (lo + hi)));
    let lon = if p[0] == 180.0 { -180.0 } else { p[0] };
    Some(lon)
}

fn wrap_lon(lon: f64) -> f64 {
    let mut x = (lon + 180.0).rem_euclid(360.0) - 180.0;
    if x == -180.0 && lon > 0.0 {
        x = 180.0;
    }
    x
}

fn geographic_scanline_point(
    value: &Geometry,
    topology: &PreparedTopology,
    work: &mut GeometryWork,
) -> Result<Option<Pos>, GeometryRefusal> {
    let ys = sorted_unique_ys(value, work)?;
    if ys.len() < 2 {
        return Ok(None);
    }
    let polygons = value.polygons();
    let intervals = ys.len() - 1;
    let mut lons = Vec::new();
    let mut gaps: Vec<(f64, f64)> = Vec::new();
    for idx in median_outward_order(intervals) {
        let (Some(&y0), Some(&y1)) = (ys.get(idx), ys.get(idx + 1)) else {
            continue;
        };
        let lat = y0 + (y1 - y0) * 0.5;
        lons.clear();
        for polygon in &polygons {
            for ring in *polygon {
                for pair in ring.windows(2) {
                    work.charge(1)?;
                    if let [a, b] = pair
                        && let Some(lon) = arc_parallel_crossing_lon(*a, *b, lat)
                    {
                        lons.push(lon);
                    }
                }
            }
        }
        if lons.is_empty() {
            // A band covering all longitudes at `lat` has no crossings.
            if is_strictly_inside(topology, true, [0.0, lat], work)? {
                return Ok(Some([0.0, lat]));
            }
            continue;
        }
        lons.sort_unstable_by(f64::total_cmp);
        lons.dedup();
        gaps.clear();
        for pair in lons.windows(2) {
            if let [l0, l1] = pair {
                let width = *l1 - *l0;
                if width > 0.0 {
                    gaps.push((width, *l0 + width * 0.5));
                }
            }
        }
        if let (Some(&first), Some(&last)) = (lons.first(), lons.last()) {
            let wrap_width = (first + 360.0) - last;
            if wrap_width > 0.0 {
                gaps.push((wrap_width, wrap_lon(last + wrap_width * 0.5)));
            }
        }
        // Test widest longitude gaps first so interior midpoints are well-centered.
        gaps.sort_unstable_by(|a, b| b.0.total_cmp(&a.0));
        for &(_, mid_lon) in &gaps {
            if is_strictly_inside(topology, true, [mid_lon, lat], work)? {
                return Ok(Some([mid_lon, lat]));
            }
        }
    }
    Ok(None)
}

fn corner_bisector_point(
    value: &Geometry,
    topology: &PreparedTopology,
    geographic: bool,
    work: &mut GeometryWork,
) -> Result<Option<Pos>, GeometryRefusal> {
    for polygon in value.polygons() {
        for ring in polygon {
            let n = ring.len().saturating_sub(1);
            if n < 3 {
                continue;
            }
            for i in 0..n {
                work.charge(1)?;
                let prev = ring.get(if i == 0 { n - 1 } else { i - 1 });
                let curr = ring.get(i);
                let next = ring.get(if i + 1 == n { 0 } else { i + 1 });
                let (Some(&prev), Some(&curr), Some(&next)) = (prev, curr, next) else {
                    continue;
                };
                let chord_mid = generator::along(&value.space, (prev, next), 0.5);
                for frac in [0.5, 0.25, 0.1, 1e-3, 1e-6] {
                    let probe = generator::along(&value.space, (curr, chord_mid), frac);
                    if is_strictly_inside(topology, geographic, probe, work)? {
                        return Ok(Some(probe));
                    }
                }
            }
        }
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        predicates::{covered_by, topology, TopologyPredicate},
        CoordinateFrame, GeometrySpace, LinearUnit, SegmentModel,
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
    fn point_on_surface_handles_concave_holed_and_geographic_geometries() -> Result<(), GeometryRefusal> {
        let mut work = GeometryWork::default();
        let cart = cartesian();

        // Empty -> Point EMPTY.
        let empty = Geometry::new(Kind::Polygon, Coords::Empty, cart.clone());
        let empty_pt = point_on_surface(&empty, &mut work)?;
        assert_eq!(empty_pt.kind, Kind::Point);
        assert!(empty_pt.is_empty());

        // Concave U-shape whose centroid lies outside the polygon.
        let u_shape = crate::wkt::decode_with_work(
            "POLYGON ((0 0, 4 0, 4 4, 3 4, 3 1, 1 1, 1 4, 0 4, 0 0))",
            &cart,
            &crate::STANDARD,
            &mut work,
        )?;
        let u_pt = point_on_surface(&u_shape, &mut work)?;
        assert!(topology(&u_shape, &u_pt, TopologyPredicate::Contains, &mut work)?);

        // Holed donut whose centroid lies in the hole.
        let donut = crate::wkt::decode_with_work(
            "POLYGON ((0 0, 6 0, 6 6, 0 6, 0 0), (1 1, 1 5, 5 5, 5 1, 1 1))",
            &cart,
            &crate::STANDARD,
            &mut work,
        )?;
        let d_pt = point_on_surface(&donut, &mut work)?;
        assert!(topology(&donut, &d_pt, TopologyPredicate::Contains, &mut work)?);

        // LineString -> strictly interior point.
        let line = crate::wkt::decode_with_work(
            "LINESTRING (0 0, 10 0)",
            &cart,
            &crate::STANDARD,
            &mut work,
        )?;
        let l_pt = point_on_surface(&line, &mut work)?;
        assert!(topology(&line, &l_pt, TopologyPredicate::Contains, &mut work)?);

        // WGS84 U-shape across the antimeridian.
        let wgs84 = GeometrySpace::wgs84_xy();
        let seam_u = crate::wkt::decode_with_work(
            "POLYGON ((178 0, -178 0, -178 4, -179 4, -179 1, 179 1, 179 4, 178 4, 178 0))",
            &wgs84,
            &crate::STANDARD,
            &mut work,
        )?;
        let s_pt = point_on_surface(&seam_u, &mut work)?;
        assert!(topology(&seam_u, &s_pt, TopologyPredicate::Contains, &mut work)?);

        // Full-globe BoxRegion::geometry().
        let globe = crate::predicates::BoxRegion {
            west: -180.0,
            south: -90.0,
            east: 180.0,
            north: 90.0,
        }
        .geometry();
        let g_pt = point_on_surface(&globe, &mut work)?;
        assert!(covered_by(&g_pt, &globe, &mut work)?);
        Ok(())
    }
}
