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
    surface_step,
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
    for line in &lines {
        if let Some(point) = point_on_line(value, line, &topology, work)? {
            return Ok(point);
        }
    }
    let fallback = lines.iter().find_map(|line| line.first());
    fallback.copied().ok_or_else(|| crate::invalid("Line geometry has no vertices"))
}

/// An interior position of one line: the middle vertex of three or more, the middle of a segment, or any vertex.
fn point_on_line(
    value: &Geometry,
    line: &[Pos],
    topology: &PreparedTopology,
    work: &mut GeometryWork,
) -> Result<Option<Pos>, GeometryRefusal> {
    if line.len() >= 3
        && let Some(&middle) = line.get(line.len() / 2)
        && topology.relation(middle, work)? == Rel::Inside
    {
        return Ok(Some(middle));
    }
    let segments = line.iter().zip(line.iter().skip(1));
    let middles = segments.map(|(a, b)| generator::along(&value.space, (*a, *b), 0.5));
    for candidate in middles.chain(line.iter().copied()) {
        work.charge(1)?;
        if topology.relation(candidate, work)? == Rel::Inside {
            return Ok(Some(candidate));
        }
    }
    Ok(None)
}

/// The first of the candidates that lies strictly inside.
fn first_inside(
    topology: &PreparedTopology,
    geographic: bool,
    candidates: impl IntoIterator<Item = Pos>,
    work: &mut GeometryWork,
) -> Result<Option<Pos>, GeometryRefusal> {
    for point in candidates {
        let finite = point[0].is_finite() && point[1].is_finite();
        if surface_step::is_place(finite, geographic, on_earth(point[0], point[1]))
            && topology.relation(point, work)? == Rel::Inside
        {
            return Ok(Some(point));
        }
    }
    Ok(None)
}

fn point_in_areas(value: &Geometry, work: &mut GeometryWork) -> Result<Pos, GeometryRefusal> {
    let geographic = value.space.frame.is_geographic();
    let topology = PreparedTopology::new(value, work)?;

    // Fast path: centroid works immediately for convex and most simple polygons.
    if let Ok(center) = centroid::centroid(value, work)
        && let Coords::Point(point) = center.coords
        && let Some(point) = first_inside(&topology, geographic, [point], work)?
    {
        return Ok(point);
    }
    if let Some(point) = scanline_point(value, &topology, geographic, work)? {
        return Ok(point);
    }
    if let Some(point) = corner_bisector_point(value, &topology, geographic, work)? {
        return Ok(point);
    }
    // Sub-ULP sliver fallback: return a vertex guaranteed on the surface.
    let vertex = value.polygons().into_iter().find_map(|polygon| polygon.first()?.first().copied());
    vertex.ok_or_else(|| crate::invalid("Area geometry has no vertices"))
}

fn scanline_point(
    value: &Geometry,
    topology: &PreparedTopology,
    geographic: bool,
    work: &mut GeometryWork,
) -> Result<Option<Pos>, GeometryRefusal> {
    if !geographic {
        return cartesian_scanline_point(value, topology, work);
    }
    let probes = [[0.0, 90.0], [0.0, -90.0], [0.0, 0.0], [180.0, 0.0]];
    match first_inside(topology, true, probes, work)? {
        Some(point) => Ok(Some(point)),
        None => geographic_scanline_point(value, topology, work),
    }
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

/// The levels midway between neighbouring vertex heights, from the median outward.
fn levels(value: &Geometry, work: &mut GeometryWork) -> Result<Vec<f64>, GeometryRefusal> {
    let ys = sorted_unique_ys(value, work)?;
    let gaps: Vec<f64> = ys.iter().zip(ys.iter().skip(1)).map(|(low, high)| low + (high - low) * 0.5).collect();
    Ok(median_outward_order(gaps.len()).into_iter().filter_map(|at| gaps.get(at).copied()).collect())
}

/// Where the edges of the areas cross a level, in ascending order.
fn crossings(
    value: &Geometry,
    level: f64,
    cross: impl Fn(Pos, Pos, f64) -> Option<f64>,
    work: &mut GeometryWork,
) -> Result<Vec<f64>, GeometryRefusal> {
    let mut found = Vec::new();
    for ring in value.polygons().into_iter().flatten() {
        for (a, b) in ring.iter().zip(ring.iter().skip(1)) {
            work.charge(1)?;
            found.extend(cross(*a, *b, level));
        }
    }
    found.sort_unstable_by(f64::total_cmp);
    Ok(found)
}

/// Where a straight edge crosses the level `y`.
fn edge_crossing(a: Pos, b: Pos, y: f64) -> Option<f64> {
    surface_step::crossing(a[1], b[1], y)?;
    let t = (y - a[1]) / (b[1] - a[1]);
    Some(a[0] + t * (b[0] - a[0]))
}

/// The gap from one crossing to the next, as its width and its middle, unless it has no width.
fn gap(from: f64, to: f64) -> Option<(f64, f64)> {
    let width = to - from;
    surface_step::is_widest(width, None).then_some((width, from + width * 0.5))
}

fn cartesian_scanline_point(
    value: &Geometry,
    topology: &PreparedTopology,
    work: &mut GeometryWork,
) -> Result<Option<Pos>, GeometryRefusal> {
    for y in levels(value, work)? {
        let crossings = crossings(value, y, edge_crossing, work)?;
        let (pairs, _) = crossings.as_chunks();
        let spans: Vec<(f64, f64)> = pairs.iter().filter_map(|&[from, to]| gap(from, to)).collect();
        let widest = spans.iter().fold(None, |best: Option<(f64, f64)>, span| {
            if surface_step::is_widest(span.0, best.map(|(width, _)| width)) { Some(*span) } else { best }
        });
        let candidates = widest.iter().chain(&spans).map(|&(_, x)| [x, y]);
        if let Some(point) = first_inside(topology, false, candidates, work)? {
            return Ok(Some(point));
        }
    }
    Ok(None)
}

/// Binary-search the parameter `t ∈ [0, 1]` where the geographic arc `(a, b)`
/// crosses parallel `lat`, returning its normalized longitude in `[-180, 180)`.
fn arc_parallel_crossing_lon(a: Pos, b: Pos, lat: f64) -> Option<f64> {
    let climbing = surface_step::crossing(a[1], b[1], lat)?;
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

/// The middles of the gaps between crossings, round the earth and widest first. A parallel that no edge crosses is one
/// gap, and any longitude stands for it.
fn open_longitudes(mut crossings: Vec<f64>) -> Vec<f64> {
    crossings.dedup();
    let (Some(&first), Some(&last)) = (crossings.first(), crossings.last()) else {
        return vec![0.0];
    };
    let between = crossings.iter().zip(crossings.iter().skip(1)).filter_map(|(from, to)| gap(*from, *to));
    let around = gap(last, first + 360.0).map(|(width, middle)| (width, wrap_lon(middle)));
    let mut gaps: Vec<(f64, f64)> = between.chain(around).collect();
    gaps.sort_unstable_by(|a, b| b.0.total_cmp(&a.0));
    gaps.into_iter().map(|(_, middle)| middle).collect()
}

fn geographic_scanline_point(
    value: &Geometry,
    topology: &PreparedTopology,
    work: &mut GeometryWork,
) -> Result<Option<Pos>, GeometryRefusal> {
    for lat in levels(value, work)? {
        let crossings = crossings(value, lat, arc_parallel_crossing_lon, work)?;
        let candidates = open_longitudes(crossings).into_iter().map(|lon| [lon, lat]);
        if let Some(point) = first_inside(topology, true, candidates, work)? {
            return Ok(Some(point));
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
    for ring in value.polygons().into_iter().flatten() {
        let count = ring.len().saturating_sub(1);
        if count < 3 {
            continue;
        }
        for at in 0..count {
            work.charge(1)?;
            let (before, after) = surface_step::neighbours(at, count);
            let (Some(&before), Some(&corner), Some(&after)) = (ring.get(before), ring.get(at), ring.get(after)) else {
                continue;
            };
            let probes = bisector_probes(value, corner, (before, after));
            if let Some(point) = first_inside(topology, geographic, probes, work)? {
                return Ok(Some(point));
            }
        }
    }
    Ok(None)
}

/// Positions from a corner toward the middle between its neighbours, ever nearer to the corner.
fn bisector_probes(value: &Geometry, corner: Pos, neighbours: (Pos, Pos)) -> impl Iterator<Item = Pos> {
    let middle = generator::along(&value.space, neighbours, 0.5);
    [0.5, 0.25, 0.1, 1e-3, 1e-6].into_iter().map(move |part| generator::along(&value.space, (corner, middle), part))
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
