//! Bounded reference spatial execution in a declared coordinate space.
//! Index covers accelerate these answers and never replace their predicates.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod answers;
#[cfg(test)]
mod arc_intervals_tests;
pub mod box_relation;
pub(crate) mod collection;
pub(crate) mod cover;
pub mod evaluation;
pub mod operation;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod places;
pub mod prepared;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod box_sides;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod latitudes;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod reach;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod predicates_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod predicates_w35_step;
pub(crate) use predicates_step::valid_measure;
#[cfg(verus_keep_ghost)]
pub(crate) use predicates_step::valid_measure_spec;
use predicates_step::{Band, BoxShape, CoverDrawing};
pub use places::Classification;
pub use reach::{distance_reach, distance_slack, CoverPredicate, MAX_POINT_DISTANCE_METRES};
use answers::{asked, nearest_edges, Asked, Edges};
use reach::within_slack;
pub use crate::topology::relation::Predicate as TopologyPredicate;
use crate::topology::relation::PreparedTopology;

/// Interior and boundary predicates share the exact arc relation owner.
pub fn topology(
    a: &Geometry,
    b: &Geometry,
    operation: TopologyPredicate,
    work: &mut GeometryWork,
) -> Result<bool, GeometryRefusal> {
    crate::topology::relation::evaluate(a, b, operation, work)
}

/// Exact DE-9IM relation matrix of two ground geometries (`F`, `0`, `1`, `2`).
pub fn relate(
    a: &Geometry,
    b: &Geometry,
    work: &mut GeometryWork,
) -> Result<String, GeometryRefusal> {
    crate::topology::relation::matrix(a, b, work)
}

/// Tests whether two ground geometries satisfy a 9-character DE-9IM pattern
/// (`T`, `F`, `*`, `0`, `1`, `2`, case-insensitive on `T`/`F`).
pub fn relate_pattern(
    a: &Geometry,
    b: &Geometry,
    pattern: &str,
    work: &mut GeometryWork,
) -> Result<bool, GeometryRefusal> {
    let expected = pattern.as_bytes();
    if expected.len() != 9 || !expected.iter().all(|symbol| pattern_step::is_symbol(*symbol)) {
        return Err(crate::invalid(
            "DE-9IM pattern must be 9 characters from T, F, *, 0, 1, 2",
        ));
    }
    let matrix = relate(a, b, work)?;
    Ok(matrix.bytes().zip(expected).all(|(held, symbol)| pattern_step::takes(*symbol, held)))
}
use segment_distance::{
    LOWER_SCALE,
    R,
};

use crate::{
    pattern_step,
    Coords,
    Geometry,
    GeometryRefusal,
    GeometryWork,
    Kind,
    Pos,
    Rel,
};
/// The smallest WGS84 radius of curvature, b²/a: the meridian's at the
/// equator. A radian of arc in any direction spans at least this many metres.
pub const MIN_CURVATURE_RADIUS_METRES: f64 = crate::geodesy::SEMI_MINOR_AXIS_METRES
    * crate::geodesy::SEMI_MINOR_AXIS_METRES
    / crate::geodesy::SEMI_MAJOR_AXIS_METRES;
/// The largest WGS84 radius of curvature, a²/b, at the poles.
pub const MAX_CURVATURE_RADIUS_METRES: f64 = crate::geodesy::SEMI_MAJOR_AXIS_METRES
    * crate::geodesy::SEMI_MAJOR_AXIS_METRES
    / crate::geodesy::SEMI_MINOR_AXIS_METRES;

/// A query region. Unlike a stored polygon it can span every longitude,
/// cross the seam, or have zero area without inventing invalid GeoJSON.
#[derive(Clone, Copy)]
pub struct BoxRegion {
    pub west: f64,
    pub south: f64,
    pub east: f64,
    pub north: f64,
}

impl BoxRegion {
    /// Whether a position lies in the closed box: every longitude at a pole names
    /// the pole, and -180 and 180 name one meridian.
    pub(crate) fn has(self, [longitude, latitude]: Pos) -> bool {
        places::box_has([self.west, self.south, self.east, self.north], longitude, latitude)
    }

    /// Longitude spans split at the antimeridian for shared index covers.
    pub fn parts(self) -> Vec<(f64, f64)> {
        places::way_in_parts(self.west, self.east)
    }

    /// The box as arcs. Parallels are not great elliptic arcs, so each side
    /// along one is densified to arcs of at most half a degree of longitude,
    /// which stay within about 30 m of it. A band around every longitude is
    /// its southern parallel's shell less its northern parallel's hole. A box
    /// from 180 to -180 is the one meridian that both name, and one with no
    /// height at a pole is that pole.
    pub fn geometry(self) -> Geometry {
        // Where the box ends at the antimeridian, its part beyond is that
        // meridian again and has no width.
        let parts: Vec<_> = self.parts().into_iter().filter(|(west, east)| west < east).collect();
        let (kind, coords) = match predicates_step::box_shape(self.south == self.north, self.one_meridian() || self.is_pole()) {
            BoxShape::Point => (Kind::Point, Coords::Point(self.place())),
            BoxShape::Parallel => {
                let lines = parts.into_iter().map(|(west, east)| parallel(self.south, west, east)).collect();
                (Kind::MultiLineString, Coords::Lines(lines))
            },
            BoxShape::Meridian => (Kind::LineString, Coords::Points(meridian(self.west, self.south, self.north))),
            BoxShape::Area if predicates_step::goes_round(self.west == -180.0, self.east == 180.0) => {
                self.band()
            },
            BoxShape::Area => {
                (Kind::MultiPolygon, Coords::Polygons(parts.into_iter().map(|(west, east)| vec![self.ring(west, east)]).collect()))
            },
        };
        Geometry::new(kind, coords, crate::GeometrySpace::wgs84_xy())
    }

    /// A geometry of few vertices that holds every position of the box: a polygon, whose sides may pass a little outside the
    /// box where [`geometry`](Self::geometry) follows them, a line along the equator or a meridian, or a point.
    pub fn cover(self) -> Geometry {
        let (kind, coords) = match self.cover_drawing() {
            CoverDrawing::Exact => return self.geometry(),
            CoverDrawing::Equator => cover::equator(self.west, self.east),
            CoverDrawing::PadParallel => {
                let south = (self.south - cover::LATITUDE_PADDING).max(-90.0);
                let north = (self.north + cover::LATITUDE_PADDING).min(90.0);
                return Self { south, north, ..self }.cover();
            }
            CoverDrawing::World => self.band(),
            CoverDrawing::Band => cover::band(self.south, self.north),
            CoverDrawing::Area => cover::area([self.west, self.south, self.east, self.north]),
        };
        Geometry::new(kind, coords, crate::GeometrySpace::wgs84_xy())
    }

    /// What [`cover`](Self::cover) draws for the box.
    fn cover_drawing(self) -> CoverDrawing {
        predicates_step::box_cover(
            self.south == self.north, self.one_meridian(), self.is_pole(), self.south == 0.0,
            (self.west == -180.0, self.east == 180.0), (self.south > -90.0, self.north < 90.0),
        )
    }

    /// The one position of a box without width or height; a pole is written at longitude 0.
    fn place(self) -> Pos {
        [predicates_step::point_longitude(self.is_pole(), self.west), self.south]
    }

    fn is_pole(self) -> bool {
        predicates_step::polar_point(self.south == self.north, self.south.abs() == 90.0)
    }

    fn one_meridian(self) -> bool {
        predicates_step::one_meridian(self.west == self.east, self.west == 180.0, self.east == -180.0)
    }

    /// The box around every longitude.
    fn band(self) -> (Kind, Coords) {
        let shell = |latitude: f64| closed(parallel(latitude, -180.0, 179.5));
        let hole = |latitude: f64| closed(parallel(latitude, 180.0, -179.5));
        match predicates_step::band(self.south > -90.0, self.north < 90.0) {
            Band::Between => (
                Kind::MultiPolygon,
                Coords::Polygons(vec![vec![shell(self.south), hole(self.north)]]),
            ),
            Band::ToTheNorthPole => (
                Kind::MultiPolygon,
                Coords::Polygons(vec![vec![shell(self.south)]]),
            ),
            Band::ToTheSouthPole => (
                Kind::MultiPolygon,
                Coords::Polygons(vec![vec![hole(self.north)]]),
            ),
            // Every direction: the two complementary hemispheres meeting along
            // the equator, which is itself a great circle. A GeometryCollection
            // admits touching polygons without weakening MultiPolygon
            // disjointness, and their dissolved union boundary is empty.
            Band::Everything => {
                let space = crate::GeometrySpace::wgs84_xy();
                let north = vec![[-180.0, 0.0], [-90.0, 0.0], [0.0, 0.0], [90.0, 0.0], [-180.0, 0.0]];
                let south = vec![[-180.0, 0.0], [90.0, 0.0], [0.0, 0.0], [-90.0, 0.0], [-180.0, 0.0]];
                (
                    Kind::GeometryCollection,
                    Coords::Collection(vec![
                        Geometry::new(Kind::Polygon, Coords::Lines(vec![north]), space.clone()),
                        Geometry::new(Kind::Polygon, Coords::Lines(vec![south]), space),
                    ]),
                )
            },
        }
    }

    fn ring(self, west: f64, east: f64) -> Vec<Pos> {
        // Each side starts where the one before it ends.
        let mut ring = parallel(self.south, west, east);
        ring.extend(meridian(east, self.south, self.north).into_iter().skip(1));
        ring.extend(parallel(self.north, east, west).into_iter().skip(1));
        ring.extend(meridian(west, self.north, self.south).into_iter().skip(1));
        ring
    }
}

/// A side of a box along a parallel, in arcs of at most half a degree.
fn parallel(latitude: f64, from: f64, to: f64) -> Vec<Pos> {
    let steps = (((to - from).abs() / 0.5).ceil() as usize).max(1);
    (0..=steps)
        .map(|i| {
            let longitude = if i == steps {
                to
            } else {
                from + (to - from) * i as f64 / steps as f64
            };
            [longitude, latitude]
        })
        .collect()
}

fn meridian(longitude: f64, from: f64, to: f64) -> Vec<Pos> {
    places::along_a_meridian(from, to).into_iter().map(|latitude| [longitude, latitude]).collect()
}

fn closed(mut ring: Vec<Pos>) -> Vec<Pos> {
    ring.extend(ring.first().copied());
    ring
}

impl Classification {
    /// The word for it in the operators and in SQL.
    pub fn name(self) -> &'static str {
        match self {
            Self::Inside => "inside",
            Self::Outside => "outside",
            Self::Uncertain => "uncertain",
            Self::Unknown => "unknown",
        }
    }

    pub fn of_name(name: &str) -> Option<Self> {
        [Self::Inside, Self::Outside, Self::Uncertain, Self::Unknown].into_iter().find(|one| one.name() == name)
    }
}

pub fn classify_box(
    point: Pos,
    accuracy_m: Option<f64>,
    area: BoxRegion,
    work: &mut GeometryWork,
) -> Result<Classification, GeometryRefusal> {
    work.charge(1)?;
    work.allocate(512)?;
    let accuracy = match asked(accuracy_m) {
        Asked::Unknown => return Ok(Classification::Unknown),
        Asked::Refused => return Err(bad_accuracy()),
        Asked::Itself => return Ok(places::settled(false, !area.has(point))),
        Asked::Within(metres) => metres,
    };
    let inside = area.has(point);
    let (south, north, meridians) = places::bounding_sides([area.west, area.south, area.east, area.north]);
    if predicates_step::unbounded(south, north, meridians) {
        return Ok(Classification::Inside);
    }
    let mut distance = parallels_distance(point, area, (south, north), work)?;
    if meridians {
        distance = meridians_distance(point, area, distance, work)?;
    }
    Ok(places::settled(within_slack(distance, accuracy), !inside))
}

/// The distance to the sides of a box along parallels that bound it. They
/// are coordinate ranges, not arcs: the nearest point of one is on the
/// point's own meridian when the range holds it, and an end otherwise.
fn parallels_distance(point: Pos, area: BoxRegion, (south, north): (bool, bool), work: &mut GeometryWork) -> Result<f64, GeometryRefusal> {
    let mut distance = f64::INFINITY;
    for (west, east) in area.parts() {
        for (bounds, latitude) in [(south, area.south), (north, area.north)] {
            if bounds {
                work.charge(4)?;
                distance = distance.min(parallel_distance(point, latitude, west, east));
            }
        }
    }
    Ok(distance)
}

fn parallel_distance(point: Pos, latitude: f64, west: f64, east: f64) -> f64 {
    let within = [point[0], point[0] - 360.0, point[0] + 360.0]
        .into_iter()
        .any(|longitude| west <= longitude && longitude <= east);
    if within {
        point_distance(point, [point[0], latitude])
    } else {
        point_distance(point, [west, latitude]).min(point_distance(point, [east, latitude]))
    }
}

/// The least of `distance` and that to the sides of a box along meridians,
/// which are arcs, halved so no half joins the poles.
fn meridians_distance(point: Pos, area: BoxRegion, mut distance: f64, work: &mut GeometryWork) -> Result<f64, GeometryRefusal> {
    let middle = (area.south + area.north) / 2.0;
    for longitude in [area.west, area.east] {
        for (from, to) in [(area.south, middle), (middle, area.north)] {
            distance = segment_distance(
                (point, point),
                ([longitude, from], [longitude, to]),
                distance,
                work,
            )?;
        }
    }
    Ok(distance)
}

fn paths(geometry: &Geometry) -> Vec<&[Pos]> {
    match &geometry.coords {
        Coords::Collection(members) => members.iter().flat_map(paths).collect(),
        Coords::Empty => vec![],
        Coords::Point(point) => vec![std::slice::from_ref(point)],
        Coords::MultiPoint(points) => points.iter().flatten().map(std::slice::from_ref).collect(),
        Coords::Points(points) => vec![points],
        Coords::Lines(lines) => lines.iter().map(Vec::as_slice).collect(),
        Coords::Polygons(polygons) => polygons.iter().flatten().map(Vec::as_slice).collect(),
    }
}
fn vertices(geometry: &Geometry) -> Vec<Pos> {
    let mut points = Vec::with_capacity(geometry.position_count());
    geometry.for_each(|point| points.push(*point));
    points
}
pub(crate) fn segments(geometry: &Geometry) -> Vec<(Pos, Pos)> {
    #[allow(clippy::indexing_slicing, reason = "`windows(2)` gives slices of two.")]
    fn append(geometry: &Geometry, output: &mut Vec<(Pos, Pos)>) {
        if let Coords::Collection(members) = &geometry.coords {
            for member in members { append(member, output); }
            return;
        }
        if predicates_step::draws_points(geometry.kind == Kind::Point, geometry.kind == Kind::MultiPoint) {
            geometry.for_each(|point| output.push((*point, *point)));
            return;
        }
        let mut path = |points: &[Pos]| output.extend(points.windows(2).map(|pair| (pair[0], pair[1])));
        match &geometry.coords {
            Coords::Points(points) => path(points),
            Coords::Lines(lines) => lines.iter().for_each(|line| path(line)),
            Coords::Polygons(polygons) => polygons.iter().flatten().for_each(|ring| path(ring)),
            Coords::Empty | Coords::Point(_) | Coords::MultiPoint(_) | Coords::Collection(_) => {}
        }
    }

    let mut output = Vec::with_capacity(geometry.position_count());
    append(geometry, &mut output);
    output
}
pub(crate) fn is_area(geometry: &Geometry) -> bool {
    match &geometry.coords {
        Coords::Collection(members) => members.iter().any(is_area),
        _ => predicates_step::draws_area(geometry.kind == Kind::Polygon, geometry.kind == Kind::MultiPolygon),
    }
}
fn point_relation(
    point: Pos,
    geometry: &Geometry,
    work: &mut GeometryWork,
) -> Result<Rel, GeometryRefusal> {
    PreparedTopology::new(geometry, work)?.relation(point, work)
}
pub fn intersects(
    a: &Geometry,
    b: &Geometry,
    work: &mut GeometryWork,
) -> Result<bool, GeometryRefusal> {
    topology(a, b, TopologyPredicate::Intersects, work)
}

/// Boundary-inclusive coverage uses the same exact arrangement as interiors.
pub fn covered_by(
    a: &Geometry,
    b: &Geometry,
    work: &mut GeometryWork,
) -> Result<bool, GeometryRefusal> {
    topology(a, b, TopologyPredicate::CoveredBy, work)
}

/// Whether two geographic positions name one place: every longitude at a pole
/// does, and -180 and 180 are one meridian.
pub fn same_place(a: Pos, b: Pos) -> bool {
    predicates_step::same_place(a == b, a[1] == b[1], a[1].abs() == 90.0, (a[0] - b[0]).abs() == 360.0)
}

/// Geodesic distance on the WGS84 ellipsoid between two ground-profile
/// points, in metres.
pub fn point_distance(a: Pos, b: Pos) -> f64 {
    if same_place(a, b) {
        return 0.0;
    }
    crate::geodesy::inverse(a[1], a[0], b[1], b[0]).s12
}
pub(crate) mod segment_distance;
use segment_distance::segment_distance;

pub fn distance(
    a: &Geometry,
    b: &Geometry,
    work: &mut GeometryWork,
) -> Result<f64, GeometryRefusal> {
    if matches!((&a.coords, &b.coords), (Coords::Point(_), Coords::Point(_))) {
        work.charge(1)?;
        return geometry_point_distance(a, b);
    }
    if intersects(a, b, work)? {
        return Ok(0.0);
    }
    reference_segment_distance(a, &segments(b), work)
}

fn reference_segment_distance(
    a: &Geometry, right: &[(Pos, Pos)], work: &mut GeometryWork,
) -> Result<f64, GeometryRefusal> {
    let left = segments(a);
    if left.is_empty() || right.is_empty() {
        return Ok(f64::INFINITY);
    }
    let mut best = f64::INFINITY;
    for left in left {
        for &right in right {
            work.charge(1)?;
            best = space_segment_distance(&a.space, left, right, best, work)?;
        }
    }
    representable(best)
}

/// Classify a known radius independently of the physical index's classes.
pub fn classify(
    point: Pos,
    accuracy_m: Option<f64>,
    area: &Geometry,
    work: &mut GeometryWork,
) -> Result<Classification, GeometryRefusal> {
    classified(point, accuracy_m, area, Held::Nothing, work)
}

/// The topology that an answer goes by.
#[derive(Clone, Copy)]
enum Held<'a> {
    /// None is held, so one is built.
    Nothing,
    /// It is held, and the work of building it is charged again.
    Charged(&'a PreparedTopology),
    Ready(&'a PreparedTopology),
}

/// The one classification in a shape, prepared or not: the same relation, the
/// same edges and the same steps from them. Only who built the topology
/// differs.
fn classified(
    point: Pos, accuracy_m: Option<f64>, area: &Geometry, held: Held<'_>, work: &mut GeometryWork,
) -> Result<Classification, GeometryRefusal> {
    area.space.validate_kernel()?;
    if !area.space.is_ground() {
        return Err(crate::invalid(
            "Classification requires explicit ground projection",
        ));
    }
    let within = match asked(accuracy_m) {
        Asked::Unknown => return Ok(Classification::Unknown),
        Asked::Refused => return Err(bad_accuracy()),
        Asked::Itself => None,
        Asked::Within(metres) => Some(metres),
    };
    if let Some(accuracy) = within
        && let Coords::Collection(members) = &area.coords
        && is_area(area)
    {
        return collection::classify(point, accuracy, area, members, work);
    }
    by_topology(point, within, area, held, work)
}

/// The classification by the topology that is held, or by one built here.
fn by_topology(
    point: Pos, within: Option<f64>, area: &Geometry, held: Held<'_>, work: &mut GeometryWork,
) -> Result<Classification, GeometryRefusal> {
    let fresh;
    let (relation, topology) = match held {
        Held::Ready(topology) => (topology.relation(point, work)?, topology),
        Held::Charged(topology) => (topology.replay_relation(area, point, work)?, topology),
        Held::Nothing => {
            fresh = PreparedTopology::new(area, work)?;
            (fresh.relation(point, work)?, &fresh)
        },
    };
    match within {
        None => Ok(places::settled(false, relation == Rel::Outside)),
        Some(accuracy) => by_edges(point, accuracy, relation, area, &topology.packed().edges, work),
    }
}

fn bad_accuracy() -> GeometryRefusal { crate::invalid("Accuracy must be finite non-negative metres") }

/// The classification of a position at a known accuracy above zero, from its
/// own relation and its distances to the edges of its topology. Every edge of
/// an area bounds it, but for those along the antimeridian: where another
/// part goes on beyond 180, they are a cut. Only those are asked for what
/// they bound.
fn by_edges(
    point: Pos, accuracy: f64, relation: Rel, area: &Geometry, edges: &[(Pos, Pos)], work: &mut GeometryWork,
) -> Result<Classification, GeometryRefusal> {
    let ends = crate::arcs::seam::Ends::new();
    let may_be_cut = predicates_step::may_be_cut(area.space.frame.is_geographic(), is_area(area));
    let on_seam = |(p, q): (Pos, Pos)| may_be_cut && ends.seam(p) && ends.seam(q);
    let (mut boundary, mut seam) = (f64::INFINITY, f64::INFINITY);
    for &edge in edges {
        let nearest = if on_seam(edge) { &mut seam } else { &mut boundary };
        *nearest = space_segment_distance(&area.space, (point, point), edge, *nearest, work)?;
    }
    let near = match nearest_edges(boundary, seam, accuracy) {
        Edges::Near => true,
        Edges::Apart => false,
        Edges::NearTheSeam => collection::reaches_boundary(point, accuracy, area, &[area], &on_seam, work)?,
    };
    Ok(places::settled(near, relation == Rel::Outside))
}

/// A spherical circle is a query region, independent of storage geometry.
pub fn classify_circle(
    point: Pos,
    accuracy_m: Option<f64>,
    center: Pos,
    radius_m: f64,
    work: &mut GeometryWork,
) -> Result<Classification, GeometryRefusal> {
    work.charge(1)?;
    if !valid_measure(radius_m.to_bits()) {
        return Err(crate::invalid("Radius must be finite non-negative metres"));
    }
    let accuracy = match asked(accuracy_m) {
        Asked::Unknown => return Ok(Classification::Unknown),
        Asked::Refused => return Err(bad_accuracy()),
        Asked::Itself => 0.0,
        Asked::Within(metres) => metres,
    };
    if radius_m >= MAX_POINT_DISTANCE_METRES {
        return Ok(Classification::Inside);
    }
    Ok(places::in_circle(point_distance(point, center), accuracy, radius_m))
}

/// Distance in a declared coordinate space. Topology remains coordinate-linear;
/// this metric never changes the meaning of an XYZ value into a ground value.
pub fn space_point_distance(
    space: &crate::GeometrySpace,
    a: Pos,
    b: Pos,
) -> Result<f64, GeometryRefusal> {
    space.validate_kernel()?;
    if !space.is_ground() {
        return Err(crate::invalid(
            "Point coordinates require their declared dimensions",
        ));
    }
    let distance = match &space.frame {
        crate::CoordinateFrame::Wgs84 => point_distance(a, b),
        crate::CoordinateFrame::Wgs84Sphere { radius_m } => radius_m.get() * crate::sphere::angle(a, b),
        crate::CoordinateFrame::Cartesian { unit, .. } => {
            let largest = [a[0], a[1], b[0], b[1]]
                .into_iter()
                .fold(0.0_f64, |most, value| most.max(value.abs()));
            let (scale, unscale) = if largest > 1e300 { (0.25, 4.0) } else { (1.0, 1.0) };
            libm::hypot((a[0] * scale) - (b[0] * scale), (a[1] * scale) - (b[1] * scale))
                * unit.metres_per_unit.get()
                * unscale
        },
    };
    representable(distance)
}

fn representable(distance: f64) -> Result<f64, GeometryRefusal> {
    if distance.is_finite() {
        Ok(distance)
    } else {
        Err(crate::invalid("Distance exceeds the numerical domain"))
    }
}

/// Conservative distance between all points in two coordinate rectangles.
/// Spherical chord balls and latitude gaps both hold lon/lat-linear pieces;
/// the ellipsoid's smallest curvature radius scales them to WGS84.
fn distance_lower_bound(space: &crate::GeometrySpace, a: [f64; 4], b: [f64; 4]) -> f64 {
    match &space.frame {
        crate::CoordinateFrame::Cartesian { unit, .. } => {
            // Below the computed distance. The foot of a point on a segment is
            // rounded to a few ulps of its coordinates, whatever the distance.
            let largest = a.iter().chain(&b).fold(0.0_f64, |largest, side| largest.max(side.abs()));
            let (scale, unscale) = if largest > 1e300 { (0.25, 4.0) } else { (1.0, 1.0) };
            let horizontal = predicates_w35_step::apart(
                (a[0] * scale, a[2] * scale),
                (b[0] * scale, b[2] * scale),
            );
            let vertical = predicates_w35_step::apart(
                (a[1] * scale, a[3] * scale),
                (b[1] * scale, b[3] * scale),
            );
            let nearest = libm::hypot(horizontal, vertical) * (1.0 - 1e-12)
                - 16.0 * f64::EPSILON * (largest * scale);
            predicates_w35_step::at_least_nothing(nearest) * unit.metres_per_unit.get() * unscale
        },
        frame @ (crate::CoordinateFrame::Wgs84 | crate::CoordinateFrame::Wgs84Sphere { .. }) => {
            let vertical = predicates_w35_step::apart((a[1], a[3]), (b[1], b[3]));
            // A sphere frame measures on the unit sphere these balls live on.
            let (scale, body) = predicates_w35_step::measured_on(frame.sphere_radius_m(), 1.0, LOWER_SCALE, R);
            let ball = |bounds: [f64; 4]| {
                let center = [(bounds[0] + bounds[2]) / 2.0, (bounds[1] + bounds[3]) / 2.0];
                let near = predicates_w35_step::widest_parallel(bounds[1] * bounds[3], bounds[1].abs(), bounds[3].abs())
                    .to_radians();
                let radius = libm::hypot(
                    ((bounds[3] - bounds[1]) / 2.0).to_radians(),
                    ((bounds[2] - bounds[0]) / 2.0).to_radians() * libm::cos(near),
                );
                let (longitude, latitude) = (center[0].to_radians(), center[1].to_radians());
                (
                    [
                        libm::cos(latitude) * libm::cos(longitude),
                        libm::cos(latitude) * libm::sin(longitude),
                        libm::sin(latitude),
                    ],
                    radius,
                )
            };
            let (a, ar) = ball(a);
            let (b, br) = ball(b);
            let chord = libm::hypot(libm::hypot(a[0] - b[0], a[1] - b[1]), a[2] - b[2]);
            predicates_w35_step::at_least_nothing(scale * body * vertical.to_radians().max(chord - ar - br) - body * 1e-12)
        },
    }
}

/// Complete distance between kernel pieces: great elliptic arcs in WGS84,
/// straight lines in a Cartesian frame. WGS84 accepts longitudes one turn past
/// the seam, as trajectory interpolation produces them.
pub fn segments_distance(
    space: &crate::GeometrySpace,
    left: [Pos; 2],
    right: [Pos; 2],
    work: &mut GeometryWork,
) -> Result<f64, GeometryRefusal> {
    space.validate_kernel()?;
    if !space.is_ground() {
        return Err(crate::invalid("Segment distance requires XY coordinates"));
    }
    work.charge(4)?;
    work.allocate(std::mem::size_of::<[Pos; 4]>())?;
    for point in left.iter().chain(&right) {
        validate_segment_coordinate(*point, space.frame.is_geographic())?;
    }
    // Great elliptic arcs have no seam: longitudes a turn apart are the same
    // direction.
    let best = space_segment_distance(
        space,
        (left[0], left[1]),
        (right[0], right[1]),
        f64::INFINITY,
        work,
    )?;
    if !best.is_finite() {
        return Err(crate::invalid(
            "Segment distance exceeds the numerical domain",
        ));
    }
    Ok(best)
}

fn validate_segment_coordinate(point: Pos, geographic: bool) -> Result<(), GeometryRefusal> {
    if point.iter().any(|coordinate| !coordinate.is_finite()) {
        return Err(crate::invalid("Segment coordinates must be finite"));
    }
    if predicates_step::beyond_turns(geographic, crate::boxes::holds(&[-540.0, -90.0, 540.0, 90.0], point[0], point[1])) {
        return Err(crate::invalid(
            "Segment coordinates exceed adjacent WGS84 turns",
        ));
    }
    Ok(())
}

#[derive(serde::Serialize)]
pub struct ArcDistanceBounds {
    lower: f64,
    upper: f64,
}

/// Bracket each point's distance from a WGS84 great elliptic arc. The nearest
/// point on the auxiliary sphere gives a lower bound by angle and an upper
/// bound by taking the geodesic distance to its coordinate on the ellipsoid.
pub fn point_arc_distance_bounds(
    space: &crate::GeometrySpace,
    points: &[Pos],
    [start, end]: [Pos; 2],
    work: &mut GeometryWork,
) -> Result<Vec<ArcDistanceBounds>, GeometryRefusal> {
    if space != &crate::GeometrySpace::wgs84_xy() {
        return Err(crate::unsupported_space(
            "Arc distance bounds require WGS84 XY",
        ));
    }
    if !predicates_step::tier_holds(points.len(), crate::LARGE.coordinates) {
        return Err(crate::LARGE.over(
            "Too many arc distance points".into(),
            crate::TierBound::Positions,
        ));
    }
    validate_segment_coordinate(start, true)?;
    validate_segment_coordinate(end, true)?;
    work.allocate(
        std::mem::size_of_val(points) + points.len() * std::mem::size_of::<ArcDistanceBounds>(),
    )?;
    let from = crate::arcs::direction(start);
    let to = crate::arcs::direction(end);
    let arc = crate::arcs::angle(from, to);
    points
        .iter()
        .map(|&point| {
            work.charge(4)?;
            validate_segment_coordinate(point, true)?;
            let (angle, fraction) =
                crate::arcs::nearest_on_arc(crate::arcs::direction(point), from, to);
            Ok(ArcDistanceBounds {
                lower: segment_distance::lower_bound(angle, arc),
                upper: point_distance(point, crate::trajectory::position_at(start, end, fraction)),
            })
        })
        .collect()
}

pub(crate) fn space_segment_distance(
    space: &crate::GeometrySpace,
    a: (Pos, Pos),
    b: (Pos, Pos),
    best: f64,
    work: &mut GeometryWork,
) -> Result<f64, GeometryRefusal> {
    if space.frame == crate::CoordinateFrame::Wgs84 {
        return segment_distance(a, b, best, work);
    }
    if crate::topology::contact(&space.frame, a, b, work)? {
        return Ok(0.0);
    }
    work.charge(4)?;
    let mut distance = best;
    for (point, edge) in [(a.0, b), (a.1, b), (b.0, a), (b.1, a)] {
        distance = distance.min(end_distance(space, point, edge)?);
    }
    Ok(distance)
}

/// The distance from an end of one piece to another piece that it does not
/// meet. Two great-circle arcs or straight lines that do not meet are nearest
/// at an end of one.
fn end_distance(space: &crate::GeometrySpace, p: Pos, edge: (Pos, Pos)) -> Result<f64, GeometryRefusal> {
    if let Some(radius) = space.frame.sphere_radius_m() {
        return Ok(radius * crate::sphere::point_arc_angle(p, edge.0, edge.1));
    }
    space.validate_kernel()?;
    if !space.is_ground() {
        return Err(crate::invalid(
            "Point coordinates require their declared dimensions",
        ));
    }
    let largest = [p[0], p[1], edge.0[0], edge.0[1], edge.1[0], edge.1[1]]
        .into_iter()
        .fold(0.0_f64, |most, value| most.max(value.abs()));
    let (scale, unscale) = if largest > 1e300 { (0.25, 4.0) } else { (1.0, 1.0) };
    let p = [p[0] * scale, p[1] * scale];
    let a = [edge.0[0] * scale, edge.0[1] * scale];
    let b = [edge.1[0] * scale, edge.1[1] * scale];
    let d = [b[0] - a[0], b[1] - a[1]];
    let length = libm::hypot(d[0], d[1]);
    let target = if predicates_w35_step::is_one_position(length) {
        a
    } else {
        let unit = [d[0] / length, d[1] / length];
        let t = ((p[0] - a[0]) * unit[0] + (p[1] - a[1]) * unit[1]).clamp(0.0, length);
        [a[0] + t * unit[0], a[1] + t * unit[1]]
    };
    let crate::CoordinateFrame::Cartesian { unit, .. } = &space.frame else {
        return Ok(point_distance(p, target) * unscale);
    };
    Ok(libm::hypot(p[0] - target[0], p[1] - target[1]) * unit.metres_per_unit.get() * unscale)
}

/// Point distance, including explicitly scaled Cartesian height ordinates.
/// It never interprets XYZ surfaces as volumes or discards the third ordinate.
pub fn geometry_point_distance(left: &Geometry, right: &Geometry) -> Result<f64, GeometryRefusal> {
    left.space.validate_kernel()?;
    if left.space != right.space {
        return Err(crate::invalid(
            "Spatial operands require the same coordinate space",
        ));
    }
    let (Coords::Point(a), Coords::Point(b)) = (&left.coords, &right.coords) else {
        return Err(crate::invalid("Point distance requires Point operands"));
    };
    if left.space.is_ground() {
        return space_point_distance(&left.space, *a, *b);
    }
    height_distance(left, right, *a, *b)
}

/// The third ordinate of an XYZ point.
fn height(geometry: &Geometry) -> Result<f64, GeometryRefusal> {
    match geometry.heights.as_deref() {
        Some(&[height]) => Ok(height),
        _ => Err(crate::invalid("XYZ Point requires its third ordinate")),
    }
}

/// The distance of two points of one Cartesian XYZ space.
fn height_distance(left: &Geometry, right: &Geometry, a: Pos, b: Pos) -> Result<f64, GeometryRefusal> {
    let (
        crate::CoordinateFrame::Cartesian { unit, .. },
        crate::Dimensions::Xyz {
            unit: vertical_unit,
            ..
        },
    ) = (&left.space.frame, &left.space.dimensions)
    else {
        return Err(crate::invalid(
            "XYZ distance requires a Cartesian coordinate frame",
        ));
    };
    let (za, zb) = (height(left)?, height(right)?);
    let largest = [a[0], a[1], b[0], b[1], za, zb]
        .into_iter()
        .fold(0.0_f64, |most, value| most.max(value.abs()));
    let (scale, unscale) = if largest > 1e300 { (0.25, 4.0) } else { (1.0, 1.0) };
    let horizontal = libm::hypot((a[0] * scale) - (b[0] * scale), (a[1] * scale) - (b[1] * scale))
        * unit.metres_per_unit.get();
    let vertical = ((za * scale) - (zb * scale)) * vertical_unit.metres_per_unit.get();
    let distance = libm::hypot(horizontal, vertical) * unscale;
    representable(distance)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{CoordinateFrame, GeometrySpace, LinearUnit, SegmentModel};

    #[test]
    fn cartesian_end_distance_scales_extreme_segments_without_overflow() -> Result<(), GeometryRefusal> {
        let space = GeometrySpace {
            frame: CoordinateFrame::Cartesian {
                name: "local".into(),
                unit: LinearUnit::metre(),
            },
            segments: SegmentModel::CoordinateLinear,
            ..GeometrySpace::wgs84_xy()
        };
        let line = Geometry::new(
            Kind::LineString,
            Coords::Points(vec![[-1e308, 0.0], [1e308, 0.0]]),
            space.clone(),
        );
        let point = Geometry::new(Kind::Point, Coords::Point([0.0, 1.0]), space);
        let found = distance(&line, &point, &mut GeometryWork::default())?;
        assert!((found - 1.0).abs() < 1e-9, "{found}");
        Ok(())
    }

    #[test]
    fn cartesian_distance_ignores_non_minimal_endpoint_overflow_and_refuses_true_overflow()
    -> Result<(), GeometryRefusal> {
        use super::prepared::{Preparation, PreparedGeometry};

        let space = GeometrySpace {
            frame: CoordinateFrame::Cartesian {
                name: "local".into(),
                unit: LinearUnit::metre(),
            },
            segments: SegmentModel::CoordinateLinear,
            ..GeometrySpace::wgs84_xy()
        };
        let mut work = GeometryWork::default();

        let line = Geometry::new(
            Kind::LineString,
            Coords::Points(vec![[-1e308, 0.0], [1e308, 0.0]]),
            space.clone(),
        );
        let near_end = Geometry::new(Kind::Point, Coords::Point([1e308, 1.0]), space.clone());
        let d_line = distance(&line, &near_end, &mut work)?;
        assert!((d_line - 1.0).abs() < 1e-9, "{d_line}");
        for preparation in [Preparation::Metric, Preparation::Topology] {
            let p_line = PreparedGeometry::new(line.clone(), preparation, &mut work)?;
            let p_point = PreparedGeometry::new(near_end.clone(), preparation, &mut work)?;
            let d_prep = p_line.distance(&p_point, &mut work)?;
            assert!((d_prep - 1.0).abs() < 1e-9, "{d_prep}");
        }

        let mp = Geometry::new(
            Kind::MultiPoint,
            Coords::MultiPoint(vec![Some([-1e308, 0.0]), Some([1e308, 0.0])]),
            space.clone(),
        );
        let d_mp = distance(&mp, &near_end, &mut work)?;
        assert!((d_mp - 1.0).abs() < 1e-9, "{d_mp}");
        let p_mp = PreparedGeometry::new(mp, Preparation::Metric, &mut work)?;
        let p_near = PreparedGeometry::new(near_end, Preparation::Metric, &mut work)?;
        let d_mp_prep = p_mp.distance(&p_near, &mut work)?;
        assert!((d_mp_prep - 1.0).abs() < 1e-9, "{d_mp_prep}");

        let west = Geometry::new(Kind::Point, Coords::Point([-1e308, 0.0]), space.clone());
        let east = Geometry::new(Kind::Point, Coords::Point([1e308, 0.0]), space.clone());
        let err = distance(&west, &east, &mut work).expect_err("infinite point distance");
        assert!(err.message.contains("Distance exceeds the numerical domain"), "{err:?}");

        let west_mp = Geometry::new(
            Kind::MultiPoint,
            Coords::MultiPoint(vec![Some([-1e308, 0.0])]),
            space,
        );
        let err_mp = distance(&west_mp, &east, &mut work).expect_err("infinite multipoint distance");
        assert!(err_mp.message.contains("Distance exceeds the numerical domain"), "{err_mp:?}");
        let p_west_mp = PreparedGeometry::new(west_mp, Preparation::Metric, &mut work)?;
        let p_east = PreparedGeometry::new(east, Preparation::Metric, &mut work)?;
        let err_prep = p_west_mp.distance(&p_east, &mut work).expect_err("infinite prepared distance");
        assert!(err_prep.message.contains("Distance exceeds the numerical domain"), "{err_prep:?}");
        Ok(())
    }

    #[test]
    fn cartesian_sub_metre_units_agree_across_point_multipoint_and_prepared_distance()
    -> Result<(), GeometryRefusal> {
        use super::prepared::{Preparation, PreparedGeometry};

        let foot = LinearUnit {
            metres_per_unit: crate::Positive::new(0.3048).map_err(crate::invalid)?,
        };
        let feet_space = GeometrySpace {
            frame: CoordinateFrame::Cartesian {
                name: "feet".into(),
                unit: foot,
            },
            segments: SegmentModel::CoordinateLinear,
            ..GeometrySpace::wgs84_xy()
        };
        let mut work = GeometryWork::default();

        let west = Geometry::new(Kind::Point, Coords::Point([-9e307, 0.0]), feet_space.clone());
        let east = Geometry::new(Kind::Point, Coords::Point([9e307, 0.0]), feet_space.clone());
        let expected = 5.4864e307;

        let d_pt = distance(&west, &east, &mut work)?;
        assert!(((d_pt - expected) / expected).abs() < 1e-12, "{d_pt}");

        let west_mp = Geometry::new(
            Kind::MultiPoint,
            Coords::MultiPoint(vec![Some([-9.5e307, 0.0]), Some([-9e307, 0.0])]),
            feet_space.clone(),
        );
        let d_mp = distance(&west_mp, &east, &mut work)?;
        assert_eq!(d_mp.to_bits(), d_pt.to_bits(), "mp={d_mp} pt={d_pt}");

        for preparation in [Preparation::Metric, Preparation::Topology] {
            let p_mp = PreparedGeometry::new(west_mp.clone(), preparation, &mut work)?;
            let p_east = PreparedGeometry::new(east.clone(), preparation, &mut work)?;
            let d_prep = p_mp.distance(&p_east, &mut work)?;
            assert_eq!(d_prep.to_bits(), d_pt.to_bits(), "prep={d_prep} pt={d_pt}");
        }

        // Cartesian XYZ in feet scales without premature overflow too.
        let feet_xyz = GeometrySpace {
            frame: CoordinateFrame::Cartesian {
                name: "feet-xyz".into(),
                unit: foot,
            },
            dimensions: crate::Dimensions::Xyz {
                vertical: crate::VerticalReference::CartesianAxis,
                unit: foot,
            },
            segments: SegmentModel::CoordinateLinear,
            ..GeometrySpace::wgs84_xy()
        };
        let mut west_xyz = Geometry::new(Kind::Point, Coords::Point([-9e307, 0.0]), feet_xyz.clone());
        west_xyz.heights = Some(vec![0.0]);
        let mut east_xyz = Geometry::new(Kind::Point, Coords::Point([9e307, 0.0]), feet_xyz);
        east_xyz.heights = Some(vec![0.0]);
        let d_xyz = distance(&west_xyz, &east_xyz, &mut work)?;
        assert_eq!(d_xyz.to_bits(), d_pt.to_bits(), "xyz={d_xyz} pt={d_pt}");

        // Metres (`1.0`) still refuse true overflow across Point, MultiPoint, and PreparedGeometry.
        let metre_space = GeometrySpace {
            frame: CoordinateFrame::Cartesian {
                name: "metres".into(),
                unit: LinearUnit::metre(),
            },
            segments: SegmentModel::CoordinateLinear,
            ..GeometrySpace::wgs84_xy()
        };
        let m_west = Geometry::new(Kind::Point, Coords::Point([-1e308, 0.0]), metre_space.clone());
        let m_east = Geometry::new(Kind::Point, Coords::Point([1e308, 0.0]), metre_space.clone());
        let m_mp = Geometry::new(
            Kind::MultiPoint,
            Coords::MultiPoint(vec![Some([-1e308, 0.0])]),
            metre_space,
        );
        let err_pt = distance(&m_west, &m_east, &mut work).expect_err("metre point overflow");
        let err_mp = distance(&m_mp, &m_east, &mut work).expect_err("metre multipoint overflow");
        let p_m_mp = PreparedGeometry::new(m_mp, Preparation::Metric, &mut work)?;
        let p_m_east = PreparedGeometry::new(m_east, Preparation::Metric, &mut work)?;
        let err_prep = p_m_mp.distance(&p_m_east, &mut work).expect_err("metre prepared overflow");
        for err in [err_pt, err_mp, err_prep] {
            assert!(err.message.contains("Distance exceeds the numerical domain"), "{err:?}");
        }
        Ok(())
    }
}
