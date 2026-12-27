//! How a WGS84 geometry stands to a closed longitude/latitude box, without
//! densifying the box. A box's sides are two meridians, which are great
//! elliptic arcs, and two parallels, which are not. A geometry's edges are
//! great elliptic arcs: each lies in a plane through the ellipsoid's centre,
//! so its auxiliary-sphere direction `[cos λ, sin λ, t]` satisfies
//! `n_x cos λ + n_y sin λ + n_z t = 0` for the plane's normal `n`, and a
//! parallel is a constant `t = (1 − f) tan φ`. Along an edge that misses the
//! poles the longitude is monotonic, so the edge meets the box exactly where
//! its part between the box's meridians reaches the box's latitudes; that
//! part's latitudes run between its ends and the plane's vertex, when the
//! vertex lies on it. An edge whose plane holds the poles runs along one or
//! two meridians. An edge against a corner of the box is the sign of a
//! determinant, and its highest and lowest points against a parallel are signs
//! of rational numbers, so both are decided exactly on the directions. Where
//! no edge of an area meets the box, the area holds the whole box or none of
//! it, and the box's middle settles which: an edge that passes a corner by
//! less than rounding can leave that corner on either side.
//!
//! Positions keep the [`BoxRegion`] rule of `classify_box`: longitudes -180
//! and 180 name one meridian, and every longitude at a pole names the pole.
use std::cmp::Ordering;

use crate::{
    Coords, Geometry, GeometryRefusal, GeometryWork, Kind, Pos,
    arcs::{self, Point, Vector, direction},
    predicates::{
        BoxRegion, box_sides,
        latitudes::{
            LeftOut, every_longitude, higher, holds, leaves_its_meridian, left_out, lower, meridian_meets, meridian_within,
            overlap, shorter_way,
        },
        prepared::PreparedGeometry,
    },
};

#[path = "box_relation_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod box_relation_step;
#[path = "box_relation_w33_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod box_relation_w33_step;
use box_relation_step::{self as step, Ends};
use box_relation_w33_step as box_step;

impl BoxRegion {
    // At a shared latitude two closed circular intervals meet exactly when
    // either contains the other's starting meridian. A shared pole suffices.
    pub(super) fn meets_box(self, other: Self, work: &mut GeometryWork) -> Result<bool, GeometryRefusal> {
        work.charge(4)?;
        let (latitude, north) = (self.south.max(other.south), self.north.min(other.north));
        Ok(box_step::boxes_meet(
            latitude <= north, north == 90.0, self.has([other.west, latitude]), other.has([self.west, latitude]),
        ))
    }

    pub(super) fn covers_box(self, other: Self, work: &mut GeometryWork) -> Result<bool, GeometryRefusal> {
        work.charge(8)?;
        let passes = other.south < self.south || other.north > self.north;
        if let Some(covered) = box_step::covered_by_latitude(passes, other.south == 90.0 || other.north == -90.0) {
            return Ok(covered);
        }
        work.allocate(8 * std::mem::size_of::<(f64, f64)>())?;
        let parts = self.parts();
        Ok(other.parts().into_iter().all(|span| holds_span(&parts, span)))
    }
}

/// Whether one of the `parts` of a box holds the span of longitudes from `west` to `east`.
fn holds_span(parts: &[(f64, f64)], (west, east): (f64, f64)) -> bool {
    let antimeridian = west == east && west.abs() == 180.0;
    parts.iter().any(|&(lo, hi)| box_step::part_holds(antimeridian, lo == -180.0 || hi == 180.0, lo <= west && east <= hi))
}

/// Whether `geometry` meets the closed box: a position of it lies in the box,
/// on its sides included. An empty geometry meets nothing.
pub fn box_intersects(
    geometry: &PreparedGeometry,
    area: BoxRegion,
    work: &mut GeometryWork,
) -> Result<bool, GeometryRefusal> {
    if geometry.is_empty() {
        return Ok(false);
    }
    let lune = Lune::of(area);
    let mut met = false;
    let mut areas = false;
    each_piece(geometry, &mut |piece| {
        work.charge(4)?;
        match piece {
            Piece::Point(p) => met |= area.has(p),
            Piece::Edge(p, q) => {
                for run in edge(p, q, work)? {
                    met |= run.meets(&lune, work)?;
                }
            },
            Piece::Area => areas = true,
        }
        Ok(met)
    })?;
    match step::settled(met, areas) {
        Some(answer) => Ok(answer),
        // No boundary meets the box, so each area holds all of it or none.
        None => geometry.holds(lune.middle(), work),
    }
}

/// Whether every position of `geometry` lies in the closed box. An empty
/// geometry is covered by nothing.
pub fn box_covers(
    geometry: &PreparedGeometry,
    area: BoxRegion,
    work: &mut GeometryWork,
) -> Result<bool, GeometryRefusal> {
    if geometry.is_empty() {
        return Ok(false);
    }
    let lune = Lune::of(area);
    if lune.is_globe() {
        return Ok(true);
    }
    let mut outside = false;
    let mut areas = false;
    each_piece(geometry, &mut |piece| {
        work.charge(4)?;
        match piece {
            Piece::Point(p) => outside |= !area.has(p),
            Piece::Edge(p, q) => {
                for run in edge(p, q, work)? {
                    outside |= !run.within(&lune, work)?;
                }
            },
            Piece::Area => areas = true,
        }
        Ok(outside)
    })?;
    match step::settled(outside, areas) {
        Some(reaches_out) => Ok(!reaches_out),
        None => holds_none(geometry, &lune.outside(work)?, work),
    }
}

/// Whether no area of the geometry holds one of `points`. Every boundary lies in the box, so each part of the box's
/// complement lies wholly inside or wholly outside each area: one point settles it.
fn holds_none(geometry: &PreparedGeometry, points: &[Point], work: &mut GeometryWork) -> Result<bool, GeometryRefusal> {
    for point in points {
        if geometry.holds_at(point, work)? {
            return Ok(false);
        }
    }
    Ok(true)
}

/// The box with both meridians as written, even when it crosses the seam.
#[derive(Clone, Copy)]
struct Lune {
    west: f64,
    east: f64,
    south: f64,
    north: f64,
}

impl Lune {
    fn of(area: BoxRegion) -> Self {
        Self { west: area.west, east: area.east, south: area.south, north: area.north }
    }

    /// The position farthest from the box's sides, which is the box itself
    /// where the box is one position.
    fn middle(&self) -> Pos {
        let middle = (self.west + self.east) / 2.0;
        let longitude = if self.west > self.east { middle - 180.0_f64.copysign(middle) } else { middle };
        [longitude, (self.south + self.north) / 2.0]
    }

    fn every_longitude(&self) -> bool { every_longitude(self.west, self.east) }

    fn is_globe(&self) -> bool {
        step::whole_globe(self.every_longitude(), self.south == -90.0, self.north == 90.0)
    }

    /// Clip in the original turn. Only the seam itself can meet a copy of
    /// a side from another turn, and its two names are exactly representable.
    fn clip(&self, from: f64, to: f64) -> Vec<(f64, f64)> {
        if self.every_longitude() {
            return vec![(from, to)];
        }
        let clip = |lo, hi| box_sides::clip(self.west, self.east, lo, hi);
        if from <= to { return clip(from, to); }
        let mut parts = clip(from, 180.0);
        parts.extend(clip(-180.0, to));
        parts
    }

    /// The seam cuts the longitude interval alone. At an interior cut the
    /// original arc plane decides the latitude, just as at a box side.
    fn parts(&self, arc: &Arc) -> Vec<[End; 2]> {
        let end = |longitude: f64| {
            let at = |x: f64| longitude == x || longitude.abs() == 180.0 && x.abs() == 180.0;
            if at(arc.from.0) { End::vertex(arc.west, arc.from.1) }
            else if at(arc.to.0) { End::vertex(arc.east, arc.to.1) }
            else { End::side(longitude) }
        };
        self.clip(arc.from.0, arc.to.0).into_iter().map(|(low, high)| [end(low), end(high)]).collect()
    }

    /// A crossing interval is covered only if both closed pieces are covered.
    fn keeps(&self, from: f64, to: f64) -> bool {
        let keeps = |lo, hi| box_sides::keeps(self.west, self.east, lo, hi);
        self.every_longitude() || if from <= to { keeps(from, to) } else { keeps(from, 180.0) && keeps(-180.0, to) }
    }

    /// One position in each part of the box's complement. A band around
    /// every longitude leaves a cap at each pole it does not reach; any other
    /// box leaves one connected part.
    fn outside(&self, work: &mut GeometryWork) -> Result<Vec<Point>, GeometryRefusal> {
        let mut points = Vec::with_capacity(2);
        for part in left_out(self.every_longitude(), self.south, self.north) {
            match part {
                LeftOut::Pole(latitude) => points.push(Point::vertex(direction([0.0, latitude]))),
                LeftOut::Beside => points.extend(self.beside(work)?),
            }
        }
        Ok(points)
    }

    /// The point of the equator halfway round the gap between the box's
    /// meridians. As a longitude it would round to a side of the box where the
    /// gap is a few roundings wide, so there it is taken exactly between the
    /// sides' directions. Sides that name one direction leave nothing out. That
    /// this lies in the gap rests on `direction`, which must not turn two
    /// neighbouring longitudes round. No contract says so yet.
    fn beside(&self, work: &mut GeometryWork) -> Result<Option<Point>, GeometryRefusal> {
        let gap = if self.west > self.east { self.west - self.east } else { 360.0 - (self.east - self.west) };
        if gap >= 1.0 {
            // Only a derived sample point needs wrapping.
            let middle = shorter_way(0.0, self.east + gap / 2.0);
            return Ok(Some(Point::vertex(direction([middle, 0.0]))));
        }
        let [west, east] = [self.west, self.east].map(|longitude| Point::vertex(direction([longitude, 0.0])));
        if arcs::coincide(&west, &east, work)? {
            return Ok(None);
        }
        arcs::between(&east, &west, work).map(Some)
    }
}

/// One end of an arc's part: a vertex of the arc, or where it passes a side.
#[derive(Clone, Copy)]
struct End {
    /// A direction on the end's meridian.
    meridian: Vector,
    /// The vertex's latitude, or the longitude of the side.
    at: Reach,
}

#[derive(Clone, Copy)]
enum Reach {
    Vertex { latitude: f64 },
    Side { longitude: f64 },
}

impl End {
    fn vertex(meridian: Vector, latitude: f64) -> Self {
        Self { meridian, at: Reach::Vertex { latitude } }
    }

    fn side(longitude: f64) -> Self {
        Self { meridian: direction([longitude, 0.0]), at: Reach::Side { longitude } }
    }
}

/// An arc whose plane misses the poles, from its western end to its eastern
/// one, each as a direction and as (original longitude, latitude).
struct Arc {
    west: Vector,
    east: Vector,
    from: (f64, f64),
    to: (f64, f64),
}

impl Arc {
    /// The latitude of the arc at an end of a part, against `latitude`.
    fn at(&self, end: End, latitude: f64, work: &mut GeometryWork) -> Result<Ordering, GeometryRefusal> {
        Ok(match end.at {
            Reach::Vertex { latitude: own } if own < latitude => Ordering::Less,
            Reach::Vertex { latitude: own } if own > latitude => Ordering::Greater,
            Reach::Vertex { .. } => Ordering::Equal,
            // A position north of an eastward arc is on its left.
            Reach::Side { longitude } =>
                step::arc_against(arcs::exact_sign(self.west, self.east, direction([longitude, latitude]), work)?),
        })
    }

    /// The highest latitude of a part of the arc, against `latitude`.
    fn highest(&self, ends: [End; 2], latitude: f64, work: &mut GeometryWork) -> Result<Ordering, GeometryRefusal> {
        let [low, high] = ends;
        let reached = higher(self.at(low, latitude, work)?, self.at(high, latitude, work)?);
        if !step::may_rise(reached, latitude == 90.0)
            || !step::climbs(arcs::descent(self.west, self.east, low.meridian, work)?)
            || !step::falls(arcs::descent(self.west, self.east, high.meridian, work)?)
        {
            return Ok(reached);
        }
        // It climbs at the western end and falls at the eastern one.
        Ok(higher(reached, arcs::summit(self.west, self.east, height(latitude), work)?))
    }

    /// The lowest latitude of a part of the arc, against `latitude`.
    fn lowest(&self, ends: [End; 2], latitude: f64, work: &mut GeometryWork) -> Result<Ordering, GeometryRefusal> {
        let [low, high] = ends;
        let reached = lower(self.at(low, latitude, work)?, self.at(high, latitude, work)?);
        if !step::may_sink(reached, latitude == -90.0)
            || !step::falls(arcs::descent(self.west, self.east, low.meridian, work)?)
            || !step::climbs(arcs::descent(self.west, self.east, high.meridian, work)?)
        {
            return Ok(reached);
        }
        Ok(lower(reached, step::mirrored(arcs::summit(self.west, self.east, -height(latitude), work)?)))
    }
}

/// The third coordinate of the directions on a parallel: infinite at a pole.
fn height(latitude: f64) -> f64 {
    if latitude.abs() == 90.0 { f64::INFINITY.copysign(latitude) } else { direction([0.0, latitude])[2] }
}

/// One stretch of an edge: a part along one meridian, or an arc whose plane
/// misses the poles.
enum Run {
    /// Latitudes `[from, to]` along one meridian, which the edge's ends may
    /// name by longitudes a rounding apart, `west` and `east`.
    Meridian { west: f64, east: f64, from: f64, to: f64 },
    Arc(Arc),
}

impl Run {
    fn meets(&self, lune: &Lune, work: &mut GeometryWork) -> Result<bool, GeometryRefusal> {
        Ok(match self {
            &Run::Meridian { west, east, from, to } => {
                meridian_meets(!lune.clip(west, east).is_empty(), from, to, lune.south, lune.north)
            },
            Run::Arc(arc) => {
                for ends in lune.parts(arc) {
                    let highest = arc.highest(ends, lune.south, work)?;
                    if step::reaches(highest) && overlap(highest, arc.lowest(ends, lune.north, work)?) {
                        return Ok(true);
                    }
                }
                false
            },
        })
    }

    fn within(&self, lune: &Lune, work: &mut GeometryWork) -> Result<bool, GeometryRefusal> {
        Ok(match self {
            &Run::Meridian { west, east, from, to } => {
                meridian_within(lune.keeps(west, east), from, to, lune.south, lune.north)
            },
            Run::Arc(arc) => {
                let ends = [End::vertex(arc.west, arc.from.1), End::vertex(arc.east, arc.to.1)];
                lune.keeps(arc.from.0, arc.to.0)
                    && holds(arc.lowest(ends, lune.south, work)?, arc.highest(ends, lune.north, work)?)
            },
        })
    }
}

/// The runs of the great elliptic arc from `p` to `q`.
fn edge(p: Pos, q: Pos, work: &mut GeometryWork) -> Result<Vec<Run>, GeometryRefusal> {
    let meridian = |longitude: f64, from: f64, to: f64| Run::Meridian { west: longitude, east: longitude, from, to };
    match step::ends(p == q, p[1].abs() == 90.0, q[1].abs() == 90.0) {
        Ends::Same => Ok(vec![meridian(p[0], p[1], p[1])]),
        // An end at a pole names every meridian: the arc runs along the other end's.
        Ends::FromPole => Ok(vec![meridian(q[0], p[1], q[1])]),
        Ends::ToPole => Ok(vec![meridian(p[0], p[1], q[1])]),
        Ends::Apart => between_poles(p, q, work),
    }
}

/// The runs of an edge between two positions of which neither is a pole.
fn between_poles(p: Pos, q: Pos, work: &mut GeometryWork) -> Result<Vec<Run>, GeometryRefusal> {
    let meridian = |longitude: f64, from: f64, to: f64| Run::Meridian { west: longitude, east: longitude, from, to };
    let (a, b) = (direction(p), direction(q));
    let turn = a[0] * b[1] - a[1] * b[0];
    let near_half_turn = box_sides::are_opposite(turn, a[0] * b[0] + a[1] * b[1]);
    let eastward = arcs::exact_sign(a, b, [0.0, 0.0, 1.0], work)?;
    if near_half_turn && eastward == 0 {
        // The plane contains the axis and the horizontal directions oppose.
        // The initial tangent points toward the pole on the minor arc.
        // Admission excludes antipodal ends.
        let pole = if arcs::descent(a, b, a, work)? < 0 { 90.0 } else { -90.0 };
        return Ok(vec![meridian(p[0], p[1], pole), meridian(q[0], pole, q[1])]);
    }
    // A turn against the written order crosses the seam unless the
    // directions of neighbouring meridians have rounded past each other.
    // Near half a turn only the exact sign can distinguish the two routes.
    let ordered = leaves_its_meridian(eastward, p[0], q[0]);
    if eastward == 0 || !ordered && !near_half_turn && (p[0] - q[0]).abs() <= 180.0 {
        let (west, east) = (p[0].min(q[0]), p[0].max(q[0]));
        if west == -180.0 && east == 180.0 {
            return Ok(vec![meridian(west, p[1], q[1])]);
        }
        return Ok(vec![Run::Meridian { west, east, from: p[1], to: q[1] }]);
    }
    let (start, end) = ((p[0], p[1]), (q[0], q[1]));
    Ok(vec![Run::Arc(if eastward > 0 {
        Arc { west: a, east: b, from: start, to: end }
    } else {
        Arc { west: b, east: a, from: end, to: start }
    })])
}

enum Piece {
    Point(Pos),
    Edge(Pos, Pos),
    /// The geometry holds an area, whose interior one point settles.
    Area,
}

/// Visits each position and edge of a geometry until `visit` answers true.
fn each_piece(
    geometry: &Geometry,
    visit: &mut dyn FnMut(Piece) -> Result<bool, GeometryRefusal>,
) -> Result<bool, GeometryRefusal> {
    match (&geometry.coords, geometry.kind) {
        (Coords::Empty, _) => Ok(false),
        (Coords::Point(p), _) => visit(Piece::Point(*p)),
        (Coords::MultiPoint(points), _) => each_point(points.iter().flatten(), visit),
        (Coords::Points(points), kind) => each_of_points(points, kind, visit),
        (Coords::Lines(rings), Kind::Polygon) => each_ring(rings, visit),
        (Coords::Lines(lines), _) => each_line(lines, visit),
        (Coords::Polygons(polygons), _) => each_ring(polygons.iter().flatten(), visit),
        (Coords::Collection(members), _) => each_member(members, visit),
    }
}

/// The edges of a line, or the positions of any other geometry that has only positions.
fn each_of_points(
    points: &[Pos],
    kind: Kind,
    visit: &mut dyn FnMut(Piece) -> Result<bool, GeometryRefusal>,
) -> Result<bool, GeometryRefusal> {
    if kind == Kind::LineString { each_edge(points, visit) } else { each_point(points, visit) }
}

/// Visits an area, and then the edges of its rings.
fn each_ring<'g>(
    rings: impl IntoIterator<Item = &'g Vec<Pos>>,
    visit: &mut dyn FnMut(Piece) -> Result<bool, GeometryRefusal>,
) -> Result<bool, GeometryRefusal> {
    Ok(visit(Piece::Area)? || each_line(rings, visit)?)
}

fn each_member(
    members: &[Geometry],
    visit: &mut dyn FnMut(Piece) -> Result<bool, GeometryRefusal>,
) -> Result<bool, GeometryRefusal> {
    for member in members {
        if each_piece(member, visit)? {
            return Ok(true);
        }
    }
    Ok(false)
}

fn each_point<'g>(
    points: impl IntoIterator<Item = &'g Pos>,
    visit: &mut dyn FnMut(Piece) -> Result<bool, GeometryRefusal>,
) -> Result<bool, GeometryRefusal> {
    for p in points {
        if visit(Piece::Point(*p))? {
            return Ok(true);
        }
    }
    Ok(false)
}

fn each_line<'g>(
    lines: impl IntoIterator<Item = &'g Vec<Pos>>,
    visit: &mut dyn FnMut(Piece) -> Result<bool, GeometryRefusal>,
) -> Result<bool, GeometryRefusal> {
    for line in lines {
        if each_edge(line, visit)? {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Visits the edges of one line, or its position where it has only one.
fn each_edge(
    points: &[Pos],
    visit: &mut dyn FnMut(Piece) -> Result<bool, GeometryRefusal>,
) -> Result<bool, GeometryRefusal> {
    if step::lone_position(points.len()) {
        return each_point(points, visit);
    }
    for pair in points.windows(2) {
        if let &[from, to] = pair
            && visit(Piece::Edge(from, to))?
        {
            return Ok(true);
        }
    }
    Ok(false)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{GeometrySpace, predicates::prepared::Preparation};

    fn prepared(kind: Kind, coords: Coords) -> PreparedGeometry {
        PreparedGeometry::new(Geometry::new(kind, coords, GeometrySpace::wgs84_xy()), Preparation::Topology, &mut GeometryWork::default())
            .expect("prepared")
    }

    fn square(west: f64, south: f64, east: f64, north: f64) -> Vec<Pos> {
        vec![[west, south], [east, south], [east, north], [west, north], [west, south]]
    }

    fn area(west: f64, south: f64, east: f64, north: f64) -> BoxRegion {
        BoxRegion { west, south, east, north }
    }

    #[test]
    fn an_edge_meets_a_box_by_its_bulge_and_not_by_its_corners() -> Result<(), GeometryRefusal> {
        let work = &mut GeometryWork::default();
        // An edge between two corners at 60 degrees bows north of the parallel.
        let line = prepared(Kind::LineString, Coords::Points(vec![[0.0, 60.0], [90.0, 60.0]]));
        assert!(box_intersects(&line, area(40.0, 60.5, 50.0, 70.0), work)?);
        assert!(!box_covers(&line, area(0.0, 60.0, 90.0, 60.4), work)?);
        assert!(box_covers(&line, area(0.0, 60.0, 90.0, 70.0), work)?);
        assert!(!box_intersects(&line, area(100.0, 0.0, 110.0, 80.0), work)?);
        Ok(())
    }

    #[test]
    fn holes_the_seam_and_poles_follow_the_box_rule() -> Result<(), GeometryRefusal> {
        let work = &mut GeometryWork::default();
        let holed = prepared(Kind::Polygon, Coords::Lines(vec![square(0.0, 0.0, 20.0, 20.0), square(5.0, 5.0, 15.0, 15.0).into_iter().rev().collect()]));
        assert!(!box_intersects(&holed, area(8.0, 8.0, 12.0, 12.0), work)?, "a box in the hole");
        assert!(box_intersects(&holed, area(1.0, 1.0, 2.0, 2.0), work)?, "a box in the shell");
        assert!(box_covers(&holed, area(-1.0, -1.0, 21.0, 21.0), work)?);
        let seam = prepared(Kind::LineString, Coords::Points(vec![[179.5, 1.0], [-179.5, 1.0]]));
        assert!(box_intersects(&seam, area(179.9, 0.0, -179.9, 2.0), work)?);
        assert!(box_intersects(&seam, area(-180.0, 0.0, -179.9, 2.0), work)?);
        assert!(!box_intersects(&seam, area(-179.0, 0.0, 179.0, 2.0), work)?);
        assert!(box_covers(&seam, area(179.0, 0.0, -179.0, 2.0), work)?);
        let polar = prepared(Kind::LineString, Coords::Points(vec![[0.0, 80.0], [180.0, 80.0]]));
        assert!(box_intersects(&polar, area(90.0, 85.0, 91.0, 90.0), work)?, "the pole is in every box reaching it");
        assert!(!box_covers(&polar, area(-10.0, 70.0, 10.0, 90.0), work)?);
        Ok(())
    }

    #[test]
    fn a_polygon_holding_the_box_meets_it_and_a_clockwise_shell_is_not_covered() -> Result<(), GeometryRefusal> {
        let work = &mut GeometryWork::default();
        let large = prepared(Kind::Polygon, Coords::Lines(vec![square(-30.0, -30.0, 30.0, 30.0)]));
        assert!(box_intersects(&large, area(-1.0, -1.0, 1.0, 1.0), work)?);
        assert!(!box_covers(&large, area(-1.0, -1.0, 1.0, 1.0), work)?);
        let rest = prepared(Kind::Polygon, Coords::Lines(vec![square(0.0, 0.0, 1.0, 1.0).into_iter().rev().collect()]));
        assert!(!box_covers(&rest, area(-2.0, -2.0, 3.0, 3.0), work)?, "a clockwise shell holds the rest of the globe");
        assert!(box_covers(&rest, area(-180.0, -90.0, 180.0, 90.0), work)?);
        let empty = prepared(Kind::Polygon, Coords::Empty);
        assert!(!box_intersects(&empty, area(-180.0, -90.0, 180.0, 90.0), work)?);
        Ok(())
    }

    #[test]
    fn a_near_half_turn_can_cross_the_equator_without_reaching_either_pole() -> Result<(), GeometryRefusal> {
        let work = &mut GeometryWork::default();
        for latitude in [0.0, 10.0] {
            for sign in [-1.0_f64, 1.0] {
                let p = [0.0, latitude];
                let q = [sign * 179.999_999_999_999_9, -latitude];
                let middle = sign * 90.0;
                let band = area(q[0].min(0.0), -latitude, q[0].max(0.0), latitude);
                for ends in [[p, q], [q, p]] {
                    let line = prepared(Kind::LineString, Coords::Points(ends.to_vec()));
                    assert!(box_intersects(&line, area(middle, 0.0, middle, 0.0), work)?, "{ends:?}");
                    assert!(box_covers(&line, band, work)?, "{ends:?}");
                    assert!(!box_intersects(&line, area(-180.0, -90.0, 180.0, -80.0), work)?);
                    assert!(!box_intersects(&line, area(-180.0, 80.0, 180.0, 90.0), work)?);
                    assert!(!box_intersects(&line, area(-middle, -90.0, -middle, 90.0), work)?);
                }
            }
        }
        Ok(())
    }

    #[test]
    fn exact_orientation_breaks_a_rounded_half_turn_tie() -> Result<(), GeometryRefusal> {
        let work = &mut GeometryWork::default();
        let (p, q) = ([-1e-14_f64, 0.0], [180.0, 0.0]);
        assert_eq!(q[0] - p[0], 180.0);
        for [a, b] in [[p, q], [q, p]] {
            let line = prepared(Kind::LineString, Coords::Points(vec![a, b]));
            assert!(box_intersects(&line, area(-91.0, -1.0, -89.0, 1.0), work)?);
            assert!(!box_intersects(&line, area(89.0, -1.0, 91.0, 1.0), work)?);
            assert!(box_covers(&line, area(-180.0, 0.0, 0.0, 0.0), work)?);
            let [west, _, east, _] = arcs::arc_bounds(a, b);
            assert!(west <= -90.0 && east >= -90.0 || west <= 270.0 && east >= 270.0);
        }
        Ok(())
    }

    #[test]
    fn unwrapping_a_near_half_turn_preserves_the_small_endpoint_in_both_directions() -> Result<(), GeometryRefusal> {
        let work = &mut GeometryWork::default();
        for sign in [1.0, -1.0] {
            let seam = [sign * 180.0, 0.0];
            let line = |x, reverse| {
                let end = [sign * x, 0.0];
                let points = if reverse { vec![end, seam] } else { vec![seam, end] };
                prepared(Kind::LineString, Coords::Points(points))
            };
            let (outside, short) = if sign > 0.0 {
                (area(0.0, -1.0, 10.0, 1.0), area(-180.0, 0.0, -2.5e-14, 0.0))
            } else {
                (area(-10.0, -1.0, 0.0, 1.0), area(2.5e-14, 0.0, 180.0, 0.0))
            };
            for reverse in [false, true] {
                assert!(!box_intersects(&line(-1e-14, reverse), outside, work)?);
                assert!(!box_covers(&line(-2e-14, reverse), short, work)?);
                assert!(box_covers(&line(-2.5e-14, reverse), short, work)?);
            }
        }
        Ok(())
    }

    fn check_both_orders(p: Pos, q: Pos, region: BoxRegion, expected: (bool, bool)) -> Result<(), GeometryRefusal> {
        let relation = |ends: [Pos; 2]| -> Result<_, GeometryRefusal> {
            let line = prepared(Kind::LineString, Coords::Points(ends.to_vec()));
            let work = &mut GeometryWork::default();
            Ok((box_intersects(&line, region, work)?, box_covers(&line, region, work)?))
        };
        let forward = relation([p, q])?;
        assert_eq!(forward, relation([q, p])?, "{p:?} {q:?}");
        assert_eq!(forward, expected, "{p:?} {q:?}");
        Ok(())
    }

    #[test]
    fn crossing_arcs_keep_every_bit_of_both_longitudes() -> Result<(), GeometryRefusal> {
        let u = 360.0_f64.next_up() - 360.0;
        let x = 90.0_f64.next_up();
        for (west, east, outside) in [
            (180.0, -18.2 * u, area(-17.8 * u, -1.0, 10.0, 1.0)),
            (179.0, -1.5 - 0.2 * u, area(-1.5 + 0.2 * u, -1.0, 10.0, 1.0)),
            (x, -x, area(90.0, -1.0, 90.0, 1.0)),
        ] {
            let (p, q) = ([west, 0.0], [east, 0.0]);
            check_both_orders(p, q, outside, (false, false))?;
            check_both_orders(p, q, area(west, 0.0, east, 0.0), (true, true))?;
            check_both_orders(p, q, area(west, 0.0, east.next_down(), 0.0), (true, false))?;
            check_both_orders(p, q, area(east, 0.0, east, 0.0), (true, false))?;
            check_both_orders([-west, 0.0], [-east, 0.0], area(-outside.east, -1.0, -outside.west, 1.0), (false, false))?;
        }
        check_both_orders([180.0, 0.0], [-18.2 * u, 0.0], area(-180.0, 0.0, -18.2 * u, 0.0), (true, true))
    }

    #[test]
    fn seam_cuts_compare_latitudes_on_the_original_plane() -> Result<(), GeometryRefusal> {
        let (p, q) = ([170.0, 30.0], [-170.0, -30.0]);
        for seam in [-180.0, 180.0] {
            check_both_orders(p, q, area(seam, 0.0, seam, 0.0), (true, false))?;
            check_both_orders(p, q, area(seam, 1e-14, seam, 30.0), (false, false))?;
            check_both_orders([180.0, 1.0], [-180.0, 2.0], area(seam, 1.0, seam, 2.0), (true, true))?;
        }
        check_both_orders(p, q, area(179.0, 0.0, -179.0, 0.0), (true, false))?;
        check_both_orders(p, q, area(-175.0, -1.0, 175.0, 1.0), (false, false))?;
        check_both_orders(p, q, area(170.0, -30.0, -170.0, 30.0), (true, true))?;
        let (p, q) = ([170.0, 45.0], [-170.0, 45.0]);
        check_both_orders(p, q, area(170.0, 45.0, -170.0, 45.4), (true, false))?;
        check_both_orders(p, q, area(170.0, 45.0, -170.0, 45.5), (true, true))
    }

    #[test]
    fn a_polar_bulge_and_a_pole_crossing_have_different_box_contacts() -> Result<(), GeometryRefusal> {
        let work = &mut GeometryWork::default();
        for sign in [-1.0, 1.0] {
            let band = |west, east, low: f64, high: f64| {
                if sign > 0.0 { area(west, low, east, high) } else { area(west, -high, east, -low) }
            };
            for (p, q, crosses) in [
                ([0.0, sign * 45.0], [179.999_999, sign * 45.0], false),
                ([0.0, sign * 10.0], [180.0, sign * 20.0], true),
            ] {
                for ends in [[p, q], [q, p]] {
                    let line = prepared(Kind::LineString, Coords::Points(ends.to_vec()));
                    assert!(box_intersects(&line, band(89.0, 91.0, 89.999_999, 90.0), work)?);
                    assert_eq!(box_intersects(&line, band(89.0, 91.0, 90.0, 90.0), work)?, crosses);
                    assert!(box_covers(&line, band(0.0, 180.0, 10.0, 90.0), work)?);
                    assert!(!box_covers(&line, band(0.0, 180.0, 10.0, 89.999_999), work)?);
                    assert_eq!(box_covers(&line, band(0.0, 180.0, 10.0, 89.999_999_9), work)?, !crosses);
                }
            }
        }
        Ok(())
    }

    #[test]
    fn an_edge_between_opposite_meridians_passes_the_nearer_pole() -> Result<(), GeometryRefusal> {
        let work = &mut GeometryWork::default();
        for hundredths in (-17_990..0).step_by(37) {
            let west = f64::from(hundredths) / 100.0;
            let east = f64::from(hundredths + 18_000) / 100.0;
            for ends in [[west, east], [east, west]] {
                let line = prepared(Kind::LineString, Coords::Points(vec![[ends[0], 80.0], [ends[1], 70.0]]));
                assert!(!box_intersects(&line, area(-180.0, -90.0, 180.0, 60.0), work)?, "{ends:?}");
                assert!(box_intersects(&line, area(-180.0, 89.0, 180.0, 90.0), work)?, "{ends:?}");
                assert!(box_covers(&line, area(-180.0, 69.0, 180.0, 90.0), work)?, "{ends:?}");
            }
        }
        Ok(())
    }

    /// Both ends stand 11 cm from the pole, and the edge passes it at 7 cm.
    #[test]
    fn an_edge_beside_a_pole_does_not_pass_it() -> Result<(), GeometryRefusal> {
        let work = &mut GeometryWork::default();
        for sign in [1.0, -1.0] {
            let line = prepared(Kind::LineString, Coords::Points(vec![[0.0, sign * 89.999_999], [100.0, sign * 89.999_999]]));
            let band = |west, east, low: f64, high: f64| {
                if sign > 0.0 { area(west, low, east, high) } else { area(west, -high, east, -low) }
            };
            assert!(box_intersects(&line, band(40.0, 60.0, 89.999_999_1, 89.999_999_9), work)?, "{sign}");
            assert!(!box_intersects(&line, band(-160.0, -150.0, 89.999_999_9, 90.0), work)?, "{sign}");
        }
        Ok(())
    }

    #[test]
    fn an_edge_between_neighbouring_longitudes_stays_between_its_latitudes() -> Result<(), GeometryRefusal> {
        let work = &mut GeometryWork::default();
        for thousandths in (1..180_000).step_by(997) {
            let west = f64::from(thousandths) / 1000.0;
            let line = prepared(Kind::LineString, Coords::Points(vec![[west, 10.0], [west.next_up(), 50.0]]));
            assert!(!box_intersects(&line, area(-180.0, 51.0, 180.0, 90.0), work)?, "{west}");
            assert!(box_intersects(&line, area(west, 20.0, 180.0, 30.0), work)?, "{west}");
        }
        Ok(())
    }

    /// The box passes the date line. Its east side a turn on and back again rounds to beside the side as written.
    #[test]
    fn an_edge_on_the_east_side_of_a_box_over_the_date_line_is_in_it() -> Result<(), GeometryRefusal> {
        let work = &mut GeometryWork::default();
        for tenths in 1..1699 {
            let east = -f64::from(tenths) / 10.0;
            let area = area(170.0, 0.0, east, 10.0);
            let along = prepared(Kind::LineString, Coords::Points(vec![[east, 1.0], [east, 2.0]]));
            assert!(box_intersects(&along, area, work)? && box_covers(&along, area, work)?, "{east}");
            let beside = prepared(Kind::LineString, Coords::Points(vec![[east, 1.0], [east + 5.0, 1.0]]));
            assert!(box_intersects(&beside, area, work)? && !box_covers(&beside, area, work)?, "{east}");
            let before = prepared(Kind::LineString, Coords::Points(vec![[east - 5.0, 1.0], [east, 1.0]]));
            assert!(box_intersects(&before, area, work)? && box_covers(&before, area, work)?, "{east}");
        }
        Ok(())
    }

    /// The two sides are a rounding less than a whole turn apart, and their distance rounds to one.
    #[test]
    fn a_box_that_leaves_out_a_sliver_has_not_every_longitude() -> Result<(), GeometryRefusal> {
        let work = &mut GeometryWork::default();
        let across = prepared(Kind::LineString, Coords::Points(vec![[179.0, 1.0], [-179.0, 1.0]]));
        for (west, east) in [(-180.0, 180.0_f64.next_down()), ((-180.0_f64).next_up(), 180.0), ((-180.0_f64).next_up(), -180.0)] {
            assert!(!box_covers(&across, area(west, -90.0, east, 90.0), work)?, "{west} {east}");
            assert!(box_intersects(&across, area(west, -90.0, east, 90.0), work)?, "{west} {east}");
        }
        assert!(box_covers(&across, area(-180.0, -90.0, 180.0, 90.0), work)?);
        Ok(())
    }

    /// The middle of the gap rounds to a side of the box, on which an area in the box may end.
    #[test]
    fn an_area_beside_the_sliver_that_a_box_leaves_out_is_covered() -> Result<(), GeometryRefusal> {
        let work = &mut GeometryWork::default();
        for (box_, ring) in [
            (area(-180.0, -90.0, 180.0_f64.next_down(), 90.0), square(-180.0, -10.0, -170.0, 10.0)),
            (area(90.0, -90.0, 90.0_f64.next_down(), 90.0), square(90.0, -10.0, 100.0, 10.0)),
        ] {
            let polygon = prepared(Kind::Polygon, Coords::Lines(vec![ring.clone()]));
            assert!(box_covers(&polygon, box_, work)?, "{ring:?}");
            let rest = prepared(Kind::Polygon, Coords::Lines(vec![ring.into_iter().rev().collect()]));
            assert!(!box_covers(&rest, box_, work)?, "the rest of the globe has the sliver");
        }
        Ok(())
    }

    #[test]
    fn an_edge_reaches_its_last_vertex() -> Result<(), GeometryRefusal> {
        let work = &mut GeometryWork::default();
        for tenths in 70..1000 {
            let end = f64::from(tenths) / 10.0;
            let line = prepared(Kind::LineString, Coords::Points(vec![[6.9, 1.0], [end, 1.0]]));
            assert!(box_intersects(&line, area(end, 0.0, 120.0, 2.0), work)?, "{end}");
            assert!(box_covers(&line, area(6.9, 0.0, end, 2.0), work)?, "{end}");
        }
        Ok(())
    }

    #[test]
    fn a_polygon_edge_beside_a_corner_does_not_decide_the_box() -> Result<(), GeometryRefusal> {
        let work = &mut GeometryWork::default();
        let mut latitude = -12.791_894_301_671_519_f64;
        for _ in 0..8 {
            latitude = latitude.next_down();
        }
        for _ in 0..16 {
            let ring = vec![[26.6, -10.8], [27.6, latitude], [40.0, -14.0], [40.0, 10.0], [26.6, 10.0], [26.6, -10.8]];
            let polygon = prepared(Kind::Polygon, Coords::Lines(vec![ring]));
            assert!(box_intersects(&polygon, area(27.1, -11.8, 28.1, -10.8), work)?, "{latitude}");
            latitude = latitude.next_up();
        }
        Ok(())
    }

    /// A box whose corner is a position on the edge, or a rounding beside it: the exact side of that corner decides.
    #[test]
    fn a_box_that_touches_an_edge_is_decided_by_the_exact_side_of_its_corner() -> Result<(), GeometryRefusal> {
        let work = &mut GeometryWork::default();
        for step in 1..100 {
            let (p, q) = ([10.0, 20.0 + f64::from(step) / 7.0], [31.0, 35.0 - f64::from(step) / 9.0]);
            let line = prepared(Kind::LineString, Coords::Points(vec![p, q]));
            let on = arcs::position(arcs::interpolate(direction(p), direction(q), f64::from(step) / 100.0));
            for latitude in [on[1].next_down(), on[1], on[1].next_up()] {
                let side = arcs::exact_sign(direction(p), direction(q), direction([on[0], latitude]), work)?;
                // The box lies on the side where the edge is lower, so only its southern corner can touch the edge.
                let falls = arcs::descent(direction(p), direction(q), direction([on[0], 0.0]), work)? > 0;
                let (west, east) = if falls { (on[0], 36.0) } else { (5.0, on[0]) };
                let met = box_intersects(&line, area(west, latitude, east, 60.0), work)?;
                assert_eq!(met, side <= 0, "{step}");
            }
        }
        Ok(())
    }

    #[test]
    fn the_summit_of_an_edge_is_compared_with_the_parallel_exactly() -> Result<(), GeometryRefusal> {
        let work = &mut GeometryWork::default();
        let (a, b) = (direction([-30.0, 40.0]), direction([30.0, 40.0]));
        let top = arcs::position(arcs::interpolate(a, b, 0.5))[1];
        assert_eq!(arcs::summit(a, b, height(top + 1e-9), work)?, Ordering::Less);
        assert_eq!(arcs::summit(a, b, height(top - 1e-9), work)?, Ordering::Greater);
        // On the equator the edge is its own parallel.
        let (a, b) = (direction([-30.0, 0.0]), direction([30.0, 0.0]));
        assert_eq!(arcs::summit(a, b, 0.0, work)?, Ordering::Equal);
        let equator = prepared(Kind::LineString, Coords::Points(vec![[-30.0, 0.0], [30.0, 0.0]]));
        assert!(box_intersects(&equator, area(-5.0, 0.0, 5.0, 10.0), work)?);
        assert!(!box_intersects(&equator, area(-5.0, 1e-300, 5.0, 10.0), work)?);
        Ok(())
    }

    /// A box as a shape has the places that the box itself has: also from pole to pole, where a side needs a point between them,
    /// and from 180 to -180, which is one meridian.
    #[test]
    fn a_box_as_a_shape_has_the_places_of_the_box() -> Result<(), GeometryRefusal> {
        for (west, east) in [(0.0, 10.0), (170.0, -170.0), (-170.0, 170.0), (170.0, -180.0), (180.0, -170.0), (180.0, -180.0), (10.0, 10.0), (-180.0, 180.0)] {
            for (south, north) in [(-90.0, 90.0), (-90.0, 40.0), (-40.0, 90.0), (90.0, 90.0)] {
                let region = area(west, south, east, north);
                let work = &mut GeometryWork::with_limits(1_000_000_000, 1 << 30);
                let shape = PreparedGeometry::new(region.geometry(), Preparation::Topology, work)?;
                for longitude in [-180.0, -175.0, -90.0, 0.0, 5.0, 10.0, 90.0, 175.0, 180.0] {
                    for latitude in [-90.0, -80.0, 0.0, 30.0, 80.0, 90.0] {
                        let place = [longitude, latitude];
                        let told = shape.classify(place, Some(0.0), work)? != crate::predicates::Classification::Outside;
                        assert_eq!(told, region.has(place), "{west} {south} {east} {north} at {place:?}");
                    }
                }
            }
        }
        Ok(())
    }

    /// A box that is a pole with every longitude has the pole for its boundary. The whole earth has none.
    #[test]
    fn a_pole_alone_does_not_hold_what_is_far_from_it() -> Result<(), GeometryRefusal> {
        use crate::predicates::{Classification, classify_box};
        let work = &mut GeometryWork::default();
        for pole in [-90.0, 90.0] {
            let region = area(-180.0, pole, 180.0, pole);
            assert_eq!(classify_box([0.0, 0.0], Some(5.0), region, work)?, Classification::Outside);
            assert_eq!(classify_box([0.0, 0.0], Some(0.0), region, work)?, Classification::Outside);
            assert_eq!(classify_box([70.0, pole], Some(5.0), region, work)?, Classification::Uncertain);
        }
        let earth = area(-180.0, -90.0, 180.0, 90.0);
        assert_eq!(classify_box([0.0, 0.0], Some(5.0), earth, work)?, Classification::Inside);
        assert_eq!(classify_box([0.0, 89.99], Some(5.0), area(-180.0, 45.0, 180.0, 90.0), work)?, Classification::Inside);
        Ok(())
    }
}
