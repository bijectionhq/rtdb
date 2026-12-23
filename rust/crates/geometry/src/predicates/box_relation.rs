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
//! two meridians. Areas are settled by one point: no edge of an area that
//! meets neither the box's sides nor its inside can leave the box's interior
//! partly covered.
//!
//! Positions keep the [`BoxRegion`] rule of `classify_box`: longitudes -180
//! and 180 name one meridian, and every longitude at a pole names the pole.
use crate::{
    Coords, Geometry, GeometryRefusal, GeometryWork, Kind, Pos,
    arcs::{Vector, direction},
    geodesy,
    predicates::{BoxRegion, prepared::PreparedGeometry},
};

const F1: f64 = 1.0 - geodesy::FLATTENING;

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
            Piece::Point(p) => met |= lune.holds(p),
            Piece::Edge(p, q) => met |= edge(p, q).iter().any(|run| run.meets(&lune)),
            Piece::Area => areas = true,
        }
        Ok(met)
    })?;
    if met {
        return Ok(true);
    }
    // No boundary meets the box, so each area holds all of it or none.
    Ok(areas && geometry.holds([area.west, area.south], work)?)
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
            Piece::Point(p) => outside |= !lune.holds(p),
            Piece::Edge(p, q) => outside |= !edge(p, q).iter().all(|run| run.within(&lune)),
            Piece::Area => areas = true,
        }
        Ok(outside)
    })?;
    if outside {
        return Ok(false);
    }
    // Every boundary lies in the box, so each part of the box's complement
    // lies wholly inside or wholly outside each area: one point settles it.
    if areas {
        for point in lune.outside() {
            if geometry.holds(point, work)? {
                return Ok(false);
            }
        }
    }
    Ok(true)
}

/// The box as one unwrapped longitude interval `[west, east]`, `east` past
/// 180 where it crosses the antimeridian, and its latitudes.
#[derive(Clone, Copy)]
struct Lune {
    west: f64,
    east: f64,
    south: f64,
    north: f64,
}

impl Lune {
    fn of(area: BoxRegion) -> Self {
        let east = if area.west > area.east { area.east + 360.0 } else { area.east };
        Self { west: area.west, east, south: area.south, north: area.north }
    }

    fn every_longitude(&self) -> bool {
        self.east - self.west >= 360.0
    }

    fn is_globe(&self) -> bool {
        self.every_longitude() && self.south == -90.0 && self.north == 90.0
    }

    /// Whether a longitude lies between the box's meridians, in any turn.
    fn spans(&self, longitude: f64) -> bool {
        self.every_longitude()
            || (-2..=2).any(|turn| {
                let longitude = longitude + 360.0 * f64::from(turn);
                self.west <= longitude && longitude <= self.east
            })
    }

    fn holds(&self, [longitude, latitude]: Pos) -> bool {
        (self.south..=self.north).contains(&latitude)
            && (latitude.abs() == 90.0 || self.spans(longitude))
    }

    /// The parts of `[from, to]`, an unwrapped longitude interval, between the
    /// box's meridians.
    fn clip(&self, from: f64, to: f64) -> Vec<(f64, f64)> {
        if self.every_longitude() {
            return vec![(from, to)];
        }
        (-2..=2)
            .filter_map(|turn| {
                let shift = 360.0 * f64::from(turn);
                let (west, east) = (self.west + shift, self.east + shift);
                let (low, high) = (from.max(west), to.min(east));
                (low <= high).then_some((low, high))
            })
            .collect()
    }

    /// One position in each part of the box's complement. A band around
    /// every longitude leaves a cap at each pole it does not reach; any other
    /// box leaves one connected part.
    fn outside(&self) -> Vec<Pos> {
        let north = (self.north < 90.0).then_some([0.0, 90.0]);
        let south = (self.south > -90.0).then_some([0.0, -90.0]);
        if self.every_longitude() {
            return north.into_iter().chain(south).collect();
        }
        // A lune from pole to pole: the meridian halfway round its gap.
        let gap = [wrap(self.east + (360.0 - (self.east - self.west)) / 2.0), 0.0];
        vec![north.or(south).unwrap_or(gap)]
    }
}

/// One stretch of an edge: a part along one meridian, or a part whose
/// plane misses the poles.
enum Run {
    /// Latitudes `[from, to]` along one longitude.
    Meridian { longitude: f64, from: f64, to: f64 },
    /// An arc in the plane with normal `normal`, from its western end to its
    /// eastern one, each as (unwrapped longitude, latitude).
    Arc { normal: Vector, from: (f64, f64), to: (f64, f64) },
}

impl Run {
    fn meets(&self, lune: &Lune) -> bool {
        match *self {
            Run::Meridian { longitude, from, to } => {
                let (low, high) = (from.min(to), from.max(to));
                (high == 90.0 && lune.north == 90.0)
                    || (low == -90.0 && lune.south == -90.0)
                    || (lune.spans(longitude) && low <= lune.north && high >= lune.south)
            },
            Run::Arc { normal, from, to } => lune.clip(from.0, to.0).into_iter().any(|(low, high)| {
                let (south, north) = latitudes(normal, from, to, low, high);
                south <= lune.north && north >= lune.south
            }),
        }
    }

    fn within(&self, lune: &Lune) -> bool {
        match *self {
            Run::Meridian { longitude, from, to } => {
                let (low, high) = (from.min(to), from.max(to));
                // A part that is only a pole is a position of every meridian.
                let longitude_held = lune.spans(longitude) || low.abs() == 90.0 && low == high;
                longitude_held && low >= lune.south && high <= lune.north
            },
            Run::Arc { normal, from, to } => {
                let held = lune.every_longitude()
                    || lune.clip(from.0, to.0).iter().any(|&(low, high)| low == from.0 && high == to.0);
                let (south, north) = latitudes(normal, from, to, from.0, to.0);
                held && south >= lune.south && north <= lune.north
            },
        }
    }
}

/// The least and greatest latitude of an arc's part between unwrapped
/// longitudes `low` and `high`, inside the arc's own `[from, to]`.
fn latitudes(normal: Vector, from: (f64, f64), to: (f64, f64), low: f64, high: f64) -> (f64, f64) {
    let at = |longitude: f64| {
        if longitude == from.0 {
            return from.1;
        }
        if longitude == to.0 {
            return to.1;
        }
        latitude_at(normal, longitude)
    };
    let (mut south, mut north) = {
        let (a, b) = (at(low), at(high));
        (a.min(b), a.max(b))
    };
    // The plane's highest and lowest directions, where its latitude turns.
    let vertex = normal[1].atan2(normal[0]).to_degrees();
    for turn in -3..=3 {
        let longitude = vertex + 180.0 * f64::from(turn);
        if low < longitude && longitude < high {
            let latitude = latitude_at(normal, longitude);
            south = south.min(latitude);
            north = north.max(latitude);
        }
    }
    (south, north)
}

/// The geodetic latitude of the arc's plane at a longitude: `n_z ≠ 0`.
fn latitude_at(normal: Vector, longitude: f64) -> f64 {
    let (sin, cos) = longitude.to_radians().sin_cos();
    let t = -(normal[0] * cos + normal[1] * sin) / normal[2];
    (t / F1).atan().to_degrees()
}

/// The runs of the great elliptic arc from `p` to `q`.
fn edge(p: Pos, q: Pos) -> Vec<Run> {
    let meridian = |longitude: f64, from: f64, to: f64| Run::Meridian { longitude, from, to };
    if p == q {
        return vec![meridian(p[0], p[1], p[1])];
    }
    // An end at a pole names every meridian: the arc runs along the other end's.
    if p[1].abs() == 90.0 {
        return vec![meridian(q[0], p[1], q[1])];
    }
    if q[1].abs() == 90.0 {
        return vec![meridian(p[0], p[1], q[1])];
    }
    let (a, b) = (direction(p), direction(q));
    let normal = cross(a, b);
    if normal[2] == 0.0 {
        // The plane holds both poles. The same meridian, or opposite ones
        // joined over the nearer pole; admission refuses antipodal ends.
        if same_meridian(p[0], q[0]) {
            return vec![meridian(p[0], p[1], q[1])];
        }
        let pole = if p[1] + q[1] > 0.0 { 90.0 } else { -90.0 };
        return vec![meridian(p[0], p[1], pole), meridian(q[0], pole, q[1])];
    }
    let mut delta = q[0] - p[0];
    if delta > 180.0 {
        delta -= 360.0;
    } else if delta < -180.0 {
        delta += 360.0;
    }
    let (start, end) = ((p[0], p[1]), (p[0] + delta, q[1]));
    let (from, to) = if delta >= 0.0 { (start, end) } else { (end, start) };
    vec![Run::Arc { normal, from, to }]
}

fn same_meridian(a: f64, b: f64) -> bool {
    a == b || (a.abs() == 180.0 && b.abs() == 180.0)
}

fn wrap(longitude: f64) -> f64 {
    let wrapped = (longitude + 180.0).rem_euclid(360.0) - 180.0;
    if wrapped == -180.0 && longitude > 0.0 { 180.0 } else { wrapped }
}

fn cross(a: Vector, b: Vector) -> Vector {
    [a[1] * b[2] - a[2] * b[1], a[2] * b[0] - a[0] * b[2], a[0] * b[1] - a[1] * b[0]]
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
    let line = |points: &[Pos], visit: &mut dyn FnMut(Piece) -> Result<bool, GeometryRefusal>| {
        if let [only] = points {
            return visit(Piece::Point(*only));
        }
        for pair in points.windows(2) {
            if let &[from, to] = pair
                && visit(Piece::Edge(from, to))?
            {
                return Ok(true);
            }
        }
        Ok(false)
    };
    match (&geometry.coords, geometry.kind) {
        (Coords::Empty, _) => Ok(false),
        (Coords::Point(p), _) => visit(Piece::Point(*p)),
        (Coords::MultiPoint(points), _) => {
            for p in points.iter().flatten() {
                if visit(Piece::Point(*p))? {
                    return Ok(true);
                }
            }
            Ok(false)
        },
        (Coords::Points(points), Kind::LineString) => line(points, visit),
        (Coords::Points(points), _) => {
            for p in points {
                if visit(Piece::Point(*p))? {
                    return Ok(true);
                }
            }
            Ok(false)
        },
        (Coords::Lines(rings), kind) => {
            if kind == Kind::Polygon && visit(Piece::Area)? {
                return Ok(true);
            }
            for ring in rings {
                if line(ring, visit)? {
                    return Ok(true);
                }
            }
            Ok(false)
        },
        (Coords::Polygons(polygons), _) => {
            if visit(Piece::Area)? {
                return Ok(true);
            }
            for ring in polygons.iter().flatten() {
                if line(ring, visit)? {
                    return Ok(true);
                }
            }
            Ok(false)
        },
        (Coords::Collection(members), _) => {
            for member in members {
                if each_piece(member, visit)? {
                    return Ok(true);
                }
            }
            Ok(false)
        },
    }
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
}
