use serde::{Deserialize, Serialize};
use rtdb_index::section::{IndexRead, SignedEntry};
use rtdb_value::{
    error::{Anomaly, IncorrectKind, Kind, LimitKind, Result as ReadResult},
    index_key::{KeyRange, skip_ordered_field, split_ordered_place},
    place::row_key,
};

use rtdb_index::{projection::VersionId, derive::sliced_entry_key};
use crate::{index_projection::projection, seek::{ordered_prefix, spatial_prefixes}, model::{F64, IndexKind, Row, TableDef, Value}};

use super::{Query, RankedWindow, Shape};

/// The mean Earth radius used by the typed spherical distance, in metres.
pub const EARTH_RADIUS_M: f64 = 6_371_008.8;
pub const MAX_WKB_BYTES: usize = 1 << 20;
const MAX_WKB_DEPTH: usize = 16;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum SpatialArea {
    Within { west: F64, south: F64, east: F64, north: F64 },
    Near { lon: F64, lat: F64, radius_m: F64 },
    Intersects { wkb: Vec<u8> },
    Knn { lon: F64, lat: F64 },
}

/// A spatial read's bounded partition seeks and exact residual, shared by stored and staged points.
pub struct SpatialProbe<'a> {
    query: &'a Query,
    column: &'a str,
    area: Area,
    prefixes: Vec<Vec<Value>>,
    partition_width: usize,
    inspected: usize,
}

pub struct SpatialCandidate {
    pub key: Vec<u8>,
    pub version: VersionId,
    pub score: F64,
}

impl<'a> SpatialProbe<'a> {
    pub fn new(def: &'a TableDef, query: &'a Query) -> Result<Self, String> {
        let Shape::Spatial { index, area, .. } = &query.shape else { unreachable!() };
        let index = def.index(index).ok_or("No spatial projection")?;
        let IndexKind::Spatial { column, .. } = &index.kind else { return Err("No spatial projection".into()) };
        let projection = projection(def, index, &[]).ok_or("No spatial projection")?;
        let prefixes = spatial_prefixes(&projection.partitions, query.predicate.row_filter())
            .ok_or("A spatial read must fix every partition field within the prefix bound")?;
        Ok(Self { query, column, area: area.prepare()?, prefixes, partition_width: projection.partitions.len(), inspected: 0 })
    }

    pub fn ranges<'p>(&'p self, place: &'p [u8]) -> impl Iterator<Item = KeyRange> + 'p {
        self.prefixes.iter().map(move |prefix| ordered_prefix(place, prefix).expect("spatial partitions have ordered values"))
    }

    pub fn entries<'read, 'section>(
        &self, read: &'read IndexRead<'section>, range: &KeyRange, now: i64,
    ) -> impl Iterator<Item = &'section SignedEntry> + use<'read, 'section> {
        read.scan_valid(range, self.query.predicate.valid.section_window(), now)
    }

    pub fn candidate<R: Clone>(
        &mut self, entry: &SignedEntry, window: &RankedWindow<'_, R>, unrestricted: bool,
    ) -> ReadResult<Option<SpatialCandidate>> {
        if unrestricted { self.charge_candidate()?; }
        let corrupt = || Anomaly::from_code(rtdb_index::errors::CORRUPT_SECTION, "A spatial section has an invalid entry");
        let (place, mut rest) = sliced_entry_key(&entry.key).and_then(split_ordered_place).ok_or_else(corrupt)?;
        for _ in 0..self.partition_width { rest = skip_ordered_field(rest).ok_or_else(corrupt)?; }
        let (id, rest) = rest.get(8..).and_then(split_ordered_place).ok_or_else(corrupt)?;
        if id.is_empty() || !rest.is_empty() { return Err(corrupt()); }
        let ([lon, lat, _expiry], []) = entry.payload.as_chunks::<8>() else { return Err(corrupt()); };
        let Some(score) = self.area.score(f64::from_be_bytes(*lon), f64::from_be_bytes(*lat), window.lookahead_score()) else { return Ok(None) };
        let key = row_key(&place, &id);
        Ok((window.may_include(score, &id, &place) && !self.query.staged.edits(&key))
            .then_some(SpatialCandidate { key, version: entry.version, score }))
    }

    pub fn charge_candidate(&mut self) -> ReadResult<()> {
        const MAX_SPATIAL_CANDIDATES: usize = 1 << 16;
        self.inspected += 1;
        if self.inspected > MAX_SPATIAL_CANDIDATES {
            return Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::RowCount)).code(),
                "The spatial read exceeds its section candidate limit"));
        }
        Ok(())
    }

    pub fn staged_score(&self, row: &Row) -> Option<F64> {
        if !self.query.predicate.matches(row) { return None; }
        let Value::Point { lon, lat } = row.columns.get(self.column)? else { return None };
        self.area.score(lon.0, lat.0, None)
    }
}

impl SpatialArea {
    pub(super) fn prepare(&self) -> Result<Area, String> {
        match self {
            Self::Within { west, south, east, north }
                if point(west.0, south.0) && point(east.0, north.0) && south.0 <= north.0 =>
            {
                Ok(Area::Within { west: west.0, south: south.0, east: east.0, north: north.0 })
            }
            Self::Near { lon, lat, radius_m } if point(lon.0, lat.0) && radius_m.0.is_finite() && radius_m.0 >= 0.0 => {
                Ok(Area::Distance { centre: [lon.0, lat.0], radius_m: radius_m.0 })
            }
            Self::Knn { lon, lat } if point(lon.0, lat.0) => {
                Ok(Area::Distance { centre: [lon.0, lat.0], radius_m: std::f64::consts::PI * EARTH_RADIUS_M })
            }
            Self::Intersects { wkb } if wkb.len() <= MAX_WKB_BYTES => {
                let mut reader = Wkb { remaining: wkb };
                let parsed = reader.geometry(0, None).filter(|_| reader.remaining.is_empty())
                    .ok_or("Malformed or unsupported XY WKB geometry")?;
                Ok(Area::Intersects(parsed))
            }
            _ => Err("Invalid spatial coordinates, radius, or WKB size".into()),
        }
    }
}

pub(super) enum Area {
    Within { west: f64, south: f64, east: f64, north: f64 },
    Distance { centre: [f64; 2], radius_m: f64 },
    Intersects(Geometry),
}

impl Area {
    pub(super) fn score(&self, lon: f64, lat: f64, lookahead: Option<f64>) -> Option<F64> {
        if !point(lon, lat) { return None; }
        match self {
            Self::Within { west, south, east, north } => {
                let within_lon = if west <= east { *west <= lon && lon <= *east } else { *west <= lon || lon <= *east };
                (within_lon && *south <= lat && lat <= *north).then_some(F64(0.0))
            }
            Self::Distance { centre, radius_m } => {
                let cutoff = lookahead.map_or(*radius_m, |score| score.min(*radius_m));
                // Meridian distance is a lower bound regardless of the longitude or a seam crossing.
                let lower = (lat - centre[1]).abs().to_radians() * EARTH_RADIUS_M;
                if lower > cutoff + 1e-6 { return None; }
                let distance = haversine_m(centre[0], centre[1], lon, lat);
                (distance <= *radius_m).then_some(F64(distance))
            }
            Self::Intersects(geometry) => geometry.intersects([lon, lat]).then_some(F64(0.0)),
        }
    }
}

fn point(lon: f64, lat: f64) -> bool {
    (-180.0..=180.0).contains(&lon) && (-90.0..=90.0).contains(&lat)
}

/// The great-circle distance between two points in degrees, in metres.
pub fn haversine_m(lon1: f64, lat1: f64, lon2: f64, lat2: f64) -> f64 {
    let dphi = (lat2 - lat1).to_radians();
    let delta = (lon2 - lon1).abs();
    let dlambda = delta.min(360.0 - delta);
    let cos_lat = |lat: f64| if lat.abs() == 90.0 { 0.0 } else { lat.to_radians().cos() };
    let cos_product = cos_lat(lat1) * cos_lat(lat2);
    let a = (dphi / 2.0).sin().powi(2) + cos_product * (dlambda.to_radians() / 2.0).sin().powi(2);
    // Compute the complement directly to retain precision near the antipode.
    let complement = ((lat1 + lat2).to_radians() / 2.0).sin().powi(2)
        + cos_product * ((180.0 - dlambda).to_radians() / 2.0).sin().powi(2);
    2.0 * EARTH_RADIUS_M * a.sqrt().atan2(complement.sqrt())
}

type Point = [f64; 2];

pub(super) enum Geometry {
    Empty,
    Point(Point),
    Line(Vec<Point>),
    Polygon(Vec<Vec<Point>>),
    Collection(Vec<Self>),
}

impl Geometry {
    fn intersects(&self, point: Point) -> bool {
        match self {
            Self::Empty => false,
            Self::Point(other) => *other == point,
            Self::Line(line) => line.windows(2).any(|edge| on_segment(edge[0], edge[1], point)),
            Self::Polygon(rings) => {
                let Some((outer, holes)) = rings.split_first() else { return false };
                match ring_location(outer, point) {
                    RingLocation::Outside => false,
                    RingLocation::Boundary => true,
                    RingLocation::Inside => holes.iter().all(|hole| ring_location(hole, point) != RingLocation::Inside),
                }
            }
            Self::Collection(members) => members.iter().any(|member| member.intersects(point)),
        }
    }
}

fn orientation([ax, ay]: Point, [bx, by]: Point, [x, y]: Point) -> f64 {
    let (dx, dy) = (bx - ax, by - ay);
    let cross = dy * (x - ax);
    // Keep the product residual when the two products nearly cancel.
    dx.mul_add(y - ay, -cross) - dy.mul_add(x - ax, -cross)
}

fn on_segment(a: Point, b: Point, p: Point) -> bool {
    (a[0].min(b[0])..=a[0].max(b[0])).contains(&p[0])
        && (a[1].min(b[1])..=a[1].max(b[1])).contains(&p[1])
        && orientation(a, b, p) == 0.0
}

#[derive(PartialEq, Eq)]
enum RingLocation {
    Outside,
    Boundary,
    Inside,
}

fn ring_location(ring: &[Point], point: Point) -> RingLocation {
    let mut inside = false;
    for edge in ring.windows(2) {
        let (a, b) = (edge[0], edge[1]);
        if on_segment(a, b, point) { return RingLocation::Boundary; }
        if (a[1] > point[1]) != (b[1] > point[1]) && (orientation(a, b, point) > 0.0) == (b[1] > a[1]) {
            inside = !inside;
        }
    }
    if inside { RingLocation::Inside } else { RingLocation::Outside }
}

#[derive(Clone, Copy)]
enum Endian {
    Little,
    Big,
}

struct Wkb<'a> {
    remaining: &'a [u8],
}

impl Wkb<'_> {
    fn take<const N: usize>(&mut self) -> Option<[u8; N]> {
        let (head, rest) = self.remaining.split_first_chunk()?;
        self.remaining = rest;
        Some(*head)
    }

    fn u32(&mut self, endian: Endian) -> Option<u32> {
        let bytes = self.take()?;
        Some(match endian { Endian::Little => u32::from_le_bytes(bytes), Endian::Big => u32::from_be_bytes(bytes) })
    }

    fn f64(&mut self, endian: Endian) -> Option<f64> {
        let bytes = self.take()?;
        Some(match endian { Endian::Little => f64::from_le_bytes(bytes), Endian::Big => f64::from_be_bytes(bytes) })
    }

    fn count(&mut self, endian: Endian, minimum: usize) -> Option<usize> {
        let count = self.u32(endian)? as usize;
        (count <= self.remaining.len() / minimum).then_some(count)
    }

    fn positions(&mut self, endian: Endian) -> Option<Vec<Point>> {
        let count = self.count(endian, 16)?;
        (0..count).map(|_| {
            let (lon, lat) = (self.f64(endian)?, self.f64(endian)?);
            point(lon, lat).then_some([lon, lat])
        }).collect()
    }

    fn geometry(&mut self, depth: usize, expected: Option<u32>) -> Option<Geometry> {
        if depth == MAX_WKB_DEPTH { return None; }
        let endian = match self.take::<1>()?[0] { 0 => Endian::Big, 1 => Endian::Little, _ => return None };
        let kind = self.u32(endian)?;
        if expected.is_some_and(|expected| kind != expected) { return None; }
        Some(match kind {
            1 => {
                let (lon, lat) = (self.f64(endian)?, self.f64(endian)?);
                if lon.is_nan() && lat.is_nan() { Geometry::Empty }
                else if point(lon, lat) { Geometry::Point([lon, lat]) }
                else { return None; }
            }
            2 => {
                let line = self.positions(endian)?;
                if line.len() == 1 { return None; }
                Geometry::Line(line)
            }
            3 => {
                let count = self.count(endian, 4)?;
                let rings = (0..count).map(|_| {
                    let ring = self.positions(endian)?;
                    (ring.len() >= 4 && ring.first() == ring.last()).then_some(ring)
                }).collect::<Option<_>>()?;
                Geometry::Polygon(rings)
            }
            4..=7 => {
                let member = (kind < 7).then_some(kind - 3);
                let count = self.count(endian, 5)?;
                Geometry::Collection((0..count).map(|_| self.geometry(depth + 1, member)).collect::<Option<_>>()?)
            }
            _ => return None,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wkb_intersection_tests_polygon_holes_and_boundaries() {
        let rings = [
            [[0.0_f64, 0.0], [4.0, 0.0], [4.0, 4.0], [0.0, 4.0], [0.0, 0.0]],
            [[1.0, 1.0], [3.0, 1.0], [3.0, 3.0], [1.0, 3.0], [1.0, 1.0]],
        ];
        let mut wkb = vec![1];
        wkb.extend(3u32.to_le_bytes());
        wkb.extend(2u32.to_le_bytes());
        for ring in rings {
            wkb.extend(5u32.to_le_bytes());
            for position in ring {
                for ordinate in position { wkb.extend(ordinate.to_le_bytes()); }
            }
        }
        let area = SpatialArea::Intersects { wkb: wkb.clone() }.prepare().unwrap();
        assert_eq!(area.score(0.5, 0.5, None), Some(F64(0.0)));
        assert_eq!(area.score(2.0, 1.0, None), Some(F64(0.0)));
        assert_eq!(area.score(2.0, 2.0, None), None);
        assert_eq!(area.score(4.5, 0.5, None), None);
        wkb.pop();
        assert!(SpatialArea::Intersects { wkb }.prepare().is_err());
    }

    #[test]
    fn distance_windows_cross_the_antimeridian() {
        let near = SpatialArea::Near { lon: F64(179.0), lat: F64(0.0), radius_m: F64(250_000.0) }.prepare().unwrap();
        let knn = SpatialArea::Knn { lon: F64(179.0), lat: F64(0.0) }.prepare().unwrap();
        let nearby = near.score(-179.0, 0.0, None).unwrap();
        assert!(nearby.0 > 222_000.0 && nearby.0 < 223_000.0);
        assert!(near.score(170.0, 0.0, None).is_none());
        assert!(knn.score(170.0, 0.0, None).unwrap() > nearby);
        assert!(knn.score(-179.0, 3.0, Some(nearby.0)).is_none());
    }
}
