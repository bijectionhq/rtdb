//! Cover keys for spatial row images in signed sections, and the leaf ranges a typed point read seeks.

use rtdb_geometry::{
    Coords, GeometryRefusal, GeometryWork, boxes_meet,
    cells::{self, Cell, CellId, CellRelation, CellTarget},
    predicates::{BoxRegion, prepared::{Near, PreparedGeometry}},
    spatial_index::{MAX_QUERY_CELLS, empty_key, point_key, shape_keys},
    spatial_read::{Location, WORK_BYTES, WORK_STEPS, geometry_error, invalid},
};
use rtdb_value::{error::Result, index_key::{KeyRange, ordered_instant}};

pub const COVERING_GEOMETRY: u8 = 0;
/// This row requires exact evaluation even if a query's cover names no posting for it.
pub const GEOMETRY_RESIDUAL: u8 = 1;

pub fn covering_key(key: i64) -> [u8; 9] {
    let mut encoded = [COVERING_GEOMETRY; 9];
    encoded[1..].copy_from_slice(&ordered_instant(key));
    encoded
}

/// One version's spatial input, as supplied by its row representation.
pub enum SpatialImage<'a> {
    Null,
    Point { lon: f64, lat: f64 },
    Tagged(&'a [u8]),
    Residual,
}

impl SpatialImage<'_> {
    pub(super) fn project(self, mut post: impl FnMut(&[u8], &[u8])) {
        match self {
            Self::Null => {}
            Self::Point { lon, lat } => {
                if !lon.is_finite() || !lat.is_finite() { return; }
                let leaf = rtdb_geometry::cells::leaf_of([lon, lat]);
                let mut payload = [0; 16];
                payload[..8].copy_from_slice(&lon.to_be_bytes());
                payload[8..].copy_from_slice(&lat.to_be_bytes());
                post(&leaf.raw().to_be_bytes(), &payload);
            }
            Self::Tagged(bytes) => {
                let mut work = GeometryWork::with_limits(WORK_STEPS, WORK_BYTES);
                match Location::decode(bytes, &mut work).and_then(|location| posting_keys(&location, &mut work)) {
                    Ok(keys) => {
                        for &key in keys.as_slice() { post(&covering_key(key), &[]); }
                    }
                    Err(_) => post(&[GEOMETRY_RESIDUAL], &[]),
                }
            }
            Self::Residual => post(&[GEOMETRY_RESIDUAL], &[]),
        }
    }
}

pub enum PostingKeys {
    One(i64),
    Cover(Vec<i64>),
}

impl PostingKeys {
    pub fn as_slice(&self) -> &[i64] {
        match self {
            Self::One(key) => std::slice::from_ref(key),
            Self::Cover(keys) => keys,
        }
    }
}

fn posting_keys(location: &Location, work: &mut GeometryWork) -> Result<PostingKeys> {
    match &location.geometry.coords {
        Coords::Point(coords) => point_key(coords, location.position_accuracy().unwrap_or(Some(0.0)))
            .map(PostingKeys::One)
            .map_err(|error| invalid(error.to_string())),
        _ if location.geometry.is_empty() => Ok(PostingKeys::One(empty_key())),
        _ => shape_keys(&location.geometry, work)
            .map(PostingKeys::Cover)
            .map_err(geometry_error),
    }
}

/// Padding in degrees of every cell box a box region is tested against, beyond the cell's own margins.
/// It closes the seam, so a box reaching either side of 180 degrees meets the leaves of both.
const PIECE_PAD_DEGREES: f64 = 1e-7;

/// Inclusive raw bounds of the leaf cells a typed point posting is keyed by.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct LeafRange {
    pub first: u64,
    pub last: u64,
}

impl LeafRange {
    /// Every leaf of the six faces.
    pub fn every() -> Self {
        let faces = CellId::faces();
        Self { first: faces[0].range().0, last: faces[5].range().1 }
    }

    /// The typed point postings under these leaves after `prefix`, the ordered place and partition tuple.
    pub fn keys(self, prefix: &[u8]) -> KeyRange {
        let bound = |leaf: u64| [prefix, &leaf.to_be_bytes()[..]].concat();
        (bound(self.first), bound(self.last + 1))
    }

    /// Sorted, overlapping and adjacent ranges joined. Every leaf id is odd, so adjacent leaves differ by two.
    pub fn union(mut ranges: Vec<Self>) -> Vec<Self> {
        ranges.sort_unstable();
        let mut merged: Vec<Self> = Vec::with_capacity(ranges.len());
        for range in ranges {
            match merged.last_mut() {
                Some(last) if range.first <= last.last.saturating_add(2) => last.last = last.last.max(range.last),
                _ => merged.push(range),
            }
        }
        merged
    }

    /// The parts of sorted disjoint `ranges` outside sorted disjoint `scanned`.
    pub fn uncovered(ranges: &[Self], scanned: &[Self]) -> Vec<Self> {
        let mut left = Vec::with_capacity(ranges.len());
        for range in ranges {
            let mut first = range.first;
            for done in scanned.iter().filter(|done| done.last >= range.first && done.first <= range.last) {
                if done.first > first { left.push(Self { first, last: done.first - 1 }); }
                first = first.max(done.last.saturating_add(1));
            }
            if first <= range.last { left.push(Self { first, last: range.last }); }
        }
        left
    }
}

/// The WGS84 positions a typed point read can match.
pub enum PointRegion<'a> {
    /// A closed longitude and latitude box. It crosses the antimeridian where `west > east`.
    Box(BoxRegion),
    /// The positions within `reach_m` metres of a geometry.
    Near { geometry: &'a PreparedGeometry, reach_m: f64 },
}

/// The leaf ranges holding every typed point posting `region` can match, sorted and disjoint.
/// A region whose cover exceeds the spatial work bound seeks every leaf; the exact residual still decides each row.
pub fn point_leaves(region: PointRegion<'_>) -> Vec<LeafRange> {
    let mut work = GeometryWork::with_limits(WORK_STEPS, WORK_BYTES);
    let cover = match region {
        PointRegion::Box(area) => {
            let pieces: Vec<[f64; 4]> = area.parts().into_iter().map(|(west, east)| [west, area.south, east, area.north]).collect();
            let target = Seamed(|piece: &[f64; 4], work: &mut GeometryWork| -> std::result::Result<CellRelation, GeometryRefusal> {
                work.charge(pieces.len())?;
                Ok(if pieces.iter().any(|query| contains(query, piece)) { CellRelation::Inside }
                    else if pieces.iter().any(|query| boxes_meet(query, piece)) { CellRelation::Meets }
                    else { CellRelation::Misses })
            });
            cells::cover(&target, MAX_QUERY_CELLS, &mut work)
        }
        PointRegion::Near { geometry, reach_m } => cells::cover(&Near { geometry, reach_m }, MAX_QUERY_CELLS, &mut work),
    };
    match cover {
        Ok(cells) => LeafRange::union(cells.into_iter().map(|cell| {
            let (first, last) = cell.range();
            LeafRange { first, last }
        }).collect()),
        Err(_) => vec![LeafRange::every()],
    }
}

/// A cell target over longitude pieces: each padded cell box is split at the seam and every piece related.
struct Seamed<F>(F);

impl<F> CellTarget for Seamed<F>
where F: Fn(&[f64; 4], &mut GeometryWork) -> std::result::Result<CellRelation, GeometryRefusal>
{
    fn relate(&self, cell: &Cell, work: &mut GeometryWork) -> std::result::Result<CellRelation, GeometryRefusal> {
        let [west, south, east, north] = cell.bounds();
        let mut relation = None;
        for [west, east] in longitude_pieces(west - PIECE_PAD_DEGREES, east + PIECE_PAD_DEGREES) {
            let piece = (self.0)(&[west, south - PIECE_PAD_DEGREES, east, north + PIECE_PAD_DEGREES], work)?;
            relation = Some(match relation {
                None => piece,
                Some(previous) if previous == piece => piece,
                Some(_) => CellRelation::Meets,
            });
        }
        Ok(relation.unwrap_or(CellRelation::Misses))
    }
}

/// A longitude interval with `west <= east` as pieces within [-180, 180], split where it passes the seam.
fn longitude_pieces(west: f64, east: f64) -> Vec<[f64; 2]> {
    if !(east - west < 360.0) { return vec![[-180.0, 180.0]]; }
    let shift = ((west + 180.0) / 360.0).floor() * 360.0;
    let (west, east) = (west - shift, east - shift);
    if east <= 180.0 { vec![[west, east]] } else { vec![[west, 180.0], [-180.0, east - 360.0]] }
}

fn contains(outer: &[f64; 4], inner: &[f64; 4]) -> bool {
    outer[0] <= inner[0] && outer[1] <= inner[1] && inner[2] <= outer[2] && inner[3] <= outer[3]
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_geometry::{Geometry, GeometrySpace, Kind, predicates::prepared::Preparation};
    use rtdb_value::spatial_geometry::SpatialValue;

    #[test]
    fn tagged_wkb_geometry_and_positions_decode_and_produce_posting_keys() {
        let mut work = GeometryWork::default();
        let wkb = Geometry::new(Kind::Point, Coords::Point([1.0, 2.0]), GeometrySpace::wgs84_xy()).wkb();
        let geom = Location::decode(&SpatialValue::Geometry(&wkb).encode().unwrap(), &mut work).unwrap();
        assert!(geom.is_point_geometry());
        let pos_no_acc = Location::decode(&SpatialValue::Position { point: &wkb, accuracy: None }.encode().unwrap(), &mut work).unwrap();
        assert!(!pos_no_acc.is_point_geometry());
        let pos_acc = Location::decode(&SpatialValue::Position { point: &wkb, accuracy: Some(5.0) }.encode().unwrap(), &mut work).unwrap();
        assert!(!pos_acc.is_point_geometry());
        assert_eq!(posting_keys(&geom, &mut work).unwrap().as_slice().len(), 1);
        assert_eq!(posting_keys(&pos_no_acc, &mut work).unwrap().as_slice().len(), 1);
        assert_eq!(posting_keys(&pos_acc, &mut work).unwrap().as_slice().len(), 1);

        let line_wkb = Geometry::new(Kind::LineString, Coords::Points(vec![[0.0, 0.0], [1.0, 1.0]]), GeometrySpace::wgs84_xy()).wkb();
        let invalid_pos = SpatialValue::Position { point: &line_wkb, accuracy: None }.encode().unwrap();
        assert_eq!(Location::decode(&invalid_pos, &mut work).err().unwrap().code.name, "rtdb.spatial/invalid");
    }

    fn holds(leaves: &[LeafRange], point: [f64; 2]) -> bool {
        let leaf = cells::leaf_of(point).raw();
        leaves.iter().any(|range| range.first <= leaf && leaf <= range.last)
    }

    fn boxed(west: f64, south: f64, east: f64, north: f64) -> Vec<LeafRange> {
        point_leaves(PointRegion::Box(BoxRegion { west, south, east, north }))
    }

    fn near(kind: Kind, coords: Coords, reach_m: f64) -> Vec<LeafRange> {
        let geometry = Geometry::new(kind, coords, GeometrySpace::wgs84_xy());
        let geometry = PreparedGeometry::new(geometry, Preparation::Topology, &mut GeometryWork::default()).unwrap();
        point_leaves(PointRegion::Near { geometry: &geometry, reach_m })
    }

    #[test]
    fn a_box_cover_holds_its_points_across_the_seam_and_at_the_poles() {
        let seam = boxed(170.0, -5.0, -170.0, 5.0);
        for point in [[175.0, 0.0], [180.0, 5.0], [-180.0, -5.0], [-170.0, 0.0]] { assert!(holds(&seam, point)); }
        assert!(!holds(&seam, [0.0, 0.0]));
        assert!(!holds(&seam, [-150.0, 0.0]));
        assert!(holds(&boxed(170.0, -5.0, 180.0, 5.0), [-180.0, 0.0]));
        let cap = boxed(0.0, 89.0, 10.0, 90.0);
        for lon in [-180.0, -90.0, 0.0, 135.0] { assert!(holds(&cap, [lon, 90.0])); }
        assert!(holds(&cap, [5.0, 89.5]));
        assert!(!holds(&cap, [5.0, 70.0]));
        assert_eq!(boxed(-180.0, -90.0, 180.0, 90.0), vec![LeafRange::every()]);
    }

    #[test]
    fn a_region_cover_holds_interiors_great_elliptic_edges_and_its_reach_but_not_holes() {
        let ring = |w: f64, s: f64, e: f64, n: f64| vec![[w, s], [e, s], [e, n], [w, n], [w, s]];
        let hole = vec![[10.0, 10.0], [10.0, 50.0], [50.0, 50.0], [50.0, 10.0], [10.0, 10.0]];
        let region = near(Kind::Polygon, Coords::Polygons(vec![vec![ring(0.0, 0.0, 60.0, 60.0), hole]]), 0.0);
        // The northern edge bulges past its parallel between its ends.
        for point in [[5.0, 5.0], [60.0, 30.0], [30.0, 62.0]] { assert!(holds(&region, point)); }
        for point in [[30.0, 30.0], [-55.0, 0.0], [150.0, 70.0]] { assert!(!holds(&region, point)); }
        let origin = |reach| near(Kind::Point, Coords::Point([179.999, 0.0]), reach);
        assert!(holds(&origin(1_000.0), [-179.999, 0.0]));
        assert!(!holds(&origin(1_000.0), [-178.0, 0.0]));
        assert_eq!(origin(2.0e7), vec![LeafRange::every()]);
    }

    #[test]
    fn leaf_ranges_join_and_subtract() {
        let range = |first, last| LeafRange { first, last };
        let faces = CellId::faces().map(|face| { let (first, last) = face.range(); range(first, last) });
        assert_eq!(LeafRange::union(faces.to_vec()), vec![LeafRange::every()]);
        assert_eq!(LeafRange::union(vec![range(9, 11), range(1, 3), range(4, 5)]), vec![range(1, 5), range(9, 11)]);
        assert_eq!(
            LeafRange::uncovered(&[range(1, 20)], &[range(0, 2), range(5, 6), range(19, 30)]),
            vec![range(3, 4), range(7, 18)],
        );
        assert!(LeafRange::uncovered(&[range(5, 6)], &[range(1, 10)]).is_empty());
    }

    #[test]
    fn a_leaf_range_seeks_exactly_the_point_postings_under_it() {
        let leaf = cells::leaf_of([2.35, 48.85]).raw();
        let prefix = b"prefix".to_vec();
        let posting = [prefix.as_slice(), &leaf.to_be_bytes()[..], &b"id"[..]].concat();
        let within = |(lo, hi): &KeyRange| lo.as_slice() <= posting.as_slice() && posting.as_slice() < hi.as_slice();
        assert!(within(&LeafRange { first: leaf, last: leaf }.keys(&prefix)));
        assert!(within(&LeafRange::every().keys(&prefix)));
        assert!(!within(&LeafRange { first: leaf + 2, last: leaf + 2 }.keys(&prefix)));
    }
}
