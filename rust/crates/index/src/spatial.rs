//! Cover keys for spatial row images in signed sections, and the leaf ranges a typed spatial read seeks.

use rtdb_geometry::{
    Coords, Geometry, GeometryRefusal, GeometrySpace, GeometryWork, LARGE, boxes_meet,
    cells::{self, Cell, CellId, CellRelation, CellTarget},
    predicates::{BoxRegion, prepared::{Near, Preparation, PreparedGeometry}},
    spatial_index::{MAX_QUERY_CELLS, MAX_SHAPE_CELLS, empty_key, point_key, shape_keys},
    spatial_read::{Location, WORK_BYTES, WORK_STEPS, decode_location, geometry_error, invalid},
    wkb::decode_with_work,
};
use rtdb_storage_encoding::index_key::KeyRange;
use {rtdb_value::error::Result, rtdb_storage_encoding::signed_word::ordered_instant};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod leaf_range;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod reaching;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod spatial_step;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;
use leaf_range::{first_meeting, joined};
pub use leaf_range::{LeafRange, canonical_meeting, clip, intersect, settles, uncovered};
use spatial_step::{Payload, Posting, Touch};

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
    /// A typed geometry column's canonical WGS84 XY WKB.
    Shape(&'a [u8]),
    Tagged(&'a [u8]),
    Residual,
}

impl SpatialImage<'_> {
    pub(super) fn project(self, mut post: impl FnMut(&[u8], &[u8])) {
        match self {
            Self::Null => {}
            Self::Point { lon, lat } => post_position([lon, lat], post),
            Self::Shape(wkb) => post_shape(stored_shape(wkb), post),
            Self::Tagged(bytes) => post_tagged(bytes, post),
            Self::Residual => post(&[GEOMETRY_RESIDUAL], &[]),
        }
    }
}

fn post_position([lon, lat]: [f64; 2], mut post: impl FnMut(&[u8], &[u8])) {
    if !spatial_step::is_posted(lon.is_finite(), lat.is_finite()) { return; }
    let leaf = rtdb_geometry::cells::leaf_of([lon, lat]);
    let mut payload = [0; 16];
    payload[..8].copy_from_slice(&lon.to_be_bytes());
    payload[8..].copy_from_slice(&lat.to_be_bytes());
    post(&leaf.raw().to_be_bytes(), &payload);
}

/// Posts a stored geometry, or one whose bytes are not admitted. A point geometry posts as a point column does.
fn post_shape(geometry: Option<Geometry>, post: impl FnMut(&[u8], &[u8])) {
    let Some(geometry) = geometry else { return post_cover(unread_cover(), post); };
    match (posting_kind(&geometry), &geometry.coords) {
        (Posting::Point, Coords::Point(position)) => post_position(*position, post),
        (Posting::Nothing, _) => {}
        (Posting::Point | Posting::Cover, _) => post_cover(shape_cover(&geometry), post),
    }
}

fn post_cover(cover: Vec<CellId>, mut post: impl FnMut(&[u8], &[u8])) {
    let payload = shape_payload(&cover);
    for cell in cover { post(&cell.range().0.to_be_bytes(), &payload); }
}

fn post_tagged(bytes: &[u8], mut post: impl FnMut(&[u8], &[u8])) {
    let mut work = GeometryWork::with_limits(WORK_STEPS, WORK_BYTES);
    match decode_location(bytes, &mut work).and_then(|location| posting_keys(&location, &mut work)) {
        Ok(keys) => {
            for &key in keys.as_slice() { post(&covering_key(key), &[]); }
        }
        Err(_) => post(&[GEOMETRY_RESIDUAL], &[]),
    }
}

fn posting_kind(geometry: &Geometry) -> Posting {
    spatial_step::posting_of(matches!(geometry.coords, Coords::Point(_)), geometry.is_empty())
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
    match (posting_kind(&location.geometry), &location.geometry.coords) {
        (Posting::Point, Coords::Point(coords)) => point_key(coords, location.position_accuracy().unwrap_or(Some(0.0)))
            .map(PostingKeys::One)
            .map_err(|error| invalid(error.to_string())),
        (Posting::Nothing, _) => Ok(PostingKeys::One(empty_key())),
        (Posting::Point | Posting::Cover, _) => shape_keys(&location.geometry, work)
            .map(PostingKeys::Cover)
            .map_err(geometry_error),
    }
}

/// The geometry a typed geometry column stores, or none where its bytes are not admitted WGS84 XY WKB.
pub fn stored_shape(wkb: &[u8]) -> Option<Geometry> { admitted_shape(wkb).ok() }

/// The geometry a typed geometry column stores, or why its bytes are not admitted.
pub fn admitted_shape(wkb: &[u8]) -> std::result::Result<Geometry, GeometryRefusal> {
    decode_with_work(wkb, &GeometrySpace::wgs84_xy(), &LARGE, &mut GeometryWork::with_limits(WORK_STEPS, WORK_BYTES))
}

/// The cells a value that is not admitted posts under. Every region meets it, so a read finds it and can refuse it, while
/// a flush, a compaction and an erase carry it as they carry any other value.
pub fn unread_cover() -> Vec<CellId> { spatial_step::all_faces(CellId::faces()) }

/// The cells a stored shape posts under, in leaf order: its bounded cover of the cells meeting it, or the six faces
/// where that cover exceeds the spatial work bound. Either holds every leaf the shape meets.
pub fn shape_cover(geometry: &Geometry) -> Vec<CellId> {
    let mut work = GeometryWork::with_limits(WORK_STEPS, WORK_BYTES);
    let cover = PreparedGeometry::new(geometry.clone(), Preparation::Topology, &mut work)
        .and_then(|prepared| cells::cover(&Near { geometry: &prepared, reach_m: 0.0 }, MAX_SHAPE_CELLS, &mut work));
    let mut cover = match spatial_step::usable_cover(cover, true) {
        Some(cells) => cells,
        None => unread_cover(),
    };
    cover.sort_unstable_by_key(|cell| cell.range().0);
    cover
}

/// Leads a shape posting's payload, where a point posting holds its longitude: no finite longitude has these bits.
pub const SHAPE_MARK: [u8; 8] = [0xFF; 8];

/// A shape posting's payload: the mark, then the raw id of every cell of the shape's cover. Every posting of a shape
/// carries its whole cover, so a read keeps exactly one of them without state.
pub fn shape_payload(cover: &[CellId]) -> Vec<u8> {
    let mut payload = Vec::with_capacity(spatial_step::payload_room(cover.len()));
    payload.extend_from_slice(&SHAPE_MARK);
    for cell in cover { payload.extend_from_slice(&cell.raw().to_be_bytes()); }
    payload
}

/// What a typed spatial posting holds, its expiry removed.
pub enum Posted {
    Point([f64; 2]),
    /// The leaf ranges of the shape's cover, in leaf order.
    Shape(Vec<LeafRange>),
}

impl Posted {
    pub fn decode(payload: &[u8]) -> Option<Self> {
        let (chunks, []) = payload.as_chunks::<8>() else { return None };
        let kind = spatial_step::payload_of(chunks.len(), chunks.first() == Some(&SHAPE_MARK));
        match (kind, chunks) {
            (Payload::Point, [lon, lat]) => Some(Self::Point([f64::from_be_bytes(*lon), f64::from_be_bytes(*lat)])),
            (Payload::Shape, [_, cells @ ..]) => cells.iter()
                .map(|raw| CellId::from_raw(u64::from_be_bytes(*raw)).map(|cell| {
                    let (first, last) = cell.range();
                    LeafRange { first, last }
                }))
                .collect::<Option<Vec<_>>>()
                .map(Self::Shape),
            _ => None,
        }
    }
}

/// Padding in degrees of every cell box a box region is tested against, beyond the cell's own margins.
/// It closes the seam, so a box reaching either side of 180 degrees meets the leaves of both.
const PIECE_PAD_DEGREES: f64 = 1e-7;

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl LeafRange {
    /// The first leaf where any of `cover` meets sorted disjoint `leaves`: where a read meets a shape in leaf order.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires leaf_range::disjoint(leaves@), leaf_range::filled(cover@),
        ensures leaf_range::meets_first(cover@, leaves@, out),
    ))]
    pub fn first_meeting(cover: &[Self], leaves: &[Self]) -> Option<u64> { first_meeting(cover, leaves) }
}

impl LeafRange {
    /// Every leaf of the six faces.
    pub fn every() -> Self {
        let faces = CellId::faces();
        Self { first: faces[0].range().0, last: faces[5].range().1 }
    }

    /// The typed spatial postings under these leaves after the ordered place `prefix`.
    pub fn keys(self, prefix: &[u8]) -> KeyRange {
        let bound = |leaf: u64| [prefix, &leaf.to_be_bytes()[..]].concat();
        (bound(self.first), bound(spatial_step::end_behind(self.last)))
    }

    /// The ranges in ascending order, overlapping and adjacent ones joined ([`joined`]).
    pub fn union(mut ranges: Vec<Self>) -> Vec<Self> {
        ranges.sort_unstable();
        joined(&ranges)
    }

    /// This range from the first leaf of its first leaf's face: every cell reaching into it starts there or later.
    pub fn from_face(self) -> Self {
        let face = CellId::from_raw(self.first).map(|leaf| leaf.parent(0).range().0);
        let (first, last) = spatial_step::face_bounds(face, self.first, self.last);
        Self { first, last }
    }

    /// The first leaves of the cells that hold this range's first leaf and start before it, ascending. A shape
    /// posting is keyed by its cell's first leaf, so a read seeks these keys alone to find the larger cells that
    /// reach into the range from before it.
    pub fn ancestor_firsts(self) -> Vec<u64> {
        let Some(leaf) = CellId::from_raw(self.first) else { return Vec::new() };
        reaching::reaching(leaf)
    }
}

/// The WGS84 positions a typed point read can match.
pub enum PointRegion<'a> {
    /// A closed longitude and latitude box. It crosses the antimeridian where `west > east`.
    Box(BoxRegion),
    /// The positions within `reach_m` metres of a geometry.
    Near { geometry: &'a PreparedGeometry, reach_m: f64 },
}

/// The leaf ranges holding every posting `region` can match, sorted and disjoint: a stored point's leaf, and one leaf at least
/// under a cell of each stored shape, since shapes are covered by the same rule.
/// A region whose cover exceeds the spatial work bound seeks every leaf; the exact residual still decides each row.
pub fn point_leaves(region: PointRegion<'_>) -> Vec<LeafRange> {
    let mut work = GeometryWork::with_limits(WORK_STEPS, WORK_BYTES);
    let cover = match region {
        PointRegion::Box(area) => {
            let target = BoxTarget(area.parts().into_iter()
                .map(|(west, east)| [west, area.south, east, area.north]).collect());
            cells::cover(&target, MAX_QUERY_CELLS, &mut work)
        }
        PointRegion::Near { geometry, reach_m } => cells::cover(&Near { geometry, reach_m }, MAX_QUERY_CELLS, &mut work),
    };
    match spatial_step::usable_cover(cover, false) {
        Some(cells) => LeafRange::union(cells.into_iter().map(|cell| {
            let (first, last) = cell.range();
            LeafRange { first, last }
        }).collect()),
        None => vec![LeafRange::every()],
    }
}

/// The query's closed boxes on either side of the antimeridian.
struct BoxTarget(Vec<[f64; 4]>);

impl BoxTarget {
    fn piece(&self, bounds: [f64; 4], work: &mut GeometryWork) -> std::result::Result<Touch, GeometryRefusal> {
        work.charge(self.0.len())?;
        Ok(spatial_step::touch_of(
            self.0.iter().any(|query| contains(query, &bounds)),
            self.0.iter().any(|query| boxes_meet(query, &bounds)),
        ))
    }
}

impl CellTarget for BoxTarget {
    fn relate(&self, cell: &Cell, work: &mut GeometryWork) -> std::result::Result<CellRelation, GeometryRefusal> {
        let [west, south, east, north] = cell.bounds();
        let mut piece = |west, east| -> std::result::Result<Touch, GeometryRefusal> {
            self.piece([west, south - PIECE_PAD_DEGREES, east, north + PIECE_PAD_DEGREES], work)
        };
        let (west, east) = (west - PIECE_PAD_DEGREES, east + PIECE_PAD_DEGREES);
        if !(east - west < 360.0) { return piece(-180.0, 180.0).map(relation); }
        let shift = ((west + 180.0) / 360.0).floor() * 360.0;
        let (west, east) = (west - shift, east - shift);
        if east <= 180.0 { return piece(west, east).map(relation); }

        // Only agreement across both pieces can establish containment or exclusion.
        let first = piece(west, 180.0)?;
        let second = piece(-180.0, east - 360.0)?;
        Ok(relation(spatial_step::touch_across(first, second)))
    }
}

fn relation(touch: Touch) -> CellRelation {
    match touch {
        Touch::Inside => CellRelation::Inside,
        Touch::Meets => CellRelation::Meets,
        Touch::Misses => CellRelation::Misses,
    }
}

fn contains(outer: &[f64; 4], inner: &[f64; 4]) -> bool {
    spatial_step::holds_sides(outer[0] <= inner[0], outer[1] <= inner[1], inner[2] <= outer[2], inner[3] <= outer[3])
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_geometry::{Geometry, GeometrySpace, Kind};
    use rtdb_storage_encoding::spatial_geometry::SpatialValue;

    #[test]
    fn tagged_wkb_geometry_and_positions_decode_and_produce_posting_keys() {
        let mut work = GeometryWork::default();
        let wkb = Geometry::new(Kind::Point, Coords::Point([1.0, 2.0]), GeometrySpace::wgs84_xy()).wkb();
        let geom = decode_location(&SpatialValue::Geometry(&wkb).encode().unwrap(), &mut work).unwrap();
        let pos_no_acc = decode_location(&SpatialValue::Position { point: &wkb, accuracy: None }.encode().unwrap(), &mut work).unwrap();
        let pos_acc = decode_location(&SpatialValue::Position { point: &wkb, accuracy: Some(5.0) }.encode().unwrap(), &mut work).unwrap();
        assert_eq!(posting_keys(&geom, &mut work).unwrap().as_slice().len(), 1);
        assert_eq!(posting_keys(&pos_no_acc, &mut work).unwrap().as_slice().len(), 1);
        assert_eq!(posting_keys(&pos_acc, &mut work).unwrap().as_slice().len(), 1);

        let line_wkb = Geometry::new(Kind::LineString, Coords::Points(vec![[0.0, 0.0], [1.0, 1.0]]), GeometrySpace::wgs84_xy()).wkb();
        let invalid_pos = SpatialValue::Position { point: &line_wkb, accuracy: None }.encode().unwrap();
        assert_eq!(decode_location(&invalid_pos, &mut work).err().unwrap().code.name, "rtdb.spatial/invalid");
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
    fn a_seam_cell_charges_both_pieces_even_when_the_first_meets() {
        let face = cells::leaf_of([179.0, 0.0]).parent(0);
        let cell = Cell::new(face, &mut GeometryWork::default()).unwrap();
        let target = BoxTarget(vec![[170.0, -1.0, 180.0, 1.0]]);
        assert!(target.relate(&cell, &mut GeometryWork::with_limits(1, 0)).is_err());
        assert_eq!(target.relate(&cell, &mut GeometryWork::with_limits(2, 0)).unwrap(), CellRelation::Meets);
    }

    #[test]
    fn a_zero_width_seam_query_keeps_both_longitude_aliases() {
        for longitude in [-180.0, 180.0] {
            let leaves = boxed(longitude, 0.0, longitude, 0.0);
            assert!(holds(&leaves, [-180.0, 0.0]));
            assert!(holds(&leaves, [180.0, 0.0]));
            assert!(!holds(&leaves, [0.0, 0.0]));
        }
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

    /// The edges of a leaf are a few centimetres long, and the rounding of their planes is not small beside the radius.
    #[test]
    fn a_read_of_a_small_radius_seeks_every_leaf_within_it() {
        for (centre, radius_m, stored) in [
            ([-101.5651208608, 14.3346607842], 0.1956, [-101.5651208608, 14.334659019443]),
            ([108.3868469955, 7.2244420716], 0.1838, [108.3868469955, 7.224443730633]),
            ([-18.7227897185, -14.3842674914], 0.2068, [-18.7227897185, -14.384269357726]),
            ([73.3033098469, -31.5645867566], 0.2161, [73.303307601468, -31.5645864562]),
        ] {
            assert!(rtdb_geometry::predicates::point_distance(centre, stored) <= radius_m, "{centre:?}");
            let reach_m = rtdb_geometry::predicates::distance_reach(radius_m);
            assert!(holds(&near(Kind::Point, Coords::Point(centre), reach_m), stored), "{centre:?}");
        }
    }

    /// Each polygon holds a cell and starts where a corner of that cell rounds to, which can be just outside the cell.
    #[test]
    fn a_cover_holds_a_cell_whose_corner_rounds_across_an_edge_beside_it() {
        use rtdb_geometry::arcs;
        for step in 1..40 {
            let shift = cells::MAX_LEVEL - 14;
            let id = CellId::from_face_ij(3, (step * 397) << shift, (step * 211) << shift).parent(14);
            let corners = *Cell::new(id, &mut GeometryWork::default()).unwrap().corners();
            let middle = [0, 1, 2].map(|axis| (corners[0][axis] + corners[2][axis]) / 2.0);
            let beyond = |corner: [f64; 3]| arcs::position([0, 1, 2].map(|axis| middle[axis] + 1.4 * (corner[axis] - middle[axis])));
            let first = arcs::position(corners[0]);
            let ring = vec![first, beyond(corners[1]), beyond(corners[2]), beyond(corners[3]), first];
            let region = Geometry::new(Kind::Polygon, Coords::Polygons(vec![vec![ring]]), GeometrySpace::wgs84_xy());
            let region = PreparedGeometry::new(region, Preparation::Topology, &mut GeometryWork::default()).unwrap();
            let points = point_leaves(PointRegion::Near { geometry: &region, reach_m: 0.0 });
            assert!(points.windows(2).all(|pair| pair[0].last < pair[1].first));
            for across in 1..10 {
                for along in 1..10 {
                    let at = |from: [f64; 3], to: [f64; 3], part: i32| arcs::interpolate(from, to, f64::from(part) / 10.0);
                    let point = arcs::position(at(at(corners[0], corners[1], across), at(corners[3], corners[2], across), along));
                    assert!(region.holds(point, &mut GeometryWork::default()).unwrap() && holds(&points, point), "{step} {point:?}");
                }
            }
        }
    }

    /// The polygon holds the cell of face 4, level 16, i 47602, j 42410, whose first corner rounds onto the first vertex. Asked
    /// that corner, the cell was told to miss, and the box inside it met no posting of the polygon.
    #[test]
    fn a_shape_is_found_in_a_cell_whose_first_corner_rounds_onto_its_vertex() {
        let first = [-77.318_083_605_258_14, -19.915_234_515_573_18];
        let ring = vec![first, [-77.318_243_157_818_19, -19.917_199_753_832_087], [-77.316_168_956_417_63, -19.917_050_249_228_406],
            [-77.316_168_956_417_63, -19.914_933_711_395_737], first];
        let polygon = Geometry::new(Kind::Polygon, Coords::Polygons(vec![vec![ring]]), GeometrySpace::wgs84_xy());
        let shift = cells::MAX_LEVEL - 16;
        let (first, last) = CellId::from_face_ij(4, 47_602 << shift, 42_410 << shift).parent(16).range();
        let cover: Vec<_> = shape_cover(&polygon).iter().map(|cell| { let (first, last) = cell.range(); LeafRange { first, last } }).collect();
        assert!(cover.iter().any(|held| held.first <= first && last <= held.last));
        let sought = boxed(-77.317_455_364_510_68, -19.916_013_470_132_818, -77.317_275_866_557_81, -19.915_817_370_536_566);
        assert!(LeafRange::first_meeting(&cover, &sought).is_some());
    }

    #[test]
    fn a_shape_posts_every_cell_of_its_cover_with_the_whole_cover_and_a_point_geometry_posts_as_a_point() {
        let polygon = Geometry::new(Kind::Polygon,
            Coords::Lines(vec![vec![[0.0, 0.0], [30.0, 0.0], [30.0, 30.0], [0.0, 30.0], [0.0, 0.0]]]), GeometrySpace::wgs84_xy());
        let mut posted = Vec::new();
        SpatialImage::Shape(&polygon.wkb()).project(|key, payload| posted.push((key.to_vec(), payload.to_vec())));
        let cover = shape_cover(&polygon);
        assert!(!cover.is_empty() && cover.len() <= MAX_SHAPE_CELLS);
        assert_eq!(posted.len(), cover.len());
        for ((key, payload), cell) in posted.iter().zip(&cover) {
            assert_eq!(key.as_slice(), cell.range().0.to_be_bytes().as_slice());
            let Some(Posted::Shape(ranges)) = Posted::decode(payload) else { panic!("a shape payload") };
            assert_eq!(ranges.len(), cover.len());
        }
        // Every leaf the polygon meets lies under its cover, its far corner included.
        let leaf = cells::leaf_of([29.9, 29.9]).raw();
        assert!(cover.iter().any(|cell| { let (first, last) = cell.range(); first <= leaf && leaf <= last }));

        let point = Geometry::new(Kind::Point, Coords::Point([2.35, 48.85]), GeometrySpace::wgs84_xy());
        let mut posted = Vec::new();
        SpatialImage::Shape(&point.wkb()).project(|key, payload| posted.push((key.to_vec(), payload.to_vec())));
        assert_eq!(posted.len(), 1);
        assert!(matches!(Posted::decode(&posted[0].1), Some(Posted::Point([lon, lat])) if lon == 2.35 && lat == 48.85));
        let empty = Geometry::new(Kind::LineString, Coords::Empty, GeometrySpace::wgs84_xy());
        let mut posted = 0;
        SpatialImage::Shape(&empty.wkb()).project(|_, _| posted += 1);
        assert_eq!(posted, 0);
    }

    #[test]
    fn a_read_meets_a_shape_first_where_its_cover_meets_the_leaves_and_seeks_the_cells_reaching_in() {
        let range = |first, last| LeafRange { first, last };
        let leaves = [range(10, 20), range(40, 50)];
        assert_eq!(LeafRange::first_meeting(&[range(15, 45)], &leaves), Some(15));
        assert_eq!(LeafRange::first_meeting(&[range(0, 12)], &leaves), Some(10));
        assert_eq!(LeafRange::first_meeting(&[range(30, 60), range(21, 25)], &leaves), Some(40));
        assert_eq!(LeafRange::first_meeting(&[range(21, 39)], &leaves), None);

        let leaf = cells::leaf_of([2.35, 48.85]);
        let firsts = LeafRange { first: leaf.raw(), last: leaf.raw() }.ancestor_firsts();
        assert!(firsts.windows(2).all(|pair| pair[0] < pair[1]));
        assert!(firsts.iter().all(|first| *first < leaf.raw()));
        let face = leaf.parent(0).range().0;
        assert!(firsts.contains(&face) || face == leaf.raw());
        assert_eq!(range(leaf.raw(), u64::MAX).from_face(), range(face, u64::MAX));
        assert_eq!(range(0, 42).from_face(), range(0, 42));
    }

    #[test]
    fn unread_shapes_post_every_face_in_order() {
        assert_eq!(unread_cover(), CellId::faces());
    }

    #[test]
    fn one_searched_ring_can_cover_many_new_ranges_and_the_last_endpoint() {
        let range = |first, last| LeafRange { first, last };
        let next = [range(1, 5), range(9, 11), range(19, 25), range(31, u64::MAX)];
        let prior = [range(3, 21), range(25, 27), range(35, u64::MAX)];
        assert_eq!(uncovered(&next, &prior), [range(1, 2), range(22, 24), range(31, 34)]);
        assert!(uncovered(&next, &next).is_empty());
    }

    #[test]
    fn leaf_ranges_join_and_subtract() {
        let range = |first, last| LeafRange { first, last };
        let faces = CellId::faces().map(|face| { let (first, last) = face.range(); range(first, last) });
        assert_eq!(LeafRange::union(faces.to_vec()), vec![LeafRange::every()]);
        assert_eq!(LeafRange::union(vec![range(9, 11), range(1, 3), range(4, 5)]), vec![range(1, 5), range(9, 11)]);
        assert_eq!(
            uncovered(&[range(1, 20)], &[range(0, 2), range(5, 6), range(19, 30)]),
            vec![range(3, 4), range(7, 18)],
        );
        assert!(uncovered(&[range(5, 6)], &[range(1, 10)]).is_empty());
        // Leaf 5 lies between the first two. Only the even 8 lies between the last two.
        assert_eq!(LeafRange::union(vec![range(1, 4), range(6, 7), range(9, 11)]), vec![range(1, 4), range(6, 11)]);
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
