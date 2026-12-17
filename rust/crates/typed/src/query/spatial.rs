use serde::{Deserialize, Serialize};
use rtdb_geometry::{
    Coords, Geometry, GeometryDeclaration, GeometryRefusal, GeometrySpace, GeometryWork, Kind as GeometryKind, Size, cells,
    predicates::{
        BoxRegion, CoverPredicate, MAX_POINT_DISTANCE_METRES, MIN_CURVATURE_RADIUS_METRES, classify_box, point_distance,
        prepared::{Preparation, PreparedGeometry},
    },
    spatial_read::geometry_error,
    wkb::decode_with_work,
};
use rtdb_index::section::{IndexRead, SignedEntry};
use rtdb_value::{
    coord::Version,
    error::{Anomaly, IncorrectKind, Kind, LimitKind, Result as ReadResult},
    index_key::{KeyRange, skip_ordered_field, split_ordered_place},
    place::row_key,
};

use rtdb_index::{projection::VersionId, derive::sliced_entry_key, spatial::{LeafRange, PointRegion, point_leaves}};
use crate::{index_projection::projection, seek::{ordered_tuple_key, spatial_prefixes}, model::{F64, IndexKind, Row, TableDef, Value}};

use super::{Query, RankedWindow, Shape, ranked::{Rank, RankedPosition}};

pub const MAX_WKB_BYTES: usize = 1 << 20;
/// The first ring a distance read seeks, in metres, unless its continuation already lies farther out.
const FIRST_REACH_M: f64 = 1_000.0;
/// Each further ring's radius over the previous one.
const RING_GROWTH: f64 = 4.0;
/// The index entries an unrestricted read inspects, or the visible rows a label-restricted one keeps, before a region
/// page ends at its continuation and a distance read is refused.
pub const MAX_SPATIAL_CANDIDATES: usize = 1 << 16;

/// The WGS84 positions a spatial read selects. `Within` and `Intersects` are regions: their hits score zero and keep
/// the order of the index's leaf cells. `Near` and `Knn` rank by geodesic distance in metres.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum SpatialArea {
    /// A closed longitude and latitude box, crossing the antimeridian where `west > east`.
    Within { west: F64, south: F64, east: F64, north: F64 },
    Near { lon: F64, lat: F64, radius_m: F64 },
    /// A geometry with great elliptic edges, and every position within `distance_m` of it.
    Intersects { wkb: Vec<u8>, distance_m: Option<F64> },
    Knn { lon: F64, lat: F64 },
}

/// A spatial read's bounded partition seeks and exact residual, shared by stored and staged points.
/// It seeks the leaf cells covering its area after each fixed partition tuple. A distance area seeks growing rings
/// until its page is settled or its radius is reached. A region seeks its leaves in order from its continuation.
pub struct SpatialProbe<'a> {
    query: &'a Query,
    column: &'a str,
    area: Area,
    /// The geometry work an unrestricted read may still spend on exact predicates.
    work: GeometryWork,
    prefixes: Vec<Vec<Value>>,
    partitions: Vec<String>,
    inspected: usize,
    /// The leaves of the current ring not sought by an earlier one.
    leaves: Vec<LeafRange>,
    sought: Vec<LeafRange>,
    /// The first and last leaf any ring can seek, or none where the area can match no stored point.
    envelope: Option<LeafRange>,
    /// The current ring's radius in metres, for a distance area.
    reach: Option<f64>,
}

/// Where one index entry stands in a region's leaf order: its cell, row id and place.
pub type LeafOrder<'e> = (u64, &'e [u8], &'e [u8]);

/// What one index entry is to a spatial read.
pub enum SpatialPosting {
    /// A point of the area that can enter the page.
    Candidate { key: Vec<u8>, version: VersionId, rank: Rank },
    Excluded,
    /// This entry and every later one of its range rank after a full page and its lookahead.
    Past,
}

impl<'a> SpatialProbe<'a> {
    pub fn new(def: &'a TableDef, query: &'a Query) -> Result<Self, String> {
        let Shape::Spatial { index, area, .. } = &query.shape else { unreachable!() };
        let index = def.index(index).ok_or("No spatial projection")?;
        let IndexKind::Spatial { column, .. } = &index.kind else { return Err("No spatial projection".into()) };
        let projection = projection(def, index, &[]).ok_or("No spatial projection")?;
        let prefixes = spatial_prefixes(&projection.partitions, query.predicate.row_filter())
            .ok_or("A spatial read must fix every partition field within the prefix bound")?;
        Ok(Self {
            query, column, area: area.prepare()?, work: GeometryWork::default(), prefixes, partitions: projection.partitions, inspected: 0,
            leaves: Vec::new(), sought: Vec::new(), envelope: None, reach: None,
        })
    }

    /// Whether the read is a region, whose hits score zero and rank by leaf cell.
    pub fn is_region(&self) -> bool { self.area.is_region() }

    /// Covers the area for a section read: its envelope and its first ring.
    pub fn cover(&mut self) {
        let Shape::Spatial { after, .. } = &self.query.shape else { unreachable!() };
        self.reach = self.area.first_reach(after.as_ref().map(|after| after.position.score.0));
        let mut every = self.area.leaves(None);
        if self.area.is_region() && let Some(after) = after {
            every = clip(every, Some(LeafRange { first: after.position.cell, last: u64::MAX }));
        }
        self.envelope = every.first().zip(every.last()).map(|(first, last)| LeafRange { first: first.first, last: last.last });
        self.leaves = if self.reach.is_some() { clip(self.area.leaves(self.reach), self.envelope) } else { every };
    }

    /// The current ring's posting ranges at `place`.
    pub fn ranges<'p>(&'p self, place: &'p [u8]) -> impl Iterator<Item = KeyRange> + 'p {
        self.prefixes.iter().flat_map(move |prefix| {
            let prefix = ordered_tuple_key(place, prefix).expect("spatial partitions have ordered values");
            self.leaves.iter().map(move |leaves| leaves.keys(&prefix))
        })
    }

    /// A region's leaf ranges in leaf order. A region seeks them all at once from its continuation's cell.
    pub fn region_leaves(&self) -> Vec<LeafRange> { self.leaves.clone() }

    /// The posting ranges of one leaf range at `place`, one per partition tuple.
    pub fn leaf_ranges<'p>(&'p self, place: &'p [u8], leaves: LeafRange) -> impl Iterator<Item = KeyRange> + 'p {
        self.prefixes.iter().map(move |prefix| {
            leaves.keys(&ordered_tuple_key(place, prefix).expect("spatial partitions have ordered values"))
        })
    }

    /// An entry's place in a region's leaf order.
    pub fn leaf_order<'e>(&self, entry: &'e SignedEntry) -> ReadResult<LeafOrder<'e>> {
        let (place, leaf, id, _) = self.split(entry)?;
        Ok((leaf, id, place))
    }

    /// The continuation of a region page that ends after the entry at `order`, whatever its version and valid slice.
    pub fn region_cut(&self, (cell, id, place): LeafOrder<'_>) -> RankedPosition {
        RankedPosition {
            table: None, score: F64(0.0), cell, id: id.to_vec(), place: place.to_vec(),
            version: Version(u64::MAX), ordinal: u64::MAX, valid_from: i64::MAX,
        }
    }

    /// Spends one unit of a region read's work: an inspected entry, or a kept visible row under labels.
    /// False once the read has spent its bound; the page then ends at its last inspected entry or kept row.
    pub fn spend(&mut self) -> bool {
        if self.inspected == MAX_SPATIAL_CANDIDATES { return false; }
        self.inspected += 1;
        true
    }

    /// The cell of a live row's index entry, where this read seeks it: its partition is one the read fixes and its
    /// point lies in the leaves the read covers. Replay walks these entries in leaf order as the read did.
    pub fn sought_cell(&self, row: &Row) -> Option<u64> {
        let Some(Value::Point { lon, lat }) = row.columns.get(self.column) else { return None };
        if !point(lon.0, lat.0) { return None; }
        let tuple = self.partitions.iter()
            .map(|field| row.columns.get(field).cloned().unwrap_or(Value::Null)).collect::<Vec<_>>();
        let key = ordered_tuple_key(&row.place, &tuple)?;
        if !self.prefixes.iter().any(|prefix| ordered_tuple_key(&row.place, prefix).is_some_and(|sought| sought == key)) {
            return None;
        }
        let leaf = cells::leaf_of([lon.0, lat.0]).raw();
        self.leaves.iter().any(|leaves| (leaves.first..=leaves.last).contains(&leaf)).then_some(leaf)
    }

    /// An entry's place, leaf cell, row id and payload.
    fn split<'e>(&self, entry: &'e SignedEntry) -> ReadResult<(&'e [u8], u64, &'e [u8], &'e [u8])> {
        let corrupt = || Anomaly::from_code(rtdb_index::errors::CORRUPT_SECTION, "A spatial section has an invalid entry");
        let (place, mut rest) = sliced_entry_key(&entry.key).and_then(split_ordered_place).ok_or_else(corrupt)?;
        for _ in 0..self.partitions.len() { rest = skip_ordered_field(rest).ok_or_else(corrupt)?; }
        let (leaf, rest) = rest.split_first_chunk::<8>().ok_or_else(corrupt)?;
        let (id, rest) = split_ordered_place(rest).ok_or_else(corrupt)?;
        if id.is_empty() || !rest.is_empty() { return Err(corrupt()); }
        Ok((place, u64::from_be_bytes(*leaf), id, &entry.payload))
    }

    /// The posting ranges every ring can seek at `place`, one per partition tuple.
    pub fn span<'p>(&'p self, place: &'p [u8]) -> impl Iterator<Item = KeyRange> + 'p {
        self.envelope.into_iter().flat_map(move |envelope| self.prefixes.iter().map(move |prefix| {
            envelope.keys(&ordered_tuple_key(place, prefix).expect("spatial partitions have ordered values"))
        }))
    }

    /// Moves a distance read to its next ring once the current one has been sought.
    /// False when the page is settled: it holds its lookahead hit within the ring, so every point outside ranks after
    /// it; or the ring reached the radius.
    pub fn widen<R: Clone>(&mut self, window: &RankedWindow<'_, R>) -> bool {
        let (Some(reach), Area::Distance { radius_m, .. }) = (self.reach, &self.area) else { return false };
        let radius_m = *radius_m;
        self.sought = LeafRange::union(self.sought.iter().chain(&self.leaves).copied().collect());
        if reach >= radius_m.min(MAX_POINT_DISTANCE_METRES) || window.lookahead_score().is_some_and(|score| score <= reach) { return false; }
        let next = (reach * RING_GROWTH).min(radius_m);
        self.reach = Some(next);
        self.leaves = clip(LeafRange::uncovered(&self.area.leaves(Some(next)), &self.sought), self.envelope);
        true
    }

    pub fn entries<'read, 'section>(
        &self, read: &'read IndexRead<'section>, range: &KeyRange, now: i64,
    ) -> impl Iterator<Item = &'section SignedEntry> + use<'read, 'section> {
        read.scan_valid(range, self.query.predicate.valid.section_window(), now)
    }

    /// Judges one entry of a range this read sought, in the range's order.
    /// A distance read spends its work here; a region's caller spends it in leaf order, before the posting.
    pub fn posting<R: Clone>(
        &mut self, entry: &SignedEntry, window: &RankedWindow<'_, R>, unrestricted: bool,
    ) -> ReadResult<SpatialPosting> {
        if unrestricted && !self.area.is_region() { self.charge_candidate()?; }
        let (place, leaf, id, payload) = self.split(entry)?;
        let ([lon, lat, _expiry], []) = payload.as_chunks::<8>() else {
            return Err(Anomaly::from_code(rtdb_index::errors::CORRUPT_SECTION, "A spatial section has an invalid entry"));
        };
        if self.area.is_region() {
            // The key alone ranks a region's entry, so it decides the page before the geometry is tested.
            let rank = Rank { score: F64(0.0), cell: leaf };
            if window.beyond_page(rank, id, place) { return Ok(SpatialPosting::Past); }
            if !window.may_include(rank, id, place) { return Ok(SpatialPosting::Excluded); }
        }
        let position = [f64::from_be_bytes(*lon), f64::from_be_bytes(*lat)];
        // A label-restricted read bounds each entry alone: a shared allowance would disclose the rows it cannot see.
        let mut alone = GeometryWork::default();
        let work = if unrestricted { &mut self.work } else { &mut alone };
        let Some(score) = self.area.score(position, window.lookahead_score(), work).map_err(geometry_limit)? else {
            return Ok(SpatialPosting::Excluded);
        };
        let rank = self.area.rank(score, || leaf);
        let key = row_key(place, id);
        Ok(if window.may_include(rank, id, place) && !self.query.staged.edits(&key) {
            SpatialPosting::Candidate { key, version: entry.version, rank }
        } else {
            SpatialPosting::Excluded
        })
    }

    /// Spends one unit of a distance read's work, which refuses past its bound.
    pub fn charge_candidate(&mut self) -> ReadResult<()> {
        self.inspected += 1;
        if self.inspected > MAX_SPATIAL_CANDIDATES {
            return Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::RowCount)).code(),
                "The spatial read exceeds its section candidate limit"));
        }
        Ok(())
    }

    pub fn row_score(&self, row: &Row) -> ReadResult<Option<Rank>> {
        if !self.query.predicate.matches(row) { return Ok(None); }
        let Some(Value::Point { lon, lat }) = row.columns.get(self.column) else { return Ok(None) };
        let position = [lon.0, lat.0];
        let score = self.area.score(position, None, &mut GeometryWork::default()).map_err(geometry_limit)?;
        Ok(score.map(|score| self.area.rank(score, || cells::leaf_of(position).raw())))
    }
}

/// A read whose exact predicates exceed the geometry work bound is refused as a limit, as one over its candidate bound is.
fn geometry_limit(refusal: GeometryRefusal) -> Anomaly {
    if refusal.bound.is_some() {
        return Anomaly::from_code(Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::RowCount)).code(),
            format!("The spatial read exceeds its geometry work limit: {refusal}"));
    }
    geometry_error(refusal)
}

impl SpatialArea {
    pub(super) fn prepare(&self) -> Result<Area, String> {
        match self {
            Self::Within { west, south, east, north }
                if point(west.0, south.0) && point(east.0, north.0) && south.0 <= north.0 =>
            {
                Ok(Area::Box(BoxRegion { west: west.0, south: south.0, east: east.0, north: north.0 }))
            }
            Self::Near { lon, lat, radius_m } if point(lon.0, lat.0) && distance(*radius_m) => {
                Area::distance([lon.0, lat.0], radius_m.0)
            }
            Self::Knn { lon, lat } if point(lon.0, lat.0) => Area::distance([lon.0, lat.0], f64::INFINITY),
            Self::Intersects { wkb, distance_m } if wkb.len() <= MAX_WKB_BYTES && distance_m.is_none_or(distance) => {
                let declaration = GeometryDeclaration { space: GeometrySpace::wgs84_xy(), size: Size::Large };
                let mut work = GeometryWork::default();
                let region = decode_with_work(wkb, &declaration.space, &declaration.limits(), &mut work)
                    .map_err(|refusal| refusal.to_string())?;
                if region.is_empty() { return Ok(Area::Empty); }
                let region = PreparedGeometry::new(region, Preparation::Topology, &mut work).map_err(|refusal| refusal.to_string())?;
                Ok(Area::Region { region, distance_m: distance_m.map(|distance| distance.0) })
            }
            _ => Err("Invalid spatial coordinates, distance, or WKB size".into()),
        }
    }
}

/// A prepared [`SpatialArea`]. One geometry kernel decides its cover and its exact predicate.
pub(super) enum Area {
    /// An empty geometry, which no position meets or approaches.
    Empty,
    Box(BoxRegion),
    Distance { centre: [f64; 2], origin: PreparedGeometry, radius_m: f64 },
    Region { region: PreparedGeometry, distance_m: Option<f64> },
}

impl Area {
    fn distance(centre: [f64; 2], radius_m: f64) -> Result<Self, String> {
        let origin = PreparedGeometry::new(ground_point(centre), Preparation::Topology, &mut GeometryWork::default())
            .map_err(|refusal| refusal.to_string())?;
        Ok(Self::Distance { centre, origin, radius_m })
    }

    /// Whether every hit scores zero and ranks by its leaf cell.
    fn is_region(&self) -> bool { !matches!(self, Self::Distance { .. }) }

    fn rank(&self, score: F64, leaf: impl FnOnce() -> u64) -> Rank {
        Rank { score, cell: if self.is_region() { leaf() } else { 0 } }
    }

    /// A distance area's first ring: the smaller of its radius and the first reach, or the continuation's distance.
    fn first_reach(&self, after: Option<f64>) -> Option<f64> {
        let Self::Distance { radius_m, .. } = self else { return None };
        Some(radius_m.min(FIRST_REACH_M.max(after.unwrap_or(0.0))))
    }

    /// The leaves holding every stored point this area can score, within `reach` metres for a distance area.
    fn leaves(&self, reach: Option<f64>) -> Vec<LeafRange> {
        let near = |geometry: &PreparedGeometry, distance_m: f64| {
            let distance_m = distance_m.min(MAX_POINT_DISTANCE_METRES);
            point_leaves(PointRegion::Near { geometry, reach_m: CoverPredicate::Within { distance_m }.reach(0.0) })
        };
        match self {
            Self::Empty => Vec::new(),
            Self::Box(area) => point_leaves(PointRegion::Box(*area)),
            Self::Distance { origin, radius_m, .. } => near(origin, reach.unwrap_or(*radius_m)),
            Self::Region { region, distance_m: Some(distance_m) } => near(region, *distance_m),
            Self::Region { region, distance_m: None } =>
                point_leaves(PointRegion::Near { geometry: region, reach_m: CoverPredicate::Touches.reach(0.0) }),
        }
    }

    pub(super) fn score(
        &self, [lon, lat]: [f64; 2], lookahead: Option<f64>, work: &mut GeometryWork,
    ) -> Result<Option<F64>, GeometryRefusal> {
        if !point(lon, lat) { return Ok(None); }
        // Negative zero names the same position as zero.
        let position = [lon + 0.0, lat + 0.0];
        let held = match self {
            Self::Empty => false,
            Self::Box(area) => work.scoped(|work| classify_box(position, Some(0.0), *area, work))? == "inside",
            Self::Distance { centre, radius_m, .. } => {
                let cutoff = lookahead.map_or(*radius_m, |score| score.min(*radius_m));
                // The meridian's least radius of curvature bounds every path between the two parallels.
                let lower = (lat - centre[1]).abs().to_radians() * MIN_CURVATURE_RADIUS_METRES;
                if lower * (1.0 - 1e-12) > cutoff + 1e-3 { return Ok(None); }
                let distance = point_distance(*centre, position);
                return Ok((distance <= *radius_m).then_some(F64(distance)));
            }
            Self::Region { region, distance_m: None } => region.holds(position, work)?,
            Self::Region { region, distance_m: Some(distance_m) } => work.scoped(|work| {
                let position = PreparedGeometry::new(ground_point(position), Preparation::Metric, work)?;
                region.distance(&position, work)
            })? <= *distance_m,
        };
        Ok(held.then_some(F64(0.0)))
    }
}

fn point(lon: f64, lat: f64) -> bool {
    (-180.0..=180.0).contains(&lon) && (-90.0..=90.0).contains(&lat)
}

fn distance(metres: F64) -> bool { metres.0.is_finite() && metres.0 >= 0.0 }

fn ground_point(position: [f64; 2]) -> Geometry {
    Geometry::new(GeometryKind::Point, Coords::Point(position), GeometrySpace::wgs84_xy())
}

/// The parts of `leaves` within `envelope`, which holds nothing where it is none.
fn clip(leaves: Vec<LeafRange>, envelope: Option<LeafRange>) -> Vec<LeafRange> {
    let Some(envelope) = envelope else { return Vec::new() };
    leaves.into_iter().filter_map(|leaves| {
        let (first, last) = (leaves.first.max(envelope.first), leaves.last.min(envelope.last));
        (first <= last).then_some(LeafRange { first, last })
    }).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn score(area: &Area, lon: f64, lat: f64) -> Option<f64> {
        area.score([lon, lat], None, &mut GeometryWork::default()).unwrap().map(|score| score.0)
    }

    fn region(rings: &[&[[f64; 2]]], distance_m: Option<f64>) -> SpatialArea {
        let polygon = rings.iter().map(|ring| ring.to_vec()).collect();
        let geometry = Geometry::new(GeometryKind::Polygon, Coords::Polygons(vec![polygon]), GeometrySpace::wgs84_xy());
        SpatialArea::Intersects { wkb: geometry.wkb(), distance_m: distance_m.map(F64) }
    }

    const SHELL: &[[f64; 2]] = &[[0.0, 10.0], [4.0, 10.0], [4.0, 14.0], [0.0, 14.0], [0.0, 10.0]];
    const HOLE: &[[f64; 2]] = &[[1.0, 11.0], [1.0, 13.0], [3.0, 13.0], [3.0, 11.0], [1.0, 11.0]];

    #[test]
    fn a_region_holds_its_great_elliptic_edges_and_boundaries_but_not_its_holes() {
        let area = region(&[SHELL, HOLE], None).prepare().unwrap();
        assert_eq!(score(&area, 0.5, 12.0), Some(0.0));
        assert_eq!(score(&area, 0.0, 12.0), Some(0.0));
        assert_eq!(score(&area, 2.0, 12.0), None);
        assert_eq!(score(&area, 4.5, 12.0), None);
        // The northern edge bulges past its parallel between its ends, so a planar test would drop this point.
        assert_eq!(score(&area, 2.0, 14.0001), Some(0.0));
        let SpatialArea::Intersects { mut wkb, .. } = region(&[SHELL], None) else { unreachable!() };
        wkb.pop();
        assert!(SpatialArea::Intersects { wkb, distance_m: None }.prepare().is_err());
    }

    #[test]
    fn a_region_distance_admits_points_around_it_and_an_empty_region_admits_none() {
        // A degree of longitude at 12 degrees north is about 108.9 km.
        let near = region(&[SHELL], Some(60_000.0)).prepare().unwrap();
        assert_eq!(score(&near, 4.5, 12.0), Some(0.0));
        assert_eq!(score(&near, 5.0, 12.0), None);
        assert_eq!(score(&near, 2.0, 12.0), Some(0.0));
        assert!(region(&[SHELL], Some(-1.0)).prepare().is_err());
        let empty = Geometry::new(GeometryKind::MultiPoint, Coords::Empty, GeometrySpace::wgs84_xy()).wkb();
        let empty = SpatialArea::Intersects { wkb: empty, distance_m: Some(F64(1.0e7)) }.prepare().unwrap();
        assert_eq!(score(&empty, 0.0, 0.0), None);
        assert!(empty.leaves(None).is_empty());
    }

    #[test]
    fn a_box_holds_both_names_of_the_antimeridian_and_a_pole_at_every_longitude() {
        let within = |west, south, east, north| {
            SpatialArea::Within { west: F64(west), south: F64(south), east: F64(east), north: F64(north) }.prepare().unwrap()
        };
        let seam = within(170.0, -5.0, 180.0, 5.0);
        assert_eq!(score(&seam, -180.0, 0.0), Some(0.0));
        assert_eq!(score(&seam, -179.0, 0.0), None);
        let polar = within(10.0, 80.0, 20.0, 90.0);
        assert_eq!(score(&polar, -123.0, 90.0), Some(0.0));
        assert_eq!(score(&polar, -123.0, 85.0), None);
    }

    #[test]
    fn distances_are_geodesic_and_cross_the_antimeridian() {
        let near = SpatialArea::Near { lon: F64(179.0), lat: F64(0.0), radius_m: F64(250_000.0) }.prepare().unwrap();
        let knn = SpatialArea::Knn { lon: F64(179.0), lat: F64(0.0) }.prepare().unwrap();
        // Two degrees of the WGS84 equator.
        let nearby = score(&near, -179.0, 0.0).unwrap();
        assert!((nearby - 222_638.98).abs() < 0.01, "{nearby}");
        assert!(score(&near, 170.0, 0.0).is_none());
        assert!(score(&knn, 170.0, 0.0).unwrap() > nearby);
        assert!(knn.score([-179.0, 3.0], Some(nearby), &mut GeometryWork::default()).unwrap().is_none());
        // Half a meridian, the farthest two points can be.
        let pole = SpatialArea::Knn { lon: F64(0.0), lat: F64(90.0) }.prepare().unwrap();
        assert!((score(&pole, 0.0, -90.0).unwrap() - MAX_POINT_DISTANCE_METRES).abs() < 1e-3);
    }

    #[test]
    fn a_distance_read_starts_at_its_first_ring_or_its_continuation() {
        let near = SpatialArea::Near { lon: F64(0.0), lat: F64(0.0), radius_m: F64(500.0) }.prepare().unwrap();
        let knn = SpatialArea::Knn { lon: F64(0.0), lat: F64(0.0) }.prepare().unwrap();
        assert_eq!(near.first_reach(None), Some(500.0));
        assert_eq!(knn.first_reach(None), Some(FIRST_REACH_M));
        assert_eq!(knn.first_reach(Some(50_000.0)), Some(50_000.0));
        assert!(region(&[SHELL], None).prepare().unwrap().first_reach(None).is_none());
    }
}
