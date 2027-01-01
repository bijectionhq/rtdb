use serde::{Deserialize, Serialize};
use rtdb_geometry::{
    Coords, Geometry, GeometryDeclaration, GeometryRefusal, GeometrySpace, GeometryWork, Kind as GeometryKind, Size, cells,
    predicates::{
        BoxRegion, Classification, CoverPredicate, MAX_POINT_DISTANCE_METRES, MIN_CURVATURE_RADIUS_METRES,
        TopologyPredicate, box_relation::{box_covers, box_intersects}, classify_box, point_distance,
        prepared::{Preparation, PreparedGeometry},
    },
    spatial_read::geometry_error,
    wkb::decode_with_work,
};
use rtdb_index::section::SignedEntry;
use rtdb_storage_encoding::index_key::split_ordered_component;
use rtdb_value::error::{Anomaly, IncorrectKind, Kind, LimitKind, Result as ReadResult};

use rtdb_index::{
    derive::sliced_entry_key,
    spatial::{
        admitted_shape, canonical_meeting, clip, intersect, point_leaves, shape_cover, LeafRange, PointRegion, Posted,
    },
};
use rtdb_schema::model::{F64, Row, Value};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cover_range;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod plan;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod spatial_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod spatial_w45_step;
pub use spatial_w45_step::SpatialRelation;
use spatial_step::{AreaKind, DistanceScoreDecision, RefusalMapping};

pub const MAX_WKB_BYTES: usize = spatial_step::MAX_WKB_BYTES;
/// The first ring a distance read seeks, in metres, unless its continuation already lies farther out.
const FIRST_REACH_M: f64 = 1_000.0;
/// Each further ring's radius over the previous one.
pub const RING_GROWTH: f64 = 4.0;
/// The admitted candidates a read inspects before a region
/// page ends at its continuation and a distance read is refused.
pub const MAX_SPATIAL_CANDIDATES: usize = 1 << 16;

impl SpatialRelation {
    /// Check whether this relation permits a distance. Area and join admission check its magnitude.
    pub fn check_distance(self, distance_m: Option<F64>) -> Result<(), &'static str> {
        if !self.accepts_distance(distance_m.is_some()) {
            return Err("Only Intersects accepts a spatial distance");
        }
        Ok(())
    }
}

/// Region hits score zero and keep leaf order.
/// Distance hits rank by geodesic distance in metres.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum SpatialArea {
    /// Meets a closed longitude and latitude box, crossing the antimeridian where west > east.
    Within { west: F64, south: F64, east: F64, north: F64 },
    /// Every position of the stored geometry lies in the closed box.
    CoveredByBox { west: F64, south: F64, east: F64, north: F64 },
    Near { lon: F64, lat: F64, radius_m: F64 },
    /// Rank from the nearest part of a WGS84 XY geometry, unbounded when the radius is absent.
    NearGeometry { wkb: Vec<u8>, radius_m: Option<F64> },
    /// Test the stored geometry against a WGS84 XY region with great elliptic edges.
    /// Empty geometries never match, even for equality.
    Intersects {
        wkb: Vec<u8>,
        #[serde(default)]
        relation: SpatialRelation,
        distance_m: Option<F64>,
    },
    Knn { lon: F64, lat: F64 },
}

/// What a hit ranks by before its identity: its score, then the leaf cell of a spatial region's hit.
/// Every hit of a region scores zero, so its cells keep the order of the index the region is read from.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Rank {
    pub score: F64,
    pub cell: u64,
}

impl From<F64> for Rank {
    fn from(score: F64) -> Self { Self { score, cell: 0 } }
}

/// Passive row-local spatial evaluator sharing RTDB's exact WGS84 geodesic
/// distance, closed box / great-elliptic region geometry, and canonical leaf-cell
/// ordering with [`SpatialProbe::row_score`].
pub struct SpatialRowScorer {
    pub column: String,
    pub area: Area,
    full_leaves: std::sync::OnceLock<Vec<LeafRange>>,
}

impl std::fmt::Debug for SpatialRowScorer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SpatialRowScorer")
            .field("column", &self.column)
            .field("is_region", &self.area.is_region())
            .finish()
    }
}

impl SpatialRowScorer {
    /// Prepare a reusable passive scorer for one [`SpatialArea`] and geometry column.
    pub fn new(area: &SpatialArea, column: impl Into<String>) -> Result<Self, String> {
        let area = area.prepare()?;
        Ok(Self { column: column.into(), area, full_leaves: std::sync::OnceLock::new() })
    }

    /// True for region queries (hits score `0.0` and order by canonical leaf cell).
    pub fn is_region(&self) -> bool { self.area.is_region() }

    /// The stored physical geometry column name this scorer reads.
    pub fn column(&self) -> &str { &self.column }

    /// Score one stored geometry column value (`Value::Point` or `Value::Geometry`)
    /// using RTDB's exact spatial rank order.
    pub fn score_value(&self, value: &Value) -> ReadResult<Option<Rank>> {
        let leaves = if self.area.is_region() && matches!(value, Value::Geometry(_)) {
            self.full_leaves.get_or_init(|| self.area.leaves(None)).as_slice()
        } else { &[] };
        score_geometry_value(&self.area, leaves, value, None)
    }

    /// Membership needs neither the query cover nor a canonical posting for a stored shape.
    pub fn matches_value(&self, value: &Value) -> ReadResult<bool> {
        let mut work = GeometryWork::default();
        let score = match value {
            Value::Point { lon, lat } => self.area.score([lon.0, lat.0], None, &mut work),
            Value::Geometry(wkb) => self.area.shape_score(stored_geometry(wkb)?, &mut work),
            _ => return Ok(false),
        };
        score.map(|score| score.is_some()).map_err(geometry_limit)
    }

    /// Score one RTDB [`Row`] by reading `self.column` and delegating to [`Self::score_value`].
    pub fn score_row(&self, row: &Row) -> ReadResult<Option<Rank>> {
        let Some(value) = row.columns.get(&self.column) else { return Ok(None) };
        self.score_value(value).map_err(|refusal| of_row(refusal, row))
    }
}

pub fn shape_cell_in(geometry: &Geometry, full: &[LeafRange]) -> Option<u64> {
    if geometry.is_empty() { return None; }
    if let Coords::Point(position) = geometry.coords { return point_leaf(position); }
    cover_cell_in(&shape_cover(geometry), full)
}

/// The first of a read's leaves where the cells of a cover meet them.
pub fn cover_cell_in(cover: &[cells::CellId], full: &[LeafRange]) -> Option<u64> {
    let cover: Vec<LeafRange> = cover.iter().map(|cell| cover_range::cover_leaf_range(cell.range())).collect();
    LeafRange::first_meeting(&cover, full)
}

/// The refusal of a row's geometry names the row, so that whoever may see it can replace or erase it. A read scores only
/// rows that its access admits.
pub fn of_row(refusal: Anomaly, row: &Row) -> Anomaly {
    if !refusal.code.is(&rtdb_schema::errors::STORED_GEOMETRY) { return refusal; }
    let hex = |bytes: &[u8]| format!("{:x}", bytes::Bytes::copy_from_slice(bytes));
    refusal.with_context("row-id", hex(&row.key.suffix).into()).with_context("row-place", hex(&row.key.prefix).into())
}

pub(super) fn stored_geometry(wkb: &[u8]) -> ReadResult<Geometry> {
    admitted_shape(wkb).map_err(|refusal| Anomaly::from_code(rtdb_schema::errors::STORED_GEOMETRY,
        format!("A geometry that a row holds cannot be read, and the query is not at fault: {refusal}")))
}

fn scoring_cell(area: &Area, geometry: &Geometry, full: &[LeafRange]) -> Option<u64> {
    if area.is_region() { shape_cell_in(geometry, full) } else { Some(0) }
}

pub fn score_geometry_value(area: &Area, full: &[LeafRange], value: &Value, lookahead: Option<f64>) -> ReadResult<Option<Rank>> {
    let geometry = match value {
        Value::Point { lon, lat } => ground_point([lon.0, lat.0]),
        Value::Geometry(wkb) => stored_geometry(wkb)?,
        _ => return Ok(None),
    };
    score_geometry(area, full, geometry, lookahead)
}

fn score_geometry(area: &Area, full: &[LeafRange], geometry: Geometry, lookahead: Option<f64>) -> ReadResult<Option<Rank>> {
    if let Coords::Point(position) = geometry.coords {
        let score = area.score(position, lookahead, &mut GeometryWork::default()).map_err(geometry_limit)?;
        return Ok(score.map(|score| area.rank(score, || cells::leaf_of(position).raw())));
    }
    let Some(cell) = scoring_cell(area, &geometry, full) else { return Ok(None) };
    let score = area.shape_score(geometry, &mut GeometryWork::default()).map_err(geometry_limit)?;
    Ok(score.map(|score| Rank { score, cell }))
}

/// Ancestor seeks also return unrelated smaller cells and points at
/// the same physical key. Only the canonical posting may fetch the row.
pub fn posting_meeting(payload: &[u8], leaf: u64, leaves: &[LeafRange], prior: &[LeafRange]) -> ReadResult<Option<u64>> {
    let corrupt = || Anomaly::from_code(rtdb_index::errors::CORRUPT_SECTION, "A spatial section has an invalid entry");
    let (body, _) = payload.split_last_chunk::<8>().ok_or_else(corrupt)?;
    let posted = Posted::decode(body).ok_or_else(corrupt)?;
    let point = [LeafRange { first: leaf, last: leaf }];
    let cover = match &posted {
        Posted::Point(_) => point.as_slice(),
        Posted::Shape(cover) => cover.as_slice(),
    };
    let own = cover.iter().find(|cell| cell.first == leaf).ok_or_else(corrupt)?;
    Ok(canonical_meeting(*own, cover, leaves, prior))
}

/// An entry's place, leaf cell and row id.
pub fn split(entry: &SignedEntry) -> ReadResult<(Vec<u8>, u64, Vec<u8>)> {
    let corrupt = || Anomaly::from_code(rtdb_index::errors::CORRUPT_SECTION, "A spatial section has an invalid entry");
    let (place, rest) = sliced_entry_key(&entry.key).and_then(split_ordered_component).ok_or_else(corrupt)?;
    let (leaf, rest) = rest.split_first_chunk::<8>().ok_or_else(corrupt)?;
    let (id, rest) = split_ordered_component(rest).ok_or_else(corrupt)?;
    if !spatial_step::split_entry_id_valid(id.is_empty(), rest.is_empty()) { return Err(corrupt()); }
    Ok((place, u64::from_be_bytes(*leaf), id))
}

/// A read whose exact predicates exceed the geometry work bound is refused as a limit, as one over its candidate bound is.
pub(super) fn geometry_limit(refusal: GeometryRefusal) -> Anomaly {
    match spatial_step::map_geometry_refusal(refusal.bound.is_some()) {
        RefusalMapping::RowCountLimit => Anomaly::from_code(
            Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::RowCount)).code(),
            format!("The spatial read exceeds its geometry work limit: {refusal}"),
        ),
        RefusalMapping::GeometryError => geometry_error(refusal),
    }
}

fn prepare_within(west: F64, south: F64, east: F64, north: F64, relation: BoxRelation) -> Result<Area, String> {
    BoxRegion { west: west.0, south: south.0, east: east.0, north: north.0 }
        .admitted().map(|area| Area::Box(area, relation))
        .ok_or_else(|| "Invalid spatial coordinates, distance, or WKB size".into())
}

impl SpatialArea {
    pub(crate) fn check_predicate(&self) -> Result<(), String> { self.prepare().map(drop) }

    /// A refusal establishes neither truth under negation.
    pub(crate) fn matches_value(&self, value: &Value) -> Option<bool> {
        SpatialRowScorer::new(self, "").ok()?.matches_value(value).ok()
    }

    pub(super) fn prepare(&self) -> Result<Area, String> {
        use plan::Operand;
        match plan::operand(self) {
            Operand::Bounds(w, s, e, n, relation) => prepare_within(w, s, e, n, relation),
            Operand::Point(lon, lat, radius) => prepare_centre(lon, lat, radius),
            Operand::Geometry(wkb, radius) => prepare_near_geometry(wkb, radius, &mut GeometryWork::default()),
            Operand::Region(wkb, relation, distance) => prepare_region(wkb, relation, distance),
        }
    }
}

fn prepare_centre(lon: F64, lat: F64, radius_m: Option<F64>) -> Result<Area, String> {
    if !spatial_w45_step::admits_centre(point(lon.0, lat.0), radius_m.map(distance)) {
        return Err("Invalid spatial coordinates, distance, or WKB size".into());
    }
    Area::distance([lon.0, lat.0], radius_m.map_or(f64::INFINITY, |radius| radius.0))
}

fn check_operand(wkb: &[u8], radius: Option<F64>) -> Result<(), String> {
    if spatial_step::prepare_intersects_valid(wkb.len(), radius.is_some(), radius.is_none_or(distance)) {
        Ok(())
    } else {
        Err("Invalid spatial coordinates, distance, or WKB size".into())
    }
}

fn prepare_region(wkb: &[u8], relation: SpatialRelation, distance_m: Option<F64>) -> Result<Area, String> {
    relation.check_distance(distance_m)?;
    check_operand(wkb, distance_m)?;
    let Some(region) = prepare_operand(wkb, &mut GeometryWork::default()).map_err(|refusal| refusal.to_string())? else {
        return Ok(Area::Empty);
    };
    let predicate = match distance_m {
        Some(distance) => RegionPredicate::Distance(distance.0),
        None => RegionPredicate::Topology(relation),
    };
    Ok(Area::Region { region, predicate })
}

fn prepare_near_geometry(wkb: &[u8], radius_m: Option<F64>, work: &mut GeometryWork) -> Result<Area, String> {
    check_operand(wkb, radius_m)?;
    let radius_m = radius_m.map_or(f64::INFINITY, |radius| radius.0);
    let origin = prepare_operand(wkb, work).map_err(|refusal| refusal.to_string())?;
    let centre = origin.as_ref().and_then(|shape| match shape.coords {
        Coords::Point(position) => Some(position),
        _ => None,
    });
    Ok(Area::Distance { centre, origin, radius_m })
}

/// Keep the typed refusal until the caller knows whether this is a request or a stored operand.
pub(super) fn prepare_operand(wkb: &[u8], work: &mut GeometryWork) -> Result<Option<PreparedGeometry>, GeometryRefusal> {
    let declaration = GeometryDeclaration { space: GeometrySpace::wgs84_xy(), size: Size::Large };
    let geometry = decode_with_work(wkb, &declaration.space, &declaration.limits(), work)?;
    if geometry.is_empty() { return Ok(None); }
    PreparedGeometry::new(geometry, Preparation::Topology, work).map(Some)
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub enum BoxRelation {
    Intersects,
    CoveredBy,
}

pub enum RegionPredicate {
    Topology(SpatialRelation),
    Distance(f64),
}

/// A prepared [`SpatialArea`]. One geometry kernel decides its cover and its exact predicate.
pub enum Area {
    /// An empty geometry, which no position meets or approaches.
    Empty,
    Box(BoxRegion, BoxRelation),
    Distance { centre: Option<[f64; 2]>, origin: Option<PreparedGeometry>, radius_m: f64 },
    Region { region: PreparedGeometry, predicate: RegionPredicate },
}

fn checked_distance(metres: f64) -> Result<f64, GeometryRefusal> {
    if crate::distance::valid_distance(metres.to_bits()) { Ok(metres) }
    else { Err(rtdb_geometry::invalid("Invalid spatial distance")) }
}

fn judge_measured_distance(metres: f64, radius_m: f64) -> Result<Option<F64>, GeometryRefusal> {
    match spatial_step::distance_score_decision(metres.is_finite(), metres >= 0.0, metres <= radius_m) {
        DistanceScoreDecision::Invalid => Err(rtdb_geometry::invalid("Invalid spatial distance")),
        DistanceScoreDecision::Accept => Ok(Some(F64(metres))),
        DistanceScoreDecision::Reject => Ok(None),
    }
}

fn beyond_latitude_band(lat: f64, [south, north]: [f64; 2], radius_m: f64, lookahead: Option<f64>) -> bool {
    let cutoff = lookahead.map_or(radius_m, |score| score.min(radius_m));
    // Every path to the band must cross these parallels, even at a pole or across the seam.
    let delta = (lat - lat.clamp(south, north)).abs().to_radians();
    MIN_CURVATURE_RADIUS_METRES * delta * (1.0 - 1e-12) > cutoff + 1e-3
}

fn score_point_distance(
    centre: [f64; 2], radius_m: f64, position: [f64; 2], lookahead: Option<f64>,
) -> Result<Option<F64>, GeometryRefusal> {
    if beyond_latitude_band(position[1], [centre[1]; 2], radius_m, lookahead) { return Ok(None); }
    judge_measured_distance(point_distance(centre, position), radius_m)
}

fn score_origin_distance(
    origin: &PreparedGeometry, radius_m: f64, position: [f64; 2], lookahead: Option<f64>, work: &mut GeometryWork,
) -> Result<Option<F64>, GeometryRefusal> {
    if origin.latitude_band().is_some_and(|band| beyond_latitude_band(position[1], band, radius_m, lookahead)) {
        return Ok(None);
    }
    let measured = work.scoped(|work| {
        let position = PreparedGeometry::new(ground_point(position), Preparation::Metric, work)?;
        origin.distance(&position, work)
    })?;
    judge_measured_distance(measured, radius_m)
}

fn region_holds_point(
    region: &PreparedGeometry, predicate: &RegionPredicate, position: [f64; 2], work: &mut GeometryWork,
) -> Result<bool, GeometryRefusal> {
    match predicate {
        RegionPredicate::Topology(relation) => match relation.point_predicate() {
            None => region.holds(position, work),
            Some(operation) => work.scoped(|work| {
                let stored = PreparedGeometry::new(ground_point(position), Preparation::Topology, work)?;
                stored.topology(region, operation, work)
            }),
        },
        RegionPredicate::Distance(distance_m) => {
            let measured = work.scoped(|work| {
                let position = PreparedGeometry::new(ground_point(position), Preparation::Metric, work)?;
                checked_distance(region.distance(&position, work)?)
            })?;
            Ok(measured <= *distance_m)
        }
    }
}

impl Area {
    fn kind(&self) -> AreaKind {
        match self {
            Self::Empty => AreaKind::Empty,
            Self::Box(..) => AreaKind::Box,
            Self::Distance { .. } => AreaKind::Distance,
            Self::Region { .. } => AreaKind::Region,
        }
    }

    fn distance(centre: [f64; 2], radius_m: f64) -> Result<Self, String> {
        let origin = PreparedGeometry::new(ground_point(centre), Preparation::Topology, &mut GeometryWork::default())
            .map_err(|refusal| refusal.to_string())?;
        Ok(Self::Distance { centre: Some(centre), origin: Some(origin), radius_m })
    }

    /// Whether every hit scores zero and ranks by its leaf cell.
    pub fn is_region(&self) -> bool { spatial_step::area_is_region(self.kind()) }

    fn rank(&self, score: F64, leaf: impl FnOnce() -> u64) -> Rank {
        let raw = if self.is_region() { leaf() } else { 0 };
        Rank { score, cell: spatial_step::rank_cell_for_area(self.kind(), raw) }
    }

    /// A distance area's first ring: the smaller of its radius and the first reach, or the continuation's distance.
    pub fn first_reach(&self, after: Option<f64>) -> Option<f64> {
        let Self::Distance { origin: Some(_), radius_m, .. } = self else { return None };
        Some(radius_m.min(FIRST_REACH_M.max(after.unwrap_or(0.0))))
    }

    /// The leaves under which every stored value that this area can score posts, within `reach` metres for a distance area.
    pub fn leaves(&self, reach: Option<f64>) -> Vec<LeafRange> {
        match self {
            Self::Empty | Self::Distance { origin: None, .. } => Vec::new(),
            Self::Box(area, _) => point_leaves(PointRegion::Box(*area)),
            Self::Distance { origin: Some(origin), radius_m, .. } =>
                nearby_leaves(origin, Some(plan::cover_distance(reach, *radius_m))),
            Self::Region { region, predicate } => nearby_leaves(region, predicate.distance()),
        }
    }

    pub fn score(
        &self, [lon, lat]: [f64; 2], lookahead: Option<f64>, work: &mut GeometryWork,
    ) -> Result<Option<F64>, GeometryRefusal> {
        if !point(lon, lat) { return Ok(None); }
        // Negative zero names the same position as zero.
        let position = [lon + 0.0, lat + 0.0];
        self.position_score(position, lookahead, work)
    }

    fn position_score(&self, position: [f64; 2], lookahead: Option<f64>, work: &mut GeometryWork) -> Result<Option<F64>, GeometryRefusal> {
        match self {
            Self::Empty | Self::Distance { origin: None, .. } => Ok(None),
            Self::Box(area, _) => {
                let class = work.scoped(|work| classify_box(position, Some(0.0), *area, work))?;
                Ok(plan::region_score(class == Classification::Inside, F64(0.0)))
            }
            Self::Distance { centre, origin: Some(origin), radius_m } =>
                origin_score(*centre, origin, *radius_m, position, lookahead, work),
            Self::Region { region, predicate } =>
                Ok(plan::region_score(region_holds_point(region, predicate, position, work)?, F64(0.0))),
        }
    }

    /// A matching region scores zero. A distance read scores the nearest part of the stored geometry.
    /// A point scores as a stored point does. An empty geometry meets nothing.
    pub(super) fn shape_score(&self, geometry: Geometry, work: &mut GeometryWork) -> Result<Option<F64>, GeometryRefusal> {
        if geometry.is_empty() { return Ok(None); }
        if let Coords::Point(position) = geometry.coords { return self.score(position, None, work); }
        work.scoped(|work| {
            let shape = PreparedGeometry::new(geometry, Preparation::Topology, work)?;
            self.prepared_shape_score(&shape, work)
        })
    }

    fn prepared_shape_score(&self, shape: &PreparedGeometry, work: &mut GeometryWork) -> Result<Option<F64>, GeometryRefusal> {
        match self {
            Self::Empty | Self::Distance { origin: None, .. } => Ok(None),
            Self::Box(area, relation) => box_score(shape, *area, relation, work),
            Self::Distance { origin: Some(origin), radius_m, .. } => judge_measured_distance(origin.distance(shape, work)?, *radius_m),
            Self::Region { region, predicate } => predicate.shape_score(region, shape, work),
        }
    }
}

fn nearby_leaves(geometry: &PreparedGeometry, distance: Option<f64>) -> Vec<LeafRange> {
    let cover = match distance {
        Some(metres) => CoverPredicate::Within { distance_m: metres.min(MAX_POINT_DISTANCE_METRES) },
        None => CoverPredicate::Touches,
    };
    point_leaves(PointRegion::Near { geometry, reach_m: cover.reach(0.0) })
}

fn origin_score(
    centre: Option<[f64; 2]>, origin: &PreparedGeometry, radius: f64, position: [f64; 2],
    lookahead: Option<f64>, work: &mut GeometryWork,
) -> Result<Option<F64>, GeometryRefusal> {
    match centre {
        Some(point) => score_point_distance(point, radius, position, lookahead),
        None => score_origin_distance(origin, radius, position, lookahead, work),
    }
}

fn box_score(
    shape: &PreparedGeometry, area: BoxRegion, relation: &BoxRelation, work: &mut GeometryWork,
) -> Result<Option<F64>, GeometryRefusal> {
    let held = match relation {
        BoxRelation::Intersects => box_intersects(shape, area, work)?,
        BoxRelation::CoveredBy => box_covers(shape, area, work)?,
    };
    Ok(plan::region_score(held, F64(0.0)))
}

impl RegionPredicate {
    fn distance(&self) -> Option<f64> {
        match self {
            Self::Topology(_) => None,
            Self::Distance(metres) => Some(*metres),
        }
    }

    fn shape_score(
        &self, region: &PreparedGeometry, shape: &PreparedGeometry, work: &mut GeometryWork,
    ) -> Result<Option<F64>, GeometryRefusal> {
        let held = match self {
            Self::Topology(relation) => shape.topology(region, relation.predicate(), work)?,
            Self::Distance(metres) => judge_measured_distance(region.distance(shape, work)?, *metres)?.is_some(),
        };
        Ok(plan::region_score(held, F64(0.0)))
    }
}

/// The leaf of a stored point, or none outside WGS84's range.
pub fn point_leaf(position: [f64; 2]) -> Option<u64> {
    point(position[0], position[1]).then(|| cells::leaf_of(position).raw())
}

pub(super) fn point(lon: f64, lat: f64) -> bool {
    (-180.0..=180.0).contains(&lon) && (-90.0..=90.0).contains(&lat)
}

fn distance(metres: F64) -> bool { crate::distance::valid_distance(metres.0.to_bits()) }

pub(super) fn ground_point(position: [f64; 2]) -> Geometry {
    Geometry::new(GeometryKind::Point, Coords::Point(position), GeometrySpace::wgs84_xy())
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_schema::model::ColumnType;

    #[test]
    fn point_queries_check_the_centre_and_any_explicit_radius() {
        assert!(prepare_centre(F64(180.0), F64(-90.0), None).is_ok());
        assert!(prepare_centre(F64(0.0), F64(91.0), None).is_err());
        assert!(prepare_centre(F64(0.0), F64(0.0), Some(F64(-1.0))).is_err());
        assert!(prepare_centre(F64(0.0), F64(0.0), Some(F64(0.0))).is_ok());
        assert!(matches!(SpatialRelation::CoveredBy.predicate(), TopologyPredicate::CoveredBy));
        assert!(matches!(SpatialRelation::Covers.predicate(), TopologyPredicate::Covers));
    }

    #[test]
    fn the_knn_radius_sentinel_is_never_a_measured_distance() {
        for value in [0.0, -0.0, f64::from_bits(1), f64::MAX] {
            assert!(distance(F64(value)));
            assert_eq!(checked_distance(value).unwrap().to_bits(), value.to_bits());
        }
        for value in [f64::NAN, -f64::NAN, f64::INFINITY, f64::NEG_INFINITY, -f64::from_bits(1)] {
            assert!(!distance(F64(value)));
            assert!(checked_distance(value).is_err());
        }
    }

    #[test]
    fn settled_distance_cover_matches_clipping_every_ring_including_tied_edges() {
        let range = |first, last| LeafRange { first, last };
        let sought = [range(1, 7), range(11, 15), range(19, 31)];
        let near = [range(7, 19), range(23, 25), range(31, 41)];
        let oracle: Vec<_> = sought.iter().flat_map(|ring| clip(near.to_vec(), Some(*ring))).collect();
        assert_eq!(intersect(&sought, &near), oracle);
        assert_eq!(intersect(&near, &sought), oracle);
        assert_eq!(intersect(&sought, &sought), sought);
        assert!(intersect(&[], &near).is_empty());
    }

    fn score(area: &Area, lon: f64, lat: f64) -> Option<f64> {
        area.score([lon, lat], None, &mut GeometryWork::default()).unwrap().map(|score| score.0)
    }

    fn region(rings: &[&[[f64; 2]]], distance_m: Option<f64>) -> SpatialArea {
        let polygon = rings.iter().map(|ring| ring.to_vec()).collect();
        let geometry = Geometry::new(GeometryKind::Polygon, Coords::Lines(polygon), GeometrySpace::wgs84_xy());
        SpatialArea::Intersects { wkb: geometry.wkb(), relation: SpatialRelation::Intersects, distance_m: distance_m.map(F64) }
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
        assert!(SpatialArea::Intersects { wkb, relation: SpatialRelation::Intersects, distance_m: None }.prepare().is_err());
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
        let empty = SpatialArea::Intersects { wkb: empty, relation: SpatialRelation::Intersects, distance_m: Some(F64(1.0e7)) }.prepare().unwrap();
        assert_eq!(score(&empty, 0.0, 0.0), None);
        assert!(empty.leaves(None).is_empty());
    }

    #[test]
    fn only_an_omitted_radius_allows_an_unbounded_point_query() {
        let near = |lon, radius| SpatialArea::Near { lon: F64(lon), lat: F64(0.0), radius_m: F64(radius) }.prepare();
        let knn = |lon| SpatialArea::Knn { lon: F64(lon), lat: F64(0.0) }.prepare();
        assert!(near(180.0, 0.0).is_ok());
        assert!(near(180.0, f64::INFINITY).is_err());
        assert!(near(180.0, -1.0).is_err());
        assert!(knn(180.0).is_ok());
        for lon in [181.0, f64::NAN] {
            assert!(near(lon, 1.0).is_err());
            assert!(knn(lon).is_err());
        }
    }

    #[test]
    fn indexed_boxes_refuse_unordered_or_nonfinite_bounds() {
        for (west, south, east, north) in [
            (0., 2., 1., 1.), (f64::NAN, 0., 1., 1.), (0., -91., 1., 1.), (0., 0., 181., 1.),
        ] {
            assert!(SpatialArea::Within { west: F64(west), south: F64(south), east: F64(east), north: F64(north) }.prepare().is_err());
        }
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
    fn bounded_points_preserve_the_closed_scan_prefix_and_skip_remote_latitudes() {
        let area = SpatialArea::Knn { lon: F64(179.0), lat: F64(0.0) }.prepare().unwrap();
        let limit = score(&area, -179.0, 0.0).unwrap();
        let rank = |lon, lat, bound| {
            let value = Value::Point { lon: F64(lon), lat: F64(lat) };
            score_geometry_value(&area, &[], &value, bound).unwrap()
        };
        for (lon, lat) in [(179.0, 0.0), (-179.0, 0.0), (0.0, 0.0), (179.0, 90.0), (179.0, 91.0)] {
            let within = |rank: &Rank| rank.score.0 <= limit;
            assert_eq!(rank(lon, lat, Some(limit)).filter(within), rank(lon, lat, None).filter(within));
        }
        assert!(rank(179.0, 90.0, None).is_some());
        assert!(rank(179.0, 90.0, Some(limit)).is_none());
        assert_eq!(rank(-179.0, 0.0, Some(limit)).unwrap().score, F64(limit));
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

    fn shape(area: &Area, kind: GeometryKind, coords: Coords) -> Option<f64> {
        let geometry = Geometry::new(kind, coords, GeometrySpace::wgs84_xy());
        area.shape_score(geometry, &mut GeometryWork::default()).unwrap().map(|score| score.0)
    }

    #[test]
    fn a_stored_shape_meets_a_region_through_its_edges_and_not_inside_its_holes() {
        let area = region(&[SHELL, HOLE], None).prepare().unwrap();
        let line = |points: &[[f64; 2]]| Coords::Points(points.to_vec());
        // A line crossing the shell meets it; one wholly inside the hole does not.
        assert_eq!(shape(&area, GeometryKind::LineString, line(&[[-1.0, 12.0], [0.5, 12.0]])), Some(0.0));
        assert_eq!(shape(&area, GeometryKind::LineString, line(&[[1.5, 12.0], [2.5, 12.0]])), None);
        // A polygon that holds the whole region meets it, though none of its vertices lies in it.
        let around = vec![vec![[-10.0, 0.0], [10.0, 0.0], [10.0, 20.0], [-10.0, 20.0], [-10.0, 0.0]]];
        assert_eq!(shape(&area, GeometryKind::Polygon, Coords::Lines(around)), Some(0.0));
        assert_eq!(shape(&area, GeometryKind::LineString, Coords::Empty), None);
        let near = region(&[SHELL], Some(60_000.0)).prepare().unwrap();
        assert_eq!(shape(&near, GeometryKind::LineString, line(&[[4.5, 0.0], [4.5, 20.0]])), Some(0.0));
        assert_eq!(shape(&near, GeometryKind::LineString, line(&[[5.0, 0.0], [5.0, 20.0]])), None);
    }

    #[test]
    fn a_distance_read_scores_a_shape_by_its_nearest_part_across_the_antimeridian() {
        let near = SpatialArea::Near { lon: F64(179.5), lat: F64(0.0), radius_m: F64(500_000.0) }.prepare().unwrap();
        let seam = Coords::Points(vec![[-179.0, -1.0], [-179.0, 1.0]]);
        let distance = shape(&near, GeometryKind::LineString, seam).unwrap();
        // One and a half degrees of the WGS84 equator.
        assert!((distance - 166_979.24).abs() < 1.0, "{distance}");
        let around = vec![vec![[179.0, -1.0], [-179.0, -1.0], [-179.0, 1.0], [179.0, 1.0], [179.0, -1.0]]];
        assert_eq!(shape(&near, GeometryKind::Polygon, Coords::Lines(around)), Some(0.0));
    }

    #[test]
    fn only_the_first_intersecting_posting_of_the_first_ring_fetches_a_shape() {
        let span = |first, last| LeafRange { first, last };
        let ring = [span(7, 9), span(21, 25)];
        let cover = [span(1, 7), span(17, 23)];
        assert_eq!(canonical_meeting(cover[0], &cover, &ring, &[]), Some(7));
        assert_eq!(canonical_meeting(cover[1], &cover, &ring, &[]), None);
        assert_eq!(canonical_meeting(cover[1], &cover, &ring[1..], &ring[..1]), None);
        // Same ancestor key as the first posting, but neither intersects.
        for cell in [span(1, 1), span(1, 3)] {
            assert_eq!(canonical_meeting(cell, &[cell], &ring, &[]), None);
        }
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

    #[test]
    fn spatial_row_scorer_matches_distance_and_region_leaf_order_and_is_send_sync() {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<SpatialRowScorer>();

        let near = SpatialRowScorer::new(
            &SpatialArea::Near { lon: F64(179.0), lat: F64(0.0), radius_m: F64(250_000.0) },
            "f_location",
        ).unwrap();
        assert!(!near.is_region());
        assert_eq!(near.column(), "f_location");
        let inside = near.score_value(&Value::Point { lon: F64(-179.0), lat: F64(0.0) }).unwrap().unwrap();
        assert!((inside.score.0 - 222_638.98).abs() < 0.01);
        assert_eq!(inside.cell, 0);
        assert_eq!(near.score_value(&Value::Point { lon: F64(170.0), lat: F64(0.0) }).unwrap(), None);
        assert_eq!(near.score_value(&Value::Null).unwrap(), None);

        let within = SpatialRowScorer::new(
            &SpatialArea::Within { west: F64(0.0), south: F64(0.0), east: F64(10.0), north: F64(10.0) },
            "f_location",
        ).unwrap();
        assert!(within.is_region());
        let hit = within.score_value(&Value::Point { lon: F64(5.0), lat: F64(5.0) }).unwrap().unwrap();
        assert_eq!(hit.score, F64(0.0));
        assert_eq!(hit.cell, cells::leaf_of([5.0, 5.0]).raw());
        assert_eq!(within.score_value(&Value::Point { lon: F64(20.0), lat: F64(5.0) }).unwrap(), None);

        let poly = region(&[SHELL, HOLE], None);
        let region_scorer = SpatialRowScorer::new(&poly, "f_shape").unwrap();
        let line_in = Geometry::new(
            GeometryKind::LineString,
            Coords::Points(vec![[-1.0, 12.0], [0.5, 12.0]]),
            GeometrySpace::wgs84_xy(),
        ).wkb();
        let line_hole = Geometry::new(
            GeometryKind::LineString,
            Coords::Points(vec![[1.5, 12.0], [2.5, 12.0]]),
            GeometrySpace::wgs84_xy(),
        ).wkb();
        let shape_hit = region_scorer.score_value(&Value::Geometry(line_in)).unwrap().unwrap();
        assert_eq!(shape_hit.score, F64(0.0));
        assert!(shape_hit.cell > 0);
        assert_eq!(region_scorer.score_value(&Value::Geometry(line_hole)).unwrap(), None);
    }

    #[test]
    fn a_held_geometry_that_is_not_valid_is_refused_and_still_carried() {
        use rtdb_schema::model::ColumnRules;
        let held = Value::Geometry(vec![1, 2, 3]);
        assert!(ColumnType::Geometry.holds(&held) && !ColumnType::Geometry.admits(&held));
        let nested = ColumnType::List(Box::new(ColumnType::Geometry));
        assert!(nested.holds(&Value::List(vec![held.clone()])) && !nested.admits(&Value::List(vec![held.clone()])));
        assert!(!ColumnType::Geometry.holds(&Value::Bool(true)));
        for area in [region(&[SHELL], None), SpatialArea::Knn { lon: F64(0.0), lat: F64(0.0) }] {
            let refused = SpatialRowScorer::new(&area, "shape").unwrap().score_value(&held).unwrap_err();
            assert!(refused.code.is(&rtdb_schema::errors::STORED_GEOMETRY));
        }
        let row = Row {
            key: rtdb_schema::model::PrimaryKey { prefix: vec![7], suffix: vec![0x0a, 0xff] }, units: Default::default(), valid: rtdb_schema::model::ValidTime::ALWAYS, expires: None,
            columns: [("shape".into(), held)].into(),
        };
        let scorer = SpatialRowScorer::new(&region(&[SHELL], None), "shape").unwrap();
        let refused = scorer.score_row(&row).unwrap_err();
        assert_eq!(refused.context.get("row-id"), Some(&serde_json::json!("0aff")));
        assert_eq!(refused.context.get("row-place"), Some(&serde_json::json!("07")));
    }

    #[test]
    fn the_default_relation_accepts_a_radius_and_uses_point_containment() {
        let relation = SpatialRelation::default();
        assert!(matches!(relation.predicate(), TopologyPredicate::Intersects));
        assert!(relation.accepts_distance(true));
        assert!(relation.point_predicate().is_none());
    }

    #[test]
    fn a_region_without_a_relation_defaults_to_intersection() {
        let area: SpatialArea = serde_json::from_str(r#"{"Intersects":{"wkb":[],"distance_m":null}}"#).unwrap();
        assert_eq!(area, SpatialArea::Intersects { wkb: Vec::new(), relation: SpatialRelation::Intersects, distance_m: None });
    }

    #[test]
    fn geometry_knn_prunes_only_strict_latitude_losses_before_preparing_the_point() {
        let wkb = Geometry::new(
            GeometryKind::LineString, Coords::Points(vec![[179.0, 0.0], [-179.0, 0.0]]), GeometrySpace::wgs84_xy(),
        ).wkb();
        let near = |radius_m| SpatialArea::NearGeometry { wkb: wkb.clone(), radius_m }.prepare();
        let knn = near(None).unwrap();
        assert_eq!(knn.first_reach(None), Some(FIRST_REACH_M));
        let tie = score(&knn, 180.0, 1.0).unwrap();
        assert!(tie > 110_000.0 && tie < 111_000.0);
        let bounded = near(Some(F64(tie))).unwrap();
        for point in [[180.0, 1.0], [-180.0, 0.0], [179.0, -0.5], [-179.0, 2.0], [0.0, 90.0], [0.0, -90.0]] {
            let exact = knn.score(point, None, &mut GeometryWork::default()).unwrap().unwrap();
            let competitive = knn.score(point, Some(tie), &mut GeometryWork::default()).unwrap();
            let inside = (exact.0 <= tie).then_some(exact);
            assert_eq!(competitive.filter(|score| score.0 <= tie), inside);
            assert_eq!(bounded.score(point, None, &mut GeometryWork::default()).unwrap(), inside);
        }
        for (area, bound) in [(&knn, Some(tie)), (&bounded, None), (&bounded, Some(1.0e7))] {
            assert_eq!(area.score([179.0, 45.0], bound, &mut GeometryWork::with_limits(0, 0)).unwrap(), None);
        }
        assert!(knn.score([179.0, 45.0], None, &mut GeometryWork::with_limits(0, 0)).is_err());
        for radius in [-1.0, f64::INFINITY, f64::NAN] {
            assert!(near(Some(F64(radius))).is_err());
        }
    }

    #[test]
    fn geometry_knn_band_includes_arc_extrema_and_polar_interiors() {
        let knn = |ring| {
            let wkb = Geometry::new(GeometryKind::Polygon, Coords::Lines(vec![ring]), GeometrySpace::wgs84_xy()).wkb();
            SpatialArea::NearGeometry { wkb, radius_m: None }.prepare().unwrap()
        };
        let cap = vec![[-135.0, 70.0], [-45.0, 70.0], [45.0, 70.0], [135.0, 70.0], [-135.0, 70.0]];
        for (area, point) in [(knn(SHELL.to_vec()), [2.0, 14.0001]), (knn(cap), [-120.0, 90.0])] {
            assert_eq!(area.score(point, Some(0.0), &mut GeometryWork::default()).unwrap(), Some(F64(0.0)));
        }
        let empty = Geometry::new(GeometryKind::Polygon, Coords::Empty, GeometrySpace::wgs84_xy()).wkb();
        let empty = SpatialArea::NearGeometry { wkb: empty, radius_m: None }.prepare().unwrap();
        assert!(!empty.is_region());
        assert!(empty.leaves(None).is_empty());
        assert_eq!(score(&empty, 0.0, 0.0), None);
    }

    #[test]
    fn row_scorers_share_the_contact_cover_and_distinguish_interior_boundary_and_equality() {
        use SpatialRelation::*;
        let SpatialArea::Intersects { wkb, .. } = region(&[SHELL], None) else { unreachable!() };
        let cover = region(&[SHELL], None).prepare().unwrap().leaves(None);
        let inside = Value::Point { lon: F64(2.0), lat: F64(12.0) };
        let edge = Value::Point { lon: F64(0.0), lat: F64(12.0) };
        let line = |a, b| Value::Geometry(Geometry::new(
            GeometryKind::LineString, Coords::Points(vec![a, b]), GeometrySpace::wgs84_xy(),
        ).wkb());
        let boundary = line([0.0, 11.0], [0.0, 13.0]);
        let crossing = line([-1.0, 12.0], [1.0, 12.0]);
        let same = Value::Geometry(wkb.clone());
        let empty = Value::Geometry(Geometry::new(GeometryKind::Polygon, Coords::Empty, GeometrySpace::wgs84_xy()).wkb());
        for relation in [Intersects, Within, CoveredBy, Contains, Covers, Touches, Crosses, Overlaps, Equals] {
            let area = SpatialArea::Intersects { wkb: wkb.clone(), relation, distance_m: None };
            let scorer = SpatialRowScorer::new(&area, "shape").unwrap();
            assert!(scorer.is_region());
            assert_eq!(scorer.matches_value(&same).unwrap(), matches!(relation, Intersects | Within | CoveredBy | Contains | Covers | Equals));
            assert!(scorer.full_leaves.get().is_none());
            for (stored, expected) in [
                (&inside, matches!(relation, Intersects | Within | CoveredBy)),
                (&edge, matches!(relation, Intersects | CoveredBy | Touches)),
                (&boundary, matches!(relation, Intersects | CoveredBy | Touches)),
                (&crossing, matches!(relation, Intersects | Crosses)),
                (&same, matches!(relation, Intersects | Within | CoveredBy | Contains | Covers | Equals)),
                (&empty, false),
            ] {
                assert_eq!(scorer.matches_value(stored).unwrap(), expected);
                let rank = scorer.score_value(stored).unwrap();
                assert_eq!(rank.map(|hit| hit.score), expected.then_some(F64(0.0)), "{relation:?} {stored:?}");
            }
            assert_eq!(scorer.full_leaves.get(), Some(&cover));
            let point = SpatialArea::Intersects { wkb: ground_point([2.0, 12.0]).wkb(), relation, distance_m: None };
            let point = point.prepare().unwrap();
            assert_eq!(score(&point, 2.0, 12.0).is_some(), matches!(relation, Intersects | Within | CoveredBy | Contains | Covers | Equals));
            let buffered = SpatialArea::Intersects { wkb: wkb.clone(), relation, distance_m: Some(F64(0.0)) };
            assert_eq!(buffered.prepare().is_ok(), relation == Intersects);
        }
        let Value::Geometry(wkb) = &empty else { unreachable!() };
        let equal_empty = SpatialArea::Intersects { wkb: wkb.clone(), relation: Equals, distance_m: None };
        let scorer = SpatialRowScorer::new(&equal_empty, "shape").unwrap();
        assert!(scorer.full_leaves.get().is_none());
        assert_eq!(scorer.score_value(&empty).unwrap(), None);
        assert_eq!(scorer.score_value(&inside).unwrap(), None);
    }

    #[test]
    fn box_coverage_tests_the_whole_arc_and_keeps_boundary_points() {
        let area = SpatialArea::CoveredByBox { west: F64(0.0), south: F64(10.0), east: F64(4.0), north: F64(14.0) }.prepare().unwrap();
        assert_eq!(score(&area, 0.0, 12.0), Some(0.0));
        let edge = |lat| Coords::Points(vec![[0.0, lat], [4.0, lat]]);
        assert_eq!(shape(&area, GeometryKind::LineString, edge(12.0)), Some(0.0));
        assert_eq!(shape(&area, GeometryKind::LineString, edge(14.0)), None);
    }

    #[test]
    fn near_geometry_scores_points_shapes_and_treats_empty_as_unmatched() {
        let polygon_wkb = Geometry::new(
            GeometryKind::Polygon,
            Coords::Lines(vec![SHELL.to_vec()]),
            GeometrySpace::wgs84_xy(),
        ).wkb();
        let near_poly = SpatialArea::NearGeometry { wkb: polygon_wkb, radius_m: Some(F64(60_000.0)) }.prepare().unwrap();
        assert!(!near_poly.is_region());
        assert_eq!(score(&near_poly, 2.0, 12.0), Some(0.0));
        let edge_dist = score(&near_poly, 4.5, 12.0).unwrap();
        assert!(edge_dist > 50_000.0 && edge_dist < 60_000.0, "{edge_dist}");
        assert_eq!(score(&near_poly, 5.0, 12.0), None);

        let point_wkb = Geometry::new(GeometryKind::Point, Coords::Point([179.0, 0.0]), GeometrySpace::wgs84_xy()).wkb();
        let near_point = SpatialArea::NearGeometry { wkb: point_wkb, radius_m: Some(F64(250_000.0)) }.prepare().unwrap();
        assert!(!near_point.is_region());
        let across = score(&near_point, -179.0, 0.0).unwrap();
        assert!((across - 222_638.98).abs() < 0.01, "{across}");

        let empty_point_wkb = Geometry::new(GeometryKind::Point, Coords::Empty, GeometrySpace::wgs84_xy()).wkb();
        let near_empty = SpatialArea::NearGeometry { wkb: empty_point_wkb, radius_m: Some(F64(1_000_000.0)) }.prepare().unwrap();
        assert!(!near_empty.is_region());
        assert_eq!(near_empty.first_reach(None), None);
        assert_eq!(near_empty.first_reach(Some(50_000.0)), None);
        assert!(near_empty.leaves(None).is_empty());
        assert_eq!(score(&near_empty, 0.0, 0.0), None);
    }
}
