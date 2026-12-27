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
use rtdb_index::section::{IndexRead, SignedEntry};
use rtdb_value::{
    budget::Fuel,
    coord::Version,
    error::{Anomaly, IncorrectKind, Kind, LimitKind, Result as ReadResult},
    index_key::{KeyRange, ordered_bytes, ordered_place, split_ordered_place, successor},
};

use rtdb_index::{derive::sliced_entry_key, spatial::{LeafRange, PointRegion, Posted, canonical_meeting, clip, intersect, point_leaves, settles, shape_cover, stored_shape, uncovered, unread_cover, admitted_shape}};
use crate::{
    index_projection::{CoveredFilter, projection},
    model::{ColumnType, F64, IndexKind, Row, TableDef, Value},
};

use crate::page_note::{LeavesRead, end_page};
use super::{Query, RankedWindow, Shape, leaf_walk::{LeafPlace, behind_page, same_leaf}, ranked::{Rank, RankedPosition}, region_end::{Before, Next, depends_through, next_entry}};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod spatial_step;
use spatial_step::{
    AreaKind, DistanceScoreDecision, LeafContinuationAction, MeetBeforeKind, MeetNextKind,
    MeetOutcome, OrderCmp, RefusalMapping,
};

pub const MAX_WKB_BYTES: usize = spatial_step::MAX_WKB_BYTES;
/// The first ring a distance read seeks, in metres, unless its continuation already lies farther out.
const FIRST_REACH_M: f64 = 1_000.0;
/// Each further ring's radius over the previous one.
const RING_GROWTH: f64 = 4.0;
/// The admitted candidates a read inspects before a region
/// page ends at its continuation and a distance read is refused.
pub const MAX_SPATIAL_CANDIDATES: usize = 1 << 16;

/// The stored geometry is the first operand and the query region is the second.
/// Every supported relation implies contact for nonempty geometries.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum SpatialRelation {
    #[default]
    Intersects,
    Within,
    CoveredBy,
    Contains,
    Covers,
    Touches,
    Crosses,
    Overlaps,
    Equals,
}

impl SpatialRelation {
    /// Check whether this relation permits a distance. Area and join admission check its magnitude.
    pub fn check_distance(self, distance_m: Option<F64>) -> Result<(), &'static str> {
        if distance_m.is_some() && self != Self::Intersects {
            return Err("Only Intersects accepts a spatial distance");
        }
        Ok(())
    }

    fn predicate(self) -> TopologyPredicate {
        match self {
            Self::Intersects => TopologyPredicate::Intersects,
            Self::Within => TopologyPredicate::Within,
            Self::CoveredBy => TopologyPredicate::CoveredBy,
            Self::Contains => TopologyPredicate::Contains,
            Self::Covers => TopologyPredicate::Covers,
            Self::Touches => TopologyPredicate::Touches,
            Self::Crosses => TopologyPredicate::Crosses,
            Self::Overlaps => TopologyPredicate::Overlaps,
            Self::Equals => TopologyPredicate::Equals,
        }
    }
}

/// Region hits score zero and keep leaf order.
/// Distance hits rank by geodesic distance in metres.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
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

/// What a spatial read asks of its table's index. A query without one is refused before anything is read.
pub(super) struct SpatialPremise<'a> {
    column: &'a str,
    area: Area,
    filter: CoveredFilter<'a>,
    /// Whether the column stores geometries, whose shapes post their cover cells.
    shapes: bool,
}

impl<'a> SpatialPremise<'a> {
    pub(super) fn of(def: &'a TableDef, query: &'a Query) -> Result<Self, String> {
        let Shape::Spatial { index, area, .. } = &query.shape else { return Err(super::OTHER_SHAPE.into()) };
        Self::at(def, query, index, area)
    }

    fn at(def: &'a TableDef, query: &'a Query, index: &str, area: &SpatialArea) -> Result<Self, String> {
        let index = def.index(index).ok_or("No spatial projection")?;
        let IndexKind::Spatial { column, filter_fields } = &index.kind else { return Err("No spatial projection".into()) };
        projection(def, index, &[]).ok_or("No spatial projection")?;
        let shapes = def.column(column).is_some_and(|column| column.ty == ColumnType::Geometry);
        let area = area.prepare()?;
        let filter = CoveredFilter::new(filter_fields, query.predicate.row_filter());
        Ok(Self { column, area, filter, shapes })
    }
}

/// A spatial read's bounded cell seeks, inline covered filter and exact residual, shared by stored and staged rows.
/// It seeks the leaf cells covering its area at each admitted place and evaluates covered filter fields from each
/// entry's payload before reading the row. A distance area seeks growing rings until its page is settled or its radius
/// is reached. A region seeks its leaves in order from its continuation. Over a geometry column it also seeks, for each
/// leaf range, the larger cells a stored shape posts that reach into the range from before it; the row's geometry
/// decides each shape.
pub struct SpatialProbe<'a> {
    query: &'a Query,
    tests: crate::filter::SpatialTests<'a>,
    column: &'a str,
    area: Area,
    filter: CoveredFilter<'a>,
    /// One turn for each inspected entry, and for each row a region read keeps under labels.
    work: Fuel,
    /// The leaves of the current ring not sought by an earlier one.
    leaves: Vec<LeafRange>,
    sought: Vec<LeafRange>,
    /// The first and last leaf any ring can seek, or none where the area can match no stored point.
    envelope: Option<LeafRange>,
    /// The current ring's radius in metres, for a distance area.
    reach: Option<f64>,
    /// Whether the column stores geometries, whose shapes post their cover cells.
    shapes: bool,
    /// A region's leaves before its continuation clips them: a shape stands in leaf order where its cover first meets
    /// these, so it is read once across pages.
    full: Vec<LeafRange>,
}

pub use super::leaf_walk::LeafOrder;

pub(crate) fn leaf_place((cell, id, place): &LeafOrder) -> LeafPlace<'_> { (*cell, id.as_slice(), place.as_slice()) }

/// What a region page does with the next entry in leaf order.
pub(crate) enum Met {
    Taken,
    /// Neither it nor any entry behind it can join the page.
    Behind,
    /// The page has no work left for it, and goes on after the position.
    Left(RankedPosition),
}

impl<'a> SpatialProbe<'a> {
    pub fn new(def: &'a TableDef, query: &'a Query) -> Result<Self, String> {
        Self::from_premise(query, SpatialPremise::of(def, query)?)
    }

    /// A predicate seeks its complete cover, including the outermost radius, in one pass.
    /// No ranking cursor or lookahead can remove a candidate.
    pub(crate) fn for_filter(def: &'a TableDef, query: &'a Query, index: &str, area: &SpatialArea) -> Result<Self, String> {
        let mut probe = Self::from_premise(query, SpatialPremise::at(def, query, index, area)?)?;
        probe.leaves = probe.area.leaves(None);
        Ok(probe)
    }

    fn from_premise(query: &'a Query, premise: SpatialPremise<'a>) -> Result<Self, String> {
        let SpatialPremise { column, area, filter, shapes } = premise;
        Ok(Self {
            tests: crate::filter::SpatialTests::new(&query.predicate)?,
            query, column, area, filter, work: Fuel::new(MAX_SPATIAL_CANDIDATES as u64),
            leaves: Vec::new(), sought: Vec::new(), envelope: None, reach: None, shapes, full: Vec::new(),
        })
    }

    /// Whether the read is a region, whose hits score zero and rank by leaf cell.
    pub fn is_region(&self) -> bool { self.area.is_region() }

    /// Covers the area for a section read: its envelope and its first ring.
    pub fn cover(&mut self) {
        // `new` admits no other shape.
        let after = if let Shape::Spatial { after, .. } = &self.query.shape { after.as_ref() } else { None };
        self.reach = self.area.first_reach(after.map(|after| after.position.score.0));
        let mut every = self.area.leaves(None);
        if self.area.is_region() {
            self.full.clone_from(&every);
            if let Some(after) = after { every = clip(every, Some(LeafRange { first: after.position.cell, last: u64::MAX })); }
        }
        self.envelope = every.first().zip(every.last()).map(|(first, last)| LeafRange { first: first.first, last: last.last });
        self.leaves = if self.reach.is_some() { clip(self.area.leaves(self.reach), self.envelope) } else { every };
    }

    /// The current ring's posting ranges at `place`, and over a geometry column the cells reaching into each range.
    pub fn ranges<'p>(&'p self, place: &'p [u8]) -> impl Iterator<Item = KeyRange> + 'p {
        // Several ranges may seek the same ancestor or contain its first
        // leaf directly. Visit each physical key only once in this ring.
        let ranges = LeafRange::union(self.leaves.iter().flat_map(|leaves| self.reaching(*leaves)).collect());
        let prefix = ordered_place(place);
        ranges.into_iter().map(move |leaves| leaves.keys(&prefix))
    }

    /// The first leaf of every larger cell that reaches into `leaves` from before it, over a geometry column. A shape
    /// posting is keyed by its cell's first leaf, so seeking these keys finds the cells a range scan misses.
    fn reaching(&self, leaves: LeafRange) -> Vec<LeafRange> {
        let mut sought = vec![leaves];
        if self.shapes { sought.extend(leaves.ancestor_firsts().into_iter().map(|first| LeafRange { first, last: first })); }
        sought
    }

    /// A region's leaf ranges in leaf order. A region seeks them all at once from its continuation's cell.
    pub fn region_leaves(&self) -> Vec<LeafRange> { self.leaves.clone() }

    /// The posting ranges of one leaf range at `place`, and over a geometry column the cells
    /// reaching into it from before it, which stand at its first leaf.
    pub fn leaf_ranges<'p>(&'p self, place: &'p [u8], leaves: LeafRange) -> impl Iterator<Item = KeyRange> + 'p {
        let reaching = self.reaching(leaves);
        let after = if let Shape::Spatial { after: Some(after), .. } = &self.query.shape {
            Some(&after.position)
        } else {
            None
        };
        let action = match after {
            Some(at) => spatial_step::leaf_continuation_action(
                true, leaves.first, at.cell, place < at.place.as_slice(), place == at.place.as_slice(), at.version.0,
            ),
            None => LeafContinuationAction::Unclipped,
        };
        let prefix = ordered_place(place);
        reaching.into_iter().map(move |seek| {
            let mut range = seek.keys(&prefix);
            // Ancestor postings stand at this same logical floor. Skip
            // the consumed IDs there too, retaining later valid slices.
            if let Some(at) = after {
                match action {
                    LeafContinuationAction::Unclipped => {}
                    LeafContinuationAction::KeepAtId => ordered_bytes(&at.id, &mut range.0),
                    LeafContinuationAction::AdvanceSuccessor => {
                        ordered_bytes(&at.id, &mut range.0);
                        range.0 = successor(&range.0);
                    }
                }
            }
            range
        })
    }

    /// An entry's place in a region's leaf order while the read seeks the leaf range starting at `floor`: a cell
    /// reaching into the range from before it stands at the range's first leaf.
    pub fn leaf_order(&self, entry: &SignedEntry, floor: u64) -> ReadResult<LeafOrder> {
        let (place, leaf, id) = split(entry)?;
        Ok((spatial_step::effective_leaf_cell(leaf, floor), id, place))
    }

    fn covered_payload<'p>(&self, id: &[u8], payload: &'p [u8]) -> ReadResult<Option<&'p [u8]>> {
        let corrupt = || Anomaly::from_code(rtdb_index::errors::CORRUPT_SECTION, "A spatial section has an invalid entry");
        let (passes, rest) = self.filter.split_prefix(id, payload).ok_or_else(corrupt)?;
        Ok(passes.then_some(rest))
    }

    /// Whether a region read meets the row of the entry at `order` there, by the entry alone: its covered filter
    /// holds, and a point stands at its own leaf or a shape at the first leaf where its cover meets the read's leaves,
    /// at or after the continuation. Every other entry is filtered out or another posting of a row met elsewhere, so
    /// its row is not read.
    pub fn meets_here(&self, entry: &SignedEntry, order: &LeafOrder) -> ReadResult<bool> {
        let (_, leaf, _) = split(entry)?;
        let Some(payload) = self.covered_payload(&order.1, &entry.payload)? else { return Ok(false); };
        let meeting = posting_meeting(payload, leaf, &self.full, &[])?;
        Ok(spatial_step::region_meets_here(meeting, order.0, self.resumes(order)))
    }

    /// Distance order is independent of traversal order. Fetch a shape
    /// at the first posting meeting the first ring that reaches it whose covered filter holds.
    pub(crate) fn meets_ring(&self, entry: &SignedEntry, id: &[u8], leaf: u64) -> ReadResult<bool> {
        let Some(payload) = self.covered_payload(id, &entry.payload)? else { return Ok(false); };
        Ok(posting_meeting(payload, leaf, &self.leaves, &self.sought)?.is_some())
    }

    /// Whether the page goes on at or behind `order`.
    pub(crate) fn resumes(&self, (cell, id, place): &LeafOrder) -> bool {
        let Shape::Spatial { after: Some(after), .. } = &self.query.shape else {
            return spatial_step::resumes_at_order(false, OrderCmp::Equal, 0);
        };
        let at = &after.position;
        let cmp = match (*cell, id, place).cmp(&(at.cell, &at.id, &at.place)) {
            std::cmp::Ordering::Less => OrderCmp::Less,
            std::cmp::Ordering::Equal => OrderCmp::Equal,
            std::cmp::Ordering::Greater => OrderCmp::Greater,
        };
        spatial_step::resumes_at_order(true, cmp, at.version.0)
    }

    /// The continuation of a region page that ends after the entry at `order`, whatever its version and valid slice.
    pub fn region_cut(&self, (cell, id, place): (u64, &[u8], &[u8])) -> RankedPosition {
        RankedPosition {
            table: None, score: F64(0.0), cell, id: id.to_vec(), place: place.to_vec(),
            version: Version(u64::MAX), ordinal: u64::MAX, valid_from: i64::MAX,
        }
    }

    /// Meets the next entry of a region that the reader may see. `last` is the entry met before it. A read and the replay
    /// of its answer both go through here, so they end at one place. An entry costs one unit of work, whatever its slices.
    pub(crate) fn meet<R: Clone>(&mut self, window: &RankedWindow<'_, R>, order: LeafPlace<'_>, last: Option<LeafPlace<'_>>) -> Met {
        let behind = behind_page(window.last_place(), order);
        let before = meet_before_of(last, order);
        let next = next_entry_kind(next_entry(behind, before, || self.work.burn()));
        match (spatial_step::resolve_meet_outcome(next, last.is_some()), last) {
            (MeetOutcome::Taken, _) => Met::Taken,
            (MeetOutcome::Behind, _) => Met::Behind,
            (MeetOutcome::Left, Some(last)) => Met::Left(self.region_cut(last)),
            (MeetOutcome::Left, None) => Met::Taken,
        }
    }

    /// The cell of a live row's index entry, where this read seeks it: its covered filter holds and its
    /// point lies in the leaves the read covers. Replay walks these entries in leaf order as the read did.
    pub fn sought_cell(&self, row: &Row) -> Option<u64> {
        let cell = self.row_cell(row)?;
        if !self.filter.matches_row(row) { return None; }
        self.leaves.iter().any(|leaves| spatial_step::cell_in_leaf_range(cell, leaves.first, leaves.last)).then_some(cell)
    }

    fn row_cell(&self, row: &Row) -> Option<u64> {
        match row.columns.get(self.column)? {
            Value::Point { lon, lat } => point_leaf([lon.0, lat.0]),
            Value::Geometry(wkb) => self.shape_cell(wkb),
            _ => None,
        }
    }

    /// Regions meet a shape against the original cover even after a cursor clips the seek.
    /// Distance replay removes the version once the current ring reaches it.
    fn shape_cell(&self, wkb: &[u8]) -> Option<u64> {
        let leaves = if self.is_region() { &self.full } else { &self.leaves };
        match stored_shape(wkb) {
            Some(geometry) => shape_cell_in(&geometry, leaves),
            // A value that is not admitted stands where its entries do, so the read meets it and refuses it.
            None => cover_cell_in(&unread_cover(), leaves),
        }
    }

    /// The posting ranges every ring can seek at `place`. Over a geometry column it starts
    /// at the first leaf of its first leaf's face, where the largest cell reaching into it starts.
    pub fn span<'p>(&'p self, place: &'p [u8]) -> impl Iterator<Item = KeyRange> + 'p {
        let envelope = self.envelope.map(|envelope| if self.shapes { envelope.from_face() } else { envelope });
        let prefix = ordered_place(place);
        envelope.into_iter().map(move |envelope| envelope.keys(&prefix))
    }

    /// Moves a distance read to its next ring once the current one has been sought.
    /// False when the page is settled: it holds its lookahead hit within the ring, so every point outside ranks after
    /// it; or the ring reached the radius.
    pub fn widen<R: Clone>(&mut self, window: &RankedWindow<'_, R>) -> bool {
        let (Some(reach), Area::Distance { radius_m, .. }) = (self.reach, &self.area) else { return false };
        let radius_m = *radius_m;
        self.sought = LeafRange::union(self.sought.iter().chain(&self.leaves).copied().collect());
        if settles(reach >= radius_m.min(MAX_POINT_DISTANCE_METRES), window.lookahead().map(|rank| rank.score.0 <= reach)) { return false; }
        let next = (reach * RING_GROWTH).min(radius_m);
        self.reach = Some(next);
        self.leaves = clip(uncovered(&self.area.leaves(Some(next)), &self.sought), self.envelope);
        true
    }

    /// Keeps of the leaves a finished read sought only those that can still change its page. False where that is all of
    /// them. A page with a lookahead depends on no row ranked past it: while the lookahead stands, such a row can neither
    /// enter the page nor decide whether it resumes, and a change of the lookahead itself lies within the kept leaves. A
    /// region page that spent its work depends on the leaf of the entry that it `left` too ([`depends_through`]). Any other
    /// page is short, so every sought leaf can fill it.
    /// A shape no farther than the lookahead posts in the kept leaves or in a cell that holds one of them: its cover holds the
    /// leaf of its nearest part.
    pub(crate) fn settle<R: Clone>(&mut self, window: &RankedWindow<'_, R>, left: Option<u64>) -> bool {
        self.leaves = if self.area.is_region() {
            let Some(last) = depends_through(left, window.lookahead().map(|rank| rank.cell)) else { return false };
            end_page(LeavesRead { leaves: std::mem::take(&mut self.leaves) }, Some(last))
        } else {
            let Some(bound) = window.lookahead() else { return false };
            // The rings hold every row as near as the lookahead, so a cover of its distance is cut back to them.
            let near = self.area.leaves(Some(bound.score.0));
            intersect(&self.sought, &near)
        };
        true
    }

    /// The posting ranges of the leaves the read is left with at `place`, sought as the read sought them.
    pub(crate) fn settled_ranges(&self, place: &[u8]) -> Vec<KeyRange> {
        if !self.area.is_region() { return self.ranges(place).collect(); }
        self.leaves.iter().flat_map(|leaves| self.leaf_ranges(place, *leaves).collect::<Vec<_>>()).collect()
    }

    pub fn entries<'read, 'section>(
        &self, read: &'read IndexRead<'section>, range: &KeyRange, now: i64,
    ) -> impl Iterator<Item = &'section SignedEntry> + use<'read, 'section> {
        read.scan_valid(range, self.query.predicate.valid.section_window(), now)
    }

    /// Spends one unit of a distance read's work, which refuses past its bound.
    pub fn charge_candidate(&mut self) -> ReadResult<()> {
        if !self.work.burn() {
            return Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::RowCount)).code(),
                "The spatial read exceeds its section candidate limit"));
        }
        Ok(())
    }

    /// The exact rank of a row: its point's, or its stored geometry's, which a region places at its first meeting leaf.
    pub fn row_score(&self, row: &Row) -> ReadResult<Option<Rank>> {
        self.score_with_bound(row, None)
    }

    /// Only after visibility and work accounting. A tie still needs the
    /// exact geodesic and identity, and a shape still needs its full residual.
    pub(crate) fn competitive_score<R: Clone>(&self, row: &Row, window: &RankedWindow<'_, R>) -> ReadResult<Option<Rank>> {
        self.score_with_bound(row, window.lookahead().map(|rank| rank.score.0))
    }

    fn score_with_bound(&self, row: &Row, lookahead: Option<f64>) -> ReadResult<Option<Rank>> {
        if !self.tests.check(row)? { return Ok(None); }
        let Some(value) = row.columns.get(self.column) else { return Ok(None) };
        score_geometry_value(&self.area, &self.full, value, lookahead).map_err(|refusal| of_row(refusal, row))
    }
}

/// Passive row-local spatial evaluator sharing RTDB's exact WGS84 geodesic
/// distance, closed box / great-elliptic region geometry, and canonical leaf-cell
/// ordering with [`SpatialProbe::row_score`].
pub struct SpatialRowScorer {
    column: String,
    area: Area,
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

fn shape_cell_in(geometry: &Geometry, full: &[LeafRange]) -> Option<u64> {
    if geometry.is_empty() { return None; }
    if let Coords::Point(position) = geometry.coords { return point_leaf(position); }
    cover_cell_in(&shape_cover(geometry), full)
}

/// The first of a read's leaves where the cells of a cover meet them.
fn cover_cell_in(cover: &[cells::CellId], full: &[LeafRange]) -> Option<u64> {
    let cover: Vec<LeafRange> = cover.iter().map(|cell| {
        let (first, last) = cell.range();
        LeafRange { first, last }
    }).collect();
    LeafRange::first_meeting(&cover, full)
}

/// The refusal of a row's geometry names the row, so that whoever may see it can replace or erase it. A read scores only
/// rows that its access admits.
pub(crate) fn of_row(refusal: Anomaly, row: &Row) -> Anomaly {
    if !refusal.code.is(&crate::errors::STORED_GEOMETRY) { return refusal; }
    let hex = |bytes: &[u8]| format!("{:x}", bytes::Bytes::copy_from_slice(bytes));
    refusal.with_context("row-id", hex(&row.id).into()).with_context("row-place", hex(&row.place).into())
}

pub(super) fn stored_geometry(wkb: &[u8]) -> ReadResult<Geometry> {
    admitted_shape(wkb).map_err(|refusal| Anomaly::from_code(crate::errors::STORED_GEOMETRY,
        format!("A geometry that a row holds cannot be read, and the query is not at fault: {refusal}")))
}

fn score_geometry_value(area: &Area, full: &[LeafRange], value: &Value, lookahead: Option<f64>) -> ReadResult<Option<Rank>> {
    let geometry = match value {
        Value::Point { lon, lat } => ground_point([lon.0, lat.0]),
        Value::Geometry(wkb) => stored_geometry(wkb)?,
        _ => return Ok(None),
    };
    if let Coords::Point(position) = geometry.coords {
        let score = area.score(position, lookahead, &mut GeometryWork::default()).map_err(geometry_limit)?;
        return Ok(score.map(|score| area.rank(score, || cells::leaf_of(position).raw())));
    }
    let cell = if area.is_region() {
        let Some(cell) = shape_cell_in(&geometry, full) else { return Ok(None) };
        cell
    } else {
        0
    };
    let score = area.shape_score(geometry, &mut GeometryWork::default()).map_err(geometry_limit)?;
    Ok(score.map(|score| Rank { score, cell }))
}

/// Ancestor seeks also return unrelated smaller cells and points at
/// the same physical key. Only the canonical posting may fetch the row.
fn posting_meeting(payload: &[u8], leaf: u64, leaves: &[LeafRange], prior: &[LeafRange]) -> ReadResult<Option<u64>> {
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
fn split(entry: &SignedEntry) -> ReadResult<(Vec<u8>, u64, Vec<u8>)> {
    let corrupt = || Anomaly::from_code(rtdb_index::errors::CORRUPT_SECTION, "A spatial section has an invalid entry");
    let (place, rest) = sliced_entry_key(&entry.key).and_then(split_ordered_place).ok_or_else(corrupt)?;
    let (leaf, rest) = rest.split_first_chunk::<8>().ok_or_else(corrupt)?;
    let (id, rest) = split_ordered_place(rest).ok_or_else(corrupt)?;
    if !spatial_step::split_entry_id_valid(id.is_empty(), rest.is_empty()) { return Err(corrupt()); }
    Ok((place, u64::from_be_bytes(*leaf), id))
}

/// A read whose exact predicates exceed the geometry work bound is refused as a limit, as one over its candidate bound is.
fn geometry_limit(refusal: GeometryRefusal) -> Anomaly {
    match spatial_step::map_geometry_refusal(refusal.bound.is_some()) {
        RefusalMapping::RowCountLimit => Anomaly::from_code(
            Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::RowCount)).code(),
            format!("The spatial read exceeds its geometry work limit: {refusal}"),
        ),
        RefusalMapping::GeometryError => geometry_error(refusal),
    }
}

fn meet_before_of(last: Option<LeafPlace<'_>>, order: LeafPlace<'_>) -> Before {
    match spatial_step::classify_meet_before(last.is_some(), last.is_some_and(|l| same_leaf(l, order))) {
        MeetBeforeKind::Nothing => Before::Nothing,
        MeetBeforeKind::Itself => Before::Itself,
        MeetBeforeKind::Another => Before::Another,
    }
}

fn next_entry_kind(next: Next) -> MeetNextKind {
    match next {
        Next::Take => MeetNextKind::Take,
        Next::End => MeetNextKind::End,
        Next::Leave => MeetNextKind::Leave,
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
        match self {
            Self::Within { west, south, east, north } => prepare_within(*west, *south, *east, *north, BoxRelation::Intersects),
            Self::CoveredByBox { west, south, east, north } => prepare_within(*west, *south, *east, *north, BoxRelation::CoveredBy),
            Self::Near { lon, lat, radius_m } if point(lon.0, lat.0) && distance(*radius_m) => {
                Area::distance([lon.0, lat.0], radius_m.0)
            }
            Self::NearGeometry { wkb, radius_m } => prepare_near_geometry(wkb, *radius_m, &mut GeometryWork::default()),
            Self::Knn { lon, lat } if point(lon.0, lat.0) => Area::distance([lon.0, lat.0], f64::INFINITY),
            Self::Intersects { wkb, relation, distance_m } => prepare_intersects(wkb, *relation, *distance_m),
            _ => Err("Invalid spatial coordinates, distance, or WKB size".into()),
        }
    }
}

pub(super) fn prepare_near_geometry(wkb: &[u8], radius_m: Option<F64>, work: &mut GeometryWork) -> Result<Area, String> {
    if !spatial_step::prepare_intersects_valid(wkb.len(), radius_m.is_some(), radius_m.is_none_or(distance)) {
        return Err("Invalid spatial coordinates, distance, or WKB size".into());
    }
    let radius_m = radius_m.map_or(f64::INFINITY, |radius| radius.0);
    let declaration = GeometryDeclaration { space: GeometrySpace::wgs84_xy(), size: Size::Large };
    let origin = decode_with_work(wkb, &declaration.space, &declaration.limits(), work)
        .map_err(|refusal| refusal.to_string())?;
    if origin.is_empty() {
        return Ok(Area::Distance { centre: None, origin: None, radius_m });
    }
    if let Coords::Point(position) = origin.coords {
        return Area::distance(position, radius_m);
    }
    let origin = PreparedGeometry::new(origin, Preparation::Topology, work)
        .map_err(|refusal| refusal.to_string())?;
    Ok(Area::Distance { centre: None, origin: Some(origin), radius_m })
}

fn prepare_intersects(wkb: &[u8], relation: SpatialRelation, distance_m: Option<F64>) -> Result<Area, String> {
    relation.check_distance(distance_m)?;
    if !spatial_step::prepare_intersects_valid(wkb.len(), distance_m.is_some(), distance_m.is_none_or(distance)) {
        return Err("Invalid spatial coordinates, distance, or WKB size".into());
    }
    let declaration = GeometryDeclaration { space: GeometrySpace::wgs84_xy(), size: Size::Large };
    let mut work = GeometryWork::default();
    let region = decode_with_work(wkb, &declaration.space, &declaration.limits(), &mut work)
        .map_err(|refusal| refusal.to_string())?;
    if region.is_empty() { return Ok(Area::Empty); }
    let region = PreparedGeometry::new(region, Preparation::Topology, &mut work).map_err(|refusal| refusal.to_string())?;
    let predicate = match distance_m {
        Some(distance) => RegionPredicate::Distance(distance.0),
        None => RegionPredicate::Topology(relation),
    };
    Ok(Area::Region { region, predicate })
}

pub(super) enum BoxRelation {
    Intersects,
    CoveredBy,
}

pub(super) enum RegionPredicate {
    Topology(SpatialRelation),
    Distance(f64),
}

/// A prepared [`SpatialArea`]. One geometry kernel decides its cover and its exact predicate.
pub(super) enum Area {
    /// An empty geometry, which no position meets or approaches.
    Empty,
    Box(BoxRegion, BoxRelation),
    Distance { centre: Option<[f64; 2]>, origin: Option<PreparedGeometry>, radius_m: f64 },
    Region { region: PreparedGeometry, predicate: RegionPredicate },
}

fn checked_distance(metres: f64) -> Result<f64, GeometryRefusal> {
    if super::answer_admission::valid_distance(metres.to_bits()) { Ok(metres) }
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
    fn is_region(&self) -> bool { spatial_step::area_is_region(self.kind()) }

    fn rank(&self, score: F64, leaf: impl FnOnce() -> u64) -> Rank {
        let raw = if self.is_region() { leaf() } else { 0 };
        Rank { score, cell: spatial_step::rank_cell_for_area(self.kind(), raw) }
    }

    /// A distance area's first ring: the smaller of its radius and the first reach, or the continuation's distance.
    fn first_reach(&self, after: Option<f64>) -> Option<f64> {
        let Self::Distance { origin: Some(_), radius_m, .. } = self else { return None };
        Some(radius_m.min(FIRST_REACH_M.max(after.unwrap_or(0.0))))
    }

    /// The leaves under which every stored value that this area can score posts, within `reach` metres for a distance area.
    fn leaves(&self, reach: Option<f64>) -> Vec<LeafRange> {
        let near = |geometry: &PreparedGeometry, distance_m: f64| {
            let distance_m = distance_m.min(MAX_POINT_DISTANCE_METRES);
            point_leaves(PointRegion::Near { geometry, reach_m: CoverPredicate::Within { distance_m }.reach(0.0) })
        };
        match self {
            Self::Empty => Vec::new(),
            Self::Box(area, _) => point_leaves(PointRegion::Box(*area)),
            Self::Distance { origin: Some(origin), radius_m, .. } => near(origin, reach.unwrap_or(*radius_m)),
            Self::Distance { origin: None, .. } => Vec::new(),
            Self::Region { region, predicate: RegionPredicate::Distance(distance_m) } => near(region, *distance_m),
            Self::Region { region, predicate: RegionPredicate::Topology(_) } =>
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
            Self::Empty | Self::Distance { origin: None, .. } => false,
            Self::Box(area, _) => work.scoped(|work| classify_box(position, Some(0.0), *area, work))? == Classification::Inside,
            Self::Distance { centre: Some(centre), radius_m, .. } => return score_point_distance(*centre, *radius_m, position, lookahead),
            Self::Distance { centre: None, origin: Some(origin), radius_m } => {
                if origin.latitude_band().is_some_and(|band| beyond_latitude_band(lat, band, *radius_m, lookahead)) {
                    return Ok(None);
                }
                let measured = work.scoped(|work| {
                    let position = PreparedGeometry::new(ground_point(position), Preparation::Metric, work)?;
                    origin.distance(&position, work)
                })?;
                return judge_measured_distance(measured, *radius_m);
            }
            Self::Region { region, predicate: RegionPredicate::Topology(SpatialRelation::Intersects | SpatialRelation::CoveredBy) } =>
                region.holds(position, work)?,
            Self::Region { region, predicate: RegionPredicate::Topology(relation) } => work.scoped(|work| {
                let stored = PreparedGeometry::new(ground_point(position), Preparation::Topology, work)?;
                stored.topology(region, relation.predicate(), work)
            })?,
            Self::Region { region, predicate: RegionPredicate::Distance(distance_m) } => work.scoped(|work| {
                let position = PreparedGeometry::new(ground_point(position), Preparation::Metric, work)?;
                checked_distance(region.distance(&position, work)?)
            })? <= *distance_m,
        };
        Ok(held.then_some(F64(0.0)))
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
        Ok(match self {
            Self::Empty | Self::Distance { origin: None, .. } => None,
            Self::Box(area, relation) => match relation {
                BoxRelation::Intersects => box_intersects(shape, *area, work)?,
                BoxRelation::CoveredBy => box_covers(shape, *area, work)?,
            }.then_some(F64(0.0)),
            Self::Distance { origin: Some(origin), radius_m, .. } => judge_measured_distance(origin.distance(shape, work)?, *radius_m)?,
            Self::Region { region, predicate: RegionPredicate::Topology(relation) } =>
                shape.topology(region, relation.predicate(), work)?.then_some(F64(0.0)),
            Self::Region { region, predicate: RegionPredicate::Distance(distance_m) } =>
                judge_measured_distance(region.distance(shape, work)?, *distance_m)?.map(|_| F64(0.0)),
        })
    }
}

/// The leaf of a stored point, or none outside WGS84's range.
fn point_leaf(position: [f64; 2]) -> Option<u64> {
    point(position[0], position[1]).then(|| cells::leaf_of(position).raw())
}

pub(super) fn point(lon: f64, lat: f64) -> bool {
    (-180.0..=180.0).contains(&lon) && (-90.0..=90.0).contains(&lat)
}

fn distance(metres: F64) -> bool { super::answer_admission::valid_distance(metres.0.to_bits()) }

pub(super) fn ground_point(position: [f64; 2]) -> Geometry {
    Geometry::new(GeometryKind::Point, Coords::Point(position), GeometrySpace::wgs84_xy())
}

#[cfg(test)]
mod tests {
    use super::*;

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
        let held = Value::Geometry(vec![1, 2, 3]);
        assert!(ColumnType::Geometry.holds(&held) && !ColumnType::Geometry.admits(&held));
        let nested = ColumnType::List(Box::new(ColumnType::Geometry));
        assert!(nested.holds(&Value::List(vec![held.clone()])) && !nested.admits(&Value::List(vec![held.clone()])));
        assert!(!ColumnType::Geometry.holds(&Value::Bool(true)));
        for area in [region(&[SHELL], None), SpatialArea::Knn { lon: F64(0.0), lat: F64(0.0) }] {
            let refused = SpatialRowScorer::new(&area, "shape").unwrap().score_value(&held).unwrap_err();
            assert!(refused.code.is(&crate::errors::STORED_GEOMETRY));
        }
        let row = Row {
            id: vec![0x0a, 0xff], place: vec![7], units: Default::default(), valid: crate::model::ValidTime::ALWAYS, expires: None,
            columns: [("shape".into(), held)].into(),
        };
        let scorer = SpatialRowScorer::new(&region(&[SHELL], None), "shape").unwrap();
        let refused = scorer.score_row(&row).unwrap_err();
        assert_eq!(refused.context.get("row-id"), Some(&serde_json::json!("0aff")));
        assert_eq!(refused.context.get("row-place"), Some(&serde_json::json!("07")));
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
