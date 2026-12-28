use rtdb_typed_model::query::{
        spatial::{
            cover_cell_in, of_row, point_leaf, posting_meeting, score_geometry_value, shape_cell_in,
            spatial_step::{self, LeafContinuationAction, MeetBeforeKind, MeetNextKind, MeetOutcome, OrderCmp}, split,
            Area, Met, RING_GROWTH, SpatialPremise,
        },
        MAX_SPATIAL_CANDIDATES, Query, Rank, RankedPosition, Shape, SpatialArea,
    };
use rtdb_typed_index::index_projection::CoveredFilter;
use rtdb_schema::model::{F64, Row, TableDef, Value};
use rtdb_geometry::predicates::MAX_POINT_DISTANCE_METRES;
use rtdb_index::section::{IndexRead, SignedEntry};
use rtdb_storage_encoding::{budget::Fuel, coord::Version, index_key::{ordered_bytes, ordered_component, successor, KeyRange}};
use rtdb_value::error::{Anomaly, IncorrectKind, Kind, LimitKind, Result as ReadResult};

use rtdb_index::spatial::{clip, intersect, settles, stored_shape, uncovered, unread_cover, LeafRange};

use crate::sections::page_note::{LeavesRead, end_page};
use super::{
    leaf_walk::{behind_page, same_leaf, LeafPlace}, region_end::{depends_through, next_entry, Before, Next},
    RankedWindow,
};

/// A spatial read's bounded cell seeks, inline covered filter and exact residual, shared by stored and staged rows.
/// It seeks the leaf cells covering its area at each admitted place and evaluates covered filter fields from each
/// entry's payload before reading the row. A distance area seeks growing rings until its page is settled or its radius
/// is reached. A region seeks its leaves in order from its continuation. Over a geometry column it also seeks, for each
/// leaf range, the larger cells a stored shape posts that reach into the range from before it; the row's geometry
/// decides each shape.
pub struct SpatialProbe<'a> {
    query: &'a Query,
    tests: rtdb_typed_model::filter::SpatialTests<'a>,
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

impl<'a> SpatialProbe<'a> {
    pub fn new(def: &'a TableDef, query: &'a Query) -> Result<Self, String> {
        Self::from_premise(query, SpatialPremise::of(def, query)?)
    }

    /// A predicate seeks its complete cover, including the outermost radius, in one pass.
    /// No ranking cursor or lookahead can remove a candidate.
    pub(crate) fn for_filter(def: &'a TableDef, query: &'a Query, index: &str, area: &SpatialArea) -> Result<Self, String> {
        let mut probe = Self::from_premise(query, SpatialPremise::at(def, index, area)?)?;
        probe.leaves = probe.area.leaves(None);
        Ok(probe)
    }

    fn from_premise(query: &'a Query, premise: SpatialPremise<'a>) -> Result<Self, String> {
        let SpatialPremise { column, area, filter_fields, shapes } = premise;
        let filter = CoveredFilter::new(filter_fields, query.predicate.row_filter());
        Ok(Self {
            tests: rtdb_typed_model::filter::SpatialTests::new(&query.predicate)?,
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
        let prefix = ordered_component(place);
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
                true, leaves.first, at.cell, place < at.key.prefix.as_slice(), place == at.key.prefix.as_slice(), at.version.0,
            ),
            None => LeafContinuationAction::Unclipped,
        };
        let prefix = ordered_component(place);
        reaching.into_iter().map(move |seek| {
            let mut range = seek.keys(&prefix);
            // Ancestor postings stand at this same logical floor. Skip
            // the consumed IDs there too, retaining later valid slices.
            if let Some(at) = after {
                match action {
                    LeafContinuationAction::Unclipped => {}
                    LeafContinuationAction::KeepAtId => ordered_bytes(&at.key.suffix, &mut range.0),
                    LeafContinuationAction::AdvanceSuccessor => {
                        ordered_bytes(&at.key.suffix, &mut range.0);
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
        let cmp = match (*cell, id, place).cmp(&(at.cell, &at.key.suffix, &at.key.prefix)) {
            std::cmp::Ordering::Less => OrderCmp::Less,
            std::cmp::Ordering::Equal => OrderCmp::Equal,
            std::cmp::Ordering::Greater => OrderCmp::Greater,
        };
        spatial_step::resumes_at_order(true, cmp, at.version.0)
    }

    /// The continuation of a region page that ends after the entry at `order`, whatever its version and valid slice.
    pub fn region_cut(&self, (cell, id, place): (u64, &[u8], &[u8])) -> RankedPosition {
        RankedPosition {
            table: None, score: F64(0.0), cell, key: rtdb_schema::model::PrimaryKey { prefix: place.to_vec(), suffix: id.to_vec() },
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
        let prefix = ordered_component(place);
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
