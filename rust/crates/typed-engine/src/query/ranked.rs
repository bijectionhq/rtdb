#[cfg(all(verus_keep_ghost, feature = "verus"))]
use vstd::prelude::*;

use rtdb_typed_model::{
    errors::read_page_bytes_exceeded, filter::Predicate, maintained::{RankedIndexVersion, TextCorpusMode},
    model::{F64, Row, TableName},
    query::{
        binding::{self, Ranking}, checked_footprint_bytes, checked_ranked_page_meta_bytes,
        ranked::{
            approximate_ranking, checked_cursor_bytes_for_position, held_key_bytes, position_heap_bytes, ranked_step::{self, RankOrder},
            validate_cursor_prefix, After, Place,
        },
        Projection, RANKED_HIT_OVERHEAD_BYTES, Rank, RankedCursor, RankedPage, RankedPageMeta, RankedPosition,
        ReadFootprint, VectorServed,
    },
};
use std::{cmp::Ordering, collections::BTreeSet};

use rtdb_storage_encoding::coord::{Cut, Version};
use rtdb_value::error::{Anomaly, ConflictKind, Kind, Result};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod page_hits;

use page_hits::{Ended, Hit, PageHits, end, evict_last, has_no_room, is_over, may_enter, no_hits, take_in, turn_away};

use super::leaf_walk::LeafPlace;
use rtdb_typed_model::maintained::TextStatistics;
use rtdb_budget::admission::Admission;

/// The best page and the first excluded position, without its projected image.
pub struct RankedWindow<'q, R> {
    order: RankOrder,
    cut: Cut,
    generation: [u8; 32],
    ranking: [u8; 32],
    after_approximate: bool,
    after: Option<After<'q>>,
    project: &'q Projection,
    limit: usize,
    footprint: ReadFootprint,
    /// The held hits and the earliest full position excluded by count or cumulative image charge.
    page: PageHits<Place, (Row, R)>,
    /// Optional caller output-page byte ceiling (never clamps internal corpus scan budget).
    max_page_bytes: Option<u64>,
}

impl<'q, R: Clone> RankedWindow<'q, R> {
    pub(super) fn new(
        order: RankOrder, cut: Cut, generation: [u8; 32], mut ranking: [u8; 32], after: Option<&'q RankedCursor>,
        project: &'q Projection, limit: u32, footprint: ReadFootprint,
    ) -> Result<Self> {
        let mut after_approximate = false;
        if let Some(cursor) = after {
            validate_cursor_prefix(cursor, cut, generation)?;
            let approximate = approximate_ranking(ranking);
            let sealed = |ranking| cursor.position.binding(generation, ranking);
            let may_approximate = matches!(order, RankOrder::Ascending);
            match binding::ranking(cursor.ranking, sealed(ranking), may_approximate.then(|| sealed(approximate))) {
                Ranking::AsAsked => {}
                Ranking::Approximate => (after_approximate, ranking) = (true, approximate),
                Ranking::Other => return Err(Anomaly::from_code(rtdb_typed_model::errors::INVALID_PREDICATE, "The ranked cursor no longer names this query, staged overlay and ranking")),
            }
        }
        let after = after.map(|cursor| After::Version(&cursor.position));
        Ok(Self { after_approximate, ..Self::at_position(order, cut, generation, ranking, after, project, limit, footprint) })
    }

    pub(super) fn after_approximate(&self) -> bool { self.after_approximate }

    /// Marks this page approximate for every page that continues it.
    pub(super) fn mark_approximate(&mut self) {
        if !self.after_approximate { self.ranking = approximate_ranking(self.ranking); }
    }

    /// Replay text, vector and fused cursors by logical slice when the read can see several slices.
    pub(super) fn replay(
        order: RankOrder, cut: Cut, after: Option<&'q RankedCursor>, project: &'q Projection, limit: u32, footprint: ReadFootprint,
        valid: rtdb_typed_model::filter::ValidSelect,
    ) -> Self {
        let after = after.map(|cursor| {
            if matches!(order, RankOrder::Spatial) || matches!(valid, rtdb_typed_model::filter::ValidSelect::At(_)) {
                After::Row(&cursor.position)
            } else {
                After::Slice(&cursor.position)
            }
        });
        Self::at_position(
            order, cut, [0; 32], [0; 32], after, project, limit, footprint,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn at_position(
        order: RankOrder, cut: Cut, generation: [u8; 32], ranking: [u8; 32], after: Option<After<'q>>,
        project: &'q Projection, limit: u32, footprint: ReadFootprint,
    ) -> Self {
        Self {
            order, cut, generation, ranking, after_approximate: false, after, project,
            limit: order.limit(limit),
            footprint, page: no_hits(),
            max_page_bytes: None,
        }
    }

    /// Bound the materialized output page (kept hits plus cursor, footprint, and metadata)
    /// to at most `max_page_bytes`, returning a valid byte-bounded prefix or refusing
    /// `READ_PAGE_BYTES` before copying an indivisible oversized hit.
    pub(crate) fn with_max_page_bytes(mut self, max_page_bytes: Option<u64>) -> Self {
        self.max_page_bytes = max_page_bytes;
        self
    }

    fn max_page_bytes_or_max(&self) -> u64 {
        match self.max_page_bytes { Some(cap) => cap, None => u64::MAX }
    }

    pub(super) fn vector_side_bytes(&self, extra: u64) -> Result<u64> {
        extra.checked_add(size_of::<VectorServed>() as u64)
            .ok_or_else(|| read_page_bytes_exceeded(self.max_page_bytes_or_max()))
    }

    pub(super) fn page_size(&self) -> usize { self.limit }

    /// Try to fill the page and its lookahead before hydrating the tail.
    /// Keep temporal postings together to share the same point histories.
    pub(crate) fn first_batch_len(&self, available: usize, temporal: bool) -> usize {
        ranked_step::first_batch_window_len(self.limit, available, temporal)
    }

    pub(crate) fn text_after(&self) -> Option<&RankedPosition> {
        self.after.as_ref().map(After::position)
    }

    fn page_boundary(&self) -> Option<&RankedPosition> { self.page.next().map(|next| &**next) }

    fn page_boundary_key_bytes(&self) -> u64 {
        match self.page_boundary() { Some(p) => held_key_bytes(p), None => 0 }
    }

    /// Where the page of a region ends, once it is full. Every hit of one scores zero, so its leaf order is its rank order.
    pub(crate) fn last_place(&self) -> Option<LeafPlace<'_>> {
        self.page_boundary().map(|last| (last.cell, last.key.suffix.as_slice(), last.key.prefix.as_slice()))
    }

    /// A text posting knows the logical slice on temporal tables, but its
    /// version need not be the hydrated origin. Preserve unresolved ties.
    pub(crate) fn may_include_text(&self, score: F64, id: &[u8], place: &[u8], start: Option<i64>) -> bool {
        if self.beyond_page(score, id, place) { return false; }
        let Some(after) = &self.after else { return true };
        let cursor = after.position();
        match self.order.compare_prefix(score.into(), None, id, place, cursor) {
            Ordering::Less => false,
            Ordering::Greater => true,
            Ordering::Equal => ranked_step::may_include_equal_prefix(after.kind(), start, cursor.valid_from),
        }
    }

    /// Whether this and every later posting in rank order are past the lookahead or byte cutoff. One tied with it in score,
    /// id and place is not: the rest of its position decides (Lean `RTDB.Read.JoinPages.an_early_stop_has_the_page`).
    pub fn beyond_page(&self, score: impl Into<Rank>, id: &[u8], place: &[u8]) -> bool {
        self.page_boundary().is_some_and(|last| {
            self.order.compare_prefix(score.into(), None, id, place, last).is_gt()
        })
    }

    pub fn add(&mut self, row: &Row, extra: &R, score: impl Into<Rank>, budget: &mut impl Admission) -> Result<()> {
        self.add_version(row, extra, score, (Version(0), 0), budget)
    }

    /// Charge before copying. Eviction transfers the key charge to the exclusion and releases the image.
    pub(crate) fn add_version(
        &mut self, row: &Row, extra: &R, score: impl Into<Rank>, version: (Version, u64), budget: &mut impl Admission,
    ) -> Result<()> {
        let project = self.project;
        self.add_hit(None, row, score.into(), version, || project.held_bytes(row) as u64,
            || (project.copy(row), extra.clone()), budget)
    }

    fn hit_page_bytes_checked(&self, image_bytes: u64) -> Result<u64> {
        image_bytes.checked_add(RANKED_HIT_OVERHEAD_BYTES)
            .ok_or_else(|| read_page_bytes_exceeded(self.max_page_bytes_or_max()))
    }

    fn release_old_boundary(old: Option<Place>, budget: &mut impl Admission) {
        if let Some(old) = old { budget.release(held_key_bytes(&old)); }
    }

    fn check_non_negative_score(value: f64) -> Result<()> {
        if !ranked_step::ranked_score_valid(true, value >= 0.0) {
            return Err(Anomaly::from_code(rtdb_index::errors::CORRUPT_SECTION, "Invalid ranked hit score"));
        }
        Ok(())
    }

    /// Size a competitive hit and admit it before taking a copy.
    #[allow(clippy::too_many_arguments)]
    fn add_hit(
        &mut self, table: Option<&TableName>, row: &Row, score: Rank, version: (Version, u64),
        image_bytes: impl FnOnce() -> u64, copy: impl FnOnce() -> (Row, R), budget: &mut impl Admission,
    ) -> Result<()> {
        if !score.score.0.is_finite() {
            return Err(Anomaly::from_code(rtdb_index::errors::CORRUPT_SECTION, "Invalid ranked hit score"));
        }
        Self::check_non_negative_score(score.score.0)?;
        // A cursor's wire form has no negative zero, and the order tells the two zeros apart.
        let score = Rank { score: F64(score.score.0 + 0.0), ..score };
        if !self.reaches(table, row, score, version) { return Ok(()); }
        let (key_bytes, image_bytes) = (position_heap_bytes(table, &row.key.suffix, &row.key.prefix), image_bytes());
        let page_bytes = self.hit_page_bytes_checked(image_bytes)?;
        let capacity = ranked_step::page_byte_capacity(self.max_page_bytes, checked_footprint_bytes(&self.footprint));
        let full = has_no_room(&self.page, |held| self.order.compare_position(score, table, (&row.key.suffix, &row.key.prefix),
            (version.0, version.1, row.valid.from), held).is_gt(), page_bytes, self.limit, capacity);
        if full {
            budget.charge(key_bytes)?;
            let position = self.position(table, row, score, version);
            self.exclude(position, budget);
            return Ok(());
        }
        let bytes = ranked_step::hit_charge_bytes(size_of::<Hit<Place, (Row, R)>>(), size_of::<RankedPosition>(), key_bytes, image_bytes);
        budget.charge(bytes)?;
        let position = self.position(table, row, score, version);
        self.admit_and_evict(position, page_bytes, bytes, copy(), capacity, budget);
        Ok(())
    }

    fn admit_and_evict(
        &mut self, position: RankedPosition, page_bytes: u64, bytes: u64, row: (Row, R),
        capacity: Option<u64>, budget: &mut impl Admission,
    ) {
        let order = self.order;
        take_in(&mut self.page, Hit { position: Box::new(position), page_bytes, charged: bytes, row },
            |a, b| order.compare_positions(a, b).is_gt());
        while is_over(&self.page, self.limit, capacity) && let Some(evicted) = evict_last(&mut self.page) {
            drop(evicted.row);
            // Its key stays, as the first position turned away.
            let key = self.page_boundary_key_bytes();
            budget.release(evicted.charged - key);
            Self::release_old_boundary(evicted.next, budget);
        }
    }

    /// All overlapping images have agreed. Validate even a hit outside the page,
    /// but copy its selected cells only if admitted into the heap.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn add_fused(
        &mut self, table: &TableName, row: &Row, extra: R, score: F64, project: &Projection,
        nullable: impl Fn(&str) -> bool, budget: &mut impl Admission,
    ) -> Result<()> {
        let names = match project {
            Projection::Columns(names) => Some(names),
            Projection::All | Projection::Expiry => None,
        };
        let missing = || names.into_iter().flatten().filter(|name| !row.columns.contains_key(*name));
        let mut null_bytes = 0u64;
        for name in missing() {
            if !nullable(name) {
                return Err(Anomaly::from_code(rtdb_typed_model::errors::INVALID_PREDICATE, "A fused image lacks a required field"));
            }
            null_bytes = rtdb_typed_model::workspace::checked_add_bytes(null_bytes,
                rtdb_typed_model::workspace::checked_field_bytes(name, &rtdb_typed_model::model::Value::Null)?)?;
        }
        self.add_hit(Some(table), row, score.into(), (Version(0), 0),
            || (project.held_bytes(row) as u64).saturating_add(null_bytes),
            || {
                let mut selected = project.copy(row);
                for name in missing() {
                    selected.columns.insert(name.clone(), rtdb_typed_model::model::Value::Null);
                }
                (selected, extra)
            }, budget)
    }

    /// `reaches` rejects positions at or past the prior exclusion, so this one takes its place.
    fn exclude(&mut self, position: RankedPosition, budget: &mut impl Admission) {
        let order = self.order;
        let (gone, old) = turn_away(&mut self.page, Box::new(position), |a, b| order.compare_positions(a, b).is_gt());
        for hit in gone {
            let bytes = hit.charged;
            drop(hit);
            budget.release(bytes);
        }
        if let Some(old) = old { budget.release(held_key_bytes(&old)); }
    }

    fn position(&self, table: Option<&TableName>, row: &Row, score: Rank, (version, ordinal): (Version, u64)) -> RankedPosition {
        RankedPosition { table: table.cloned(), score: score.score, cell: score.cell, key: row.key.clone(), version, ordinal, valid_from: row.valid.from }
    }

    /// Whether the row ranks after the cursor and before the first exclusion.
    fn reaches(&self, table: Option<&TableName>, row: &Row, score: Rank, (version, ordinal): (Version, u64)) -> bool {
        let compare = |position: &RankedPosition| self.order.compare_position(
            score, table, (&row.key.suffix, &row.key.prefix), (version, ordinal, row.valid.from), position,
        );
        if self.after.as_ref().is_some_and(|after| {
            let order = match after {
                After::Version(position) => compare(position),
                After::Row(position) => self.order.compare_prefix(score, table, &row.key.suffix, &row.key.prefix, position),
                After::Slice(position) => self.order.compare_prefix(score, table, &row.key.suffix, &row.key.prefix, position)
                    .then_with(|| row.valid.from.cmp(&position.valid_from)),
            };
            !order.is_gt()
        }) {
            return false;
        }
        may_enter(&self.page, |last| compare(last).is_lt())
    }

    /// The rank of the lookahead: a candidate with a strictly worse one can change neither the page nor whether it resumes.
    pub(super) fn lookahead(&self) -> Option<Rank> {
        self.page_boundary().map(RankedPosition::rank)
    }

    pub(super) fn certifies_recall(&self, omitted_bound: f64, recall: f64) -> bool {
        let held = self.page.held();
        let Some(index) = ranked_step::recall_bound_index(self.required_hits(recall), held.len()) else {
            return false;
        };
        // The hits stand in the order of their scores.
        held.get(index).is_some_and(|hit| hit.position.score.0 < omitted_bound)
    }

    /// An omitted-distance certificate must strictly exceed this score to certify the requested vector prefix.
    pub(super) fn required_distance_bound(&self, recall: f64) -> Option<f64> {
        let held = self.page.held();
        let index = ranked_step::recall_bound_index(self.required_hits(recall), held.len())?;
        // A window by distance holds its hits from the nearest.
        held.get(index).map(|hit| hit.position.score.0)
    }

    pub(super) fn required_hits(&self, recall: f64) -> usize { rtdb_index::router::recall_hits(self.limit, recall) }

    fn resolve_footprint(default: ReadFootprint, override_fp: Option<ReadFootprint>) -> ReadFootprint {
        match override_fp { Some(fp) => fp, None => default }
    }

    /// Finalizes a page under `max_page_bytes`, attaching finalized footprint and side metadata
    /// so every returned byte (rows, cursor, footprint, metadata, and `extra_side_bytes`) is
    /// strictly bounded by `max_page_bytes`.
    pub(crate) fn finish_bounded(
        self,
        cut: Option<RankedPosition>,
        footprint: Option<ReadFootprint>,
        meta: Option<RankedPageMeta>,
        extra_side_bytes: u64,
    ) -> Result<RankedPage<(Row, R)>> {
        let (order, max_page_bytes, cap_fallback) = (self.order, self.max_page_bytes, self.max_page_bytes_or_max());
        let final_footprint = Self::resolve_footprint(self.footprint, footprint);
        let sides = checked_footprint_bytes(&final_footprint).zip(meta.as_ref().map_or(Some(0), checked_ranked_page_meta_bytes))
            .and_then(|(footprint, meta)| footprint.checked_add(meta)?.checked_add(extra_side_bytes));
        let room = max_page_bytes.map(|cap| sides.and_then(|sides| cap.checked_sub(sides)));
        let exceeded = || read_page_bytes_exceeded(cap_fallback);
        let stop = cut.map(Box::new);
        let (hits, more) = match end(self.page, stop.as_ref(), room.map(|left| left.unwrap_or(0)),
            |at| checked_cursor_bytes_for_position(at), |a, b| order.compare_positions(a, b).is_gt())
        {
            Ended::Page { hits, more } => (hits, more),
            Ended::Repeated => return Err(Anomaly::from_code(rtdb_index::errors::CORRUPT_SECTION, "Repeated ranked position")),
            Ended::TooLarge => return Err(exceeded()),
        };
        if room == Some(None) { return Err(exceeded()); }
        let resume = Self::finish_resume_cursor(self.cut, self.generation, self.ranking, &hits, stop, more);
        Ok(RankedPage { rows: hits.into_iter().map(|hit| (hit.row, hit.position.score)).collect(), resume, footprint: final_footprint, meta })
    }

    fn finish_resume_cursor(
        cut: Cut, generation: [u8; 32], ranking: [u8; 32], hits: &[Hit<Place, (Row, R)>], stop: Option<Place>, more: bool,
    ) -> Option<RankedCursor> {
        let resume = if more { hits.last().map(|hit| &hit.position) } else { stop.as_ref() };
        resume.map(|position| RankedCursor {
            cut,
            generation,
            ranking: position.binding(generation, ranking),
            position: (**position).clone(),
        })
    }

    /// The page of a read that inspected every posting ranked up to `cut` and none after it. Hits after the cut,
    /// staged ones included, wait for the next page, which resumes at the cut unless this page fills before it.
    pub fn finish_cut(self, cut: Option<RankedPosition>) -> Result<RankedPage<(Row, R)>> {
        self.finish_bounded(cut, None, None, 0)
    }

    pub fn finish(self) -> Result<RankedPage<(Row, R)>> {
        self.finish_bounded(None, None, None, 0)
    }
}

#[cfg(test)]
mod tests {
    use rtdb_value::error::public;
    use super::*;
    use rtdb_typed_model::{
        model::{ValidTime, Value},
        query::{
            checked_footprint_bytes, checked_projected_hit_bytes, checked_ranked_page_meta_bytes,
            ranked::{position_heap_bytes, MAX_RANKED_HITS}, Rank, RankedCursor, RankedPage, RankedPageMeta,
            RankedPosition, ReadFootprint, TextServed,
        },
        workspace::Workspace,
    };

    const GENERATION: [u8; 32] = [7; 32];
    const RANKING: [u8; 32] = [9; 32];

    fn row(place: &str, id: &str, valid_from: i64) -> Row {
        Row {
            key: rtdb_typed_model::model::PrimaryKey { prefix: place.as_bytes().to_vec(), suffix: id.as_bytes().to_vec() }, units: BTreeSet::new(),
            valid: ValidTime { from: valid_from, to: None }, expires: None, columns: Default::default(),
        }
    }

    /// What one owner shard holds under the pinned cut: the postings of its places, in the order it scans them.
    type Owner = Vec<(Row, F64)>;

    /// SHARD-v2 R34: two owners' postings feed one shared window; the order is the window's, never the feed's.
    fn page(feed: &[&Owner], after: Option<&RankedCursor>, limit: u32) -> RankedPage<(Row, ())> {
        let project = Projection::All;
        let footprint = ReadFootprint {
            table: TableName::new("app", "docs").unwrap(), partition_in: BTreeSet::new(), partition_prefixes: BTreeSet::new(),
            derived: None, text_statistics_partition_limit: false, text_scores_may_be_sampled: false, count_contributor_digest: None, aggregate_contributor_digest: None,
        };
        let mut window = RankedWindow::<()>::new(
            RankOrder::Fused, Cut::new([1; 16], 5), GENERATION, RANKING, after, &project, limit, footprint,
        ).unwrap();
        for owner in feed {
            for (row, score) in owner.iter() {
                window.add(row, &(), *score, &mut Workspace::unlimited()).unwrap();
            }
        }
        window.finish().unwrap()
    }

    #[test]
    fn a_ranked_cursor_resumes_after_the_row_version_before_the_ordinal() {
        let project = Projection::All;
        let row = row("p", "id", 0);
        let footprint = ReadFootprint {
            table: TableName::new("app", "docs").unwrap(), partition_in: BTreeSet::new(), partition_prefixes: BTreeSet::new(),
            derived: None, text_statistics_partition_limit: false, text_scores_may_be_sampled: false, count_contributor_digest: None, aggregate_contributor_digest: None,
        };
        let page = |after| {
            let mut window = RankedWindow::new(
                RankOrder::Ascending, Cut::new([1; 16], 9), GENERATION, RANKING, after, &project, 1, footprint.clone(),
            ).unwrap();
            window.add_version(&row, &9, F64(1.0), (Version(9), 2), &mut Workspace::unlimited()).unwrap();
            window.add_version(&row, &8, F64(1.0), (Version(8), 3), &mut Workspace::unlimited()).unwrap();
            window.finish().unwrap()
        };
        let first = page(None);
        assert_eq!(first.rows[0].0.1, 8);
        let cursor = first.resume.as_ref().unwrap();
        assert_eq!((cursor.position.version, cursor.position.ordinal), (Version(8), 3));
        let next = page(Some(cursor));
        assert_eq!(next.rows[0].0.1, 9);
        assert!(next.resume.is_none());
    }

    #[test]
    fn text_batches_match_full_hydration_through_holes_ties_and_refill() {
        let project = Projection::All;
        let footprint = ReadFootprint {
            table: TableName::new("app", "docs").unwrap(), partition_in: BTreeSet::new(), partition_prefixes: BTreeSet::new(),
            derived: None, text_statistics_partition_limit: false, text_scores_may_be_sampled: false, count_contributor_digest: None, aggregate_contributor_digest: None,
        };
        let rows = ["a", "b", "c", "d", "e"].map(|id| row("p", id, 0));
        let page = |after: Option<&RankedCursor>, scan: bool, hole: bool| {
            let mut window = RankedWindow::<()>::new(
                RankOrder::Descending, Cut::new([1; 16], 9), GENERATION, RANKING, after, &project, 1, footprint.clone(),
            ).unwrap();
            let mut fetched = 0;
            let (head, tail) = rows.split_at(window.first_batch_len(rows.len(), scan));
            for batch in [head, tail] {
                let selected: Vec<_> = batch.iter().filter(|row| {
                    scan || window.may_include_text(F64(1.0), &row.key.suffix, &row.key.prefix, None)
                }).collect();
                fetched += selected.len();
                for row in selected {
                    if hole && row.key.suffix.as_slice() == b"a" { continue; }
                    window.add(row, &(), F64(1.0), &mut Workspace::unlimited()).unwrap();
                }
            }
            (window.finish().unwrap(), fetched)
        };
        for hole in [false, true] {
            let mut cursor = None;
            loop {
                let (expected, _) = page(cursor.as_ref(), true, hole);
                let (actual, fetched) = page(cursor.as_ref(), false, hole);
                assert_eq!(actual, expected);
                if cursor.is_none() { assert_eq!(fetched, if hole { 5 } else { 2 }); }
                cursor = actual.resume;
                if cursor.is_none() { break; }
            }
        }
    }

    #[test]
    fn text_refill_keeps_unresolved_origin_ties_and_replay_consumes_the_logical_slice() {
        let project = Projection::All;
        let footprint = ReadFootprint {
            table: TableName::new("app", "docs").unwrap(), partition_in: BTreeSet::new(), partition_prefixes: BTreeSet::new(),
            derived: None, text_statistics_partition_limit: false, text_scores_may_be_sampled: false, count_contributor_digest: None, aggregate_contributor_digest: None,
        };
        let position = RankedPosition {
            table: None, score: F64(2.0), cell: 0, key: rtdb_typed_model::model::PrimaryKey { prefix: b"p".to_vec(), suffix: b"id".to_vec() },
            version: Version(7), ordinal: 1, valid_from: 5,
        };
        let cursor = RankedCursor {
            cut: Cut::new([1; 16], 9), generation: GENERATION, ranking: position.binding(GENERATION, RANKING), position,
        };
        let captured = RankedWindow::<()>::new(
            RankOrder::Descending, cursor.cut, GENERATION, RANKING, Some(&cursor), &project, 1, footprint.clone(),
        ).unwrap();
        let replay = |valid| RankedWindow::<()>::replay(
            RankOrder::Descending, cursor.cut, Some(&cursor), &project, 1, footprint.clone(), valid,
        );
        let slices = replay(rtdb_typed_model::filter::ValidSelect::All);
        let point = replay(rtdb_typed_model::filter::ValidSelect::At(6));
        let admits = |w: &RankedWindow<'_, ()>, start| w.may_include_text(F64(2.0), b"id", b"p", start);
        assert!(admits(&captured, None) && admits(&slices, None));
        assert!(!admits(&captured, Some(4)) && admits(&captured, Some(5)));
        assert!(!admits(&slices, Some(5)) && admits(&slices, Some(6)));
        assert!(!admits(&point, Some(6)));
        assert!(point.may_include_text(F64(2.0), b"id", b"q", Some(4)));
        assert!(!point.may_include_text(F64(3.0), b"id", b"q", Some(4)));

        let mut tied = captured;
        let mut budget = Workspace::unlimited();
        for start in [9, 12, 6] {
            tied.add_version(&row("p", "id", start), &(), F64(2.0), (Version(8), 0), &mut budget).unwrap();
        }
        assert_eq!(tied.page_boundary().unwrap().valid_from, 9);
        assert!(!tied.beyond_page(F64(2.0), b"id", b"p"));
        let page = tied.finish().unwrap();
        assert_eq!(page.rows[0].0.0.valid.from, 6);
        assert_eq!(page.resume.unwrap().position.valid_from, 6);
    }

    #[test]
    fn a_region_page_orders_and_resumes_by_cell_before_id() {
        let project = Projection::All;
        let footprint = ReadFootprint {
            table: TableName::new("app", "docs").unwrap(), partition_in: BTreeSet::new(), partition_prefixes: BTreeSet::new(),
            derived: None, text_statistics_partition_limit: false, text_scores_may_be_sampled: false, count_contributor_digest: None, aggregate_contributor_digest: None,
        };
        let hits = [("a", 9), ("b", 3), ("c", 3)].map(|(id, cell)| (row("p", id, 0), Rank { score: F64(0.0), cell }));
        let page = |after: Option<&RankedCursor>| {
            let mut window = RankedWindow::new(
                RankOrder::Spatial, Cut::new([1; 16], 9), GENERATION, RANKING, after, &project, 1, footprint.clone(),
            ).unwrap();
            for (row, rank) in &hits { window.add(row, &(), *rank, &mut Workspace::unlimited()).unwrap(); }
            assert!(window.beyond_page(Rank { score: F64(0.0), cell: 10 }, b"a", b"p") || after.is_some());
            window.finish().unwrap()
        };
        let mut after = None;
        for (id, cell) in [("b", Some(3)), ("c", Some(3)), ("a", None)] {
            let next = page(after.as_ref());
            assert_eq!(next.rows[0].0.0.key.suffix, id.as_bytes());
            assert_eq!(next.resume.as_ref().map(|cursor| cursor.position.cell), cell);
            after = next.resume;
        }
    }

    #[test]
    fn a_region_page_cut_by_its_work_bound_holds_only_hits_up_to_the_cut() {
        let project = Projection::All;
        let footprint = ReadFootprint {
            table: TableName::new("app", "docs").unwrap(), partition_in: BTreeSet::new(), partition_prefixes: BTreeSet::new(),
            derived: None, text_statistics_partition_limit: false, text_scores_may_be_sampled: false, count_contributor_digest: None, aggregate_contributor_digest: None,
        };
        let cut = |cell: u64, id: &str| RankedPosition {
            table: None, score: F64(0.0), cell, key: rtdb_typed_model::model::PrimaryKey { prefix: b"p".to_vec(), suffix: id.as_bytes().to_vec() },
            version: Version(u64::MAX), ordinal: u64::MAX, valid_from: i64::MAX,
        };
        // A staged hit at cell 9 ranks after the cut and waits for the next page.
        let hits = [("a", 2), ("b", 4), ("staged", 9)].map(|(id, cell)| (row("p", id, 0), Rank { score: F64(0.0), cell }));
        let page = |limit: u32, at: RankedPosition, after: Option<&RankedCursor>| {
            let mut window = RankedWindow::new(
                RankOrder::Spatial, Cut::new([1; 16], 9), GENERATION, RANKING, after, &project, limit, footprint.clone(),
            ).unwrap();
            for (row, rank) in &hits { window.add(row, &(), *rank, &mut Workspace::unlimited()).unwrap(); }
            window.finish_cut(Some(at)).unwrap()
        };
        let first = page(10, cut(5, "x"), None);
        assert_eq!(first.rows.iter().map(|((row, _), _)| row.key.suffix.clone()).collect::<Vec<_>>(), [b"a".to_vec(), b"b".to_vec()]);
        let resume = first.resume.unwrap();
        assert_eq!((resume.position.cell, resume.position.key.suffix.as_slice()), (5, &b"x"[..]));
        // The next page starts after the cut, whatever the version of the entry it names.
        let next = page(10, cut(9, "z"), Some(&resume));
        assert_eq!(next.rows.iter().map(|((row, _), _)| row.key.suffix.clone()).collect::<Vec<_>>(), [b"staged".to_vec()]);
        // A page that fills before its cut resumes at its last hit.
        let full = page(1, cut(5, "x"), None);
        assert_eq!(full.rows.len(), 1);
        assert_eq!(full.resume.unwrap().position.key.suffix, b"a");
        // An empty cut page still names where the read stopped.
        let empty = page(10, cut(1, "a"), None);
        assert!(empty.rows.is_empty() && empty.resume.is_some_and(|cursor| cursor.position.cell == 1));
    }

    #[test]
    fn spatial_work_cut_decides_whether_an_oversized_staged_hit_requires_progress() {
        let project = Projection::All;
        let footprint = ReadFootprint::from(&Predicate {
            table: TableName::new("app", "docs").unwrap(), partition_in: [b"p".to_vec()].into(), partition_prefixes: Default::default(),
            valid: rtdb_typed_model::filter::ValidSelect::All, filter: None,
        });
        let mut oversized = row("p", "id", 1);
        oversized.columns.insert("body".into(), Value::Utf8("x".repeat(32 << 10)));
        let rank = Rank { score: F64(0.0), cell: 7 };
        let page = |id: &str| {
            let mut window = RankedWindow::new(
                RankOrder::Spatial, Cut::new([1; 16], 9), GENERATION, RANKING, None, &project, 2, footprint.clone(),
            ).unwrap().with_max_page_bytes(Some(4096));
            window.add(&oversized, &(), rank, &mut Workspace::default()).unwrap();
            let stop = window.position(None, &row("p", id, i64::MAX), rank, (Version(u64::MAX), u64::MAX));
            window.finish_bounded(Some(stop), None, None, 0)
        };
        let before = page("a").unwrap();
        assert!(before.rows.is_empty());
        assert_eq!(before.resume.unwrap().position.key.suffix, b"a");
        assert_eq!(page("z").unwrap_err().code, rtdb_typed_model::errors::READ_PAGE_BYTES);
    }

    #[test]
    fn a_spatial_page_holds_up_to_the_answer_limit_and_a_ranking_128_hits() {
        let project = Projection::All;
        let footprint = ReadFootprint {
            table: TableName::new("app", "docs").unwrap(), partition_in: BTreeSet::new(), partition_prefixes: BTreeSet::new(),
            derived: None, text_statistics_partition_limit: false, text_scores_may_be_sampled: false, count_contributor_digest: None, aggregate_contributor_digest: None,
        };
        let rows: Vec<_> = (0..300).map(|n| row("p", &format!("{n:04}"), 0)).collect();
        for (order, kept) in [(RankOrder::Spatial, 300), (RankOrder::Ascending, MAX_RANKED_HITS)] {
            let mut window = RankedWindow::new(
                order, Cut::new([1; 16], 9), GENERATION, RANKING, None, &project, 400, footprint.clone(),
            ).unwrap();
            for row in &rows { window.add(row, &(), F64(0.0), &mut Workspace::unlimited()).unwrap(); }
            assert_eq!(window.finish().unwrap().rows.len(), kept);
        }
    }

    /// However many candidates rank, the budget holds the page, one excluded key and one copy in hand.
    #[test]
    fn a_ranked_page_is_charged_by_its_kept_hits_and_never_by_an_unprojected_column() {
        let wide = |n: u32, project: &Projection| {
            let mut hit = row("p", &format!("{n:04}"), 0);
            hit.columns = [("body".to_string(), Value::Utf8("b".repeat(64 << 10)))].into();
            let held = project.held_bytes(&hit);
            (hit, held as u64)
        };
        let footprint = || ReadFootprint::from(&Predicate {
            table: TableName::new("app", "docs").unwrap(), partition_in: [b"p".to_vec()].into(), partition_prefixes: Default::default(),
            valid: rtdb_typed_model::filter::ValidSelect::All, filter: None,
        });
        for (project, body) in [(Projection::All, true), (Projection::Columns(Default::default()), false)] {
            let mut window = RankedWindow::new(
                RankOrder::Ascending, Cut::new([1; 16], 9), GENERATION, RANKING, None, &project, 2, footprint(),
            ).unwrap();
            let mut state = Workspace::default();
            // Each better than the last, so each evicts.
            for n in (0..40).rev() {
                window.add(&wide(n, &project).0, &(), F64(f64::from(n)), &mut state).unwrap();
            }
            let held = state.charged();
            let key = window.page_boundary().unwrap();
            let hit = (held - position_heap_bytes(None, &key.key.suffix, &key.key.prefix)) / 2;
            assert_eq!(state.peak() - held, hit);
            assert_eq!(held > 2 * (64 << 10), body);
            // A worse candidate is neither copied nor charged.
            window.add(&wide(50, &project).0, &(), F64(50.0), &mut state).unwrap();
            assert_eq!((state.charged(), state.peak()), (held, held + hit));
            assert_eq!(window.finish().unwrap().rows.len(), 2);
        }
        let mut window = RankedWindow::new(
            RankOrder::Ascending, Cut::new([1; 16], 9), GENERATION, RANKING, None, &Projection::All, 2, footprint(),
        ).unwrap();
        let mut state = Workspace::new(32 << 10);
        assert!(window.add(&wide(1, &Projection::All).0, &(), F64(1.0), &mut state).is_err());
        assert_eq!(state.charged(), 0);
    }

    #[test]
    fn a_full_component_needs_a_visible_lookahead_to_report_truncation() {
        let project = Projection::All;
        for count in [128, 129] {
            let footprint = ReadFootprint {
                table: TableName::new("app", "docs").unwrap(), partition_in: BTreeSet::new(), partition_prefixes: BTreeSet::new(),
                derived: None, text_statistics_partition_limit: false, text_scores_may_be_sampled: false, count_contributor_digest: None, aggregate_contributor_digest: None,
            };
            let mut window = RankedWindow::new(
                RankOrder::Descending, Cut::new([1; 16], 9), GENERATION, RANKING, None, &project,
                rtdb_typed_model::query::MAX_FUSE_WINDOW, footprint,
            ).unwrap();
            for n in 0..count { window.add(&row("p", &format!("{n:04}"), 0), &(), F64(1.0), &mut Workspace::unlimited()).unwrap(); }
            let page = window.finish().unwrap();
            assert_eq!(page.rows.len(), 128);
            assert_eq!(page.resume.is_some(), count == 129);
        }
    }

    #[test]
    fn terminal_image_fits_without_a_cursor_but_the_same_prefix_with_a_successor_refuses() {
        let footprint = ReadFootprint::from(&Predicate {
            table: TableName::new("app", "docs").unwrap(), partition_in: [b"p".to_vec()].into(), partition_prefixes: Default::default(),
            valid: rtdb_typed_model::filter::ValidSelect::All, filter: None,
        });
        let project = Projection::All;
        let first = row("p", "a", 0);
        let mut last = row("p", "b", 0);
        last.columns.insert("body".into(), Value::Utf8("x".repeat(32 << 10)));
        let cap = checked_footprint_bytes(&footprint).unwrap() + checked_projected_hit_bytes(&first, &project).unwrap();
        for order in [RankOrder::Ascending, RankOrder::Descending, RankOrder::Spatial] {
            for hits in [vec![&first], vec![&first, &last], vec![&last, &first]] {
                let mut window = RankedWindow::new(
                    order, Cut::new([1; 16], 9), GENERATION, RANKING, None, &project, 1, footprint.clone(),
                ).unwrap().with_max_page_bytes(Some(cap));
                let mut budget = Workspace::unlimited();
                for hit in &hits { window.add(hit, &(), F64(1.0), &mut budget).unwrap(); }
                let page = window.finish_bounded(None, None, None, 0);
                if hits.len() == 1 {
                    let page = page.unwrap();
                    assert_eq!(page.rows[0].0.0, first);
                    assert!(page.resume.is_none());
                } else {
                    assert_eq!(page.unwrap_err().code, rtdb_typed_model::errors::READ_PAGE_BYTES);
                }
            }
        }
    }

    #[test]
    fn count_exclusion_admits_only_the_key_and_refusal_preserves_the_prior_boundary() {
        let project = Projection::All;
        let footprint = ReadFootprint::from(&Predicate {
            table: TableName::new("app", "docs").unwrap(), partition_in: [b"p".to_vec()].into(), partition_prefixes: Default::default(),
            valid: rtdb_typed_model::filter::ValidSelect::All, filter: None,
        });
        let mut window = RankedWindow::new(
            RankOrder::Ascending, Cut::new([1; 16], 9), GENERATION, RANKING, None, &project, 1, footprint,
        ).unwrap();
        let mut budget = Workspace::default();
        window.add(&row("p", "a", 0), &(), F64(0.0), &mut budget).unwrap();
        let held = budget.charged();
        *budget.ceiling() = Some(held + 2);
        let mut last = row("p", "z", 0);
        last.columns.insert("body".into(), Value::Utf8("x".repeat(32 << 10)));
        window.add(&last, &(), F64(0.0), &mut budget).unwrap();
        assert_eq!(budget.charged(), held + 2);
        assert!(window.add(&row("p", "b", 0), &(), F64(0.0), &mut budget).is_err());
        assert_eq!(window.page_boundary().unwrap().key.suffix, b"z");
        assert_eq!(budget.charged(), held + 2);
    }

    #[test]
    fn count_lookahead_tightens_a_byte_cutoff_but_keeps_equal_prefixes() {
        let project = Projection::All;
        let footprint = ReadFootprint::from(&Predicate {
            table: TableName::new("app", "docs").unwrap(), partition_in: [b"p".to_vec()].into(), partition_prefixes: Default::default(),
            valid: rtdb_typed_model::filter::ValidSelect::All, filter: None,
        });
        for order in [RankOrder::Ascending, RankOrder::Descending, RankOrder::Spatial] {
            let mut window = RankedWindow::new(
                order, Cut::new([1; 16], 9), GENERATION, RANKING, None, &project, 1, footprint.clone(),
            ).unwrap().with_max_page_bytes(Some(16 << 10));
            let mut budget = Workspace::unlimited();
            let score = F64(1.0);
            let mut large = row("p", "d", 0);
            large.columns.insert("body".into(), Value::Utf8("x".repeat(32 << 10)));
            window.add(&large, &(), score, &mut budget).unwrap();
            assert!(!window.beyond_page(score, b"d", b"p"));
            assert!(window.beyond_page(score, b"e", b"p"));
            for id in ["c", "b", "a"] {
                window.add(&row("p", id, 0), &(), score, &mut budget).unwrap();
            }
            assert!(window.beyond_page(score, b"c", b"p"));
            assert!(!window.beyond_page(score, b"b", b"p"));
            assert_eq!(window.page_boundary().unwrap().key.suffix, b"b");
            let page = window.finish_bounded(None, None, None, 0).unwrap();
            assert_eq!(page.rows[0].0.0.key.suffix, b"a");
            assert_eq!(page.resume.unwrap().position.key.suffix, b"a");
        }
    }

    #[test]
    fn oversized_and_cumulative_byte_exclusions_keep_the_earliest_tied_position() {
        let project = Projection::All;
        let footprint = ReadFootprint::from(&Predicate {
            table: TableName::new("app", "docs").unwrap(), partition_in: [b"p".to_vec()].into(), partition_prefixes: Default::default(),
            valid: rtdb_typed_model::filter::ValidSelect::All, filter: None,
        });
        for ids in [["d", "b", "a"], ["b", "a", "d"], ["a", "d", "b"]] {
            let mut window = RankedWindow::new(
                RankOrder::Descending, Cut::new([1; 16], 9), GENERATION, RANKING, None, &project, 3, footprint.clone(),
            ).unwrap().with_max_page_bytes(Some(16 << 10));
            let mut budget = Workspace::unlimited();
            for id in ids {
                let mut hit = row("p", id, 0);
                let bytes = if id == "d" { 32 << 10 } else { 9 << 10 };
                hit.columns.insert("body".into(), Value::Utf8("x".repeat(bytes)));
                window.add(&hit, &(), F64(1.0), &mut budget).unwrap();
            }
            assert_eq!(window.page_boundary().unwrap().key.suffix, b"b");
            let page = window.finish_bounded(None, None, None, 0).unwrap();
            assert_eq!(page.rows.len(), 1);
            assert_eq!(page.resume.unwrap().position.key.suffix, b"a");
        }
    }

    #[test]
    fn rank_page_and_exact_resume_share_the_operator_tie_order() {
        let project = Projection::All;
        let footprint = ReadFootprint {
            table: TableName::new("app", "docs").unwrap(), partition_in: BTreeSet::new(), partition_prefixes: BTreeSet::new(),
            derived: None, text_statistics_partition_limit: false, text_scores_may_be_sampled: false, count_contributor_digest: None, aggregate_contributor_digest: None,
        };
        let early = row("p", "id", 1);
        let late = row("p", "id", 2);
        let page = |order, after: Option<&RankedCursor>| {
            let mut window = RankedWindow::new(
                order, Cut::new([1; 16], 9), GENERATION, RANKING, after, &project, 1, footprint.clone(),
            ).unwrap();
            window.add_version(&late, &(), F64(1.0), (Version(8), 0), &mut Workspace::unlimited()).unwrap();
            window.add_version(&early, &(), F64(1.0), (Version(9), 0), &mut Workspace::unlimited()).unwrap();
            window.finish().unwrap()
        };
        for (order, starts) in [(RankOrder::Ascending, [1, 2]), (RankOrder::Descending, [1, 2]), (RankOrder::Spatial, [2, 1])] {
            let first = page(order, None);
            assert_eq!(first.rows[0].0.0.valid.from, starts[0]);
            let second = page(order, Some(first.resume.as_ref().unwrap()));
            assert_eq!(second.rows[0].0.0.valid.from, starts[1]);
            assert!(second.resume.is_none());
        }
    }

    fn named(page: &RankedPage<(Row, ())>) -> Vec<(String, String, i64)> {
        page.rows.iter().map(|((row, ()), _)| (
            String::from_utf8(row.key.prefix.clone()).unwrap(), String::from_utf8(row.key.suffix.clone()).unwrap(), row.valid.from,
        )).collect()
    }

    fn owners() -> (Owner, Owner) {
        let tied = F64(1.0);
        let first = vec![(row("c", "y", 0), tied), (row("a", "x", 5), tied), (row("a", "x", 3), tied)];
        let second = vec![(row("b", "x", 0), tied), (row("b", "z", 0), F64(2.0)), (row("b", "w", 0), tied)];
        (first, second)
    }

    fn at(rows: &[(&str, &str, i64)]) -> Vec<(String, String, i64)> {
        rows.iter().map(|(place, id, valid)| (place.to_string(), id.to_string(), *valid)).collect()
    }

    #[test]
    fn a_fuse_merge_across_two_owners_orders_ties_by_place_then_id_then_valid_time() {
        let (first, second) = owners();
        let whole = at(&[("b", "z", 0), ("a", "x", 3), ("a", "x", 5), ("b", "w", 0), ("b", "x", 0), ("c", "y", 0)]);
        assert_eq!(named(&page(&[&first, &second], None, 6)), whole, "descending score, then place, row id and valid-time start");
        assert_eq!(named(&page(&[&second, &first], None, 6)), whole, "the order never depends on which owner is merged first");
    }

    #[test]
    fn a_fuse_cursor_resumes_across_both_owners_without_a_repeat_or_a_gap() {
        let (first, second) = owners();
        let one = page(&[&first, &second], None, 3);
        assert_eq!(named(&one), at(&[("b", "z", 0), ("a", "x", 3), ("a", "x", 5)]));
        let cursor = one.resume.clone().expect("rows remain on both owners");
        assert_eq!((cursor.generation, cursor.ranking), (GENERATION, cursor.position.binding(GENERATION, RANKING)), "the cursor binds both component ranks");
        assert_eq!(
            (cursor.position.key.prefix.as_slice(), cursor.position.key.suffix.as_slice(), cursor.position.valid_from),
            (b"a".as_slice(), b"x".as_slice(), 5),
        );
        let two = page(&[&second, &first], Some(&cursor), 3);
        assert_eq!(named(&two), at(&[("b", "w", 0), ("b", "x", 0), ("c", "y", 0)]));
        assert!(two.resume.is_none(), "the last page names no cursor");
    }

    #[test]
    fn a_fuse_cursor_breaks_equal_scores_by_table_before_place() {
        let alpha = TableName::new("app", "alpha").unwrap();
        let omega = TableName::new("app", "omega").unwrap();
        let footprint = ReadFootprint {
            table: alpha.clone(), partition_in: BTreeSet::new(), partition_prefixes: BTreeSet::new(), derived: None,
            text_statistics_partition_limit: false, text_scores_may_be_sampled: false, count_contributor_digest: None, aggregate_contributor_digest: None,
        };
        let project = Projection::All;
        let page = |after| {
            let mut window = RankedWindow::new(
                RankOrder::Fused, Cut::new([1; 16], 5), GENERATION, RANKING, after, &project, 1, footprint.clone(),
            ).unwrap();
            for (table, place) in [(&omega, "a"), (&omega, "z"), (&alpha, "z")] {
                window.add_fused(table, &row(place, "event", 0), table, F64(1.0), &project, |_| false, &mut Workspace::unlimited()).unwrap();
            }
            window.finish().unwrap()
        };
        let first = page(None);
        assert_eq!(first.rows[0].0.1, &alpha);
        let cursor = first.resume.as_ref().unwrap();
        assert_eq!(cursor.position.table.as_ref(), Some(&alpha));
        let second = page(Some(cursor));
        assert_eq!(second.rows[0].0.1, &omega);
        assert_eq!(second.rows[0].0.0.key.prefix.as_slice(), b"a");
        let third = page(second.resume.as_ref());
        assert_eq!(third.rows[0].0.1, &omega);
        assert_eq!(third.rows[0].0.0.key.prefix.as_slice(), b"z");
        assert!(third.resume.is_none());
    }

    #[test]
    fn ranked_replay_excludes_a_cursor_row_rewritten_at_a_later_physical_origin() {
        let footprint = ReadFootprint {
            table: TableName::new("app", "docs").unwrap(), partition_in: BTreeSet::new(), partition_prefixes: BTreeSet::new(), derived: None,
            text_statistics_partition_limit: false, text_scores_may_be_sampled: false, count_contributor_digest: None, aggregate_contributor_digest: None,
        };
        let project = Projection::All;
        let cut = Cut::new([1; 16], 9);
        let boundary = row("p", "event", 30);
        let cases = [
            (RankOrder::Spatial, row("p", "next", 0)),
            (RankOrder::Ascending, row("p", "event", 40)),
            (RankOrder::Descending, row("p", "event", 40)),
        ];
        for (order, next) in cases {
            let score = F64(1.0);
            let mut first = RankedWindow::new(order, cut, GENERATION, RANKING, None, &project, 1, footprint.clone()).unwrap();
            first.add_version(&next, &(), score, (Version(2), 1), &mut Workspace::unlimited()).unwrap();
            first.add_version(&boundary, &(), score, (Version(3), 1), &mut Workspace::unlimited()).unwrap();
            let first = first.finish().unwrap();
            assert_eq!(first.rows[0].0.0, boundary);
            let cursor = first.resume.as_ref().unwrap();

            let mut replay = RankedWindow::replay(
                order, cut, Some(cursor), &project, 1, footprint.clone(), rtdb_typed_model::filter::ValidSelect::All,
            );
            replay.add_version(&boundary, &(), score, (Version(9), 2), &mut Workspace::unlimited()).unwrap();
            replay.add_version(&next, &(), score, (Version(2), 1), &mut Workspace::unlimited()).unwrap();
            let replay = replay.finish().unwrap();
            assert_eq!(replay.rows, [((next, ()), score)]);
            assert!(replay.resume.is_none());
        }
    }

    #[test]
    fn a_ranked_cursor_distinguishes_staleness_from_a_different_database_or_ranking() {

        let (first, second) = owners();
        let page = page(&[&first, &second], None, 1);
        let cursor = page.resume.unwrap();
        let project = Projection::All;
        let check = |cut, generation, ranking| RankedWindow::<()>::new(
            RankOrder::Fused, cut, generation, ranking, Some(&cursor), &project, 1, page.footprint.clone(),
        ).err().unwrap().code.public_code();
        let stale = Kind::Conflict(ConflictKind::RankedContinuationStale).code();
        let invalid = public::INVALID_PREDICATE.code();
        assert_eq!(check(Cut::new([1; 16], 6), GENERATION, RANKING), stale);
        assert_eq!(check(cursor.cut, [8; 32], RANKING), stale);
        assert_eq!(check(Cut::new([2; 16], 5), GENERATION, RANKING), invalid);
        assert_eq!(check(cursor.cut, GENERATION, [10; 32]), invalid);
    }

    #[test]
    fn a_ranked_window_rejects_an_indivisible_oversized_first_hit_before_copying_it() {
        let project = Projection::All;
        let footprint = ReadFootprint {
            table: TableName::new("app", "docs").unwrap(), partition_in: [b"p".to_vec()].into(), partition_prefixes: BTreeSet::new(),
            derived: None, text_statistics_partition_limit: false, text_scores_may_be_sampled: false, count_contributor_digest: None, aggregate_contributor_digest: None,
        };
        let mut huge = row("p", "rank1", 0);
        huge.columns = [("body".to_string(), Value::Utf8("x".repeat(128 << 10)))].into();
        let mut tiny = row("p", "rank2", 0);
        tiny.columns = [("body".to_string(), Value::Utf8("small".into()))].into();

        // Even if the smaller rank-2 row arrives first, rank-1 (oversized) must NOT be skipped,
        // and the oversized row payload is never copied into the scan Workspace budget.
        let cap = 16 << 10;
        let mut state = Workspace::default();
        let mut window = RankedWindow::<()>::new(
            RankOrder::Ascending, Cut::new([1; 16], 9), GENERATION, RANKING, None, &project, 8, footprint.clone(),
        ).unwrap().with_max_page_bytes(Some(cap));
        window.add(&tiny, &(), F64(2.0), &mut state).unwrap();
        let peak_after_tiny = state.peak();
        window.add(&huge, &(), F64(1.0), &mut state).unwrap();
        let key_bytes = position_heap_bytes(None, &huge.key.suffix, &huge.key.prefix);
        assert_eq!(state.charged(), key_bytes, "only the excluded place and id remain");
        assert_eq!(state.peak(), peak_after_tiny + key_bytes, "only the position overlaps the retained image");
        let err = window.finish_bounded(None, None, None, 0).unwrap_err();
        assert_eq!(err.code, rtdb_typed_model::errors::READ_PAGE_BYTES);
        assert_eq!(err.context.get("max-page-bytes").and_then(|v| v.as_u64()), Some(cap));
    }

    #[test]
    fn a_ranked_window_under_max_page_bytes_returns_a_bounded_prefix_and_resumes_exactly() {
        let project = Projection::All;
        let footprint = ReadFootprint {
            table: TableName::new("app", "docs").unwrap(), partition_in: [b"p".to_vec()].into(), partition_prefixes: BTreeSet::new(),
            derived: None, text_statistics_partition_limit: false, text_scores_may_be_sampled: false, count_contributor_digest: None, aggregate_contributor_digest: None,
        };
        // Feed 10 rows in scrambled order over a large corpus; each row is ~4 KiB.
        let rows: Vec<_> = (0..10u32).map(|n| {
            let mut r = row("p", &format!("doc-{n:02}"), 0);
            r.columns = [("body".to_string(), Value::Utf8("a".repeat(4096)))].into();
            (r, F64(f64::from(n)))
        }).collect();
        let scrambled = [7, 2, 9, 0, 5, 1, 8, 3, 6, 4];
        // Budget allows ~2 rows plus cursor/footprint (~11 KiB).
        let cap = 11 * 1024;
        let mut collected = Vec::new();
        let mut after: Option<RankedCursor> = None;
        let mut pages = 0usize;
        loop {
            pages += 1;
            let mut state = Workspace::default();
            let mut window = RankedWindow::<()>::new(
                RankOrder::Ascending, Cut::new([1; 16], 9), GENERATION, RANKING, after.as_ref(), &project, 128, footprint.clone(),
            ).unwrap().with_max_page_bytes(Some(cap));
            for &idx in &scrambled {
                let (r, score) = &rows[idx];
                window.add(r, &(), *score, &mut state).unwrap();
            }
            let page = window.finish_bounded(None, None, None, 0).unwrap();
            assert!(!page.rows.is_empty());
            assert!(page.rows.len() <= 2);
            for ((r, ()), score) in page.rows {
                collected.push((r.key.suffix, score));
            }
            match page.resume {
                Some(cursor) => after = Some(cursor),
                None => break,
            }
        }
        assert!(pages >= 5, "small max_page_bytes must split into multiple byte-bounded pages");
        let expected: Vec<_> = rows.iter().map(|(r, s)| (r.key.suffix.clone(), *s)).collect();
        assert_eq!(collected, expected, "byte-bounded pagination must preserve exact rank order with zero gaps or duplicates");
    }

    #[test]
    fn oversized_earlier_slice_evicts_a_tied_image_in_either_arrival_order() {
        let project = Projection::All;
        let footprint = ReadFootprint::from(&Predicate {
            table: TableName::new("app", "docs").unwrap(), partition_in: [b"p".to_vec()].into(),
            partition_prefixes: Default::default(), valid: rtdb_typed_model::filter::ValidSelect::All, filter: None,
        });
        let mut early = row("p", "id", -1);
        early.valid.to = Some(0);
        early.columns.insert("body".into(), Value::Utf8("x".repeat(8192)));
        let late = row("p", "id", 0);
        for feed in [[&early, &late], [&late, &early]] {
            let mut window = RankedWindow::new(
                RankOrder::Descending, Cut::new([1; 16], 9), GENERATION, RANKING, None, &project, 2, footprint.clone(),
            ).unwrap().with_max_page_bytes(Some(4096));
            let mut budget = Workspace::unlimited();
            for hit in feed {
                window.add_version(hit, &(), F64(1.0), (Version(7), 3), &mut budget).unwrap();
            }
            assert!(window.page.held().is_empty());
            assert_eq!(window.page_boundary().unwrap().valid_from, -1);
            assert_eq!(window.finish_bounded(None, None, None, 0).unwrap_err().code, rtdb_typed_model::errors::READ_PAGE_BYTES);
        }
    }

    #[test]
    fn a_repeated_full_key_cannot_straddle_the_page_or_hide_under_late_charges() {
        let footprint = ReadFootprint::from(&Predicate {
            table: TableName::new("app", "docs").unwrap(), partition_in: [b"p".to_vec()].into(),
            partition_prefixes: Default::default(), valid: rtdb_typed_model::filter::ValidSelect::All, filter: None,
        });
        let hit = row("p", "a", 0);
        for limit in [1, 2] {
            let mut window = RankedWindow::new(RankOrder::Ascending, Cut::new([1; 16], 9),
                GENERATION, RANKING, None, &Projection::All, limit, footprint.clone()).unwrap();
            for _ in 0..2 {
                window.add(&hit, &(), F64(1.0), &mut Workspace::unlimited()).unwrap();
            }
            assert_eq!(window.finish().unwrap_err().code, rtdb_index::errors::CORRUPT_SECTION);
        }
    }

    #[test]
    fn invalid_scores_cannot_hide_behind_an_exclusion_and_side_overflow_refuses() {
        let project = Projection::All;
        let footprint = ReadFootprint::from(&Predicate {
            table: TableName::new("app", "docs").unwrap(), partition_in: [b"p".to_vec()].into(),
            partition_prefixes: Default::default(), valid: rtdb_typed_model::filter::ValidSelect::All, filter: None,
        });
        for order in [RankOrder::Ascending, RankOrder::Descending, RankOrder::Spatial] {
            let mut window = RankedWindow::new(
                order, Cut::new([1; 16], 9), GENERATION, RANKING, None, &project, 1, footprint.clone(),
            ).unwrap().with_max_page_bytes(Some(u64::MAX));
            let mut budget = Workspace::unlimited();
            for id in ["b", "a"] {
                window.add(&row("p", id, 0), &(), F64(0.0), &mut budget).unwrap();
            }
            for bad in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, -f64::MIN_POSITIVE] {
                assert!(window.add(&row("p", "z", 0), &(), F64(bad), &mut budget).is_err());
            }
            assert_eq!(window.page_boundary().unwrap().key.suffix, b"b");
            assert_eq!(window.finish_bounded(None, None, None, u64::MAX).unwrap_err().code,
                rtdb_typed_model::errors::READ_PAGE_BYTES);
        }
    }

    #[test]
    fn a_ranked_window_accounts_for_side_metadata_in_max_page_bytes() {
        let project = Projection::All;
        let footprint = ReadFootprint {
            table: TableName::new("app", "docs").unwrap(), partition_in: [b"p".to_vec()].into(), partition_prefixes: BTreeSet::new(),
            derived: None, text_statistics_partition_limit: false, text_scores_may_be_sampled: false, count_contributor_digest: None, aggregate_contributor_digest: None,
        };
        let meta = RankedPageMeta {
            index_version: RankedIndexVersion { table_generation: 1, projection_identity: [2; 32], router_generation: None },
            text_served: Some(TextServed {
                statistics: TextStatistics { documents: 100, length: 5000, frequencies: vec![10; 256] },
                mode: TextCorpusMode::Exact,
            }),
        };
        let meta_bytes = checked_ranked_page_meta_bytes(&meta).unwrap();
        let fp_bytes = checked_footprint_bytes(&footprint).unwrap();
        // A ceiling smaller than side metadata + one row must refuse READ_PAGE_BYTES cleanly.
        let tight_cap = meta_bytes + fp_bytes;
        let mut window = RankedWindow::<()>::new(
            RankOrder::Descending, Cut::new([1; 16], 9), GENERATION, RANKING, None, &project, 8, footprint.clone(),
        ).unwrap().with_max_page_bytes(Some(tight_cap));
        window.add(&row("p", "d1", 0), &(), F64(5.0), &mut Workspace::unlimited()).unwrap();
        let err = window.finish_bounded(None, Some(footprint), Some(meta), 0).unwrap_err();
        assert_eq!(err.code, rtdb_typed_model::errors::READ_PAGE_BYTES);
        assert_eq!(err.context.get("max-page-bytes").and_then(|v| v.as_u64()), Some(tight_cap));
    }
}
