use crate::summary_witness::SummaryWitness;
use std::{cmp::Ordering, collections::{BTreeSet, BinaryHeap}};

use rtdb_value::{
    coord::{Cut, Version},
    error::{Anomaly, ConflictKind, Kind, Result},
};
use serde::{Deserialize, Serialize};

use super::Projection;
use crate::{
    filter::Predicate,
    maintained::{RankedIndexVersion, TextCorpusMode, TextStatistics},
    model::{F64, MAX_ANSWER_ROWS, Row, TableName},
    read::Admission,
};

/// The most hits a text, vector or fused page holds. A spatial page holds up to the answer limit.
pub(super) const MAX_RANKED_HITS: usize = 128;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RankedPosition {
    pub table: Option<TableName>,
    pub score: F64,
    /// The leaf cell that orders a spatial region's hits, or zero.
    pub cell: u64,
    pub id: Vec<u8>,
    pub place: Vec<u8>,
    pub version: Version,
    pub ordinal: u64,
    pub valid_from: i64,
}

impl RankedPosition {
    fn rank(&self) -> Rank { Rank { score: self.score, cell: self.cell } }
}

/// What a hit ranks by before its identity: its score, then the leaf cell of a spatial region's hit.
/// Every hit of a region scores zero, so its cells keep the order of the index the region is read from.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Rank {
    pub score: F64,
    pub cell: u64,
}

impl From<F64> for Rank {
    fn from(score: F64) -> Self { Self { score, cell: 0 } }
}

/// A position bound to the ranked query and the admitted cut.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RankedCursor {
    pub cut: Cut,
    pub generation: [u8; 32],
    pub ranking: [u8; 32],
    pub position: RankedPosition,
}

impl RankedCursor {
    /// Validates the cursor against an exact cut at routing or evaluation.
    pub fn check_cut(&self, cut: Cut) -> Result<()> {
        check_ranked_cut(self.cut, cut)
    }
}

pub(crate) fn check_ranked_cut(offered: Cut, selected: Cut) -> Result<()> {
    if offered.database != selected.database {
        return Err(Anomaly::from_code(crate::errors::INVALID_PREDICATE, "The ranked cursor names another database"));
    }
    if offered != selected {
        return Err(stale("The ranked cursor names another cut"));
    }
    Ok(())
}

fn stale(message: &'static str) -> Anomaly {
    Anomaly::from_code(Kind::Conflict(ConflictKind::RankedContinuationStale).code(), message)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReadFootprint<D = rtdb_index_witness::witness::DerivedFootprint<SummaryWitness>> {
    pub table: TableName,
    pub places: BTreeSet<Vec<u8>>,
    pub families: BTreeSet<Vec<u8>>,
    pub derived: Option<D>,
    pub text_statistics_partition_limit: bool,
    pub count_contributor_digest: Option<[u8; 32]>,
    pub aggregate_contributor_digest: Option<[u8; 32]>,
}

impl From<&Predicate> for ReadFootprint {
    fn from(predicate: &Predicate) -> Self {
        Self {
            table: predicate.table.clone(), places: predicate.places.clone(), families: predicate.families.clone(),
            derived: None, text_statistics_partition_limit: false, count_contributor_digest: None, aggregate_contributor_digest: None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Nearness {
    Exact,
    Approximate { recall: F64 },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct VectorServed {
    pub mode: Nearness,
    pub exact: bool,
    pub bound: F64,
    pub examined: u64,
    /// Examined candidates the read's distance ceiling excluded before ranking. Each is also counted in `examined`.
    pub beyond: u64,
}

/// Disclosure-safe baseline corpus metadata for an exact pattern-free text read on an
/// unrestricted, non-visibility-labeled, atemporal, non-expiring, committed table.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TextServed {
    pub statistics: TextStatistics,
    pub mode: TextCorpusMode,
}

/// Disclosure-safe baseline metadata emitted by native RTDB exact ranked reads
/// (`Shape::Spatial`, exact `Shape::Vector`, exact pattern-free `Shape::Text`) when
/// unrestricted, non-visibility-labeled, atemporal, non-expiring, committed, and
/// non-membership-selected.
///
/// Always `None` on approximate reads, label-scoped / visibility-column tables,
/// bitemporal/expiring tables, staged overlays, indexed place-set reads, and
/// pattern text queries so protected or hidden corpus metadata is never disclosed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RankedPageMeta {
    pub index_version: RankedIndexVersion,
    pub text_served: Option<TextServed>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RankedPage<R, D = rtdb_index_witness::witness::DerivedFootprint<SummaryWitness>> {
    pub rows: Vec<(R, F64)>,
    pub resume: Option<RankedCursor>,
    pub footprint: ReadFootprint<D>,
    pub meta: Option<RankedPageMeta>,
}

#[derive(Clone, Copy)]
pub(super) enum RankOrder {
    Ascending,
    Descending,
    Fused,
    Spatial,
}

impl RankOrder {
    fn compare_prefix(self, score: Rank, table: Option<&TableName>, id: &[u8], place: &[u8], other: &RankedPosition) -> Ordering {
        let other_id = other.id.as_slice();
        let other_place = other.place.as_slice();
        match self {
            Self::Ascending | Self::Spatial => (score, id, place).cmp(&(other.rank(), other_id, other_place)),
            Self::Descending => other.score.cmp(&score.score)
                .then_with(|| (id, place).cmp(&(other_id, other_place))),
            Self::Fused => other.score.cmp(&score.score)
                .then_with(|| (table, place, id).cmp(&(other.table.as_ref(), other_place, other_id))),
        }
    }

    fn compare_suffix(self, version: Version, ordinal: u64, valid_from: i64, other: &RankedPosition) -> Ordering {
        match self {
            Self::Ascending | Self::Descending => (valid_from, version, ordinal)
                .cmp(&(other.valid_from, other.version, other.ordinal)),
            Self::Spatial => (version, ordinal, valid_from).cmp(&(other.version, other.ordinal, other.valid_from)),
            Self::Fused => valid_from.cmp(&other.valid_from),
        }
    }

    fn compare_position(
        self, score: Rank, table: Option<&TableName>, (id, place): (&[u8], &[u8]),
        (version, ordinal, valid_from): (Version, u64, i64), other: &RankedPosition,
    ) -> Ordering {
        self.compare_prefix(score, table, id, place, other)
            .then_with(|| self.compare_suffix(version, ordinal, valid_from, other))
    }
}

struct Scored<R> {
    /// What this hit charged, returned when a better one evicts it.
    bytes: u64,
    order: RankOrder,
    position: RankedPosition,
    row: R,
}

impl<R> Ord for Scored<R> {
    fn cmp(&self, other: &Self) -> Ordering {
        let left = &self.position;
        let right = &other.position;
        self.order.compare_position(
            left.rank(), left.table.as_ref(), (&left.id, &left.place), (left.version, left.ordinal, left.valid_from), right,
        )
    }
}

impl<R> PartialOrd for Scored<R> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> { Some(self.cmp(other)) }
}
impl<R> PartialEq for Scored<R> {
    fn eq(&self, other: &Self) -> bool { self.cmp(other).is_eq() }
}
impl<R> Eq for Scored<R> {}

/// The best page and one lookahead, held while the caller visits eligible rows.
pub struct RankedWindow<'q, R> {
    order: RankOrder,
    cut: Cut,
    generation: [u8; 32],
    ranking: [u8; 32],
    after: Option<After<'q>>,
    project: &'q Projection,
    limit: usize,
    footprint: ReadFootprint,
    best: BinaryHeap<Scored<(Row, R)>>,
}

enum After<'q> {
    Version(&'q RankedPosition),
    Row(&'q RankedPosition),
    Slice(&'q RankedPosition),
}

impl<'q> After<'q> {
    fn position(&self) -> &'q RankedPosition {
        match *self { Self::Version(position) | Self::Row(position) | Self::Slice(position) => position }
    }
}

impl<'q, R: Clone> RankedWindow<'q, R> {
    pub(super) fn new(
        order: RankOrder, cut: Cut, generation: [u8; 32], ranking: [u8; 32], after: Option<&'q RankedCursor>,
        project: &'q Projection, limit: u32, footprint: ReadFootprint,
    ) -> Result<Self> {
        if let Some(cursor) = after {
            cursor.check_cut(cut)?;
            if cursor.generation != generation {
                return Err(stale("The ranked cursor names another index generation"));
            }
            if cursor.ranking != ranking {
                return Err(Anomaly::from_code(crate::errors::INVALID_PREDICATE, "The ranked cursor no longer names this query, staged overlay and ranking"));
            }
        }
        Ok(Self::at_position(order, cut, generation, ranking, after.map(|cursor| After::Version(&cursor.position)), project, limit, footprint))
    }

    /// Replay text, vector and fused cursors by logical slice when the read can see several slices.
    pub(super) fn replay(
        order: RankOrder, cut: Cut, after: Option<&'q RankedCursor>, project: &'q Projection, limit: u32, footprint: ReadFootprint,
        valid: crate::filter::ValidSelect,
    ) -> Self {
        let after = after.map(|cursor| {
            if matches!(order, RankOrder::Spatial) || matches!(valid, crate::filter::ValidSelect::At(_)) {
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
    fn at_position(
        order: RankOrder, cut: Cut, generation: [u8; 32], ranking: [u8; 32], after: Option<After<'q>>,
        project: &'q Projection, limit: u32, footprint: ReadFootprint,
    ) -> Self {
        let most = if matches!(order, RankOrder::Spatial) { MAX_ANSWER_ROWS as usize } else { MAX_RANKED_HITS };
        Self {
            order, cut, generation, ranking, after, project,
            limit: if limit == 0 { most } else { (limit as usize).min(most) },
            footprint, best: BinaryHeap::new(),
        }
    }

    pub(super) fn page_size(&self) -> usize { self.limit }

    /// A coarse check used before hydrating a posting. Versions and valid-time slices resolve the remaining ties.
    pub fn may_include(&self, score: impl Into<Rank>, id: &[u8], place: &[u8]) -> bool {
        let score = score.into();
        self.after.as_ref().is_none_or(|after| !self.order.compare_prefix(score, None, id, place, after.position()).is_lt())
            && !self.beyond_page(score, id, place)
    }

    /// Whether this and every later posting in rank order are past the lookahead.
    pub fn beyond_page(&self, score: impl Into<Rank>, id: &[u8], place: &[u8]) -> bool {
        let score = score.into();
        self.best.len() > self.limit && self.best.peek().is_some_and(|worst| {
            self.order.compare_prefix(score, None, id, place, &worst.position).is_gt()
        })
    }

    pub fn add(&mut self, row: &Row, extra: &R, score: impl Into<Rank>, budget: &mut impl Admission) -> Result<()> {
        self.add_version(row, extra, score, (Version(0), 0), budget)
    }

    /// Keeps a copy of the row if it ranks within the page. The copy is charged before it is made, and the hit it
    /// evicts is returned after, so the budget holds the page and at most one hit more.
    pub(crate) fn add_version(
        &mut self, row: &Row, extra: &R, score: impl Into<Rank>, version: (Version, u64), budget: &mut impl Admission,
    ) -> Result<()> {
        let score = score.into();
        if !self.reaches(None, row, score, version) { return Ok(()); }
        // The heap at most triples its slots while it grows.
        let bytes = (3 * size_of::<Scored<(Row, R)>>()).saturating_add(row.id.len()).saturating_add(row.place.len())
            .saturating_add(self.project.held_bytes(row)) as u64;
        budget.charge(bytes)?;
        let position = self.position(None, row, score, version);
        if let Some(evicted) = self.keep(Scored { bytes, order: self.order, position, row: (self.project.copy(row), extra.clone()) }) {
            budget.release(evicted.bytes);
        }
        Ok(())
    }

    /// Moves an image the fusion already holds into the page, so nothing is charged.
    pub(super) fn add_fused(&mut self, table: &TableName, row: Row, extra: R, score: F64) {
        let version = (Version(0), 0);
        if !self.reaches(Some(table), &row, score.into(), version) { return; }
        let position = self.position(Some(table), &row, score.into(), version);
        self.keep(Scored { bytes: 0, order: self.order, position, row: (self.project.apply(row), extra) });
    }

    fn position(&self, table: Option<&TableName>, row: &Row, score: Rank, (version, ordinal): (Version, u64)) -> RankedPosition {
        RankedPosition { table: table.cloned(), score: score.score, cell: score.cell, id: row.id.clone(), place: row.place.clone(), version, ordinal, valid_from: row.valid.from }
    }

    /// Whether the row ranks after the cursor and within the page and its lookahead.
    fn reaches(&self, table: Option<&TableName>, row: &Row, score: Rank, (version, ordinal): (Version, u64)) -> bool {
        let compare = |position: &RankedPosition| self.order.compare_position(
            score, table, (&row.id, &row.place), (version, ordinal, row.valid.from), position,
        );
        self.after.as_ref().is_none_or(|after| {
            let order = match after {
                After::Version(position) => compare(position),
                After::Row(position) => self.order.compare_prefix(score, table, &row.id, &row.place, position),
                After::Slice(position) => self.order.compare_prefix(score, table, &row.id, &row.place, position)
                    .then_with(|| row.valid.from.cmp(&position.valid_from)),
            };
            order.is_gt()
        })
            && (self.best.len() <= self.limit || self.best.peek().is_none_or(|worst| compare(&worst.position).is_lt()))
    }

    /// Adds a hit that [`Self::reaches`] the page, and returns the one it evicts from a full page.
    fn keep(&mut self, scored: Scored<(Row, R)>) -> Option<Scored<(Row, R)>> {
        if self.best.len() > self.limit {
            return Some(std::mem::replace(&mut *self.best.peek_mut().expect("a full page has a lookahead"), scored));
        }
        self.best.push(scored);
        None
    }

    /// The rank of the lookahead: a candidate with a strictly worse one can change neither the page nor whether it resumes.
    pub(super) fn lookahead(&self) -> Option<Rank> {
        (self.best.len() > self.limit).then(|| self.best.peek().expect("a full page has a lookahead").position.rank())
    }

    pub(super) fn certifies_recall(&self, omitted_bound: f64, recall: f64) -> bool {
        let required = self.required_hits(recall);
        self.best.iter().filter(|hit| hit.position.score.0 < omitted_bound).take(required).count() >= required
    }

    /// An omitted-distance certificate must strictly exceed this score to certify the requested vector prefix.
    pub(super) fn required_distance_bound(&self, recall: f64) -> Option<f64> {
        let index = self.required_hits(recall).checked_sub(1)?;
        if self.best.len() <= index { return None; }
        let mut distances: Vec<_> = self.best.iter().map(|hit| hit.position.score).collect();
        let (_, distance, _) = distances.select_nth_unstable(index);
        Some(distance.0)
    }

    pub(super) fn required_hits(&self, recall: f64) -> usize { (recall * self.limit as f64).ceil() as usize }

    /// The page of a read that inspected every posting ranked up to `cut` and none after it. Hits after the cut,
    /// staged ones included, wait for the next page, which resumes at the cut unless this page fills before it.
    pub fn finish_cut(self, cut: Option<RankedPosition>) -> RankedPage<(Row, R)> {
        let Some(cut) = cut else { return self.finish() };
        let order = self.order;
        let mut best: Vec<_> = self.best.into_sorted_vec().into_iter().filter(|scored| {
            let position = &scored.position;
            !order.compare_position(
                position.rank(), position.table.as_ref(), (&position.id, &position.place),
                (position.version, position.ordinal, position.valid_from), &cut,
            ).is_gt()
        }).collect();
        let position = if best.len() > self.limit {
            best.truncate(self.limit);
            best.last().expect("a nonempty page").position.clone()
        } else {
            cut
        };
        RankedPage {
            rows: best.into_iter().map(|scored| (scored.row, scored.position.score)).collect(),
            resume: Some(RankedCursor { cut: self.cut, generation: self.generation, ranking: self.ranking, position }),
            footprint: self.footprint,
            meta: None,
        }
    }

    pub fn finish(self) -> RankedPage<(Row, R)> {
        let mut best = self.best.into_sorted_vec();
        let resume = if best.len() > self.limit {
            best.pop();
            Some(RankedCursor {
                cut: self.cut,
                generation: self.generation,
                ranking: self.ranking,
                position: best.last().expect("a nonempty page").position.clone(),
            })
        } else {
            None
        };
        RankedPage {
            rows: best.into_iter().map(|scored| (scored.row, scored.position.score)).collect(),
            resume,
            footprint: self.footprint,
            meta: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{model::{ValidTime, Value}, workspace::Workspace};

    const GENERATION: [u8; 32] = [7; 32];
    const RANKING: [u8; 32] = [9; 32];

    fn row(place: &str, id: &str, valid_from: i64) -> Row {
        Row {
            id: id.as_bytes().to_vec(), place: place.as_bytes().to_vec(), units: BTreeSet::new(),
            valid: ValidTime { from: valid_from, to: None }, expires: None, columns: Default::default(),
        }
    }

    /// What one owner shard holds under the pinned cut: the postings of its places, in the order it scans them.
    type Owner = Vec<(Row, F64)>;

    /// SHARD-v2 R34: two owners' postings feed one shared window; the order is the window's, never the feed's.
    fn page(feed: &[&Owner], after: Option<&RankedCursor>, limit: u32) -> RankedPage<(Row, ())> {
        let project = Projection::All;
        let footprint = ReadFootprint {
            table: TableName::new("app", "docs").unwrap(), places: BTreeSet::new(), families: BTreeSet::new(),
            derived: None, text_statistics_partition_limit: false, count_contributor_digest: None, aggregate_contributor_digest: None,
        };
        let mut window = RankedWindow::<()>::new(
            RankOrder::Fused, Cut::new([1; 16], 5), GENERATION, RANKING, after, &project, limit, footprint,
        ).unwrap();
        for owner in feed {
            for (row, score) in owner.iter() {
                window.add(row, &(), *score, &mut Workspace::unlimited()).unwrap();
            }
        }
        window.finish()
    }

    #[test]
    fn a_ranked_cursor_resumes_after_the_row_version_before_the_ordinal() {
        let project = Projection::All;
        let row = row("p", "id", 0);
        let footprint = ReadFootprint {
            table: TableName::new("app", "docs").unwrap(), places: BTreeSet::new(), families: BTreeSet::new(),
            derived: None, text_statistics_partition_limit: false, count_contributor_digest: None, aggregate_contributor_digest: None,
        };
        let page = |after| {
            let mut window = RankedWindow::new(
                RankOrder::Ascending, Cut::new([1; 16], 9), GENERATION, RANKING, after, &project, 1, footprint.clone(),
            ).unwrap();
            window.add_version(&row, &9, F64(1.0), (Version(9), 2), &mut Workspace::unlimited()).unwrap();
            window.add_version(&row, &8, F64(1.0), (Version(8), 3), &mut Workspace::unlimited()).unwrap();
            window.finish()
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
    fn a_region_page_orders_and_resumes_by_cell_before_id() {
        let project = Projection::All;
        let footprint = ReadFootprint {
            table: TableName::new("app", "docs").unwrap(), places: BTreeSet::new(), families: BTreeSet::new(),
            derived: None, text_statistics_partition_limit: false, count_contributor_digest: None, aggregate_contributor_digest: None,
        };
        let hits = [("a", 9), ("b", 3), ("c", 3)].map(|(id, cell)| (row("p", id, 0), Rank { score: F64(0.0), cell }));
        let page = |after: Option<&RankedCursor>| {
            let mut window = RankedWindow::new(
                RankOrder::Spatial, Cut::new([1; 16], 9), GENERATION, RANKING, after, &project, 1, footprint.clone(),
            ).unwrap();
            for (row, rank) in &hits { window.add(row, &(), *rank, &mut Workspace::unlimited()).unwrap(); }
            assert!(window.beyond_page(Rank { score: F64(0.0), cell: 10 }, b"a", b"p") || after.is_some());
            window.finish()
        };
        let mut after = None;
        for (id, cell) in [("b", Some(3)), ("c", Some(3)), ("a", None)] {
            let next = page(after.as_ref());
            assert_eq!(next.rows[0].0.0.id, id.as_bytes());
            assert_eq!(next.resume.as_ref().map(|cursor| cursor.position.cell), cell);
            after = next.resume;
        }
    }

    #[test]
    fn a_region_page_cut_by_its_work_bound_holds_only_hits_up_to_the_cut() {
        let project = Projection::All;
        let footprint = ReadFootprint {
            table: TableName::new("app", "docs").unwrap(), places: BTreeSet::new(), families: BTreeSet::new(),
            derived: None, text_statistics_partition_limit: false, count_contributor_digest: None, aggregate_contributor_digest: None,
        };
        let cut = |cell: u64, id: &str| RankedPosition {
            table: None, score: F64(0.0), cell, id: id.as_bytes().to_vec(), place: b"p".to_vec(),
            version: Version(u64::MAX), ordinal: u64::MAX, valid_from: i64::MAX,
        };
        // A staged hit at cell 9 ranks after the cut and waits for the next page.
        let hits = [("a", 2), ("b", 4), ("staged", 9)].map(|(id, cell)| (row("p", id, 0), Rank { score: F64(0.0), cell }));
        let page = |limit: u32, at: RankedPosition, after: Option<&RankedCursor>| {
            let mut window = RankedWindow::new(
                RankOrder::Spatial, Cut::new([1; 16], 9), GENERATION, RANKING, after, &project, limit, footprint.clone(),
            ).unwrap();
            for (row, rank) in &hits { window.add(row, &(), *rank, &mut Workspace::unlimited()).unwrap(); }
            window.finish_cut(Some(at))
        };
        let first = page(10, cut(5, "x"), None);
        assert_eq!(first.rows.iter().map(|((row, _), _)| row.id.clone()).collect::<Vec<_>>(), [b"a".to_vec(), b"b".to_vec()]);
        let resume = first.resume.unwrap();
        assert_eq!((resume.position.cell, resume.position.id.as_slice()), (5, &b"x"[..]));
        // The next page starts after the cut, whatever the version of the entry it names.
        let next = page(10, cut(9, "z"), Some(&resume));
        assert_eq!(next.rows.iter().map(|((row, _), _)| row.id.clone()).collect::<Vec<_>>(), [b"staged".to_vec()]);
        // A page that fills before its cut resumes at its last hit.
        let full = page(1, cut(5, "x"), None);
        assert_eq!(full.rows.len(), 1);
        assert_eq!(full.resume.unwrap().position.id, b"a");
        // An empty cut page still names where the read stopped.
        let empty = page(10, cut(1, "a"), None);
        assert!(empty.rows.is_empty() && empty.resume.is_some_and(|cursor| cursor.position.cell == 1));
    }

    #[test]
    fn a_spatial_page_holds_up_to_the_answer_limit_and_a_ranking_128_hits() {
        let project = Projection::All;
        let footprint = ReadFootprint {
            table: TableName::new("app", "docs").unwrap(), places: BTreeSet::new(), families: BTreeSet::new(),
            derived: None, text_statistics_partition_limit: false, count_contributor_digest: None, aggregate_contributor_digest: None,
        };
        let rows: Vec<_> = (0..300).map(|n| row("p", &format!("{n:04}"), 0)).collect();
        for (order, kept) in [(RankOrder::Spatial, 300), (RankOrder::Ascending, MAX_RANKED_HITS)] {
            let mut window = RankedWindow::new(
                order, Cut::new([1; 16], 9), GENERATION, RANKING, None, &project, 400, footprint.clone(),
            ).unwrap();
            for row in &rows { window.add(row, &(), F64(0.0), &mut Workspace::unlimited()).unwrap(); }
            assert_eq!(window.finish().rows.len(), kept);
        }
    }

    /// However many candidates rank, the budget holds the page, its lookahead and one copy in hand.
    #[test]
    fn a_ranked_page_is_charged_by_its_kept_hits_and_never_by_an_unprojected_column() {
        let wide = |n: u32, project: &Projection| {
            let mut hit = row("p", &format!("{n:04}"), 0);
            hit.columns = [("body".to_string(), Value::Utf8("b".repeat(64 << 10)))].into();
            let held = project.held_bytes(&hit);
            (hit, held as u64)
        };
        let footprint = || ReadFootprint::from(&Predicate {
            table: TableName::new("app", "docs").unwrap(), places: [b"p".to_vec()].into(), families: Default::default(),
            valid: crate::filter::ValidSelect::All, filter: None,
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
            assert_eq!(state.peak() - held, held / 3);
            assert_eq!(held > 3 * (64 << 10), body);
            // A worse candidate is neither copied nor charged.
            window.add(&wide(50, &project).0, &(), F64(50.0), &mut state).unwrap();
            assert_eq!((state.charged(), state.peak()), (held, held + held / 3));
            assert_eq!(window.finish().rows.len(), 2);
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
                table: TableName::new("app", "docs").unwrap(), places: BTreeSet::new(), families: BTreeSet::new(),
                derived: None, text_statistics_partition_limit: false, count_contributor_digest: None, aggregate_contributor_digest: None,
            };
            let mut window = RankedWindow::new(
                RankOrder::Descending, Cut::new([1; 16], 9), GENERATION, RANKING, None, &project,
                crate::query::MAX_FUSE_WINDOW, footprint,
            ).unwrap();
            for n in 0..count { window.add(&row("p", &format!("{n:04}"), 0), &(), F64(1.0), &mut Workspace::unlimited()).unwrap(); }
            let page = window.finish();
            assert_eq!(page.rows.len(), 128);
            assert_eq!(page.resume.is_some(), count == 129);
        }
    }

    #[test]
    fn rank_page_and_exact_resume_share_the_operator_tie_order() {
        let project = Projection::All;
        let footprint = ReadFootprint {
            table: TableName::new("app", "docs").unwrap(), places: BTreeSet::new(), families: BTreeSet::new(),
            derived: None, text_statistics_partition_limit: false, count_contributor_digest: None, aggregate_contributor_digest: None,
        };
        let early = row("p", "id", 1);
        let late = row("p", "id", 2);
        let page = |order, after: Option<&RankedCursor>| {
            let mut window = RankedWindow::new(
                order, Cut::new([1; 16], 9), GENERATION, RANKING, after, &project, 1, footprint.clone(),
            ).unwrap();
            window.add_version(&late, &(), F64(1.0), (Version(8), 0), &mut Workspace::unlimited()).unwrap();
            window.add_version(&early, &(), F64(1.0), (Version(9), 0), &mut Workspace::unlimited()).unwrap();
            window.finish()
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
            String::from_utf8(row.place.clone()).unwrap(), String::from_utf8(row.id.clone()).unwrap(), row.valid.from,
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
        assert_eq!((cursor.generation, cursor.ranking), (GENERATION, RANKING), "the cursor binds both component ranks");
        assert_eq!(
            (cursor.position.place.as_slice(), cursor.position.id.as_slice(), cursor.position.valid_from),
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
            table: alpha.clone(), places: BTreeSet::new(), families: BTreeSet::new(), derived: None,
            text_statistics_partition_limit: false, count_contributor_digest: None, aggregate_contributor_digest: None,
        };
        let project = Projection::All;
        let page = |after| {
            let mut window = RankedWindow::new(
                RankOrder::Fused, Cut::new([1; 16], 5), GENERATION, RANKING, after, &project, 1, footprint.clone(),
            ).unwrap();
            for (table, place) in [(&omega, "a"), (&omega, "z"), (&alpha, "z")] {
                window.add_fused(table, row(place, "event", 0), table, F64(1.0));
            }
            window.finish()
        };
        let first = page(None);
        assert_eq!(first.rows[0].0.1, &alpha);
        let cursor = first.resume.as_ref().unwrap();
        assert_eq!(cursor.position.table.as_ref(), Some(&alpha));
        let second = page(Some(cursor));
        assert_eq!(second.rows[0].0.1, &omega);
        assert_eq!(second.rows[0].0.0.place.as_slice(), b"a");
        let third = page(second.resume.as_ref());
        assert_eq!(third.rows[0].0.1, &omega);
        assert_eq!(third.rows[0].0.0.place.as_slice(), b"z");
        assert!(third.resume.is_none());
    }

    #[test]
    fn ranked_replay_excludes_a_cursor_row_rewritten_at_a_later_physical_origin() {
        let footprint = ReadFootprint {
            table: TableName::new("app", "docs").unwrap(), places: BTreeSet::new(), families: BTreeSet::new(), derived: None,
            text_statistics_partition_limit: false, count_contributor_digest: None, aggregate_contributor_digest: None,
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
            let first = first.finish();
            assert_eq!(first.rows[0].0.0, boundary);
            let cursor = first.resume.as_ref().unwrap();

            let mut replay = RankedWindow::replay(
                order, cut, Some(cursor), &project, 1, footprint.clone(), crate::filter::ValidSelect::All,
            );
            replay.add_version(&boundary, &(), score, (Version(9), 2), &mut Workspace::unlimited()).unwrap();
            replay.add_version(&next, &(), score, (Version(2), 1), &mut Workspace::unlimited()).unwrap();
            let replay = replay.finish();
            assert_eq!(replay.rows, [((next, ()), score)]);
            assert!(replay.resume.is_none());
        }
    }

    #[test]
    fn a_ranked_cursor_distinguishes_staleness_from_a_different_database_or_ranking() {
        use rtdb_value::error::IncorrectKind;

        let (first, second) = owners();
        let page = page(&[&first, &second], None, 1);
        let cursor = page.resume.unwrap();
        let project = Projection::All;
        let check = |cut, generation, ranking| RankedWindow::<()>::new(
            RankOrder::Fused, cut, generation, ranking, Some(&cursor), &project, 1, page.footprint.clone(),
        ).err().unwrap().kind;
        let stale = Kind::Conflict(ConflictKind::RankedContinuationStale);
        let invalid = Kind::Incorrect(IncorrectKind::InvalidPredicate);
        assert_eq!(check(Cut::new([1; 16], 6), GENERATION, RANKING), stale);
        assert_eq!(check(cursor.cut, [8; 32], RANKING), stale);
        assert_eq!(check(Cut::new([2; 16], 5), GENERATION, RANKING), invalid);
        assert_eq!(check(cursor.cut, GENERATION, [10; 32]), invalid);
    }
}
