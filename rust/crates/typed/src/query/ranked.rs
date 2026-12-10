use std::{cmp::Ordering, collections::{BTreeSet, BinaryHeap}};

use rtdb_value::coord::Cut;
use serde::{Deserialize, Serialize};

use super::Projection;
use crate::{index::projection::VersionId, filter::Predicate, model::{F64, Row, TableName}};

const MAX_RANKED_HITS: usize = 128;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RankedPosition {
    pub score: F64,
    pub id: Vec<u8>,
    pub place: Vec<u8>,
    pub system_from: i64,
    pub ordinal: u64,
    pub valid_from: i64,
}

/// A position bound to the ranked query and the admitted cut.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RankedCursor {
    pub cut: Cut,
    pub generation: [u8; 32],
    pub ranking: [u8; 32],
    pub position: RankedPosition,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReadFootprint<D = crate::witness::DerivedFootprint> {
    pub table: TableName,
    pub places: BTreeSet<Vec<u8>>,
    pub families: BTreeSet<Vec<u8>>,
    pub derived: Option<D>,
}

impl From<&Predicate> for ReadFootprint {
    fn from(predicate: &Predicate) -> Self {
        Self { table: predicate.table.clone(), places: predicate.places.clone(), families: predicate.families.clone(), derived: None }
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
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RankedPage<R, D = crate::witness::DerivedFootprint> {
    pub rows: Vec<(R, F64)>,
    pub resume: Option<RankedCursor>,
    pub footprint: ReadFootprint<D>,
}

#[derive(Clone, Copy)]
pub(super) enum Direction {
    Ascending,
    Descending,
}

impl Direction {
    fn compare(self, score: F64, id: &[u8], place: &[u8], other: &RankedPosition) -> Ordering {
        let score = match self {
            Self::Ascending => score.cmp(&other.score),
            Self::Descending => other.score.cmp(&score),
        };
        score.then_with(|| id.cmp(&other.id)).then_with(|| place.cmp(&other.place))
    }
}

struct Scored<R> {
    direction: Direction,
    position: RankedPosition,
    row: R,
}

impl<R> Ord for Scored<R> {
    fn cmp(&self, other: &Self) -> Ordering {
        let left = &self.position;
        let right = &other.position;
        self.direction.compare(left.score, &left.id, &left.place, right)
            .then_with(|| (left.system_from, left.ordinal, left.valid_from).cmp(&(right.system_from, right.ordinal, right.valid_from)))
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
    direction: Direction,
    cut: Cut,
    generation: [u8; 32],
    ranking: [u8; 32],
    after: Option<&'q RankedPosition>,
    project: &'q Projection,
    limit: usize,
    footprint: ReadFootprint,
    best: BinaryHeap<Scored<(Row, R)>>,
}

impl<'q, R: Clone> RankedWindow<'q, R> {
    pub(super) fn new(
        direction: Direction, cut: Cut, generation: [u8; 32], ranking: [u8; 32], after: Option<&'q RankedCursor>,
        project: &'q Projection, limit: u32, footprint: ReadFootprint,
    ) -> Result<Self, String> {
        if after.is_some_and(|cursor| cursor.cut != cut || cursor.generation != generation) {
            return Err("The ranked cursor names another cut or index generation".into());
        }
        if after.is_some_and(|cursor| cursor.ranking != ranking) {
            return Err("The ranked cursor no longer names this query, staged overlay and ranking".into());
        }
        Ok(Self {
            direction, cut, generation, ranking, after: after.map(|cursor| &cursor.position), project,
            limit: if limit == 0 { MAX_RANKED_HITS } else { (limit as usize).min(MAX_RANKED_HITS) },
            footprint, best: BinaryHeap::new(),
        })
    }

    /// A coarse check used before hydrating a posting. Versions and valid-time slices resolve the remaining ties.
    pub fn may_include(&self, score: F64, id: &[u8], place: &[u8]) -> bool {
        self.after.is_none_or(|after| !self.direction.compare(score, id, place, after).is_lt())
            && !self.beyond_page(score, id, place)
    }

    /// Whether this and every later posting in rank order are past the lookahead.
    pub fn beyond_page(&self, score: F64, id: &[u8], place: &[u8]) -> bool {
        self.best.len() > self.limit && self.best.peek().is_some_and(|worst| {
            self.direction.compare(score, id, place, &worst.position).is_gt()
        })
    }

    pub fn add(&mut self, row: &Row, extra: &R, score: F64) {
        self.add_at(row, extra, score, 0, 0);
    }

    pub fn add_version(&mut self, row: &Row, extra: &R, score: F64, version: VersionId) {
        self.add_at(row, extra, score, version.system_from, version.ordinal);
    }

    fn add_at(&mut self, row: &Row, extra: &R, score: F64, system_from: i64, ordinal: u64) {
        let compare = |position: &RankedPosition| self.direction.compare(score, &row.id, &row.place, position)
            .then_with(|| (system_from, ordinal, row.valid.from).cmp(&(position.system_from, position.ordinal, position.valid_from)));
        if self.after.is_some_and(|after| !compare(after).is_gt())
            || (self.best.len() > self.limit && self.best.peek().is_some_and(|worst| !compare(&worst.position).is_lt()))
        {
            return;
        }
        let scored = Scored {
            direction: self.direction,
            position: RankedPosition { score, id: row.id.clone(), place: row.place.clone(), system_from, ordinal, valid_from: row.valid.from },
            row: (self.project.apply(row.clone()), extra.clone()),
        };
        if self.best.len() > self.limit {
            *self.best.peek_mut().expect("a full page has a lookahead") = scored;
        } else {
            self.best.push(scored);
        }
    }

    /// The current lookahead distance, usable to prune candidates with strictly worse lower bounds.
    pub(super) fn lookahead_score(&self) -> Option<f64> {
        (self.best.len() > self.limit).then(|| self.best.peek().expect("a full page has a lookahead").position.score.0)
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
        RankedPage { rows: best.into_iter().map(|scored| (scored.row, scored.position.score)).collect(), resume, footprint: self.footprint }
    }
}
