//! Weighted reciprocal-rank fusion at one authorized cut.

use std::collections::BTreeMap;

use rtdb_value::{coord::TimedCut, error::Result};
use serde::{Deserialize, Serialize};

use super::{Answer, Nearness, Projection, Query, RankOrder, RankedCursor, RankedPage, RankedWindow, Shape, Staged, VectorServed};
use crate::{filter::Predicate, model::{F32, F64, Row, TableName}};

pub const MAX_FUSE_COMPONENTS: usize = 32;
pub const MAX_FUSE_WINDOW: u32 = 128;
const RANK_OFFSET: f64 = 60.0;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum FuseRank {
    Text { index: String, query: String },
    Vector { index: String, vector: Vec<F32>, near: Option<Nearness> },
}

impl FuseRank {
    pub fn index(&self) -> &str {
        match self {
            Self::Text { index, .. } | Self::Vector { index, .. } => index,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FuseComponent {
    pub predicate: Predicate,
    pub rank: FuseRank,
    pub weight: F64,
    pub window: u32,
    pub staged: Staged,
}

impl FuseComponent {
    pub fn query(&self, project: &Projection) -> Query {
        let project = project.clone();
        let limit = self.window;
        let shape = match &self.rank {
            FuseRank::Text { index, query } => Shape::Text {
                index: index.clone(), query: query.clone(), project, limit, after: None,
            },
            FuseRank::Vector { index, vector, near } => Shape::Vector {
                index: index.clone(), vector: vector.clone(), near: *near, project, limit, after: None,
            },
        };
        Query { predicate: self.predicate.clone(), shape, staged: self.staged.clone(), section_after: None }
    }
}

pub type ComponentRanks = Vec<Option<u32>>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FusedHit<R> {
    pub table: TableName,
    pub row: R,
    pub ranks: ComponentRanks,
}

impl Query {
    /// Each ranked query owns its selection and overlay. The outer predicate
    /// provides the representative table to callers of the single-table API.
    pub fn predicates(&self) -> impl Iterator<Item = &Predicate> {
        let (single, components) = match &self.shape {
            Shape::Fuse { components, .. } => (None, components.as_slice()),
            _ => (Some(&self.predicate), &[][..]),
        };
        single.into_iter().chain(components.iter().map(|component| &component.predicate))
    }

    pub fn fuse_queries(&self) -> Option<impl ExactSizeIterator<Item = Query> + '_> {
        let Shape::Fuse { components, project, .. } = &self.shape else { return None };
        Some(components.iter().map(|component| component.query(project)))
    }

    pub fn check_fuse(&self) -> std::result::Result<(), String> {
        let Shape::Fuse { components, limit, after, .. } = &self.shape else { unreachable!() };
        if !(2..=MAX_FUSE_COMPONENTS).contains(&components.len()) {
            return Err("Fusion requires 2 to 32 components".into());
        }
        if *limit > MAX_FUSE_WINDOW || components.iter().any(|component| component.window > MAX_FUSE_WINDOW) {
            return Err("Fusion windows are bounded by 128".into());
        }
        if components.iter().any(|component| !component.weight.0.is_finite() || component.weight.0 < 0.0)
            || components.iter().all(|component| component.weight.0 == 0.0)
        {
            return Err("Fusion weights must be finite and nonnegative, with at least one positive weight".into());
        }
        if !self.staged.is_empty() || self.section_after.is_some()
            || self.predicate != components[0].predicate
        {
            return Err("Fusion selects and stages rows through its components".into());
        }
        if after.as_ref().is_some_and(|cursor| !components.iter()
            .any(|component| Some(&component.predicate.table) == cursor.position.table.as_ref()))
        {
            return Err("A fused continuation names a component table".into());
        }
        Ok(())
    }

    pub(crate) fn shares_fuse_selection(&self) -> bool {
        let Shape::Fuse { components, .. } = &self.shape else { return false };
        components.iter().all(|component| component.predicate == self.predicate && component.staged == components[0].staged)
    }

    pub(crate) fn fuse_rank<R: Clone>(
        &self, cut: TimedCut, generation: Option<[u8; 32]>, answers: impl IntoIterator<Item = Answer<(Row, R)>>,
    ) -> Result<Answer<(Row, R)>> {
        let Shape::Fuse { components, project, limit, after } = &self.shape else { unreachable!() };
        let mut candidates = BTreeMap::new();
        let mut footprints = Vec::with_capacity(components.len());
        let mut served = Vec::with_capacity(components.len());
        for (index, (component, answer)) in components.iter().zip(answers).enumerate() {
            let (page, vector) = match answer {
                Answer::Ranked(page) => (page, None),
                Answer::Nearest { page, served } => (page, Some(served)),
                _ => unreachable!("a fusion component answers a ranked window"),
            };
            served.push(vector);
            footprints.push(page.footprint);
            if component.weight.0 == 0.0 { continue; }
            let table = &component.predicate.table;
            for (position, ((row, extra), _)) in page.rows.into_iter().enumerate() {
                let key = (table.clone(), row.place.clone(), row.id.clone(), row.valid.from);
                let (_, _, score, ranks) = candidates.entry(key)
                    .or_insert_with(|| (row, extra, 0.0, vec![None; components.len()]));
                let rank = u32::try_from(position + 1).expect("a component window is bounded by 128");
                ranks[index] = Some(rank);
                *score += component.weight.0 / (RANK_OFFSET + f64::from(rank));
            }
        }
        let mut window = match generation {
            Some(generation) => {
                let ranks: Vec<_> = candidates.iter().map(|(key, (_, _, score, ranks))| (key, F64(*score), ranks)).collect();
                let ranking = self.ranked_digest(cut, project, *limit, (3u8, components, ranks));
                RankedWindow::new(RankOrder::Fused, cut.basis, generation, ranking, after.as_ref(), project, *limit, (&self.predicate).into())?
            }
            None => RankedWindow::replay(RankOrder::Fused, cut.basis, after.as_ref(), project, *limit, (&self.predicate).into(), self.predicate.valid),
        };
        for ((table, ..), (row, extra, score, ranks)) in candidates {
            window.add_fused(&table, &row, &(table.clone(), extra, ranks), F64(score));
        }
        let mut page = window.finish();
        if self.shares_fuse_selection() {
            page.footprint.derived = footprints.iter().map(|footprint| footprint.derived.clone())
                .reduce(|left, right| left.zip(right).map(|(left, right)| left.combine(right))).flatten();
        }
        page.footprint.text_statistics_partition_limit = footprints.iter().any(|footprint| footprint.text_statistics_partition_limit);
        let RankedPage { rows, resume, footprint } = page;
        let rows = rows.into_iter().map(|((row, (table, extra, ranks)), score)| {
            (FusedHit { table, row: (row, extra), ranks }, score)
        }).collect();
        Ok(Answer::Fused { page: RankedPage { rows, resume, footprint }, served, footprints })
    }
}
