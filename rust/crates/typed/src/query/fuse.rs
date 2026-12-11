//! Reciprocal-rank fusion of two ranked pages from the same authorized cut.

use std::collections::BTreeMap;

use rtdb_value::coord::TimedCut;
use serde::{Deserialize, Serialize};

use super::{Answer, Nearness, Query, RankOrder, RankedPage, RankedWindow, Shape, VectorServed};
use crate::model::{F32, F64, Row};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TextProbe {
    pub index: String,
    pub query: String,
    pub limit: u32,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct VectorProbe {
    pub index: String,
    pub vector: Vec<F32>,
    pub near: Option<Nearness>,
    pub limit: u32,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ComponentRanks {
    pub text: Option<u32>,
    pub vector: Option<u32>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FusedHit<R> {
    pub row: R,
    pub ranks: ComponentRanks,
}

impl Query {
    pub fn fuse_components(&self) -> (Query, Query) {
        let Shape::Fuse { text, vector, project, .. } = &self.shape else { unreachable!() };
        let text = Shape::Text {
            index: text.index.clone(), query: text.query.clone(), project: project.clone(), limit: text.limit, after: None,
        };
        let vector = Shape::Vector {
            index: vector.index.clone(), vector: vector.vector.clone(), near: vector.near, project: project.clone(),
            limit: vector.limit, after: None,
        };
        let component = |shape| Query { predicate: self.predicate.clone(), shape, staged: self.staged.clone(), section_after: None };
        (component(text), component(vector))
    }

    pub fn fuse_rank<R: Clone>(
        &self, cut: TimedCut, generation: [u8; 32],
        text_page: RankedPage<(Row, R)>, vector_page: RankedPage<(Row, R)>, served: VectorServed,
    ) -> Result<Answer<(Row, R)>, String> {
        self.fuse_rank_in(cut, Some(generation), text_page, vector_page, served)
    }

    pub(crate) fn fuse_replay_rank<R: Clone>(
        &self, cut: TimedCut, text_page: RankedPage<(Row, R)>, vector_page: RankedPage<(Row, R)>, served: VectorServed,
    ) -> Result<Answer<(Row, R)>, String> {
        self.fuse_rank_in(cut, None, text_page, vector_page, served)
    }

    fn fuse_rank_in<R: Clone>(
        &self, cut: TimedCut, generation: Option<[u8; 32]>,
        mut text_page: RankedPage<(Row, R)>, mut vector_page: RankedPage<(Row, R)>, served: VectorServed,
    ) -> Result<Answer<(Row, R)>, String> {
        let Shape::Fuse { text, vector, project, limit, after } = &self.shape else { unreachable!() };
        const RANK_OFFSET: f64 = 60.0;
        let derived = text_page.footprint.derived.take().zip(vector_page.footprint.derived.take())
            .map(|(text, vector)| text.combine(vector));
        let text_statistics_partition_limit = text_page.footprint.text_statistics_partition_limit;
        let mut candidates = BTreeMap::new();
        for (page, is_text) in [(text_page, true), (vector_page, false)] {
            for (position, ((row, extra), _)) in page.rows.into_iter().enumerate() {
                let key = (row.place.clone(), row.id.clone(), row.valid.from);
                let (_, _, score, ranks) = candidates.entry(key).or_insert((row, extra, 0.0, ComponentRanks::default()));
                let rank = u32::try_from(position + 1).expect("a component window is bounded by its u32 limit");
                if is_text { ranks.text = Some(rank); } else { ranks.vector = Some(rank); }
                *score += 1.0 / (RANK_OFFSET + f64::from(rank));
            }
        }
        let mut window = match generation {
            Some(generation) => {
                let ranks: Vec<_> = candidates.iter().map(|(key, (_, _, score, ranks))| (key, F64(*score), ranks.text, ranks.vector)).collect();
                let ranking = self.ranked_digest(cut, project, *limit, (3u8, text, vector, ranks));
                RankedWindow::new(RankOrder::Fused, cut.basis, generation, ranking, after.as_ref(), project, *limit, (&self.predicate).into())?
            }
            None => RankedWindow::replay(RankOrder::Fused, cut.basis, after.as_ref(), project, *limit, (&self.predicate).into(), self.predicate.valid),
        };
        for (row, extra, score, ranks) in candidates.into_values() {
            window.add(&row, &(extra, ranks), F64(score));
        }
        let mut page = window.finish();
        page.footprint.derived = derived;
        page.footprint.text_statistics_partition_limit = text_statistics_partition_limit;
        let RankedPage { rows, resume, footprint } = page;
        let rows = rows.into_iter().map(|((row, (extra, ranks)), score)| {
            (FusedHit { row: (row, extra), ranks }, score)
        }).collect();
        let page = RankedPage { rows, resume, footprint };
        Ok(Answer::Fused { page, served })
    }
}
