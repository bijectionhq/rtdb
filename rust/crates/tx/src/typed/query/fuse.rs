//! Reciprocal-rank fusion of two ranked pages from the same authorized cut.

use std::collections::BTreeMap;

use rtdb_value::coord::TimedCut;
use serde::{Deserialize, Serialize};

use super::{Answer, Direction, Nearness, Query, RankedPage, RankedWindow, Shape, VectorServed};
use crate::typed::model::{F32, F64, Row};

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
        mut text_page: RankedPage<(Row, R)>, mut vector_page: RankedPage<(Row, R)>, served: VectorServed,
    ) -> Result<Answer<(Row, R)>, String> {
        let Shape::Fuse { text, vector, project, limit, after } = &self.shape else { unreachable!() };
        const RANK_OFFSET: f64 = 60.0;
        let derived = text_page.footprint.derived.take().zip(vector_page.footprint.derived.take())
            .map(|(text, vector)| text.combine(vector));
        let mut candidates = BTreeMap::new();
        for page in [text_page, vector_page] {
            for (position, ((row, extra), _)) in page.rows.into_iter().enumerate() {
                let key = (row.id.clone(), row.place.clone(), row.valid.from);
                let (_, _, score) = candidates.entry(key).or_insert((row, extra, 0.0));
                *score += 1.0 / (RANK_OFFSET + position as f64 + 1.0);
            }
        }
        let ranks: Vec<_> = candidates.iter().map(|(key, (_, _, score))| (key, F64(*score))).collect();
        let ranking = self.ranked_digest(cut, project, *limit, (3u8, text, vector, ranks));
        let mut window = RankedWindow::new(
            Direction::Descending, cut.basis, generation, ranking, after.as_ref(), project, *limit, (&self.predicate).into(),
        )?;
        for (row, extra, score) in candidates.into_values() {
            window.add(&row, &extra, F64(score));
        }
        let mut page = window.finish();
        page.footprint.derived = derived;
        Ok(Answer::Fused { page, served })
    }
}
