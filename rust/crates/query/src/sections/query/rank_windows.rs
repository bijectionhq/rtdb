//! The ranked windows that a query opens over candidates.

use rtdb_schema::model::{IndexKind, Row, TableDef, TableName};
use rtdb_typed_model::query::{
        fuse::{invalid_fuse_legs, largest_fuse_key, scored_candidates, FuseLegs}, other_shape,
        ranked::{ranked_step::RankOrder, After}, Answer, FusedHit, Nearness, Projection, Query, RankedPage,
        ReadFootprint, Shape,
    };
use rtdb_storage_encoding::coord::{Cut, TimedCut};
use rtdb_value::error::{Anomaly, Result};

use rtdb_budget::admission::Admission;
use super::{
    fuse::{collect_fuse_legs, fused_side_bytes}, vector::VectorBudget, RankedWindow, VectorCandidates, VectorRanking,
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod rank_windows_w40_step;

/// What executes a ranked query: each window admits, orders and cuts the hits of one page.
pub trait RankQuery {
    /// A page of a spatial read, bound to the cut and the generation of its source.
    fn spatial_window<R: Clone>(&self, cut: TimedCut, generation: [u8; 32]) -> Result<RankedWindow<'_, R>>;
    /// The window of a recorded spatial page, at its logical boundary.
    fn spatial_replay_window<R: Clone>(&self, cut: Cut, def: &TableDef) -> Result<RankedWindow<'_, R>>;
    /// A page of a text read.
    fn text_window<R: Clone>(
        &self, cut: TimedCut, generation: [u8; 32], candidates: [u8; 32],
    ) -> Result<RankedWindow<'_, R>>;
    /// The window of a recorded text page, at its logical boundary.
    fn text_replay_window<R: Clone>(&self, cut: Cut) -> Result<RankedWindow<'_, R>>;
    /// The candidates and the ranking of a vector read.
    fn vector_rank<'q, R: Clone>(
        &'q self, def: &'q TableDef, cut: TimedCut, generation: [u8; 32],
    ) -> Result<(VectorCandidates<'q>, VectorRanking<'q, R>)>;
    /// The candidates and the ranking of a recorded vector page, at its logical boundary.
    fn vector_replay_rank<'q, R: Clone>(
        &'q self, def: &'q TableDef, cut: TimedCut,
    ) -> Result<(VectorCandidates<'q>, VectorRanking<'q, R>)>;
    /// One page fused from the ranked windows of its components.
    #[allow(clippy::too_many_arguments)]
    fn fuse_rank_bounded<'a, R: Clone + Eq + 'a>(
        &self, cut: TimedCut, generation: Option<[u8; 32]>, column: impl Fn(&TableName, &str) -> Option<String>,
        answers: impl IntoIterator<Item = &'a Answer<(Row, R)>>,
        max_page_bytes: Option<u64>, nullable: impl Fn(&TableName, &str) -> bool, budget: &mut impl Admission,
    ) -> Result<Answer<(Row, R)>>;
}

impl RankQuery for Query {
    fn spatial_window<R: Clone>(&self, cut: TimedCut, generation: [u8; 32]) -> Result<RankedWindow<'_, R>> {
        let Shape::Spatial { project, limit, after, .. } = &self.shape else { return Err(other_shape()) };
        let ranking = self.spatial_ranking(cut, *limit)?;
        RankedWindow::new(RankOrder::Spatial, cut.basis, generation, ranking, after.as_ref(), project, *limit, (&self.predicate).into())
    }

    fn spatial_replay_window<R: Clone>(&self, cut: Cut, def: &TableDef) -> Result<RankedWindow<'_, R>> {
        let Shape::Spatial { project, limit, after, .. } = &self.shape else { return Err(other_shape()) };
        let valid = self.predicate.valid;
        let footprint = (&self.predicate).into();
        if !rank_windows_w40_step::resumes_at_version(def.valid_time(), matches!(valid, rtdb_typed_model::filter::ValidSelect::At(_))) {
            return Ok(RankedWindow::replay(RankOrder::Spatial, cut, after.as_ref(), project, *limit, footprint, valid));
        }
        // Spatial ties order by origin before valid start, so a later hit can have an earlier start.
        let after = after.as_ref().map(|cursor| After::Version(&cursor.position));
        Ok(RankedWindow::at_position(RankOrder::Spatial, cut, [0; 32], [0; 32], after, project, *limit, footprint))
    }

    fn text_window<R: Clone>(
        &self, cut: TimedCut, generation: [u8; 32], candidates: [u8; 32],
    ) -> Result<RankedWindow<'_, R>> {
        let Shape::Text { index, query, project, limit, after } = &self.shape else { return Err(other_shape()) };
        let ranking = self.ranked_digest(cut, project, *limit, (0u8, index, query, candidates));
        RankedWindow::new(RankOrder::Descending, cut.basis, generation, ranking, after.as_ref(), project, *limit, (&self.predicate).into())
    }

    fn text_replay_window<R: Clone>(&self, cut: Cut) -> Result<RankedWindow<'_, R>> {
        let Shape::Text { project, limit, after, .. } = &self.shape else { return Err(other_shape()) };
        Ok(RankedWindow::replay(RankOrder::Descending, cut, after.as_ref(), project, *limit, (&self.predicate).into(), self.predicate.valid))
    }

    fn vector_rank<'q, R: Clone>(
        &'q self, def: &'q TableDef, cut: TimedCut, generation: [u8; 32],
    ) -> Result<(VectorCandidates<'q>, VectorRanking<'q, R>)> {
        vector_rank_in(self, def, cut, Some(generation))
    }

    fn vector_replay_rank<'q, R: Clone>(
        &'q self, def: &'q TableDef, cut: TimedCut,
    ) -> Result<(VectorCandidates<'q>, VectorRanking<'q, R>)> {
        vector_rank_in(self, def, cut, None)
    }

    #[allow(clippy::too_many_arguments)]
    fn fuse_rank_bounded<'a, R: Clone + Eq + 'a>(
        &self, cut: TimedCut, generation: Option<[u8; 32]>, column: impl Fn(&TableName, &str) -> Option<String>,
        answers: impl IntoIterator<Item = &'a Answer<(Row, R)>>,
        max_page_bytes: Option<u64>, nullable: impl Fn(&TableName, &str) -> bool, budget: &mut impl Admission,
    ) -> Result<Answer<(Row, R)>> {
        let Shape::Fuse { components, limit, after } = &self.shape else { return Err(other_shape()) };
        let ceilings = Query::fuse_ceilings(components, column)?;
        let report_slot = size_of::<Option<rtdb_typed_model::query::VectorServed>>() + size_of::<bool>() + size_of::<ReadFootprint>();
        budget.charge((components.len() * report_slot) as u64)?;
        let FuseLegs { candidates, footprints, served, truncated } = collect_fuse_legs(components, answers.into_iter(), budget)?;
        let candidates = scored_candidates(components, &ceilings, candidates)?;
        // A byte cutoff retains a position even if the heap copies no row.
        if max_page_bytes.is_some() { budget.charge(largest_fuse_key(&candidates) as u64)?; }
        // Keep the original ranking digest. Each hit uses its table's projection
        // for heap admission, independently of the digest's outer projection.
        let projects = Projection::fused_by_table(components.iter().map(|leg| (&leg.predicate.table, &leg.project)));
        let project = &Projection::All;
        let mut window = match generation {
            Some(generation) => {
                let ranks: Vec<_> = candidates.iter().map(|(key, _, score, ranks)| (key, score, ranks)).collect();
                let ranking = self.ranked_digest(cut, project, *limit, (3u8, components, &truncated, ranks));
                RankedWindow::new(RankOrder::Fused, cut.basis, generation, ranking, after.as_ref(), project, *limit, (&self.predicate).into())?
            }
            None => RankedWindow::replay(RankOrder::Fused, cut.basis, after.as_ref(), project, *limit, (&self.predicate).into(), self.predicate.valid),
        }.with_max_page_bytes(max_page_bytes);
        for ((table, ..), (row, extra), score, ranks) in candidates {
            window.add_fused(table, row, (table, extra, ranks), score, projects.get(table).ok_or_else(invalid_fuse_legs)?,
                |name| nullable(table, name), budget)?;
        }
        let final_footprint = self.fused_footprint(&footprints);
        let side_bytes = fused_side_bytes(&footprints, &served, &truncated);
        let RankedPage { rows, resume, footprint, .. } = window.finish_bounded(None, Some(final_footprint), None, side_bytes)?;
        let rows = rows.into_iter().map(|((row, (table, extra, ranks)), score)| {
            budget.charge((table.schema.len() + table.name.len()) as u64)?;
            Ok((FusedHit { table: table.clone(), row: (row, extra.clone()), ranks }, score))
        }).collect::<Result<Vec<_>>>()?;
        Ok(Answer::Fused { page: RankedPage { rows, resume, footprint, meta: None }, served, truncated, footprints })
    }
}

fn vector_rank_in<'q, R: Clone>(
    query: &'q Query, def: &'q TableDef, cut: TimedCut, generation: Option<[u8; 32]>,
) -> Result<(VectorCandidates<'q>, VectorRanking<'q, R>)> {
    let Shape::Vector { index, vector, near, project, limit, after, within } = &query.shape else { return Err(other_shape()) };
    let Some(IndexKind::Vector { column, filter_fields, recall, .. }) = def.index(index).map(|index| &index.kind) else {
        return Err(Anomaly::from_code(rtdb_typed_model::errors::INVALID_PREDICATE, "The vector query has no declared index"));
    };
    let mode = Nearness::resolve(*near, *recall);
    let window = match generation {
        Some(generation) => {
            let cursor_layout = rtdb_typed_model::query::query_step::vector_cursor_layout(
                def.valid_time(), matches!(query.predicate.valid, rtdb_typed_model::filter::ValidSelect::At(_)),
            );
            let ranking = query.ranked_digest(cut, project, *limit, (cursor_layout, index, vector, mode, within));
            RankedWindow::new(RankOrder::Ascending, cut.basis, generation, ranking, after.as_ref(), project, *limit, (&query.predicate).into())?
        }
        None => RankedWindow::replay(RankOrder::Ascending, cut.basis, after.as_ref(), project, *limit, (&query.predicate).into(), query.predicate.valid),
    };
    let candidates = VectorCandidates::new(&query.predicate, filter_fields, cut.system_time.0, vector.len(), &query.staged);
    Ok((candidates, VectorRanking {
        column, probe: rtdb_index::router::CosineProbe::new(vector), mode, window, examined: 0,
        tests: rtdb_typed_model::filter::SpatialTests::new(&query.predicate).map_err(rtdb_typed_model::read::invalid_predicate)?,
        within: *within, beyond: 0,
        budget: if mode.requires_exact() { VectorBudget::Exact } else { VectorBudget::Flat },
    }))
}
