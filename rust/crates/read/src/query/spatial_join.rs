//! Native joins at one cut. A spatial join reads an indexed area or a
//! correlated page of ordered rows, text, exact vector or spatial hits.
//! The selected origin becomes the region of one ordinary right spatial
//! read per left fact. Both sides retain their selection, labels, staged
//! edits and footprint. Only returned facts use the left projection.
//!
//! Pairs follow the left page's order, then each right read's leaf order.
//! A page holds at most `limit` pairs. It ends inside one left fact's
//! matches when they are dense, and its cursor then resumes that fact's
//! right read; otherwise it resumes the left page after the facts it
//! completed. Every left page reads at most [`JOIN_LEFT_ROWS`] facts, and
//! every right read inspects at most [`super::MAX_SPATIAL_CANDIDATES`]
//! candidates, so a page's work is bounded.
//!
//! A correlated nearest read (`Shape::NearestJoin`) composes the same way
//! over an ordered row page or a text, exact vector or spatial ranking.
//! It keeps the left page's order and reads, for each left fact, the right facts nearest the
//! point or geometry in its origin column within an optional radius, as a distance read
//! of at most [`NEAREST_PER`] facts. Each right read is complete, so a page
//! always ends after its last left fact and resumes the left page alone.

use rtdb_storage_encoding::MAX_ANSWER_ROWS;
use rtdb_geometry::{Coords, GeometryWork, TierBound, predicates::prepared::PreparedGeometry};
use serde::{Deserialize, Serialize};

use rtdb_storage_encoding::coord::Cut;
use rtdb_value::error::Result as ReadResult;

use crate::spatial::{
    MAX_WKB_BYTES, geometry_limit, ground_point, of_row, point, prepare_operand,
};
use super::{Nearness, Projection, Query, RankedCursor, Shape, SpatialArea, Staged, answer_admission as admission, check_ranked_cut};
use crate::filter::{Keyset, Predicate};
use rtdb_schema::model::{F64, IndexKind, Row, TableDef, Value};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod spatial_join_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod selection;

use spatial_join_step::{Continuation, JoinFault, LeftFault, LeftPage, LeftRank, NearestFault, Origin, Scope, Start};

/// The left facts one join page reads. A page that pairs none of them
/// still advances past them.
pub const JOIN_LEFT_ROWS: u32 = 32;

/// The most right facts a correlated nearest read lists for one left fact.
/// With [`JOIN_LEFT_ROWS`] left facts a page holds at most 2,048 right facts.
pub const NEAREST_PER: u32 = 64;
const _: () = assert!(JOIN_LEFT_ROWS * NEAREST_PER <= MAX_ANSWER_ROWS);

/// The right side of a join: a spatial index of a table, read at the same
/// cut, with its own places, filter, valid-time selection and staged edits.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct JoinRight {
    pub predicate: Predicate,
    pub index: String,
    pub project: Projection,
    pub staged: Staged,
}

impl JoinRight {
    fn probe(&self, area: SpatialArea, limit: u32, after: Option<RankedCursor>) -> Query {
        Query {
            predicate: self.predicate.clone(),
            shape: Shape::Spatial { index: self.index.clone(), area, project: self.project.clone(), limit, after },
            staged: self.staged.clone(),
            section_after: None,
        }
    }
}

/// The logical position of an ordered or ranked left page.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum JoinLeft {
    Ranked(RankedCursor),
    Rows(Keyset),
}

/// Where a join page resumes: the cut and reader generation it is bound to,
/// the left page it read, the left facts of that page it completed, and the
/// right read of the next left fact, if that read stopped inside its
/// matches. The cut and generation bind a cursor that holds no ranked
/// cursor, so its skip counts the same left page. Generation is a digest
/// of the request, reader, indexes, position and any pending fact.
/// Callers crossing a trust boundary must authenticate the complete cursor.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct JoinCursor {
    pub cut: Cut,
    pub generation: [u8; 32],
    pub left: Option<JoinLeft>,
    pub skip: u32,
    pub right: Option<RankedCursor>,
}

impl JoinCursor {
    pub fn ranked_left(&self) -> Option<&RankedCursor> {
        match &self.left {
            Some(JoinLeft::Ranked(cursor)) => Some(cursor),
            Some(JoinLeft::Rows(_)) | None => None,
        }
    }

    /// The ordinary left page admission has checked advancement for a new
    /// position. A skip or pending probe must retain the old position.
    pub(super) fn admits_progress(
        left_limit: u32, start: Option<&Self>, next: Option<&Self>,
        pending: Option<&super::RankedCursor>, right_len: usize, pairs: usize, limit: u32,
    ) -> bool {
        let prior_left = start.and_then(|c| c.left.as_ref());
        let start = start.map(|cursor| Start { skip: cursor.skip, has_right: cursor.right.is_some() });
        let next = next.map(|cursor| Continuation {
            skip: cursor.skip,
            right_matches: cursor.right.as_ref() == pending,
            same_left: cursor.left.as_ref() == prior_left,
            later_left: cursor.left.is_some() && cursor.left.as_ref() != prior_left,
        });
        spatial_join_step::admits(start, pending.is_some(), next, right_len, pairs, limit, left_limit)
    }

    /// Check the cut of the complete continuation, including both embedded rankings.
    pub fn check_cut(&self, cut: Cut) -> rtdb_value::error::Result<()> {
        check_ranked_cut(self.cut, cut)?;
        for cursor in self.ranked_left().into_iter().chain(&self.right) { cursor.check_cut(cut)?; }
        Ok(())
    }

    /// Validates the cursor and the ranked cursors it holds against the read's cut and reader generation.
    pub fn check(&self, cut: Cut, generation: [u8; 32]) -> rtdb_value::error::Result<()> {
        self.check_cut(cut)?;
        if !super::binding::same_digest(self.generation, generation) {
            return Err(super::page_ended());
        }
        Ok(())
    }
}

/// The original projection stays available for validation even though the probe reads every column.
struct LeftRanking<'a> {
    index: Option<&'a str>,
    project: &'a Projection,
    page: LeftPage,
}

fn left_ranking(left: &Shape) -> Option<LeftRanking<'_>> {
    if let Shape::Rows { project, limit, after, .. } = left {
        let page = selection::row_page(*limit, after.is_some());
        return Some(LeftRanking { index: None, project, page });
    }
    indexed_ranking(left)
}

fn indexed_ranking(left: &Shape) -> Option<LeftRanking<'_>> {
    let (rank, index, project, limit, after) = match left {
        Shape::Text { index, project, limit, after, .. } => (LeftRank::Text, index, project, limit, after),
        Shape::Spatial { index, project, limit, after, .. } => (LeftRank::Spatial, index, project, limit, after),
        Shape::Vector { index, project, limit, after, near, .. } => {
            let rank = selection::vector_rank(*near);
            (rank, index, project, limit, after)
        }
        _ => return None,
    };
    Some(LeftRanking { index: Some(index), project, page: spatial_join_step::nearest_page(rank, *limit, after.is_some()) })
}

fn apply_position(shape: &mut Shape, position: Option<&JoinLeft>) -> Result<(), String> {
    let mismatch = "A join resumes its left selection through a matching outer position";
    match shape {
        Shape::Rows { after, .. } => {
            *after = selection::resume_rows(after.is_some(), position).map_err(|()| mismatch)?.cloned();
        }
        Shape::Text { after, .. } | Shape::Vector { after, .. } | Shape::Spatial { after, .. } => {
            *after = selection::resume_ranked(after.is_some(), position).map_err(|()| mismatch)?.cloned();
        }
        _ => return Err(mismatch.into()),
    }
    Ok(())
}

fn join_operand(row: &Row, column: &str) -> ReadResult<Option<Vec<u8>>> {
    match row.columns.get(column) {
        Some(Value::Point { lon, lat }) => {
            check_stored_point(row, *lon, *lat, "A stored join point lies outside WGS84")?;
            Ok(Some(ground_point([lon.0, lat.0]).wkb()))
        }
        Some(Value::Geometry(wkb)) => stored_region(wkb, &mut GeometryWork::default())
            .map_err(|refusal| of_row(refusal, row)).map(|region| region.map(|_| wkb.clone())),
        _ => Ok(None),
    }
}

fn nearest_operand(row: &Row, origin: &str, radius: Option<F64>) -> ReadResult<Option<SpatialArea>> {
    let area = match row.columns.get(origin) {
        Some(Value::Geometry(wkb)) => geometry_origin(wkb, radius, &mut GeometryWork::default())
            .map_err(|refusal| of_row(refusal, row))?,
        other => scalar_origin(other, radius)?,
    };
    if let Some(SpatialArea::Near { lon, lat, .. } | SpatialArea::Knn { lon, lat }) = &area {
        check_stored_point(row, *lon, *lat, "A stored nearest origin lies outside WGS84")?;
    }
    Ok(area)
}

fn check_stored_point(row: &Row, lon: F64, lat: F64, detail: &'static str) -> ReadResult<()> {
    if point(lon.0, lat.0) { return Ok(()); }
    Err(of_row(rtdb_value::error::Anomaly::from_code(rtdb_schema::errors::STORED_GEOMETRY, detail), row))
}

impl SpatialArea {
    /// A point distance ranking, with an optional closed radius in metres.
    pub fn nearest_point(lon: F64, lat: F64, radius_m: Option<F64>) -> Self {
        match radius_m {
            Some(radius_m) => Self::Near { lon, lat, radius_m },
            None => Self::Knn { lon, lat },
        }
    }
}

fn scalar_origin(value: Option<&Value>, radius_m: Option<F64>) -> ReadResult<Option<SpatialArea>> {
    let origin = value.map(|value| match value {
        Value::Null => Origin::Null,
        Value::Point { lon, lat } => Origin::Point(*lon, *lat),
        _ => Origin::Other,
    });
    let coordinates = spatial_join_step::origin_point(origin)
        .map_err(|()| super::invalid_predicate("A correlated nearest origin is a point or geometry column"))?;
    Ok(coordinates.map(|(lon, lat)| SpatialArea::nearest_point(lon, lat, radius_m)))
}

fn geometry_origin(wkb: &[u8], radius_m: Option<F64>, work: &mut GeometryWork) -> ReadResult<Option<SpatialArea>> {
    let Some(origin) = stored_region(wkb, work)? else { return Ok(None) };
    if let Coords::Point([lon, lat]) = origin.coords {
        return Ok(Some(SpatialArea::nearest_point(F64(lon), F64(lat), radius_m)));
    }
    Ok(Some(SpatialArea::NearGeometry { wkb: wkb.to_vec(), radius_m }))
}

/// Prepare the stored operand with the same work allowance as its right probe.
fn stored_region(wkb: &[u8], work: &mut GeometryWork) -> ReadResult<Option<PreparedGeometry>> {
    let corrupt = |detail: String| rtdb_value::error::Anomaly::from_code(rtdb_schema::errors::STORED_GEOMETRY, detail);
    if wkb.len() > MAX_WKB_BYTES { return Err(corrupt("A stored join geometry exceeds the WKB size limit".into())); }
    prepare_operand(wkb, work).map_err(|refusal| {
        if refusal.bound.is_some_and(|bound| matches!(bound.kind, TierBound::WorkSteps | TierBound::AllocatedBytes)) {
            geometry_limit(refusal)
        } else {
            corrupt(refusal.to_string())
        }
    })
}

impl Shape {
    /// Validate a correlated left shape before accepting or encoding it.
    pub fn join_left_limit(&self) -> Result<u32, String> {
        let page = left_ranking(self).map_or(LeftPage::Unsupported, |ranking| ranking.page);
        if let Some(fault) = spatial_join_step::left_page_fault(page, JOIN_LEFT_ROWS) {
            return Err(left_refusal(fault));
        }
        let LeftPage::Ranked(limit) = page else { return Err(super::OTHER_SHAPE.into()) };
        Ok(limit)
    }
}

impl Query {
    /// The right read of one left fact's stored geometry, at most `limit`
    /// matches from `after`. None for a missing or empty geometry.
    pub fn join_right(&self, row: &Row, column: &str, after: Option<RankedCursor>, limit: u32) -> ReadResult<Option<Query>> {
        let (Shape::SpatialJoin { right, relation, distance_m, .. } | Shape::CorrelatedSpatialJoin { right, relation, distance_m, .. }) =
            &self.shape else { return Err(super::other_shape()) };
        relation.check_distance(*distance_m).map_err(super::invalid_predicate)?;
        if !spatial_join_step::distance_is_sound(distance_m.map(|distance| distance.0.to_bits())) {
            return Err(super::invalid_predicate(join_refusal(JoinFault::Distance)));
        }
        let Some(wkb) = join_operand(row, column)? else { return Ok(None) };
        Ok(Some(right.probe(SpatialArea::Intersects { wkb, relation: *relation, distance_m: *distance_m }, limit, after)))
    }

    /// Every predicate the join reads: its left and right sides.
    pub(super) fn join_predicates(&self) -> Option<[&Predicate; 2]> {
        let (Shape::SpatialJoin { right, .. } | Shape::CorrelatedSpatialJoin { right, .. } | Shape::NearestJoin { right, .. }) = &self.shape else { return None };
        Some([&self.predicate, &right.predicate])
    }

    /// The stored operand is implicit for an area-driven join.
    pub fn join_origin<'a>(&'a self, def: &'a TableDef) -> Option<&'a str> {
        match &self.shape {
            Shape::SpatialJoin { index, .. } => match &def.index(index)?.kind {
                IndexKind::Spatial { column, .. } => Some(column),
                _ => None,
            },
            Shape::CorrelatedSpatialJoin { origin, .. } | Shape::NearestJoin { origin, .. } => Some(origin),
            _ => None,
        }
    }

    /// The caller's left projection, independent of the columns needed to probe.
    pub fn join_projection(&self) -> Option<&Projection> {
        match &self.shape {
            Shape::SpatialJoin { project, .. } => Some(project),
            Shape::CorrelatedSpatialJoin { left, .. } | Shape::NearestJoin { left, .. } => Some(left_ranking(left)?.project),
            _ => None,
        }
    }

    /// The index of a ranked left page. Ordered rows have no required index.
    pub fn join_left_index(&self) -> Option<&str> {
        match &self.shape {
            Shape::SpatialJoin { index, .. } => Some(index),
            Shape::CorrelatedSpatialJoin { left, .. } | Shape::NearestJoin { left, .. } => left_ranking(left)?.index,
            _ => None,
        }
    }

    /// The caller's left selection, resumed at the join's position, for reply admission.
    pub fn join_selection(&self) -> Result<Query, String> {
        let (mut shape, after, nearest) = match &self.shape {
            Shape::SpatialJoin { index, area, project, after, .. } => (
                Shape::Spatial { index: index.clone(), area: area.clone(), project: project.clone(), limit: JOIN_LEFT_ROWS, after: None },
                after, false,
            ),
            Shape::CorrelatedSpatialJoin { left, after, .. } => (left.as_ref().clone(), after, false),
            Shape::NearestJoin { left, after, .. } => (left.as_ref().clone(), after, true),
            _ => return Err(super::OTHER_SHAPE.into()),
        };
        let position = spatial_join_step::left_position_step(nearest, after.as_ref().map(|c| c.left.as_ref()))
            .map_err(nearest_refusal)?;
        apply_position(&mut shape, position)?;
        Ok(Query { predicate: self.predicate.clone(), shape, staged: self.staged.clone(), section_after: None })
    }

    /// Execution needs the origin even when the caller's projection hides it.
    pub fn join_left(&self) -> Result<Query, String> {
        let mut query = self.join_selection()?;
        let (Shape::Rows { project, .. } | Shape::Text { project, .. } | Shape::Vector { project, .. } | Shape::Spatial { project, .. }) = &mut query.shape
            else { return Err(super::OTHER_SHAPE.into()) };
        *project = Projection::All;
        Ok(query)
    }

    /// A complete nearest list, looking one hit ahead for evidence of more.
    /// Null and empty origins skip the probe. For a non-point origin the
    /// distance is measured from its nearest part.
    pub fn nearest_right(&self, row: &Row) -> ReadResult<Option<Query>> {
        let Shape::NearestJoin { origin, right, radius_m, per, .. } = &self.shape else { return Err(super::other_shape()) };
        if !spatial_join_step::distance_is_sound(radius_m.map(|r| r.0.to_bits())) {
            return Err(super::invalid_predicate("Invalid nearest radius"));
        }
        let Some(area) = nearest_operand(row, origin, *radius_m)? else { return Ok(None) };
        Ok(Some(right.probe(area, *per, None)))
    }

    /// The correlated nearest read's own bounds and both sides' shapes, against their tables. The left page
    /// is ordered rows or one exact ranking. An approximate or fused left ranking carries
    /// evidence that one right read per fact would not preserve.
    pub fn check_nearest(&self, left_def: &TableDef, right_def: &TableDef) -> Result<(), String> {
        let Shape::NearestJoin { left, right, radius_m, per, after, .. } = &self.shape else { return Err(super::OTHER_SHAPE.into()) };
        let ranking = left_ranking(left);
        let page = ranking.as_ref().map_or(LeftPage::Unsupported, |ranking| ranking.page);
        let cursor = after.as_ref().map(|after| (after.skip, after.right.is_some()));
        if let Some(fault) = spatial_join_step::nearest_fault(
            page, JOIN_LEFT_ROWS, *per, NEAREST_PER, radius_m.map(|r| r.0.to_bits()), self.join_scope(right), cursor,
        ) {
            return Err(nearest_refusal(fault));
        }
        self.check_join_left(left_def)?;
        check_spatial_index(right_def, &right.index)?;
        let area = SpatialArea::nearest_point(F64(0.0), F64(0.0), *radius_m);
        right.probe(area, *per, None).check(right_def)
    }

    fn check_join_left(&self, def: &TableDef) -> Result<(), String> {
        let origin = self.join_origin(def).ok_or("A spatial join needs a point or geometry origin")?;
        super::check_names(def, [(super::Use::Origin, origin)])
            .map_err(|_| format!("Table {} has no point or geometry column {origin}", def.table))?;
        self.join_projection().ok_or(super::OTHER_SHAPE)?.check(def)?;
        let selection = self.join_selection()?;
        match &selection.shape {
            Shape::Rows { after, .. } => selection.check_row_page(def, after.as_ref()),
            _ => selection.check(def),
        }
    }

    fn join_scope(&self, right: &JoinRight) -> Scope {
        Scope {
            section_cursor: self.section_after.is_some(),
            left_membership: self.predicate.has_membership(),
            right_membership: right.predicate.has_membership(),
        }
    }

    /// The join's own bounds and both sides' shapes, against their tables.
    pub fn check_join(&self, left: &TableDef, right_def: &TableDef) -> Result<(), String> {
        let (Shape::SpatialJoin { right, relation, distance_m, limit, after, .. }
            | Shape::CorrelatedSpatialJoin { right, relation, distance_m, limit, after, .. }) = &self.shape
            else { return Err(super::OTHER_SHAPE.into()) };
        relation.check_distance(*distance_m)?;
        let rows = if let Shape::CorrelatedSpatialJoin { left, .. } = &self.shape {
            left.join_left_limit()?
        } else {
            JOIN_LEFT_ROWS
        };
        if let Some(fault) = spatial_join_step::join_fault(
            *limit, MAX_ANSWER_ROWS, distance_m.map(|distance| distance.0.to_bits()), self.join_scope(right),
            after.as_ref().map(|after| after.skip), rows,
        ) {
            return Err(join_refusal(fault));
        }
        self.check_join_left(left)?;
        check_spatial_index(right_def, &right.index)?;
        let area = SpatialArea::Intersects { wkb: ground_point([0.0, 0.0]).wkb(), relation: *relation, distance_m: *distance_m };
        right.probe(area, *limit, None).check(right_def)
    }
}

/// The right side of a join reads a spatial index of its table.
fn check_spatial_index(def: &TableDef, name: &str) -> Result<(), String> {
    if !matches!(def.index(name).map(|index| &index.kind), Some(IndexKind::Spatial { .. })) {
        return Err(format!("Table {} has no spatial index {name}", def.table));
    }
    Ok(())
}

fn left_refusal(fault: LeftFault) -> String {
    match fault {
        LeftFault::Unsupported => "A join selects ordered rows or a text, exact vector or spatial ranking".into(),
        LeftFault::EmbeddedCursor => "A join resumes its left page through its own cursor".into(),
        LeftFault::Limit => format!("A join selects 1 to {JOIN_LEFT_ROWS} left facts"),
    }
}

/// The words of a refused correlated nearest read.
fn nearest_refusal(fault: NearestFault) -> String {
    use selection::Message;
    match selection::nearest_message(
        fault,
        "A correlated nearest distance must be finite and nonnegative",
        "A correlated nearest read resumes through its own cursor",
        "A correlated nearest read reads named places on both sides",
        "A correlated nearest cursor resumes only a matching left position",
    ) {
        Message::Left(issue) => left_refusal(issue),
        Message::Per => format!("A correlated nearest read lists 1 to {NEAREST_PER} facts per left fact"),
        Message::Fixed(detail) => detail.into(),
    }
}

/// The words of a refused spatial join.
fn join_refusal(fault: JoinFault) -> String {
    match fault {
        JoinFault::Limit => format!("A spatial join page holds 1 to {MAX_ANSWER_ROWS} pairs"),
        JoinFault::Distance => "A spatial join distance must be finite and nonnegative".into(),
        JoinFault::Section => "A spatial join resumes through its own cursor".into(),
        JoinFault::Membership => "A spatial join reads named places on both sides".into(),
        JoinFault::Cursor => "A spatial join cursor names a left fact past its page".into(),
    }
}

#[cfg(test)]
#[test]
fn a_stored_origin_that_exhausts_probe_preparation_is_not_a_bad_request() {
    let wkb = ground_point([1.0, 2.0]).wkb();
    use rtdb_value::error::{IncorrectKind, Kind, LimitKind};

    assert!(crate::spatial::stored_geometry(&wkb).is_ok());
    for (steps, bytes) in [(0, usize::MAX), (usize::MAX, 0)] {
        let limit = Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::RowCount));
        let Err(refused) = stored_region(&wkb, &mut GeometryWork::with_limits(steps, bytes)) else {
            panic!("stored region exceeded its allowance");
        };
        assert!(refused.is(&limit));
        let refused = geometry_origin(&wkb, Some(F64(10.0)), &mut GeometryWork::with_limits(steps, bytes)).unwrap_err();
        assert!(refused.is(&limit));
    }
}
