//! Native spatial joins at one cut. A join pairs the facts of a left
//! spatial index page with the facts of a right spatial index whose stored
//! geometry meets each left geometry, or lies within a geodesic distance of
//! it. Both sides are ordinary spatial reads: the left page selects its
//! facts by its own area, and each left fact's geometry becomes the
//! `Intersects` area of one right read. Each side therefore keeps its index
//! cover, canonical deduplication, exact predicate, labels, staged overlay
//! and footprint, and no side scans a partition.
//!
//! Pairs follow the left page's order, then each right read's leaf order.
//! A page holds at most `limit` pairs. It ends inside one left fact's
//! matches when they are dense, and its cursor then resumes that fact's
//! right read; otherwise it resumes the left page after the facts it
//! completed. Every left page reads at most [`JOIN_LEFT_ROWS`] facts, and
//! every right read inspects at most [`super::MAX_SPATIAL_CANDIDATES`]
//! candidates, so a page's work is bounded.

use rtdb_geometry::{Coords, Geometry, GeometrySpace, Kind as GeometryKind};
use serde::{Deserialize, Serialize};

use rtdb_value::coord::Cut;

use super::{Projection, Query, RankedCursor, Shape, SpatialArea, Staged, check_ranked_cut};
use crate::{
    filter::Predicate,
    model::{F64, IndexKind, MAX_ANSWER_ROWS, TableDef, Value},
};

/// The left facts one join page reads. A page that pairs none of them
/// still advances past them.
pub const JOIN_LEFT_ROWS: u32 = 32;

/// The right side of a join: a spatial index of a table, read at the same
/// cut, with its own places, filter, valid-time selection and staged edits.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct JoinRight {
    pub predicate: Predicate,
    pub index: String,
    pub project: Projection,
    pub staged: Staged,
}

/// Where a join page resumes: the cut and reader generation it is bound to,
/// the left page it read, the left facts of that page it completed, and the
/// right read of the next left fact, if that read stopped inside its
/// matches. The cut and generation bind a cursor that holds no ranked
/// cursor, so its skip counts the same left page. Generation is a digest
/// of the request, reader, indexes, position and any pending fact.
/// Callers crossing a trust boundary must authenticate the complete cursor.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct JoinCursor {
    pub cut: Cut,
    pub generation: [u8; 32],
    pub left: Option<RankedCursor>,
    pub skip: u32,
    pub right: Option<RankedCursor>,
}

impl JoinCursor {
    /// Validates the cursor and the ranked cursors it holds against the read's cut and reader generation.
    pub fn check(&self, cut: Cut, generation: [u8; 32]) -> rtdb_value::error::Result<()> {
        check_ranked_cut(self.cut, cut)?;
        for cursor in self.left.iter().chain(&self.right) { cursor.check_cut(cut)?; }
        if self.generation != generation {
            return Err(rtdb_value::error::Anomaly::from_code(
                rtdb_value::error::Kind::Conflict(rtdb_value::error::ConflictKind::RankedContinuationStale).code(),
                "The join cursor no longer names this read and position",
            ));
        }
        Ok(())
    }
}

impl Query {
    /// The join's left page: its own index and area, every column, so each
    /// fact's geometry is at hand, and the left cursor of `after`.
    pub fn join_left(&self) -> Query {
        let Shape::SpatialJoin { index, area, after, .. } = &self.shape else { unreachable!() };
        Query {
            predicate: self.predicate.clone(),
            shape: Shape::Spatial {
                index: index.clone(), area: area.clone(), project: Projection::All, limit: JOIN_LEFT_ROWS,
                after: after.as_ref().and_then(|after| after.left.clone()),
            },
            staged: self.staged.clone(),
            section_after: None,
        }
    }

    /// The right read of one left fact's stored geometry, at most `limit`
    /// matches from `after`. None when the fact holds no geometry there.
    pub fn join_right(&self, geometry: Option<&Value>, after: Option<RankedCursor>, limit: u32) -> Option<Query> {
        let Shape::SpatialJoin { right, distance_m, .. } = &self.shape else { unreachable!() };
        let wkb = match geometry? {
            Value::Point { lon, lat } =>
                Geometry::new(GeometryKind::Point, Coords::Point([lon.0, lat.0]), GeometrySpace::wgs84_xy()).wkb(),
            Value::Geometry(wkb) => wkb.clone(),
            _ => return None,
        };
        Some(Query {
            predicate: right.predicate.clone(),
            shape: Shape::Spatial {
                index: right.index.clone(), area: SpatialArea::Intersects { wkb, distance_m: *distance_m },
                project: right.project.clone(), limit, after,
            },
            staged: right.staged.clone(),
            section_after: None,
        })
    }

    /// Every predicate the join reads: its left and right sides.
    pub(super) fn join_predicates(&self) -> Option<[&Predicate; 2]> {
        let Shape::SpatialJoin { right, .. } = &self.shape else { return None };
        Some([&self.predicate, &right.predicate])
    }

    /// The join's own bounds and both sides' shapes, against their tables.
    pub fn check_join(&self, left: &TableDef, right_def: &TableDef) -> Result<(), String> {
        let Shape::SpatialJoin { right, distance_m, limit, after, project, .. } = &self.shape else { unreachable!() };
        if *limit == 0 || *limit > MAX_ANSWER_ROWS {
            return Err(format!("A spatial join page holds 1 to {MAX_ANSWER_ROWS} pairs"));
        }
        if distance_m.is_some_and(|distance| !distance.0.is_finite() || distance.0 < 0.0) {
            return Err("A spatial join distance must be finite and nonnegative".into());
        }
        if self.section_after.is_some() {
            return Err("A spatial join resumes through its own cursor".into());
        }
        if self.predicate.has_membership() || right.predicate.has_membership() {
            return Err("A spatial join reads named places on both sides".into());
        }
        if after.as_ref().is_some_and(|after| after.skip >= JOIN_LEFT_ROWS) {
            return Err("A spatial join cursor names a left fact past its page".into());
        }
        project.check(left)?;
        if !matches!(right_def.index(&right.index).map(|index| &index.kind), Some(IndexKind::Spatial { .. })) {
            return Err(format!("Table {} has no spatial index {}", right_def.table, right.index));
        }
        self.join_left().check(left)?;
        let probe = self.join_right(Some(&Value::Point { lon: F64(0.0), lat: F64(0.0) }), None, *limit)
            .expect("a point is a geometry");
        probe.check(right_def)
    }
}
