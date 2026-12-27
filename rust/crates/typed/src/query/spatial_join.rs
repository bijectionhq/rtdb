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
//!
//! A correlated nearest read (`Shape::NearestJoin`) composes the same way
//! over a left ranked page: text, exact vector or spatial. It keeps the left
//! ranking's order and reads, for each left fact, the right facts nearest the
//! point in its origin column within a radius, as one ordinary distance read
//! of at most [`NEAREST_PER`] facts. Each right read is complete, so a page
//! always ends after its last left fact and resumes the left ranking alone.

use rtdb_geometry::{Coords, Geometry, GeometrySpace, Kind as GeometryKind};
use serde::{Deserialize, Serialize};

use rtdb_value::coord::Cut;

use super::{Nearness, Projection, Query, RankedCursor, Shape, SpatialArea, Staged, answer_admission as admission, check_ranked_cut};
use crate::{
    filter::Predicate,
    model::{F64, IndexKind, MAX_ANSWER_ROWS, TableDef, Value},
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod spatial_join_step;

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
    /// After validating the individual rankings, check whether a page
    /// continued the pending probe, skipped completed left rows or moved
    /// to a strictly later left ranking.
    pub fn admits_progress(
        area: &super::SpatialArea, start: Option<&Self>, next: Option<&Self>,
        pending: Option<&super::RankedCursor>, right_len: usize, pairs: usize, limit: u32,
    ) -> bool {
        let prior_left = start.and_then(|cursor| cursor.left.as_ref());
        let start = start.map(|cursor| Start { skip: cursor.skip, has_right: cursor.right.is_some() });
        let next = next.map(|cursor| Continuation {
            skip: cursor.skip,
            right_matches: cursor.right.as_ref() == pending,
            same_left: cursor.left.as_ref() == prior_left,
            later_left: cursor.left.as_ref().is_some_and(|left| {
                super::RankedPageOrder::spatial(area).advances(prior_left, left)
            }),
        });
        spatial_join_step::admits(start, pending.is_some(), next, right_len, pairs, limit, JOIN_LEFT_ROWS)
    }

    /// Check the cut of the complete continuation, including both embedded rankings.
    pub fn check_cut(&self, cut: Cut) -> rtdb_value::error::Result<()> {
        check_ranked_cut(self.cut, cut)?;
        for cursor in self.left.iter().chain(&self.right) { cursor.check_cut(cut)?; }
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
    index: &'a str,
    project: &'a Projection,
    page: LeftPage,
}

fn left_ranking(left: &Shape) -> Option<LeftRanking<'_>> {
    let (rank, index, project, limit, after) = match left {
        Shape::Text { index, project, limit, after, .. } => (LeftRank::Text, index, project, limit, after),
        Shape::Spatial { index, project, limit, after, .. } => (LeftRank::Spatial, index, project, limit, after),
        Shape::Vector { index, project, limit, after, near, .. } => {
            let rank = match near {
                Some(Nearness::Exact) => LeftRank::ExactVector,
                Some(Nearness::Approximate { .. }) => LeftRank::ApproximateVector,
                None => LeftRank::ImplicitVector,
            };
            (rank, index, project, limit, after)
        }
        _ => return None,
    };
    Some(LeftRanking { index, project, page: spatial_join_step::nearest_page(rank, *limit, after.is_some()) })
}

impl Query {
    /// The join's left page: its own index and area, every column, so each
    /// fact's geometry is at hand, and the left cursor of `after`.
    pub fn join_left(&self) -> Result<Query, String> {
        let Shape::SpatialJoin { index, area, after, .. } = &self.shape else { return Err(super::OTHER_SHAPE.into()) };
        Ok(Query {
            predicate: self.predicate.clone(),
            shape: Shape::Spatial {
                index: index.clone(), area: area.clone(), project: Projection::All, limit: JOIN_LEFT_ROWS,
                after: after.as_ref().and_then(|after| after.left.clone()),
            },
            staged: self.staged.clone(),
            section_after: None,
        })
    }

    /// The right read of one left fact's stored geometry, at most `limit`
    /// matches from `after`. None when the fact holds no geometry there.
    pub fn join_right(&self, geometry: Option<&Value>, after: Option<RankedCursor>, limit: u32) -> Result<Option<Query>, String> {
        let Shape::SpatialJoin { right, distance_m, .. } = &self.shape else { return Err(super::OTHER_SHAPE.into()) };
        let wkb = match geometry {
            Some(Value::Point { lon, lat }) =>
                Geometry::new(GeometryKind::Point, Coords::Point([lon.0, lat.0]), GeometrySpace::wgs84_xy()).wkb(),
            Some(Value::Geometry(wkb)) => wkb.clone(),
            _ => return Ok(None),
        };
        Ok(Some(Query {
            predicate: right.predicate.clone(),
            shape: Shape::Spatial {
                index: right.index.clone(), area: SpatialArea::Intersects { wkb, distance_m: *distance_m },
                project: right.project.clone(), limit, after,
            },
            staged: right.staged.clone(),
            section_after: None,
        }))
    }

    /// Every predicate the join reads: its left and right sides.
    pub(super) fn join_predicates(&self) -> Option<[&Predicate; 2]> {
        let (Shape::SpatialJoin { right, .. } | Shape::NearestJoin { right, .. }) = &self.shape else { return None };
        Some([&self.predicate, &right.predicate])
    }

    /// The index of a correlated nearest read's left ranking.
    pub fn nearest_left_index(&self) -> Option<&str> {
        let Shape::NearestJoin { left, .. } = &self.shape else { return None };
        Some(left_ranking(left)?.index)
    }

    /// A correlated nearest read's left page: its ranked shape with every column, so each fact's origin is at
    /// hand, resumed at the left position of `after`.
    pub fn nearest_left(&self) -> Result<Query, String> {
        let Shape::NearestJoin { left, after: cursor, .. } = &self.shape else { return Err(super::OTHER_SHAPE.into()) };
        let mut shape = left.as_ref().clone();
        if let Shape::Text { after, project, .. } | Shape::Vector { after, project, .. }
            | Shape::Spatial { after, project, .. } = &mut shape
        {
            *after = cursor.as_ref().and_then(|cursor| cursor.left.clone());
            *project = Projection::All;
        }
        Ok(Query { predicate: self.predicate.clone(), shape, staged: self.staged.clone(), section_after: None })
    }

    /// The right read of the `per` facts nearest one left fact's origin within the radius. Its window looks one
    /// fact ahead, so its cursor is set exactly when another fact lies within the radius. None when the origin
    /// is null or an empty geometry (such as `POINT EMPTY`). A point origin uses [`SpatialArea::Near`]; a non-point
    /// geometry origin uses [`SpatialArea::NearGeometry`], measuring geodesic distance from its nearest part.
    pub fn nearest_right(&self, origin: Option<&Value>) -> Result<Option<Query>, String> {
        let Shape::NearestJoin { right, radius_m, per, .. } = &self.shape else { return Err(super::OTHER_SHAPE.into()) };
        let area = match origin {
            Some(Value::Geometry(wkb)) => {
                let shape = rtdb_index::spatial::admitted_shape(wkb)
                    .map_err(|refusal| format!("A geometry that a row holds cannot be read: {refusal}"))?;
                if shape.is_empty() {
                    let _ = spatial_join_step::origin_point::<F64>(Some(Origin::Null));
                    return Ok(None);
                }
                match shape.coords {
                    Coords::Point([lon, lat]) => {
                        let Some((lon, lat)) = spatial_join_step::origin_point(Some(Origin::Point(F64(lon), F64(lat))))
                            .map_err(|()| "A correlated nearest origin is a point or geometry column".to_owned())? else {
                            return Ok(None);
                        };
                        SpatialArea::Near { lon, lat, radius_m: *radius_m }
                    }
                    _ => SpatialArea::NearGeometry { wkb: wkb.clone(), radius_m: *radius_m },
                }
            }
            other => {
                let origin = other.map(|value| match value {
                    Value::Null => Origin::Null,
                    Value::Point { lon, lat } => Origin::Point(*lon, *lat),
                    _ => Origin::Other,
                });
                let Some((lon, lat)) = spatial_join_step::origin_point(origin)
                    .map_err(|()| "A correlated nearest origin is a point or geometry column".to_owned())? else {
                    return Ok(None);
                };
                SpatialArea::Near { lon, lat, radius_m: *radius_m }
            }
        };
        Ok(Some(Query {
            predicate: right.predicate.clone(),
            shape: Shape::Spatial {
                index: right.index.clone(), area,
                project: right.project.clone(), limit: *per, after: None,
            },
            staged: right.staged.clone(),
            section_after: None,
        }))
    }

    /// The correlated nearest read's own bounds and both sides' shapes, against their tables. The left ranking
    /// is exact and single: text, exact vector or spatial. An approximate or fused left ranking carries
    /// evidence that one right read per fact would not preserve.
    pub fn check_nearest(&self, left_def: &TableDef, right_def: &TableDef) -> Result<(), String> {
        let Shape::NearestJoin { left, origin, right, radius_m, per, after } = &self.shape else { return Err(super::OTHER_SHAPE.into()) };
        let ranking = left_ranking(left);
        let page = ranking.as_ref().map_or(LeftPage::Unsupported, |ranking| ranking.page);
        let cursor = after.as_ref().map(|after| (after.skip, after.right.is_some()));
        if let Some(fault) = spatial_join_step::nearest_fault(
            page, JOIN_LEFT_ROWS, *per, NEAREST_PER, radius_m.0.to_bits(), self.join_scope(right), cursor,
        ) {
            return Err(match fault {
                NearestFault::Left(LeftFault::Unsupported) =>
                    "A correlated nearest read ranks its left facts by text, exact vector or spatial index".into(),
                NearestFault::Left(LeftFault::EmbeddedCursor) =>
                    "A correlated nearest read resumes its left ranking through its own cursor".into(),
                NearestFault::Left(LeftFault::Limit) =>
                    format!("A correlated nearest page ranks 1 to {JOIN_LEFT_ROWS} left facts"),
                NearestFault::Per => format!("A correlated nearest read lists 1 to {NEAREST_PER} facts per left fact"),
                NearestFault::Radius => "A correlated nearest distance must be finite and nonnegative".into(),
                NearestFault::Section => "A correlated nearest read resumes through its own cursor".into(),
                NearestFault::Membership => "A correlated nearest read reads named places on both sides".into(),
                NearestFault::Cursor => "A correlated nearest cursor resumes only its left ranking".into(),
            });
        }
        super::check_names(left_def, [(super::Use::Origin, origin.as_str())])
            .map_err(|_| format!("Table {} has no point or geometry column {origin}", left_def.table))?;
        if !matches!(right_def.index(&right.index).map(|index| &index.kind), Some(IndexKind::Spatial { .. })) {
            return Err(format!("Table {} has no spatial index {}", right_def.table, right.index));
        }
        ranking.ok_or(super::OTHER_SHAPE)?.project.check(left_def)?;
        self.nearest_left()?.check(left_def)?;
        let probe = self.nearest_right(Some(&Value::Point { lon: F64(0.0), lat: F64(0.0) }))?
            .ok_or(super::OTHER_SHAPE)?;
        probe.check(right_def)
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
        let Shape::SpatialJoin { right, distance_m, limit, after, project, .. } = &self.shape else { return Err(super::OTHER_SHAPE.into()) };
        if let Some(fault) = spatial_join_step::join_fault(
            *limit, MAX_ANSWER_ROWS, distance_m.map(|distance| distance.0.to_bits()), self.join_scope(right),
            after.as_ref().map(|after| after.skip), JOIN_LEFT_ROWS,
        ) {
            return Err(match fault {
                JoinFault::Limit => format!("A spatial join page holds 1 to {MAX_ANSWER_ROWS} pairs"),
                JoinFault::Distance => "A spatial join distance must be finite and nonnegative".into(),
                JoinFault::Section => "A spatial join resumes through its own cursor".into(),
                JoinFault::Membership => "A spatial join reads named places on both sides".into(),
                JoinFault::Cursor => "A spatial join cursor names a left fact past its page".into(),
            });
        }
        project.check(left)?;
        if !matches!(right_def.index(&right.index).map(|index| &index.kind), Some(IndexKind::Spatial { .. })) {
            return Err(format!("Table {} has no spatial index {}", right_def.table, right.index));
        }
        self.join_left()?.check(left)?;
        let probe = self.join_right(Some(&Value::Point { lon: F64(0.0), lat: F64(0.0) }), None, *limit)?
            .ok_or(super::OTHER_SHAPE)?;
        probe.check(right_def)
    }
}
