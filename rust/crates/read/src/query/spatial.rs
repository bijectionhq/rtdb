//! Spatial query admission and page progress.
use rtdb_schema::model::{ColumnType, IndexKind, TableDef};

use super::{Query, RankedPosition, Shape};
pub use crate::spatial::{
    Area, BoxRelation, MAX_SPATIAL_CANDIDATES, MAX_WKB_BYTES, RING_GROWTH, RegionPredicate, SpatialArea, SpatialRelation,
    SpatialRowScorer, cover_cell_in, of_row, point_leaf, posting_meeting, score_geometry_value, shape_cell_in, spatial_step, split,
};

/// What a spatial read asks of its table's index. A query without one is refused before anything is read.
pub struct SpatialPremise<'a> {
    pub column: &'a str,
    pub area: Area,
    /// The columns that the postings cover.
    pub filter_fields: &'a [String],
    /// Whether the column stores geometries, whose shapes post their cover cells.
    pub shapes: bool,
}

impl<'a> SpatialPremise<'a> {
    pub fn of(def: &'a TableDef, query: &Query) -> Result<Self, String> {
        let Shape::Spatial { index, area, .. } = &query.shape else { return Err(super::OTHER_SHAPE.into()) };
        Self::at(def, index, area)
    }

    pub fn at(def: &'a TableDef, index: &str, area: &SpatialArea) -> Result<Self, String> {
        let index = def.index(index).ok_or("No spatial projection")?;
        let IndexKind::Spatial { column, filter_fields } = &index.kind else { return Err("No spatial projection".into()) };
        let shapes = def.column(column).is_some_and(|column| column.ty == ColumnType::Geometry);
        let area = area.prepare()?;
        Ok(Self { column, area, filter_fields, shapes })
    }
}

/// What a region page does with the next entry in leaf order.
pub enum Met {
    Taken,
    /// Neither it nor any entry behind it can join the page.
    Behind,
    /// The page has no work left for it, and goes on after the position.
    Left(RankedPosition),
}
