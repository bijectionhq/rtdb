//! Requests and answers for [`crate::Database::read`].
//! [`Shape::NearestJoin`] accepts an optional closed radius in metres. Use `None` for unbounded kNN.
pub use rtdb_typed_model::query::{
    AggregateFragment, Answer, ComponentRanks, FuseComponent, FuseRank, FusedHit, Group, GroupFragment,
    JOIN_LEFT_ROWS, JoinCursor, JoinLeft, JoinRight, MAX_FUSE_COMPONENTS, MAX_FUSE_WINDOW, MAX_SPATIAL_CANDIDATES,
    MAX_STAGED_BYTES, MAX_STAGED_EDITS, MAX_WKB_BYTES, Measure, MeasureFragment, NEAREST_PER, Nearness,
    Projection, Query, Rank, RankedCursor, RankedPage, RankedPageMeta, RankedPageOrder, RankedPosition,
    ReadFootprint, SeriesDirection, Shape, SpatialArea, SpatialRelation, Staged, TextServed, VectorRoute,
    VectorServed,
};
