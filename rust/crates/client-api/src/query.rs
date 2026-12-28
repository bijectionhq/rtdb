//! Requests and answers for [`crate::Database::read`] and [`crate::Database::query_join`].
pub use rtdb_typed_model::query::{
    AggregateFragment, Answer, ComponentRanks, FuseComponent, FuseRank, FusedHit, Group, GroupFragment,
    JOIN_LEFT_ROWS, JoinCursor, JoinLeft, JoinRight, MAX_FUSE_COMPONENTS, MAX_FUSE_WINDOW, MAX_SPATIAL_CANDIDATES,
    MAX_STAGED_BYTES, MAX_STAGED_EDITS, MAX_WKB_BYTES, Measure, MeasureFragment, NEAREST_PER, Nearness,
    Projection, Query, Rank, RankedCursor, RankedPage, RankedPageMeta, RankedPageOrder, RankedPosition,
    ReadFootprint, SeriesDirection, Shape, SpatialArea, SpatialRelation, Staged, TextServed, VectorRoute,
    VectorServed,
};

pub mod equijoin {
    pub use rtdb_typed_model::query::{equijoin::MAX_JOIN_KEYS, join_mode::Mode};
}

pub mod join_chain {
    pub use rtdb_typed_model::query::join_chain::{MAX_RELATIONSHIPS, TupleColumn};
}

pub mod join_read {
    pub use rtdb_typed_model::query::join_read::{
        JOIN_FEATURE, Join, JoinAnswer, JoinMeasure, JoinOn, JoinOrder, JoinOutput, JoinQuery, JoinWindow, MAX_JOIN_ROWS,
        MAX_WINDOW_ORDERS, MAX_WINDOW_PARTITIONS, WindowOp,
    };
}
