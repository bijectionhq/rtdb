//! Requests and answers for [`crate::Database::read`].
//! [`Shape::SpatialJoin`] probes from the left spatial index's geometry.
//! [`Shape::CorrelatedSpatialJoin`] chooses a separate origin column on an ordered or ranked left page.
//! [`Shape::NearestJoin`] accepts an optional closed radius in metres. Use `None` for unbounded kNN.
//!
//! A caller that does not trust an answer checks it against its query with the admission modules, which decide over values alone.
//! The `checked_*` functions give the bytes that a part of an answer is charged.
pub use rtdb_read::query::{
    AggregateFragment, Answer, ComponentRanks, FuseComponent, FuseRank, FusedHit, Group, GroupFragment,
    JOIN_LEFT_ROWS, JoinCursor, JoinLeft, JoinRight, MAX_FUSE_COMPONENTS, MAX_FUSE_WINDOW, MAX_SPATIAL_CANDIDATES,
    MAX_STAGED_BYTES, MAX_STAGED_EDITS, MAX_WKB_BYTES, Measure, MeasureFragment, NEAREST_PER, Nearness,
    Projection, Query, Rank, RankedCursor, RankedPage, RankedPageMeta, RankedPageOrder, RankedPosition,
    RankedHitKey, ReadFootprint, SeriesDirection, Shape, SpatialArea, SpatialRelation, SpatialRowScorer, Staged, TextServed,
    VectorRoute, VectorServed, answer_admission, beyond_ceiling, checked_described_bytes, checked_fused_report_bytes,
    checked_keyset_bytes, checked_ranked_cursor_bytes, checked_ranked_page_meta_bytes, effective_limit, fusion_score,
    page_admission, row_admission, row_admission_step, series_admission,
};

/// The contributors behind a held count, and the check that a page of them follows the last one.
pub mod count_contributors {
    pub use rtdb_read::count_contributors::{Contributor, Occurrence, PAGE_OCCURRENCES, Page, Position, Request, admits_page};
}
