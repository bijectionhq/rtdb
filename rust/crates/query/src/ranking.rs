use std::sync::Arc;

use rtdb_query_scan::{RankedRow, rank_cutoff::RankKey};
use rtdb_query_columnar::ColumnBatch;
use rtdb_value::time::RowVersion;

use crate::ResolvedSearchRow;

/// One visible payload whose score and SQL predicates were evaluated by the verifier.
pub struct VerifiedRankRow {
    pub(crate) key: RankKey,
    pub(crate) row: ResolvedSearchRow,
    pub(crate) projection: Option<VerifiedRankProjection>,
}

pub(crate) struct VerifiedRankProjection {
    pub(crate) columns: Arc<[rtdb_plan::ColumnId]>,
    pub(crate) batch: ColumnBatch,
}

impl VerifiedRankRow {
    pub fn version(&self) -> RowVersion { self.row.version }
    pub fn score(&self) -> f64 { self.key.score }
}

impl RankedRow for VerifiedRankRow {
    fn version(&self) -> RowVersion { self.row.version }
    fn rank_key(&self) -> RankKey { self.key }
}
