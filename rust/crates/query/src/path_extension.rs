use std::sync::Arc;

use async_trait::async_trait;
use rtdb_types::{OwnedRelation, Result, SpatialGeometryEncoding};

use crate::QueryContext;

/// A side index over an owned path, which a transaction may require to cover its ordered cut before it commits.
#[async_trait]
pub trait PathExtension: Send + Sync {
    /// Refuses unless `path` is declared on `relation` over `columns` with `encoding`, and its index covers the cut `context` reads.
    async fn require_path_ready(
        &self, context: Arc<QueryContext>, owner: &str, relation: &OwnedRelation, path: &OwnedRelation,
        columns: &[String], encoding: SpatialGeometryEncoding,
    ) -> Result<()>;
}
