use async_trait::async_trait;
use rtdb_query::ranked_ivf::{RankedCatalog, Target};
use rtdb_types::{Result, Timestamp};
use tokio_util::sync::CancellationToken;

use crate::{QueryView, cut::QuerySource};

/// Ranked IVF reads, served by an attachment whose catalog publishes ranked index files.
#[async_trait]
pub trait RankedIvf: Send + Sync {
    async fn query_ranked_ivf(
        &self, source: QuerySource, target: &Target, now: Timestamp, cancellation: &CancellationToken,
    ) -> Result<(QueryView, Box<dyn RankedCatalog>)>;
}
