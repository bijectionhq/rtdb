//! Passive core lease-release handler taking a bare [`PendingRelease`] (cross-pass X7-c, X7-w,
//! X7-k, X7-r, X7-r').
//!
//! Reads NO database head and never sees Pass C's `Release` wrapper (`DueRunner` applies the
//! `End{Dropped}` head gate to `Release::AtEnd` alone before handing over `&PendingRelease`).

use std::sync::Arc;

use rtdb_source_state::PendingRelease;

use crate::{LeaseReleaseOutcome, SourceKinds, UpstreamOutage};

/// Passive handler executing one durable lease release as a pool-level purpose without waking the
/// database (X7-w, X7-r').
#[derive(Clone)]
pub struct LeaseRelease {
    kinds: Arc<SourceKinds>,
}

impl LeaseRelease {
    pub fn new(kinds: Arc<SourceKinds>) -> Self {
        Self { kinds }
    }

    pub async fn execute(
        &self,
        pending: &PendingRelease,
    ) -> std::result::Result<LeaseReleaseOutcome, UpstreamOutage> {
        self.kinds.release(pending).await
    }
}
