use async_trait::async_trait;
use rtdb_types::search_staging::SearchStagingOwner;

use crate::storage::ObjectStore;

/// A store's part in search: who owns a run staged in it, and whether a derived file must be published with its
/// provider version. A store hands it out from [`ObjectStore::search_staging`]; one without it stages nothing.
#[async_trait]
pub trait SearchStaging: Send + Sync {
    /// Returns the writer registration that owns a staged search run in this storage.
    /// `Ok(None)` is reserved for volatile storage whose runs disappear with the store.
    /// Stores without a staging owner or volatile lifetime return `Unsupported`.
    async fn search_staging_owner(&self) -> rtdb_types::Result<Option<SearchStagingOwner>> {
        Err(unsupported_search_staging())
    }
    fn requires_search_publication(&self) -> bool { false }
}

struct NoSearchStaging;

impl SearchStaging for NoSearchStaging {}

/// The search staging `store` hands out, or one that stages nothing.
pub fn of(store: &dyn ObjectStore) -> &dyn SearchStaging {
    store.search_staging().unwrap_or(&NoSearchStaging)
}

/// Returns the unsupported anomaly for a store attachment with no recoverable search staging owner.
pub fn unsupported_search_staging() -> rtdb_types::Anomaly {
    rtdb_types::Anomaly::unsupported("rtdb.storage/search-staging-unsupported", "This store has no recoverable search staging owner")
}
