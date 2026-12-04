//! A store's provider publications: the S3 address it writes an object at, and the provider version that publishes an
//! object it owns. A store hands it out from [`ObjectStore::provider_publication`]; one without it publishes no
//! provider version.

use async_trait::async_trait;
use rtdb_types::{PhysicalObjectPublication, PhysicalObjectVersion, S3ObjectNamespace};

use rtdb_types::store::{ObjectKey, Result};
use crate::storage::ObjectStore;

#[async_trait]
pub trait ProviderPublication: Send + Sync {
    /// Identifies a loose allocation by the S3 address this owner will use, including for names reserved before the
    /// first provider write.
    fn s3_publication_address(&self, _key: &ObjectKey) -> Option<(S3ObjectNamespace, String)> { None }
    /// Observes the current provider version of a loose object owned by this store.
    /// Missing, inherited, packed or unversioned objects return no evidence.
    async fn retirement_version(&self, _key: &ObjectKey) -> Result<Option<PhysicalObjectVersion>> { Ok(None) }
    async fn retirement_publication(&self, key: &ObjectKey) -> Result<Option<PhysicalObjectPublication>> {
        Ok(self.retirement_version(key).await?.map(PhysicalObjectPublication::Version))
    }
}

struct NoProviderPublication;

impl ProviderPublication for NoProviderPublication {}

/// The provider publications `store` hands out, or none.
pub fn of(store: &dyn ObjectStore) -> &dyn ProviderPublication {
    store.provider_publication().unwrap_or(&NoProviderPublication)
}
