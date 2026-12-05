//! Physical publication evidence supplied by a provider adapter.

use async_trait::async_trait;
use rtdb_value::position::{PhysicalObjectPublication, PhysicalObjectVersion, S3ObjectNamespace};

use rtdb_store::{key::ObjectKey, error::Result};

#[async_trait]
pub trait ProviderPublication: Send + Sync {
    /// Identifies a loose allocation by the S3 address this owner will use, including for names reserved before the
    /// first provider write.
    fn s3_publication_address(&self, key: &ObjectKey) -> Option<(S3ObjectNamespace, String)>;
    /// Observes the current provider version of a loose object owned by this store.
    /// Missing, inherited, packed or unversioned objects return no evidence.
    async fn retirement_version(&self, key: &ObjectKey) -> Result<Option<PhysicalObjectVersion>>;
    async fn retirement_publication(&self, key: &ObjectKey) -> Result<Option<PhysicalObjectPublication>> {
        Ok(self.retirement_version(key).await?.map(PhysicalObjectPublication::Version))
    }
}
