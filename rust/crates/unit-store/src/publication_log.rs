use async_trait::async_trait;
use rtdb_store::{key::ObjectKey, error::Result};

/// The storage-region owner records an empty provider upload before bytes
/// may be submitted. The identity is retained until completion or abort.
#[async_trait]
pub trait PublicationLog: Send + Sync {
    async fn allocate_unit(&self, _key: &ObjectKey, _logical: &ObjectKey, _unit: rtdb_value::position::ServingPublication) -> Result<()> {
        Ok(())
    }
    async fn unit_attempt(&self, _key: &ObjectKey, _body: &[u8]) -> Result<Option<uuid::Uuid>> {
        Ok(None)
    }
    async fn active_unit_upload(&self, _key: &ObjectKey, _attempt: uuid::Uuid) -> Result<Option<String>> {
        Ok(None)
    }
    async fn unit_outcome(&self, _key: &ObjectKey, _attempt: uuid::Uuid, _upload: &str, _published: bool) -> Result<()> {
        Ok(())
    }

    async fn admit(&self, key: &ObjectKey, attempt: uuid::Uuid, upload: &str) -> Result<()>;
    /// A lost admit reply needs cancellation even if no bytes were sent.
    async fn settle(&self, key: &ObjectKey, attempt: uuid::Uuid, upload: &str, submitted: bool) -> Result<()>;
}
