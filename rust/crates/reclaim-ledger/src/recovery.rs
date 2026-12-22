//! Adapts the log recovery history medium to custody of sealed unit bytes.

use async_trait::async_trait;
use bytes::Bytes;
use rtdb_blob::{ObjectKey, error::Result};
use rtdb_log::recovery_history::RecoveryHistory;
use rtdb_unit_store::unit_store::RecoveryCopies;

pub struct RecoveryArchive(pub RecoveryHistory);

#[async_trait]
impl RecoveryCopies for RecoveryArchive {
    fn bucket_name(&self) -> &str { self.0.bucket_name() }

    async fn ship(&self, key: &ObjectKey, sealed: Bytes) -> Result<()> {
        self.0.ship(key, sealed).await
    }

    async fn read(&self, key: &ObjectKey) -> Result<Option<Bytes>> {
        self.0.read(key).await
    }

    async fn retire(&self, key: &ObjectKey) -> Result<()> {
        self.0.retire(key).await
    }
}
