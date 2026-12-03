use std::path::Path;

use rtdb_types::{Result, Timestamp, rtdb_v1::Basis};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::serving::backup_retired;

impl super::Node {
    pub async fn export_default_checkpoint(&self, _source: &str, _pin: Uuid, _basis: Basis, _until: Option<Timestamp>,
        _cancellation: &CancellationToken,
    ) -> Result<Vec<u8>> {
        Err(backup_retired())
    }

    pub async fn release_default_checkpoint(&self, _source: &str, _receipt: &[u8], _cancellation: &CancellationToken) -> Result<()> {
        Err(backup_retired())
    }

    pub async fn restore_default_checkpoint(&self, _source: &str, _destination: &str, _receipt: &[u8],
        _provisioned_parent: &Path, _cancellation: &CancellationToken,
    ) -> Result<Basis> {
        Err(backup_retired())
    }
}
