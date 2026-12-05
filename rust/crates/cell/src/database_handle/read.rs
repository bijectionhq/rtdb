use rtdb_fold_persisted::meta::FoldMetaView;
use std::sync::Arc;

use crate::read_capture::CapturedHead;
use rtdb_types::{Anomaly, Result, rtdb_v1::Basis, store::read::KeyRange};
use tokio::sync::{MutexGuard, TryLockError};

use super::{DatabaseControl, DatabaseHandle};
use crate::read_progress::{self, InflightBasis};

impl DatabaseControl {
    pub async fn lock(&self) -> MutexGuard<'_, rtdb_writer::MultiDatabase> {
        self.0.lock().await
    }

    pub fn try_lock(&self) -> std::result::Result<MutexGuard<'_, rtdb_writer::MultiDatabase>, TryLockError> {
        self.0.try_lock()
    }
}

impl DatabaseHandle {
    pub async fn assign_follower(&self, owner: &Arc<()>) -> Result<()> {
        let mut database = self.database.lock().await;
        database.assign_follower(owner).await?;
        require_plain_follower(database.follower_head(owner)?.meta.as_ref())
    }

    pub async fn follower_head(&self, owner: &Arc<()>) -> Result<CapturedHead> {
        let head = self.database.lock().await.follower_head(owner)?;
        require_plain_follower(head.meta.as_ref())?;
        Ok(head.into())
    }

    pub async fn follower_progress(&self, owner: &Arc<()>) -> Result<(Basis, u64)> {
        let mut database = self.database.lock().await;
        database.follower_head(owner)?;
        database.follower_writer_head(owner).await
    }

    pub async fn check_follower_store_basis(&self, owner: &Arc<()>, basis: Basis, ranges: &[KeyRange]) -> Result<()> {
        self.database.lock().await.check_follower_store_basis(owner, basis, ranges).await
    }

    pub async fn check_erased_since(&self, head: &CapturedHead, basis: &InflightBasis) -> Result<()> {
        read_progress::check_erased_since(&self.database.0, head.fold(), basis).await
    }
}

fn require_plain_follower(meta: &impl FoldMetaView) -> Result<()> {
    if meta.has_custody_groups() || meta.has_visibility_history() {
        return Err(Anomaly::unsupported("rtdb/follower-plain", "The follower requires a plain Multi database"));
    }
    Ok(())
}
