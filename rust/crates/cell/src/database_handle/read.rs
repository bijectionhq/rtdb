use rtdb_fold_persisted::meta::FoldMetaView;
use std::sync::Arc;

use super::read_capture::CapturedHead;
use {rtdb_value::{error::{Anomaly, Result}, position::WireBasis as Basis}, rtdb_types::store::read::KeyRange};

use super::DatabaseHandle;
use super::read_progress::{self, InflightBasis};

impl DatabaseHandle {
    pub async fn assign_follower(&self, owner: &Arc<()>) -> Result<()> {
        let head = self.writes.assign_follower(owner).await?;
        require_plain_follower(head.meta.as_ref())
    }

    pub async fn follower_head(&self, owner: &Arc<()>) -> Result<CapturedHead> {
        let head = self.writes.follower_head(owner).await?;
        require_plain_follower(head.meta.as_ref())?;
        Ok(head.into())
    }

    pub async fn follower_progress(&self, owner: &Arc<()>) -> Result<(Basis, u64)> {
        self.writes.follower_progress(owner).await
    }

    pub async fn check_follower_store_basis(&self, owner: &Arc<()>, basis: Basis, ranges: &[KeyRange]) -> Result<()> {
        self.writes.check_follower_store_basis(owner, basis, ranges).await
    }

    pub async fn check_erased_since(&self, head: &CapturedHead, basis: &InflightBasis) -> Result<()> {
        read_progress::check_erased_since(self.writer(), head.fold(), basis).await
    }
}

fn require_plain_follower(meta: &impl FoldMetaView) -> Result<()> {
    if meta.has_custody_groups() || meta.has_visibility_history() {
        return Err(Anomaly::unsupported("rtdb/follower-plain", "The follower requires a plain Multi database"));
    }
    Ok(())
}
