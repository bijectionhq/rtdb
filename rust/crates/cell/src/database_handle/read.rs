use rtdb_fold_persisted::meta::FoldMetaView;
use std::sync::Arc;

use super::read_capture::CapturedHead;
use {rtdb_value::{error::{Anomaly, Result}, position::WireBasis as Basis}, rtdb_store::read::KeyRange};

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

    /// The assigned follower's head of every shard, home's first (SHARD-v1 §4); home's alone at one shard. Each comes
    /// with the last version of its shard's stream the follower read, through which the shard is complete (V5).
    pub async fn follower_shard_heads(&self, owner: &Arc<()>) -> Result<Vec<super::sharded_read::FollowerPart>> {
        let heads = self.writes.follower_shard_heads(owner).await?;
        let mut captured = Vec::with_capacity(heads.len());
        for (shard, head, streamed) in heads {
            require_plain_follower(head.meta.as_ref())?;
            captured.push(super::sharded_read::FollowerPart { shard, head: head.into(), streamed: streamed.0 });
        }
        Ok(captured)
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
