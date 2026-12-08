use rtdb_fold_persisted::meta::FoldMeta;
use std::sync::Arc;

use super::read_capture::CapturedHead;
use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, coord::Cut as Basis};

use super::DatabaseHandle;
use super::read_progress::{self, InflightBasis};
use crate::replica::ReplicaHandle;

impl DatabaseHandle {
    pub async fn assign_follower(&self, owner: &Arc<()>) -> Result<()> {
        let seed = self.writes.assign_follower(owner).await?;
        let head = seed.follower.head().ok_or_else(follower_unavailable)?;
        require_plain_follower(head.meta.as_ref())?;
        let replica = ReplicaHandle::spawn_masked(
            seed.follower,
            seed.erasure_reader,
            seed.erase_ledger_bytes,
        );
        *self.replica.lock().unwrap_or_else(|e| e.into_inner()) = Some((Arc::downgrade(owner), replica));
        Ok(())
    }

    /// Reads the assigned follower's applied head directly from its [`ReplicaHandle`] monitor.
    pub async fn follower_head(&self, owner: &Arc<()>) -> Result<CapturedHead> {
        let replica = self.replica_for(owner)?;
        let applied = replica.applied();
        if let Some(fault) = applied.fault {
            return Err(fault);
        }
        let head = applied.head.ok_or_else(follower_unavailable)?;
        require_plain_follower(head.meta.as_ref())?;
        Ok(head.into())
    }

    /// The assigned follower's head of every shard, home's first (SHARD-v1 §4); home's alone at one shard. Each comes
    /// with the last version of its shard's stream the follower read, through which the shard is complete (V5).
    pub async fn follower_shard_heads(&self, owner: &Arc<()>) -> Result<Vec<super::sharded_read::FollowerPart>> {
        let (heads, markers) = self.writes.follower_shard_heads(owner).await?;
        let markers = std::sync::Arc::new(markers);
        let mut captured = Vec::with_capacity(heads.len());
        for (shard, head, streamed) in heads {
            require_plain_follower(head.meta.as_ref())?;
            captured.push(super::sharded_read::FollowerPart {
                shard, head: head.into(), streamed: streamed.0, markers: std::sync::Arc::clone(&markers),
            });
        }
        Ok(captured)
    }

    pub async fn follower_progress(&self, owner: &Arc<()>) -> Result<(Basis, u64)> {
        let replica = self.replica_for(owner)?;
        replica.catch_up_progress().await
    }

    pub async fn check_erased_since(&self, head: &CapturedHead, basis: &InflightBasis) -> Result<()> {
        read_progress::check_erased_since(self.writer(), head.fold(), basis).await
    }

    fn replica_for(&self, owner: &Arc<()>) -> Result<ReplicaHandle> {
        let guard = self.replica.lock().unwrap_or_else(|e| e.into_inner());
        let Some((assigned, replica)) = guard.as_ref() else {
            return Err(follower_unavailable());
        };
        if !assigned.ptr_eq(&Arc::downgrade(owner)) {
            return Err(follower_unavailable());
        }
        Ok(replica.clone())
    }
}

fn follower_unavailable() -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb/follower-unavailable", "An exclusive local Multi follower is required")
}

fn require_plain_follower(meta: &FoldMeta) -> Result<()> {
    if meta.has_visibility_history() {
        return Err(Anomaly::unsupported("rtdb/follower-plain", "The follower requires a plain Multi database"));
    }
    Ok(())
}
