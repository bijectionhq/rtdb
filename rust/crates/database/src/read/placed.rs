//! Admission and source selection for reads across physical owners.

use std::sync::Arc;

use rtdb_format::log_record::shard::ShardId;
use rtdb_shard::{HeadPlacement as _, Marks};
use rtdb_value::{coord::Version, error::Result};
use rtdb_writer::runtime::FollowedOwners;

use super::{CapturedHead, DatabaseHandle, ReadAdmission};

impl ReadAdmission {
    /// A shard owner's state admitted under this read's committed family mask and the owner's own folded erases, both
    /// (SHARD-v2 R52, [`rtdb_shard::admit_owner`]): the one rule every owner read takes, which never waits on a resolution.
    pub fn admit_owner(&self, head: &CapturedHead) -> CapturedHead {
        rtdb_shard::admit_owner(head.fold(), &self.masks).into()
    }
}

impl DatabaseHandle {
    /// The port a follower reaches home by, `None` for a handle that follows none or was given none ([`DatabaseHandle::with_home_port`]).
    pub fn home_port(&self) -> Option<Arc<dyn rtdb_shard::ShardPort>> {
        self.follower.as_ref().and_then(|followed| followed.home.get().cloned())
    }

    /// The followed database's head of every shard, home's first (SHARD-v1 §4); home's alone at one shard. Each comes
    /// with the last version of its shard's stream the follower read, through which the shard is complete (V5).
    pub async fn follower_shard_heads(&self) -> Result<Vec<crate::sharded_read::FollowerPart>> {
        let runtime = self.follower_runtime()?.ok_or_else(super::follower_unavailable)?;
        let heads = match runtime.read.followed_owners().await? {
            Some(owners) => owners.heads,
            None => vec![(ShardId::HOME, runtime.read.applied_head().await?, Version(0))],
        };
        let marks = Arc::new(heads.first().map_or_else(Marks::default, |(_, home, _)| Marks::of_head(home)));
        let mut captured = Vec::with_capacity(heads.len());
        for (shard, head, streamed) in heads {
            captured.push(crate::sharded_read::FollowerPart {
                shard, head: head.into(), streamed: streamed.0, marks: Arc::clone(&marks),
            });
        }
        Ok(captured)
    }

    /// The read side of a certified follower over the database's shards (SHARD-v2 ix-placeset): the readers a writer's runtime
    /// would hand a read, built from the heads this follower folded of every owner and reaching home through its port
    /// ([`rtdb_shard::ShardReads::following`]), with every owner admitted under the family mask `admission` took. `None` for a
    /// handle that follows none, for one with no port to home, and for a database of one shard, whose reads take today's path.
    pub async fn follower_shard_reads(&self, admission: &ReadAdmission) -> Result<Option<rtdb_shard::ShardReads>> {
        let Some(followed) = &self.follower else { return Ok(None) };
        let Some(port) = followed.home.get() else { return Ok(None) };
        let runtime = self.follower_runtime()?.ok_or_else(super::follower_unavailable)?;
        let Some(FollowedOwners { heads, epoch, certificates }) = runtime.read.followed_owners().await? else { return Ok(None); };
        let Some((_, home, _)) = heads.first() else { return Ok(None); };
        let placement = home.meta.placement_view().clone();
        let mut reads = rtdb_shard::ShardReads::following(heads, placement, epoch, Arc::clone(port), Arc::clone(admission.family_closure()))?;
        reads.certificate_logs = Some(certificates);
        Ok(Some(reads))
    }

    /// The shard reads a read across shards runs under: this node's writer's, and at a certified follower with no writer of its
    /// own, the follower's ([`DatabaseHandle::follower_shard_reads`]).
    pub async fn shard_reads_under(&self, admission: &ReadAdmission) -> Result<Option<rtdb_shard::ShardReads>> {
        match self.shard_reads().await? {
            Some(reads) => Ok(Some(reads)),
            None => self.follower_shard_reads(admission).await,
        }
    }
}
