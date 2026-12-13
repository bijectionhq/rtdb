//! Admission and source selection for reads across physical owners.

use std::sync::Arc;

use rtdb_value::error::Result;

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
        use rtdb_shard::WriterShards as _;
        let followed = self.followed_handle()?;
        let (heads, marks) = self.writes.follower_shard_heads(&followed.owner).await?;
        let marks = Arc::new(marks);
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
        use rtdb_shard::WriterShards as _;
        let Some(followed) = &self.follower else { return Ok(None) };
        let Some(port) = followed.home.get() else { return Ok(None) };
        let parts = self.follower_shard_heads().await?;
        let Some(home) = parts.first() else { return Ok(None) };
        if !home.head.state().meta.placed() {
            return Ok(None);
        }
        let placement = home.head.shard_placement().clone();
        let epoch = followed.replica.applied().epoch;
        let parts = parts.into_iter()
            .map(|part| (part.shard, part.head.state().clone(), rtdb_value::coord::Version(part.streamed)));
        let mut reads = rtdb_shard::ShardReads::following(parts, placement, epoch, Arc::clone(port), Arc::clone(admission.family_closure()))?;
        reads.certificate_logs = Some(self.writes.certificate_logs().await?);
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
