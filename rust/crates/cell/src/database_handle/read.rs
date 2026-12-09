use std::sync::Arc;

use rtdb_effects::Tick;
use rtdb_value::{error::{Anomaly, Result}, coord::Cut as Basis};

use super::read_capture::CapturedHead;
use super::DatabaseHandle;
use super::read_progress::{self, InflightBasis};

/// The least cut a read must see, and until when a followed database may take to apply it.
#[derive(Clone, Copy, Debug)]
pub struct MinCut {
    pub position: u64,
    pub until: Tick,
}

impl MinCut {
    /// Refuses `rtdb/basis-ahead` unless `head` is at or above the cut.
    pub fn admits(&self, head: &CapturedHead) -> Result<()> {
        if head.cut().basis.position() < self.position {
            return Err(basis_ahead(self.position));
        }
        Ok(())
    }
}

impl DatabaseHandle {
    /// Whether this handle follows its database through a replica rather than writing it.
    pub fn follows(&self) -> bool {
        self.follower.is_some()
    }

    /// Refuses `rtdb/follower-unavailable` unless this handle follows its database.
    pub fn require_follows(&self) -> Result<()> {
        self.followed_handle().map(drop)
    }

    /// Whether the followed database's replica follows no further: it latched a log regression, a successor writer
    /// fenced its segment, or it was opened on a parked database. Its holder follows the database afresh.
    pub fn follower_ended(&self) -> bool {
        self.follower.as_ref().is_some_and(|followed| {
            let applied = followed.replica.applied();
            applied.ended || applied.fault.is_some()
        })
    }

    /// The followed database's applied head, read from its replica's monitor without waiting.
    pub fn follower_head(&self) -> Result<CapturedHead> {
        self.followed_handle()?.replica.head().map(CapturedHead::from)
    }

    /// The head a read that must see `min_cut` reads at: a followed database's applied head once its replica applied
    /// `min_cut`, waiting for it until `until`, and the writer's current head otherwise. Refused `rtdb/basis-ahead`
    /// when the head is still below `min_cut`: no read is ever answered below the cut it must see.
    pub async fn admitted_head(&self, min_cut: u64, until: Tick) -> Result<CapturedHead> {
        if let Some(followed) = &self.follower {
            return followed.replica.admitted(min_cut, until).await.map(CapturedHead::from);
        }
        let head = self.current_head().await?;
        MinCut { position: min_cut, until }.admits(&head)?;
        Ok(head)
    }

    /// The followed database's head of every shard, home's first (SHARD-v1 §4); home's alone at one shard. Each comes
    /// with the last version of its shard's stream the follower read, through which the shard is complete (V5).
    pub async fn follower_shard_heads(&self) -> Result<Vec<super::sharded_read::FollowerPart>> {
        let followed = self.followed_handle()?;
        let (heads, marks) = self.writes.follower_shard_heads(&followed.owner).await?;
        let marks = Arc::new(marks);
        let mut captured = Vec::with_capacity(heads.len());
        for (shard, head, streamed) in heads {
            captured.push(super::sharded_read::FollowerPart {
                shard, head: head.into(), streamed: streamed.0, marks: Arc::clone(&marks),
            });
        }
        Ok(captured)
    }

    /// Catches the followed database's replica up to the log head now, and answers the writer head's basis and stream
    /// version.
    pub async fn follower_progress(&self) -> Result<(Basis, u64)> {
        self.followed_handle()?.replica.progress().await
    }

    pub async fn check_erased_since(&self, head: &CapturedHead, basis: &InflightBasis) -> Result<()> {
        read_progress::check_erased_since(self.writer(), head.fold(), basis).await
    }

    fn followed_handle(&self) -> Result<&super::Followed> {
        self.follower.as_ref().ok_or_else(follower_unavailable)
    }
}

fn basis_ahead(min_cut: u64) -> Anomaly {
    Anomaly::from_code(rtdb_fold_persisted::errors::BASIS_AHEAD, "The head is below the cut the read must see")
        .with_context("min-cut", min_cut.into())
}

fn follower_unavailable() -> Anomaly {
    Anomaly::from_code(rtdb_writer::errors::FOLLOWER_UNAVAILABLE, "This database is not followed here")
}
