//! A shard's flush, as the stage-1 topology asks for it (SHARD-v1 §8): before a merge whose receiver is past the
//! giver's tail, before a fork or a restore takes every shard from its roots, and when a shard's own frames above its
//! root exceed its `U`.

use rtdb_fold_persisted::pages::ShardRoot;
use rtdb_value::{error::Result, position::Version};

use super::ShardWriter;

/// Flushes one shard writer into its own catalog (SHARD-v1 §8 "Flush").
#[async_trait::async_trait]
pub trait ShardFlush: Send + Sync {
    /// Flushes `writer`'s live index through at least the version `through` into its catalog, named under its catalog
    /// id with its places' level-0 parts, publishes the root, rebases `writer` on it, and returns the root as the root
    /// of roots lists it: its frontier at or above `through`, and the log position its replay resumes after.
    async fn flush(&self, writer: &mut ShardWriter, through: Version) -> Result<ShardRoot>;
}
