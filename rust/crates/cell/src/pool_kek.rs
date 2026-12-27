//! The generations of a pool's key-encryption key, which wraps the data keys of the pool's log segments.
//!
//! Control orders a rotation and a node of the pool runs it, because the bucket policy lets only a data node create such
//! a key. A rotation protects the segments that are created after it. Nothing here wraps an older segment's key again or
//! retires an older generation.

pub mod key_home;

use async_trait::async_trait;
use rtdb_store::register::Pool;
use rtdb_value::error::Result;
use serde::{Deserialize, Serialize};

/// What Control asks one node about its own pool.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum PoolKekRequest {
    /// Which generation is the newest one.
    Newest,
    /// To replace generation `from` by its successor. A repeat finds the successor and creates nothing.
    Replace { from: u32 },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum PoolKekAnswer {
    Newest { generation: u32 },
    /// Both key buckets hold the successor `by`, created now or by an earlier request.
    Replaced { by: u32 },
    /// Nothing changed: the newest generation is neither the named one nor its successor.
    Other { newest: u32 },
}

/// The key home of a serving node, as far as Control may use it.
#[async_trait]
pub trait PoolKeks: Send + Sync {
    /// Answers `request` for `pool`, which is the node's own.
    async fn answer(&self, pool: &Pool, request: PoolKekRequest) -> Result<PoolKekAnswer>;
}
