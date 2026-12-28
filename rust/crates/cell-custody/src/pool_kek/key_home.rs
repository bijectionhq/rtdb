//! The adapter from Control's pool KEK requests to the key home that this node seals its segments with.

use std::sync::Arc;

use async_trait::async_trait;
use keyhome::Rotation;
use logkeeper_segment_keys::SegmentKeys;
use rtdb_keys::keyrings::map_keyhome_error;
use rtdb_cell_registers::pool_kek::{PoolKekAnswer, PoolKekRequest, PoolKeks};
use rtdb_store::register::Pool;
use rtdb_value::error::Result;

/// The KEK generations of the pools of one key home.
///
/// It shares the segment keys of the log client, so this node seals under a new generation at once. Every other node of
/// the pool finds it within `logkeeper_primitives::L_KEY`.
pub struct KeyHomePoolKeks(Arc<SegmentKeys>);

impl KeyHomePoolKeks {
    pub fn new(keys: Arc<SegmentKeys>) -> Self { Self(keys) }
}

#[async_trait]
impl PoolKeks for KeyHomePoolKeks {
    async fn answer(&self, pool: &Pool, request: PoolKekRequest) -> Result<PoolKekAnswer> {
        let refused = |error| map_keyhome_error(pool.as_str(), error);
        match request {
            PoolKekRequest::Newest => {
                let generation = self.0.group_kek_generation(pool.as_str()).await.map_err(refused)?;
                Ok(PoolKekAnswer::Newest { generation })
            }
            PoolKekRequest::Replace { from } => match self.0.rotate_group_kek(pool.as_str(), from).await.map_err(refused)? {
                Rotation::Replaced { by } => Ok(PoolKekAnswer::Replaced { by }),
                Rotation::Refused { newest } => Ok(PoolKekAnswer::Other { newest }),
            },
        }
    }
}
