//! The adapter from Control's pool KEK requests to the key home that this node seals its segments with.

use async_trait::async_trait;
use keyhome::Rotation;
use rtdb_keys::keyrings::map_keyhome_error;
use rtdb_cell_registers::pool_kek::{PoolKekAnswer, PoolKekRequest, PoolKeks};
use rtdb_store::register::Pool;
use rtdb_value::error::Result;

/// Control may inspect and advance a generation. It cannot open, list or retire keys.
#[async_trait]
pub trait PoolKeyGenerations: Send + Sync {
    async fn newest(&self, pool: &str) -> std::result::Result<u32, keyhome::Error>;
    async fn rotate(&self, pool: &str, from: u32) -> std::result::Result<Rotation, keyhome::Error>;
}

pub struct KeyHomePoolKeks<G>(pub G);

#[async_trait]
impl<G: PoolKeyGenerations> PoolKeks for KeyHomePoolKeks<G> {
    async fn answer(&self, pool: &Pool, request: PoolKekRequest) -> Result<PoolKekAnswer> {
        let refused = |error| map_keyhome_error(pool.as_str(), error);
        match request {
            PoolKekRequest::Newest => {
                let generation = self.0.newest(pool.as_str()).await.map_err(refused)?;
                Ok(PoolKekAnswer::Newest { generation })
            }
            PoolKekRequest::Replace { from } => match self.0.rotate(pool.as_str(), from).await.map_err(refused)? {
                Rotation::Replaced { by } => Ok(PoolKekAnswer::Replaced { by }),
                Rotation::Refused { newest } => Ok(PoolKekAnswer::Other { newest }),
            },
        }
    }
}
